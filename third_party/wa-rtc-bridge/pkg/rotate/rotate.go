// Package rotate is the camera track's rotate stage (m6-plan §14, M6b): it sits between
// the WhatsApp leg's frames and the LiveKit camera. While the phone reports its frames
// upright (orientation 0) or not at all (-1) they pass through as they are, the same call
// M6a makes; while they need a turn, one ffmpeg process decodes, turns and re-encodes
// them as Constrained Baseline, which the camera's 42e01f label then describes truly. The
// route changes only at a WhatsApp key frame, so neither picture breaks at a switch.
//
// Nothing here blocks the media loop (V3): WriteVideo takes a mutex, decides and either
// calls the camera (which never blocks) or does a non-blocking send to the worker; a full
// queue drops and asks for a key frame. If ffmpeg is missing, fails or wedges, the rest
// of the call passes through (sideways, as in M6a): no restart loop.
package rotate

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"

	"wa-rtc-bridge/pkg/media"
)

// filters maps media.VideoFrame.Orientation (the clockwise quarter turns that show a
// frame upright) to the ffmpeg filter that applies them, by ffmpeg's own definitions
// (`ffmpeg -h filter=transpose`: clock rotates clockwise, cclock counter-clockwise; 180°
// is one pass of both flips); "" passes through. TestRealDirections proves each entry
// with a marker pixel. What WhatsApp's values mean is pkg/wa's business (orientation()
// in pkg/wa/video.go, the one knob for docs/m6.md block 1b), never this table's
// (m6-plan §14.2).
var filters = [4]string{0: "", 1: "transpose=clock", 2: "hflip,vflip", 3: "transpose=cclock"}

const (
	// rotateQueue frames (~0.5 s at 15 fps, as the camera's cameraQueue) between the
	// media loop and the worker; a full queue drops.
	rotateQueue = 8
	// keyframeRetry spaces the stage's repeated requests while it drops P frames waiting
	// for a key frame (the camera's rule, D17).
	keyframeRetry = 500 * time.Millisecond
	// rotateStall is how long ffmpeg may leave a frame unanswered while it gets later
	// ones, or one write to its stdin may take, before the process counts as wedged
	// (normal: ~2 ms).
	rotateStall = 2 * time.Second
	// stallTick is how often the watchdog looks, and how long the frame that should
	// have brought the answer may itself be unanswered (see stalled).
	stallTick = rotateStall / 8
	// maxChunk bounds one AVI chunk read from ffmpeg: no access unit at our sizes comes
	// near it, so a bigger size is a broken stream.
	maxChunk = 4 << 20
)

// aud is an access unit delimiter. Written after each access unit, it tells ffmpeg's
// parser that the unit is complete, so it decodes it at once (2 ms instead of one frame
// later, m6-plan §14.3).
var aud = []byte{0, 0, 0, 1, 9, 0xf0}

// ffmpegArgs is the one ffmpeg command line (m6-plan §14.4), filter being one of
// filters. Single-threaded with tiny probing, so a frame comes out ~2 ms after it went
// in; every WhatsApp IDR becomes one of ours (-force_key_frames source), so a keyframe
// request is answered the way M6a answers it, and -g 15 bounds the wait at ~1 s when the
// phone ignores one; SPS+PPS before every IDR (repeat-headers); AVI, because its muxer
// writes each frame at once as one sized chunk (raw H.264 would end a frame only when
// the next one starts).
func ffmpegArgs(filter string) []string {
	return []string{"-hide_banner", "-loglevel", "error", "-threads", "1", "-probesize", "32",
		"-analyzeduration", "0", "-f", "h264", "-i", "pipe:0",
		"-vf", filter, "-fps_mode", "passthrough", "-force_key_frames", "source",
		"-c:v", "libx264", "-threads", "1", "-profile:v", "baseline", "-preset", "ultrafast", "-tune", "zerolatency",
		"-g", "15", "-bf", "0", "-crf", "23", "-maxrate", "300k", "-bufsize", "300k",
		"-x264-params", "repeat-headers=1", "-flush_packets", "1", "-f", "avi", "pipe:1"}
}

// ffmpegCommand is the Stage's process: the ffmpeg on PATH (no config key, D11).
func ffmpegCommand(filter string) (*exec.Cmd, error) {
	path, err := exec.LookPath("ffmpeg")
	if err != nil {
		return nil, err
	}
	return exec.Command(path, ffmpegArgs(filter)...), nil
}

// Stats are the stage's counters since the previous Take; Failed is cumulative.
type Stats struct {
	Frames  int  // rotated frames written to next
	Starts  int  // ffmpeg processes started (one per run of a rotation)
	Dropped int  // frames not written: queue full, waiting for a key frame, a replaced process's tail
	Failed  bool // ffmpeg failed; the rest of the call passes through
}

// Stage is one camera track's rotate stage, a media.VideoSink in front of the camera's.
type Stage struct {
	next            media.VideoSink
	requestKeyframe func()
	log             zerolog.Logger
	command         func(filter string) (*exec.Cmd, error) // ffmpegCommand; the tests run a fake
	now             func() time.Time                       // for keyframeRetry; the tests set it

	queue chan item
	quit  chan struct{}  // closed by Close: the worker exits
	wg    sync.WaitGroup // the worker, and each process's reader and stderr goroutines

	// mu guards what follows. It is held across next.WriteVideo, by the route decision
	// and by the reader alike, so a stale frame checked just before a switch can never
	// be written after the switch's key frame; next never blocks.
	mu          sync.Mutex
	st          Stats
	closed      bool
	working     bool     // the worker runs (from the first rotation on)
	failed      bool     // the rest of the call passes through
	route       string   // the current filter; "" = pass-through
	gen         uint64   // bumped by every switch, restart, failure and Close: older output is dropped
	proc        *process // the current generation's ffmpeg; nil while none runs
	size        [2]int   // the picture size the current rotation started with; zero = unknown
	asked       bool     // a key frame was requested for the pending route change
	needKey     bool     // frames are dropped until a key frame
	lastRequest time.Time
	repair      bool                // the next key frame passed through gets the input's SPS/PPS
	ps          media.ParameterSets // the WhatsApp input's
}

// item is one frame for the worker, of route generation gen.
type item struct {
	f      media.VideoFrame
	gen    uint64
	filter string
}

// process is one ffmpeg run, for one generation.
type process struct {
	cmd    *exec.Cmd
	in     *os.File // its stdin; written by the worker only
	gen    uint64
	killed atomic.Bool // by us (a switch, Close, the watchdog): its end is no failure
	fifo   []pending   // under Stage.mu: the frames written and not answered yet, oldest first
	said   string      // ffmpeg's last stderr line; read once stderr is drained
}

// pending is the times of a frame inside ffmpeg; its output takes them.
type pending struct {
	rtp  uint32
	at   time.Time
	sent time.Time // when it was written, for the watchdog
}

// New returns the stage in front of next (the camera's sink). requestKeyframe asks the
// WhatsApp side for an IDR (the call's requester); the stage uses it only for its own
// needs: a route change, an overflow, a failure. It must not block. LiveKit's own
// keyframe requests do not pass the stage: they reach WhatsApp the same way on both
// routes (m6-plan §14.4).
func New(next media.VideoSink, requestKeyframe func(), log zerolog.Logger) *Stage {
	if requestKeyframe == nil {
		requestKeyframe = func() {}
	}
	return &Stage{next: next, requestKeyframe: requestKeyframe, log: log, command: ffmpegCommand, now: time.Now,
		queue: make(chan item, rotateQueue), quit: make(chan struct{})}
}

// WriteVideo implements media.VideoSink; it never blocks.
func (s *Stage) WriteVideo(f media.VideoFrame) {
	if s.write(f) {
		s.requestKeyframe()
	}
}

// write routes one frame and reports whether to ask for a key frame (outside the lock).
func (s *Stage) write(f media.VideoFrame) (ask bool) {
	key := media.KeyFrame(f.AU)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		s.st.Dropped++
		return false
	}
	// Every frame updates the input's parameter sets, also one that is dropped.
	au, _ := s.ps.Repair(f.AU)
	now := s.now()
	switch want := s.want(f.Orientation); {
	case want == s.route:
		s.asked = false
		if key && want != "" && s.resized(au) {
			// ffmpeg would scale the new size to the encoder's first one: restart it
			// at this key frame instead (m6-plan §14.5).
			s.bump()
		}
	case key:
		s.switchTo(want, f, au)
	case !s.asked:
		// Until the next key frame the picture keeps its old turn instead of breaking.
		s.asked, s.lastRequest, ask = true, now, true
	}
	if s.needKey {
		if !key {
			s.st.Dropped++
			if now.Sub(s.lastRequest) >= keyframeRetry {
				s.lastRequest, ask = now, true
			}
			return ask
		}
		s.needKey = false
	}
	if s.route == "" {
		if key && s.repair {
			// After a rotation the camera's own repair holds the encoder's sets, which
			// do not fit WhatsApp's picture.
			s.repair, f.AU = false, au
		}
		s.next.WriteVideo(f)
		return ask
	}
	if !s.working {
		s.working = true
		s.wg.Add(1)
		go s.work()
	}
	f.AU = au // ffmpeg's decoder needs the sets at the key frame it starts from
	select {
	case s.queue <- item{f: f, gen: s.gen, filter: s.route}:
	default:
		// The decoder must restart from a key frame: a gap would smear the picture
		// until WhatsApp's next IDR.
		s.st.Dropped++
		s.needKey, s.lastRequest, ask = true, now, true
	}
	return ask
}

// want is the route for a frame of this orientation.
func (s *Stage) want(orientation int) string {
	if s.failed || orientation < 0 || orientation >= len(filters) {
		return ""
	}
	return filters[orientation]
}

// switchTo changes the route at key frame f, au being f's unit with the input's SPS/PPS.
// A rotation is logged when its process starts (the worker), so a restart logs too.
func (s *Stage) switchTo(route string, f media.VideoFrame, au []byte) {
	s.route, s.asked, s.needKey = route, false, false
	s.bump()
	s.size = [2]int{}
	if route != "" {
		// au, not f.AU: an IDR that answers our request may come without an SPS, and
		// the size ffmpeg starts with is that of the sets it gets (m6-plan §14.5).
		s.resized(au) // records the size the rotation starts with
		return
	}
	s.repair = true // this key frame
	s.log.Info().Int("orientation", f.Orientation).Msg("video passed through again")
}

// resized records the size of key frame au's SPS and reports whether it differs from
// the current rotation's (false while that is unknown, or au has no SPS). au is the
// repaired unit, so a bare IDR has the input's last SPS.
func (s *Stage) resized(au []byte) bool {
	w, h, ok := media.VideoSize(au)
	if !ok {
		return false
	}
	old := s.size
	s.size = [2]int{w, h}
	return old != [2]int{} && old != s.size
}

// bump starts a new generation: the current process is killed (Process.Kill is only a
// signal, so a worker stuck in a write is freed by it), and its frames still coming out
// are dropped.
func (s *Stage) bump() {
	s.gen++
	if s.proc != nil {
		s.proc.kill()
		s.proc = nil
	}
}

// SetVideoActive implements media.VideoSink: the camera state goes straight to next.
// At most one frame (~2 ms) is inside ffmpeg when a stanza passes it.
func (s *Stage) SetVideoActive(on bool) { s.next.SetVideoActive(on) }

// Take returns the counters since the previous Take.
func (s *Stage) Take() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.st
	s.st = Stats{Failed: st.Failed}
	return st
}

// Close stops ffmpeg and returns once the stage's goroutines are gone: milliseconds,
// since every process is killed, not asked to finish (its last frames are not wanted).
// Later frames are dropped.
func (s *Stage) Close() {
	s.mu.Lock()
	first := !s.closed
	if first {
		s.closed = true
		s.bump()
	}
	s.mu.Unlock()
	if first {
		close(s.quit)
	}
	s.wg.Wait()
}

// work is the worker: it owns the current process's stdin. An item of a new generation
// starts a new process (the old one was killed by whoever bumped the generation); a
// write blocks only the worker, and then the queue fills and WriteVideo drops.
func (s *Stage) work() {
	defer s.wg.Done()
	tick := time.NewTicker(stallTick)
	defer tick.Stop()
	var p *process
	var buf []byte
	defer func() {
		if p != nil {
			p.in.Close()
		}
	}()
	for {
		select {
		case <-s.quit:
			return
		case <-tick.C:
			if p != nil && s.stalled(p, time.Now()) {
				s.fail(p, fmt.Errorf("ffmpeg answered no frame for %s while frames kept coming", rotateStall))
			}
		case it := <-s.queue:
			if p == nil || p.gen != it.gen {
				if p != nil {
					p.in.Close()
				}
				if p = s.start(it); p == nil {
					continue
				}
			}
			if !s.sent(p, it.f) {
				continue
			}
			buf = append(append(buf[:0], it.f.AU...), aud...)
			if err := p.write(buf); err != nil {
				s.fail(p, fmt.Errorf("writing to ffmpeg: %w", err))
			}
		}
	}
}

// start starts the process for item it's generation, or drops it if that generation
// is over. It returns nil when nothing runs for it.
func (s *Stage) start(it item) *process {
	if !s.current(it.gen) {
		s.drop()
		return nil
	}
	p, err := s.spawn(it.gen, it.filter)
	if err != nil {
		s.drop()
		s.fail(&process{gen: it.gen}, fmt.Errorf("starting ffmpeg: %w", err))
		return nil
	}
	s.mu.Lock()
	if it.gen != s.gen || s.closed { // switched again while it started (a few ms)
		s.st.Dropped++
		s.mu.Unlock()
		p.kill()
		p.in.Close()
		return nil
	}
	s.proc = p
	s.st.Starts++
	s.mu.Unlock()
	s.log.Info().Int("orientation", it.f.Orientation).Str("filter", it.filter).Msg("rotating video")
	return p
}

func (s *Stage) current(gen uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return gen == s.gen && !s.closed
}

func (s *Stage) drop() {
	s.mu.Lock()
	s.st.Dropped++
	s.mu.Unlock()
}

// spawn starts ffmpeg with its reader and stderr goroutines. stdin is a pipe of our
// own (exec's StdinPipe hides the *os.File, and the watchdog needs its write deadline).
func (s *Stage) spawn(gen uint64, filter string) (*process, error) {
	cmd, err := s.command(filter)
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	inR, inW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	cmd.Stdin = inR
	err = cmd.Start() // on an error exec closes the pipes it made
	inR.Close()       // the child's end
	if err != nil {
		inW.Close()
		return nil, err
	}
	p := &process{cmd: cmd, in: inW, gen: gen}
	drained := make(chan struct{})
	s.wg.Add(2)
	go s.stderr(p, stderr, drained)
	go s.read(p, stdout, drained)
	return p, nil
}

// sent records frame f as written to p, before the write (its output may come at once),
// or drops it if p's generation is over.
func (s *Stage) sent(p *process, f media.VideoFrame) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p.gen != s.gen || s.closed {
		s.st.Dropped++
		return false
	}
	p.fifo = append(p.fifo, pending{rtp: f.RTPTime, at: f.At, sent: time.Now()})
	return true
}

// stalled reports whether p, still current, is a live but wedged ffmpeg, which would
// otherwise fill the queue and drop every frame for the rest of the call without a log
// line: its oldest unanswered frame has a later one, written more than rotateStall after
// it, unanswered for a stallTick too (a healthy ffmpeg answers in ~2 ms). Measured
// between writes, not from the oldest write alone: a frame the decoder drops gets its
// empty chunk only when the AVI muxer sees the next frame's time, so the last frames
// before a pause in the video (the camera off, a stall) stay inside ffmpeg for the whole
// pause, and so does a wedge that begins in it until the video resumes; the write
// deadline covers an ffmpeg that stops reading.
func (s *Stage) stalled(p *process, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p != s.proc || len(p.fifo) == 0 {
		return false
	}
	for _, f := range p.fifo[1:] { // oldest first: the first such frame is the one to time
		if f.sent.Sub(p.fifo[0].sent) > rotateStall {
			return now.Sub(f.sent) > stallTick
		}
	}
	return false
}

// read is p's reader: each AVI chunk is the output of p's oldest pending frame. It then
// reaps p (Wait must follow the pipe reads; the bridge runs as PID 1 of its container in
// the fork, so nothing else would reap a zombie); an end we did not cause is a failure.
func (s *Stage) read(p *process, stdout io.Reader, drained <-chan struct{}) {
	defer s.wg.Done()
	err := readAVI(stdout, func(au []byte) { s.output(p, au) })
	if err != nil {
		s.fail(p, fmt.Errorf("reading ffmpeg's output: %w", err))
	}
	<-drained
	werr := p.cmd.Wait()
	s.mu.Lock()
	s.st.Dropped += len(p.fifo) // never answered
	p.fifo = nil
	s.mu.Unlock()
	if !p.killed.Load() {
		if werr == nil {
			werr = errors.New("ffmpeg exited")
		}
		if p.said != "" { // e.g. an ffmpeg without libx264: "Unknown encoder 'libx264'"
			werr = fmt.Errorf("%w: %s", werr, p.said)
		}
		s.fail(p, werr)
	}
}

// output writes one rotated access unit to next with its input's times, unless p's
// generation is over. An empty one is a frame the decoder dropped (a corrupt WhatsApp
// frame): it is counted, and the later frames keep their own times.
func (s *Stage) output(p *process, au []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(p.fifo) == 0 {
		return // more output than input: nothing to time it by
	}
	t := p.fifo[0]
	p.fifo = p.fifo[1:]
	if len(au) == 0 || p.gen != s.gen || s.closed {
		s.st.Dropped++
		return
	}
	s.next.WriteVideo(media.VideoFrame{AU: au, RTPTime: t.rtp, At: t.at, Orientation: 0})
	s.st.Frames++
}

// stderr logs ffmpeg's messages at Debug (codec messages: no names or numbers) until
// the process ends, keeps the last one for a failure, then closes drained.
func (s *Stage) stderr(p *process, r io.Reader, drained chan<- struct{}) {
	defer s.wg.Done()
	defer close(drained)
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		p.said = sc.Text()
		s.log.Debug().Str("line", p.said).Msg("ffmpeg")
	}
	io.Copy(io.Discard, r) // a line too long for the scanner: keep draining
}

// fail ends the rotations for the rest of the call if p is still current: logged once,
// Failed set, and from the next WhatsApp key frame on the frames pass through (the ones
// before it are dropped: the camera last saw the encoder's stream). p is killed either
// way.
func (s *Stage) fail(p *process, err error) {
	s.mu.Lock()
	current := p.gen == s.gen && !s.closed && !p.killed.Load()
	if current {
		s.failed, s.st.Failed = true, true
		s.bump()
		s.route, s.size, s.asked = "", [2]int{}, false
		s.needKey, s.repair, s.lastRequest = true, true, s.now()
	}
	s.mu.Unlock()
	p.kill()
	if current {
		s.log.Error().Err(err).Msg("rotating video failed: passing it through (sideways) for the rest of the call")
		s.requestKeyframe()
	}
}

// write writes one access unit (with its AUD) to ffmpeg, bounded by rotateStall.
func (p *process) write(b []byte) error {
	if err := p.in.SetWriteDeadline(time.Now().Add(rotateStall)); err != nil {
		return err
	}
	_, err := p.in.Write(b)
	return err
}

// kill kills the process once (SIGKILL); its reader then sees EOF and reaps it.
func (p *process) kill() {
	if p.killed.Swap(true) || p.cmd == nil {
		return
	}
	p.cmd.Process.Kill() // an error means it has ended already
}
