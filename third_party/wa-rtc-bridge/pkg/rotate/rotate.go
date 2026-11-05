// Package rotate is the camera track's rotate stage (m6-plan §14, M6b): it sits between
// the WhatsApp leg's frames and the LiveKit camera. While the phone reports its frames
// upright (orientation 0) or not at all (-1) they pass through as they are, the same call
// M6a makes; while they need a turn, one ffmpeg process decodes, turns and re-encodes
// them as Constrained Baseline, which the camera's 42e01f label then describes truly. The
// route changes only at a WhatsApp key frame, so neither picture breaks at a switch.
//
// Nothing here blocks the media loop (V3): WriteVideo takes a mutex, decides and either
// calls the camera (which never blocks) or hands the frame to ffmpeg (pkg/ffpipe, a
// non-blocking send to its worker); a full queue drops and asks for a key frame. If
// ffmpeg is missing, fails or wedges, the rest of the call passes through (sideways, as
// in M6a): no restart loop.
package rotate

import (
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"wa-rtc-bridge/pkg/ffpipe"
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

// keyframeRetry spaces the stage's repeated requests while it drops P frames waiting for
// a key frame (the camera's rule, D17).
const keyframeRetry = 500 * time.Millisecond

// gop is the longest run of frames between our IDRs: ~3 s at the phone's ~16 fps.
const gop = 48

// aud is an access unit delimiter. Written after each access unit, it tells ffmpeg's
// parser that the unit is complete, so it decodes it at once (2 ms instead of one frame
// later, m6-plan §14.3).
var aud = []byte{0, 0, 0, 1, 9, 0xf0}

// ffmpegArgs is the one ffmpeg command line (m6-plan §14.4), filter being one of
// filters. Single-threaded with tiny probing, so a frame comes out ~2 ms after it went
// in; every WhatsApp IDR becomes one of ours (-force_key_frames source), so a keyframe
// request is answered the way M6a answers it, and -g 48 bounds the wait at ~3 s when the
// phone ignores one; SPS+PPS before every IDR (repeat-headers); AVI, because its muxer
// writes each frame at once as one sized chunk (raw H.264 would end a frame only when
// the next one starts). superfast at 1 Mbit/s, not M6's ultrafast at 300 kbit/s with an
// IDR a second: the phone now sends up to 1280x720, where those starved each IDR and
// pulsed blocky once a second (SSIM 0.80 against 0.96 at the same CPU, m7-plan block 5
// V1); at M6's 320x212 CRF 23 stays far below the cap.
func ffmpegArgs(filter string) []string {
	return []string{"-hide_banner", "-loglevel", "error", "-threads", "1", "-probesize", "32",
		"-analyzeduration", "0", "-f", "h264", "-i", "pipe:0",
		"-vf", filter, "-fps_mode", "passthrough", "-force_key_frames", "source",
		"-c:v", "libx264", "-threads", "1", "-profile:v", "baseline", "-preset", "superfast", "-tune", "zerolatency",
		"-g", strconv.Itoa(gop), "-bf", "0", "-crf", "23", "-maxrate", "1000k", "-bufsize", "1000k",
		"-x264-params", "repeat-headers=1", "-flush_packets", "1", "-f", "avi", "pipe:1"}
}

// appendAU is the stage's input framing (ffpipe.Spec.Append): the access unit, then an
// AUD.
func appendAU(dst []byte, f ffpipe.Frame) []byte { return append(append(dst, f.Data...), aud...) }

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
	pipe            *ffpipe.Pipe     // the rotations' ffmpeg; the tests run a fake
	now             func() time.Time // for keyframeRetry; the tests set it

	// mu guards what follows. It is held across next.WriteVideo, by the route decision
	// and by ffmpeg's output (the pipe's callbacks) alike, so a stale frame checked just
	// before a switch can never be written after the switch's key frame; next never
	// blocks.
	mu          sync.Mutex
	st          Stats
	closed      bool
	failed      bool        // the rest of the call passes through
	route       string      // the current filter; "" = pass-through
	spec        ffpipe.Spec // the current rotation's process
	gen         uint64      // bumped by every switch, restart, failure and Close: older output is dropped
	size        [2]int      // the picture size the current rotation started with; zero = unknown
	asked       bool        // a key frame was requested for the pending route change
	needKey     bool        // frames are dropped until a key frame
	lastRequest time.Time
	repair      bool                // the next key frame passed through gets the input's SPS/PPS
	ps          media.ParameterSets // the WhatsApp input's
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
	s := &Stage{next: next, requestKeyframe: requestKeyframe, log: log, now: time.Now}
	s.pipe = ffpipe.New(s.started, s.output, s.fail, log)
	return s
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
	// au, not f.AU: ffmpeg's decoder needs the sets at the key frame it starts from.
	if !s.pipe.Write(s.gen, s.spec, ffpipe.Frame{Data: au, RTPTime: f.RTPTime, At: f.At}) {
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
		s.spec = ffpipe.Spec{Args: ffmpegArgs(route), Append: appendAU, Slots: 1}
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

// bump starts a new generation: the current process is killed (the pipe's Kill), and its
// frames still coming out are dropped.
func (s *Stage) bump() {
	s.gen++
	s.pipe.Kill()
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
	if !s.closed {
		s.closed = true
		s.bump()
	}
	s.mu.Unlock()
	s.pipe.Close()
}

// started counts and logs a rotation's process start, so a restart logs too.
func (s *Stage) started(gen uint64) {
	s.mu.Lock()
	current := gen == s.gen && !s.closed
	if current {
		s.st.Starts++
	}
	route, size := s.route, s.size
	s.mu.Unlock()
	if current { // the current generation's route is a rotation, that of one orientation
		s.log.Info().Int("orientation", slices.Index(filters[:], route)).Str("filter", route).
			Str("input_size", fmt.Sprintf("%dx%d", size[0], size[1])).Msg("rotating video")
	}
}

// output writes one rotated access unit to next with its input's times, unless its
// generation is over. An empty one is a frame ffmpeg gave nothing for (a corrupt
// WhatsApp frame the decoder dropped, or one a killed process never answered): it is
// counted, and the later frames keep their own times.
func (s *Stage) output(gen uint64, in ffpipe.Frame, au []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(au) == 0 || gen != s.gen || s.closed {
		s.st.Dropped++
		return
	}
	s.next.WriteVideo(media.VideoFrame{AU: au, RTPTime: in.RTPTime, At: in.At, Orientation: 0})
	s.st.Frames++
}

// fail ends the rotations for the rest of the call if gen is still current: logged once,
// Failed set, and from the next WhatsApp key frame on the frames pass through (the ones
// before it are dropped: the camera last saw the encoder's stream). The pipe has killed
// the process.
func (s *Stage) fail(gen uint64, err error) {
	s.mu.Lock()
	current := gen == s.gen && !s.closed
	if current {
		s.failed, s.st.Failed = true, true
		s.bump()
		s.route, s.size, s.asked = "", [2]int{}, false
		s.needKey, s.repair, s.lastRequest = true, true, s.now()
	}
	s.mu.Unlock()
	if current {
		s.log.Error().Err(err).Msg("rotating video failed: passing it through (sideways) for the rest of the call")
		s.requestKeyframe()
	}
}
