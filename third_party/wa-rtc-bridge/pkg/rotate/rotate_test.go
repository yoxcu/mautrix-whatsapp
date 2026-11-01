package rotate

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"wa-rtc-bridge/pkg/media"
)

// The offline tests run the test binary itself as ffmpeg (m6-plan §14.8): with
// fakeEnv set it reads access units up to each AUD and answers each with an AVI chunk,
// unchanged, as ffmpeg's muxer frames it. Modes: "echo"; "drop=N" (frame N, from 1,
// comes out as an empty chunk, as a frame the decoder dropped: only once the next frame
// is in, as the AVI muxer writes it when the next packet's time shows the gap); "exit=N"
// (exits after N frames); "stall" (reads, never answers); "deaf" (never reads).
const fakeEnv = "WRB_FAKE_FFMPEG"

func TestMain(m *testing.M) {
	if mode, ok := os.LookupEnv(fakeEnv); ok {
		fakeFFmpeg(mode)
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func fakeFFmpeg(mode string) {
	name, arg, _ := strings.Cut(mode, "=")
	n, _ := strconv.Atoi(arg)
	if name == "deaf" {
		select {}
	}
	out := os.Stdout
	chunk := func(id string, data []byte) {
		b := binary.LittleEndian.AppendUint32([]byte(id), uint32(len(data)))
		b = append(b, data...)
		if len(data)%2 == 1 {
			b = append(b, 0)
		}
		out.Write(b)
	}
	// A header as ffmpeg's muxer writes one on a pipe: lists of unknown size, chunks
	// to skip, one of them odd-sized.
	out.Write([]byte("RIFF\x00\x00\x00\x00AVI LIST\x00\x00\x00\x00hdrl"))
	chunk("avih", make([]byte, 56))
	chunk("JUNK", []byte("odd!!"))
	out.Write([]byte("LIST\x00\x00\x00\x00movi"))
	in := bufio.NewReader(os.Stdin)
	var buf []byte
	frames := 0
	for {
		b := make([]byte, 4096)
		k, err := in.Read(b)
		buf = append(buf, b[:k]...)
		for {
			i := bytes.Index(buf, aud)
			if i < 0 {
				break
			}
			au := bytes.Clone(buf[:i])
			buf = buf[i+len(aud):]
			frames++
			switch {
			case name == "stall":
			case name == "drop" && frames == n:
			case name == "drop" && frames == n+1:
				chunk("00dc", nil)
				chunk("00dc", au)
			default:
				chunk("00dc", au)
			}
			if name == "exit" && frames == n {
				os.Stderr.WriteString("[fake] giving up\n")
				os.Exit(1)
			}
		}
		if err != nil {
			return
		}
	}
}

// fake is a Stage's command running the fake in mode; it records each start's filter.
type fake struct {
	mu      sync.Mutex
	mode    string
	filters []string
	err     error // returned instead of a command
}

func (f *fake) command(filter string) (*exec.Cmd, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.filters = append(f.filters, filter)
	if f.err != nil {
		return nil, f.err
	}
	cmd := exec.Command(os.Args[0])
	cmd.Env = append(os.Environ(), fakeEnv+"="+f.mode)
	return cmd, nil
}

func (f *fake) starts() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.filters)
}

// sink is the camera: it records what the stage writes.
type sink struct {
	mu     sync.Mutex
	frames []media.VideoFrame
	active []bool
}

func (k *sink) WriteVideo(f media.VideoFrame) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.frames = append(k.frames, f)
}

func (k *sink) SetVideoActive(on bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.active = append(k.active, on)
}

func (k *sink) got() []media.VideoFrame {
	k.mu.Lock()
	defer k.mu.Unlock()
	return slices.Clone(k.frames)
}

// seqs are the sequence numbers of the frames written (see frame), -1 for a frame that
// is not one of ours.
func (k *sink) seqs() []int {
	var s []int
	for _, f := range k.got() {
		s = append(s, seqOf(f.AU))
	}
	return s
}

// Parameter sets for the test frames: the Main clip's 320x212 SPS (pkg/media's testdata)
// and a 480x320 one x264 wrote (see pkg/media TestVideoSize), with one PPS.
var (
	sps320 = mustHex("674d400cda05077e7c0440000003004000000783c50aa8")
	sps480 = mustHex("674d4015eca0f05360220000030002000003003c1e2c5b2c")
	pps    = mustHex("68ce3c80")
)

func mustHex(s string) []byte {
	b, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return b
}

func annexB(nals ...[]byte) []byte {
	var b []byte
	for _, n := range nals {
		b = append(append(b, 0, 0, 0, 1), n...)
	}
	return b
}

// slice is a slice NAL unit (IDR or not) carrying seq in ASCII, which never holds a
// start code; odd seqs get one more byte, so the units' sizes are odd and even.
func slice(idr bool, seq int) []byte {
	hdr := byte(0x41)
	if idr {
		hdr = 0x65
	}
	n := append([]byte{hdr}, fmt.Sprintf("#%06d", seq)...)
	if seq%2 == 1 {
		n = append(n, 'x')
	}
	return n
}

// keyFrame is an IDR with SPS (of sps) and PPS; bareKey one without them.
func keyFrame(sps []byte, seq int) []byte { return annexB(sps, pps, slice(true, seq)) }
func bareKey(seq int) []byte              { return annexB(slice(true, seq)) }
func pFrame(seq int) []byte               { return annexB(slice(false, seq)) }

func seqOf(au []byte) int {
	i := bytes.IndexByte(au, '#')
	if i < 0 || i+7 > len(au) {
		return -1
	}
	n, err := strconv.Atoi(string(au[i+1 : i+7]))
	if err != nil {
		return -1
	}
	return n
}

// clock is the stage's now for keyframeRetry.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// logBuf collects JSON log lines.
type logBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

// lines are the log lines with message msg.
func (b *logBuf) lines(msg string) []map[string]any {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []map[string]any
	for _, l := range strings.Split(b.buf.String(), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil && m["message"] == msg {
			out = append(out, m)
		}
	}
	return out
}

func (b *logBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// harness is a Stage with the fake ffmpeg in mode (mode "": New's own command, the
// ffmpeg on PATH), a recording sink, a fake clock and a counter of keyframe requests.
type harness struct {
	*Stage
	ff       *fake
	out      *sink
	clk      *clock
	logs     *logBuf
	mu       sync.Mutex
	requests int
	seq      int
}

func newHarness(t *testing.T, mode string) *harness {
	t.Helper()
	h := &harness{ff: &fake{mode: mode}, out: &sink{}, clk: &clock{t: time.Unix(1000, 0)}, logs: &logBuf{}}
	h.Stage = New(h.out, func() { h.mu.Lock(); h.requests++; h.mu.Unlock() }, zerolog.New(h.logs))
	h.now = h.clk.now
	if mode != "" {
		h.command = h.ff.command
	}
	t.Cleanup(h.Close)
	return h
}

func (h *harness) asked() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.requests
}

// send writes the next frame, a key frame or a P frame, with orientation o, 1/15 s of
// RTP time and of the fake clock after the previous one; it returns its sequence number.
func (h *harness) send(key bool, o int) int {
	return h.sendAU(func(seq int) []byte {
		if key {
			return keyFrame(sps320, seq)
		}
		return pFrame(seq)
	}, o)
}

func (h *harness) sendAU(au func(seq int) []byte, o int) int {
	h.seq++
	h.clk.add(time.Second / 15)
	h.WriteVideo(media.VideoFrame{AU: au(h.seq), RTPTime: uint32(6000 * h.seq), At: time.Unix(0, int64(h.seq)), Orientation: o})
	return h.seq
}

// waitFor polls cond for up to 5 s.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out: %s", what)
		}
	}
}

// waitOut waits until the sink holds n frames.
func (h *harness) waitOut(t *testing.T, n int) {
	t.Helper()
	waitFor(t, fmt.Sprintf("%d frames at the sink", n), func() bool { return len(h.out.got()) >= n })
}

// 0 and -1 pass through as the same call M6a makes: the frame itself, before
// WriteVideo returns; no process, no request.
func TestPassThrough(t *testing.T) {
	h := newHarness(t, "echo")
	for i, o := range []int{0, -1, 0, -1, 4} { // 4: no turn pkg/media defines
		au := pFrame(i)
		if i == 0 {
			au = keyFrame(sps320, i)
		}
		f := media.VideoFrame{AU: au, RTPTime: uint32(i), At: time.Unix(int64(i), 0), Orientation: o}
		h.WriteVideo(f)
		got := h.out.got()
		if len(got) != i+1 || &got[i].AU[0] != &au[0] || got[i].RTPTime != f.RTPTime || got[i].Orientation != o {
			t.Fatalf("frame %d: the sink has %d frames, the last %+v", i, len(got), got[len(got)-1])
		}
	}
	if s := h.ff.starts(); len(s) != 0 || h.asked() != 0 || h.Take() != (Stats{}) {
		t.Errorf("starts %q, %d requests, stats %+v", s, h.asked(), h.Take())
	}
}

// Orientation 1 from the first key frame: every frame comes out rotated (here: the
// fake's echo), in order, with its input's times and orientation 0; odd sizes are read
// right; one process with transpose=clock, logged.
func TestRotate(t *testing.T) {
	h := newHarness(t, "echo")
	var in []media.VideoFrame
	for i := range 30 {
		au := pFrame(i)
		if i%15 == 0 {
			au = keyFrame(sps320, i)
		}
		f := media.VideoFrame{AU: au, RTPTime: uint32(6000 * i), At: time.Unix(0, int64(i)), Orientation: 1}
		in = append(in, f)
		h.WriteVideo(f)
		time.Sleep(time.Millisecond)
	}
	h.waitOut(t, 30)
	for i, f := range h.out.got() {
		if !bytes.Equal(f.AU, in[i].AU) || f.RTPTime != in[i].RTPTime || !f.At.Equal(in[i].At) || f.Orientation != 0 {
			t.Fatalf("output %d: seq %d rtp %d at %v orientation %d; want the input's %d", i, seqOf(f.AU), f.RTPTime,
				f.At, f.Orientation, i)
		}
	}
	if s := h.ff.starts(); !slices.Equal(s, []string{"transpose=clock"}) {
		t.Errorf("starts %q", s)
	}
	if st := h.Take(); st != (Stats{Frames: 30, Starts: 1}) {
		t.Errorf("stats %+v", st)
	}
	if l := h.logs.lines("rotating video"); len(l) != 1 || l[0]["orientation"] != 1.0 || l[0]["filter"] != "transpose=clock" {
		t.Errorf("rotating video lines %v", l)
	}
	if h.asked() != 0 {
		t.Errorf("%d keyframe requests", h.asked())
	}
}

// A frame the decoder drops comes out as an empty chunk: one Dropped, nothing written
// for it, and the later frames keep their own times.
func TestDecoderDrop(t *testing.T) {
	h := newHarness(t, "drop=3")
	for i := range 6 {
		h.send(i == 0, 1)
	}
	h.waitOut(t, 5)
	time.Sleep(20 * time.Millisecond)
	var seqs []int
	for _, f := range h.out.got() {
		seqs = append(seqs, seqOf(f.AU))
		if f.RTPTime != uint32(6000*seqOf(f.AU)) {
			t.Errorf("frame %d has the RTP time %d", seqOf(f.AU), f.RTPTime)
		}
	}
	// The fake echoes the input, so frame 3's bytes come out with 4's times if they shift.
	if !slices.Equal(seqs, []int{1, 2, 4, 5, 6}) {
		t.Errorf("frames %v, want 1 2 4 5 6", seqs)
	}
	if st := h.Take(); st.Dropped != 1 || st.Frames != 5 {
		t.Errorf("stats %+v", st)
	}
}

// A change of orientation switches only at a key frame and asks for exactly one; rotate
// → pass at a key frame passes that IDR, given WhatsApp's sets when it lacks them, and a
// bare IDR later in steady pass-through stays the camera's to repair.
func TestSwitchAtKeyFrame(t *testing.T) {
	h := newHarness(t, "echo")
	h.send(true, 0)
	h.send(false, 0)
	p1 := h.send(false, 1) // wants a turn: still passed, one request
	p2 := h.send(false, 1)
	if got := h.out.seqs(); !slices.Equal(got, []int{1, 2, p1, p2}) || h.asked() != 1 || len(h.ff.starts()) != 0 {
		t.Fatalf("before the key frame: frames %v, %d requests, starts %q", got, h.asked(), h.ff.starts())
	}
	k := h.send(true, 1) // the switch
	p3 := h.send(false, 1)
	h.waitOut(t, 6)
	if got := h.out.seqs(); !slices.Equal(got, []int{1, 2, p1, p2, k, p3}) || len(h.ff.starts()) != 1 {
		t.Fatalf("after the switch: frames %v, starts %q", got, h.ff.starts())
	}

	// Back to upright: P frames keep the turn, one request, the bare IDR passes repaired.
	p4 := h.send(false, 0)
	h.send(false, 0)
	h.waitOut(t, 8)
	if h.asked() != 2 {
		t.Errorf("%d requests, want 2 (one per change)", h.asked())
	}
	back := h.sendAU(bareKey, 0)
	got := h.out.got()
	last := got[len(got)-1]
	if seqOf(last.AU) != back || !slices.Equal(media.NALTypes(last.AU), []byte{7, 8, 5}) ||
		!bytes.Contains(last.AU, sps320) {
		t.Errorf("the switch back: seq %d with NAL types %v, want %d with WhatsApp's SPS, PPS, IDR",
			seqOf(last.AU), media.NALTypes(last.AU), back)
	}
	if seqOf(got[len(got)-3].AU) != p4 {
		t.Errorf("frames %v", h.out.seqs())
	}
	if l := h.logs.lines("video passed through again"); len(l) != 1 || l[0]["orientation"] != 0.0 {
		t.Errorf("passed through lines %v", l)
	}
	again := h.sendAU(bareKey, 0)
	if got := h.out.got(); seqOf(got[len(got)-1].AU) != again || !slices.Equal(media.NALTypes(got[len(got)-1].AU), []byte{5}) {
		t.Errorf("a later bare IDR: NAL types %v, want the IDR alone", media.NALTypes(got[len(got)-1].AU))
	}
	// An orientation that flips back before a key frame needs no switch; the next
	// change asks again.
	h.send(false, 3)
	h.send(false, 0)
	h.send(false, 3)
	if h.asked() != 4 {
		t.Errorf("%d requests, want 4", h.asked())
	}
	if st := h.Take(); st.Starts != 1 || st.Dropped != 0 {
		t.Errorf("stats %+v", st)
	}
}

// A replaced process's tail is dropped: frames switch between two rotations at every
// key frame, back to back, while the old process still answers; no frame may follow a
// newer one (the generation check and the write happen under the route's mutex). The
// reader's check alone, deterministically: an answer of the old process after a switch
// is not written.
func TestReplacedTailDropped(t *testing.T) {
	h := newHarness(t, "echo")
	for round := range 30 {
		o := 1 + 2*(round%2) // 1, 3, 1, …
		h.send(true, o)
		for range 5 {
			time.Sleep(2 * time.Millisecond)
			h.send(false, o)
		}
	}
	time.Sleep(100 * time.Millisecond)
	seqs := h.out.seqs()
	if !slices.IsSorted(seqs) || len(seqs) == 0 {
		t.Errorf("frames out of order (a stale one after a switch): %v", seqs)
	}
	st := h.Take()
	if st.Frames+st.Dropped != 180 || st.Starts < 2 {
		t.Errorf("stats %+v: frames + dropped want 180", st)
	}
	t.Logf("30 switches: %d frames, %d dropped, %d starts", st.Frames, st.Dropped, st.Starts)

	h.Stage.mu.Lock()
	old := &process{gen: h.gen, fifo: []pending{{rtp: 1}}} // a process of the current generation, one frame inside
	h.Stage.mu.Unlock()
	h.send(true, 1) // a switch: old's generation is over
	n := len(h.out.got())
	h.output(old, pFrame(999))
	if len(h.out.got()) != n || h.Take().Dropped != 1 {
		t.Error("the old process's answer after the switch was written, or not counted")
	}
}

// A key frame whose SPS declares another size restarts the process at that key frame;
// one of the same size does not.
func TestResizeRestarts(t *testing.T) {
	h := newHarness(t, "echo")
	h.send(true, 1)
	h.send(false, 1)
	h.send(true, 1) // same size
	h.waitOut(t, 3)
	if n := len(h.ff.starts()); n != 1 {
		t.Fatalf("%d starts before the resize", n)
	}
	k := h.sendAU(func(seq int) []byte { return keyFrame(sps480, seq) }, 1)
	h.send(false, 1)
	h.waitOut(t, 5)
	if s := h.ff.starts(); len(s) != 2 {
		t.Errorf("starts %q, want 2", s)
	}
	if got := h.out.seqs(); got[3] != k {
		t.Errorf("frames %v", got)
	}
	if st := h.Take(); st.Starts != 2 || st.Frames != 5 {
		t.Errorf("stats %+v", st)
	}
	if h.asked() != 0 {
		t.Errorf("%d requests", h.asked())
	}
}

// A rotation that starts at a bare IDR (the phone's answer to our request may come
// without SPS/PPS) gets the input's sets and knows its size from them, so a later key
// frame of another size still restarts it.
func TestResizeAfterBareSwitch(t *testing.T) {
	h := newHarness(t, "echo")
	h.send(true, 0) // passed through: the stage holds WhatsApp's 320x212 sets
	h.send(false, 1)
	k := h.sendAU(bareKey, 1) // the switch
	h.send(false, 1)
	h.waitOut(t, 4)
	if au := h.out.got()[2].AU; seqOf(au) != k || !slices.Equal(media.NALTypes(au), []byte{7, 8, 5}) {
		t.Fatalf("the switch's key frame reached ffmpeg with NAL types %v, want SPS, PPS, IDR", media.NALTypes(au))
	}
	r := h.sendAU(func(seq int) []byte { return keyFrame(sps480, seq) }, 1)
	h.waitOut(t, 5)
	if s := h.ff.starts(); len(s) != 2 {
		t.Errorf("starts %q, want a restart at the 480x320 key frame", s)
	}
	if got := h.out.seqs(); got[4] != r {
		t.Errorf("frames %v", got)
	}
}

// A wedged ffmpeg that takes no input: the pipe fills, the worker blocks in its write,
// the queue fills and WriteVideo drops without blocking; "need key" drops the P frames
// and asks again at most every 500 ms; the write deadline then counts as the failure,
// and the frames pass through from the next key frame.
func TestQueueFullThenWriteDeadline(t *testing.T) {
	h := newHarness(t, "deaf")
	big := func(key bool) func(seq int) []byte { // 32 KB frames fill the 64 KB pipe at once
		return func(seq int) []byte {
			n := append(slice(key, seq), bytes.Repeat([]byte{'z'}, 32<<10)...)
			if key {
				return annexB(sps320, pps, n)
			}
			return annexB(n)
		}
	}
	start := time.Now()
	var slowest time.Duration
	for i := range 40 {
		t0 := time.Now()
		h.sendAU(big(i == 0), 1)
		slowest = max(slowest, time.Since(t0))
		time.Sleep(time.Millisecond)
	}
	if slowest > 20*time.Millisecond { // a frame's copy and a pipe write; blocking would be seconds
		t.Errorf("the slowest WriteVideo took %v", slowest)
	}
	st := h.Take()
	if st.Dropped == 0 || h.asked() == 0 {
		t.Fatalf("a full queue: stats %+v, %d requests", st, h.asked())
	}
	// In "need key": P frames are dropped, a request at most every 500 ms (fake clock,
	// 1/15 s per frame: 15 frames = 1 s → 2 requests).
	asked := h.asked()
	h.clk.add(time.Second) // the next P frame asks at once, the one 8 frames (533 ms) later again
	for range 15 {
		h.send(false, 1)
	}
	if n := h.asked() - asked; n != 2 {
		t.Errorf("%d requests over 1 s of dropped P frames, want 2", n)
	}
	waitFor(t, "the failure", func() bool { return len(h.logs.lines(failedMsg)) > 0 })
	t.Logf("failed %v after the first frame", time.Since(start).Round(time.Millisecond))
	if d := time.Since(start); d > rotateStall+time.Second {
		t.Errorf("failed after %v", d)
	}
	h.checkFailedPassThrough(t)
}

const failedMsg = "rotating video failed: passing it through (sideways) for the rest of the call"

// checkFailedPassThrough checks a stage after its failure: Failed, the Error once, P
// frames dropped until a key frame, which passes (a bare one given WhatsApp's sets: the
// camera last saw the encoder's), and no further rotation.
func (h *harness) checkFailedPassThrough(t *testing.T) {
	t.Helper()
	if !h.Take().Failed {
		t.Error("Failed not set")
	}
	n := len(h.out.got())
	h.send(false, 1)
	if len(h.out.got()) != n {
		t.Error("a P frame passed before the key frame")
	}
	k := h.sendAU(bareKey, 1) // the answer to the failure's request, without SPS/PPS
	p := h.send(false, 1)
	got := h.out.got()
	if len(got) < 2 || seqOf(got[len(got)-2].AU) != k || seqOf(got[len(got)-1].AU) != p {
		t.Fatalf("after the failure: frames %v, want %d and %d passed through", h.out.seqs(), k, p)
	}
	if key := got[len(got)-2].AU; !slices.Equal(media.NALTypes(key), []byte{7, 8, 5}) || !bytes.Contains(key, sps320) {
		t.Errorf("the first key frame after the failure has NAL types %v, want WhatsApp's SPS, PPS, IDR",
			media.NALTypes(key))
	}
	starts := len(h.ff.starts())
	h.send(true, 3)
	if len(h.ff.starts()) != starts {
		t.Error("a rotation after the failure")
	}
	if l := h.logs.lines(failedMsg); len(l) != 1 {
		t.Errorf("%d failure lines:\n%s", len(l), h.logs)
	}
	if !h.Take().Failed {
		t.Error("Failed not kept across a Take")
	}
}

// A live ffmpeg that reads and never answers, while frames keep coming at 15 fps, is
// killed by the watchdog within rotateStall + a frame + 2 ticks (2.57 s; the test allows 3).
func TestStallWatchdog(t *testing.T) {
	h := newHarness(t, "stall")
	start := time.Now()
	for i := 0; len(h.logs.lines(failedMsg)) == 0; i++ {
		if time.Since(start) > 2*rotateStall {
			t.Fatal("no failure")
		}
		h.send(i == 0, 1)
		time.Sleep(time.Second / 15)
	}
	d := time.Since(start)
	t.Logf("watchdog after %v", d.Round(time.Millisecond))
	if limit := rotateStall + 3*stallTick; d < rotateStall || d > limit {
		t.Errorf("the watchdog fired after %v, want %v-%v", d, rotateStall, limit)
	}
	if asked := h.asked(); asked != 1 {
		t.Errorf("%d requests at the failure, want 1", asked)
	}
	h.checkFailedPassThrough(t)
}

// The decoder drops the last frame before a pause in the video (the camera off, a
// stall): its empty chunk comes only with the next frame, so it stays inside ffmpeg for
// the whole pause. That is no wedge: no failure, and after the pause every frame comes
// out with its own times.
func TestDropBeforePause(t *testing.T) {
	h := newHarness(t, "drop=3")
	for i := range 3 {
		h.send(i == 0, 1)
	}
	h.waitOut(t, 2)
	time.Sleep(rotateStall + 3*stallTick)
	if l := h.logs.lines(failedMsg); len(l) != 0 {
		t.Fatalf("a pause after a dropped frame counted as a wedge: %v", l)
	}
	for range 3 {
		h.send(false, 1)
	}
	h.waitOut(t, 5)
	if got := h.out.seqs(); !slices.Equal(got, []int{1, 2, 4, 5, 6}) {
		t.Errorf("frames %v, want 1 2 4 5 6", got)
	}
	for _, f := range h.out.got() {
		if f.RTPTime != uint32(6000*seqOf(f.AU)) {
			t.Errorf("frame %d has the RTP time %d", seqOf(f.AU), f.RTPTime)
		}
	}
	if st := h.Take(); st.Dropped != 1 || st.Frames != 5 || st.Failed {
		t.Errorf("stats %+v", st)
	}
}

// ffmpeg exiting by itself: the Error once, Failed, pass-through from the next key
// frame, no restart.
func TestExitFails(t *testing.T) {
	h := newHarness(t, "exit=3")
	for i := range 3 {
		h.send(i == 0, 1)
	}
	waitFor(t, "the failure", func() bool { return len(h.logs.lines(failedMsg)) > 0 })
	if l := h.logs.lines(failedMsg)[0]; l["error"] != "exit status 1: [fake] giving up" || l["level"] != "error" {
		t.Errorf("failure line %v", l)
	}
	h.checkFailedPassThrough(t)
	if s := h.ff.starts(); len(s) != 1 {
		t.Errorf("starts %q", s)
	}
}

// No ffmpeg on PATH: New's own command (exec.LookPath at the first rotation) fails, the
// same failure as any other, before any start.
func TestMissingFFmpeg(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	if _, err := ffmpegCommand("transpose=clock"); !errors.Is(err, exec.ErrNotFound) {
		t.Fatalf("ffmpegCommand without ffmpeg: %v", err)
	}
	h := newHarness(t, "")
	h.send(true, 1)
	waitFor(t, "the failure", func() bool { return len(h.logs.lines(failedMsg)) > 0 })
	if l := h.logs.lines(failedMsg)[0]; !strings.Contains(fmt.Sprint(l["error"]), "executable file not found") {
		t.Errorf("failure line %v, want the lookup's error", l)
	}
	if st := h.Take(); st.Starts != 0 || !st.Failed {
		t.Errorf("stats %+v", st)
	}
	h.checkFailedPassThrough(t)
}

// Close returns at once with ffmpeg stalled, leaves no goroutine and, after several
// switches, no child process (no zombie); frames after it are dropped.
func TestClose(t *testing.T) {
	before := runtime.NumGoroutine()
	h := newHarness(t, "stall")
	for round := range 5 {
		h.send(true, 1+round%3)
		h.send(false, 1+round%3)
		waitFor(t, "the start", func() bool { return len(h.ff.starts()) == round+1 })
	}
	t0 := time.Now()
	h.Close()
	if d := time.Since(t0); d > 100*time.Millisecond {
		t.Errorf("Close took %v", d)
	}
	h.Close() // again: nothing
	h.checkNoChildren(t)
	n := len(h.out.got())
	h.send(true, 0)
	h.send(true, 1)
	if len(h.out.got()) != n || len(h.ff.starts()) != 5 {
		t.Error("a frame after Close was written or started ffmpeg")
	}
	waitFor(t, "the goroutines' end", func() bool { return runtime.NumGoroutine() <= before })
}

// Close also frees a worker blocked in a write to an ffmpeg that reads nothing: the
// kill ends the write at once, long before its deadline (Hangup stays fast).
func TestCloseBlockedWrite(t *testing.T) {
	before := runtime.NumGoroutine()
	h := newHarness(t, "deaf")
	for i := range 4 { // 32 KB frames: the 64 KB pipe is full, the worker blocks in its write
		h.sendAU(func(seq int) []byte {
			n := append(slice(i == 0, seq), bytes.Repeat([]byte{'z'}, 32<<10)...)
			if i == 0 {
				return annexB(sps320, pps, n)
			}
			return annexB(n)
		}, 1)
	}
	time.Sleep(200 * time.Millisecond) // the worker is in its write (deadline: rotateStall)
	t0 := time.Now()
	h.Close()
	if d := time.Since(t0); d > 100*time.Millisecond {
		t.Errorf("Close took %v", d)
	}
	if l := h.logs.lines(failedMsg); len(l) != 0 {
		t.Errorf("Close's kill counted as a failure: %v", l)
	}
	h.checkNoChildren(t)
	waitFor(t, "the goroutines' end", func() bool { return runtime.NumGoroutine() <= before })
}

// checkNoChildren checks that this process has no child process left (no zombie), where
// the kernel lists them (/proc/self/task/*/children); elsewhere it only logs.
func (h *harness) checkNoChildren(t *testing.T) {
	t.Helper()
	files, _ := filepath.Glob("/proc/self/task/*/children")
	if len(files) == 0 {
		t.Log("no /proc/self/task/*/children: child processes not checked")
		return
	}
	var kids []string
	for _, f := range files {
		b, _ := os.ReadFile(f)
		kids = append(kids, strings.Fields(string(b))...)
	}
	if len(kids) > 0 {
		t.Errorf("child processes after Close: %s", strings.Join(kids, " "))
	}
}

// SetVideoActive goes straight to next; Take resets the counters.
func TestActiveAndTake(t *testing.T) {
	h := newHarness(t, "echo")
	h.SetVideoActive(false)
	h.SetVideoActive(true)
	if h.out.active == nil || !slices.Equal(h.out.active, []bool{false, true}) {
		t.Errorf("active %v", h.out.active)
	}
	h.send(true, 2)
	h.waitOut(t, 1)
	if s := h.ff.starts(); !slices.Equal(s, []string{"hflip,vflip"}) {
		t.Errorf("starts %q", s)
	}
	if st := h.Take(); st != (Stats{Frames: 1, Starts: 1}) {
		t.Errorf("first Take %+v", st)
	}
	if st := h.Take(); st != (Stats{}) {
		t.Errorf("second Take %+v", st)
	}
}

// readAVI: lists stepped into, other chunks skipped, odd sizes padded, an empty video
// chunk, a clean end; a cut stream and an absurd size are errors.
func TestReadAVI(t *testing.T) {
	chunk := func(id string, data string) string {
		b := binary.LittleEndian.AppendUint32([]byte(id), uint32(len(data)))
		b = append(b, data...)
		if len(data)%2 == 1 {
			b = append(b, 0)
		}
		return string(b)
	}
	stream := "RIFF\xff\xff\xff\xffAVI LIST\x00\x00\x00\x00hdrl" + chunk("avih", "1234") + chunk("JUNK", "odd") +
		"LIST\x00\x00\x00\x00movi" + chunk("00dc", "abc") + chunk("00dc", "") + chunk("ix00", "i") + chunk("00dc", "de") +
		chunk("idx1", "0123456789abcdef")
	var got []string
	if err := readAVI(strings.NewReader(stream), func(au []byte) { got = append(got, string(au)) }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, []string{"abc", "", "de"}) {
		t.Errorf("units %q", got)
	}
	for _, bad := range []string{stream[:len(stream)-3], "00dc\xff\xff\xff\x7f", "RIFF\x00\x00"} {
		if err := readAVI(strings.NewReader(bad), func([]byte) {}); err == nil {
			t.Errorf("%q: no error", bad)
		}
	}
	if err := readAVI(io.LimitReader(strings.NewReader(stream), 0), nil); err != nil {
		t.Errorf("an empty stream: %v", err)
	}
}
