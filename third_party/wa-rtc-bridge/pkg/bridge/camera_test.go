package bridge

import (
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"

	"wa-rtc-bridge/pkg/lk"
	"wa-rtc-bridge/pkg/media"
	"wa-rtc-bridge/pkg/transcode"
)

// D24's rule: the first unmuted camera, sticky; on its mute, unpublish or leave the
// oldest other unmuted one, else none; a camera unmuted meanwhile waits.
func TestPicker(t *testing.T) {
	pub := func(sid string) lk.CameraEvent { return lk.CameraEvent{Kind: lk.CameraPublished, SID: sid} }
	ev := func(k lk.CameraEventKind, sid string) lk.CameraEvent { return lk.CameraEvent{Kind: k, SID: sid} }
	for _, tc := range []struct {
		name     string
		events   []lk.CameraEvent
		want     []string // the forwarded camera after each event
		switches int      // hand-overs from one camera to another
	}{
		{"first camera", []lk.CameraEvent{pub("A"), pub("B")}, []string{"A", "A"}, 0},
		{"published muted", []lk.CameraEvent{{Kind: lk.CameraPublished, SID: "A", Muted: true}, pub("B"),
			ev(lk.CameraUnmuted, "A")}, []string{"", "B", "B"}, 0},
		{"mute switches, unmute waits", []lk.CameraEvent{pub("A"), pub("B"), ev(lk.CameraMuted, "A"),
			ev(lk.CameraUnmuted, "A"), ev(lk.CameraMuted, "B")}, []string{"A", "A", "B", "B", "A"}, 2},
		{"oldest other first", []lk.CameraEvent{pub("A"), pub("B"), pub("C"), ev(lk.CameraUnpublished, "A")},
			[]string{"A", "A", "A", "B"}, 1},
		{"none left", []lk.CameraEvent{pub("A"), ev(lk.CameraMuted, "A"), ev(lk.CameraUnmuted, "A"),
			ev(lk.CameraUnpublished, "A")}, []string{"A", "", "A", ""}, 0},
		{"unknown cameras", []lk.CameraEvent{ev(lk.CameraUnmuted, "X"), ev(lk.CameraUnpublished, "X"), pub("A"),
			ev(lk.CameraMuted, "X")}, []string{"", "", "A", "A"}, 0},
		{"published again", []lk.CameraEvent{pub("A"), pub("B"), ev(lk.CameraUnpublished, "A"), pub("A")},
			[]string{"A", "A", "B", "B"}, 1},
	} {
		var p picker
		var got []string
		changes := 0
		for _, e := range tc.events {
			before := p.fwd
			p.event(e)
			got = append(got, p.fwd)
			if p.fwd != before {
				changes++
			}
		}
		if !slices.Equal(got, tc.want) || p.gen != changes || p.switches != tc.switches {
			t.Errorf("%s: forwarded %q, want %q; gen %d after %d changes; %d switches, want %d", tc.name, got, tc.want,
				p.gen, changes, p.switches, tc.switches)
		}
	}
}

// The forwarded camera unpublished and published again under its SID (an SDK restart
// that ran OnRestarting) is subscribed again, also when cameras sees only the end state.
func TestMatrixCameraRepublished(t *testing.T) {
	c, _, _, o, _ := cameraCall(t)
	sink := &frames{}
	c.SendVideoTo(sink)
	c.onCamera(vp8Pub("A"))
	settled(t, o, []string{"subscribe A"}, sink, nil)
	c.mu.Lock() // the two events between two runs of cameras
	c.pick.event(lk.CameraEvent{Kind: lk.CameraUnpublished, SID: "A"})
	c.pick.event(vp8Pub("A"))
	c.mu.Unlock()
	c.wake()
	settled(t, o, []string{"subscribe A", "pause A", "subscribe A"}, sink, nil)
}

// fakeVP8 is the VP8 stage: it records its frames and calls in the call's order.
type fakeVP8 struct {
	o      *order
	mu     sync.Mutex
	frames []media.VP8Frame
	idrs   int
}

func (s *fakeVP8) Write(f media.VP8Frame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.frames = append(s.frames, f)
}

func (s *fakeVP8) RequestIDR() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.idrs++
}

func (s *fakeVP8) Take() transcode.Stats { return transcode.Stats{Frames: 7, Starts: 1} }
func (s *fakeVP8) Close()                { s.o.add("transcode close") }

func (s *fakeVP8) written() (n, idrs int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.frames), s.idrs
}

// cameraCall is a test call with the VP8 stage and the cameras' goroutine running, as
// ConnectMedia leaves them, and logs in logs.
func cameraCall(t *testing.T) (*matrixCall, *fakeLK, *fakeVP8, *order, *logBuf) {
	t.Helper()
	c, l, o := newTestCall(t, nil, nil)
	logs := &logBuf{}
	c.log = zerolog.New(logs)
	s := &fakeVP8{o: o}
	c.setVP8(s)
	c.camerasDone.Add(1)
	go c.cameras()
	t.Cleanup(func() { c.Hangup("done") })
	return c, l, s, o, logs
}

// settled waits until cameras has applied everything so far: the camera calls in o are
// want, and the sink's states are active.
func settled(t *testing.T, o *order, want []string, sink *frames, active []bool) {
	t.Helper()
	waitFor(t, "the cameras", func() bool {
		sink.mu.Lock()
		defer sink.mu.Unlock()
		return slices.Equal(o.get(), want) && slices.Equal(sink.active, active)
	})
}

func vp8Pub(sid string) lk.CameraEvent {
	return lk.CameraEvent{Kind: lk.CameraPublished, SID: sid, Identity: "@bob:hs:DEV", Codec: "video/VP8",
		Layers: []lk.Layer{{Width: 640, Height: 360, Bitrate: 500000}}}
}

// matrixCall forwards the picker's camera to the stage once a sink is set, and is the
// only one that tells the sink our camera state: nothing at wiring, false when the
// forwarded camera goes with no other one, true when one is forwarded again. The call is
// a voice call (VideoBridged): our camera goes to the WhatsApp leg there too, which asks
// the phone to switch to video (m7-plan D31); only VideoNone forwards nothing.
func TestMatrixCameraForwarding(t *testing.T) {
	c, l, s, o, logs := cameraCall(t)
	if c.mode != VideoBridged {
		t.Fatalf("mode %s, want a voice call", c.mode)
	}
	sink := &frames{}
	c.onCamera(vp8Pub("A")) // before the sink: subscribed at once (D23)
	settled(t, o, []string{"subscribe A"}, sink, nil)
	l.frame("A", media.VP8Frame{Key: true, W: 640, H: 360})
	if n, _ := s.written(); n != 0 {
		t.Errorf("%d frames transcoded without a sink", n)
	}
	c.SendVideoTo(sink)
	settled(t, o, []string{"subscribe A"}, sink, nil) // nothing at wiring
	l.frame("A", media.VP8Frame{})
	if n, _ := s.written(); n != 1 {
		t.Errorf("%d frames transcoded, want 1", n)
	}
	if line := logs.line("forwarding a Matrix camera"); line["codec"] != "video/VP8" || line["track_sid"] != "A" ||
		line["identity"] != "@bob:hs:DEV" || !strings.Contains(logs.String(), `"layers":["640x360@500k"]`) {
		t.Errorf("forwarding line %v", line)
	}

	c.onCamera(vp8Pub("B")) // sticky
	c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "A"})
	settled(t, o, []string{"subscribe A", "pause A", "subscribe B"}, sink, nil) // B takes over: no off
	l.frame("A", media.VP8Frame{})                                              // a late frame of A
	l.frame("B", media.VP8Frame{Key: true, W: 640, H: 360})
	if n, _ := s.written(); n != 2 {
		t.Errorf("%d frames transcoded, want 2 (A's late one dropped)", n)
	}
	c.onCamera(lk.CameraEvent{Kind: lk.CameraUnpublished, SID: "B"})
	settled(t, o, []string{"subscribe A", "pause A", "subscribe B", "pause B"}, sink, []bool{false})
	c.onCamera(lk.CameraEvent{Kind: lk.CameraUnmuted, SID: "A"})
	settled(t, o, []string{"subscribe A", "pause A", "subscribe B", "pause B", "subscribe A"}, sink, []bool{false, true})
	for _, msg := range []string{"Matrix camera muted", "Matrix camera ended", "Matrix camera unmuted"} {
		if logs.line(msg) == nil {
			t.Errorf("no %q line:\n%s", msg, logs.String())
		}
	}
	if n := len(logs.lines("forwarding a Matrix camera")); n != 3 {
		t.Errorf("%d forwarding lines, want 3 (A, B, A)", n)
	}
	if n := c.Stats().CameraSwitches; n != 1 { // A → B; B → off → A is none
		t.Errorf("%d camera switches, want 1", n)
	}
	if n := c.Stats().CameraSwitches; n != 0 {
		t.Errorf("%d camera switches after Stats", n)
	}
}

// A camera published muted while none is forwarded changes nothing (pkg/lk reports it in
// one event): no forwarding, no off for the sink (D29), until it is unmuted.
func TestMatrixCameraPublishedMuted(t *testing.T) {
	c, _, _, o, logs := cameraCall(t)
	sink := &frames{}
	c.SendVideoTo(sink)
	muted := vp8Pub("A")
	muted.Muted = true
	c.onCamera(muted)
	settled(t, o, nil, sink, nil)
	if logs.line("forwarding a Matrix camera") != nil {
		t.Errorf("a muted camera forwarded:\n%s", logs.String())
	}
	c.onCamera(lk.CameraEvent{Kind: lk.CameraUnmuted, SID: "A"})
	settled(t, o, []string{"subscribe A"}, sink, nil)
}

// A camera in another codec is no candidate (D22): one Warn, and a later VP8 camera is
// forwarded.
func TestMatrixCameraNotVP8(t *testing.T) {
	c, _, _, o, logs := cameraCall(t)
	sink := &frames{}
	h264 := vp8Pub("H")
	h264.Codec = "video/H264"
	c.onCamera(h264)
	c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "H"})
	c.onCamera(vp8Pub("A"))
	settled(t, o, []string{"subscribe A"}, sink, nil)
	if line := logs.line("Matrix camera not forwarded: its codec is not VP8"); line["codec"] != "video/H264" {
		t.Errorf("no Warn for the H.264 camera:\n%s", logs.String())
	}
	if logs.line("Matrix camera muted") != nil {
		t.Errorf("a mute of no candidate logged:\n%s", logs.String())
	}
}

// A sink set after an off is told it; a sink set before any camera nothing.
func TestMatrixCameraLateSink(t *testing.T) {
	c, _, _, o, _ := cameraCall(t)
	none := &frames{}
	c.onCamera(vp8Pub("A"))
	settled(t, o, []string{"subscribe A"}, none, nil)
	c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "A"})
	settled(t, o, []string{"subscribe A", "pause A"}, none, nil)
	sink := &frames{}
	c.SendVideoTo(sink) // outbound: at the callee's accept
	settled(t, o, []string{"subscribe A", "pause A"}, sink, []bool{false})
	c.SendVideoTo(nil)
	c.SendVideoTo(sink) // a new sink is told again
	settled(t, o, []string{"subscribe A", "pause A"}, sink, []bool{false, false})
}

// The stage's failure stops the forwarding and turns our camera off, once; WhatsApp's
// requests go to the stage, the stage's to the forwarded camera.
func TestMatrixCameraStage(t *testing.T) {
	c, l, s, o, _ := cameraCall(t)
	sink := &frames{}
	c.SendVideoTo(sink)
	c.onCamera(vp8Pub("A"))
	settled(t, o, []string{"subscribe A"}, sink, nil)
	c.RequestKeyframe()
	if _, idrs := s.written(); idrs != 1 {
		t.Errorf("%d IDR requests reached the stage", idrs)
	}
	c.cameraKeyframe()
	settled(t, o, []string{"subscribe A", "keyframe A"}, sink, nil)
	if got := c.Stats().Transcode; got != (transcode.Stats{Frames: 7, Starts: 1}) {
		t.Errorf("Stats.Transcode = %+v", got)
	}

	c.cameraFailed()
	settled(t, o, []string{"subscribe A", "keyframe A", "pause A"}, sink, []bool{false})
	l.frame("A", media.VP8Frame{Key: true, W: 640, H: 360})
	c.cameraKeyframe() // nothing forwarded: no PLI
	c.onCamera(vp8Pub("B"))
	c.onCamera(lk.CameraEvent{Kind: lk.CameraMuted, SID: "A"})
	settled(t, o, []string{"subscribe A", "keyframe A", "pause A"}, sink, []bool{false})
	if n, _ := s.written(); n != 0 {
		t.Errorf("%d frames transcoded after the failure", n)
	}
}

// RequestKeyframe before ConnectMedia built the stage, or under VideoNone: nothing.
func TestMatrixRequestKeyframeWithoutStage(t *testing.T) {
	c, _, _ := newTestCall(t, nil, nil)
	defer c.Hangup("done")
	c.RequestKeyframe()
}

// The VP8 stage and the camera events only for a call that bridges video; the options
// build nothing.
func TestMatrixLKOptions(t *testing.T) {
	for _, mode := range []VideoMode{VideoBridged, VideoCall, VideoNone} {
		c, _, _ := newTestCall(t, nil, nil)
		c.mode = mode
		o := c.lkOptions("wss://sfu", "jwt")
		if c.loadVP8() != nil {
			t.Errorf("%s: lkOptions built a stage", mode)
		}
		c.buildVP8()
		if video := mode != VideoNone; (o.OnCamera != nil) != video || (c.loadVP8() != nil) != video {
			t.Errorf("%s: OnCamera %v, stage %v", mode, o.OnCamera != nil, c.loadVP8() != nil)
		}
		if o.URL != "wss://sfu" || o.Token != "jwt" || o.OnAudio == nil || o.OnAudioEnd == nil {
			t.Errorf("%s: options %+v", mode, o)
		}
		c.Hangup("done")
	}
}
