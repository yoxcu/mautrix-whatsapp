package wa

import (
	"bytes"
	"errors"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"

	"wa-rtc-bridge/pkg/media"
)

// media.KeyFrame is our own NAL scan (pkg/media imports no meowcaller); it must agree
// with meowcaller's, which decides what it withholds after a loss. On the Main clip only:
// cmd/ is not synced into the fork, so cmd's TestTestVideoClip checks wa-test's clip.
func TestKeyFrameMatchesMeowcaller(t *testing.T) {
	data, err := os.ReadFile("../media/testdata/wa-main-320x212.h264")
	if err != nil {
		t.Fatal(err)
	}
	aus := media.SplitAccessUnits(data)
	if len(aus) == 0 {
		t.Fatal("no access units")
	}
	for i, au := range aus {
		if got, want := media.KeyFrame(au), rtp.AUHasIDR(au); got != want {
			t.Errorf("access unit %d: KeyFrame %v, meowcaller %v", i, got, want)
		}
		if got, want := len(media.NALTypes(au)), len(rtp.SplitAnnexB(au)); got != want {
			t.Errorf("access unit %d: %d NAL units, meowcaller %d", i, got, want)
		}
	}
}

// videoSink records what the Leg passes on, in order.
type videoSink struct {
	mu     sync.Mutex
	events []string // "frame", "key frame", "on", "off"
	frames []media.VideoFrame
}

func (s *videoSink) WriteVideo(f media.VideoFrame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if media.KeyFrame(f.AU) {
		s.events = append(s.events, "key frame")
	} else {
		s.events = append(s.events, "frame")
	}
	s.frames = append(s.frames, f)
}

func (s *videoSink) SetVideoActive(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.events = append(s.events, map[bool]string{true: "on", false: "off"}[on])
}

func (s *videoSink) got() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.events)
}

// mainClip is the WhatsApp-shaped test clip's access units: IDRs at 0 and 60.
func mainClip(t *testing.T) [][]byte {
	t.Helper()
	data, err := os.ReadFile("../media/testdata/wa-main-320x212.h264")
	if err != nil {
		t.Fatal(err)
	}
	return media.SplitAccessUnits(data)
}

// The peer's frames are counted by media.KeyFrame and passed on with the RTP time and
// the Leg's best orientation: the per-packet value, else the last stanza's, else -1.
func TestLegVideoFrames(t *testing.T) {
	var logs bytes.Buffer
	l, _ := newFakeCallLeg(&fakeCall{}, zerolog.New(&logs))
	aus := mainClip(t)
	at := time.Unix(1000, 0)
	frame := func(i, rtpOrientation int, after time.Duration) {
		at = at.Add(after)
		l.videoFrame(at, meowcaller.ParticipantVideoFrame{AccessUnit: aus[i], RTPTimestamp: uint32(6000 * i),
			Orientation: rtpOrientation, SSRC: 7})
	}

	frame(0, -1, 0) // before SendVideoTo: dropped, but counted
	sink := &videoSink{}
	l.SendVideoTo(sink)
	frame(1, -1, 66*time.Millisecond)
	l.videoState(meowcaller.VideoState{Active: true, Orientation: 1, Raw: 1})
	frame(2, -1, 300*time.Millisecond)
	frame(3, 2, 66*time.Millisecond)
	frame(4, 2, 66*time.Millisecond)

	s := l.VideoStats()
	first := time.Unix(1000, 0)
	size := len(aus[0]) + len(aus[1]) + len(aus[2]) + len(aus[3]) + len(aus[4])
	if s.Frames != 5 || s.Bytes != size || s.KeyFrames != 1 || s.MaxGap != 300*time.Millisecond ||
		!s.First.Equal(first) || !s.FirstKey.Equal(first) || !s.Last.Equal(at) || s.States != 1 || s.LastRaw != 1 ||
		s.RTPOrientation != 2 || s.StanzaOrientation != 1 || s.Orientation != 2 || s.CameraOff {
		t.Errorf("stats %+v", s)
	}
	var orientations []int
	for i, f := range sink.frames { // frames 1-4 of the clip
		orientations = append(orientations, f.Orientation)
		if !bytes.Equal(f.AU, aus[i+1]) || f.RTPTime != uint32(6000*(i+1)) {
			t.Errorf("sink frame %d: RTP time %d, or not the clip's access unit %d", i, f.RTPTime, i+1)
		}
	}
	if want := []int{-1, 3, 2, 2}; !slices.Equal(orientations, want) {
		t.Errorf("orientations %v, want %v", orientations, want)
	}
	if n := strings.Count(logs.String(), "whatsapp video started"); n != 1 {
		t.Errorf("%d start lines", n)
	}
	if n := strings.Count(logs.String(), "whatsapp video orientation"); n != 2 { // -1 → 3 → 2
		t.Errorf("%d orientation lines:\n%s", n, logs.String())
	}

	// The next take has only what came since; the times and last values are kept.
	frame(5, 2, time.Second)
	s = l.VideoStats()
	if s.Frames != 1 || s.KeyFrames != 0 || s.MaxGap != time.Second || s.States != 0 || !s.First.Equal(first) ||
		!s.FirstKey.Equal(first) || !s.Last.Equal(at) || s.LastRaw != 1 || s.Orientation != 2 || s.StanzaOrientation != 1 {
		t.Errorf("second take %+v", s)
	}
	l.SendVideoTo(nil)
	frame(6, 2, 66*time.Millisecond)
	if len(sink.frames) != 5 { // 1-5
		t.Errorf("%d frames reached the sink after SendVideoTo(nil)", len(sink.frames))
	}
}

// The raw states (D17): 0 and 6 are off, 1, 3, 4 and 11 on, the others say nothing; the
// state reaches the sink before a frame that follows the stanza.
func TestLegPeerCameraState(t *testing.T) {
	l, _ := newFakeLeg()
	sink := &videoSink{}
	l.SendVideoTo(sink)
	aus := mainClip(t)
	for _, raw := range []int{0, 1, 3, 4, 5, 6, 8, 11} {
		l.videoState(meowcaller.VideoState{Raw: raw})
	}
	if got, want := sink.got(), []string{"off", "on", "on", "on", "off", "on"}; !slices.Equal(got, want) {
		t.Errorf("raw 0 1 3 4 5 6 8 11 → %v, want %v", got, want)
	}
	if s := l.VideoStats(); s.States != 8 || !s.CameraOff || s.LastRaw != 11 {
		t.Errorf("stats %+v", s)
	}
	if s := l.VideoStats(); s.CameraOff {
		t.Error("CameraOff kept across takes")
	}

	// A 6, then the phone switches on again with an 11 and no 1, then its IDR.
	sink = &videoSink{}
	l.SendVideoTo(sink)
	l.videoState(meowcaller.VideoState{Raw: 6})
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	l.videoFrame(time.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: aus[0], Orientation: -1})
	if got, want := sink.got(), []string{"off", "on", "key frame"}; !slices.Equal(got, want) {
		t.Errorf("6, 11, IDR → %v, want %v", got, want)
	}
}

// A stanza without device_orientation (meowcaller reports -1) keeps the last real
// value: a camera-off stanza must not turn an upright phone's 1 into 0, "no turn".
func TestLegStanzaOrientationKept(t *testing.T) {
	l, _ := newFakeLeg()
	sink := &videoSink{}
	l.SendVideoTo(sink)
	aus := mainClip(t)
	l.videoState(meowcaller.VideoState{Active: true, Orientation: 1, Raw: 1})
	l.videoState(meowcaller.VideoState{Orientation: -1, Raw: 0})
	l.videoState(meowcaller.VideoState{Active: true, Orientation: -1, Raw: 1})
	l.videoFrame(time.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: aus[0], Orientation: -1})
	if s := l.VideoStats(); s.StanzaOrientation != 1 || s.Orientation != 3 {
		t.Errorf("stanza orientation %d, best %d, want 1 and 3", s.StanzaOrientation, s.Orientation)
	}
	if o := sink.frames[0].Orientation; o != 3 {
		t.Errorf("frame orientation %d, want 3", o)
	}
}

// waitCalls waits until f has recorded n calls and returns them.
func waitCalls(t *testing.T, f *fakeCall, n int) []string {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); len(f.got()) < n; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %d calls, have %v", n, f.got())
		}
	}
	return f.got()
}

// D18 per mode: a video call gets the mode's stanza when its media flows, a voice call
// none; an accepted switch to video gets AcceptVideo and then the mode's stanza, in
// order, on the stanza goroutine.
func TestLegCamera(t *testing.T) {
	for _, c := range []struct {
		mode             Camera
		atReady, upgrade []string
	}{
		{CameraMute, []string{"video enabled false"}, []string{"accept video", "video enabled false"}},
		{CameraStop, []string{"stop video"}, []string{"accept video", "stop video"}},
		{CameraNone, nil, []string{"accept video"}},
		{CameraOn, nil, []string{"accept video", "video enabled true"}},
	} {
		for _, video := range []bool{true, false} {
			l, f := newFakeCallLeg(&fakeCall{video: video}, zerolog.Nop())
			l.SetCamera(c.mode)
			ready := time.Unix(1000, 0)
			l.mediaReady(ready)
			l.mediaReady(ready.Add(time.Second)) // once only
			// The switch is queued after the ready stanza, so the two come in this order.
			l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
			var want []string
			if video {
				want = slices.Clone(c.atReady)
			}
			want = append(want, c.upgrade...)
			if got := waitCalls(t, f, len(want)); !slices.Equal(got, want) {
				t.Errorf("%s, video call %v: %v, want %v", c.mode, video, got, want)
			}
			s := l.VideoStats()
			if s.Upgrades != 1 || s.VideoOn.IsZero() || (video && !s.VideoOn.Equal(ready)) || s.VideoCall != video {
				t.Errorf("%s, video call %v: upgrades %d, video on %v, VideoCall %v", c.mode, video, s.Upgrades,
					s.VideoOn, s.VideoCall)
			}
			if s := l.VideoStats(); s.VideoCall != video {
				t.Errorf("%s, video call %v: VideoCall not kept", c.mode, video)
			}
			l.finish("test over")
		}
	}
	if DefaultCamera != CameraStop {
		t.Errorf("the default camera is %s", DefaultCamera) // m6-plan D18, as S0 block 1a picked it
	}
	l, _ := newFakeCallLeg(&fakeCall{video: true}, zerolog.Nop())
	l.RefuseVideo() // D21's voice: the mute row above
	if l.camera != CameraMute {
		t.Errorf("after RefuseVideo the camera is %s", l.camera)
	}
}

// A failed AcceptVideo applies no camera mode and counts no switch.
func TestLegUpgradeFails(t *testing.T) {
	l, f := newFakeCallLeg(&fakeCall{acceptErr: errors.New("offline")}, zerolog.Nop())
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 3})
	l.videoState(meowcaller.VideoState{Raw: 1})
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	waitCalls(t, f, 2)
	time.Sleep(20 * time.Millisecond) // a camera stanza would follow at once
	if got := f.got(); !slices.Equal(got, []string{"accept video", "accept video"}) {
		t.Errorf("calls %v", got)
	}
	if s := l.VideoStats(); s.Upgrades != 0 || !s.VideoOn.IsZero() {
		t.Errorf("stats %+v", s)
	}
}

// Nothing is sent once the call is over.
func TestLegStanzasStopAtEnd(t *testing.T) {
	l, f := newFakeCallLeg(&fakeCall{video: true}, zerolog.Nop())
	l.finish("hung up by the peer")
	l.mediaReady(time.Now())
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	time.Sleep(20 * time.Millisecond)
	if got := f.got(); len(got) != 0 {
		t.Errorf("sent after the end: %v", got)
	}
}

// The stanza queue runs a goroutine only while it has stanzas to send: a Leg whose call
// never ends (an unanswered call the bridge left, D7, whose terminate never comes) must
// not be kept alive by an idle goroutine.
func TestLegStanzaQueueIdle(t *testing.T) {
	before := runtime.NumGoroutine()
	legs := make([]*Leg, 50)
	for i := range legs {
		legs[i], _ = newFakeLeg()
	}
	if n := runtime.NumGoroutine() - before; n > 5 {
		t.Errorf("%d goroutines for %d idle legs", n, len(legs))
	}
	l, f := newFakeLeg()
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11})
	waitCalls(t, f, 2) // accept video, our camera off
	for deadline := time.Now().Add(time.Second); l.stanzas.busy(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the stanza goroutine is still running with nothing to send")
		}
	}
	l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11}) // a new one starts
	waitCalls(t, f, 4)
}

func TestLegRequestKeyframe(t *testing.T) {
	l, f := newFakeLeg()
	l.RequestKeyframe()
	l.RequestKeyframe()
	f.keyframeErr = errors.New("meowcaller: call is not active")
	l.RequestKeyframe() // not passed on: not counted
	if got := f.got(); len(got) != 3 || got[0] != "keyframe" {
		t.Errorf("calls %v", got)
	}
	if s := l.VideoStats(); s.KeyframeRequests != 2 {
		t.Errorf("%d requests counted, want 2", s.KeyframeRequests)
	}
}

// orientation: the RTP value first, then the stanza's converted to the RTP scale, through
// turns (block 1b's values); an RTP value outside 0-3 or an unmeasured stanza value is unknown.
func TestOrientation(t *testing.T) {
	for _, tc := range []struct{ rtp, stanza, want int }{
		{-1, -1, -1}, {0, 4, 0}, {1, -1, 3}, {2, 1, 2}, {3, 2, 1}, {4, 1, -1},
		{-1, 1, 3}, {-1, 2, 0}, {-1, 4, 2}, {-1, 0, -1}, {-1, 3, -1}, {-1, 8, -1},
	} {
		if got := orientation(tc.rtp, tc.stanza); got != tc.want {
			t.Errorf("orientation(%d, %d) = %d, want %d", tc.rtp, tc.stanza, got, tc.want)
		}
	}
}
