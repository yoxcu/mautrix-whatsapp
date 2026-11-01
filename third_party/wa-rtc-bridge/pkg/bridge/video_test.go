package bridge

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"wa-rtc-bridge/pkg/lk"
	"wa-rtc-bridge/pkg/matrix/rtc"
	"wa-rtc-bridge/pkg/media"
	"wa-rtc-bridge/pkg/rotate"
)

// videoWA is a fakeWA that is a VideoSource.
type videoWA struct {
	*fakeWA
	stats media.VideoRxStats // what every VideoStats returns

	vmu      sync.Mutex
	sink     media.VideoSink // the last SendVideoTo's
	sends    int             // SendVideoTo calls
	requests int             // RequestKeyframe calls
}

func (w *videoWA) SendVideoTo(sink media.VideoSink) {
	w.vmu.Lock()
	defer w.vmu.Unlock()
	w.sink = sink
	w.sends++
}

func (w *videoWA) RequestKeyframe() {
	w.vmu.Lock()
	defer w.vmu.Unlock()
	w.requests++
}

func (w *videoWA) VideoStats() media.VideoRxStats { return w.stats }
func (w *videoWA) RefuseVideo()                   { w.record("refuse video") }

func (w *videoWA) wired() (sink media.VideoSink, sends, requests int) {
	w.vmu.Lock()
	defer w.vmu.Unlock()
	return w.sink, w.sends, w.requests
}

// videoCall is a fakeCall that is a VideoTarget; VideoIn hands out in.
type videoCall struct {
	*fakeCall
	in frames

	vmu       sync.Mutex
	requester func() // the last VideoIn's
}

func (c *videoCall) VideoIn(requestKeyframe func()) media.VideoSink {
	c.vmu.Lock()
	defer c.vmu.Unlock()
	c.requester = requestKeyframe
	return &c.in
}

func (c *videoCall) request() {
	c.vmu.Lock()
	f := c.requester
	c.vmu.Unlock()
	f()
}

// frames is a VideoSink that counts what it got.
type frames struct {
	mu     sync.Mutex
	n      int
	active []bool
}

func (f *frames) WriteVideo(media.VideoFrame) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.n++
}

func (f *frames) SetVideoActive(on bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.active = append(f.active, on)
}

func (f *frames) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.n
}

// withVideo makes the run's WhatsApp leg a VideoSource and its Matrix call a VideoTarget.
func (r *run) withVideo() (*videoWA, *videoCall) {
	r.video = &videoWA{fakeWA: r.wa}
	c := &videoCall{fakeCall: r.call}
	r.room.as = c
	return r.video, c
}

// Connect wires video from a VideoSource to a VideoTarget, in either order, and only
// when both halves exist (m6-plan V1: every other leg is untouched).
func TestConnectVideo(t *testing.T) {
	w, c := &videoWA{fakeWA: newFakeWA()}, &videoCall{fakeCall: newFakeCall()}
	Connect(w, c.fakeCall) // no VideoTarget
	Connect(w.fakeWA, c)   // no VideoSource
	if _, sends, _ := w.wired(); sends != 0 || c.requester != nil {
		t.Fatalf("wired without both halves: %d sends, requester %v", sends, c.requester != nil)
	}
	for _, order := range []string{"wa first", "matrix first"} {
		w, c := &videoWA{fakeWA: newFakeWA()}, &videoCall{fakeCall: newFakeCall()}
		if order == "wa first" {
			Connect(w, c)
		} else {
			Connect(c, w)
		}
		sink, sends, _ := w.wired()
		if sends != 1 || sink != &c.in {
			t.Fatalf("%s: %d sends, sink %v", order, sends, sink)
		}
		c.request() // the camera track's keyframe request reaches the WhatsApp leg
		if _, _, requests := w.wired(); requests != 1 {
			t.Errorf("%s: %d keyframe requests", order, requests)
		}
		disconnectVideo(w)
		if sink, sends, _ := w.wired(); sends != 2 || sink != nil {
			t.Errorf("%s: after disconnect %d sends, sink %v", order, sends, sink)
		}
	}
	disconnectVideo(newFakeWA()) // not a VideoSource: nothing
}

// Inbound wires the video at setup, before the answer, and an unanswered call's leave
// unwires it; answered, the stats carry WAVideo and the call over line the video fields.
func TestInboundVideo(t *testing.T) {
	t.Run("unanswered", func(t *testing.T) {
		o := options()
		o.RingTimeout = 50 * time.Millisecond
		r := newRun()
		w, c := r.withVideo()
		r.start(o)
		r.rang(t)
		if sink, sends, _ := w.wired(); sends != 1 || sink != &c.in {
			t.Errorf("before the answer: %d sends, sink %v", sends, sink)
		}
		check(t, r.wait(t), Missed, "nobody joined")
		if sink, sends, _ := w.wired(); sends != 2 || sink != nil {
			t.Errorf("after leave: %d sends, sink %v", sends, sink)
		}
	})
	t.Run("answered", func(t *testing.T) {
		o, logs := logged()
		r := newRun()
		w, _ := r.withVideo()
		w.stats = media.VideoRxStats{Frames: 30, KeyFrames: 2, MaxGap: 300 * time.Millisecond, Orientation: 1,
			States: 1, Upgrades: 1, KeyframeRequests: 4}
		r.call.stats.LK.Video = lk.VideoStats{Published: true, Bound: true, Frames: 28, DroppedKey: 1, DroppedOff: 1,
			DroppedOverflow: 1, Errors: 1, SPSInserted: 1, KeyframeRequests: 3, Subscribed: true}
		r.call.stats.Rotate = rotate.Stats{Frames: 25, Starts: 1, Dropped: 2}
		r.start(o)
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "answer", func() bool { return strings.Contains(strings.Join(r.wa.calls(), " "), "answer") })
		r.wa.end("hung up by the peer")
		check(t, r.wait(t), Answered, "hung up by the peer")

		r.mu.Lock()
		got := r.stats[len(r.stats)-1].WAVideo
		r.mu.Unlock()
		if got != w.stats {
			t.Errorf("Stats.WAVideo = %+v", got)
		}
		line := logs.line("call over")
		for key, want := range map[string]any{"lk_camera_published": true, "lk_camera_bound": true,
			"video_frames": 30.0, "video_key_frames": 2.0, "video_max_gap_s": 0.3, "orientation": 1.0,
			"video_states": 1.0, "video_upgrades": 1.0, "lk_video_frames": 28.0, "lk_video_dropped": 4.0,
			"lk_sps_inserted": 1.0, "lk_keyframe_requests": 3.0, "video_keyframe_requests": 4.0,
			"lk_camera_subscribed": true, "rotate_frames": 25.0, "rotate_starts": 1.0, "rotate_dropped": 2.0} {
			if line[key] != want {
				t.Errorf("call over %s = %v, want %v", key, line[key], want)
			}
		}
		if _, ok := line["rotate_failed"]; ok {
			t.Errorf("rotate_failed without a failure: %v", line)
		}
	})
	t.Run("upright", func(t *testing.T) { // frames, none turned: no rotate fields
		o, logs := logged()
		r := newRun()
		w, _ := r.withVideo()
		w.stats = media.VideoRxStats{Frames: 30, KeyFrames: 2}
		r.start(o)
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "answer", func() bool { return strings.Contains(strings.Join(r.wa.calls(), " "), "answer") })
		r.wa.end("hung up by the peer")
		r.wait(t)
		line := logs.line("call over")
		for _, key := range []string{"rotate_frames", "rotate_starts", "rotate_dropped", "rotate_failed"} {
			if _, ok := line[key]; ok {
				t.Errorf("%s on a call that needed no turn: %v", key, line)
			}
		}
	})
	t.Run("rotate failed", func(t *testing.T) { // ffmpeg missing: no start, the failure shows
		o, logs := logged()
		r := newRun()
		w, _ := r.withVideo()
		w.stats = media.VideoRxStats{Frames: 30, KeyFrames: 2}
		r.call.stats.Rotate = rotate.Stats{Dropped: 1, Failed: true}
		r.start(o)
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "answer", func() bool { return strings.Contains(strings.Join(r.wa.calls(), " "), "answer") })
		r.wa.end("hung up by the peer")
		r.wait(t)
		line := logs.line("call over")
		if line["rotate_failed"] != true || line["rotate_starts"] != 0.0 || line["rotate_dropped"] != 1.0 {
			t.Errorf("call over: %v", line)
		}
	})
}

// A voice call (no frames) logs only whether the camera was published and bound.
func TestCallOverWithoutVideo(t *testing.T) {
	o, logs := logged()
	r := newRun()
	r.withVideo()
	r.call.stats.LK.Video = lk.VideoStats{Published: true, Bound: true}
	r.start(o)
	r.rang(t)
	r.events <- joined(alice, key1)
	waitFor(t, "answer", func() bool { return strings.Contains(strings.Join(r.wa.calls(), " "), "answer") })
	r.wa.end("hung up by the peer")
	r.wait(t)
	line := logs.line("call over")
	if line["lk_camera_published"] != true || line["lk_camera_bound"] != true {
		t.Errorf("camera fields missing: %v", line)
	}
	for _, key := range []string{"video_frames", "orientation", "lk_video_frames", "lk_camera_subscribed"} {
		if _, ok := line[key]; ok {
			t.Errorf("%s on a call without video frames: %v", key, line)
		}
	}
}

// Outbound wires the video at the callee's accept, with the audio.
func TestOutboundVideo(t *testing.T) {
	r := newRun()
	w, c := r.withVideo()
	r.dialOut(options(), nil, nil)
	r.rang(t)
	r.events <- joined(alice, key1)
	waitFor(t, "dial", func() bool { return r.dialled() == 1 })
	time.Sleep(20 * time.Millisecond)
	if _, sends, _ := w.wired(); sends != 0 {
		t.Fatalf("video wired before the accept (%d sends)", sends)
	}
	r.accept(t)
	if sink, sends, _ := w.wired(); sends != 1 || sink != &c.in {
		t.Errorf("after the accept: %d sends, sink %v", sends, sink)
	}
	r.wa.end("hung up by the peer")
	check(t, r.wait(t), Answered, "hung up by the peer")
}

// fakePublisher is an lk.Room's publishing part.
type fakePublisher struct {
	audioErr, videoErr error
	camera             frames
	requester          func() // PublishVideo's
	videoCalls         int
}

func (p *fakePublisher) Publish(context.Context, string, media.Source, media.Clock) error {
	return p.audioErr
}

func (p *fakePublisher) PublishVideo(_ string, requestKeyframe func()) (media.VideoSink, error) {
	p.videoCalls++
	p.requester = requestKeyframe
	if p.videoErr != nil {
		return nil, p.videoErr
	}
	return &p.camera, nil
}

// ConnectMedia publishes the camera after the microphone; frames written to VideoIn
// reach it from then on, and its keyframe requests reach VideoIn's requester. Without
// the camera the call goes on audio-only.
func TestMatrixPublishCamera(t *testing.T) {
	c, _, _ := newTestCall(t, nil, nil)
	defer c.Hangup("done")
	requests := 0
	in := c.VideoIn(func() { requests++ }) // inbound: before ConnectMedia
	in.WriteVideo(media.VideoFrame{})      // no camera yet: dropped
	p := &fakePublisher{}
	if err := c.publish(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	in.WriteVideo(media.VideoFrame{})
	in.SetVideoActive(false)
	if p.camera.count() != 1 || len(p.camera.active) != 1 {
		t.Errorf("camera got %d frames, %v", p.camera.count(), p.camera.active)
	}
	if c.rot == nil {
		t.Error("no rotate stage in front of the camera")
	}
	p.requester()
	if requests != 1 {
		t.Errorf("%d keyframe requests reached the WhatsApp side", requests)
	}

	var logs logBuf
	c, _, _ = newTestCall(t, nil, nil)
	defer c.Hangup("done")
	c.log = zerolog.New(&logs)
	p = &fakePublisher{videoErr: errors.New("no ack")}
	if err := c.publish(context.Background(), p); err != nil {
		t.Fatalf("a failed camera failed the call: %v", err)
	}
	c.VideoIn(func() {}).WriteVideo(media.VideoFrame{}) // dropped, no panic
	if logs.line("camera track not published") == nil || c.rot != nil {
		t.Errorf("no error line, or a rotate stage (%v) without a camera:\n%s", c.rot, logs.String())
	}

	c, _, _ = newTestCall(t, nil, nil)
	defer c.Hangup("done")
	p = &fakePublisher{audioErr: errors.New("closed")}
	if err := c.publish(context.Background(), p); err == nil || p.videoCalls != 0 {
		t.Errorf("microphone failed: err %v, camera published %d times", err, p.videoCalls)
	}
	c.requestKeyframe() // no VideoIn yet: nothing to ask, no panic

	// VideoNone (m6-plan D21 "voice"): the microphone only; the far side's frames drop.
	logs = logBuf{}
	c, _, _ = newTestCall(t, nil, nil)
	defer c.Hangup("done")
	c.log, c.mode = zerolog.New(&logs), VideoNone
	p = &fakePublisher{}
	if err := c.publish(context.Background(), p); err != nil || p.videoCalls != 0 {
		t.Errorf("VideoNone: err %v, camera published %d times", err, p.videoCalls)
	}
	c.VideoIn(func() {}).WriteVideo(media.VideoFrame{})
	if p.camera.count() != 0 || logs.line("no camera track: this call bridges no video") == nil ||
		logs.line("camera track not published") != nil || c.rot != nil {
		t.Errorf("VideoNone: %d frames reached a camera; logs:\n%s", p.camera.count(), logs.String())
	}
}

// VideoMode: the one mapping to an intent, and D12's mirror for incoming calls.
func TestVideoMode(t *testing.T) {
	for _, tc := range []struct {
		mode   VideoMode
		intent rtc.Intent
		name   string
	}{
		{VideoBridged, rtc.IntentAudio, "bridged"},
		{VideoCall, rtc.IntentVideo, "call"},
		{VideoNone, rtc.IntentAudio, "none"},
	} {
		if tc.mode.intent() != tc.intent || tc.mode.String() != tc.name {
			t.Errorf("%d: intent %q, name %q", tc.mode, tc.mode.intent(), tc.mode)
		}
	}
	if IncomingVideo(true) != VideoCall || IncomingVideo(false) != VideoBridged {
		t.Error("IncomingVideo does not mirror the offer")
	}
	var o CallOptions
	if o.Video != VideoBridged {
		t.Error("the zero CallOptions is not today's behaviour")
	}
}

// Each direction joins the Matrix call with the mode its options carry (m6-plan D12).
func TestJoinCallMode(t *testing.T) {
	o, logs := logged()
	o.RingTimeout = 50 * time.Millisecond
	o.Video = VideoCall
	r := newRun().start(o)
	r.rang(t)
	r.wait(t)
	if got := r.room.joinedWith(); !slices.Equal(got, []VideoMode{VideoCall}) {
		t.Errorf("inbound joined with %v", got)
	}
	if line := logs.line("joining the Matrix call"); line["video_mode"] != "call" {
		t.Errorf("inbound: joining line %v, want video_mode=call", line)
	}

	o, logs = logged()
	o.Video = VideoNone
	r = newRun().dialOut(o, nil, nil)
	r.rang(t)
	r.cancel()
	r.wait(t)
	if got := r.room.joinedWith(); !slices.Equal(got, []VideoMode{VideoNone}) {
		t.Errorf("outbound joined with %v", got)
	}
	if line := logs.line("joining the Matrix call"); line["video_mode"] != "none" {
		t.Errorf("outbound: joining line %v, want video_mode=none", line)
	}
}

// A VideoNone call refuses the far side's video when it takes its WhatsApp leg: inbound
// before the answer, outbound right after the dial; the other modes never (m6-plan B7).
func TestRefuseVideo(t *testing.T) {
	for _, mode := range []VideoMode{VideoBridged, VideoCall, VideoNone} {
		o := options()
		o.Video = mode
		r := newRun()
		w, _ := r.withVideo()
		r.start(o)
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "answer", func() bool { return slices.Contains(w.calls(), "answer") })
		r.wa.end("hung up by the peer")
		r.wait(t)
		calls := w.calls()
		refused := slices.Index(calls, "refuse video")
		if mode != VideoNone && refused >= 0 {
			t.Errorf("inbound %s: refused (%v)", mode, calls)
		}
		if mode == VideoNone && (refused < 0 || refused > slices.Index(calls, "answer")) {
			t.Errorf("inbound %s: no refusal before the answer (%v)", mode, calls)
		}
	}
	for _, mode := range []VideoMode{VideoBridged, VideoNone} {
		o := options()
		o.Video = mode
		r := newRun()
		w, _ := r.withVideo()
		r.dialOut(o, nil, nil)
		r.rang(t)
		r.events <- joined(alice, key1)
		waitFor(t, "dial", func() bool { return r.dialled() == 1 })
		if got := slices.Contains(w.calls(), "refuse video"); got != (mode == VideoNone) {
			t.Errorf("outbound %s: refused %v after the dial (%v)", mode, got, w.calls())
		}
		r.cancel()
		r.wait(t)
	}
}
