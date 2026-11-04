package media

import (
	"sync"
	"testing"
	"time"
)

// videoRecorder is a VideoSink that keeps what it was given.
type videoRecorder struct {
	frames []VideoFrame
	active []bool
}

func (r *videoRecorder) WriteVideo(f VideoFrame) { r.frames = append(r.frames, f) }
func (r *videoRecorder) SetVideoActive(on bool)  { r.active = append(r.active, on) }

func TestVideoSwitch(t *testing.T) {
	var s VideoSwitch
	s.WriteVideo(VideoFrame{RTPTime: 1}) // none set: dropped
	s.SetVideoActive(false)
	a, b := &videoRecorder{}, &videoRecorder{}
	s.Set(a)
	s.WriteVideo(VideoFrame{RTPTime: 2, Orientation: 1})
	s.SetVideoActive(true)
	s.Set(b)
	s.WriteVideo(VideoFrame{RTPTime: 3})
	s.Set(nil)
	s.WriteVideo(VideoFrame{RTPTime: 4})
	s.SetVideoActive(false)
	if len(a.frames) != 1 || a.frames[0].RTPTime != 2 || a.frames[0].Orientation != 1 ||
		len(a.active) != 1 || !a.active[0] {
		t.Errorf("first sink got %+v, %v", a.frames, a.active)
	}
	if len(b.frames) != 1 || b.frames[0].RTPTime != 3 || len(b.active) != 0 {
		t.Errorf("second sink got %+v, %v", b.frames, b.active)
	}
}

// A replaced sink is not called once Set returns; run with -race.
func TestVideoSwitchConcurrentSet(t *testing.T) {
	var s VideoSwitch
	var wg sync.WaitGroup
	wg.Go(func() {
		for range 1000 {
			s.WriteVideo(VideoFrame{})
			s.SetVideoActive(true)
		}
	})
	for range 100 {
		s.Set(&videoRecorder{})
	}
	wg.Wait()
	old := &videoRecorder{}
	s.Set(old)
	s.Set(&videoRecorder{})
	s.WriteVideo(VideoFrame{})
	if len(old.frames) != 0 {
		t.Error("replaced sink was written")
	}
}

// Seal tells the sink its camera is off, then drops everything, also a later Set's sink;
// a second Seal changes nothing.
func TestVideoSwitchSeal(t *testing.T) {
	var s VideoSwitch
	a, later := &videoRecorder{}, &videoRecorder{}
	s.Set(a)
	s.WriteVideo(VideoFrame{RTPTime: 1})
	s.Seal()
	s.WriteVideo(VideoFrame{RTPTime: 2})
	s.SetVideoActive(true)
	s.Set(later)
	s.WriteVideo(VideoFrame{RTPTime: 3})
	s.SetVideoActive(true)
	s.Seal()
	if len(a.frames) != 1 || a.frames[0].RTPTime != 1 || len(a.active) != 1 || a.active[0] {
		t.Errorf("the sink got %+v, %v; want frame 1, then off", a.frames, a.active)
	}
	if len(later.frames) != 0 || len(later.active) != 0 {
		t.Errorf("a sink set after Seal got %+v, %v", later.frames, later.active)
	}
	var empty VideoSwitch // nothing set: nothing to tell
	empty.Seal()
	empty.WriteVideo(VideoFrame{})
}

// Kept keeps the times, the last values, VideoCall and Upgrades, and zeroes the counters.
func TestVideoRxStatsKept(t *testing.T) {
	at := time.Unix(1000, 0)
	s := VideoRxStats{Frames: 3, Bytes: 9, KeyFrames: 1, MaxGap: time.Second, First: at, FirstKey: at.Add(1),
		Last: at.Add(2), VideoOn: at.Add(3), VideoCall: true, Upgrades: 2, Orientation: 1, RTPOrientation: 1,
		StanzaOrientation: 3, States: 4, LastRaw: 6, CameraOff: true, KeyframeRequests: 5}
	want := VideoRxStats{First: at, FirstKey: at.Add(1), Last: at.Add(2), VideoOn: at.Add(3), VideoCall: true,
		Upgrades: 2, Orientation: 1, RTPOrientation: 1, StanzaOrientation: 3, LastRaw: 6}
	if got := s.Kept(); got != want {
		t.Errorf("Kept() = %+v, want %+v", got, want)
	}
}
