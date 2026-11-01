package media

import (
	"sync"
	"testing"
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
