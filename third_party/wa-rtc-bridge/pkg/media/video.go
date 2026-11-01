package media

import (
	"sync"
	"time"
)

// Video is encoded H.264 passed through, not decoded (M6a): a leg that receives video
// pushes access units into a VideoSink, the next to Sink for audio. Unlike audio there
// is no pull side and no clock: frames go on as they arrive.

// VideoFrame is one H.264 access unit as a leg received it: Annex-B with start codes,
// whole. After a loss meowcaller withholds frames until an IDR; the first frames of a
// stream may still precede the first IDR, so a sink decodes from a key frame on
// (KeyFrame).
type VideoFrame struct {
	AU      []byte    // owned by the receiver; never written after WriteVideo
	RTPTime uint32    // the sender's 90 kHz RTP timestamp
	At      time.Time // arrival
	// Orientation is the clockwise quarter turns (0-3) that show the frame upright, -1
	// unknown: the leg's best value (pkg/wa decides it).
	Orientation int
}

// VideoSink is pushed encoded video. Its methods never block.
type VideoSink interface {
	WriteVideo(f VideoFrame)
	// SetVideoActive passes on the far side's camera state from signalling: false = it
	// went off, true = it is on again. Frames decide when a picture shows.
	SetVideoActive(on bool)
}

// VideoSwitch is a VideoSink that forwards to whichever VideoSink was set last; with
// none it drops. The video analogue of Switch: a producer wired once (a leg) follows a
// consumer that comes later (the LiveKit track). The zero value is ready to use; safe
// from any goroutine.
type VideoSwitch struct {
	mu  sync.Mutex // held across the call, so a replaced sink is never written again
	dst VideoSink
}

// Set makes dst the sink from the next call on; nil = drop. Once Set returns, the
// previous sink is not called any more.
func (s *VideoSwitch) Set(dst VideoSink) {
	s.mu.Lock()
	s.dst = dst
	s.mu.Unlock()
}

// WriteVideo implements VideoSink.
func (s *VideoSwitch) WriteVideo(f VideoFrame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dst != nil {
		s.dst.WriteVideo(f)
	}
}

// SetVideoActive implements VideoSink.
func (s *VideoSwitch) SetVideoActive(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dst != nil {
		s.dst.SetVideoActive(on)
	}
}

// VideoRxStats are a video source's counters since the previous take; the times, the
// last values, VideoCall and Upgrades are kept across takes (Kept).
type VideoRxStats struct {
	Frames, Bytes, KeyFrames int
	MaxGap                   time.Duration // longest pause between two frames, ending in this interval
	First, FirstKey, Last    time.Time     // the call's first frame, first key frame and latest frame
	// VideoOn is when the peer's video could start: the media start of a video call,
	// or the first accepted switch to video. The verdict's start check counts from it.
	VideoOn           time.Time
	VideoCall         bool // a video call from its offer; else VideoOn, if set, is the first accepted switch
	Upgrades          int  // accepted switches to video
	Orientation       int  // the last frame's VideoFrame.Orientation (the leg's best value), -1 no frame yet
	RTPOrientation    int  // the last per-packet value, -1 none seen (raw, for the verdict)
	StanzaOrientation int  // the last stanza's device_orientation, -1 none seen (raw)
	States            int  // <video> state stanzas from the peer
	LastRaw           int  // the last stanza's raw state, -1 none yet
	CameraOff         bool // a camera-off stanza (raw 0 or 6) came in this interval
	KeyframeRequests  int  // RequestKeyframe calls passed on to the far side
}

// Kept is what a source's next take starts from: the fields kept across takes, with
// every counter zero.
func (s VideoRxStats) Kept() VideoRxStats {
	return VideoRxStats{First: s.First, FirstKey: s.FirstKey, Last: s.Last, VideoOn: s.VideoOn, VideoCall: s.VideoCall,
		Upgrades: s.Upgrades, Orientation: s.Orientation, RTPOrientation: s.RTPOrientation,
		StanzaOrientation: s.StanzaOrientation, LastRaw: s.LastRaw}
}
