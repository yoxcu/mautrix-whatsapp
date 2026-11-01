// Package bridge glues two call legs together and runs the call state machine.
package bridge

import "wa-rtc-bridge/pkg/media"

// Leg is one side of a bridged call (design §3). Constructors differ per network; the
// glue only sees this. Each leg pulls what it sends from its peer's AudioOut at its own
// pace, so there is one buffer per direction (design §2).
type Leg interface {
	Play(src media.Source)  // what this leg sends to its far side, pulled at the leg's own pace; nil = silence
	AudioOut() media.Source // audio received from its far side (already mixed); exactly one puller
	Hangup(reason string)
	Done() <-chan struct{} // closed exactly once, after which EndReason is final
	EndReason() string
}

// Video is optional plumbing next to Leg (m6-plan V1, D19): a leg that receives video
// is a VideoSource, one that can send it a VideoTarget, and Connect wires a source to
// a target. In M6 only WhatsApp → Matrix exists (wa.Leg → matrixCall).

// VideoSource is a leg that receives video from its far side (wa.Leg).
type VideoSource interface {
	SendVideoTo(sink media.VideoSink) // where this leg's received video goes; nil = drop
	RequestKeyframe()                 // asks the far side for an IDR soon; never blocks
	// VideoStats are the counters since the previous call; one taker per leg (the
	// state machine, or wa-test).
	VideoStats() media.VideoRxStats
	// RefuseVideo tells the far side that this call takes no video (VideoNone), before
	// its media starts: for WhatsApp the phone then turns the call to voice.
	RefuseVideo()
}

// VideoTarget is a leg that can send video to its far side (matrixCall).
type VideoTarget interface {
	// VideoIn is where video for the far side is written; the leg calls
	// requestKeyframe (which must not block) when its far side needs an IDR.
	VideoIn(requestKeyframe func()) media.VideoSink
}

// Connect glues two legs: each plays the other's AudioOut, and video goes from a
// VideoSource to a VideoTarget in either direction.
func Connect(a, b Leg) {
	a.Play(b.AudioOut())
	b.Play(a.AudioOut())
	connectVideo(a, b)
	connectVideo(b, a)
}

// connectVideo sends from's video to to, if from is a VideoSource and to a VideoTarget.
func connectVideo(from, to Leg) {
	src, ok := from.(VideoSource)
	if !ok {
		return
	}
	if dst, ok := to.(VideoTarget); ok {
		src.SendVideoTo(dst.VideoIn(src.RequestKeyframe))
	}
}

// disconnectVideo drops from's video from now on, if it is a VideoSource.
func disconnectVideo(from Leg) {
	if src, ok := from.(VideoSource); ok {
		src.SendVideoTo(nil)
	}
}
