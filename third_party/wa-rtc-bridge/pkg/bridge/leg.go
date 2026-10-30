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

// Connect glues two legs: each plays the other's AudioOut.
func Connect(a, b Leg) {
	a.Play(b.AudioOut())
	b.Play(a.AudioOut())
}
