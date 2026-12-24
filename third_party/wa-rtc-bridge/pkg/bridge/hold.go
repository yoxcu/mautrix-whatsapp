package bridge

import (
	"fmt"
	"time"

	"maunium.net/go/mautrix/event"

	"wa-rtc-bridge/pkg/logid"
)

// The hold (D75). An answered call whose last human membership ended was hung up, or that
// human lost the connection: the homeserver sends the same leave for both. LiveKit tells
// them apart (MatrixCall.HungUp), before or after the leave. Unless it says "hung up" the
// far call is held for CallOptions.Hold: a human who comes back resumes it. The one state
// is out.Lost: set while the call is held, and still set when it ended held.

const (
	// DefaultHold is how long a call is held for a human who lost the connection. It
	// starts at the leave, which comes up to rtc.DelayedLeave (or the client's own delay)
	// after the loss.
	DefaultHold = 30 * time.Second

	reasonEveryoneLeft = "everyone left the Matrix call"
)

// held reports whether the call is on hold.
func (r *callState) held() bool { return !r.out.Lost.IsZero() }

// release ends the hold without ending the call, and returns how long it was.
func (r *callState) release(now time.Time) time.Duration {
	if !r.held() {
		return 0
	}
	d := now.Sub(r.out.Lost)
	r.out.Lost, r.holdC = time.Time{}, nil
	r.totals.held += d
	return d
}

// hungUp ends the call: the last human left on purpose, or left the room.
func (r *callState) hungUp() {
	r.release(time.Now())
	r.end(Answered, reasonEveryoneLeft, nil)
}

// nobodyLeft is an answered call without an active human membership: hung up, or held.
func (r *callState) nobodyLeft(now time.Time) {
	switch {
	case r.call.HungUp(r.members[r.lastLeft].Identity):
		r.hungUp()
	case !r.held():
		r.out.Lost, r.holdC = now, time.After(r.o.Hold)
		r.totals.holds++
		r.log.Info().Str("user", logid.Mask(string(r.members[r.lastLeft].Sender))).Float64("for_s", r.o.Hold.Seconds()).
			Msg("nobody is left in the Matrix call and nobody hung up (yet): holding the " + r.o.Network.Name + " call")
		r.pauseFar(true)
	}
}

// resume ends the hold: a human is back. The watchdog did not run meanwhile, and starts
// anew: the far side may have stopped sending while it heard nothing from us.
func (r *callState) resume(now time.Time) {
	d := r.release(now)
	r.lastAudio = now
	r.pauseFar(false)
	r.log.Info().Float64("held_s", d.Seconds()).Msg("back in the Matrix call: resuming the " + r.o.Network.Name + " call")
}

// pauseFar pauses or resumes what the far side gets, if its leg can and the options want it.
func (r *callState) pauseFar(paused bool) {
	if far, ok := r.far.(Pausable); ok && !r.o.NoHoldPause {
		far.PauseMedia(paused)
	}
}

// recheck runs on a goodbye in LiveKit and at the end of the hold (over), after the events
// that already wait: a human who is back by one of them keeps the call.
func (r *callState) recheck(events <-chan *event.Event, over bool) {
	if !r.held() {
		return
	}
	for waiting := true; waiting; {
		select {
		case evt, ok := <-events:
			if waiting = ok; ok {
				r.event(evt, time.Now())
			}
		default:
			waiting = false
		}
	}
	switch {
	case !r.held():
	case over:
		r.end(Answered, fmt.Sprintf("connection lost: nobody came back to the Matrix call within %s", r.o.Hold), nil)
	default:
		r.nobodyLeft(time.Now())
	}
}

// endedAfter is the end notices' text on an answered call's length.
func (r *callState) endedAfter() string {
	s := "ended after " + minSec(r.out.Ended.Sub(r.out.Answered))
	if r.held() {
		s += " (your connection was lost)"
	}
	return s
}
