package bridge

import (
	"context"
	"fmt"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/logid"
)

// answerGoneWait is how long a failed Answer waits for the WhatsApp leg to end:
// meowcaller drops the call before it fires OnEnd, and a 1:1 Answer fails only for a
// call it has dropped.
const answerGoneWait = time.Second

// AnsweredElsewhere is an incoming WhatsApp leg's EndReason when another device of our
// own account (your phone) answered the call before we did (m5-plan R1). The call ends
// as CallerGone (Answered if we had answered but our accept had not gone out yet), with
// its own end notice.
const AnsweredElsewhere = "answered on another device"

// InboundLeg is an incoming WhatsApp call (*wa.Leg implements it).
type InboundLeg interface {
	WALeg
	Answer() error
	Reject() error
}

// RunInbound runs one incoming call to its end (m3-plan §1 steps 2-7) and returns how it
// went. events carries the call room's timeline and state events as they arrive (from
// /sync standalone, from bridgev2 in M5); the caller filters them to the room, sends
// non-blocking into a buffered channel (so a human joining during the setup is kept)
// and may close it. This goroutine owns every transition (design §5); the legs are torn
// down from here, never from their callbacks.
func RunInbound(ctx context.Context, leg InboundLeg, room MatrixRoom, events <-chan *event.Event, o CallOptions) Outcome {
	in := &inbound{leg: leg}
	in.callState = newCallState(ctx, room, o, in)
	in.attach(leg, nil)
	// Joining takes seconds: check before and after it that the caller is still there.
	return in.run("Incoming WhatsApp call from "+in.o.Peer, events, func() bool {
		if in.callerGone(0) || !in.join() {
			return false
		}
		Connect(leg, in.call)
		in.snapshot()
		return !in.callerGone(0) && in.start()
	})
}

// inbound is RunInbound's direction: it answers WhatsApp for the first joiner.
type inbound struct {
	*callState
	leg InboundLeg
}

// callerGone ends the call as caller gone if the WhatsApp leg has ended or ends
// within wait.
func (in *inbound) callerGone(wait time.Duration) bool {
	select {
	case <-in.leg.Done():
	default:
		if wait <= 0 {
			return false
		}
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case <-in.leg.Done():
		case <-t.C:
			return false
		}
	}
	in.waEnded()
	return true
}

// firstJoin answers WhatsApp for the first human in the call.
func (in *inbound) firstJoin(now time.Time) {
	in.out.FirstJoin = now
	if err := in.leg.Answer(); err != nil {
		if !in.callerGone(answerGoneWait) {
			in.fail(fmt.Errorf("answering the WhatsApp call: %w", err))
		}
		return
	}
	in.answer(time.Now())
	in.log.Info().Float64("after_join_s", in.out.Answered.Sub(now).Seconds()).Msg("answered the WhatsApp call")
	in.bridged() // Connect ran before the snapshot
}

// declined rejects the WhatsApp call.
func (in *inbound) declined(by id.UserID) {
	in.log.Info().Str("user", logid.Mask(string(by))).Msg("ring declined: rejecting the WhatsApp call")
	// Reject closes the leg's Done before it returns: that is our decline, not the
	// caller leaving, and the loop ends before it could read it. Unless your phone took
	// the call meanwhile: then nothing was rejected.
	var err error
	if rerr := in.leg.Reject(); rerr != nil {
		err = fmt.Errorf("rejecting the WhatsApp call: %w", rerr)
	}
	if in.leg.EndReason() == AnsweredElsewhere {
		in.waEnded()
		return
	}
	in.end(Declined, "declined by "+logid.Mask(string(by)), err)
}

func (in *inbound) timedOut() {
	in.end(Missed, fmt.Sprintf("nobody joined within %s", in.o.RingTimeout), nil)
}

func (in *inbound) waEnded() { in.end(CallerGone, "whatsapp: "+in.leg.EndReason(), nil) }

// leave never hangs up the unanswered call (D7: it rings on until WhatsApp gives up; a
// terminate before accept is not what a callee sends), but it unwires it from the
// Matrix call (Connect ran at setup, once joined): its audio stops pulling from the
// call's mixer, since meowcaller may run media before the answer, and no video goes
// between the two any more (m7-plan D37).
func (in *inbound) leave(string) {
	if in.call != nil {
		Disconnect(in.leg, in.call)
	}
}

func (in *inbound) endNotice() (kind, text string) {
	switch {
	case in.leg.EndReason() == AnsweredElsewhere:
		return "answered_elsewhere", fmt.Sprintf("WhatsApp call from %s answered on another device", in.o.Peer)
	case in.answered():
		return "end_answered", fmt.Sprintf("WhatsApp call from %s ended after %s", in.o.Peer,
			minSec(in.out.Ended.Sub(in.out.Answered)))
	case in.out.Result == Declined:
		return "declined", "Declined WhatsApp call from " + in.o.Peer
	case in.out.Result == Failed:
		return "failed", fmt.Sprintf("WhatsApp call from %s failed: %s", in.o.Peer, in.out.Reason)
	}
	return "missed", "Missed WhatsApp call from " + in.o.Peer // missed, caller gone, interrupted before the answer
}
