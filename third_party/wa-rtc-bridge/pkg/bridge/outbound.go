package bridge

import (
	"context"
	"errors"
	"fmt"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/logid"
	"wa-rtc-bridge/pkg/media"
)

// OutboundLeg is an outgoing WhatsApp call (*wa.Leg implements it). Its media may run
// before the accept (meowcaller starts it at the offer ack), so only Accepted says the
// callee answered.
type OutboundLeg interface {
	WALeg
	Accepted() <-chan struct{} // closed once the callee accepts
	Refused() bool             // after Done: WhatsApp's server refused the offer
}

// Dialer places the WhatsApp call, a video call if video, and returns once the offer is
// sent; RunOutbound calls it at most once, with video = the call's mode is VideoCall
// (m7-plan D32: the one rule for the dial type). It must not return a typed-nil leg.
type Dialer func(ctx context.Context, video bool) (OutboundLeg, error)

// RunOutbound runs one outgoing call to its end (m4-plan §1 step 4) and returns how it
// went: it joins the room's call, plays a ringback tone into it and rings the room
// (unless NoRing), dials WhatsApp for the first human in the call and bridges the legs
// once the callee accepts. events is as for RunInbound.
func RunOutbound(ctx context.Context, dial Dialer, room MatrixRoom, events <-chan *event.Event, o CallOptions) Outcome {
	out := &outbound{dial: dial}
	out.callState = newCallState(ctx, room, o, out)
	return out.run("Calling "+out.o.Peer+" on WhatsApp: join the call", events, func() bool {
		if !out.join() {
			return false
		}
		out.call.Play(media.NewClip(media.Ringback(), true)) // until the accept's Connect
		out.snapshot()
		if out.o.NoRing && out.inCall() == 0 {
			out.log.Info().Msg("nobody is in the Matrix call any more: not dialling WhatsApp")
			out.end(CallerGone, "nobody in the Matrix call at the join", nil)
			return false
		}
		return out.start()
	})
}

// outbound is RunOutbound's direction: it dials WhatsApp for the first joiner.
type outbound struct {
	*callState
	dial Dialer
}

// firstJoin dials WhatsApp on this goroutine (the offer is sent when the Dialer
// returns) and starts the dial timeout.
func (c *outbound) firstJoin(now time.Time) {
	c.out.FirstJoin = now
	video := c.o.Video == VideoCall
	c.log.Info().Bool("video", video).Msg("dialling WhatsApp")
	leg, err := c.dial(c.ctx, video)
	if err != nil {
		if c.ctx.Err() != nil {
			c.end(Interrupted, "interrupted", nil)
		} else {
			c.fail(fmt.Errorf("dialling WhatsApp: %w", err))
		}
		return
	}
	c.out.Dialed = time.Now()
	c.attach(leg, leg.Accepted())
	c.waitC = time.After(c.o.DialTimeout)
	c.log.Info().Float64("after_join_s", c.out.Dialed.Sub(now).Seconds()).Msg("dialled WhatsApp: ringing")
}

// declined: the human declined our ring before anyone joined; nothing was dialled.
func (c *outbound) declined(by id.UserID) {
	c.log.Info().Str("user", logid.Mask(string(by))).Msg("ring declined: not dialling WhatsApp")
	c.end(CallerGone, "declined by "+logid.Mask(string(by)), nil)
}

func (c *outbound) timedOut() {
	if c.wa == nil {
		c.end(CallerGone, fmt.Sprintf("nobody joined within %s", c.o.RingTimeout), nil)
		return
	}
	c.end(Missed, fmt.Sprintf("no answer on WhatsApp within %s", c.o.DialTimeout), nil)
}

// waEnded maps how WhatsApp ended the unanswered call: a reject (from any of the
// callee's devices, meowcaller #25) is declined, a refused offer failed, anything else
// (e.g. the callee's own ring timeout) missed.
func (c *outbound) waEnded() {
	reason := c.wa.EndReason()
	switch {
	case reason == "rejected":
		c.end(Declined, "whatsapp: "+reason, nil)
	case c.wa.(OutboundLeg).Refused(): // the leg firstJoin attached
		c.fail(errors.New("whatsapp: " + reason))
	default:
		c.end(Missed, "whatsapp: "+reason, nil)
	}
}

// leave cancels the unanswered call, so the callee's phone stops ringing (unverified
// for companion devices, m4-plan §3).
func (c *outbound) leave(reason string) { c.hangupWA(reason) }

func (c *outbound) endNotice() (kind, text string) {
	switch {
	case c.answered():
		return "end_answered", fmt.Sprintf("WhatsApp call to %s ended after %s", c.o.Peer,
			minSec(c.out.Ended.Sub(c.out.Answered)))
	case c.out.Result == Declined:
		return "declined", c.o.Peer + " declined the WhatsApp call"
	case c.out.Result == Missed:
		return "missed", c.o.Peer + " did not answer on WhatsApp"
	case c.out.Result == Failed:
		return "failed", fmt.Sprintf("Call to %s failed: %s", c.o.Peer, c.out.Reason)
	}
	return "cancelled", "Call to " + c.o.Peer + " cancelled" // caller gone, interrupted before the answer
}
