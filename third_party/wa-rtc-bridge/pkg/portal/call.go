package portal

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
)

// offer is an incoming WhatsApp call as the hub sees it (wa.Session.OnIncomingCall
// hands out a *meowcaller.Call; the adapter wraps it).
type offer struct {
	callID string
	peer   types.JID
	video  bool // a WhatsApp video call (m6-plan D12: rings as one unless the owner's setting limits it, D21)
	at     time.Time
	// newLeg wires the call; it runs once, before anything answers.
	newLeg func(log zerolog.Logger) bridge.InboundLeg
}

// offer decides an incoming call synchronously, inside meowcaller's handler and so
// before mautrix-whatsapp's handler posts its notice for the same event: a bridged call
// is recorded for Bridged before this returns. Not bridged: no DM portal, the owner's
// call setting off (or unreadable), a refusing gate (busy, the startup sweep), a detached
// login.
func (h *Hub) offer(l *login, o offer) {
	log := h.log.With().Str("direction", "inbound").Str("call_id", o.callID).
		Str("peer_jid", l.sess.LID(l.ctx, o.peer).String()).Logger()
	if l.ctx.Err() != nil { // saves the lookup; the check under h.mu below decides
		log.Info().Msg("offer on a detached login: not bridged")
		return
	}
	ctx, cancel := context.WithTimeout(l.ctx, requestTimeout)
	room, err := h.d.Resolver.Inbound(ctx, l.login, o.peer)
	cancel()
	switch {
	case err != nil && !errors.Is(err, ErrNoPortal):
		log.Warn().Err(err).Msg("looking up the portal failed: not bridged")
		return
	case room == nil:
		log.Info().Msg("no DM portal for the caller: not bridged")
		return
	}
	log = log.With().Stringer("room_id", room.ID).Logger()
	// l.ctx, not the lookup's ctx: that one is cancelled (setting bounds its own read).
	s, err := h.setting(l.ctx, room.Owner)
	if err != nil {
		log.Warn().Err(err).Msg("reading the call setting failed: not bridged")
		return
	}
	h.mu.Lock()
	why := ""
	if h.logins[l.key] != l {
		// Detached during the lookup: Detach removes the generation under h.mu before it
		// waits for l.wg, so a call admitted here would escape that wait.
		why = "the login was detached"
	} else if s == settingOff {
		// Before markBridged: Bridged stays false, so mautrix-whatsapp posts its notice.
		why = "calls are off for this account"
	} else if l.sweeping {
		why = "cleaning up after a restart"
	} else if ok, w := l.gate.Admit(); !ok {
		why = w
	} else if rs := h.rooms[room.ID]; rs != nil && rs.call != nil {
		l.gate.Release()
		why = "the portal has a call"
	}
	if why != "" {
		h.mu.Unlock()
		log.Info().Str("why", why).Msg("not bridged; it keeps ringing on the phones")
		return
	}
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	h.room(room.ID).call = c
	h.markBridged(o.callID)
	l.wg.Add(1)
	h.mu.Unlock()
	log.Info().Time("offered_at", o.at).Bool("video", o.video).Stringer("setting", s).
		Msg("incoming call: bridging it into the portal")
	leg := o.newLeg(log)
	go h.runInbound(l, *room, o.peer, c, leg, s.limit(bridge.IncomingVideo(o.video)), log)
}

// runInbound runs an admitted incoming call as the ghost.
func (h *Hub) runInbound(l *login, room Room, peer types.JID, c *activeCall, leg bridge.InboundLeg, video bridge.VideoMode,
	log zerolog.Logger) {
	defer l.wg.Done()
	var out bridge.Outcome
	defer func() { h.callOver(l, room, c, nil, h.answerableUntil(out)) }()
	o := bridge.CallOptions{Peer: l.sess.Label(l.ctx, peer), NoStartNotice: true, RingTimeout: h.t.ring,
		Video: video, Log: log}
	out = bridge.RunInbound(l.ctx, leg, &portalRoom{h: h, l: l, room: room, log: log}, c.events, o)
}

// answerableUntil is until when your Matrix client may still send its answer to the
// ring of an incoming call that ended with out: when the ring went out and nobody joined,
// LateAnswerWindow after the call ended or the ring expired, whichever came first; zero
// otherwise.
func (h *Hub) answerableUntil(out bridge.Outcome) time.Time {
	if out.Rang.IsZero() || !out.FirstJoin.IsZero() {
		return time.Time{}
	}
	stopped := time.Now()
	if expired := out.Rang.Add(h.t.ring); expired.Before(stopped) {
		stopped = expired
	}
	return stopped.Add(h.t.lateAnswer)
}

// trigger starts an outgoing call for a trigger membership (conditions 1-4 hold, see
// onCallMember) with the owner's call setting s, or refuses it with the bot's notice when
// it may be a late answer to an incoming call's ring (condition 4), the setting could not
// be read (settingErr) or is off, the login is not connected or its gate is closed. Either
// way it opens the room's pending decline, before the next event: Element Call sends its
// ring notification right after the membership.
func (h *Hub) trigger(ctx context.Context, evt *event.Event, room Room, login LoginKey, s callSetting,
	settingErr error) {
	log := h.log.With().Str("direction", "outbound").Stringer("room_id", room.ID).Stringer("trigger", evt.ID).Logger()
	h.mu.Lock()
	rs := h.room(room.ID)
	if rs.call != nil {
		h.mu.Unlock()
		return
	}
	l := h.current[login]
	var refusal notice
	switch {
	case time.Now().Before(h.late[room.ID]):
		refusal = noticeCallEnded
	case settingErr != nil:
		refusal = noticeSettingUnreadable
	case s == settingOff:
		refusal = noticeCallsOff(h.d.CommandPrefix)
	case l == nil || !l.sess.Connected():
		refusal = noticeNotConnected
	case l.sweeping:
		refusal = noticeSweeping
	default:
		if ok, _ := l.gate.Admit(); !ok {
			refusal = noticeBusy
		}
	}
	if rs.pending != nil {
		h.endPending(rs.pending)
		rs = h.room(room.ID)
	}
	p := &pending{room: room.ID, trigger: evt.ID, owner: room.Owner}
	rs.pending = p
	if refusal.kind != "" {
		h.mu.Unlock()
		if l != nil {
			log = log.With().Str("peer_jid", l.sess.LID(ctx, room.Peer).String()).Logger()
		}
		log.Info().Str("why", refusal.kind).Msg("outbound trigger refused: declining for the bot and the ghost")
		h.requestDecline(ctx, p, false, h.d.Bot, room.Ghost)
		go h.botNotice(context.WithoutCancel(ctx), room.ID, refusal, log)
		return
	}
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	rs.call = c
	l.wg.Add(1)
	h.mu.Unlock()
	log = log.With().Str("peer_jid", l.sess.LID(ctx, room.Peer).String()).Logger()
	log.Info().Stringer("setting", s).Msg("outbound trigger: calling the contact on WhatsApp")
	go h.runOutbound(l, room, c, p, s.limit(bridge.VideoBridged), log) // D13: a voice call
}

// runOutbound runs an admitted outgoing call as the ghost, with the ring-recipient
// workaround's pulse at the accept and bot decline at an unanswered end.
func (h *Hub) runOutbound(l *login, room Room, c *activeCall, p *pending, video bridge.VideoMode, log zerolog.Logger) {
	defer l.wg.Done()
	defer h.callOver(l, room, c, p, time.Time{})
	ctx := l.ctx
	var pulses sync.WaitGroup
	pctx, stopPulse := context.WithCancel(ctx)
	defer pulses.Wait() // before the gate opens: the next call's pulse has the same state key
	defer stopPulse()
	o := bridge.CallOptions{Peer: l.sess.Label(ctx, room.Peer), NoRing: true, NoStartNotice: true, Video: video, Log: log}
	pr := &portalRoom{h: h, l: l, room: room, log: log}
	if h.cfg.RingRecipientWorkaround {
		o.OnAnswered = func() {
			pulses.Go(func() { h.pulse(pctx, l, room, log) })
		}
		// (a): the bot's decline before the ghost leaves, so Element Call shows
		// "declined" whoever it rings; the ghost's too while it never joined (its join
		// would have been the answer, m5-plan §4.5).
		o.BeforeTeardown = func(out bridge.Outcome) {
			switch out.Result {
			case bridge.Declined, bridge.Missed, bridge.Failed:
				users := []id.UserID{h.d.Bot}
				if !pr.joined {
					users = append(users, room.Ghost)
				}
				log.Info().Str("result", string(out.Result)).Int("declines", len(users)).
					Msg("declining the ring notification")
				h.requestDecline(context.WithoutCancel(ctx), p, true, users...)
			}
		}
	}
	dial := func(ctx context.Context) (bridge.OutboundLeg, error) { return l.sess.Dial(ctx, room.Peer, log) }
	bridge.RunOutbound(ctx, dial, pr, c.events, o)
}

// callOver frees the gate and the room after a call; p, an outgoing call's pending
// decline, ends unless a decline still waits for its notification. Until answerable, an
// incoming call's ring may still be answered: a trigger is refused as a late answer.
func (h *Hub) callOver(l *login, room Room, c *activeCall, p *pending, answerable time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	l.gate.Release()
	if rs := h.rooms[room.ID]; rs != nil && rs.call == c {
		rs.call = nil
	}
	now := time.Now()
	for r, until := range h.late {
		if !now.Before(until) {
			delete(h.late, r)
		}
	}
	if now.Before(answerable) {
		h.late[room.ID] = answerable
	}
	if p != nil && len(p.decliners) == 0 {
		h.endPending(p)
	}
	h.tidy(room.ID)
}

// pulse is the ring-recipient workaround's (b): the bot joins the call, state only, and
// leaves pulse after the homeserver accepted the join, or at once when the call ends
// meanwhile. Element Call, when it picked the bot as the person it rings, takes the join
// as the answer and stops its 90 s auto-leave.
func (h *Hub) pulse(ctx context.Context, l *login, room Room, log zerolog.Logger) {
	log = log.With().Str("leg", "pulse").Logger()
	call, err := h.joinCall(ctx, l, room.ID, h.d.Bot, BotDevice, bridge.VideoNone, log)
	if err != nil {
		log.Warn().Err(err).Msg("ring recipient workaround: the bot could not join the call")
		return
	}
	log.Info().Msg("ring recipient workaround: the bot joined the call")
	select {
	case <-time.After(h.cfg.pulse()):
	case <-ctx.Done():
	}
	call.Hangup("ring recipient pulse over")
}

// portalRoom is a portal as the core's MatrixRoom: the ghost posts the notices and is
// the call identity.
type portalRoom struct {
	h      *Hub
	l      *login
	room   Room
	log    zerolog.Logger
	joined bool // JoinCall succeeded; only the call's goroutine touches it
}

var _ bridge.MatrixRoom = (*portalRoom)(nil)

func (r *portalRoom) Notice(ctx context.Context, text string) error {
	return bridge.SendNotice(ctx, r.h.d.NewClient(r.room.Ghost), r.room.ID, text)
}

// JoinCall makes the portal callable first (a portal created before the fork lacks
// the power levels), then joins as the ghost's call device, so a failure of either
// ends the call as failed with the ghost's notice.
func (r *portalRoom) JoinCall(ctx context.Context, video bridge.VideoMode) (bridge.MatrixCall, error) {
	if err := r.h.ensurePowerLevels(ctx, r.room.ID, r.log); err != nil {
		return nil, fmt.Errorf("allowing calls in the portal: %w", err)
	}
	call, err := r.h.joinCall(ctx, r.l, r.room.ID, r.room.Ghost, GhostDevice, video, r.log)
	r.joined = err == nil
	return call, err
}
