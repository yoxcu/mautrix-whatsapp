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
	"wa-rtc-bridge/pkg/logid"
	"wa-rtc-bridge/pkg/matrix/rtc"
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
		Str("peer_jid", l.sess.LogJID(l.ctx, o.peer)).Logger()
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
	pr := &portalRoom{h: h, l: l, room: room, log: log}
	var out bridge.Outcome
	defer func() { h.callOver(l, room, c, nil, h.belongsUntil(out)) }()
	defer pr.unmarkCall()
	out = bridge.RunInbound(l.ctx, leg, pr, c.events, h.callOptions(l.sess.Label(l.ctx, peer), video, log))
}

// callOptions are the core's options of a call in either direction.
func (h *Hub) callOptions(peer string, video bridge.VideoMode, log zerolog.Logger) bridge.CallOptions {
	return bridge.CallOptions{Peer: peer, NoStartNotice: true, RingTimeout: h.t.ring, Hold: h.t.hold,
		NoHoldPause: !h.cfg.HoldPauseMedia, Video: video, Log: log}
}

// belongsUntil is until when a new membership of yours may still belong to the call that
// ended with out, and must not start another. Your connection was lost when it ended:
// your client may rejoin by itself, for LateRejoinWindow (D75). Its ring (an incoming
// call's, or `!wa call`'s, m7-plan D42) went out and nobody joined: your client may still
// send its answer, for LateAnswerWindow after the call ended or the ring expired,
// whichever came first. Zero otherwise, also for a call that never rang.
func (h *Hub) belongsUntil(out bridge.Outcome) time.Time {
	now := time.Now()
	if !out.Lost.IsZero() {
		return now.Add(h.t.lateRejoin)
	}
	if out.Rang.IsZero() || !out.FirstJoin.IsZero() {
		return time.Time{}
	}
	if expired := out.Rang.Add(h.t.ring); expired.Before(now) {
		now = expired
	}
	return now.Add(h.t.lateAnswer)
}

// outboundRefusal is why an outgoing call in room on l (nil: the login is not attached),
// with the owner's call setting s (settingErr: unreadable), is refused: callRefusal's
// reasons, or its gate is closed. None (a zero kind) means the gate admitted the call.
// h.mu must be held. The trigger and `!wa call` share it (D42); each checks first that
// the room has no call.
func (h *Hub) outboundRefusal(room id.RoomID, l *login, s callSetting, settingErr error) notice {
	if n := h.callRefusal(room, l, s, settingErr); n.kind != "" {
		return n
	}
	if ok, _ := l.gate.Admit(); !ok {
		return noticeBusy
	}
	return notice{}
}

// callRefusal is outboundRefusal without the gate: a late answer or rejoin to the last call
// (condition 4), the setting could not be read or is off, the login is not connected or
// sweeps. h.mu must be held. `!wa call` in a group portal checks it before it asks
// WhatsApp for the roster (m8-plan D51), and outboundRefusal again at the admission.
func (h *Hub) callRefusal(room id.RoomID, l *login, s callSetting, settingErr error) notice {
	switch {
	case time.Now().Before(h.late[room]):
		return noticeCallEnded
	case settingErr != nil:
		return noticeSettingUnreadable
	case s == settingOff:
		return noticeCallsOff(h.d.CommandPrefix)
	case l == nil || !l.sess.Connected():
		return noticeNotConnected
	case l.sweeping:
		return noticeSweeping
	}
	return notice{}
}

// trigger starts an outgoing call for a trigger membership (conditions 1-4 hold, see
// onCallMember) with the owner's call setting s, or refuses it with the bot's notice
// (outboundRefusal; settingErr: the setting could not be read). Either way it opens the
// room's pending decline, before the next event: Element Call sends its ring
// notification right after the membership.
func (h *Hub) trigger(ctx context.Context, evt *event.Event, room Room, login LoginKey, s callSetting,
	settingErr error) {
	log := h.log.With().Str("direction", "outbound").Str("start", "membership").Stringer("room_id", room.ID).
		Stringer("trigger", evt.ID).Logger()
	h.mu.Lock()
	rs := h.room(room.ID)
	if rs.call != nil {
		h.mu.Unlock()
		return
	}
	l := h.current[login]
	refusal := h.outboundRefusal(room.ID, l, s, settingErr)
	if rs.pending != nil {
		h.endPending(rs.pending)
		rs = h.room(room.ID)
	}
	p := &pending{room: room.ID, trigger: evt.ID, owner: room.Owner}
	rs.pending = p
	if refusal.kind != "" {
		h.mu.Unlock()
		if l != nil {
			log = log.With().Str("peer_jid", l.sess.LogJID(ctx, room.Peer)).Logger()
		}
		log.Info().Str("why", refusal.kind).Msg("outbound trigger refused: declining for the bot and the ghost")
		ident, _ := room.identity(h.d.Bot)
		h.requestDecline(ctx, p, false, h.d.Bot, ident)
		go h.botNotice(context.WithoutCancel(ctx), room.ID, refusal, log)
		return
	}
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	rs.call = c
	l.wg.Add(1)
	h.mu.Unlock()
	log = log.With().Str("peer_jid", l.sess.LogJID(ctx, room.Peer)).Logger()
	video := s.limit(bridge.OutgoingVideo(rtc.MemberIntent(evt))) // D32: Element's button decides
	log.Info().Stringer("setting", s).Stringer("video_mode", video).Msg("outbound trigger: calling the contact on WhatsApp")
	go h.runOutbound(l, room, c, p, nil, video, bridge.VideoNone, log)
}

// runOutbound runs an admitted outgoing call as the room's identity (the ghost; the bot in
// a group portal). p is the pending decline of the trigger that started it: Element rang,
// so the ghost does not (NoRing), and with the ring-recipient workaround the bot pulses at
// the accept and declines at an unanswered end. Without one (`!wa call`, D42) nobody rang:
// the identity rings the room, the first human to join (in a group portal: the owner,
// m8-plan D46) is the answer, and an unanswered ring opens the late-answer window. In a
// group portal the answer dials targets, the members `!wa call` read (D51), and the
// members' tiles join with people as their mode.
func (h *Hub) runOutbound(l *login, room Room, c *activeCall, p *pending, targets []types.JID, video, people bridge.VideoMode,
	log zerolog.Logger) {
	defer l.wg.Done()
	var out bridge.Outcome
	defer func() { h.callOver(l, room, c, p, h.belongsUntil(out)) }()
	ctx := l.ctx
	var pulses sync.WaitGroup
	pctx, stopPulse := context.WithCancel(ctx)
	defer pulses.Wait() // before the gate opens: the next call's pulse has the same state key
	defer stopPulse()
	o := h.callOptions(room.label(ctx, l.sess), video, log)
	o.NoRing = p != nil
	pr := &portalRoom{h: h, l: l, room: room, people: people, log: log}
	defer pr.unmarkCall() // before pulses.Wait, which may take the pulse's whole length
	if h.cfg.RingRecipientWorkaround && p != nil {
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
				if pr.unmark == nil {
					ident, _ := room.identity(h.d.Bot)
					users = append(users, ident)
				}
				log.Info().Str("result", string(out.Result)).Int("declines", len(users)).
					Msg("declining the ring notification")
				h.requestDecline(context.WithoutCancel(ctx), p, true, users...)
			}
		}
	}
	dial := func(ctx context.Context, video bool) (bridge.OutboundLeg, error) {
		if room.group() {
			return l.sess.DialGroup(ctx, room.Peer, targets, video, log)
		}
		return l.sess.Dial(ctx, room.Peer, video, log)
	}
	out = bridge.RunOutbound(ctx, dial, pr, c.events, o)
}

// callOver frees the gate and the room after a call; p, an outgoing call's pending
// decline, ends unless a decline still waits for its notification. Until late
// (belongsUntil) a trigger or `!wa call` is refused as belonging to this call.
func (h *Hub) callOver(l *login, room Room, c *activeCall, p *pending, late time.Time) {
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
	if now.Before(late) {
		h.late[room.ID] = late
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
	call, unmark, err := h.joinCall(ctx, l, room.ID, h.d.Bot, BotDevice, joinOptions{mode: bridge.VideoNone}, log)
	if err != nil {
		log.Warn().Err(err).Msg("ring recipient workaround: the bot could not join the call")
		return
	}
	defer unmark()
	log.Info().Msg("ring recipient workaround: the bot joined the call")
	select {
	case <-time.After(h.cfg.pulse()):
	case <-ctx.Done():
	}
	call.Hangup("ring recipient pulse over")
}

// portalRoom is a portal as the core's MatrixRoom: the room's identity (Room.identity)
// posts the notices and joins the call.
type portalRoom struct {
	h      *Hub
	l      *login
	room   Room
	people bridge.VideoMode // of the tiles in a group portal
	log    zerolog.Logger
	// unmark drops the identity's sweep marker; set once JoinCall succeeded, run by
	// unmarkCall after the core hung the call up. Only the call's goroutine touches it.
	unmark func()

	mu     sync.Mutex
	ghosts map[id.UserID]bool // the ghosts joinPerson has in the call, or joining it
}

var _ bridge.MatrixRoom = (*portalRoom)(nil)

// Notice posts the core's end notice (the portal's calls have no start notice). In a group
// portal it says to leave the Element call, which Element Call never does by itself there
// and which would make the next `!wa call` refuse (m8-plan D55, D50).
func (r *portalRoom) Notice(ctx context.Context, text string) error {
	if r.room.group() {
		text += ". " + groupLeaveHint
	}
	user, _ := r.room.identity(r.h.d.Bot)
	return bridge.SendNotice(ctx, r.h.d.NewClient(user), r.room.ID, text)
}

// groupLeaveHint ends a group call's end notice: groupCallHow's leave step alone (the
// notice ends every call, also one you just hung up on purpose).
const groupLeaveHint = "If you are still in the Element call, leave it."

// JoinCall makes the portal callable first (a portal created before the fork lacks
// the power levels; a group portal has none before its first call, m8-plan D57), then
// joins as the identity's call device for the room's callers, so a failure of either
// ends the call as failed with the identity's notice.
func (r *portalRoom) JoinCall(ctx context.Context, video bridge.VideoMode) (bridge.MatrixCall, error) {
	if err := r.h.ensurePowerLevels(ctx, r.room.ID, r.room.levels(), r.log); err != nil {
		return nil, fmt.Errorf("allowing calls in the portal: %w", err)
	}
	user, device := r.room.identity(r.h.d.Bot)
	o := joinOptions{mode: video, callers: r.room.callers()}
	if r.room.group() {
		o.people, o.peopleVideo = r.joinPerson, r.people
	}
	call, unmark, err := r.h.joinCall(ctx, r.l, r.room.ID, user, device, o, r.log)
	r.unmark = unmark
	return call, err
}

// joinPerson is a group call's bridge.PersonJoin (m8b-plan D66): person, a WhatsApp JID,
// joins as their ghost in the room, for nobody. Only one of the call's people
// has a ghost at a time: two joins would share a state key.
func (r *portalRoom) joinPerson(ctx context.Context, person string, video bridge.VideoMode) (bridge.MatrixCall, func(), error) {
	jid, err := types.ParseJID(person)
	if err != nil { // no ghost can have such a name
		return nil, nil, bridge.ErrNoGhost
	}
	ghost, err := r.h.d.Resolver.Member(ctx, r.l.login, r.room.ID, jid)
	if err != nil {
		return nil, nil, err
	}
	log := r.log.With().Str("leg", "tile").Str("user", logid.Mask(string(ghost))).Logger()
	if !r.claim(ghost) {
		log.Warn().Msg("two people of the call have the same ghost: the second one gets no tile")
		return nil, nil, bridge.ErrNoGhost
	}
	nobody := func(id.UserID) bool { return false }
	call, unmark, err := r.h.joinCall(ctx, r.l, r.room.ID, ghost, GhostDevice,
		joinOptions{mode: video, callers: nobody}, log)
	if err != nil {
		r.release(ghost)
		return nil, nil, err
	}
	return call, func() { unmark(); r.release(ghost) }, nil
}

// claim takes ghost for one person's tile until release; false: another one has it.
func (r *portalRoom) claim(ghost id.UserID) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ghosts[ghost] {
		return false
	}
	if r.ghosts == nil {
		r.ghosts = map[id.UserID]bool{}
	}
	r.ghosts[ghost] = true
	return true
}

func (r *portalRoom) release(ghost id.UserID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.ghosts, ghost)
}

// unmarkCall drops the marker of the call JoinCall joined, if it did: the core's Run has
// returned, so the call is hung up.
func (r *portalRoom) unmarkCall() {
	if r.unmark != nil {
		r.unmark()
	}
}
