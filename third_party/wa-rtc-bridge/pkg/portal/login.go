package portal

import (
	"context"
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/logid"
	"wa-rtc-bridge/pkg/wa"
)

// session is what a login's calls need from its WhatsApp side (*wa.Session through
// waSession; tests fake it).
type session interface {
	Connected() bool
	Dial(ctx context.Context, peer types.JID, video bool, log zerolog.Logger) (bridge.OutboundLeg, error)
	// GroupCallTargets and DialGroup are wa.Session's (m8-plan D51): the members a call to
	// group rings, read once at `!wa call`, and the voice call to them at the answer.
	GroupCallTargets(ctx context.Context, group types.JID) ([]types.JID, error)
	DialGroup(ctx context.Context, group types.JID, targets []types.JID, log zerolog.Logger) (bridge.OutboundLeg, error)
	Label(ctx context.Context, peer types.JID) string  // names the contact in notices
	LogJID(ctx context.Context, peer types.JID) string // names the contact in logs (m5-plan §10, m8-plan D56)
}

// login is one attached generation of a login: a WhatsApp client from LoadUserLogin
// until its Disconnect.
type login struct {
	key    any // the glue's handle of this generation
	login  LoginKey
	sess   session
	gate   bridge.Gate // one call at a time per WhatsApp session (P6)
	ctx    context.Context
	cancel context.CancelFunc // Detach: ends the calls and the sweep
	wg     sync.WaitGroup     // the calls and the sweep
	log    zerolog.Logger
	// sweeping: the startup sweep holds the gate. Guarded by Hub.mu, as is the
	// release of the gate it holds, so a refusal can say why.
	sweeping bool
}

// Attach attaches the call layer to the login's new WhatsApp client, which must not be
// connected yet, and sweeps the memberships the previous run of this login left (in the
// background, holding the login's gate, at most SweepTimeout). key identifies this
// generation for Detach (the glue passes its *WhatsAppClient). Call it before
// mautrix-whatsapp registers its event handler, so meowcaller sees every call stanza.
func (h *Hub) Attach(key any, lk LoginKey, cli *whatsmeow.Client) error {
	if h == nil {
		return nil
	}
	log := h.loginLog(lk)
	s, err := wa.Attach(cli, log)
	if err != nil {
		return err
	}
	l := h.attach(key, lk, waSession{s})
	s.OnIncomingCall(func(call *meowcaller.Call, at time.Time) {
		h.offer(l, offer{callID: call.ID(), peer: call.Peer(), video: call.IsVideo(), at: at,
			newLeg: func(log zerolog.Logger) bridge.InboundLeg { return s.NewLeg(call, wa.DefaultRing, log) }})
	})
	log.Info().Msg("meowcaller attached")
	return nil
}

// loginLog is the logger of lk's calls. It names the login by its logid.Hash: a
// mautrix-whatsapp login ID is the account's phone number (m5-plan §10).
func (h *Hub) loginLog(lk LoginKey) zerolog.Logger {
	return h.log.With().Str("login", logid.Hash(string(lk))).Logger()
}

// attach makes sess login's current generation and starts its sweep. A generation still
// attached under the same login (bridgev2 always disconnects first) is detached first.
func (h *Hub) attach(key any, lk LoginKey, sess session) *login {
	h.mu.Lock()
	old := h.current[lk]
	if old == nil {
		old = h.logins[key]
	}
	h.mu.Unlock()
	if old != nil {
		old.log.Warn().Msg("attaching a login that is still attached: detaching the old generation first")
		h.detach(old)
	}
	l := &login{key: key, login: lk, sess: sess, log: h.loginLog(lk)}
	l.ctx, l.cancel = context.WithCancel(context.Background())
	l.gate.Admit() // for the sweep, which releases it
	l.sweeping = true
	l.wg.Add(1)
	h.mu.Lock()
	h.logins[key], h.current[lk] = l, l
	h.mu.Unlock()
	go h.sweep(l)
	return l
}

// Detach ends the calls of the login generation key, for the glue's Disconnect hook:
// the call's context is cancelled, so the core hangs up WhatsApp first, then leaves the
// Matrix call and posts the end notice. It waits at most DetachTimeout (bridgev2 gives
// the whole Disconnect 5 s); a membership whose leave is cut off is cleared by its
// delayed leave. An unknown or already detached key is a no-op.
func (h *Hub) Detach(key any) {
	if h == nil {
		return
	}
	h.mu.Lock()
	l := h.logins[key]
	h.mu.Unlock()
	if l != nil {
		h.detach(l)
	}
}

func (h *Hub) detach(l *login) {
	h.mu.Lock()
	if h.logins[l.key] == l {
		delete(h.logins, l.key)
	}
	if h.current[l.login] == l {
		delete(h.current, l.login)
	}
	h.mu.Unlock()
	l.cancel()
	done := make(chan struct{})
	go func() { l.wg.Wait(); close(done) }()
	select {
	case <-done:
		l.log.Info().Msg("calls detached")
	case <-time.After(h.t.detach):
		l.log.Warn().Float64("after_s", h.t.detach.Seconds()).Msg("detached while a call is still ending")
	}
}

// sweep clears the call memberships the markers list, i.e. those the previous run of
// this login did not leave (killed, or restarted faster than the delayed leave fires).
// It holds the login's gate meanwhile: the device IDs are constants, so a call admitted
// now would join on the very state key being emptied. A failure costs one notice per room: a
// group call leaves up to 32 memberships in one.
func (h *Hub) sweep(l *login) {
	defer l.wg.Done()
	defer func() {
		h.mu.Lock()
		l.sweeping = false
		l.gate.Release()
		h.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(l.ctx, h.t.sweep)
	defer cancel()
	ms, err := h.markers(ctx, l.login)
	if err != nil {
		l.log.Warn().Err(err).Msg("reading the call memberships to sweep failed")
		return
	}
	if len(ms) == 0 {
		return
	}
	l.log.Info().Int("entries", len(ms)).Msg("sweeping call memberships left over from the last run")
	noticed := map[id.RoomID]bool{}
	for _, m := range ms {
		if ctx.Err() != nil {
			l.log.Warn().Msg("sweep cut short; the rest is swept at the next start")
			return
		}
		log := l.log.With().Stringer("room_id", m.Room).Str("user", logid.Mask(string(m.User))).Logger()
		cleared, err := h.clearMembership(ctx, m)
		why := ""
		if err != nil {
			why = logid.Mask(err.Error()) // a failed request's holds its URL, and that the ghost's number
		}
		switch {
		case err != nil && ctx.Err() != nil:
			log.Warn().Str(zerolog.ErrorFieldName, why).Msg("sweep cut short; the rest is swept at the next start")
			return
		case err != nil:
			log.Warn().Str(zerolog.ErrorFieldName, why).Msg("clearing a call membership left over from the last run failed")
			if !noticed[m.Room] {
				noticed[m.Room] = true
				h.botNotice(context.WithoutCancel(ctx), m.Room, noticeSweepFailed(why), log)
			}
		case cleared:
			log.Info().Msg("cleared a call membership left over from the last run")
		}
		h.unmark(l, m.ID)
	}
}

// waSession is a *wa.Session as a session.
type waSession struct{ s *wa.Session }

func (w waSession) Connected() bool { return w.s.WA.IsConnected() && w.s.WA.IsLoggedIn() }

func (w waSession) Dial(ctx context.Context, peer types.JID, video bool, log zerolog.Logger) (bridge.OutboundLeg, error) {
	leg, err := w.s.Dial(ctx, peer, video, log)
	if err != nil {
		return nil, err // not leg: a typed nil would read as a leg
	}
	return leg, nil
}

func (w waSession) GroupCallTargets(ctx context.Context, group types.JID) ([]types.JID, error) {
	return w.s.GroupCallTargets(ctx, group)
}

func (w waSession) DialGroup(ctx context.Context, group types.JID, targets []types.JID,
	log zerolog.Logger) (bridge.OutboundLeg, error) {
	leg, err := w.s.DialGroup(ctx, group, targets, log)
	if err != nil {
		return nil, err // as Dial's
	}
	return leg, nil
}

func (w waSession) Label(ctx context.Context, peer types.JID) string { return w.s.Label(ctx, peer, "") }

// LogJID names the contact (the account, not the device) as wa.Session.LogJID does.
func (w waSession) LogJID(ctx context.Context, peer types.JID) string {
	return w.s.LogJID(ctx, peer.ToNonAD())
}
