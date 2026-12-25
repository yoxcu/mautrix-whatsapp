// Package portal bridges 1:1 WhatsApp voice and video calls into mautrix-whatsapp's DM
// portals (m5-plan §4.5): the Hub turns a login's WhatsApp offers, its portals'
// MatrixRTC events and the bot command `call` (m7-plan D42) into bridge.RunInbound and
// bridge.RunOutbound calls, with the contact's ghost as the call identity and the bridge
// bot for refusals and the Element Call ring-recipient workaround. In a group portal
// (m8-plan D43-D65) only `call` starts a call, a WhatsApp voice call to the group, and one
// that someone else starts there rings (D76): with the bot as the call identity, for the
// Matrix users the config names; each WhatsApp
// person in it whose ghost is in the room also joins, as that ghost (m8b-plan). It does not import
// bridgev2: the fork's glue reaches bridgev2 through a Resolver and a KV store, converts
// the login ID to a LoginKey and registers the commands.
package portal

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/matrix/rtc"
)

const (
	// GhostDevice is the MSC4190 device of every contact ghost: its call identity is
	// (ghost, GhostDevice), so its call.member state key is the same on every call.
	GhostDevice id.DeviceID = "WAVOICE"
	// BotDevice is the bridge bot's device for the ring-recipient pulse.
	BotDevice id.DeviceID = "WABOT"
	// deviceName is both devices' display name in the users' session lists.
	deviceName = "WhatsApp calls"

	// TriggerMaxAge is how old a call.member may be and still start an outgoing call:
	// Synapse redelivers queued transactions after downtime, and a late replay must
	// never dial a real contact.
	TriggerMaxAge = 30 * time.Second
	// DetachTimeout bounds Detach, below bridgev2's own 5 s per login at shutdown.
	DetachTimeout = 3 * time.Second
	// PendingDeclineWait is how long a decline waits for the ring notification it
	// declines; Element Call sends that right after its call.member, or never.
	PendingDeclineWait = 10 * time.Second
	// SweepTimeout bounds Attach's sweep of the memberships an earlier run left.
	SweepTimeout = 10 * time.Second
	// RecordMaxAge is how long Bridged remembers a call ID: mautrix-whatsapp's
	// callEventMaxAge, the oldest offer it posts a notice for.
	RecordMaxAge = 15 * time.Minute
	// LateAnswerWindow is how long after a ring of ours stopped being answerable (the
	// call ended, or the ring expired) a call.member of yours is taken for a late answer
	// to that ring, not for a new call, and `!wa call` is refused: Element X sends the
	// answer's membership only once Element Call has loaded, and nothing in it tells an
	// answer from a call (m5-plan §4.5 trigger condition 4). The ring is an incoming
	// call's or `!wa call`'s (m7-plan D42).
	LateAnswerWindow = 10 * time.Second
	// LateRejoinWindow is the same after a call that ended while your connection was lost
	// (bridge.Outcome.Lost, D75): your client rejoins by itself when it is back, and nothing
	// in that membership tells it from a new call. It would ring the contact. The call may end
	// as early as the loss is seen (bridge.MatrixCall.Lost), with the membership still active
	// until its delayed leave up to 18 s later: the minute leaves a client that is back a
	// little after that enough time.
	LateRejoinWindow = time.Minute

	// StickyMemberType is Element Call's Matrix 2.0 membership (a sticky event), which
	// no Element X sends yet (m5-plan §4.5).
	StickyMemberType = "org.matrix.msc4143.rtc.member"

	// eventBuffer holds a call's room events while it is busy (joining, dialling).
	eventBuffer = 64
	// requestTimeout bounds each request outside a call: notices, declines, power
	// levels, device creation, the KV store.
	requestTimeout = 10 * time.Second
	// kvPrefix + login ID is the KV key of a login's membership markers.
	kvPrefix = "wa_rtc_calls:"
)

// notice is one of the bot's notices. The logs name it by kind, never by its text (m5-plan
// §10), as the core's notices.
type notice struct{ kind, text string }

// The bot's notices for an outgoing call that is refused before any ghost joins, and for
// a failed sweep (m5-plan §1.3, §1.5).
var (
	noticeBusy         = notice{"busy", "Another WhatsApp call is active"}
	noticeNotConnected = notice{"not_connected", "WhatsApp is not connected"}
	noticeSweeping     = notice{"sweeping", "WhatsApp calls are cleaning up after a restart: try again in a few seconds"}
	noticeCallEnded    = notice{"call_ended", "The WhatsApp call has already ended. To call back, start a new call in a minute"}
	// noticeSettingUnreadable: the owner's call setting could not be read (the bridge DB),
	// so the call is not dialled; the log has the error.
	noticeSettingUnreadable = notice{"setting_unreadable", "Reading your WhatsApp call setting failed: try again in a few seconds"}
)

// noticeCallsOff is the bot's notice for a call started in a portal while the owner's
// setting is off (m6-plan D21): it turns them on to the default. It names the command with
// prefix: the bot posts it in the portal, where bridgev2 takes only a prefixed message for
// a command, and a bare "calls video" would go to the WhatsApp contact.
func noticeCallsOff(prefix string) notice {
	return notice{"calls_off", fmt.Sprintf("WhatsApp calls are off for you. To turn them on, send \"%s %s %s\".",
		prefix, CommandName, defaultSetting)}
}

// noticeSweepFailed is the bot's notice for a room whose memberships the sweep could not all
// clear; why is the first failure's.
func noticeSweepFailed(why string) notice {
	return notice{"sweep_failed", "Ending a WhatsApp call left over from a restart failed: " + why}
}

var (
	// stickyMemberEventType is StickyMemberType's class: sticky events are timeline events.
	stickyMemberEventType = event.Type{Type: StickyMemberType, Class: event.MessageEventType}
	// eventTypes are what OnEvent acts on.
	eventTypes = []event.Type{rtc.CallMemberEventType, event.StateMember, rtc.NotificationEventType,
		rtc.DeclineEventType, event.CallInvite, stickyMemberEventType}
	// callLevels are the power-level entries a portal needs for calls, under the
	// unstable and the stable type name: you and the ghost (PL 0) may send a MatrixRTC
	// membership (Element X enables its call buttons only then). The one source for
	// both PowerLevels (new portals, resyncs) and the inbound fix.
	callLevels = map[event.Type]int{
		rtc.CallMemberEventType:                              0,
		{Type: "m.call.member", Class: event.StateEventType}: 0,
	}
	// groupLevels are a group portal's, written at its first bridged call (m8-plan D57):
	// callLevels, and your decline of the bot's ring at 0, which an announcement group
	// (events_default 50) refuses otherwise. DM portals keep callLevels alone.
	groupLevels = func() map[event.Type]int {
		levels := maps.Clone(callLevels)
		levels[rtc.DeclineEventType] = 0
		return levels
	}()
)

// ErrNoPortal is Resolver.Inbound's error for a chat without a portal: the offer is
// not bridged and mautrix-whatsapp posts its notice, which creates the portal.
var ErrNoPortal = errors.New("no portal for this chat")

// ErrSharedPortal and ErrNoLogin are the Resolver's refusals of a group portal for
// a Matrix user (Outbound's sender, the user of Inbound's login): another one has a login in
// it, or it has a relay (m8-plan D47); they have no login in it (D60). The hub takes them as
// refusals, not as lookup failures.
var (
	ErrSharedPortal = errors.New("group portal shared with other Matrix users")
	ErrNoLogin      = errors.New("no login of the sender in this group portal")
)

// Resolver finds the portals and their ghosts; the fork's glue implements it with bridgev2
// and mautrix-whatsapp's helpers. All are bridgev2's reads.
type Resolver interface {
	// Inbound is the portal of login's chat: the DM portal with an offer's caller (a LID or a
	// phone-number JID), or a group call's group portal, refused as Outbound's. Never nil
	// without an error: ErrNoPortal.
	Inbound(ctx context.Context, login LoginKey, chat types.JID) (*Room, error)
	// Outbound is the DM or group portal with the Matrix room ID room and its login, or
	// a nil Room if room is neither. A DM portal's login is its own, and sender is only
	// for the glue's logs; a group portal's is sender's (m8-plan D60), else ErrNoLogin,
	// and a group portal shared with another Matrix user's login or with a relay is
	// ErrSharedPortal (D47).
	Outbound(ctx context.Context, room id.RoomID, sender id.UserID) (*Room, LoginKey, error)
	// Member is the ghost joined in room of person, someone in login's group call (a LID or
	// a phone-number JID): their LID's ghost, else their number's (m8b-plan D71), or
	// bridge.ErrNoGhost. login's own account has none.
	Member(ctx context.Context, login LoginKey, room id.RoomID, person types.JID) (id.UserID, error)
}

// Room is a portal: a DM portal (Peer the contact) or a group portal (Peer the group,
// types.GroupServer; m8-plan G1: the one source for "is a group").
type Room struct {
	ID    id.RoomID
	Ghost id.UserID // the contact's ghost in a DM portal, empty in a group portal (read via identity)
	Owner id.UserID // the login's Matrix user: the one the call is for, the only valid trigger sender
	Peer  types.JID // the contact, as Dial takes it, or the group, as DialGroup takes it
	Name  string    // a group portal's name (bridgev2's Portal.Name), its calls' label; unused in a DM portal
}

// group reports whether r is a group portal.
func (r Room) group() bool { return r.Peer.Server == types.GroupServer }

// identity is the call identity (m8-plan D45): the contact's ghost in a DM portal, the
// bridge bot in a group portal, which hears you and carries the voices of the people
// without a tile (portalRoom.joinPerson), and whose own tile hides when there are none. It joins the call and posts the core's notices.
func (r Room) identity(bot id.UserID) (id.UserID, id.DeviceID) {
	if r.group() {
		return bot, BotDevice
	}
	return r.Ghost, GhostDevice
}

// videoLimit is the VideoMode of a call in r that the owner's setting allows as m:
// group calls are voice calls (m8-plan D48).
func (r Room) videoLimit(m bridge.VideoMode) bridge.VideoMode {
	if r.group() {
		return bridge.VideoNone
	}
	return m
}

// callers are whom a call in r is for (bridge.Matrix.WithCallers, m8-plan D46): in a group
// portal only the owner, nil (any human) in a DM portal.
func (r Room) callers() func(id.UserID) bool {
	if !r.group() {
		return nil
	}
	owner := r.Owner
	return func(u id.UserID) bool { return u == owner }
}

// levels are the power-level entries a call in r needs (m8-plan D57).
func (r Room) levels() map[event.Type]int {
	if r.group() {
		return groupLevels
	}
	return callLevels
}

// label names the WhatsApp side of a call in r in its notices: the contact (sess.Label)
// in a DM portal, the portal's name in a group portal, never a person (m8-plan D55).
func (r Room) label(ctx context.Context, sess session) string {
	switch {
	case !r.group():
		return sess.Label(ctx, r.Peer)
	case r.Name != "":
		return r.Name
	}
	return "the group"
}

// LoginKey is the bridgev2 login ID; the glue converts it, so this package never
// imports bridgev2.
type LoginKey string

// KV is bridgev2's kv_store for the membership markers (one key per login).
type KV interface {
	Get(ctx context.Context, key string) (string, error) // "" and a nil error when unset
	Set(ctx context.Context, key, value string) error
	Delete(ctx context.Context, key string) error
}

// Deps is what the Hub needs from bridgev2.
type Deps struct {
	// NewClient makes a fresh, uncached client acting as user through the appservice
	// (AppService.NewMautrixClient): the ghost's and the bot's call clients get their
	// device set on it, which must not touch the clients bridgev2 shares.
	NewClient func(user id.UserID) *mautrix.Client
	Bot       id.UserID // the bridge bot
	Resolver  Resolver
	KV        KV           // the membership markers and the users' call settings
	HTTP      *http.Client // plain client for lk-jwt (never the Matrix one); nil = default
	// CommandPrefix is the bridge's command prefix (bridgev2's command_prefix, "!wa"): the
	// bot's texts name the calls command with it.
	CommandPrefix string
}

// Hub bridges the calls of every attached login. A nil Hub (calls disabled) is valid:
// every method does nothing, so the fork's hooks need no nil checks.
type Hub struct {
	cfg   Config
	d     Deps
	log   zerolog.Logger
	start time.Time // triggers older than this are replays
	t     timing
	// join joins room's call as cli (bridge.OpenMatrix, JoinCall); tests replace it.
	join func(ctx context.Context, cli *mautrix.Client, room id.RoomID, o joinOptions, log zerolog.Logger) (
		bridge.MatrixCall, error)

	kvMu sync.Mutex // serialises the markers' read-modify-writes

	mu      sync.Mutex
	logins  map[any]*login                      // by Attach key
	current map[LoginKey]*login                 // each login's attached generation
	rooms   map[id.RoomID]*roomState            // rooms with a call or a pending decline
	members map[id.RoomID]map[string]seenMember // call.member state keys seen, for the trigger's transition
	bridged map[callKey]*bridgedCall            // the incoming calls that were bridged, for recordMaxAge
	late    map[id.RoomID]lateJoin              // rooms where your next membership may still belong to the last call
	devices map[id.UserID]bool                  // users whose call device exists (this process created it)
	sticky  map[id.RoomID]bool                  // rooms whose Matrix 2.0 membership was warned about
}

// joinOptions are how one of our identities is in a room's call.
type joinOptions struct {
	mode    bridge.VideoMode
	callers func(id.UserID) bool // whom the call is for (bridge.Matrix.WithCallers); nil: any human
	people  bridge.PersonJoin    // the far side's people's tiles (bridge.Matrix.WithPeople); nil: none
}

// timing are the constants above, as fields so tests can shorten them; ring is the
// core's ring timeout (bridge.MaxRingTimeout), which is also the ring's lifetime, and hold
// the core's hold of a lost connection.
type timing struct {
	triggerMaxAge, pendingWait, sweep, detach, recordMaxAge, lateAnswer, lateRejoin, ring, hold time.Duration
}

// seenMember is the newest call.member seen for a state key.
type seenMember struct {
	active bool
	ts     int64 // origin_server_ts (ms)
	sender id.UserID
	at     time.Time // when the hub got it: D50's check at the admission (m8-plan)
	// left is when the hub saw it end, if no call of ours ran in the room then: the
	// outcome of one that did says whether its human hung up (Hub.belongsUntil).
	left time.Time
}

// roomState is what a room has going on: a call, and the pending decline of an outgoing
// call's trigger.
type roomState struct {
	call    *activeCall
	pending *pending
}

// activeCall is a running call: its event channel, and an incoming one's record.
type activeCall struct {
	events chan *event.Event
	offer  *bridgedCall
}

// lateJoin is until when your next membership in a room may still belong to its last call
// (Hub.belongsUntil).
type lateJoin struct {
	until  time.Time
	rejoin bool // your client's own, after a lost connection (D75), not a late answer to our ring
}

func (l lateJoin) open(now time.Time) bool { return now.Before(l.until) }

// New makes the hub, or nil when calls are disabled. log should carry component=calls.
func New(cfg Config, d Deps, log zerolog.Logger) *Hub {
	if !cfg.Enabled {
		return nil
	}
	h := &Hub{cfg: cfg, d: d, log: log, start: time.Now(),
		t: timing{TriggerMaxAge, PendingDeclineWait, SweepTimeout, DetachTimeout, RecordMaxAge, LateAnswerWindow,
			LateRejoinWindow, bridge.MaxRingTimeout, bridge.DefaultHold},
		logins: map[any]*login{}, current: map[LoginKey]*login{}, rooms: map[id.RoomID]*roomState{},
		members: map[id.RoomID]map[string]seenMember{}, bridged: map[callKey]*bridgedCall{}, late: map[id.RoomID]lateJoin{},
		devices: map[id.UserID]bool{}, sticky: map[id.RoomID]bool{}}
	h.join = func(ctx context.Context, cli *mautrix.Client, room id.RoomID, o joinOptions, log zerolog.Logger) (
		bridge.MatrixCall, error) {
		return bridge.OpenMatrix(cli, room, h.d.HTTP, log).WithCallers(o.callers).WithPeople(o.people).JoinCall(ctx, o.mode)
	}
	return h
}

// EventTypes are the Matrix event types to register OnEvent for (EventProcessor.On, in
// Init): call.member, m.room.member, rtc.notification, rtc.decline, m.call.invite and the
// Matrix 2.0 rtc.member.
func (h *Hub) EventTypes() []event.Type {
	if h == nil {
		return nil
	}
	return slices.Clone(eventTypes)
}

// PowerLevels adds the call entries to a portal's power-level overrides (events must not
// be nil): call.member and m.call.member at 0.
func (h *Hub) PowerLevels(events map[event.Type]int) {
	if h == nil {
		return
	}
	for t, level := range callLevels {
		events[t] = level
	}
}

// Bridged reports whether login's offer callID became a bridged call, for mautrix-whatsapp's
// call notice: a bridged call gets none.
func (h *Hub) Bridged(login LoginKey, callID string) bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	b := h.bridged[callKey{login, callID}]
	return b != nil && time.Since(b.at) <= h.t.recordMaxAge
}

// markBridged records an admitted call and drops the expired records; before is
// forgetBridged's. h.mu must be held.
func (h *Hub) markBridged(key callKey, before *bridgedCall) *bridgedCall {
	for k, b := range h.bridged {
		if !b.live && time.Since(b.at) > h.t.recordMaxAge {
			delete(h.bridged, k)
		}
	}
	b := &bridgedCall{at: time.Now(), live: true}
	if before != nil {
		b.notice = before.notice
	}
	h.bridged[key] = b
	return b
}

// forgetBridged drops and returns the record of a call that is offered again. A call that
// still runs here keeps it (nil): meowcaller hands out a contact's repeated offer too.
func (h *Hub) forgetBridged(key callKey) *bridgedCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	b := h.bridged[key]
	if b == nil || b.live {
		return nil
	}
	delete(h.bridged, key)
	return b
}

// room is room's state, created if needed. h.mu must be held.
func (h *Hub) room(room id.RoomID) *roomState {
	rs := h.rooms[room]
	if rs == nil {
		rs = &roomState{}
		h.rooms[room] = rs
	}
	return rs
}

// tidy forgets room's state once nothing is going on there. h.mu must be held.
func (h *Hub) tidy(room id.RoomID) {
	if rs := h.rooms[room]; rs != nil && rs.call == nil && rs.pending == nil {
		delete(h.rooms, room)
	}
}
