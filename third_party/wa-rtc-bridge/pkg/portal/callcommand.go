package portal

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/logid"
	"wa-rtc-bridge/pkg/matrix/rtc"
	"wa-rtc-bridge/pkg/wa"
)

// CallCommandName, CallCommandArgs and CallCommandHelp are the bot command `call`'s
// (bridgev2's commands.FullHandler Name and HelpMeta Args, Description, section "Calls"),
// registered by the glue next to `calls`, so only when calls are enabled (m7-plan D42).
// It is the voice call Element Web has no button for in a DM portal (the bot counts as
// a third member there), and in a group portal the only way to call the group (m8-plan
// D49), with the argument video as a video call (m8b-plan 4.1): the help says all three.
const (
	CallCommandName = "call"
	CallCommandArgs = "[" + callVideoArg + "]"
	CallCommandHelp = "Call this chat on WhatsApp as a voice call: you get a voice ring here; answer it and " +
		"WhatsApp rings the contact, or in a group chat its members (where group calls are switched on for you). " +
		"`" + callVideoArg + "` calls a group with your camera (where group video is switched on). " +
		"For a video call to a contact, use the video call button."

	callVideoArg = "video"
)

// The command's own replies; its other refusals are the bot's notices (outboundRefusal).
var (
	replyNotOwner = notice{"not_owner", "Only the WhatsApp account of this chat can call from it"}
	replyInCall   = notice{"in_call", "A WhatsApp call is already ringing or running in this chat: answer or join it"}
)

// replyUsage and replyNotPortal name the command with prefix, as noticeCallsOff does.
func replyUsage(prefix string) notice {
	return notice{"usage", "Usage: `" + prefix + " " + CallCommandName + " " + CallCommandArgs + "`"}
}

// replyVideoNoGroup refuses `call video` in a DM portal, whose room has Element's button.
func replyVideoNoGroup(prefix string) notice {
	return notice{"video_no_group", "`" + prefix + " " + CallCommandName + " " + callVideoArg +
		"` works only in a WhatsApp group's room. For a video call to this contact, use the video call button."}
}

func replyNotPortal(prefix string) notice {
	return notice{"not_portal", "`" + prefix + " " + CallCommandName +
		"` works only in a WhatsApp chat's room (a contact's or a group's)"}
}

// The command's refusals in a group portal before the ring (m8-plan D47, D51, D65).
var (
	replyShared = notice{"shared",
		"Group calls are not bridged in a group that other Matrix users share through this bridge."}
	replyGroupsOff = notice{"group_calls_off", "Group calls are not switched on for your account on this bridge."}
	replyNoMembers = notice{"no_members", "This WhatsApp group has no other members to call."}
	replyMultiOff  = notice{"multi_off",
		"Calls to groups with more than one other member are not switched on yet on this bridge."}
	replyRoster = notice{"roster_unreadable", "Could not read this group's members from WhatsApp; try again."}
	// replyCallState: D50's check could not read the room's call memberships.
	replyCallState = notice{"call_state_unreadable",
		"Could not read this room's Element call: try again in a few seconds"}
)

// replyGroupVideoOff refuses `call video` while calls.group_calls.video is off.
func replyGroupVideoOff(prefix string) notice {
	return notice{"group_video_off", "Group video calls are not switched on yet on this bridge, so nobody was called. " +
		"For a voice call, send `" + prefix + " " + CallCommandName + "`."}
}

// replyGroupRing and replyGroupVideoRing are the replies to an admitted `!wa call` and
// `!wa call video` in a group portal (D50): the bot's ring alone does not say that your
// answer rings every member.
const (
	replyGroupRing      = "Answer the ring here to call this group on WhatsApp. Every member's phone rings."
	replyGroupVideoRing = "Answer the ring here to call this group on WhatsApp as a video call. Every member's phone rings."
)

// replyGroupVoiceRing is the reply to `!wa call video` when the owner's setting allows no
// video: the call goes out as a voice call.
func replyGroupVoiceRing(prefix string) string {
	return replyGroupRing + " It is a voice call and nobody sees your camera: video is off for you (`" + prefix + " " +
		CommandName + " " + settingVoice.String() + "`)."
}

func replyNoLogin(prefix string) notice {
	return notice{"no_login", "`" + prefix + " " + CallCommandName + "` works only in a WhatsApp chat your account is in"}
}

// replyTooLarge names meowcaller's bound and the group's size n (a count, no member).
func replyTooLarge(n int) notice {
	return notice{"too_large", fmt.Sprintf("A WhatsApp group call rings at most %d other members; this group has %d.",
		meowcaller.MaxGroupCallTargets, n)}
}

// groupCallHow is how to call the WhatsApp group from its portal once you are in the room's
// Element call, which Element Call never leaves by itself there and which refuses the
// command (D50): the one instruction of D49's hint, its late-answer notice and D50's
// refusal (m8-plan §4.4 item 10). It names the command with prefix, as noticeCallsOff does.
func groupCallHow(prefix string) string {
	return "To call this WhatsApp group, leave the Element call, then send `" + prefix + " " + CallCommandName + "`."
}

// replyInElementCall is D50's refusal.
func replyInElementCall(prefix string) notice {
	return notice{"in_element_call", "You are in this room's Element call. " + groupCallHow(prefix)}
}

// CallCommand runs the bot command `call` that sender sent in room with its arguments,
// and returns the reply for bridgev2's commands.Event.Reply, "" when the ring went out:
// the ring is the answer, as the call button has no start notice. The contact's ghost
// joins the portal's call and rings the room with a voice ring; the first human to join
// (your answer) dials the contact as a WhatsApp voice call, with the ringback until the
// accept: bridge.RunOutbound with its ring, the trigger's admission and mode
// (OutgoingVideo of the "audio" intent). It takes the room ID, not bridgev2's portal: the
// lookup is the trigger's Resolver.Outbound, which also refuses a room that is no portal
// (and a group portal shared or without your login, m8-plan D47, D60), and only the
// portal's owner may call. bridgev2 runs it on its own goroutine; it meets the room's
// events under h.mu only.
//
// In a group portal (D50, D51) the bot rings you, and the reply says so; your answer
// dials the members it read before the ring, as one WhatsApp call (one member: a 1:1 call
// to them), a voice call without your camera, or with the argument video a video call with
// it (m8b-plan 4.1): only where the config allows it (GroupCalls.Video), and as a voice
// call if the owner's setting is voice, which the reply says. Where GroupCalls.Video allows
// it and that setting too, the members' tiles show their cameras in either call (4.2). Group calls are for the users
// D65 lists: anyone else gets replyGroupsOff before any other group reply. The refusals that
// need no I/O come before groupTargets, in a DM portal's order, so no roster is read for a
// call refused anyway.
func (h *Hub) CallCommand(ctx context.Context, room id.RoomID, sender id.UserID, args []string) string {
	if h == nil {
		return ""
	}
	log := h.log.With().Str("direction", "outbound").Str("start", "command").Stringer("room_id", room).
		Str("sender", logid.Mask(string(sender))).Logger()
	refuse := func(n notice) string {
		log.Info().Str("why", n.kind).Msg("call command refused")
		return n.text
	}
	intent := rtc.IntentAudio
	switch {
	case len(args) == 0:
	case len(args) == 1 && strings.EqualFold(args[0], callVideoArg):
		intent = rtc.IntentVideo
	default:
		return refuse(replyUsage(h.d.CommandPrefix))
	}
	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	portal, login, err := h.d.Resolver.Outbound(rctx, room, sender)
	cancel()
	// D65 first, once, for every group portal: an unlisted user is not told that the portal
	// is shared or has no login of theirs. In a group portal the Resolver's Owner is the
	// sender (D60), so the check is keyed by the sender.
	group := errors.Is(err, ErrSharedPortal) || errors.Is(err, ErrNoLogin) ||
		(err == nil && portal != nil && portal.group())
	if group && !h.cfg.groupCalls(sender) {
		return refuse(replyGroupsOff)
	}
	switch {
	case errors.Is(err, ErrSharedPortal):
		return refuse(replyShared)
	case errors.Is(err, ErrNoLogin):
		return refuse(replyNoLogin(h.d.CommandPrefix))
	case err != nil:
		log.Warn().Err(err).Msg("looking up the portal failed")
		return refuse(replyNotPortal(h.d.CommandPrefix))
	case portal == nil:
		return refuse(replyNotPortal(h.d.CommandPrefix))
	case sender != portal.Owner:
		return refuse(replyNotOwner)
	case intent == rtc.IntentVideo && !group:
		return refuse(replyVideoNoGroup(h.d.CommandPrefix))
	case intent == rtc.IntentVideo && !h.cfg.GroupCalls.Video:
		return refuse(replyGroupVideoOff(h.d.CommandPrefix))
	}
	s, settingErr := h.setting(ctx, portal.Owner)
	if settingErr != nil {
		log.Warn().Err(settingErr).Msg("reading the call setting failed")
	}
	people := s.limit(bridge.OutgoingVideo(intent)) // the members' tiles, in a group portal
	mode := portal.videoLimit(people)
	if !h.cfg.GroupCalls.Video {
		people = bridge.VideoNone
	}
	var targets []types.JID
	var readAt time.Time // when D50's state read began; zero in a DM portal
	reply := ""          // a DM portal's: the ring is the answer
	if portal.group() {
		h.mu.Lock()
		l := h.current[login]
		refusal := h.commandRefusal(*portal, l, s, settingErr, time.Time{}, false)
		h.mu.Unlock()
		if refusal.kind == "" {
			targets, readAt, refusal = h.groupTargets(ctx, *portal, l, log)
		}
		if refusal.kind != "" {
			return refuse(refusal)
		}
		switch {
		case mode == bridge.VideoCall:
			reply = replyGroupVideoRing
		case intent == rtc.IntentVideo:
			reply = replyGroupVoiceRing(h.d.CommandPrefix)
		default:
			reply = replyGroupRing
		}
		log = log.With().Int("members", len(targets)).Logger()
	}
	h.mu.Lock()
	l := h.current[login]
	refusal := h.commandRefusal(*portal, l, s, settingErr, readAt, true)
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	if refusal.kind == "" {
		h.room(room).call = c
		l.wg.Add(1)
	}
	h.mu.Unlock()
	if l != nil {
		log = log.With().Str("peer_jid", l.sess.LogJID(ctx, portal.Peer)).Logger()
	}
	if refusal.kind != "" {
		return refuse(refusal)
	}
	msg := "call command: ringing you, then calling the contact on WhatsApp"
	if portal.group() {
		log = log.With().Stringer("people_video_mode", people).Logger()
		msg = "call command: ringing you, then calling the group on WhatsApp"
	}
	log.Info().Stringer("setting", s).Stringer("video_mode", mode).Msg(msg)
	go h.runOutbound(l, *portal, c, nil, targets, mode, people, log)
	return reply
}

// commandRefusal is why `!wa call` in room on l is refused: a call already in the room
// (replyInCall, checked before outboundRefusal, which takes the gate when it admits); in
// a group portal a membership of one of the room's callers that the hub got since
// (D50's check again at the admission: one that came during or after groupTargets' state
// read; zero since: none); then callRefusal's reasons, and with admit the gate
// (outboundRefusal). h.mu must be held.
func (h *Hub) commandRefusal(room Room, l *login, s callSetting, settingErr error, since time.Time,
	admit bool) notice {
	switch rs := h.rooms[room.ID]; {
	case rs != nil && rs.call != nil:
		return replyInCall
	case !since.IsZero() && h.callerJoined(room, since):
		return replyInElementCall(h.d.CommandPrefix)
	case admit:
		return h.outboundRefusal(room.ID, l, s, settingErr)
	}
	return h.callRefusal(room.ID, l, s, settingErr)
}

// callerJoined reports whether the hub got an active membership of one of room's callers
// at or after since that is still the newest for its state key. h.mu must be held.
func (h *Hub) callerJoined(room Room, since time.Time) bool {
	callers := room.callers()
	if callers == nil {
		return false
	}
	for _, m := range h.members[room.ID] {
		if m.active && callers(m.sender) && !m.at.Before(since) {
			return true
		}
	}
	return false
}

// groupTargets are `!wa call`'s checks in the group portal room that ask WhatsApp or the
// homeserver, after CallCommand's local ones (D65's list, then commandRefusal's: the room's
// call, a late answer, the setting, the login on l connected, the sweep); none of them
// may ring: the members a call would ring (one roster read; D51's bounds, and D65's
// multi for a WhatsApp group call, wa.IsGroupCall), then D50: none of the room's callers in its Element call
// (one state read), whose membership would answer the ring at once. It returns the
// members and when the state read began (the admission refuses a caller's membership the
// hub got since), or the refusal.
func (h *Hub) groupTargets(ctx context.Context, room Room, l *login, log zerolog.Logger) ([]types.JID, time.Time,
	notice) {
	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	targets, err := l.sess.GroupCallTargets(rctx, room.Peer)
	cancel()
	if err != nil {
		log.Warn().Err(err).Msg("reading the group's members failed") // masked by wa.Session
		return nil, time.Time{}, replyRoster
	}
	switch n := len(targets); {
	case n == 0:
		return nil, time.Time{}, replyNoMembers
	case n > meowcaller.MaxGroupCallTargets:
		return nil, time.Time{}, replyTooLarge(n)
	case wa.IsGroupCall(targets) && !h.cfg.GroupCalls.Multi: // DialGroup's split (D51)
		return nil, time.Time{}, replyMultiOff
	}
	readAt := time.Now()
	rctx, cancel = context.WithTimeout(ctx, requestTimeout)
	present, err := rtc.CallMembers(rctx, h.d.NewClient(h.d.Bot), room.ID, readAt)
	cancel()
	if err != nil {
		log.Warn().Err(err).Msg("reading the room's call memberships failed")
		return nil, time.Time{}, replyCallState
	}
	callers := room.callers()
	for _, m := range present {
		if m.Active && callers(m.Sender) {
			return nil, time.Time{}, replyInElementCall(h.d.CommandPrefix)
		}
	}
	return targets, readAt, notice{}
}
