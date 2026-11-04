package portal

import (
	"context"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/logid"
	"wa-rtc-bridge/pkg/matrix/rtc"
)

// CallCommandName and CallCommandHelp are the bot command `call`'s (bridgev2's
// commands.FullHandler Name and HelpMeta Description, section "Calls", no arguments),
// registered by the glue next to `calls`, so only when calls are enabled (m7-plan D42).
// It is the voice call Element Web has no button for in a portal: the bot counts as a
// third member there.
const (
	CallCommandName = "call"
	CallCommandHelp = "Call this chat's contact on WhatsApp as a voice call: you get a voice ring here; answer it " +
		"and WhatsApp rings the contact. For a video call, use the video call button."
)

// The command's own replies; its other refusals are the bot's notices (outboundRefusal).
var (
	replyNotOwner = notice{"not_owner", "Only the WhatsApp account of this chat can call from it"}
	replyInCall   = notice{"in_call", "A WhatsApp call is already ringing or running in this chat: answer or join it"}
)

// replyUsage and replyNotPortal name the command with prefix, as noticeCallsOff does.
func replyUsage(prefix string) notice {
	return notice{"usage", "Usage: `" + prefix + " " + CallCommandName + "`"}
}

func replyNotPortal(prefix string) notice {
	return notice{"not_portal", "`" + prefix + " " + CallCommandName + "` works only in a chat with one WhatsApp contact"}
}

// CallCommand runs the bot command `call` that sender sent in room with its arguments,
// and returns the reply for bridgev2's commands.Event.Reply, "" when the ring went out:
// the ring is the answer, as the call button has no start notice. The contact's ghost
// joins the portal's call and rings the room with a voice ring; the first human to join
// (your answer) dials the contact as a WhatsApp voice call, with the ringback until the
// accept: bridge.RunOutbound with its ring, the trigger's admission and mode
// (OutgoingVideo of the "audio" intent). It takes the room ID, not bridgev2's portal: the
// lookup is the trigger's Resolver.Outbound, which also refuses a room that is no DM
// portal, and only the portal's owner may call. bridgev2 runs it on its own goroutine;
// it meets the room's events under h.mu only.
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
	if len(args) > 0 {
		return refuse(replyUsage(h.d.CommandPrefix))
	}
	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	portal, login, err := h.d.Resolver.Outbound(rctx, room, sender)
	cancel()
	switch {
	case err != nil:
		log.Warn().Err(err).Msg("looking up the portal failed")
		return refuse(replyNotPortal(h.d.CommandPrefix))
	case portal == nil:
		return refuse(replyNotPortal(h.d.CommandPrefix))
	case sender != portal.Owner:
		return refuse(replyNotOwner)
	}
	s, settingErr := h.setting(ctx, portal.Owner)
	if settingErr != nil {
		log.Warn().Err(settingErr).Msg("reading the call setting failed")
	}
	h.mu.Lock()
	l := h.current[login]
	refusal := replyInCall // checked before outboundRefusal, which takes the gate when it admits
	if rs := h.rooms[room]; rs == nil || rs.call == nil {
		refusal = h.outboundRefusal(room, l, s, settingErr)
	}
	c := &activeCall{events: make(chan *event.Event, eventBuffer)}
	if refusal.kind == "" {
		h.room(room).call = c
		l.wg.Add(1)
	}
	h.mu.Unlock()
	if l != nil {
		log = log.With().Str("peer_jid", l.sess.LID(ctx, portal.Peer).String()).Logger()
	}
	if refusal.kind != "" {
		return refuse(refusal)
	}
	log.Info().Stringer("setting", s).Msg("call command: ringing you, then calling the contact on WhatsApp")
	go h.runOutbound(l, *portal, c, nil, s.limit(bridge.OutgoingVideo(rtc.IntentAudio)), log)
	return ""
}
