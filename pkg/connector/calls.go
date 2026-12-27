// mautrix-whatsapp - A Matrix-WhatsApp puppeting bridge.
// Copyright (C) 2026 The rtc-bridge authors
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package connector

// The glue between mautrix-whatsapp and rtc-bridge's call layer (pkg/portal), which
// bridges 1:1 WhatsApp voice and video calls into the DM portals and, from a group
// portal's call button (D83) or `call` command, WhatsApp group calls (m8-plan D43-D65), whose people join
// as their ghosts (m8b-plan), and rings a group portal for one that someone else starts
// (D76); pkg/waportal is WhatsApp's half of it. Everything here is
// reached from the one-line hooks tagged "rtc-bridge" in the upstream files; with
// network.calls.enabled false the hub is nil and every hook does what upstream does.

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"time"

	up "go.mau.fi/util/configupgrade"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/portal"
	"github.com/yoxcu/rtc-bridge/pkg/waportal"

	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// The hooked upstream files name these, so they need no import line.
type (
	callHub    = portal.Hub
	callConfig = portal.Config
	callLogin  = portal.LoginKey
)

func init() {
	// The upgrader keeps only the keys present in the base config, which is this.
	ExampleConfig += waportal.ExampleConfig
}

func upgradeCallsConfig(h up.Helper) {
	portal.UpgradeConfig(h)
}

// initCalls makes the call hub at the end of Init, after Matrix.Init and before Start:
// the Matrix event handlers must be registered before the appservice starts (the
// EventProcessor's handler map has no lock), and so must the calls commands (the command
// processor's map has none either). Bridge.Background is not known yet here (RunOnce sets
// it after Init), so attachCalls and onCallEvent check it.
func (wa *WhatsAppConnector) initCalls() {
	if !wa.Config.Calls.Enabled {
		wa.Bridge.Log.Info().Msg("calls disabled (config)")
		return
	}
	mc, ok := wa.Bridge.Matrix.(*matrix.Connector)
	switch {
	case !ok:
		wa.Bridge.Log.Error().Type("matrix_connector", wa.Bridge.Matrix).
			Msg("calls disabled: the Matrix connector is not the appservice one")
		return
	case mc.Config.AppService.AsyncTransactions:
		// Handlers would run in parallel goroutines and lose the event order the
		// outgoing-call trigger depends on.
		wa.Bridge.Log.Error().Msg("calls disabled: appservice.async_transactions is true")
		return
	}
	wa.calls = portal.New(waportal.Network, wa.Config.Calls, portal.Deps{
		NewClient: mc.AS.NewMautrixClient,
		Bot:       mc.Bot.UserID,
		Resolver:  callResolver{wa: wa, mc: mc},
		KV:        kvAdapter{wa.Bridge.DB.KV},
		HTTP:      &http.Client{},
		// The bot's texts name the calls command with it: in a portal only a prefixed
		// message is a command.
		CommandPrefix: wa.Bridge.Config.CommandPrefix,
	}, wa.Bridge.Log.With().Str("component", "calls").Logger())
	for _, t := range wa.calls.EventTypes() {
		mc.EventProcessor.On(t, wa.onCallEvent)
	}
	// Only with calls enabled: off is upstream, which has no such commands.
	wa.Bridge.Commands.(*commands.Processor).AddHandlers(cmdCalls, cmdCall, cmdRing)
	wa.Bridge.Log.Info().Msg("calls enabled")
}

// HelpSectionCalls is the calls commands' help section, after upstream's "Group invites".
var HelpSectionCalls = commands.HelpSection{Name: "Calls", Order: 26}

// cmdCalls shows or changes the sender's call setting (m6-plan D21: off, voice or video,
// per Matrix account, from the next call on); the hub has the texts and the store.
var cmdCalls = &commands.FullHandler{
	Func: func(ce *commands.Event) {
		ce.Reply(ce.Bridge.Network.(*WhatsAppConnector).calls.Command(ce.Ctx, ce.User.MXID, ce.Args))
	},
	Name: portal.CommandName,
	Help: commands.HelpMeta{
		Section:     HelpSectionCalls,
		Description: waportal.Network.CommandHelp(),
		Args:        portal.CommandArgs,
	},
	RequiresLogin: true,
}

// cmdCall calls the portal's contact as a WhatsApp voice call (m7-plan D42): the
// contact's ghost rings the room with a voice ring, and the owner's answer dials. It is
// the voice call Element Web has no button for in a portal. In a group portal the bot
// rings, and the answer calls the group (m8-plan D50), with the argument video as a video
// call (m8b-plan 4.1). No Requires flag: the hub's one lookup decides who may (the
// portal's owner, in a group portal the sender's login) and where (a DM or group portal),
// with its own texts, also outside portals. The hub replies nothing when the ring went out.
var cmdCall = &commands.FullHandler{
	Func: func(ce *commands.Event) {
		if reply := ce.Bridge.Network.(*WhatsAppConnector).calls.CallCommand(ce.Ctx, ce.RoomID, ce.User.MXID,
			ce.Args); reply != "" {
			ce.Reply(reply)
		}
	},
	Name: portal.CallCommandName,
	Help: commands.HelpMeta{
		Section:     HelpSectionCalls,
		Description: waportal.Network.CallCommandHelp(),
		Args:        waportal.Network.CallCommandArgs(),
	},
}

// cmdRing rings someone of the group portal's running call again (D78): who may and where is
// the hub's, as for cmdCall; it always has a reply.
var cmdRing = &commands.FullHandler{
	Func: func(ce *commands.Event) {
		ce.Reply(ce.Bridge.Network.(*WhatsAppConnector).calls.RingCommand(ce.Ctx, ce.RoomID, ce.User.MXID, ce.Args))
	},
	Name: portal.RingCommandName,
	Help: commands.HelpMeta{
		Section:     HelpSectionCalls,
		Description: waportal.Network.RingCommandHelp(),
		Args:        portal.RingCommandArgs,
	},
}

// onCallEvent is the hub's Matrix event handler; inert in push-only runs (RunOnce).
func (wa *WhatsAppConnector) onCallEvent(ctx context.Context, evt *event.Event) {
	if !wa.Bridge.Background {
		wa.calls.OnEvent(ctx, evt)
	}
}

// attachCalls attaches the call layer to a login's new WhatsApp client, from
// LoadUserLogin before mautrix-whatsapp's own event handler is added, so meowcaller sees
// every call stanza first. Not in push-only runs: nothing may preaccept there.
func (wa *WhatsAppConnector) attachCalls(w *WhatsAppClient) {
	if wa.calls == nil || wa.Bridge.Background {
		return
	}
	if err := waportal.Attach(wa.calls, w, portal.LoginKey(w.UserLogin.ID), w.UserLogin.UserMXID, w.Client); err != nil {
		// Not UserLogin.Log: its login_id is the account's number (m5-plan §10).
		wa.Bridge.Log.Err(err).Str("component", "calls").Str("login", logid.Hash(string(w.UserLogin.ID))).
			Msg("Failed to attach the call layer; this login bridges messages only")
	}
}

// callStartConverter is the ConvertMessageFunc of mautrix-whatsapp's call notice, which
// it posts only for calls the hub did not bridge. An offer older than WhatsApp's own ring
// time has stopped ringing (it arrived after a restart), so it is a missed call, not
// one to answer in the app. A nil hub keeps upstream's notice.
func (wa *WhatsAppConnector) callStartConverter(ts time.Time) func(context.Context, *bridgev2.Portal, bridgev2.MatrixAPI, string) (*bridgev2.ConvertedMessage, error) {
	if wa.calls == nil || time.Since(ts) <= bridge.MaxRingTimeout {
		return convertCallStart
	}
	return convertMissedCall
}

func convertMissedCall(_ context.Context, _ *bridgev2.Portal, _ bridgev2.MatrixAPI, callType string) (*bridgev2.ConvertedMessage, error) {
	text := "Missed WhatsApp call (while the bridge was offline)"
	if callType != "" {
		text = fmt.Sprintf("Missed WhatsApp %s call (while the bridge was offline)", callType)
	}
	return &bridgev2.ConvertedMessage{
		Parts: []*bridgev2.ConvertedMessagePart{{
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType: event.MsgText,
				Body:    text,
				BeeperActionMessage: &event.BeeperActionMessage{
					Type:     event.BeeperActionMessageCall,
					CallType: event.BeeperActionMessageCallType(callType),
				},
			},
		}},
	}, nil
}

// callResolver finds the DM and group portals and the ghosts of a group's people for the hub, from bridgev2's caches (and
// its DB on a cache miss, and for a group portal's logins).
type callResolver struct {
	wa *WhatsAppConnector
	mc *matrix.Connector
}

var _ portal.Resolver = callResolver{}

// Inbound finds the portal of the login's chat with an offer's caller, or of a group call's
// group (D76): the chat handleWACallStart posts its notice in, since the offer's LID-PN
// mapping is stored before either runs. A group portal is refused as Outbound's for the
// login's user; the call stays this login's, also when that user has another one in the group.
func (r callResolver) Inbound(ctx context.Context, login portal.LoginKey, peer string) (*portal.Room, error) {
	chat, err := types.ParseJID(peer)
	if err != nil {
		return nil, logid.MaskError(err)
	}
	ul, w, err := r.login(login)
	if err != nil {
		return nil, err
	}
	key := w.makeWAPortalKey(w.maybeConvertJIDToLID(ctx, chat.ToNonAD()))
	p, err := r.wa.Bridge.GetExistingPortalByKey(ctx, key)
	if err != nil {
		return nil, err
	}
	var room *portal.Room
	if p != nil && p.RoomType != database.RoomTypeDM {
		room, _, err = r.group(ctx, p, ul.UserMXID)
	} else {
		room, err = r.room(p, ul)
	}
	if err != nil {
		return nil, err
	} else if room == nil {
		return nil, portal.ErrNoPortal
	}
	return room, nil
}

// login is a loaded login and its client.
func (r callResolver) login(key portal.LoginKey) (*bridgev2.UserLogin, *WhatsAppClient, error) {
	ul := r.wa.Bridge.GetCachedUserLoginByID(networkid.UserLoginID(key))
	if ul == nil {
		return nil, nil, fmt.Errorf("login %s is not loaded", logid.Hash(string(key)))
	}
	w, ok := ul.Client.(*WhatsAppClient)
	if !ok {
		return nil, nil, fmt.Errorf("login %s has no WhatsApp client", logid.Hash(string(key)))
	}
	return ul, w, nil
}

// Member finds the ghost of a group call's person that is joined in the group's portal
// (m8b-plan, the user's answer to question 6): their LID's, else their phone number's,
// which a room from before WhatsApp's LIDs may still have. It never makes one join.
func (r callResolver) Member(ctx context.Context, login portal.LoginKey, room id.RoomID, name string) (id.UserID, error) {
	_, w, err := r.login(login)
	if err != nil {
		return "", err
	}
	person, err := types.ParseJID(name)
	if err != nil {
		return "", bridge.ErrNoGhost
	}
	lid, pn := person, person
	switch person.Server {
	case types.HiddenUserServer:
		pn, err = w.GetStore().LIDs.GetPNForLID(ctx, person)
	case types.DefaultUserServer:
		lid, err = w.GetStore().LIDs.GetLIDForPN(ctx, person)
	}
	if err != nil {
		return "", fmt.Errorf("looking up a person's other ID: %w", err)
	}
	if w.IsOwnJID(lid) || w.IsOwnJID(pn) {
		return "", bridge.ErrNoGhost
	}
	for _, jid := range []types.JID{lid, pn} { // an unknown one is the ghost of "", in no room
		ghost := r.mc.FormatGhostMXID(waid.MakeUserID(jid))
		member, err := r.mc.GetMemberInfo(ctx, room, ghost)
		if err != nil {
			return "", fmt.Errorf("reading a ghost's membership: %w", err)
		} else if member != nil && member.Membership == event.MembershipJoin {
			return ghost, nil
		}
	}
	return "", bridge.ErrNoGhost
}

// Outbound finds the DM or group portal with the Matrix room ID roomID and its login: a
// DM portal's own, a group portal's sender's (m8-plan D60, in group). nil for any other
// room, and for a portal whose login is not loaded.
func (r callResolver) Outbound(ctx context.Context, roomID id.RoomID, sender id.UserID) (*portal.Room, portal.LoginKey, error) {
	p, err := r.wa.Bridge.GetPortalByMXID(ctx, roomID)
	if err != nil || p == nil {
		return nil, "", err
	} else if p.RoomType != database.RoomTypeDM {
		return r.group(ctx, p, sender)
	} else if p.Receiver == "" {
		return nil, "", nil
	}
	ul := r.wa.Bridge.GetCachedUserLoginByID(p.Receiver)
	if ul == nil {
		r.wa.Bridge.Log.Debug().Str("component", "calls").Stringer("room_id", roomID).
			Str("sender", logid.Mask(string(sender))).Str("login", logid.Hash(string(p.Receiver))).
			Msg("Call membership in a DM portal whose login is not loaded")
		return nil, "", nil
	}
	room, err := r.room(p, ul)
	if err != nil || room == nil {
		return nil, "", err
	}
	return room, portal.LoginKey(ul.ID), nil
}

// group is p as a group portal sender may call from, with sender's login (m8-plan D60),
// or nil: no Matrix room, or not a WhatsApp group (a community's space, a newsletter, the
// status broadcast). One read of the logins in p, from the bridge DB, decides both
// refusals: none of sender's is portal.ErrNoLogin, and then another Matrix user's login or
// a relay in p is portal.ErrSharedPortal (D47). Of several of sender's it is the one that
// bridgev2 sends sender's messages with (FindPreferredLogin), or the first if none is
// logged in. The login need not be connected, nor loaded in
// bridgev2's cache (a start, a re-login): the hub says "not connected" for it, after
// D65's list, and a not-loaded login is the empty key, which the hub has none for. The
// Room's Ghost is empty: the bot is a group call's identity (D45).
func (r callResolver) group(ctx context.Context, p *bridgev2.Portal, sender id.UserID) (*portal.Room, portal.LoginKey, error) {
	if p.MXID == "" || p.RoomType != database.RoomTypeDefault {
		return nil, "", nil
	}
	chat, err := waid.ParsePortalID(p.ID)
	if err != nil {
		return nil, "", err
	} else if chat.Server != types.GroupServer {
		return nil, "", nil
	}
	logins, err := r.wa.Bridge.DB.UserLogin.GetAllInPortal(ctx, p.PortalKey)
	if err != nil {
		return nil, "", err
	}
	var own *database.UserLogin
	several := false
	// RelayLoginID, not Relay: Relay is nil while the relay's login is not loaded.
	shared := p.RelayLoginID != ""
	for _, l := range logins {
		if l.UserMXID != sender {
			shared = true
		} else if own == nil {
			own = l
		} else {
			several = true
		}
	}
	switch {
	case own == nil:
		return nil, "", portal.ErrNoLogin
	case shared:
		return nil, "", portal.ErrSharedPortal
	case several:
		user, err := r.wa.Bridge.GetUserByMXID(ctx, sender)
		if err != nil {
			return nil, "", err
		}
		preferred, _, err := p.FindPreferredLogin(ctx, user, false)
		if err == nil {
			own = preferred.UserLogin
		} else if !errors.Is(err, bridgev2.ErrNotLoggedIn) {
			return nil, "", err
		}
	}
	room := &portal.Room{ID: p.MXID, Owner: own.UserMXID, Peer: chat.String(), Group: true, Name: p.Name}
	ul := r.wa.Bridge.GetCachedUserLoginByID(own.ID)
	if ul == nil {
		r.wa.Bridge.Log.Debug().Str("component", "calls").Stringer("room_id", p.MXID).
			Str("sender", logid.Mask(string(sender))).Str("login", logid.Hash(string(own.ID))).
			Msg("Call in a group portal whose login is not loaded")
		return room, "", nil
	}
	return room, portal.LoginKey(ul.ID), nil
}

// room is p as a callable DM portal of ul, or nil: no portal, no Matrix room, not a DM,
// or not with a WhatsApp user (a bot, the chat with yourself).
func (r callResolver) room(p *bridgev2.Portal, ul *bridgev2.UserLogin) (*portal.Room, error) {
	if p == nil || p.MXID == "" || p.RoomType != database.RoomTypeDM || p.OtherUserID == "" {
		return nil, nil
	}
	peer, err := waid.ParsePortalID(p.ID)
	if err != nil {
		return nil, err
	}
	if peer.Server != types.DefaultUserServer && peer.Server != types.HiddenUserServer {
		return nil, nil
	}
	if w, ok := ul.Client.(*WhatsAppClient); ok && w.IsOwnJID(peer) {
		return nil, nil
	}
	return &portal.Room{ID: p.MXID, Ghost: r.mc.FormatGhostMXID(p.OtherUserID), Owner: ul.UserMXID, Peer: peer.String()}, nil
}

// kvAdapter is bridgev2's kv_store as the hub's KV.
type kvAdapter struct{ kv *database.KVQuery }

var _ portal.KV = kvAdapter{}

func (k kvAdapter) Get(ctx context.Context, key string) (string, error) {
	value, err := k.kv.GetWithError(ctx, database.Key(key))
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return value, err
}

func (k kvAdapter) Set(ctx context.Context, key, value string) error {
	return k.kv.SetWithError(ctx, database.Key(key), value)
}

func (k kvAdapter) Delete(ctx context.Context, key string) error {
	return k.kv.DeleteWithError(ctx, database.Key(key))
}
