package portal

import (
	"context"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
	waLog "go.mau.fi/whatsmeow/util/log"
)

// A group call from the stanza to the room and back, through Attach with the real whatsmeow
// and meowcaller, whose stanzas are kept instead of sent: it rings in the group's portal, your
// join sends the one accept, and leaving sends nothing (D76).
func TestGroupOfferThroughAttach(t *testing.T) {
	e := newGroupEnv(t, groupCalls(true), false)
	own := types.JID{User: "100000001", Device: 1, Server: types.HiddenUserServer}
	pn := types.NewADJID(string(loginA), 0, 1)
	ik, none := keys.NewKeyPair(), &store.NoopStore{}
	cli := whatsmeow.NewClient(&store.Device{NoiseKey: keys.NewKeyPair(), IdentityKey: ik, SignedPreKey: ik.CreateSignedPreKey(1),
		ID: &pn, LID: own, Log: waLog.Noop,
		Identities: none, Sessions: none, PreKeys: none, SenderKeys: none, AppStateKeys: none, AppState: none, Contacts: none,
		ChatSettings: none, MsgSecrets: none, PrivacyTokens: none, NCTSalt: none, EventBuffer: none, LIDs: none, Container: none,
	}, waLog.Noop)
	cli.SynchronousAck = true
	e.h.Detach(e.l.key)
	if err := e.h.Attach("real", loginA, cli); err != nil {
		t.Fatal(err)
	}
	defer e.h.Detach("real")
	e.h.mu.Lock()
	l := e.h.logins["real"]
	e.h.mu.Unlock()
	e.waitSwept(l)

	var mu sync.Mutex
	var sent []string
	eng := reflect.ValueOf(l.sess.(waSession).s.Calls).Elem().FieldByName("eng").Elem()
	send := eng.FieldByName("sendCallNode")
	reflect.NewAt(send.Type(), unsafe.Pointer(send.UnsafeAddr())).Elem().Set(reflect.ValueOf(
		func(_ context.Context, n waBinary.Node) error {
			mu.Lock()
			defer mu.Unlock()
			sent = append(sent, n.GetChildren()[0].Tag)
			return nil
		}))
	take := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(sent)
	}

	caller := types.JID{User: "200000002", Device: 3, Server: types.HiddenUserServer}
	person := func(jid types.JID, state string, devices ...waBinary.Node) waBinary.Node {
		n := waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid.ToNonAD(), "state": state}}
		if devices != nil {
			n.Content = devices
		}
		return n
	}
	cli.DangerousInternals().HandleCallEvent(t.Context(), &waBinary.Node{Tag: "call",
		Attrs: waBinary.Attrs{"from": caller, "id": "S1", "t": strconv.FormatInt(time.Now().Unix(), 10)},
		Content: []waBinary.Node{{Tag: "offer", Attrs: waBinary.Attrs{"call-id": "CALL1", "call-creator": caller},
			Content: []waBinary.Node{{Tag: "group_info", Attrs: waBinary.Attrs{"transaction-id": "1", "media": "audio",
				"connected-limit": "32", "joinable": "1", "group-jid": groupG}, Content: []waBinary.Node{
				person(caller, "connected", waBinary.Node{Tag: "device", Attrs: waBinary.Attrs{"jid": caller, "pid": "1"}}),
				person(own, "invited"),
				person(types.NewJID("300000003", types.HiddenUserServer), "outgoing")}}}}}})
	if !e.h.Bridged(loginA, "CALL1") {
		t.Fatalf("not bridged:\n%s", e.logs)
	}
	e.waitRings(t, 1)
	if got := take(); !slices.Equal(got, []string{"preaccept"}) {
		t.Errorf("while it rings %q were sent", got)
	}
	e.ownerJoins(roomG)
	waitFor(t, "the accept", func() bool { return slices.Contains(take(), "accept") })
	e.ownerLeaves(roomG)
	if got := e.botNotices(t, 1)[0]; !strings.HasPrefix(got, "WhatsApp call from "+groupName+" ended after ") {
		t.Errorf("notice %q", got)
	}
	if got := take(); !slices.Equal(got, []string{"preaccept", "accept"}) {
		t.Errorf("sent %q", got)
	}
}
