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

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unsafe"

	"github.com/rs/zerolog"
	up "go.mau.fi/util/configupgrade"
	"go.mau.fi/util/dbutil"
	_ "go.mau.fi/util/dbutil/litestream" // the sqlite3-fk-wal driver
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store/sqlstore"
	whatsmeowUpgrades "go.mau.fi/whatsmeow/store/sqlstore/upgrades"
	"go.mau.fi/whatsmeow/types"
	waLog "go.mau.fi/whatsmeow/util/log"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/format"
	"maunium.net/go/mautrix/id"

	"github.com/yoxcu/rtc-bridge/pkg/bridge"
	"github.com/yoxcu/rtc-bridge/pkg/logid"
	"github.com/yoxcu/rtc-bridge/pkg/portal"
	"github.com/yoxcu/rtc-bridge/pkg/waportal"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/wadb"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// upstreamExampleConfig is mautrix-whatsapp's own example config, as a config written
// before the fork has it.
var upstreamExampleConfig = strings.TrimSuffix(ExampleConfig, waportal.ExampleConfig)

// TestCallsConfigUpgrade runs the network section through the fork's upgrader the way
// mxmain does (proxied under "network", with the example config as the base).
func TestCallsConfigUpgrade(t *testing.T) {
	if upstreamExampleConfig == ExampleConfig {
		t.Fatal("ExampleConfig does not end with the calls block")
	}
	indent := func(s string) string {
		return "network:\n    " + strings.ReplaceAll(strings.TrimSuffix(s, "\n"), "\n", "\n    ") + "\n"
	}
	wa := &WhatsAppConnector{}
	_, _, upgrader := wa.GetConfig()
	base := indent(ExampleConfig)
	full := up.MergeUpgraders(base, &up.ProxyUpgrader{Target: upgrader, Prefix: []string{"network"}})
	// The example's group_calls.users is an empty list, not a missing one.
	noGroups := portal.GroupCalls{Users: []id.UserID{}}
	defaults := portal.Config{RingRecipientWorkaround: true, RingRecipientPulse: portal.DefaultRingRecipientPulse, HoldPauseMedia: true,
		GroupCalls: noGroups}
	mine := strings.Replace(upstreamExampleConfig, "os_name: Mautrix-WhatsApp bridge", "os_name: mine", 1)
	if mine == upstreamExampleConfig {
		t.Fatal("the example config's os_name changed; fix the test")
	}
	for _, tc := range []struct {
		name, old string
		want      portal.Config
	}{
		{"before the fork", mine, defaults},
		{"set", mine + "calls:\n    enabled: true\n    ring_recipient_pulse: 3s\n",
			portal.Config{Enabled: true, RingRecipientWorkaround: true, RingRecipientPulse: 3 * time.Second, HoldPauseMedia: true,
				GroupCalls: noGroups}},
		{"workaround off", mine + "calls:\n    enabled: true\n    ring_recipient_workaround: false\n",
			portal.Config{Enabled: true, RingRecipientPulse: portal.DefaultRingRecipientPulse, HoldPauseMedia: true, GroupCalls: noGroups}},
		{"group calls", mine + "calls:\n    enabled: true\n    group_calls:\n        users: ['@bob:example.com']\n" +
			"        multi: true\n        video: true\n",
			portal.Config{Enabled: true, RingRecipientWorkaround: true, RingRecipientPulse: portal.DefaultRingRecipientPulse, HoldPauseMedia: true,
				GroupCalls: portal.GroupCalls{Users: []id.UserID{"@bob:example.com"}, Multi: true, Video: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out, err := up.DoBytes([]byte(indent(tc.old)), full)
			if err != nil {
				t.Fatal(err)
			}
			var got struct {
				Network Config `yaml:"network"`
			}
			if err := yaml.Unmarshal(out, &got); err != nil {
				t.Fatalf("%v\n%s", err, out)
			}
			if !reflect.DeepEqual(got.Network.Calls, tc.want) || got.Network.OSName != "mine" {
				t.Errorf("upgraded calls = %+v (os_name %q), want %+v\n%s", got.Network.Calls, got.Network.OSName, tc.want, out)
			}
		})
	}
}

// logBuf collects zerolog's JSON lines; the hub logs from its own goroutines too.
type logBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *logBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *logBuf) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// lines are the logged lines with the given message, as "message login" (login, the
// login ID's hash, may be empty).
func (b *logBuf) lines(t *testing.T, messages ...string) []string {
	t.Helper()
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []string
	for _, l := range strings.Split(strings.TrimSpace(b.buf.String()), "\n") {
		if l == "" {
			continue
		}
		var f struct {
			Message string `json:"message"`
			Login   string `json:"login"`
		}
		if err := json.Unmarshal([]byte(l), &f); err != nil {
			t.Fatalf("log line %q: %v", l, err)
		}
		for _, m := range messages {
			if f.Message == m {
				out = append(out, strings.TrimSpace(f.Message+" "+f.Login))
			}
		}
	}
	return out
}

// handlers counts the handlers registered on ep (its map is unexported).
func handlers(ep *appservice.EventProcessor) (n int) {
	m := reflect.ValueOf(ep).Elem().FieldByName("handlers")
	for _, k := range m.MapKeys() {
		n += m.MapIndex(k).Len()
	}
	return n
}

// matrixStub and networkStub are connectors whose Init does nothing: bridgev2.NewBridge
// makes the bridge's caches with them, then testConnector puts the real ones in place.
type matrixStub struct{ bridgev2.MatrixConnector }

func (matrixStub) Init(*bridgev2.Bridge)         {}
func (matrixStub) BotIntent() bridgev2.MatrixAPI { return nil }

type networkStub struct{ bridgev2.NetworkConnector }

func (networkStub) Init(*bridgev2.Bridge) {}
func (networkStub) GetDBMetaTypes() database.MetaTypes {
	return (&WhatsAppConnector{}).GetDBMetaTypes()
}

// testConnector is a WhatsAppConnector with a sqlite bridge DB and whatsmeow store, and
// an appservice Matrix connector that is never started.
func testConnector(t *testing.T, cfg portal.Config, async bool) (*WhatsAppConnector, *matrix.Connector, *logBuf) {
	t.Helper()
	ctx := context.Background()
	logs := &logBuf{}
	log := zerolog.New(logs)
	db, err := dbutil.NewWithDialect("file:"+filepath.Join(t.TempDir(), "bridge.db")+"?_txlock=immediate", "sqlite3-fk-wal")
	if err != nil {
		t.Fatal(err)
	}
	db.RawDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	br := bridgev2.NewBridge("test", db, log, &bridgeconfig.BridgeConfig{CommandPrefix: "!wa"},
		matrixStub{}, networkStub{}, func(br *bridgev2.Bridge) bridgev2.CommandProcessor { return commands.NewProcessor(br) })
	if err := br.DB.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}
	devices := sqlstore.NewWithWrappedDB(db.Child("whatsmeow_version", whatsmeowUpgrades.Table, dbutil.ZeroLogger(log)), waLog.Noop)
	if err := devices.Upgrade(ctx); err != nil {
		t.Fatal(err)
	}

	as := &appservice.AppService{}
	mc := &matrix.Connector{AS: as, Bot: &appservice.IntentAPI{UserID: "@whatsappbot:example.com"},
		Config: &bridgeconfig.Config{}, EventProcessor: appservice.NewEventProcessor(as)}
	mc.Config.AppService.AsyncTransactions = async
	mc.Config.AppService.UsernameTemplate = "whatsapp_{{.}}"
	mc.Config.Homeserver.Domain = "example.com"
	mc.EventProcessor.ExecMode = appservice.Sync
	wa := &WhatsAppConnector{Bridge: br, DeviceStore: devices}
	br.Matrix, br.Network, br.BackgroundCtx = mc, wa, ctx
	wa.Config.Calls = cfg
	wa.Config.HistorySync.MediaRequests.MaxAsyncHandle = 1
	wa.initCalls()
	return wa, mc, logs
}

func TestInitCalls(t *testing.T) {
	for _, tc := range []struct {
		name    string
		enabled bool
		async   bool
		log     string
	}{
		{"disabled", false, false, "calls disabled (config)"},
		{"async transactions", true, true, "calls disabled: appservice.async_transactions is true"},
		{"enabled", true, false, "calls enabled"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wa, mc, logs := testConnector(t, portal.Config{Enabled: tc.enabled}, tc.async)
			on := tc.enabled && !tc.async
			if (wa.calls != nil) != on {
				t.Errorf("hub %v, want one: %v", wa.calls, on)
			}
			want := 0
			if on {
				want = len(wa.calls.EventTypes())
			}
			if n := handlers(mc.EventProcessor); n != want {
				t.Errorf("%d Matrix handlers registered, want %d", n, want)
			}
			if got := logs.lines(t, tc.log); len(got) != 1 {
				t.Errorf("%q logged %d times", tc.log, len(got))
			}
		})
	}

	t.Run("not the appservice connector", func(t *testing.T) {
		wa := &WhatsAppConnector{Bridge: &bridgev2.Bridge{Log: zerolog.Nop()}}
		wa.Config.Calls.Enabled = true
		wa.initCalls()
		if wa.calls != nil {
			t.Error("a hub without the appservice connector")
		}
	})
}

// fakeBot is the bridge bot as commands.Event.Reply uses it: it records the replies.
type fakeBot struct {
	bridgev2.MatrixAPI
	replies []string
}

func (b *fakeBot) SendMessage(_ context.Context, _ id.RoomID, _ event.Type, content *event.Content,
	_ *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	b.replies = append(b.replies, content.Parsed.(*event.MessageEventContent).Body)
	return &mautrix.RespSendEvent{EventID: "$reply"}, nil
}

// testUser is bob, a Matrix user without a login.
func testUser(wa *WhatsAppConnector) *bridgev2.User {
	return &bridgev2.User{User: &database.User{MXID: "@bob:example.com", ManagementRoom: "!mgmt:example.com"},
		Bridge: wa.Bridge}
}

// TestCallsHelp: the calls commands are registered with calls enabled only, in their
// own help section, each line in the bridge's style.
func TestCallsHelp(t *testing.T) {
	const section = "#### Calls\n" +
		"**call** [video] - Call this chat on WhatsApp as a voice call: you get a voice ring here; answer it and WhatsApp " +
		"rings the contact, or in a group chat its members (where group calls are switched on for you). `video` " +
		"calls a group with your camera (where group video is switched on). For a video call to a contact, use the video call button.\n" +
		"**calls** [off/voice/video] - Show or change how your WhatsApp calls are bridged: off, voice or " +
		"video (the default).\n" +
		"**ring** [_name_] - During a WhatsApp group call: ring again who is not in it. Without a name: everyone. " +
		"With one: that person; a part of the name is enough, and a small typing error does no harm.\n\n"
	for _, enabled := range []bool{false, true} {
		wa, _, _ := testConnector(t, portal.Config{Enabled: enabled}, false)
		u := testUser(wa)
		help := commands.FormatHelp(&commands.Event{Bridge: wa.Bridge, Processor: wa.Bridge.Commands.(*commands.Processor),
			User: u, RoomID: u.ManagementRoom})
		if got := strings.Contains(help, section); got != enabled {
			t.Errorf("calls enabled %v: the help has the calls section: %v\n%s", enabled, got, help)
		}
		if !enabled && strings.Contains(help, "#### Calls") {
			t.Errorf("calls disabled: the help has a calls section\n%s", help)
		}
	}
}

// TestCallsCommand: the calls command's replies are the hub's, with the value stored in
// the real bridge DB through kvAdapter.
func TestCallsCommand(t *testing.T) {
	ctx := context.Background()

	wa, _, _ := testConnector(t, portal.Config{Enabled: true}, false)
	bot := &fakeBot{}
	log := zerolog.Nop()
	u := testUser(wa)
	ce := &commands.Event{Bot: bot, Bridge: wa.Bridge, User: u, Ctx: ctx, RoomID: u.ManagementRoom,
		OrigRoomID: u.ManagementRoom, Command: "calls", Log: &log}
	cmdCalls.Run(ce) // bob has no login
	ce.Args = []string{"voice"}
	cmdCalls.Func(ce)
	ce.Args = nil
	cmdCalls.Func(ce)
	want := []string{"That command requires you to be logged in.",
		"Your WhatsApp calls: **voice**, from the next call on. Calls ring in Matrix as voice calls, video calls " +
			"included (you don't see the contact's camera, and they don't see yours).",
		"Your WhatsApp calls: **voice**. Calls ring in Matrix as voice calls, video calls included (you don't see the " +
			"contact's camera, and they don't see yours). Change it with `!wa calls off`, `!wa calls voice` or " +
			"`!wa calls video`."}
	for i := range want {
		want[i] = format.RenderMarkdown(want[i], true, false).Body
	}
	if !slices.Equal(bot.replies, want) {
		t.Errorf("replies\n%q\nwant\n%q", bot.replies, want)
	}
	if v, err := wa.Bridge.DB.KV.GetWithError(ctx, "wa_rtc_calls_setting:@bob:example.com"); v != "voice" || err != nil {
		t.Errorf("stored %q, %v", v, err)
	}
}

// TestCallCommand: the call command has no Requires flag, so a user without a login
// reaches the hub, which answers outside a DM portal with its own text; the reply is the
// hub's, and an empty one (the ring went out) is not sent. The hub's own tests cover the
// rest (pkg/portal callcommand_test.go).
func TestCallCommand(t *testing.T) {
	ctx := context.Background()
	wa, _, logs := testConnector(t, portal.Config{Enabled: true}, false)
	bot := &fakeBot{}
	log := zerolog.Nop()
	u := testUser(wa)
	run := func(room id.RoomID, args ...string) {
		cmdCall.Run(&commands.Event{Bot: bot, Bridge: wa.Bridge, User: u, Ctx: ctx, RoomID: room, OrigRoomID: room,
			Command: "call", Args: args, Log: &log})
	}
	run(u.ManagementRoom)
	run("!dm:example.com")
	run("!dm:example.com", "voice")
	want := []string{"`!wa call` works only in a WhatsApp chat's room (a contact's or a group's)",
		"`!wa call` works only in a WhatsApp chat's room (a contact's or a group's)", "Usage: `!wa call [video]`"}
	for i := range want {
		want[i] = format.RenderMarkdown(want[i], true, false).Body
	}
	if !slices.Equal(bot.replies, want) {
		t.Errorf("replies\n%q\nwant\n%q", bot.replies, want)
	}
	if got := logs.lines(t, "call command refused"); len(got) != len(want) {
		t.Errorf("%d refusals logged, want %d: %q", len(got), len(want), got)
	}

	// The reply "" (here a nil hub's) sends nothing.
	wa, _, _ = testConnector(t, portal.Config{}, false)
	bot.replies = nil
	run("!dm:example.com")
	if len(bot.replies) != 0 {
		t.Errorf("replies %q, want none", bot.replies)
	}
}

// oldTrigger is a call.member from bob as the appservice delivers it, sent a minute ago:
// the hub logs that it ignores it as a replay, which shows it reached the hub.
func oldTrigger(t *testing.T) *event.Event {
	t.Helper()
	now := time.Now()
	raw := fmt.Sprintf(`{"type":"org.matrix.msc3401.call.member","state_key":"_@bob:example.com_BOB_m.call",
		"sender":"@bob:example.com","room_id":"!dm:example.com","event_id":"$trigger","origin_server_ts":%d,
		"content":{"application":"m.call","call_id":"","scope":"m.room","device_id":"BOB","created_ts":%d,
		"focus_active":{"type":"livekit","focus_selection":"oldest_membership"},"foci_preferred":[]}}`,
		now.Add(-time.Minute).UnixMilli(), now.UnixMilli())
	var evt event.Event
	if err := json.Unmarshal([]byte(raw), &evt); err != nil {
		t.Fatal(err)
	}
	evt.Type.Class = event.StateEventType
	return &evt
}

const ignoredTrigger = "ignoring an old call membership (a replay?): not calling"

// newLogin is a stored login with a whatsmeow device, ready for LoadUserLogin.
func newLogin(t *testing.T, wa *WhatsAppConnector, user string) *bridgev2.UserLogin {
	t.Helper()
	dev := wa.DeviceStore.NewDevice()
	jid := types.JID{User: user, Server: types.DefaultUserServer, Device: 1}
	dev.ID = &jid
	// What pairing stores (the schema checks the lengths).
	dev.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{}, AccountSignature: make([]byte, 64),
		AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
	if err := dev.Save(context.Background()); err != nil {
		t.Fatal(err)
	}
	return &bridgev2.UserLogin{
		UserLogin: &database.UserLogin{ID: waid.MakeUserLoginID(jid), Metadata: &waid.UserLoginMetadata{WADeviceID: 1}},
		Log:       wa.Bridge.Log,
	}
}

// TestBackground: in a push-only run (RunOnce) neither a Matrix event nor a login
// reaches the hub.
func TestBackground(t *testing.T) {
	wa, mc, logs := testConnector(t, portal.Config{Enabled: true}, false)
	ctx := context.Background()
	login := newLogin(t, wa, "491111")

	wa.Bridge.Background = true
	mc.EventProcessor.Dispatch(ctx, oldTrigger(t))
	if err := wa.LoadUserLogin(ctx, login); err != nil {
		t.Fatal(err)
	}
	login.Client.Disconnect()
	if got := logs.lines(t, ignoredTrigger, "meowcaller attached", "calls detached"); len(got) != 0 {
		t.Errorf("background run reached the hub: %q", got)
	}

	wa.Bridge.Background = false
	mc.EventProcessor.Dispatch(ctx, oldTrigger(t))
	if got := logs.lines(t, ignoredTrigger); len(got) != 1 {
		t.Errorf("the call.member did not reach the hub: %q", got)
	}
}

// TestCallsLifecycle: one Attach per LoadUserLogin generation, Detach in Disconnect
// before the next generation attaches, and a second Disconnect of an old generation is a
// no-op (bridgev2 disconnects the old client before every new LoadUserLogin).
func TestCallsLifecycle(t *testing.T) {
	wa, _, logs := testConnector(t, portal.Config{Enabled: true}, false)
	ctx := context.Background()
	login := newLogin(t, wa, "492222")

	if err := wa.LoadUserLogin(ctx, login); err != nil {
		t.Fatal(err)
	}
	first := login.Client.(*WhatsAppClient)
	first.Disconnect()
	if err := wa.LoadUserLogin(ctx, login); err != nil {
		t.Fatal(err)
	}
	second := login.Client.(*WhatsAppClient)
	if second == first || second.Client == first.Client {
		t.Fatal("LoadUserLogin reused the client")
	}
	first.Disconnect()
	second.Disconnect()

	h := logid.Hash("492222")
	want := []string{"meowcaller attached " + h, "calls detached " + h, "meowcaller attached " + h, "calls detached " + h}
	if got := logs.lines(t, "meowcaller attached", "calls detached",
		"attaching a login that is still attached: detaching the old generation first"); !reflect.DeepEqual(got, want) {
		t.Errorf("lifecycle = %q, want %q", got, want)
	}
}

// TestLogoutDetachesFirst: a logout ends the calls while the WhatsApp client is still
// there (whatsmeow's Logout disconnects and deletes the device), so the core's hangup
// can still reach WhatsApp; the Disconnect that follows is a no-op for the hub.
func TestLogoutDetachesFirst(t *testing.T) {
	wa, _, logs := testConnector(t, portal.Config{Enabled: true}, false)
	wa.DB = wadb.New(wa.Bridge.ID, wa.Bridge.DB.Database, wa.Bridge.Log)
	ctx := zerolog.New(logs).WithContext(context.Background())
	login := newLogin(t, wa, "493333")
	if err := wa.LoadUserLogin(ctx, login); err != nil {
		t.Fatal(err)
	}
	login.Client.LogoutRemote(ctx) // not connected: whatsmeow's Logout fails, after the Detach
	h := logid.Hash("493333")
	want := []string{"meowcaller attached " + h, "calls detached " + h, "Failed to log out"}
	if got := logs.lines(t, "meowcaller attached", "calls detached", "Failed to log out"); !reflect.DeepEqual(got, want) {
		t.Errorf("logout = %q, want %q", got, want)
	}
}

func TestCallStartConverter(t *testing.T) {
	name := func(f any) uintptr { return reflect.ValueOf(f).Pointer() }
	off := &WhatsAppConnector{}
	on := &WhatsAppConnector{calls: portal.New(waportal.Network, portal.Config{Enabled: true}, portal.Deps{}, zerolog.Nop())}
	old := time.Now().Add(-bridge.MaxRingTimeout - time.Second)
	for _, tc := range []struct {
		name string
		wa   *WhatsAppConnector
		ts   time.Time
		want any
	}{
		{"disabled, old", off, old, convertCallStart},
		{"enabled, fresh", on, time.Now(), convertCallStart},
		{"enabled, old", on, old, convertMissedCall},
	} {
		if got := tc.wa.callStartConverter(tc.ts); name(got) != name(tc.want) {
			t.Errorf("%s: wrong converter", tc.name)
		}
	}
	msg, err := convertMissedCall(context.Background(), nil, nil, "video")
	if err != nil {
		t.Fatal(err)
	}
	if body := msg.Parts[0].Content.Body; body != "Missed WhatsApp video call (while the bridge was offline)" {
		t.Errorf("missed text %q", body)
	}
}

func TestKVAdapter(t *testing.T) {
	wa, _, _ := testConnector(t, portal.Config{}, false)
	ctx := context.Background()
	kv := kvAdapter{wa.Bridge.DB.KV}
	if v, err := kv.Get(ctx, "wa_rtc_calls:x"); v != "" || err != nil {
		t.Errorf("unset key = %q, %v", v, err)
	}
	if err := kv.Set(ctx, "wa_rtc_calls:x", "[]"); err != nil {
		t.Fatal(err)
	}
	if v, err := kv.Get(ctx, "wa_rtc_calls:x"); v != "[]" || err != nil {
		t.Errorf("set key = %q, %v", v, err)
	}
	if err := kv.Delete(ctx, "wa_rtc_calls:x"); err != nil {
		t.Fatal(err)
	}
	if v, err := kv.Get(ctx, "wa_rtc_calls:x"); v != "" || err != nil {
		t.Errorf("deleted key = %q, %v", v, err)
	}
}

// TestNilHubHooks: with calls disabled every hook is upstream's behaviour.
func TestNilHubHooks(t *testing.T) {
	wa := &WhatsAppConnector{}
	events := map[event.Type]int{}
	wa.calls.PowerLevels(events)
	wa.calls.GroupPowerLevels(bob, events)
	if len(events) != 0 || wa.calls.Bridged("login", "call") {
		t.Error("a nil hub changed the power levels or claims a call")
	}
	wa.calls.Detach(nil)
	wa.calls.OnEvent(context.Background(), oldTrigger(t))
}

// resolverFixture is a bridge DB with bob's and alice's loaded logins, carol (no login),
// dave (a login that is not loaded), and these portals: a DM portal of bob's, a group
// portal of bob's alone ("!group"), one of bob's per login ("!split", split_portals),
// one bob shares with alice ("!shared"), one with alice's login as its relay ("!relay"),
// a community's space ("!space"), a newsletter ("!news") and dave's group ("!dave").
type resolverFixture struct {
	wa        *WhatsAppConnector
	logs      *logBuf
	bob       networkid.UserLoginID
	group, dm types.JID
}

const (
	bob   id.UserID = "@bob:example.com"
	alice id.UserID = "@alice:example.com"
	carol id.UserID = "@carol:example.com"
	dave  id.UserID = "@dave:example.com"
)

func newResolverFixture(t *testing.T, cfg portal.Config) *resolverFixture {
	t.Helper()
	ctx := context.Background()
	wa, _, logs := testConnector(t, cfg, false)
	br := wa.Bridge
	login := func(user id.UserID, number string) networkid.UserLoginID {
		t.Helper()
		if err := br.DB.User.Insert(ctx, &database.User{MXID: user}); err != nil {
			t.Fatal(err)
		}
		ul := newLogin(t, wa, number)
		ul.UserMXID = user
		if err := br.DB.UserLogin.Insert(ctx, ul.UserLogin); err != nil {
			t.Fatal(err)
		}
		return ul.ID
	}
	f := &resolverFixture{wa: wa, logs: logs, bob: login(bob, "491510000001"),
		// An old-style group ID: it carries its creator's number.
		group: types.JID{User: "4917300000009-1600000000", Server: types.GroupServer},
		dm:    types.JID{User: "100000000000001", Server: types.HiddenUserServer}}
	aliceLogin := login(alice, "491510000002")
	if err := br.DB.User.Insert(ctx, &database.User{MXID: carol}); err != nil {
		t.Fatal(err)
	}
	for _, u := range []id.UserID{bob, alice, carol} {
		if user, err := br.GetExistingUserByMXID(ctx, u); err != nil || user == nil {
			t.Fatalf("loading %s: %v, %v", u, user, err)
		}
	}
	daveLogin := login(dave, "491510000004") // stored after the loads: never loaded

	jid := func(s string) types.JID { return types.NewJID(s, types.GroupServer) }
	add := func(room id.RoomID, chat types.JID, typ database.RoomType, receiver, relay networkid.UserLoginID,
		logins ...networkid.UserLoginID) {
		t.Helper()
		key := networkid.PortalKey{ID: waid.MakePortalID(chat), Receiver: receiver}
		p := &database.Portal{PortalKey: key, MXID: room, RoomType: typ, Name: "Gamma group " + string(room),
			RelayLoginID: relay, Metadata: &waid.PortalMetadata{}}
		if typ == database.RoomTypeDM {
			p.OtherUserID = waid.MakeUserID(chat)
		}
		if err := br.DB.Portal.Insert(ctx, p); err != nil {
			t.Fatal(err)
		}
		for _, l := range logins {
			user := map[networkid.UserLoginID]id.UserID{f.bob: bob, aliceLogin: alice, daveLogin: dave}[l]
			if err := br.DB.UserPortal.Put(ctx, &database.UserPortal{UserMXID: user, LoginID: l, Portal: key}); err != nil {
				t.Fatal(err)
			}
		}
	}
	add("!dm:example.com", f.dm, database.RoomTypeDM, f.bob, "", f.bob)
	add("!group:example.com", f.group, database.RoomTypeDefault, "", "", f.bob)
	add("!split:example.com", jid("120363000000000002"), database.RoomTypeDefault, f.bob, "", f.bob)
	add("!shared:example.com", jid("120363000000000003"), database.RoomTypeDefault, "", "", f.bob, aliceLogin)
	add("!relay:example.com", jid("120363000000000004"), database.RoomTypeDefault, "", aliceLogin, f.bob)
	add("!space:example.com", jid("120363000000000005"), database.RoomTypeSpace, "", "", f.bob)
	add("!news:example.com", types.NewJID("120363000000000006", types.NewsletterServer), database.RoomTypeDefault,
		"", "", f.bob)
	add("!dave:example.com", jid("120363000000000007"), database.RoomTypeDefault, "", "", daveLogin)
	return f
}

// TestResolverOutbound: the Resolver's DM branch as before, and its group branch
// (m8-plan D45, D47, D55, D60): a group portal of the sender's login is a Room with the
// group as its Peer, its name and no ghost; no login of the sender in it is ErrNoLogin,
// and then another user's login or a relay is ErrSharedPortal; any other room is nil.
func TestResolverOutbound(t *testing.T) {
	f := newResolverFixture(t, portal.Config{})
	ctx := context.Background()
	r := callResolver{wa: f.wa, mc: f.wa.Bridge.Matrix.(*matrix.Connector)}
	bobKey := portal.LoginKey(f.bob)
	group := func(room id.RoomID, chat types.JID) *portal.Room {
		return &portal.Room{ID: room, Owner: bob, Peer: chat.String(), Group: true, Name: "Gamma group " + string(room)}
	}
	dm := &portal.Room{ID: "!dm:example.com", Ghost: "@whatsapp_lid-100000000000001:example.com", Owner: bob, Peer: f.dm.String()}
	for _, tc := range []struct {
		name   string
		room   id.RoomID
		sender id.UserID
		want   *portal.Room
		key    portal.LoginKey
		err    error
	}{
		{"DM portal", "!dm:example.com", bob, dm, bobKey, nil},
		// A DM portal's login is its own; the sender is only for the logs (the hub refuses).
		{"DM portal, another sender", "!dm:example.com", carol, dm, bobKey, nil},
		{"group portal", "!group:example.com", bob, group("!group:example.com", f.group), bobKey, nil},
		{"group portal, split", "!split:example.com", bob,
			group("!split:example.com", types.NewJID("120363000000000002", types.GroupServer)), bobKey, nil},
		{"group portal, a sender with another login", "!group:example.com", alice, nil, "", portal.ErrNoLogin},
		{"group portal, a sender without a login", "!group:example.com", carol, nil, "", portal.ErrNoLogin},
		{"split, another sender", "!split:example.com", alice, nil, "", portal.ErrNoLogin},
		{"shared", "!shared:example.com", bob, nil, "", portal.ErrSharedPortal},
		{"shared, the other login's user", "!shared:example.com", alice, nil, "", portal.ErrSharedPortal},
		{"shared, a sender without a login", "!shared:example.com", carol, nil, "", portal.ErrNoLogin},
		{"relay", "!relay:example.com", bob, nil, "", portal.ErrSharedPortal},
		{"community space", "!space:example.com", bob, nil, "", nil},
		{"newsletter", "!news:example.com", bob, nil, "", nil},
		// The Room without a login key: the hub answers "not connected" (after D65's list).
		{"login not loaded", "!dave:example.com", dave,
			&portal.Room{ID: "!dave:example.com", Owner: dave, Peer: types.NewJID("120363000000000007", types.GroupServer).String(),
				Group: true, Name: "Gamma group !dave:example.com"}, "", nil},
		{"no portal", "!other:example.com", bob, nil, "", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			room, key, err := r.Outbound(ctx, tc.room, tc.sender)
			if !errors.Is(err, tc.err) || (tc.err == nil) != (err == nil) {
				t.Fatalf("error %v, want %v", err, tc.err)
			}
			if !reflect.DeepEqual(room, tc.want) || key != tc.key {
				t.Errorf("Outbound = %+v, %q; want %+v, %q", room, key, tc.want, tc.key)
			}
		})
	}
	if got := f.logs.lines(t, "Call in a group portal whose login is not loaded"); len(got) != 1 {
		t.Errorf("not-loaded lines %q", got)
	}
	// The log rule (m8-plan D56): no number and no raw group ID in the glue's lines.
	for _, s := range []string{"491510000004", "4917300000009", "1600000000"} {
		if strings.Contains(f.logs.String(), s) {
			t.Errorf("the log holds %s", s)
		}
	}
}

// loggedIn is a login's client while WhatsApp accepts it.
type loggedIn struct{ bridgev2.NetworkAPI }

func (loggedIn) IsLoggedIn() bool { return true }

// TestResolverPreferredLogin: of two logins of the sender in a group portal, the call takes
// the one that the sender's messages take; with none logged in still one of them, so that the
// hub says "not connected".
func TestResolverPreferredLogin(t *testing.T) {
	f := newResolverFixture(t, portal.Config{})
	ctx := context.Background()
	r := callResolver{wa: f.wa, mc: f.wa.Bridge.Matrix.(*matrix.Connector)}
	user, err := f.wa.Bridge.GetExistingUserByMXID(ctx, bob)
	if err != nil {
		t.Fatal(err)
	}
	second, err := user.NewLogin(ctx, newLogin(t, f.wa, "491510000005").UserLogin, nil)
	if err != nil {
		t.Fatal(err)
	}
	first := f.wa.Bridge.GetCachedUserLoginByID(f.bob)
	p, err := f.wa.Bridge.GetPortalByMXID(ctx, "!group:example.com")
	if err != nil {
		t.Fatal(err)
	}
	if err := f.wa.Bridge.DB.UserPortal.Put(ctx, database.UserPortalFor(second.UserLogin, p.PortalKey)); err != nil {
		t.Fatal(err)
	}
	clients := map[*bridgev2.UserLogin]bridgev2.NetworkAPI{first: first.Client, second: second.Client}
	for _, tc := range []struct {
		name      string
		loggedIn  []*bridgev2.UserLogin
		preferred *bridgev2.UserLogin
		want      []*bridgev2.UserLogin
	}{
		{"none logged in", nil, second, []*bridgev2.UserLogin{first, second}},
		{"the first logged in", []*bridgev2.UserLogin{first}, second, []*bridgev2.UserLogin{first}},
		{"the second logged in", []*bridgev2.UserLogin{second}, first, []*bridgev2.UserLogin{second}},
		{"both, the first preferred", []*bridgev2.UserLogin{first, second}, first, []*bridgev2.UserLogin{first}},
		{"both, the second preferred", []*bridgev2.UserLogin{first, second}, second, []*bridgev2.UserLogin{second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for ul, client := range clients {
				ul.Client = client
				if slices.Contains(tc.loggedIn, ul) {
					ul.Client = loggedIn{client}
				}
			}
			if err := f.wa.Bridge.DB.UserPortal.MarkAsPreferred(ctx, tc.preferred.UserLogin, p.PortalKey); err != nil {
				t.Fatal(err)
			}
			room, key, err := r.Outbound(ctx, p.MXID, bob)
			if err != nil || room == nil || room.Owner != bob {
				t.Fatalf("Outbound = %+v, %v", room, err)
			}
			if !slices.ContainsFunc(tc.want, func(ul *bridgev2.UserLogin) bool { return key == portal.LoginKey(ul.ID) }) {
				t.Errorf("login %q", key)
			}
		})
	}
}

// TestResolverInbound: an offer's chat is the caller's DM portal or, for a group call (D76),
// the group's portal, the login's own with split_portals, with Outbound's refusals for the
// login's user. A chat without a portal, or with one that is no group, is ErrNoPortal: the
// hub's Room is never nil without an error.
func TestResolverInbound(t *testing.T) {
	f := newResolverFixture(t, portal.Config{})
	ctx := context.Background()
	r := callResolver{wa: f.wa, mc: f.wa.Bridge.Matrix.(*matrix.Connector)}
	jid := func(s string) types.JID { return types.NewJID(s, types.GroupServer) }
	var aliceLogin portal.LoginKey
	for _, l := range f.wa.Bridge.GetAllCachedUserLogins() {
		if l.UserMXID == alice {
			aliceLogin = portal.LoginKey(l.ID)
		}
	}
	group := func(room id.RoomID, chat types.JID) *portal.Room {
		return &portal.Room{ID: room, Owner: bob, Peer: chat.String(), Group: true, Name: "Gamma group " + string(room)}
	}
	for _, tc := range []struct {
		name  string
		split bool
		login portal.LoginKey
		chat  types.JID
		want  *portal.Room
		err   error
	}{
		{name: "caller", chat: f.dm,
			want: &portal.Room{ID: "!dm:example.com", Ghost: "@whatsapp_lid-100000000000001:example.com", Owner: bob, Peer: f.dm.String()}},
		{name: "caller's device", chat: types.JID{User: f.dm.User, Device: 3, Server: types.HiddenUserServer},
			want: &portal.Room{ID: "!dm:example.com", Ghost: "@whatsapp_lid-100000000000001:example.com", Owner: bob, Peer: f.dm.String()}},
		{name: "unknown caller", chat: types.NewJID("100000000000002", types.HiddenUserServer), err: portal.ErrNoPortal},
		{name: "group", chat: f.group, want: group("!group:example.com", f.group)},
		{name: "group, split", split: true, chat: jid("120363000000000002"),
			want: group("!split:example.com", jid("120363000000000002"))},
		{name: "group without a portal", chat: jid("120363000000000099"), err: portal.ErrNoPortal},
		{name: "group, another login", login: aliceLogin, chat: f.group, err: portal.ErrNoLogin},
		{name: "shared", chat: jid("120363000000000003"), err: portal.ErrSharedPortal},
		{name: "shared, the other login", login: aliceLogin, chat: jid("120363000000000003"), err: portal.ErrSharedPortal},
		{name: "relay", chat: jid("120363000000000004"), err: portal.ErrSharedPortal},
		{name: "community space", chat: jid("120363000000000005"), err: portal.ErrNoPortal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.wa.Bridge.Config.SplitPortals = tc.split
			login := tc.login
			if login == "" {
				login = portal.LoginKey(f.bob)
			}
			room, err := r.Inbound(ctx, login, tc.chat.String())
			if !errors.Is(err, tc.err) || (tc.err == nil) != (err == nil) {
				t.Fatalf("error %v, want %v", err, tc.err)
			}
			if !reflect.DeepEqual(room, tc.want) {
				t.Errorf("Inbound = %+v, want %+v", room, tc.want)
			}
		})
	}
	if _, err := r.Inbound(ctx, "nobody", f.group.String()); err == nil || errors.Is(err, portal.ErrNoPortal) ||
		strings.Contains(err.Error(), "nobody") { // the log rule: a login ID is a number
		t.Errorf("a login that is not loaded is %v", err)
	}
	if _, err := r.Inbound(ctx, portal.LoginKey(f.bob), "4917300000009:x@lid"); err == nil || strings.Contains(err.Error(), "4917300000009") {
		t.Errorf("a peer that is no JID is %v", err)
	}
}

// TestCallNoticeAsksThisLogin: two logins get the same group call, one of them bridges it.
// handleWACallStart posts no notice for that one and posts the other's. With the bridge
// shutting down, a notice cannot be queued, which is what it then returns.
func TestCallNoticeAsksThisLogin(t *testing.T) {
	f := newResolverFixture(t, portal.Config{Enabled: true})
	f.wa.Config.CallStartNotices = true
	f.wa.Bridge.Config.SplitPortals = true
	ctx, shutdown := context.WithCancel(context.Background())
	shutdown()
	f.wa.Bridge.BackgroundCtx = ctx

	// The hub's record of an admitted call (Hub.bridged), which its own tests check.
	records := reflect.ValueOf(f.wa.calls).Elem().FieldByName("bridged")
	records = reflect.NewAt(records.Type(), unsafe.Pointer(records.UnsafeAddr())).Elem()
	key := reflect.New(records.Type().Key()).Elem()
	for name, value := range map[string]string{"login": string(f.bob), "callID": "CALL1"} {
		field := key.FieldByName(name)
		reflect.NewAt(field.Type(), unsafe.Pointer(field.UnsafeAddr())).Elem().SetString(value)
	}
	records.SetMapIndex(key, reflect.New(records.Type().Elem().Elem())) // the zero record is a live call's

	group, caller := types.NewJID("120363000000000003", types.GroupServer), types.NewJID("100000000000009", types.HiddenUserServer)
	logins := 0
	for _, ul := range f.wa.Bridge.GetAllCachedUserLogins() {
		w, ok := ul.Client.(*WhatsAppClient)
		if !ok {
			t.Fatalf("%s has no client", ul.UserMXID)
		}
		logins++
		for _, call := range []string{"CALL1", "CALL2"} {
			quiet := w.handleWACallStart(context.Background(), group, caller, types.EmptyJID, call, "", time.Now())
			if want := ul.ID == f.bob && call == "CALL1"; quiet != want {
				t.Errorf("%s, %s: no notice %v, want %v", ul.UserMXID, call, quiet, want)
			}
		}
		w.Disconnect()
	}
	if logins != 2 {
		t.Errorf("%d logins, want bob's and alice's", logins)
	}
	if got := len(f.logs.lines(t, "Failed to get portal to handle remote event")); got != 3 {
		t.Errorf("%d notices were tried, want 3", got)
	}
}

// members is the appservice's state store, as far as Member reads it.
type members struct {
	appservice.StateStore
	in  map[id.UserID]event.Membership // of !group:example.com
	err error
}

func (m members) GetMember(_ context.Context, room id.RoomID, user id.UserID) (*event.MemberEventContent, error) {
	if room != "!group:example.com" || m.in[user] == "" {
		return nil, m.err
	}
	return &event.MemberEventContent{Membership: m.in[user]}, m.err
}

// TestResolverMember: a person's tile is the ghost joined in the room, their LID's before
// their phone number's, from either of the two IDs. Anyone else has none, and neither has
// the login's own account: bridge.ErrNoGhost, which a failed lookup is not.
func TestResolverMember(t *testing.T) {
	f := newResolverFixture(t, portal.Config{})
	ctx := context.Background()
	mc := f.wa.Bridge.Matrix.(*matrix.Connector)
	r := callResolver{wa: f.wa, mc: mc}
	w := f.wa.Bridge.GetCachedUserLoginByID(f.bob).Client.(*WhatsAppClient)
	lid := func(s string) types.JID { return types.NewJID(s, types.HiddenUserServer) }
	pn := func(s string) types.JID { return types.NewJID(s, types.DefaultUserServer) }
	w.LID = lid("100000000000099")
	for l, p := range map[string]string{"100000000000011": "4917300000011", "100000000000012": "4917300000012",
		"100000000000013": "4917300000013", "100000000000014": "4917300000014"} {
		if err := w.GetStore().LIDs.PutLIDMapping(ctx, lid(l), pn(p)); err != nil {
			t.Fatal(err)
		}
	}
	const lidGhost, pnGhost = "@whatsapp_lid-%s:example.com", "@whatsapp_%s:example.com"
	ghost := func(format, user string) id.UserID { return id.UserID(fmt.Sprintf(format, user)) }
	store := &members{in: map[id.UserID]event.Membership{
		ghost(lidGhost, "100000000000011"): event.MembershipJoin, // 11: both
		ghost(pnGhost, "4917300000011"):    event.MembershipJoin,
		ghost(lidGhost, "100000000000012"): event.MembershipLeave, // 12: the number's alone
		ghost(pnGhost, "4917300000012"):    event.MembershipJoin,
		ghost(lidGhost, "100000000000013"): event.MembershipInvite, // 13: none joined
		ghost(pnGhost, "4917300000013"):    event.MembershipLeave,
		ghost(lidGhost, "100000000000021"): event.MembershipJoin, // 21, 22: one ID known
		ghost(pnGhost, "4917300000022"):    event.MembershipJoin,
		ghost(lidGhost, "100000000000099"): event.MembershipJoin, // the login's own
		ghost(pnGhost, "491510000001"):     event.MembershipJoin,
	}}
	mc.AS.StateStore = store
	for _, tc := range []struct {
		name   string
		room   id.RoomID
		person types.JID
		want   id.UserID
	}{
		{"both, by LID", "!group:example.com", lid("100000000000011"), ghost(lidGhost, "100000000000011")},
		{"both, by number", "!group:example.com", pn("4917300000011"), ghost(lidGhost, "100000000000011")},
		{"both, by device", "!group:example.com", types.NewADJID("4917300000011", 0, 3), ghost(lidGhost, "100000000000011")},
		{"the number's, by LID", "!group:example.com", lid("100000000000012"), ghost(pnGhost, "4917300000012")},
		{"the number's, by number", "!group:example.com", pn("4917300000012"), ghost(pnGhost, "4917300000012")},
		{"invited and left", "!group:example.com", lid("100000000000013"), ""},
		{"never there", "!group:example.com", lid("100000000000014"), ""},
		{"another room", "!split:example.com", lid("100000000000011"), ""},
		{"a LID without a known number", "!group:example.com", lid("100000000000021"), ghost(lidGhost, "100000000000021")},
		{"a number without a known LID", "!group:example.com", pn("4917300000022"), ghost(pnGhost, "4917300000022")},
		{"own LID", "!group:example.com", lid("100000000000099"), ""},
		{"own number", "!group:example.com", pn("491510000001"), ""},
		{"nobody", "!group:example.com", types.EmptyJID, ""},
		{"a group", "!group:example.com", f.group, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := r.Member(ctx, portal.LoginKey(f.bob), tc.room, tc.person.String())
			if got != tc.want || (tc.want == "") != errors.Is(err, bridge.ErrNoGhost) || (tc.want == "") != (err != nil) {
				t.Errorf("Member = %q, %v; want %q", got, err, tc.want)
			}
		})
	}
	if _, err := r.Member(ctx, portal.LoginKey(f.bob), "!group:example.com", "1:x@lid"); !errors.Is(err, bridge.ErrNoGhost) {
		t.Errorf("a name that is no JID is %v", err)
	}
	store.err = errors.New("no database")
	if _, err := r.Member(ctx, portal.LoginKey(f.bob), "!group:example.com", lid("100000000000011").String()); !errors.Is(err, store.err) {
		t.Errorf("a failed lookup is %v", err)
	}
	if _, err := r.Member(ctx, "nobody", "!group:example.com", lid("100000000000011").String()); err == nil || errors.Is(err, bridge.ErrNoGhost) {
		t.Errorf("a login that is not loaded is %v", err)
	}
}

// TestGroupCallCommandGlue: `!wa call` in group portals through the glue and the hub
// (D65 first, then D47's and D60's replies; pkg/portal's tests cover the rest). Bob's
// login is attached but not connected, so a call of his is refused with the hub's
// not-connected text, not with D60's: the Resolver does not ask for a connected login,
// nor for a loaded one (dave's).
func TestGroupCallCommandGlue(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		users  []id.UserID
		room   id.RoomID
		sender id.UserID
		want   string
	}{
		{"not listed", nil, "!group:example.com", bob, "Group calls are not switched on for your account on this bridge."},
		{"not listed, shared", nil, "!shared:example.com", bob,
			"Group calls are not switched on for your account on this bridge."},
		{"listed, not connected", []id.UserID{bob}, "!group:example.com", bob, "WhatsApp is not connected"},
		{"listed, shared", []id.UserID{bob}, "!shared:example.com", bob,
			"Group calls are not bridged in a group that other Matrix users share through this bridge."},
		{"listed, relay", []id.UserID{bob}, "!relay:example.com", bob,
			"Group calls are not bridged in a group that other Matrix users share through this bridge."},
		{"listed, no login", []id.UserID{carol}, "!group:example.com", carol,
			"`!wa call` works only in a WhatsApp chat your account is in"},
		{"listed, community space", []id.UserID{bob}, "!space:example.com", bob,
			"`!wa call` works only in a WhatsApp chat's room (a contact's or a group's)"},
		// A login bridgev2 has not loaded (yet): D65's reply first, then the hub's
		// not-connected text, never the not-a-portal one.
		{"not listed, login not loaded", nil, "!dave:example.com", dave,
			"Group calls are not switched on for your account on this bridge."},
		{"listed, login not loaded", []id.UserID{dave}, "!dave:example.com", dave, "WhatsApp is not connected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newResolverFixture(t, portal.Config{Enabled: true, GroupCalls: portal.GroupCalls{Users: tc.users}})
			if got := f.wa.calls.CallCommand(ctx, tc.room, tc.sender, nil); got != tc.want {
				t.Errorf("reply %q, want %q", got, tc.want)
			}
		})
	}
}

// TestGroupInfoPowerLevels: a group's info sync allows call memberships for a user of group
// calls (D83), so that Element's call button works there before the first call; for others, in
// a community's space and with calls disabled it is upstream's.
func TestGroupInfoPowerLevels(t *testing.T) {
	ctx := context.Background()
	member := event.Type{Type: "org.matrix.msc3401.call.member", Class: event.StateEventType}
	for _, tc := range []struct {
		name            string
		enabled, listed bool
		space           bool
		want            bool
	}{
		{"listed", true, true, false, true},
		{"not listed", true, false, false, false},
		{"a community", true, true, true, false},
		{"calls disabled", false, true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := portal.Config{Enabled: tc.enabled}
			if tc.listed {
				cfg.GroupCalls.Users = []id.UserID{bob}
			}
			f := newResolverFixture(t, cfg)
			w := f.wa.Bridge.GetCachedUserLoginByID(f.bob).Client.(*WhatsAppClient)
			info := &types.GroupInfo{JID: f.group, GroupParent: types.GroupParent{IsParent: tc.space}}
			levels := w.wrapGroupInfo(ctx, info).Members.PowerLevels
			if level, ok := levels.Events[member]; ok != tc.want || level != 0 || *levels.StateDefault != nobodyPL {
				t.Errorf("call.member at %d, %v; want an entry: %v", level, ok, tc.want)
			}
		})
	}
}

// TestRingCommand: `!wa ring` reaches the hub, by its registered name, and its reply is sent
// (D78); pkg/portal's tests cover the rest.
func TestRingCommand(t *testing.T) {
	f := newResolverFixture(t, portal.Config{Enabled: true, GroupCalls: portal.GroupCalls{Users: []id.UserID{bob}}})
	bot := &fakeBot{}
	log := zerolog.Nop()
	for _, room := range []id.RoomID{"!group:example.com", "!nowhere:example.com"} {
		cmdRing.Run(&commands.Event{Bot: bot, Bridge: f.wa.Bridge, User: testUser(f.wa), Ctx: context.Background(), RoomID: room,
			OrigRoomID: room, Command: portal.RingCommandName, Args: []string{"Anna"}, Log: &log})
	}
	want := []string{format.RenderMarkdown("No WhatsApp group call is running here that you are in and someone has answered.", true, false).Body,
		format.RenderMarkdown("`!wa ring` works only in a WhatsApp chat's room (a group's)", true, false).Body}
	if !slices.Equal(bot.replies, want) {
		t.Errorf("replies\n%q\nwant\n%q", bot.replies, want)
	}
}
