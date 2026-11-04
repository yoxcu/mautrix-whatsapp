// mautrix-whatsapp - A Matrix-WhatsApp puppeting bridge.
// Copyright (C) 2026 The wa-rtc-bridge authors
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
	"fmt"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/format"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/logid"
	"wa-rtc-bridge/pkg/portal"

	"go.mau.fi/mautrix-whatsapp/pkg/connector/wadb"
	"go.mau.fi/mautrix-whatsapp/pkg/waid"
)

// upstreamExampleConfig is mautrix-whatsapp's own example config, as a config written
// before the fork has it.
var upstreamExampleConfig = strings.TrimSuffix(ExampleConfig, portal.ExampleConfig)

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
	defaults := portal.Config{RingRecipientWorkaround: true, RingRecipientPulse: portal.DefaultRingRecipientPulse,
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
			portal.Config{Enabled: true, RingRecipientWorkaround: true, RingRecipientPulse: 3 * time.Second,
				GroupCalls: noGroups}},
		{"workaround off", mine + "calls:\n    enabled: true\n    ring_recipient_workaround: false\n",
			portal.Config{Enabled: true, RingRecipientPulse: portal.DefaultRingRecipientPulse, GroupCalls: noGroups}},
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
	bdb := database.New("test", database.MetaTypes{}, db)
	if err := bdb.Upgrade(ctx); err != nil {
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
	mc.EventProcessor.ExecMode = appservice.Sync
	br := &bridgev2.Bridge{Log: log, Matrix: mc, DB: bdb, Config: &bridgeconfig.BridgeConfig{CommandPrefix: "!wa"},
		BackgroundCtx: ctx}
	br.Commands = commands.NewProcessor(br) // as bridgev2 sets it before Init
	wa := &WhatsAppConnector{Bridge: br, DeviceStore: devices}
	br.Network = wa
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
		"**call** - Call this chat's contact on WhatsApp as a voice call: you get a voice ring here; answer it and " +
		"WhatsApp rings the contact. For a video call, use the video call button.\n" +
		"**calls** [off/voice/video] - Show or change how your WhatsApp calls are bridged: off, voice or " +
		"video (the default).\n\n"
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
	run("!dm:example.com", "video")
	want := []string{"`!wa call` works only in a chat with one WhatsApp contact",
		"`!wa call` works only in a chat with one WhatsApp contact", "Usage: `!wa call`"}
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
	on := &WhatsAppConnector{calls: portal.New(portal.Config{Enabled: true}, portal.Deps{}, zerolog.Nop())}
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
	if len(events) != 0 || wa.calls.Bridged("call") {
		t.Error("a nil hub changed the power levels or claims a call")
	}
	wa.calls.Detach(nil)
	wa.calls.OnEvent(context.Background(), oldTrigger(t))
}
