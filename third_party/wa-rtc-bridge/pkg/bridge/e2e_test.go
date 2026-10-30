//go:build e2e

package bridge

// The local end-to-end of m3-plan §8 and m4-plan §4: RunInbound and RunOutbound with
// the real Matrix leg (the bot is a harness user), a fake WhatsApp leg that says 440 Hz
// and records what it hears (outbound: handed out by a fake Dialer), and a second
// harness user as the human, either through the M2 lk-test binary (real LiveKit media,
// publishing 660 Hz) or through raw client-API requests. The harness scripts
// /home/vscode/.cache/m0-local/tests/m3/e2e.sh and tests/m4/e2e.sh set the environment:
//
//	WA_RTC_E2E_HS           homeserver base URL
//	WA_RTC_E2E_ROOM         the unencrypted call room both users are joined to
//	WA_RTC_E2E_BOT_TOKEN    access token of the bot (its device is the call identity)
//	WA_RTC_E2E_HUMAN_TOKEN  access token of the human (raw requests, /notifications)
//	WA_RTC_E2E_HUMAN_PASSWORD, WA_RTC_E2E_LKTEST, WA_RTC_E2E_WORKDIR
//	                        the human's password for lk-test's first login, the
//	                        wa-rtc-bridge binary and a directory for its sessions,
//	                        logs and recordings

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/lk"
	"wa-rtc-bridge/pkg/matrix/rtc"
	"wa-rtc-bridge/pkg/media"
)

const (
	e2eCaller     = "E2E caller (+10000000001)"
	e2eCallee     = "E2E callee (+10000000002)"
	e2eCallerHz   = 440 // what the fake WhatsApp side says, caller or callee
	e2eHumanHz    = 660 // what lk-test publishes as the human
	e2eRingbackHz = 425 // media.Ringback
)

// e2eEnv is one test run against the harness.
type e2eEnv struct {
	hs, workdir, lktest, password string
	room                          id.RoomID
	bot, human                    *mautrix.Client
	roomVersion                   string // for state keys
	matrix                        *Matrix
	router                        *e2eRouter
	log                           zerolog.Logger
	rings                         map[id.EventID]bool // rings already seen
	lastEnd                       time.Time           // when the previous call's RunInbound returned
}

// e2ePause spaces the calls: each sends about five events as the bot, and the
// harness's rc_message (0.5/s, burst 30, as on morty) would refuse some of a quick
// series with 429. Back-to-back runs still need a minute in between.
const e2ePause = 8 * time.Second

func TestE2E(t *testing.T) {
	get := func(k string) string {
		v := os.Getenv(k)
		if v == "" {
			t.Skipf("%s not set: run /home/vscode/.cache/m0-local/tests/m3/e2e.sh", k)
		}
		return v
	}
	e := &e2eEnv{hs: get("WA_RTC_E2E_HS"), room: id.RoomID(get("WA_RTC_E2E_ROOM")),
		workdir: get("WA_RTC_E2E_WORKDIR"), lktest: get("WA_RTC_E2E_LKTEST"), password: get("WA_RTC_E2E_HUMAN_PASSWORD"),
		log:   zerolog.New(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: "15:04:05.000"}).With().Timestamp().Logger(),
		rings: map[id.EventID]bool{}}
	zerolog.DurationFieldUnit = time.Second // as cmd's logger
	zerolog.TimeFieldFormat = time.RFC3339Nano
	ctx := t.Context()
	lk.SetSDKLogger(e.log.Level(zerolog.WarnLevel))
	e.bot = e2eClient(t, e.hs, get("WA_RTC_E2E_BOT_TOKEN"))
	e.human = e2eClient(t, e.hs, get("WA_RTC_E2E_HUMAN_TOKEN"))
	info, err := rtc.Prepare(ctx, e.human, e.room, e.log)
	if err != nil {
		t.Fatalf("human: %v", err)
	}
	e.roomVersion = info.Version
	if e.matrix, err = NewMatrix(ctx, e.bot, e.room, &http.Client{}, e.log); err != nil {
		t.Fatalf("NewMatrix: %v", err)
	}
	e.router = e2eStartSync(t, ctx, e.bot, e.room, e.log)

	// Each scenario starts from an empty call; they run in this order.
	t.Run("answer, audio both ways, everyone left", e.testAnswerAudio)
	t.Run("decline", e.testDecline)
	t.Run("ring timeout", e.testRingTimeout)
	t.Run("caller gone", e.testCallerGone)
	t.Run("everyone left (raw membership)", e.testEveryoneLeftRaw)
	t.Run("human already in the call", e.testAlreadyPresent)
	t.Run("interrupted", e.testInterrupted)
	t.Run("caller hangs up after the answer", e.testCallerGoneAfterAnswer)
	t.Run("matrix leg superseded before the answer", e.testSuperseded)

	// Outbound (m4-plan §4).
	t.Run("outbound: ringback, accept, audio both ways, everyone left", e.testOutAnswerAudio)
	t.Run("outbound: human already in the call", e.testOutAlreadyPresent)
	t.Run("outbound: decline of the ring", e.testOutDecline)
	t.Run("outbound: ring timeout", e.testOutRingTimeout)
	t.Run("outbound: dial error", e.testOutDialError)
	t.Run("outbound: callee rejects", e.testOutReject)
	t.Run("outbound: dial timeout", e.testOutDialTimeout)
	t.Run("outbound: human leaves while WhatsApp rings", e.testOutLeaveWhileRinging)
}

// testAnswerAudio: the human joins with lk-test (660 Hz) after the ring, WhatsApp is
// answered, audio flows both ways, and the human's leave ends the call.
func (e *e2eEnv) testAnswerAudio(t *testing.T) {
	c := e.start(t, 60*time.Second)
	ring := e.waitRing(t, c.start)
	e.checkRing(t, ring, 60*time.Second)

	dir := filepath.Join(e.workdir, "answer")
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	lkt := e.lkTest(t, dir, 15*time.Second, "-session", filepath.Join(e.workdir, "human-session.json"),
		"-hs", e.hs, "-user", string(e.human.UserID), "-device", "LKHUMAN")
	out := c.wait(t, 90*time.Second)
	lkt.wait(t)

	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	if out.FirstJoin.IsZero() || out.Answered.Sub(out.FirstJoin) > 2*time.Second {
		t.Errorf("answered %v after the first join (first join at %v)", out.Answered.Sub(out.FirstJoin), out.FirstJoin)
	}
	if out.Bound.IsZero() || out.Ready.IsZero() || out.Rang.IsZero() {
		t.Errorf("bound %v, ready %v, rang %v: want all set", out.Bound, out.Ready, out.Rang)
	}
	e2eCalls(t, c.wa.calls(), "answer", "hangup everyone left the Matrix call")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller,
		fmt.Sprintf("WhatsApp call from %s ended after %s", e2eCaller, minSec(out.Ended.Sub(out.Answered))))

	// WhatsApp heard the human: lk-test sends its call.member before its LiveKit
	// connection is up, so its audio starts a little after the answer.
	heard := c.wa.recorded()
	first := slices.IndexFunc(heard, func(v float32) bool { return v > 0.05 || v < -0.05 })
	t.Logf("fake WhatsApp leg recorded %.1f s after the answer; the human's audio started %v after it",
		media.Duration(len(heard)).Seconds(), media.Duration(first).Round(10*time.Millisecond))
	e2eTone(t, "fake WhatsApp leg (what the caller hears)", e2eTrim(heard, 3*time.Second, time.Second), e2eHumanHz, e2eCallerHz)

	// The human heard the caller: lk-test's recording of the bot's track.
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
	if len(files) != 1 {
		t.Fatalf("lk-test recordings %q, want one (the bot's track)", files)
	}
	rec, err := media.ReadWAVFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("lk-test recorded %.1f s of the bot's track (%s)", media.Duration(len(rec)).Seconds(), filepath.Base(files[0]))
	e2eTone(t, "lk-test recording (what the human hears)", e2eTrim(rec, 2*time.Second, time.Second), e2eCallerHz, e2eHumanHz)
}

// testDecline: a decline of another notification is ignored, one of ours rejects
// WhatsApp and leaves Matrix.
func (e *e2eEnv) testDecline(t *testing.T) {
	c := e.start(t, 60*time.Second)
	ring := e.waitRing(t, c.start)
	e.checkRing(t, ring, 60*time.Second)

	e.decline(t, e.botMemberEventID(t)) // any event but our ring
	select {
	case out := <-c.out:
		t.Fatalf("a decline of another notification ended the call: %+v", out)
	case <-time.After(2 * time.Second):
	}
	e.decline(t, ring.ID)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Declined, "declined by "+string(e.human.UserID))
	if out.Err != nil {
		t.Errorf("Err = %v", out.Err)
	}
	e2eCalls(t, c.wa.calls(), "reject", "play nil")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller, "Declined WhatsApp call from "+e2eCaller)
}

// testRingTimeout: nobody joins; the bot leaves, WhatsApp is left ringing.
func (e *e2eEnv) testRingTimeout(t *testing.T) {
	c := e.start(t, 5*time.Second)
	ring := e.waitRing(t, c.start)
	e.checkRing(t, ring, 5*time.Second)
	out := c.wait(t, 20*time.Second)
	e2eCheck(t, out, Missed, "nobody joined within 5s")
	if d := out.Ended.Sub(out.Rang); d < 5*time.Second || d > 7*time.Second {
		t.Errorf("ended %v after the ring, want the 5 s ring timeout", d)
	}
	e2eCalls(t, c.wa.calls(), "play nil")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller, "Missed WhatsApp call from "+e2eCaller)
}

// testCallerGone: the WhatsApp leg ends while ringing; the bot leaves.
func (e *e2eEnv) testCallerGone(t *testing.T) {
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	c.wa.end("terminated by the caller")
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, CallerGone, "whatsapp: terminated by the caller")
	e2eCalls(t, c.wa.calls(), "play nil")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller, "Missed WhatsApp call from "+e2eCaller)
}

// testEveryoneLeftRaw: the human joins and leaves with plain call.member events (no
// LiveKit), as a client whose media never connects would.
func (e *e2eEnv) testEveryoneLeftRaw(t *testing.T) {
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	e2eWaitFor(t, "the answer", 5*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	time.Sleep(2 * time.Second)
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	e2eCalls(t, c.wa.calls(), "answer", "hangup everyone left the Matrix call")
	e.checkLeft(t)
}

// testAlreadyPresent: the human is in the call before the bot joins: answered
// without ringing.
func (e *e2eEnv) testAlreadyPresent(t *testing.T) {
	key := e.rawJoin(t)
	c := e.startBusy(t, 60*time.Second)
	e2eWaitFor(t, "the answer", 15*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	if !out.Rang.IsZero() {
		t.Errorf("rang at %v, want no ring", out.Rang)
	}
	e.checkLeft(t)
}

// testInterrupted: shutdown before the answer leaves WhatsApp ringing and Matrix.
func (e *e2eEnv) testInterrupted(t *testing.T) {
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	c.cancel()
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Interrupted, "interrupted")
	e2eCalls(t, c.wa.calls(), "play nil")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller, "Missed WhatsApp call from "+e2eCaller)
}

// testCallerGoneAfterAnswer: the WhatsApp leg ends during the call; the bot leaves.
func (e *e2eEnv) testCallerGoneAfterAnswer(t *testing.T) {
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	e.rawJoin(t)
	e2eWaitFor(t, "the answer", 5*time.Second, func() bool { return slices.Contains(c.wa.calls(), "answer") })
	c.wa.end("terminated by the caller")
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "whatsapp: terminated by the caller")
	e2eCalls(t, c.wa.calls(), "answer")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller,
		fmt.Sprintf("WhatsApp call from %s ended after %s", e2eCaller, minSec(out.Ended.Sub(out.Answered))))
}

// testSuperseded: a second instance joins LiveKit as the bot's own device (lk-test
// with the bot's token), so LiveKit disconnects ours as a duplicate identity. Before
// the answer that fails the call and leaves WhatsApp ringing; the bot abandons the
// membership it now shares with the other instance, which leaves it in the end.
func (e *e2eEnv) testSuperseded(t *testing.T) {
	dir := filepath.Join(e.workdir, "superseded")
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	session := filepath.Join(dir, "bot-session.json")
	raw, _ := json.Marshal(map[string]string{"homeserver": e.hs, "user_id": string(e.bot.UserID),
		"device_id": string(e.bot.DeviceID), "access_token": e.bot.AccessToken})
	if err := os.WriteFile(session, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	c := e.start(t, 60*time.Second)
	e.waitRing(t, c.start)
	lkt := e.lkTest(t, dir, 5*time.Second, "-session", session)
	var out Outcome
	select {
	case out = <-c.out:
		t.Logf("outcome %s (%s), err %v", out.Result, out.Reason, out.Err)
	case err := <-lkt.done: // it never got as far as LiveKit (e.g. 429 on its call.member)
		t.Fatalf("lk-test as the bot exited before taking over (%v); see %s", err, lkt.log)
	case <-time.After(30 * time.Second):
		t.Fatal("RunInbound did not return")
	}
	if out.Result != Failed || !strings.HasPrefix(out.Reason, "livekit: ") || out.Err == nil {
		t.Errorf("outcome = %q (%q, err %v), want failed with a livekit reason", out.Result, out.Reason, out.Err)
	}
	e2eCalls(t, c.wa.calls(), "play nil")
	e.checkNotices(t, c.start, "Incoming WhatsApp call from "+e2eCaller,
		fmt.Sprintf("WhatsApp call from %s failed: %s", e2eCaller, out.Reason))
	lkt.wait(t)
	e.checkLeft(t)
}

// e2eAcceptAfter is how long the callee lets WhatsApp ring in the audio scenario:
// long enough for the human to hear a whole ringback burst (1 s every 5 s).
const e2eAcceptAfter = 10 * time.Second

// testOutAnswerAudio: the human joins with lk-test (660 Hz) after the ring, WhatsApp is
// dialled once, the human hears the ringback until the callee accepts, then audio
// flows both ways, and the human's leave ends the call.
func (e *e2eEnv) testOutAnswerAudio(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	ring := e.waitRing(t, c.start)
	e.checkRing(t, ring, 60*time.Second)

	dir := filepath.Join(e.workdir, "outbound")
	os.RemoveAll(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	lkt := e.lkTest(t, dir, 25*time.Second, "-session", filepath.Join(e.workdir, "human-session.json"),
		"-hs", e.hs, "-user", string(e.human.UserID), "-device", "LKHUMAN")
	c.waitDial(t)
	time.Sleep(e2eAcceptAfter)
	c.wa.accept()
	out := c.wait(t, 60*time.Second)
	lkt.wait(t)

	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	c.checkDials(t, 1)
	if out.FirstJoin.IsZero() || out.Dialed.Sub(out.FirstJoin) > 2*time.Second {
		t.Errorf("dialled %v after the first join (first join at %v)", out.Dialed.Sub(out.FirstJoin), out.FirstJoin)
	}
	if d := out.Answered.Sub(out.Dialed); d < e2eAcceptAfter || d > e2eAcceptAfter+time.Second {
		t.Errorf("answered %v after the dial, want the callee's accept after %v", d, e2eAcceptAfter)
	}
	if out.Bound.IsZero() || out.Ready.IsZero() || out.Rang.IsZero() || out.FirstJoin.Before(out.Rang) {
		t.Errorf("bound %v, ready %v, rang %v, first join %v: want all set, the join after the ring",
			out.Bound, out.Ready, out.Rang, out.FirstJoin)
	}
	e2eCalls(t, c.wa.calls(), "hangup everyone left the Matrix call")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call",
		fmt.Sprintf("WhatsApp call to %s ended after %s", e2eCallee, minSec(out.Ended.Sub(out.Answered))))

	// The callee heard the human (recorded from the accept on).
	heard := c.wa.recorded()
	t.Logf("fake WhatsApp leg recorded %.1f s after the accept", media.Duration(len(heard)).Seconds())
	e2eTone(t, "fake WhatsApp leg (what the callee hears)", e2eTrim(heard, 2*time.Second, time.Second),
		e2eHumanHz, e2eCallerHz, e2eRingbackHz)

	// The human heard the ringback, then the callee.
	files, _ := filepath.Glob(filepath.Join(dir, "rx-*.wav"))
	if len(files) != 1 {
		t.Fatalf("lk-test recordings %q, want one (the bot's track)", files)
	}
	rec, err := media.ReadWAVFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("lk-test recorded %.1f s of the bot's track (%s)", media.Duration(len(rec)).Seconds(), filepath.Base(files[0]))
	if at := e2eRingbackThenCallee(t, rec); at > 0 {
		e2eTone(t, "lk-test recording after the accept (what the human hears)",
			e2eTrim(rec[media.Samples(at):], time.Second, time.Second), e2eCallerHz, e2eHumanHz, e2eRingbackHz)
	}
}

// testOutAlreadyPresent: the human is in the call before the bot joins: dialled
// without ringing.
func (e *e2eEnv) testOutAlreadyPresent(t *testing.T) {
	key := e.rawJoin(t)
	c := e.dialBusy(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	c.waitDial(t)
	c.wa.accept()
	time.Sleep(2 * time.Second)
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Answered, "everyone left the Matrix call")
	c.checkDials(t, 1)
	if !out.Rang.IsZero() {
		t.Errorf("rang at %v, want no ring", out.Rang)
	}
	e2eCalls(t, c.wa.calls(), "hangup everyone left the Matrix call")
	e.checkLeft(t)
}

// testOutDecline: a decline of another notification is ignored, one of ours ends the
// call before anything is dialled.
func (e *e2eEnv) testOutDecline(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	ring := e.waitRing(t, c.start)
	e.decline(t, e.botMemberEventID(t)) // any event but our ring
	select {
	case out := <-c.out:
		t.Fatalf("a decline of another notification ended the call: %+v", out)
	case <-time.After(2 * time.Second):
	}
	e.decline(t, ring.ID)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, CallerGone, "declined by "+string(e.human.UserID))
	c.checkDials(t, 0)
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call", "Call to "+e2eCallee+" cancelled")
}

// testOutRingTimeout: nobody joins; the bot leaves without dialling.
func (e *e2eEnv) testOutRingTimeout(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 5 * time.Second}, nil)
	ring := e.waitRing(t, c.start)
	e.checkRing(t, ring, 5*time.Second)
	out := c.wait(t, 20*time.Second)
	e2eCheck(t, out, CallerGone, "nobody joined within 5s")
	if d := out.Ended.Sub(out.Rang); d < 5*time.Second || d > 7*time.Second {
		t.Errorf("ended %v after the ring, want the 5 s ring timeout", d)
	}
	c.checkDials(t, 0)
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call", "Call to "+e2eCallee+" cancelled")
}

// testOutDialError: the Dialer fails for the first joiner.
func (e *e2eEnv) testOutDialError(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, errors.New("e2e: no device could be keyed"))
	e.waitRing(t, c.start)
	e.rawJoin(t)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Failed, "dialling WhatsApp: e2e: no device could be keyed")
	if out.Err == nil || !out.Dialed.IsZero() {
		t.Errorf("Err %v, dialled at %v: want an error and no dial time", out.Err, out.Dialed)
	}
	c.checkDials(t, 1)
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call",
		"Call to "+e2eCallee+" failed: dialling WhatsApp: e2e: no device could be keyed")
}

// testOutReject: the callee rejects while WhatsApp rings.
func (e *e2eEnv) testOutReject(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	e.waitRing(t, c.start)
	e.rawJoin(t)
	c.waitDial(t)
	time.Sleep(time.Second)
	c.wa.end("rejected")
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, Declined, "whatsapp: rejected")
	if out.Err != nil {
		t.Errorf("Err = %v", out.Err)
	}
	c.checkDials(t, 1)
	e2eCalls(t, c.wa.calls()) // nothing: the leg ended by itself
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call", e2eCallee+" declined the WhatsApp call")
}

// testOutDialTimeout: the callee never answers; our dial timeout hangs WhatsApp up.
func (e *e2eEnv) testOutDialTimeout(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second, DialTimeout: 5 * time.Second}, nil)
	e.waitRing(t, c.start)
	e.rawJoin(t)
	out := c.wait(t, 20*time.Second)
	e2eCheck(t, out, Missed, "no answer on WhatsApp within 5s")
	if d := out.Ended.Sub(out.Dialed); out.Dialed.IsZero() || d < 5*time.Second || d > 6*time.Second {
		t.Errorf("ended %v after the dial (at %v), want the 5 s dial timeout", d, out.Dialed)
	}
	c.checkDials(t, 1)
	e2eCalls(t, c.wa.calls(), "hangup no answer on WhatsApp within 5s")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call", e2eCallee+" did not answer on WhatsApp")
}

// testOutLeaveWhileRinging: the human leaves while WhatsApp rings; the call is
// cancelled on WhatsApp.
func (e *e2eEnv) testOutLeaveWhileRinging(t *testing.T) {
	c := e.dial(t, CallOptions{RingTimeout: 60 * time.Second}, nil)
	e.waitRing(t, c.start)
	key := e.rawJoin(t)
	c.waitDial(t)
	time.Sleep(2 * time.Second)
	e.rawLeave(t, key)
	out := c.wait(t, 15*time.Second)
	e2eCheck(t, out, CallerGone, "everyone left the Matrix call")
	c.checkDials(t, 1)
	e2eCalls(t, c.wa.calls(), "hangup everyone left the Matrix call")
	e.checkLeft(t)
	e.checkNotices(t, c.start, "Calling "+e2eCallee+" on WhatsApp: join the call", "Call to "+e2eCallee+" cancelled")
}

// e2eRingbackThenCallee checks the human's recording of the bot's track around the
// accept: before it the ringback's 425 Hz bursts and none of the callee's 440 Hz, after
// it the callee. It returns where in rec the callee's audio starts (0: not found).
func e2eRingbackThenCallee(t *testing.T, rec []float32) time.Duration {
	t.Helper()
	const block = 200 * time.Millisecond // whole periods of both tones
	n := media.Samples(block)
	var ring, callee []bool
	for i := 0; i+n <= len(rec); i += n {
		w := rec[i : i+n]
		r, c := e2eGoertzel(w, e2eRingbackHz), e2eGoertzel(w, e2eCallerHz)
		ring = append(ring, r >= 0.1 && c <= r/5)
		callee = append(callee, c >= 0.1 && r <= c/5)
	}
	// The accept: the first whole second of the callee.
	at := -1
	for i := 0; i+5 <= len(callee); i++ {
		if !slices.Contains(callee[i:i+5], false) {
			at = i
			break
		}
	}
	if at < 0 {
		t.Errorf("no second of the callee's %d Hz in the human's recording", e2eCallerHz)
		return 0
	}
	rang, early := 0, 0
	for i := range at {
		if ring[i] {
			rang++
		}
		if callee[i] {
			early++
		}
	}
	t.Logf("the human heard %v of ringback, then the callee from %v into the recording",
		time.Duration(rang)*block, time.Duration(at)*block)
	if rang*int(block/time.Millisecond) < 600 || early > 0 {
		t.Errorf("before the accept: %v of %d Hz ringback (want ≥ 0.6 s), %d blocks of the callee's %d Hz (want 0)",
			time.Duration(rang)*block, e2eRingbackHz, early, e2eCallerHz)
	}
	return time.Duration(at) * block
}

// e2eRun is one RunInbound or RunOutbound in the background.
type e2eRun struct {
	wa     *e2eWA // inbound: the caller; outbound: the callee, handed out by the Dialer
	dials  atomic.Int32
	start  time.Time
	cancel context.CancelFunc
	out    chan Outcome
}

// start waits until nobody is in the call, then runs an incoming call.
func (e *e2eEnv) start(t *testing.T, ringTimeout time.Duration) *e2eRun {
	t.Helper()
	e.waitEmpty(t)
	return e.startBusy(t, ringTimeout)
}

// startBusy runs an incoming call without waiting for an empty one.
func (e *e2eEnv) startBusy(t *testing.T, ringTimeout time.Duration) *e2eRun {
	t.Helper()
	return e.launch(t, func(ctx context.Context, c *e2eRun, events <-chan *event.Event) Outcome {
		return RunInbound(ctx, c.wa, e.matrix, events, e.options(e2eCaller, ringTimeout))
	})
}

// dial waits until nobody is in the call, then runs an outgoing call (o's Peer, Log
// and OnStats are set here).
func (e *e2eEnv) dial(t *testing.T, o CallOptions, dialErr error) *e2eRun {
	t.Helper()
	e.waitEmpty(t)
	return e.dialBusy(t, o, dialErr)
}

// dialBusy runs an outgoing call without waiting for an empty one. Its Dialer counts
// the dials and fails with dialErr, or hands out the fake leg, which never accepts by
// itself.
func (e *e2eEnv) dialBusy(t *testing.T, o CallOptions, dialErr error) *e2eRun {
	t.Helper()
	full := e.options(e2eCallee, o.RingTimeout)
	full.DialTimeout = o.DialTimeout
	return e.launch(t, func(ctx context.Context, c *e2eRun, events <-chan *event.Event) Outcome {
		return RunOutbound(ctx, func(context.Context) (OutboundLeg, error) {
			c.dials.Add(1)
			if dialErr != nil {
				return nil, dialErr
			}
			return c.wa, nil
		}, e.matrix, events, full)
	})
}

func (e *e2eEnv) options(peer string, ringTimeout time.Duration) CallOptions {
	return CallOptions{Peer: peer, RingTimeout: ringTimeout, Log: e.log, OnStats: func(_ time.Time, s Stats) {
		for tr, rs := range s.Matrix.Rings {
			e.log.Debug().Str("identity", tr.Identity).Int("in", rs.In).Int("underruns", rs.Underruns).Msg("mixer input")
		}
	}}
}

func (e *e2eEnv) waitEmpty(t *testing.T) {
	t.Helper()
	e2eWaitFor(t, "an empty call", 30*time.Second, func() bool { return len(e.present(t)) == 0 })
}

// launch runs a call in the background. A failed test still waits for the call to
// return, so calls never overlap.
func (e *e2eEnv) launch(t *testing.T, run func(context.Context, *e2eRun, <-chan *event.Event) Outcome) *e2eRun {
	t.Helper()
	time.Sleep(time.Until(e.lastEnd.Add(e2ePause)))
	ctx, cancel := context.WithCancel(t.Context())
	c := &e2eRun{wa: newE2EWA(), start: time.Now(), cancel: cancel, out: make(chan Outcome, 1)}
	returned := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		<-returned
		c.wa.close()
	})
	events := make(chan *event.Event, 64)
	e.router.setActive(events) // before the call, as cmd does
	go func() {
		defer close(returned)
		defer func() { e.router.setActive(nil); e.lastEnd = time.Now() }()
		c.out <- run(ctx, c, events)
	}()
	return c
}

func (c *e2eRun) wait(t *testing.T, timeout time.Duration) Outcome {
	t.Helper()
	select {
	case out := <-c.out:
		t.Logf("outcome %s (%s), err %v", out.Result, out.Reason, out.Err)
		return out
	case <-time.After(timeout):
		t.Fatal("the call did not return")
		return Outcome{}
	}
}

// waitDial waits for the Dialer's first call.
func (c *e2eRun) waitDial(t *testing.T) {
	t.Helper()
	e2eWaitFor(t, "the dial", 10*time.Second, func() bool { return c.dials.Load() > 0 })
}

func (c *e2eRun) checkDials(t *testing.T, want int32) {
	t.Helper()
	if n := c.dials.Load(); n != want {
		t.Errorf("dialled %d times, want %d", n, want)
	}
}

// present is the call's active memberships other than the bot's.
func (e *e2eEnv) present(t *testing.T) map[string]id.UserID {
	t.Helper()
	members, err := rtc.CallMembers(t.Context(), e.bot, e.room, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]id.UserID{}
	for k, cm := range members {
		if cm.Active && cm.Sender != e.bot.UserID {
			m[k] = cm.Sender
		}
	}
	return m
}

// e2eRing is a ring notification as the human's /notifications lists it.
type e2eRing struct {
	ID      id.EventID
	Content map[string]any
	Actions []any
}

// waitRing waits for the human's /notifications to list a new ring sent after since.
func (e *e2eEnv) waitRing(t *testing.T, since time.Time) e2eRing {
	t.Helper()
	var resp struct {
		Notifications []struct {
			Actions []any `json:"actions"`
			Event   struct {
				ID      id.EventID     `json:"event_id"`
				Type    string         `json:"type"`
				TS      int64          `json:"origin_server_ts"`
				Content map[string]any `json:"content"`
			} `json:"event"`
		} `json:"notifications"`
	}
	u := e.human.BuildURLWithQuery(mautrix.ClientURLPath{"v3", "notifications"}, map[string]string{"limit": "20"})
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		resp.Notifications = nil
		if _, err := e.human.MakeRequest(t.Context(), http.MethodGet, u, nil, &resp); err != nil {
			t.Fatalf("GET /notifications: %v", err)
		}
		for _, n := range resp.Notifications {
			if n.Event.Type == rtc.NotificationType && n.Event.TS >= since.UnixMilli() && !e.rings[n.Event.ID] {
				e.rings[n.Event.ID] = true
				return e2eRing{ID: n.Event.ID, Content: n.Event.Content, Actions: n.Actions}
			}
		}
	}
	t.Fatal("the human's /notifications never listed the ring")
	return e2eRing{}
}

// checkRing compares the ring with m3-plan §2.4 exactly, and its push actions with
// Synapse's msc4075 rule: notify with sound "ring".
func (e *e2eEnv) checkRing(t *testing.T, r e2eRing, lifetime time.Duration) {
	t.Helper()
	member := e.botMemberEventID(t)
	ts, _ := r.Content["sender_ts"].(float64)
	if d := time.Since(time.UnixMilli(int64(ts))); ts != math.Trunc(ts) || d < 0 || d > 30*time.Second {
		t.Errorf("sender_ts = %v (%v ago), want integer ms, now", r.Content["sender_ts"], d)
	}
	want := map[string]any{
		"m.mentions":        map[string]any{"user_ids": []any{string(e.human.UserID)}, "room": false},
		"notification_type": "ring",
		"m.relates_to":      map[string]any{"rel_type": "m.reference", "event_id": string(member)},
		"sender_ts":         ts,
		"lifetime":          float64(lifetime.Milliseconds()),
		"m.call.intent":     "audio",
	}
	if !reflect.DeepEqual(r.Content, want) {
		got, _ := json.Marshal(r.Content)
		exp, _ := json.Marshal(want)
		t.Errorf("ring content\n got %s\nwant %s", got, exp)
	}
	wantActions := []any{"notify", map[string]any{"set_tweak": "sound", "value": "ring"}}
	if !reflect.DeepEqual(r.Actions, wantActions) {
		got, _ := json.Marshal(r.Actions)
		t.Errorf("push actions = %s, want notify + sound ring", got)
	}
}

// botMemberEventID is the event ID of the bot's current call.member state event.
func (e *e2eEnv) botMemberEventID(t *testing.T) id.EventID {
	t.Helper()
	var state []*event.Event
	if _, err := e.bot.MakeRequest(t.Context(), http.MethodGet, e.bot.BuildClientURL("v3", "rooms", e.room, "state"), nil, &state); err != nil {
		t.Fatal(err)
	}
	key := strings.TrimPrefix(rtc.StateKey(e.bot.UserID, e.bot.DeviceID, e.roomVersion), "_")
	for _, evt := range state {
		if evt.Type.Type == rtc.CallMemberType && strings.TrimPrefix(evt.GetStateKey(), "_") == key {
			return evt.ID
		}
	}
	t.Fatal("the bot has no call.member event")
	return ""
}

// checkLeft checks that the bot's membership is gone right after RunInbound returned.
func (e *e2eEnv) checkLeft(t *testing.T) {
	t.Helper()
	key := rtc.StateKey(e.bot.UserID, e.bot.DeviceID, e.roomVersion)
	var content map[string]any
	if err := e.bot.StateEvent(t.Context(), e.room, rtc.CallMemberEventType, key, &content); err != nil {
		t.Fatal(err)
	}
	if len(content) != 0 {
		t.Errorf("the bot's call.member is %v after the call, want {}", content)
	}
}

// checkNotices compares the bot's notices since start with want.
func (e *e2eEnv) checkNotices(t *testing.T, start time.Time, want ...string) {
	t.Helper()
	resp, err := e.human.Messages(t.Context(), e.room, "", "", mautrix.DirectionBackward, nil, 50)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, evt := range resp.Chunk {
		if evt.Type.Type == event.EventMessage.Type && evt.Sender == e.bot.UserID && evt.Timestamp >= start.UnixMilli() {
			if body, _ := evt.Content.Raw["body"].(string); body != "" {
				got = append(got, body)
			}
		}
	}
	slices.Reverse(got)
	if !slices.Equal(got, want) {
		t.Errorf("notices = %q, want %q", got, want)
	}
}

// decline sends a decline of notification as the human, in Element X's shape.
func (e *e2eEnv) decline(t *testing.T, notification id.EventID) {
	t.Helper()
	content := map[string]any{"m.relates_to": map[string]any{"rel_type": "m.reference", "event_id": notification}}
	if _, err := e.human.SendMessageEvent(t.Context(), e.room, rtc.DeclineEventType, content); err != nil {
		t.Fatal(err)
	}
}

// rawJoin sends a call.member for the human without joining LiveKit.
func (e *e2eEnv) rawJoin(t *testing.T) string {
	t.Helper()
	svc, err := rtc.ServiceURL(t.Context(), e.human)
	if err != nil {
		t.Fatal(err)
	}
	key := rtc.StateKey(e.human.UserID, "E2ERAW", e.roomVersion)
	if _, err := e.human.SendStateEvent(t.Context(), e.room, rtc.CallMemberEventType, key,
		rtc.MemberContent(e.human.UserID, "E2ERAW", svc, e.room)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.rawLeave(t, key) })
	return key
}

func (e *e2eEnv) rawLeave(t *testing.T, key string) {
	if _, err := e.human.SendStateEvent(context.Background(), e.room, rtc.CallMemberEventType, key, map[string]any{}); err != nil {
		t.Error(err)
	}
}

// e2eLKTest is lk-test running as the human.
type e2eLKTest struct {
	log  string
	done chan error
}

// lkTest starts lk-test in dir with the login flags login: it joins, publishes
// 660 Hz, records the others' tracks and leaves after dur.
func (e *e2eEnv) lkTest(t *testing.T, dir string, dur time.Duration, login ...string) *e2eLKTest {
	t.Helper()
	logf, err := os.Create(filepath.Join(dir, "lk-test.log"))
	if err != nil {
		t.Fatal(err)
	}
	args := append([]string{"lk-test"}, login...)
	args = append(args, "-tone", fmt.Sprint(e2eHumanHz), "-max-duration", dur.String(), "-record-dir", dir, string(e.room))
	cmd := exec.Command(e.lktest, args...)
	cmd.Env = append(os.Environ(), "WA_RTC_PASSWORD="+e.password, "NO_COLOR=1")
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	l := &e2eLKTest{log: logf.Name(), done: make(chan error, 1)}
	go func() { l.done <- cmd.Wait(); logf.Close() }()
	t.Cleanup(func() { cmd.Process.Kill() })
	return l
}

func (l *e2eLKTest) wait(t *testing.T) {
	t.Helper()
	select {
	case err := <-l.done:
		t.Logf("lk-test exited: %v (log: %s)", err, l.log)
	case <-time.After(30 * time.Second):
		t.Error("lk-test did not exit")
	}
}

// e2eWA is the fake WhatsApp leg: once answered (inbound) or accepted (outbound) its
// far side says a steady 440 Hz (before, AudioOut has nothing, as wa.Leg's rx ring),
// and it pulls what it sends in 60 ms frames, as meowcaller does (also before the
// answer), recording it from the answer on.
type e2eWA struct {
	say      *media.Clip
	tx       media.Switch
	ready    chan struct{}
	accepted chan struct{}
	done     chan struct{}
	stop     chan struct{}

	mu       sync.Mutex
	log      []string // "answer", "reject", "hangup <reason>", "play nil"
	answered bool
	rec      []float32
	reason   string
	closed   bool
}

func newE2EWA() *e2eWA {
	w := &e2eWA{say: media.NewClip(e2eSine(e2eCallerHz), true), ready: make(chan struct{}),
		accepted: make(chan struct{}), done: make(chan struct{}), stop: make(chan struct{})}
	go w.pull()
	return w
}

func (w *e2eWA) pull() {
	tick := time.NewTicker(60 * time.Millisecond)
	defer tick.Stop()
	buf := make([]float32, media.Samples(60*time.Millisecond))
	for {
		select {
		case <-w.stop:
			return
		case <-w.done:
			return
		case <-tick.C:
		}
		if !w.tx.ReadPCM(buf) {
			clear(buf)
		}
		w.mu.Lock()
		if w.answered {
			w.rec = append(w.rec, buf...)
		}
		w.mu.Unlock()
	}
}

func (w *e2eWA) record(s string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.log = append(w.log, s)
}

func (w *e2eWA) calls() []string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.log)
}

func (w *e2eWA) recorded() []float32 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.rec)
}

func (w *e2eWA) end(reason string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	select {
	case <-w.done:
	default:
		w.reason = reason
		close(w.done)
	}
}

func (w *e2eWA) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.closed {
		w.closed = true
		close(w.stop)
	}
}

func (w *e2eWA) Play(src media.Source) {
	if src == nil {
		w.record("play nil")
	}
	w.tx.Set(src)
}
func (w *e2eWA) AudioOut() media.Source { return w }

// ReadPCM is AudioOut: the caller's tone once answered.
func (w *e2eWA) ReadPCM(dst []float32) bool {
	w.mu.Lock()
	answered := w.answered
	w.mu.Unlock()
	return answered && w.say.ReadPCM(dst)
}
func (w *e2eWA) Hangup(reason string)  { w.record("hangup " + reason); w.end(reason) }
func (w *e2eWA) Done() <-chan struct{} { return w.done }
func (w *e2eWA) EndReason() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.reason
}
func (w *e2eWA) Answer() error {
	w.record("answer")
	w.pickUp()
	return nil
}

// accept is the callee accepting the outgoing call.
func (w *e2eWA) accept() {
	w.pickUp()
	close(w.accepted)
}

// pickUp starts the far side's audio and the recording.
func (w *e2eWA) pickUp() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.answered {
		w.answered = true
		close(w.ready)
	}
}
func (w *e2eWA) Accepted() <-chan struct{} { return w.accepted }
func (w *e2eWA) Refused() bool             { return strings.HasPrefix(w.EndReason(), "server:") } // as wa.Leg
func (w *e2eWA) Reject() error             { w.record("reject"); w.end("rejected"); return nil }
func (w *e2eWA) Ready() <-chan struct{}    { return w.ready }

// Stats reports a second of inbound audio per call once answered, so the watchdog
// stays quiet.
func (w *e2eWA) Stats() (rx, tx media.RingStats) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.answered {
		rx.In = media.SampleRate
	}
	return rx, tx
}

// e2eRouter hands the room's events from /sync to the active call, as cmd's router
// (Routed).
type e2eRouter struct {
	room id.RoomID
	log  zerolog.Logger

	mu     sync.Mutex
	active chan<- *event.Event
}

func (r *e2eRouter) setActive(ch chan<- *event.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.active = ch
}

func (r *e2eRouter) handle(_ context.Context, evt *event.Event) {
	if evt.RoomID != r.room || !Routed(evt) {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log.Debug().Str("type", evt.Type.Type).Stringer("sender", evt.Sender).Bool("active", r.active != nil).Msg("sync event")
	if r.active != nil {
		select {
		case r.active <- evt:
		default:
			r.log.Warn().Msg("event dropped")
		}
	}
}

// e2eStartSync syncs cli as cmd's run does (initial sync skipped) and returns once the
// initial sync is done, so nothing after it is missed. The filter is cmd's plus a
// per-run type: Synapse reuses the filter ID of an identical filter and serves an
// identical initial /sync from its response cache for 2 min, whose old next_batch
// would replay the previous run's events into the first call.
func e2eStartSync(t *testing.T, ctx context.Context, cli *mautrix.Client, room id.RoomID, log zerolog.Logger) *e2eRouter {
	t.Helper()
	r := &e2eRouter{room: room, log: log}
	syncer := cli.Syncer.(*mautrix.DefaultSyncer)
	none := &mautrix.FilterPart{NotTypes: []event.Type{{Type: "*"}, {Type: fmt.Sprintf("wa-rtc-e2e.%d", time.Now().UnixNano())}}}
	syncer.FilterJSON = &mautrix.Filter{AccountData: none, Presence: none, Room: &mautrix.RoomFilter{
		Rooms: []id.RoomID{room}, Timeline: &mautrix.FilterPart{Limit: 50}, Ephemeral: none, AccountData: none}}
	first := make(chan struct{})
	var once sync.Once
	syncer.OnSync(func(context.Context, *mautrix.RespSync, string) bool { once.Do(func() { close(first) }); return true })
	syncer.OnSync(cli.DontProcessOldEvents)
	syncer.OnEvent(r.handle)
	go func() {
		if err := cli.SyncWithContext(ctx); err != nil && ctx.Err() == nil {
			log.Error().Err(err).Msg("sync ended")
		}
	}()
	select {
	case <-first:
	case <-time.After(30 * time.Second):
		t.Fatal("no initial sync")
	}
	return r
}

func e2eClient(t *testing.T, hs, token string) *mautrix.Client {
	t.Helper()
	cli, err := mautrix.NewClient(hs, "", token)
	if err != nil {
		t.Fatal(err)
	}
	who, err := cli.Whoami(t.Context())
	if err != nil {
		t.Fatalf("whoami: %v", err)
	}
	cli.UserID, cli.DeviceID = who.UserID, who.DeviceID
	return cli
}

func e2eCheck(t *testing.T, o Outcome, res Result, reason string) {
	t.Helper()
	if o.Result != res || o.Reason != reason {
		t.Errorf("outcome = %q (%q), want %q (%q)", o.Result, o.Reason, res, reason)
	}
}

func e2eCalls(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Errorf("WhatsApp leg calls = %q, want %q", got, want)
	}
}

func e2eWaitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(timeout); !cond(); time.Sleep(200 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// e2eSine is one second of a 0.3 sine at hz (a whole number of periods: it loops
// without a click).
func e2eSine(hz int) []float32 {
	s := make([]float32, media.SampleRate)
	for i := range s {
		s[i] = 0.3 * float32(math.Sin(2*math.Pi*float64(hz)*float64(i)/media.SampleRate))
	}
	return s
}

func e2eTrim(x []float32, head, tail time.Duration) []float32 {
	h, tl := media.Samples(head), media.Samples(tail)
	if len(x) < h+tl {
		return nil
	}
	return x[h : len(x)-tl]
}

// e2eTone checks that every whole second of x carries want (amplitude ≥ 0.1, the
// sources send 0.3) and none of others (each ≤ a tenth of want).
func e2eTone(t *testing.T, what string, x []float32, want int, others ...int) {
	t.Helper()
	secs := len(x) / media.SampleRate
	if secs < 5 {
		t.Errorf("%s: only %d whole seconds of audio", what, secs)
		return
	}
	var amps []float64
	bad := 0
	for i := range secs {
		w := x[i*media.SampleRate : (i+1)*media.SampleRate]
		a := e2eGoertzel(w, want)
		amps = append(amps, a)
		msg := fmt.Sprintf("%d Hz %.3f", want, a)
		clean := a >= 0.1
		for _, other := range others {
			o := e2eGoertzel(w, other)
			msg += fmt.Sprintf(", %d Hz %.3f", other, o)
			clean = clean && o <= a/10
		}
		if !clean {
			bad++
			t.Logf("%s: second %d: %s", what, i, msg)
		}
	}
	sort.Float64s(amps)
	t.Logf("%s: %d Hz amplitude min %.3f median %.3f over %d s; %d bad seconds", what, want, amps[0], amps[len(amps)/2], secs, bad)
	if bad > 0 {
		t.Errorf("%s: %d of %d seconds lack a clean %d Hz", what, bad, secs, want)
	}
}

// e2eGoertzel is the amplitude of the hz component of x (exact for a whole number of
// periods in x).
func e2eGoertzel(x []float32, hz int) float64 {
	c := 2 * math.Cos(2*math.Pi*float64(hz)/media.SampleRate)
	var s1, s2 float64
	for _, v := range x {
		s1, s2 = float64(v)+c*s1-s2, s1
	}
	return 2 * math.Sqrt(s1*s1+s2*s2-c*s1*s2) / float64(len(x))
}
