//go:build e2e

package portal

// m8b-plan §7.2's local e2e (tests/m8b/e2e.sh): group calls whose people have tiles, with 1, 3,
// 8 and 31 people who each say a tone of their own. The hub, Synapse, lk-jwt and LiveKit are
// real, the WhatsApp leg is TestE2EGroup's fake; bob and alice are in this process, with
// real media (e2eEar), so what they hear is known frame by frame. Besides TestE2EGroup's
// variables:
//
//	WA_RTC_E2E_LK_URL, WA_RTC_E2E_LK_KEY, WA_RTC_E2E_LK_SECRET  the harness's livekit-server
//	WA_RTC_E2E_BIGROOM  TestE2ETilesBigRoom only: how many more ghosts the room has

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/livekit/protocol/livekit"
	lksdk "github.com/livekit/server-sdk-go/v2"
	"go.mau.fi/whatsmeow/types"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/lk"
	"wa-rtc-bridge/pkg/matrix/rtc"
	"wa-rtc-bridge/pkg/media"
)

const (
	tilesMost = 31   // as many people as a group call has besides us
	tilesAmp  = 0.06 // of each voice, so that 31 on the bot's track do not clip
)

// tilesHz is what the i-th person says: odd multiples of 50 Hz, which 20 ms frames tell
// apart, and none is a multiple of two of another, bob's 660 or alice's 1000 Hz.
func tilesHz(i int) int { return 350 + 100*i }

// tilesVoice is one second of it. The phases keep the peak of many voices low.
func tilesVoice(i int) []float32 {
	s := make([]float32, media.SampleRate)
	phase := math.Pi * float64(i*i) / tilesMost
	for k := range s {
		s[k] = float32(tilesAmp * math.Sin(2*math.Pi*float64(tilesHz(i))*float64(k)/media.SampleRate+phase))
	}
	return s
}

// tilesPerson is the i-th person's JID, tilesGhost their ghost.
func tilesPerson(i int) types.JID {
	return types.NewJID(fmt.Sprint(100000000000100+i), types.HiddenUserServer)
}

func (e *e2eEnv) tilesGhost(i int) id.UserID {
	return id.NewUserID("whatsapp_lid-"+tilesPerson(i).User, e.botID.Homeserver())
}

// e2ePeople are the people of a fake group leg (bridge.People): who is in the call is the
// test's, out is everyone not taken.
type e2ePeople struct {
	all     []*e2ePerson
	out     *media.Mixer
	changed chan struct{}

	mu sync.Mutex
	in []*e2ePerson
}

type e2ePerson struct {
	p     *e2ePeople
	id    string
	voice *media.Clip
	here  atomic.Bool // in the call
	leave func()      // out of p.out; nil while taken
}

// ReadPCM is the person's voice: a leg has none of someone who left.
func (x *e2ePerson) ReadPCM(dst []float32) bool { return x.here.Load() && x.voice.ReadPCM(dst) }

func newE2EPeople() *e2ePeople {
	return &e2ePeople{out: media.NewMixer(), changed: make(chan struct{}, 1)}
}

func (p *e2ePeople) person(id string, voice []float32) *e2ePerson {
	x := &e2ePerson{p: p, id: id, voice: media.NewClip(voice, true)}
	x.leave = p.out.Add(x)
	return x
}

// enter and exit change who is in the call.
func (p *e2ePeople) enter(who ...*e2ePerson) {
	p.mu.Lock()
	for _, x := range who {
		if !slices.Contains(p.in, x) {
			p.in = append(p.in, x)
			x.here.Store(true)
		}
	}
	p.mu.Unlock()
	p.wake()
}

func (p *e2ePeople) exit(who ...*e2ePerson) {
	p.mu.Lock()
	for _, x := range who {
		p.in = slices.DeleteFunc(p.in, func(o *e2ePerson) bool { return o == x })
		x.here.Store(false)
	}
	p.mu.Unlock()
	p.wake()
}

func (p *e2ePeople) wake() {
	select {
	case p.changed <- struct{}{}:
	default:
	}
}

func (p *e2ePeople) Connected() []bridge.Person {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []bridge.Person
	for _, x := range p.in {
		out = append(out, x)
	}
	return out
}

func (p *e2ePeople) Changed() <-chan struct{} { return p.changed }

func (x *e2ePerson) ID() string { return x.id }

func (x *e2ePerson) Take() media.Source {
	x.p.mu.Lock()
	defer x.p.mu.Unlock()
	if x.leave != nil {
		x.leave()
		x.leave = nil
	}
	return x
}

func (x *e2ePerson) Return() {
	x.p.mu.Lock()
	defer x.p.mu.Unlock()
	if x.leave == nil {
		x.leave = x.p.out.Add(x)
	}
}

// People are a group leg's (bridge.PeopleSource).
func (l *e2eLeg) People() bridge.People {
	if l.people == nil {
		return nil
	}
	return l.people
}

var _ bridge.PeopleSource = (*e2eLeg)(nil)

// e2eEar is a Matrix user in the room's call with real media: it says a tone and keeps every
// frame it hears, by the sender's identity.
type e2eEar struct {
	room  *lk.Room
	leave func() // its membership, then LiveKit

	mu    sync.Mutex
	heard map[string][]e2eFrame
}

type e2eFrame struct {
	at  time.Time
	pcm []float32
}

type earSink struct {
	ear      *e2eEar
	identity string
}

func (s earSink) WritePCM(pcm []float32) {
	s.ear.mu.Lock()
	defer s.ear.mu.Unlock()
	s.ear.heard[s.identity] = append(s.ear.heard[s.identity], e2eFrame{time.Now(), slices.Clone(pcm)})
}

// attend joins room's call as cli's user on device, saying hz: the membership first, as
// Element Call does.
func (e *e2eEnv) attend(t *testing.T, cli *mautrix.Client, room id.RoomID, device id.DeviceID, hz int) *e2eEar {
	t.Helper()
	key, _ := e.rawJoinAs(t, cli, room, device)
	ear := &e2eEar{heard: map[string][]e2eFrame{}}
	sfu := e.sfu(t, cli, room, device)
	var err error
	ear.room, err = lk.Join(t.Context(), lk.Options{URL: sfu.URL, Token: sfu.JWT,
		Log:     e.log.With().Str("leg", string(device)).Logger().Level(2),
		OnAudio: func(tr lk.RemoteTrack) media.Sink { return earSink{ear, tr.Identity} }})
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	ear.leave = func() {
		once.Do(func() { e.rawLeaveAs(t, cli, room, key); ear.room.Close() })
	}
	t.Cleanup(ear.leave)
	if err := ear.room.Publish(context.WithoutCancel(t.Context()), "e2e", media.NewClip(e2eSine(hz), true), media.RealClock{}); err != nil {
		t.Fatal(err)
	}
	return ear
}

// frames are what identity sent from since on.
func (r *e2eEar) frames(identity string, since time.Time) []e2eFrame {
	r.mu.Lock()
	defer r.mu.Unlock()
	fs := r.heard[identity]
	i := len(fs)
	for i > 0 && !fs[i-1].at.Before(since) {
		i--
	}
	return slices.Clone(fs[i:])
}

// says reports whether f carries person i's voice.
func (f e2eFrame) says(i int) bool { return e2eGoertzel(f.pcm, tilesHz(i)) >= tilesAmp/2 }

// hears reports whether person i's voice came from identity for the last 300 ms.
func (r *e2eEar) hears(identity string, i int) bool {
	fs := r.frames(identity, time.Now().Add(-300*time.Millisecond))
	n := 0
	for _, f := range fs {
		if f.says(i) {
			n++
		}
	}
	return n >= 10 && n*10 >= len(fs)*9
}

// tilesRun is one group call of TestE2ETiles.
type tilesRun struct {
	e        *e2eEnv
	x        *e2eHub
	start    time.Time
	accepted time.Time
	leg      *e2eLeg
	bob      *e2eEar
	people   []*e2ePerson
}

func (e *e2eEnv) ghostID(i int) string { return string(e.tilesGhost(i)) + ":" + string(GhostDevice) }
func (e *e2eEnv) botIdentity() string  { return string(e.botID) + ":" + string(BotDevice) }

// tilesCall starts a call to n people of G, who all connect at once at the accept.
func (e *e2eEnv) tilesCall(t *testing.T, x *e2eHub, n int) *tilesRun {
	t.Helper()
	g := e.rooms["G"]
	targets := make([]types.JID, n)
	for i := range targets {
		targets[i] = tilesPerson(i)
	}
	x.sess.mu.Lock()
	x.sess.groups = map[types.JID][]types.JID{g.Peer: targets}
	x.sess.voice = tilesVoice
	x.sess.mu.Unlock()
	r := &tilesRun{e: e, x: x, start: time.Now()}
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil); got != replyGroupRing {
		t.Fatalf("CallCommand = %q", got)
	}
	e.waitRing(t, r.start)
	r.bob = e.attend(t, e.human, g.ID, "E2ERAW", e2eHumanHz)
	r.leg = x.sess.dialled(t, 20*time.Second)
	r.people = r.leg.people.all
	e2eWaitFor(t, "the bot's track", 15*time.Second, func() bool { return len(r.bob.frames(e.botIdentity(), r.start)) > 0 })
	r.accepted = time.Now()
	r.leg.accept()
	return r
}

// onTile and onBot wait until bob hears person i there, and return how long it took.
func (r *tilesRun) onTile(t *testing.T, i int, timeout time.Duration) {
	r.on(t, r.e.ghostID(i), i, timeout)
}
func (r *tilesRun) onBot(t *testing.T, i int, timeout time.Duration) {
	r.on(t, r.e.botIdentity(), i, timeout)
}

func (r *tilesRun) on(t *testing.T, identity string, i int, timeout time.Duration) {
	t.Helper()
	e2eWaitFor(t, fmt.Sprintf("person %d on %s", i, identity), timeout, func() bool { return r.bob.hears(identity, i) })
}

// clean checks d of what bob hears from now on: each of people's ghosts carries that person's
// voice alone, and the bot's track exactly the voices of bots, which is silence for none.
func (r *tilesRun) clean(t *testing.T, d time.Duration, people, bots []int) {
	t.Helper()
	from := time.Now()
	time.Sleep(d)
	check := func(identity string, want ...int) {
		t.Helper()
		var pcm []float32
		for _, f := range r.bob.frames(identity, from) {
			pcm = append(pcm, f.pcm...)
		}
		secs := len(pcm) / media.SampleRate
		if float64(secs) < d.Seconds()-1.5 {
			t.Errorf("%s: only %d s of audio in %v", identity, secs, d)
		}
		for s := range secs {
			w := pcm[s*media.SampleRate : (s+1)*media.SampleRate]
			for i := range r.people {
				if a := e2eGoertzel(w, tilesHz(i)); slices.Contains(want, i) != (a >= tilesAmp/2) || a < tilesAmp/2 && a > tilesAmp/20 {
					t.Errorf("%s, second %d: person %d's voice at %.4f; it should carry %v", identity, s, i, a, want)
				}
			}
			for _, hz := range []int{e2eHumanHz, e2eSecondHz, e2eRingbackHz} {
				if a := e2eGoertzel(w, hz); a > tilesAmp/20 {
					t.Errorf("%s, second %d: %d Hz at %.4f", identity, s, hz, a)
				}
			}
		}
	}
	for _, i := range people {
		check(r.e.ghostID(i), i)
	}
	check(r.e.botIdentity(), bots...)
}

// gaps are for how long bob heard each of people nowhere while they moved from the bot's
// track to their tile, sorted; negative: both at once.
func (r *tilesRun) gaps(t *testing.T, people []int, since time.Time) []time.Duration {
	t.Helper()
	var out []time.Duration
	for _, i := range people {
		var first, last time.Time
		for _, f := range r.bob.frames(r.e.ghostID(i), since) {
			if f.says(i) {
				first = f.at
				break
			}
		}
		for _, f := range r.bob.frames(r.e.botIdentity(), since) {
			if f.says(i) {
				last = f.at
			}
		}
		if first.IsZero() || last.IsZero() {
			t.Errorf("person %d: on the bot until %v, on the tile from %v", i, last, first)
			continue
		}
		out = append(out, (first.Sub(last) - 20*time.Millisecond).Round(time.Millisecond))
	}
	slices.Sort(out)
	return out
}

// end ends the call by bob's leave and checks what it leaves behind. The far side heard bob
// alone.
func (r *tilesRun) end(t *testing.T, opened, noGhost int) {
	t.Helper()
	r.bob.leave()
	r.x.idle(t, r.e.rooms["G"].ID, 20*time.Second)
	r.e.checkTiles(t, r.start, opened, noGhost)
	others := []int{e2eSecondHz}
	for i := range r.people {
		others = append(others, tilesHz(i))
	}
	e2eTone(t, "what the WhatsApp people hear", e2eTrim(r.leg.recorded(), 2*time.Second, time.Second), e2eHumanHz, others...)
	time.Sleep(e2ePause)
}

func upTo(n int) []int {
	s := make([]int, n)
	for i := range s {
		s[i] = i
	}
	return s
}

// faults lets a test answer the hub's Matrix requests itself.
type faults struct {
	hook atomic.Pointer[func(r *http.Request) (*http.Response, error)] // nil, nil: pass it on
}

func (f *faults) RoundTrip(r *http.Request) (*http.Response, error) {
	if h := f.hook.Load(); h != nil {
		if resp, err := (*h)(r); resp != nil || err != nil {
			return resp, err
		}
	}
	return http.DefaultTransport.RoundTrip(r)
}

func (f *faults) set(h func(r *http.Request) (*http.Response, error)) { f.hook.Store(&h) }

// as is the user r acts as.
func as(r *http.Request) id.UserID { return id.UserID(r.URL.Query().Get("user_id")) }

func (f *faults) client(e *e2eEnv) func(id.UserID) *mautrix.Client {
	return func(user id.UserID) *mautrix.Client {
		cli := e.as.NewMautrixClient(user)
		cli.Client = &http.Client{Transport: f}
		return cli
	}
}

// newTilesEnv is a run with G, whose ghosts are those of 31 people and extra.
func newTilesEnv(t *testing.T, extra ...id.UserID) *e2eEnv {
	get := e2eGetenv(t, "tests/m8b/e2e.sh")
	get("WA_RTC_E2E_LK_URL") // first: the other suites skip here
	e := newE2EEnv(t, get)
	e.second = e2eClient(t, e.hs, get("WA_RTC_E2E_SECOND_TOKEN"))
	e.groupCalls = GroupCalls{Users: []id.UserID{e.human.UserID}, Multi: true}
	e.res.members = map[types.JID]id.UserID{}
	var ghosts []id.UserID
	for i := range tilesMost {
		ghosts = append(ghosts, e.tilesGhost(i))
		e.res.members[tilesPerson(i)] = e.tilesGhost(i)
	}
	e.setupGroup(t, append(ghosts, extra...)...)
	return e
}

func TestE2ETiles(t *testing.T) {
	e := newTilesEnv(t)
	f := &faults{}
	x := e.newHub(t, f.client(e), nil, nil)
	for _, n := range []int{1, 3, 8, tilesMost} {
		t.Run(fmt.Sprintf("%d people: a tile each, the bot silent, WhatsApp hears you alone", n), func(t *testing.T) {
			e.testTiles(t, x, n)
		})
	}
	t.Run("no ghost: heard on the bot; a failed ghost: there until the retry", func(t *testing.T) { e.testTileFails(t, x, f) })
	t.Run("leave and return, also during the close", func(t *testing.T) { e.testTileReturns(t, x, f) })
	t.Run("a killed tile connection", func(t *testing.T) { e.testTileLost(t, x) })
	t.Run("burst: people come and go", func(t *testing.T) { e.testTileBurst(t, x) })
	t.Run("detach with 31 tiles, one of them stuck", func(t *testing.T) { e.testTileStuck(t, x, f) })
	x.h.Detach(x.l.key)
	e.cur.Store(nil)
	t.Run("kill -9 with 31 tiles, sweep, next call", func(t *testing.T) { e.testTilesKilled(t) })
}

// testTiles: n people connect at once. Each gets a tile with their voice alone, the bot falls
// silent, and nobody is heard twice or lost for long meanwhile. With three, alice is in the
// call as well, invited by hand: she hears the tiles, and WhatsApp never hears her.
func (e *e2eEnv) testTiles(t *testing.T, x *e2eHub, n int) {
	r := e.tilesCall(t, x, n)
	var alice *e2eEar
	if n == 3 {
		alice = e.attend(t, e.second, e.rooms["G"].ID, "E2ESECOND", e2eSecondHz)
	}
	for i := range n {
		r.onTile(t, i, 60*time.Second)
	}
	t.Logf("%d people: the last tile is heard %v after the accept", n, time.Since(r.accepted).Round(10*time.Millisecond))
	r.clean(t, 5*time.Second, upTo(n), nil)
	gaps := r.gaps(t, upTo(n), r.accepted)
	if len(gaps) > 0 {
		t.Logf("%d people: heard nowhere during the hand-over: min %v, median %v, max %v", n, gaps[0], gaps[len(gaps)/2], gaps[len(gaps)-1])
		if gaps[len(gaps)-1] > 600*time.Millisecond { // 1.1 s if the voice moves once the tile is bound
			t.Error("a person's speech was lost at the hand-over")
		}
	}
	if alice != nil {
		for i := range n {
			if !alice.hears(e.ghostID(i), i) {
				t.Errorf("alice does not hear person %d", i)
			}
		}
		alice.leave()
	}
	if n == tilesMost {
		for user, m := range e.present(t, e.rooms["G"].ID) {
			if !m.Active && user != e.second.UserID {
				t.Errorf("%s has no membership", user)
			}
		}
	}
	left := time.Now()
	r.end(t, n, 0)
	t.Logf("%d people: the call and its tiles were over %v after bob left", n, (time.Since(left) - e2ePause).Round(10*time.Millisecond))
}

// testTileFails: of three people, the first one's ghost gets no LiveKit token once, the third
// has no ghost in the room. Both are heard on the bot; the first moves to a tile after the
// retry, the third stays and never joins the room.
func (e *e2eEnv) testTileFails(t *testing.T, x *e2eHub, f *faults) {
	outsider := tilesPerson(2)
	e.res.mu.Lock()
	delete(e.res.members, outsider)
	e.res.mu.Unlock()
	defer func() { e.res.mu.Lock(); e.res.members[outsider] = e.tilesGhost(2); e.res.mu.Unlock() }()
	var failed atomic.Int64
	f.set(func(r *http.Request) (*http.Response, error) {
		if as(r) == e.tilesGhost(0) && strings.HasSuffix(r.URL.Path, "/openid/request_token") && failed.CompareAndSwap(0, time.Now().UnixNano()) {
			return &http.Response{StatusCode: http.StatusForbidden, Header: http.Header{"Content-Type": {"application/json"}}, Request: r,
				Body: io.NopCloser(strings.NewReader(`{"errcode":"M_FORBIDDEN","error":"no token for you"}`))}, nil
		}
		return nil, nil
	})
	defer f.hook.Store(nil)
	r := e.tilesCall(t, x, 3)
	r.onTile(t, 1, 15*time.Second)
	if failed.Load() == 0 {
		t.Fatal("no token request of the first ghost's failed")
	}
	if !r.bob.hears(e.botIdentity(), 0) || !r.bob.hears(e.botIdentity(), 2) {
		t.Error("the person whose tile failed, or the one without a ghost, is not on the bot")
	}
	r.onTile(t, 0, 15*time.Second)
	if d := time.Since(time.Unix(0, failed.Load())); d < 2*time.Second {
		t.Errorf("tried again %v after the failure", d)
	}
	r.clean(t, 4*time.Second, []int{0, 1}, []int{2})
	r.end(t, 2, 1)
	if l := e.callOverLine(t, r.start); e2eCount(l["tiles_failed"]) != 1 {
		t.Errorf("call over %v, want tiles_failed 1", l)
	}
}

// memberEvent is the ID of person i's ghost's call.member event, and whether it is a join.
func (r *tilesRun) memberEvent(t *testing.T, i int) (id.EventID, bool) {
	t.Helper()
	evt, err := r.e.human.FullStateEvent(t.Context(), r.e.rooms["G"].ID, rtc.CallMemberEventType,
		rtc.StateKey(r.e.tilesGhost(i), GhostDevice, "10"))
	if err != nil {
		t.Fatal(err)
	}
	return evt.ID, len(evt.Content.Raw) > 0
}

// testTileReturns: a person gone for 2 s keeps their tile (rosters flicker), one gone for
// longer loses it and gets a new one when they return, also when they return while the old one
// is still leaving. The others' tiles stay.
func (e *e2eEnv) testTileReturns(t *testing.T, x *e2eHub, f *faults) {
	r := e.tilesCall(t, x, 3)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	first, _ := r.memberEvent(t, 0)
	other, _ := r.memberEvent(t, 1)
	r.leg.people.exit(r.people[0])
	time.Sleep(2 * time.Second)
	r.leg.people.enter(r.people[0])
	time.Sleep(5 * time.Second)
	if now, _ := r.memberEvent(t, 0); now != first {
		t.Error("a person gone for 2 s got a new membership")
	}
	r.clean(t, 3*time.Second, upTo(3), nil)

	gone := func() bool { _, in := r.memberEvent(t, 0); return !in }
	r.leg.people.exit(r.people[0])
	e2eWaitFor(t, "the tile of who left to go", 15*time.Second, gone)
	r.leg.people.enter(r.people[0])
	r.onTile(t, 0, 15*time.Second)

	// Again, with the leave held back until they have returned.
	left, back := make(chan struct{}), make(chan struct{})
	var once sync.Once
	f.set(func(r *http.Request) (*http.Response, error) {
		if as(r) == e.tilesGhost(0) && r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/send") {
			once.Do(func() { close(left) })
			select {
			case <-back:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return nil, nil
	})
	defer f.hook.Store(nil)
	r.leg.people.exit(r.people[0])
	select {
	case <-left:
	case <-time.After(15 * time.Second):
		t.Fatal("the tile of who left never closed")
	}
	r.leg.people.enter(r.people[0])
	r.onBot(t, 0, 5*time.Second)
	close(back)
	r.onTile(t, 0, 15*time.Second)
	r.clean(t, 4*time.Second, upTo(3), nil)
	if now, _ := r.memberEvent(t, 1); now != other {
		t.Error("another person's tile was touched")
	}
	r.end(t, 5, 0)
}

// livekit is the SFU's admin API and the LiveKit room of G.
func (e *e2eEnv) livekit(t *testing.T) (*lksdk.RoomServiceClient, string) {
	t.Helper()
	get := e2eGetenv(t, "tests/m8b/e2e.sh")
	rs := lksdk.NewRoomServiceClient(strings.Replace(get("WA_RTC_E2E_LK_URL"), "ws", "http", 1), get("WA_RTC_E2E_LK_KEY"),
		get("WA_RTC_E2E_LK_SECRET"))
	rooms, err := rs.ListRooms(t.Context(), &livekit.ListRoomsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	for _, room := range rooms.Rooms {
		ps, err := rs.ListParticipants(t.Context(), &livekit.ListParticipantsRequest{Room: room.Name})
		if err == nil && slices.ContainsFunc(ps.Participants, func(p *livekit.ParticipantInfo) bool { return p.Identity == e.ghostID(0) }) {
			return rs, room.Name
		}
	}
	t.Fatal("no LiveKit room has the first ghost")
	return nil, ""
}

// testTileLost: the SFU throws one tile out. The person is on the bot at once and back on a
// tile after the retry, and nobody else notices.
func (e *e2eEnv) testTileLost(t *testing.T, x *e2eHub) {
	r := e.tilesCall(t, x, 3)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	rs, room := e.livekit(t)
	killed := time.Now()
	if _, err := rs.RemoveParticipant(t.Context(), &livekit.RoomParticipantIdentity{Room: room, Identity: e.ghostID(0)}); err != nil {
		t.Fatal(err)
	}
	r.onBot(t, 0, 5*time.Second)
	for _, fr := range r.bob.frames(e.botIdentity(), killed) {
		if fr.says(0) {
			t.Logf("heard on the bot %v after the kill", fr.at.Sub(killed).Round(time.Millisecond))
			break
		}
	}
	r.onTile(t, 0, 15*time.Second)
	t.Logf("back on a tile %v after the kill", time.Since(killed).Round(10*time.Millisecond))
	r.clean(t, 4*time.Second, upTo(3), nil)
	for _, i := range []int{1, 2} {
		quiet := killed
		for _, fr := range r.bob.frames(e.ghostID(i), killed) {
			if d := fr.at.Sub(quiet); d > 500*time.Millisecond {
				t.Errorf("person %d was not heard for %v", i, d)
			}
			quiet = fr.at
		}
	}
	r.end(t, 4, 0)
	if l := e.callOverLine(t, r.start); e2eCount(l["tiles_lost"]) != 1 {
		t.Errorf("call over %v, want tiles_lost 1", l)
	}
}

// testTileBurst: for 12 s eight people come and go, each at a pace of their own; then those
// who are there have a tile each and the others none.
func (e *e2eEnv) testTileBurst(t *testing.T, x *e2eHub) {
	r := e.tilesCall(t, x, 8)
	in := make([]bool, 8)
	for i := range in {
		in[i] = true
	}
	for tick, end := 1, time.Now().Add(12*time.Second); time.Now().Before(end); tick++ {
		for i, who := range r.people {
			if tick%(i+2) != 0 {
				continue
			}
			if in[i] = !in[i]; in[i] {
				r.leg.people.enter(who)
			} else {
				r.leg.people.exit(who)
			}
		}
		time.Sleep(700 * time.Millisecond)
	}
	var there []int
	for i := range in {
		if want := i < 5; want != in[i] {
			if want {
				r.leg.people.enter(r.people[i])
			} else {
				r.leg.people.exit(r.people[i])
			}
		}
		if i < 5 {
			there = append(there, i)
		}
	}
	for _, i := range there {
		r.onTile(t, i, 30*time.Second)
	}
	e2eWaitFor(t, "the tiles of who left to go", 15*time.Second, func() bool {
		n := 0
		for user, m := range e.present(t, e.rooms["G"].ID) {
			if m.Active && strings.HasPrefix(user.Localpart(), "whatsapp_") {
				n++
			}
		}
		return n == len(there)
	})
	r.clean(t, 4*time.Second, there, nil)
	r.bob.leave()
	x.idle(t, e.rooms["G"].ID, 20*time.Second)
	l := e.callOverLine(t, r.start)
	e.checkTiles(t, r.start, e2eCount(l["tiles_opened"]), 0)
	t.Logf("call over: tiles_opened %v, tiles_failed %v", l["tiles_opened"], l["tiles_failed"])
	if e2eCount(l["tiles_failed"]) != 0 {
		t.Error("a tile failed")
	}
	time.Sleep(e2ePause)
}

// active are the users in G's call.
func (e *e2eEnv) active(t *testing.T) []id.UserID {
	t.Helper()
	var out []id.UserID
	for user, m := range e.present(t, e.rooms["G"].ID) {
		if m.Active {
			out = append(out, user)
		}
	}
	return out
}

// testTileStuck: the bridge shuts down (Detach) in a call with 31 tiles, one of which gets no
// answer from the homeserver any more. Detach keeps its 3 s, by when the bot and the 30 others
// have left; the stuck one follows once it is answered.
func (e *e2eEnv) testTileStuck(t *testing.T, x *e2eHub, f *faults) {
	r := e.tilesCall(t, x, tilesMost)
	for i := range tilesMost {
		r.onTile(t, i, 60*time.Second)
	}
	stuck, release := e.tilesGhost(7), make(chan struct{})
	f.set(func(r *http.Request) (*http.Response, error) {
		if as(r) == stuck {
			select {
			case <-release:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
		}
		return nil, nil
	})
	defer f.hook.Store(nil)
	start := time.Now()
	x.h.Detach(x.l.key)
	took := time.Since(start)
	got := e.active(t)
	t.Logf("Detach returned after %v; still in the call: %d", took.Round(time.Millisecond), len(got))
	if took > DetachTimeout+500*time.Millisecond {
		t.Errorf("Detach took %v", took)
	}
	got = slices.DeleteFunc(got, func(u id.UserID) bool { return u == e.human.UserID })
	if !slices.Equal(got, []id.UserID{stuck}) {
		t.Errorf("still in the call: %v, want only the stuck ghost", got)
	}
	close(release)
	e2eWaitFor(t, "the stuck ghost to leave", 10*time.Second, func() bool { return !slices.Contains(e.active(t), stuck) })
	r.bob.leave()
	x.idle(t, e.rooms["G"].ID, 15*time.Second)
	e.checkTiles(t, r.start, tilesMost, 0)
	x.reattach(t)
	time.Sleep(e2ePause)
}

// fileKV is a KV in a JSON file, which outlives a killed process.
type fileKV struct {
	path string
	mu   sync.Mutex
}

func (k *fileKV) load() (map[string]string, error) {
	m := map[string]string{}
	raw, err := os.ReadFile(k.path)
	if errors.Is(err, os.ErrNotExist) {
		return m, nil
	} else if err != nil {
		return nil, err
	}
	return m, json.Unmarshal(raw, &m)
}

func (k *fileKV) change(f func(map[string]string)) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	m, err := k.load()
	if err != nil {
		return err
	}
	f(m)
	raw, _ := json.Marshal(m)
	if err := os.WriteFile(k.path+".new", raw, 0o600); err != nil {
		return err
	}
	return os.Rename(k.path+".new", k.path)
}

func (k *fileKV) Get(_ context.Context, key string) (string, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	m, err := k.load()
	return m[key], err
}

func (k *fileKV) Set(_ context.Context, key, value string) error {
	return k.change(func(m map[string]string) { m[key] = value })
}

func (k *fileKV) Delete(_ context.Context, key string) error {
	return k.change(func(m map[string]string) { delete(m, key) })
}

const tilesChildEnv = "WA_RTC_E2E_TILES_CHILD" // set in the process testTilesKilled kills: G as JSON

// TestE2ETilesChild is the bridge process testTilesKilled kills: a hub that calls G's 31 people
// and stays in the call. Its parent has the appservice and writes it the events.
func TestE2ETilesChild(t *testing.T) {
	raw := os.Getenv(tilesChildEnv)
	if raw == "" {
		t.Skip("only as testTilesKilled's child")
	}
	var g Room
	if err := json.Unmarshal([]byte(raw), &g); err != nil {
		t.Fatal(err)
	}
	e := newE2EClients(t, e2eGetenv(t, "tests/m8b/e2e.sh"))
	e.newAppservice(t)
	e.groupCalls = GroupCalls{Users: []id.UserID{e.human.UserID}, Multi: true}
	e.res.rooms[g.ID], e.res.members = g, map[types.JID]id.UserID{}
	x := e.newHub(t, e.as.NewMautrixClient, nil, &fileKV{path: filepath.Join(e.workdir, "killed-kv.json")})
	var targets []types.JID
	for i := range tilesMost {
		targets = append(targets, tilesPerson(i))
		e.res.members[tilesPerson(i)] = e.tilesGhost(i)
	}
	x.sess.groups, x.sess.voice = map[types.JID][]types.JID{g.Peer: targets}, tilesVoice
	go func() {
		in := bufio.NewScanner(os.Stdin)
		in.Buffer(nil, 1<<20)
		for in.Scan() {
			var evt event.Event
			if err := json.Unmarshal(in.Bytes(), &evt); err != nil {
				panic(err)
			}
			x.h.OnEvent(context.Background(), &evt)
		}
	}()
	if got := x.h.CallCommand(t.Context(), g.ID, e.human.UserID, nil); got != replyGroupRing {
		t.Fatalf("CallCommand = %q", got)
	}
	x.sess.dialled(t, 60*time.Second).accept()
	time.Sleep(5 * time.Minute) // until the kill
}

// testTilesKilled: a bridge process with 31 tiles is killed (kill -9). The next one's sweep
// clears all 32 memberships before their delayed leaves would, and the next call works, on the
// same state keys and LiveKit identities.
func (e *e2eEnv) testTilesKilled(t *testing.T) {
	g := e.rooms["G"]
	kv := &fileKV{path: filepath.Join(e.workdir, "killed-kv.json")}
	_ = os.Remove(kv.path)
	logf, err := os.Create(filepath.Join(e.workdir, "killed.log"))
	if err != nil {
		t.Fatal(err)
	}
	defer logf.Close()
	raw, _ := json.Marshal(g)
	cmd := exec.Command(os.Args[0], "-test.run", "^TestE2ETilesChild$", "-test.v")
	cmd.Env = append(os.Environ(), tilesChildEnv+"="+string(raw))
	cmd.Stdout, cmd.Stderr = logf, logf
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()
	forward := func(evt *event.Event) {
		line, _ := json.Marshal(evt)
		_, _ = in.Write(append(line, '\n'))
	}
	e.forward.Store(&forward)
	e.waitRing(t, start)
	bob := e.attend(t, e.human, g.ID, "E2ERAW", e2eHumanHz)
	for i := range tilesMost {
		e2eWaitFor(t, fmt.Sprintf("person %d's tile", i), 60*time.Second, func() bool { return bob.hears(e.ghostID(i), i) })
	}
	time.Sleep(5 * time.Second) // each delayed leave restarted once more
	e.forward.Store(nil)
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	killed := time.Now()
	if n := len(e.active(t)); n != tilesMost+2 {
		t.Fatalf("%d in the call right after the kill, want 31 ghosts, the bot and bob", n)
	}
	e.kv.m, err = kv.load()
	if err != nil {
		t.Fatal(err)
	}
	if n := len(e.kv.markers(t)); n != tilesMost+1 {
		t.Fatalf("%d markers after the kill, want 32", n)
	}
	restart := time.Now()
	x := e.newHub(t, e.as.NewMautrixClient, nil, nil) // waits for the sweep
	took := time.Since(restart)
	left := e.active(t)
	t.Logf("the sweep of 32 memberships took %v and was over %v after the kill", took.Round(time.Millisecond),
		time.Since(killed).Round(time.Millisecond))
	if since := time.Since(killed); since > rtc.DelayedLeave-2*rtc.RestartEvery {
		t.Errorf("%v after the kill the delayed leaves may have done the sweep's work", since)
	}
	if !slices.Equal(left, []id.UserID{e.human.UserID}) {
		t.Errorf("in the call after the sweep: %v, want bob alone", left)
	}
	if ms := e.kv.markers(t); len(ms) != 0 {
		t.Errorf("%d markers after the sweep", len(ms))
	}
	bob.leave()
	time.Sleep(e2ePause)
	r := e.tilesCall(t, x, 3)
	for i := range 3 {
		r.onTile(t, i, 20*time.Second)
	}
	r.clean(t, 5*time.Second, upTo(3), nil)
	r.end(t, 3, 0)
	x.h.Detach(x.l.key)
}

// TestE2ETilesBigRoom measures a call with 31 people in a room with WA_RTC_E2E_BIGROOM more
// members: every tile's join reads the room's whole state.
func TestE2ETilesBigRoom(t *testing.T) {
	n, err := strconv.Atoi(os.Getenv("WA_RTC_E2E_BIGROOM"))
	if err != nil {
		t.Skip("WA_RTC_E2E_BIGROOM not set (tests/m8b/e2e.sh)")
	}
	e := newTilesEnv(t)
	g := e.rooms["G"]
	bots := e.as.NewMautrixClient(e.botID)
	rule := func(rule string) {
		if _, err := bots.SendStateEvent(t.Context(), g.ID, event.StateJoinRules, "", map[string]any{"join_rule": rule}); err != nil {
			t.Fatal(err)
		}
	}
	rule("public")
	start := time.Now()
	next := make(chan int)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for i := range next {
				ghost := id.NewUserID(fmt.Sprintf("whatsapp_e2ebulk%d", i), e.botID.Homeserver())
				if err := e.as.Intent(ghost).EnsureRegistered(t.Context()); err != nil {
					t.Error(err)
				} else if _, err := e.as.NewMautrixClient(ghost).JoinRoomByID(t.Context(), g.ID); err != nil {
					t.Error(err)
				}
			}
		})
	}
	for i := range n {
		next <- i
	}
	close(next)
	wg.Wait()
	rule("invite")
	t.Logf("%d more members joined in %v", n, time.Since(start).Round(time.Second))
	start = time.Now()
	if _, err := bots.State(t.Context(), g.ID); err != nil {
		t.Fatal(err)
	}
	t.Logf("one read of the room's state takes %v", time.Since(start).Round(time.Millisecond))
	x := e.newHub(t, e.as.NewMautrixClient, nil, nil)
	e.testTiles(t, x, tilesMost)
	x.h.Detach(x.l.key)
}
