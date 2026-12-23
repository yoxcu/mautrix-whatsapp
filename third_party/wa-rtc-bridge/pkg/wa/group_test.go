package wa

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/types"

	"wa-rtc-bridge/pkg/logid"
)

// fakeDialer is meowcaller's client for DialGroup's dispatch: it records each call and
// fails it with errText (a fake meowcaller error that names a number, a LID and a group
// raw), wrapping errDial; a group call outside meowcaller's bound fails as meowcaller's
// does.
type fakeDialer struct {
	calls   []string
	targets []types.JID
}

var errDial = errors.New("dial refused")

// errTooSmall and errTooLarge stand for meowcaller's own refusals of a group call to fewer
// than two or more than MaxGroupCallTargets targets (unexported there).
var (
	errTooSmall = errors.New("meowcaller: group call requires at least two distinct remote targets")
	errTooLarge = errors.New("meowcaller: group call supports at most 31 remote targets")
)

const errText = "usync " + "4917312345678" + ", peer 123456789012345:3@lid, group " + "4917312345678-1600000000@g.us"

func (d *fakeDialer) CallWithOptions(_ context.Context, target string, opts meowcaller.CallOptions) (*meowcaller.Call, error) {
	d.calls = append(d.calls, fmt.Sprintf("1:1 %s video=%v", target, opts.Video))
	return nil, fmt.Errorf("meowcaller: %s: %w", errText, errDial)
}

func (d *fakeDialer) GroupCallWithOptions(_ context.Context, targets []string, opts meowcaller.GroupCallOptions) (*meowcaller.Call, error) {
	d.calls = append(d.calls, fmt.Sprintf("group %d %s video=%v", len(targets), opts.GroupJID, opts.Video))
	switch {
	case len(targets) < 2:
		return nil, errTooSmall
	case len(targets) > meowcaller.MaxGroupCallTargets:
		return nil, errTooLarge
	}
	return nil, fmt.Errorf("meowcaller: %s: %w", errText, errDial)
}

func (d *fakeDialer) GroupCallTargets(_ context.Context, groupID string) ([]types.JID, error) {
	d.calls = append(d.calls, "targets "+groupID)
	if d.targets == nil {
		return nil, fmt.Errorf("meowcaller: get group info: %s: %w", errText, errDial)
	}
	return d.targets, nil
}

// lids is n member LIDs.
func lids(n int) []types.JID {
	out := make([]types.JID, n)
	for i := range out {
		out[i] = types.NewJID(fmt.Sprintf("1000000000%05d", i), types.HiddenUserServer)
	}
	return out
}

// DialGroup by size (m8-plan D51): one target is a 1:1 voice call to it, 2 and 31 one
// group voice call bound to the group, 0 and 32 meowcaller's bound errors; every error
// masked, errors.Is through it.
func TestDialGroupDispatch(t *testing.T) {
	for _, c := range []struct {
		n    int
		call string
		is   error
	}{
		{0, "group 0 " + oldGroup.String() + " video=false", errTooSmall},
		{1, "1:1 " + lids(1)[0].String() + " video=false", errDial},
		{2, "group 2 " + oldGroup.String() + " video=false", errDial},
		{31, "group 31 " + oldGroup.String() + " video=false", errDial},
		{32, "group 32 " + oldGroup.String() + " video=false", errTooLarge},
	} {
		d := &fakeDialer{}
		s := &Session{dial: d}
		leg, err := s.DialGroup(context.Background(), oldGroup, lids(c.n), zerolog.Nop())
		if leg != nil || !errors.Is(err, c.is) || !slices.Equal(d.calls, []string{c.call}) {
			t.Errorf("%d targets: leg %v, err %v, calls %q; want %q and %v", c.n, leg, err, d.calls, c.call, c.is)
			continue
		}
		if IsGroupCall(lids(c.n)) != strings.HasPrefix(c.call, "group ") {
			t.Errorf("%d targets: IsGroupCall %v disagrees with the dial", c.n, IsGroupCall(lids(c.n)))
		}
		var masked maskedError
		if !errors.As(err, &masked) {
			t.Errorf("%d targets: %v is not masked", c.n, err)
		}
		noLeak(t, []byte(err.Error()))
	}
}

// The masking error (D56): Error names no number or group ID, keeps LIDs, and names a
// group as LogJID does; the original is reachable.
func TestMaskedError(t *testing.T) {
	d := &fakeDialer{}
	s := &Session{dial: d}
	_, err := s.Dial(context.Background(), memberLID, false, zerolog.Nop())
	want := "place call: meowcaller: usync pn-" + logid.Hash(memberPN.User) + ", peer 123456789012345:3@lid, group pn-" +
		logid.Hash(memberPN.User) + "-pn-" + logid.Hash("1600000000") + "@g.us: dial refused"
	if err == nil || err.Error() != want {
		t.Fatalf("Dial: %v\nwant %s", err, want)
	}
	if !errors.Is(err, errDial) || !strings.Contains(errors.Unwrap(err).Error(), memberPN.User) {
		t.Errorf("the original is lost: %v", errors.Unwrap(err))
	}
	if got := d.calls; !slices.Equal(got, []string{"1:1 " + memberLID.String() + " video=false"}) {
		t.Errorf("calls %q", got)
	}
	if _, err := s.GroupCallTargets(context.Background(), newGroup); !errors.Is(err, errDial) ||
		!strings.HasPrefix(err.Error(), "read the group's members: meowcaller: get group info: usync pn-") {
		t.Errorf("GroupCallTargets: %v", err)
	} else {
		noLeak(t, []byte(err.Error()))
	}
	d.targets = lids(2)
	if got, err := s.GroupCallTargets(context.Background(), newGroup); err != nil || !slices.Equal(got, d.targets) ||
		d.calls[len(d.calls)-1] != "targets "+newGroup.String() {
		t.Errorf("GroupCallTargets = %v, %v (calls %q)", got, err, d.calls)
	}
}

// MaskText keeps what LogJID writes (so a formatted meowcaller error reads as its log
// lines, and masking twice changes nothing) and masks what it would.
func TestMaskText(t *testing.T) {
	f := newFixture(t, nil)
	ctx := context.Background()
	hashy := "pn-12345678@s.whatsapp.net" // a pseudonym whose hash is all digits
	for _, c := range []struct{ in, want string }{
		{memberLID.String(), memberLID.String()},
		{"123456789012345:3@lid", "123456789012345:3@lid"},
		{"123456789012345:99@hosted.lid", "123456789012345:99@hosted.lid"},
		{"C1234567890ABCDEF@call", "C1234567890ABCDEF@call"},
		{hashy, hashy},
		{"to " + memberPN.String(), "to pn-" + logid.Hash(memberPN.User) + "@s.whatsapp.net"},
		{"to " + oldGroup.String(), "to " + f.sess.LogJID(ctx, oldGroup)},
		{"to " + newGroup.String(), "to " + f.sess.LogJID(ctx, newGroup)},
		{"+" + memberPN.User, "+pn-" + logid.Hash(memberPN.User)},
		{"server:463", "server:463"},
	} {
		if got := MaskText(c.in); got != c.want {
			t.Errorf("MaskText(%q) = %q, want %q", c.in, got, c.want)
		}
		if got := MaskText(c.want); got != c.want {
			t.Errorf("MaskText(%q) = %q: not a fixed point", c.want, got)
		}
	}
	if MaskError(nil) != nil {
		t.Error("MaskError(nil) is not nil")
	}
}

// Attach hands meowcaller LogJID: its own lines and errors name a phone-number device by
// pseudonym (D56); the masking error then has nothing left to mask.
func TestMeowcallerNamesByLogJID(t *testing.T) {
	f := newFixture(t, nil)
	f.receive(f.offer(t, "C1", time.Now(), nil))
	f.receive(stanza("reject", "C1", types.NewADJID(memberPN.User, 0, 2), nil)) // from a phone-number device
	want := "pn-" + logid.Hash(memberPN.User) + ":2@s.whatsapp.net"
	if !hasLine(f.lines(t, "peer rejected call"), zerolog.InfoLevel, map[string]string{"from": want}) {
		t.Errorf("meowcaller's reject line without %s in:\n%s", want, f.logs)
	}
	_, err := f.sess.Dial(context.Background(), memberPN, false, zerolog.Nop()) // no LID known: usync, offline
	if err == nil || !errors.Is(err, whatsmeow.ErrNotConnected) {
		t.Fatalf("Dial offline: %v", err)
	}
	if inner := errors.Unwrap(err).Error(); inner != err.Error() || !strings.Contains(inner, "pn-"+logid.Hash(memberPN.User)) {
		t.Errorf("meowcaller's error %q, masked %q", inner, err)
	}
	noLeak(t, f.logs.Bytes())
	noLeak(t, []byte(err.Error()))
}

// infoLine reports whether one of lines is at Info with fields (nil: absent); a Leg's
// lines have no call ID of the fixture's.
func infoLine(lines []map[string]any, fields map[string]any) bool {
	for _, l := range lines {
		ok := l["level"] == zerolog.InfoLevel.String()
		for k, v := range fields {
			ok = ok && l[k] == v
		}
		if ok {
			return true
		}
	}
	return false
}

// groupLeg is a Leg on the fake call as DialGroup wires a group call.
func groupLeg(t *testing.T, logs *syncBuffer) *Leg {
	l, _ := newFakeCallLeg(&fakeCall{}, zerolog.New(logs))
	l.setGroup(testLID)
	l.receive()
	t.Cleanup(func() { l.finish("test over") })
	return l
}

// participant is a roster entry in state with one device per pid (-1: none).
func participant(jid, pn types.JID, state string, pids ...int) meowcaller.GroupCallParticipant {
	p := meowcaller.GroupCallParticipant{JID: jid, PN: pn, State: state}
	for i, pid := range pids {
		d := meowcaller.GroupCallDevice{JID: types.JID{User: jid.User, Device: uint16(i + 1), Server: jid.Server}}
		if pid >= 0 {
			d.PID, d.HasPID = uint32(pid), true
		}
		p.Devices = append(p.Devices, d)
	}
	return p
}

func accepted(l *Leg) bool {
	select {
	case <-l.Accepted():
		return true
	default:
		return false
	}
}

// A group call's Accepted (D59, R100): meowcaller's seed of outgoing targets, our own
// connected entry and a member connected without a PID close nothing; a member's
// connected PID-bearing device does. The roster lines carry counts only.
func TestGroupLegAcceptedByRoster(t *testing.T) {
	var logs syncBuffer
	l := groupLeg(t, &logs)
	member := memberLID
	us := participant(ownLID.ToNonAD(), ownJID.ToNonAD(), "connected", 0)
	us.Self = true // meowcaller's mark of our own entry
	steps := []struct {
		st     meowcaller.GroupCallState
		states string
		conn   int
	}{
		{meowcaller.GroupCallState{Participants: []meowcaller.GroupCallParticipant{
			{JID: member, State: "outgoing"}, {JID: peerLID, State: "outgoing"}}}, "outgoing:2", 0},
		{meowcaller.GroupCallState{TransactionID: 4, Participants: []meowcaller.GroupCallParticipant{us,
			participant(member, memberPN, "invited", 1), participant(peerLID, peerPN, "invited")}}, "invited:2", 0},
		{meowcaller.GroupCallState{TransactionID: 5, Participants: []meowcaller.GroupCallParticipant{us,
			participant(member, memberPN, "connected", -1), participant(peerLID, peerPN, "invited")}}, "connected:1,invited:1", 0},
	}
	for i, s := range steps {
		l.groupState(s.st)
		if r := l.Roster(); accepted(l) || r.States != s.states || r.Connected != s.conn || r.Snapshots != i+1 {
			t.Fatalf("step %d: accepted %v, roster %+v", i, accepted(l), r)
		}
	}
	l.groupState(meowcaller.GroupCallState{TransactionID: 6, Participants: []meowcaller.GroupCallParticipant{us,
		participant(member, memberPN, "connected", 1, 2), participant(peerLID, peerPN, "rejected")}})
	if !accepted(l) || l.AcceptedBy() != AcceptedByRoster {
		t.Fatalf("a connected member: accepted %v by %q", accepted(l), l.AcceptedBy())
	}
	if r := l.Roster(); r != (Roster{Snapshots: 4, Transaction: 6, States: "connected:1,rejected:1", Connected: 2,
		MaxConnected: 2}) {
		t.Errorf("roster %+v", r)
	}
	l.mediaReady(time.Now()) // later signs change nothing
	l.markAccepted()
	if l.AcceptedBy() != AcceptedByRoster {
		t.Errorf("AcceptedBy %q after media and an accept", l.AcceptedBy())
	}
	f := &fixture{logs: &logs}
	if !infoLine(f.lines(t, "whatsapp group roster"), map[string]any{"states": "connected:1,rejected:1", "connected_devices": 2.0}) ||
		!infoLine(f.lines(t, "whatsapp peer accepted the call"), map[string]any{"by": AcceptedByRoster}) {
		t.Errorf("lines:\n%s", &logs)
	}
	if n := len(f.lines(t, "the contact added someone: the WhatsApp call is now a group call")); n != 0 {
		t.Errorf("%d escalation lines in a group call", n)
	}
	noLeak(t, logs.Bytes())
}

// A group call's Accepted also closes on its media (OnReady) or an <accept>, whichever
// comes first; a 1:1 call's only on the accept, and its accept line is unchanged.
func TestGroupLegAcceptedByMediaOrAccept(t *testing.T) {
	var logs syncBuffer
	l := groupLeg(t, &logs)
	l.mediaReady(time.Now())
	if !accepted(l) || l.AcceptedBy() != AcceptedByMedia {
		t.Errorf("media: accepted %v by %q", accepted(l), l.AcceptedBy())
	}
	l = groupLeg(t, &logs)
	l.markAccepted()
	if !accepted(l) || l.AcceptedBy() != AcceptedByAccept {
		t.Errorf("accept: accepted %v by %q", accepted(l), l.AcceptedBy())
	}

	logs.Reset()
	one, _ := newFakeCallLeg(&fakeCall{}, zerolog.New(&logs))
	one.mediaReady(time.Now())
	if accepted(one) {
		t.Fatal("a 1:1 call's media closed Accepted")
	}
	one.markAccepted()
	if !accepted(one) || one.AcceptedBy() != AcceptedByAccept {
		t.Errorf("1:1 accept: accepted %v by %q", accepted(one), one.AcceptedBy())
	}
	f := &fixture{logs: &logs}
	if l := f.lines(t, "whatsapp peer accepted the call"); len(l) != 1 || l[0]["by"] != nil {
		t.Errorf("1:1 accept line %v", l)
	}
}

// A 1:1 video call the contact turns into a group call (D59): one Info line at its first
// roster, then no video either way. The peer's frames stop at the sink after its camera
// off, also for a sink set later; our camera gets a 6 (RefuseVideo alone sends nothing
// mid-call, the first case shows) and no frame more. Audio is not touched.
func TestEscalationVideoOff(t *testing.T) {
	// RefuseVideo mid-call: no stanza, our camera stays announced on.
	st := newSendTest(t, true)
	st.open()
	st.frames(2)
	st.l.RefuseVideo()
	st.settle()
	if got := st.stanzas(); len(got) != 0 {
		t.Fatalf("RefuseVideo mid-call sent %v", got)
	}

	st = newSendTest(t, true)
	sink := &videoSink{}
	st.l.SendVideoTo(sink)
	st.open()
	st.frames(2) // our camera, handed: I P
	aus := mainClip(t)
	peer := func(i int) {
		st.l.videoFrame(st.clk.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: aus[i], Orientation: -1})
	}
	peer(0)
	st.l.groupState(meowcaller.GroupCallState{TransactionID: 2, Participants: []meowcaller.GroupCallParticipant{
		participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")}})
	st.settle()
	peer(1)
	st.l.videoState(meowcaller.VideoState{Active: true, Raw: 1})
	later := &videoSink{}
	st.l.SendVideoTo(later)
	peer(2)
	st.frames(3)
	st.l.groupState(meowcaller.GroupCallState{TransactionID: 3}) // a second roster: no second line
	st.settle()

	if got, want := sink.got(), []string{"key frame", "off"}; !slices.Equal(got, want) {
		t.Errorf("the peer's sink got %v, want %v", got, want)
	}
	if got := later.got(); len(got) != 0 {
		t.Errorf("a sink set after the escalation got %v", got)
	}
	if got, want := st.stanzas(), []string{"stop video"}; !slices.Equal(got, want) {
		t.Errorf("our stanzas %v, want %v", got, want)
	}
	if got := st.keys(0); got != "IP" {
		t.Errorf("packetized %s, want IP", got)
	}
	if tx := st.tx(); tx.DroppedVoice != 3 || tx.CameraOff != 1 {
		t.Errorf("tx %+v", tx)
	}
	f := &fixture{logs: st.logs}
	if n := len(f.lines(t, "the contact added someone: the WhatsApp call is now a group call")); n != 1 {
		t.Errorf("%d escalation lines:\n%s", n, st.logs)
	}
	if !infoLine(f.lines(t, "whatsapp group roster"), map[string]any{"states": "connected:1,invited:1", "connected_devices": nil}) {
		t.Errorf("no roster line:\n%s", st.logs)
	}
	if r := st.l.Roster(); r.Snapshots != 2 || r.Connected != 0 {
		t.Errorf("roster %+v", r)
	}
	if isDone(st.l) || accepted(st.l) {
		t.Error("the escalation ended or accepted the call")
	}
	noLeak(t, st.logs.Bytes())

	// A voice call: the line, no stanza.
	st = newSendTest(t, false)
	st.open()
	st.l.groupState(meowcaller.GroupCallState{TransactionID: 2, Participants: []meowcaller.GroupCallParticipant{
		participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")}})
	st.settle()
	if got := st.stanzas(); len(got) != 0 {
		t.Errorf("voice call: stanzas %v", got)
	}
	if n := len((&fixture{logs: st.logs}).lines(t, "the contact added someone: the WhatsApp call is now a group call")); n != 1 {
		t.Errorf("voice call: %d escalation lines", n)
	}
}

// A 1:1 call's roster that names only the contact (and us) is no escalation (D59): it is
// logged, video goes on both ways; the first roster with a second member escalates.
func TestEscalationNeedsASecondMember(t *testing.T) {
	st := newSendTest(t, true)
	sink := &videoSink{}
	st.l.SendVideoTo(sink)
	st.open()
	st.frames(2)
	us := participant(ownLID.ToNonAD(), ownJID.ToNonAD(), "connected", 0)
	us.Self = true
	aus := mainClip(t)
	for i, roster := range [][]meowcaller.GroupCallParticipant{nil, {participant(peerLID, peerPN, "connected", 1)},
		{us, participant(peerLID, peerPN, "connected", 1)}} {
		st.l.groupState(meowcaller.GroupCallState{TransactionID: uint32(i + 2), Participants: roster})
		st.l.videoFrame(st.clk.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: aus[i], Orientation: -1})
	}
	st.settle()
	f := &fixture{logs: st.logs}
	escalations := func() int { return len(f.lines(t, "the contact added someone: the WhatsApp call is now a group call")) }
	if n := escalations(); n != 0 || len(st.stanzas()) != 0 || len(sink.got()) != 3 {
		t.Fatalf("the contact alone: %d escalation lines, stanzas %v, sink %v", n, st.stanzas(), sink.got())
	}
	if n := len(f.lines(t, "whatsapp group roster")); n != 3 {
		t.Errorf("%d roster lines, want 3", n)
	}
	st.l.groupState(meowcaller.GroupCallState{TransactionID: 5, Participants: []meowcaller.GroupCallParticipant{us,
		participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")}})
	st.settle()
	if n := escalations(); n != 1 || !slices.Equal(st.stanzas(), []string{"stop video"}) || sink.got()[len(sink.got())-1] != "off" {
		t.Errorf("a second member: %d escalation lines, stanzas %v, sink %v", n, st.stanzas(), sink.got())
	}
	if r := st.l.Roster(); r.Snapshots != 4 || r.States != "connected:1,invited:1" {
		t.Errorf("roster %+v", r)
	}
	noLeak(t, st.logs.Bytes())
}

// The core's watchdog limits (D58): a 1:1 call, also one whose roster names only the
// contact, leaves them to the core; from the roster that names a second member on, also
// once that member left, and for a group call we placed they are the group values.
func TestSilenceLimits(t *testing.T) {
	limits := func(what string, l *Leg, warn, noMedia time.Duration) {
		t.Helper()
		if w, n := l.SilenceLimits(); w != warn || n != noMedia {
			t.Errorf("%s: %s, %s, want %s, %s", what, w, n, warn, noMedia)
		}
	}
	roster := func(p ...meowcaller.GroupCallParticipant) meowcaller.GroupCallState {
		return meowcaller.GroupCallState{Participants: p}
	}
	contact, third := participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")

	l, _ := newFakeCallLeg(&fakeCall{}, zerolog.Nop())
	limits("1:1 call", l, 0, 0)
	l.groupState(roster(contact))
	limits("the contact alone", l, 0, 0)
	l.groupState(roster(contact, third))
	limits("a second member", l, GroupSilenceWarn, GroupNoMediaTimeout)
	l.groupState(roster(contact))
	limits("the second member left", l, GroupSilenceWarn, GroupNoMediaTimeout)

	var logs syncBuffer
	limits("group call", groupLeg(t, &logs), GroupSilenceWarn, GroupNoMediaTimeout)
}

// After the escalation the call never gets our 0 (m8-plan D59: it would turn the
// members' call to voice [I]): an escalation while a video call rings gets our 6 at the
// open instead of nothing or a 0, also when the call was refused (VideoNone); a
// member's switch to video is not accepted, and a member's 4 (meowcaller's 1) gets our
// 6, not a 0.
func TestEscalationNeverMutes(t *testing.T) {
	escalate := func(st *sendTest) {
		st.l.groupState(meowcaller.GroupCallState{TransactionID: 2, Participants: []meowcaller.GroupCallParticipant{
			participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")}})
		st.settle()
	}
	for _, refused := range []bool{false, true} {
		st := newSendTest(t, true)
		if refused {
			st.l.RefuseVideo()
		}
		escalate(st) // while it rings
		if got := st.stanzas(); len(got) != 0 {
			t.Errorf("refused %v: the escalation before the open sent %v", refused, got)
		}
		st.open()
		st.frames(2)
		if got, want := st.stanzas(), []string{"stop video"}; !slices.Equal(got, want) {
			t.Errorf("refused %v: at the open %v, want %v", refused, got, want)
		}
	}

	st := newSendTest(t, false)
	st.open()
	escalate(st)
	st.l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11}) // a member's camera switch
	st.settle()
	st.f.peer4()
	st.settle()
	if got, want := st.stanzas(), []string{"their 4: meowcaller's 1", "stop video"}; !slices.Equal(got, want) {
		t.Errorf("after the escalation: %v, want %v", got, want)
	}
	if s, _ := st.l.VideoStats(); s.Upgrades != 0 {
		t.Errorf("upgrades %d", s.Upgrades)
	}

	// A switch the Leg accepted before the escalation: no 0 after its AcceptVideo.
	st = newSendTest(t, false)
	st.open()
	st.l.snd.grouped = true // as if escalated between the queueing and the AcceptVideo
	st.l.sendEvent(func(s *sender) step { return s.accepted(st.clk.Now()) })
	st.settle()
	if got := st.stanzas(); len(got) != 0 {
		t.Errorf("accepted after the escalation: %v", got)
	}
}

// Our camera's switch to video (11) is unanswered when the call turns into a group call:
// it gets our 6, and the phone's late 4 or 1 no longer makes the call video, so no frame
// of ours reaches the members (D59 over D31).
func TestEscalationForgetsOurUpgrade(t *testing.T) {
	for _, c := range []struct {
		raw  int
		want []string
	}{
		{4, []string{"start video", "stop video", "their 4: meowcaller's 1", "stop video"}},
		{1, []string{"start video", "stop video"}},
	} {
		st := newSendTest(t, false)
		st.open()
		st.frames(3)
		st.l.groupState(meowcaller.GroupCallState{TransactionID: 2, Participants: []meowcaller.GroupCallParticipant{
			participant(peerLID, peerPN, "connected", 1), participant(memberLID, memberPN, "invited")}})
		st.settle()
		if c.raw == 4 {
			st.f.peer4()
		} else {
			st.l.videoState(meowcaller.VideoState{Active: true, Raw: c.raw})
		}
		st.settle()
		st.frames(30)
		if got := st.stanzas(); !slices.Equal(got, c.want) {
			t.Errorf("the phone's %d: %v, want %v", c.raw, got, c.want)
		}
		if got := st.keys(0); got != "" || st.l.snd.video {
			t.Errorf("the phone's %d: packetized %q, video %v", c.raw, got, st.l.snd.video)
		}
	}
}

// A group call we placed takes no video from its start (D48, D59, R78's fallback),
// also when the bridge refused video (VideoNone): a member's switch to video is not
// accepted, a member's 4 (meowcaller's 1) gets our 6, never a 0, and the members' frames
// never reach a sink; our own camera's ask for no switch to video (11).
func TestGroupLegNoVideo(t *testing.T) {
	for _, refused := range []bool{false, true} {
		st := newSendTest(t, false)
		st.l.setGroup(testLID)
		if refused {
			st.l.RefuseVideo()
		}
		sink := &videoSink{}
		st.l.SendVideoTo(sink)
		st.open()
		st.frames(2)
		st.l.videoState(meowcaller.VideoState{Upgrade: true, Raw: 11}) // a member's camera switch
		st.settle()
		st.f.peer4()
		st.settle()
		st.l.videoFrame(st.clk.Now(), meowcaller.ParticipantVideoFrame{AccessUnit: mainClip(t)[0], Orientation: -1})
		st.frames(2)
		if got, want := st.stanzas(), []string{"their 4: meowcaller's 1", "stop video"}; !slices.Equal(got, want) {
			t.Errorf("refused %v: %v, want %v (no accept video, no video enabled false)", refused, got, want)
		}
		if got := sink.got(); len(got) != 0 {
			t.Errorf("refused %v: the sink got %v", refused, got)
		}
		if s, _ := st.l.VideoStats(); s.Upgrades != 0 {
			t.Errorf("refused %v: upgrades %d", refused, s.Upgrades)
		}
		if len(st.f.sent()) != 0 {
			t.Errorf("refused %v: our camera's frames packetized: %d", refused, len(st.f.sent()))
		}
		f := &fixture{logs: st.logs}
		if n := len(f.lines(t, "not accepting a switch to video: the call is a group call")); n != 1 {
			t.Errorf("refused %v: %d refusal lines:\n%s", refused, n, st.logs)
		}
	}
}

// The roster's counts come from meowcaller's state, never its numbers: a roster with
// a phone-number member logs no number (the line has none to log).
func TestRosterLineNamesNobody(t *testing.T) {
	var logs syncBuffer
	l := groupLeg(t, &logs)
	l.groupState(meowcaller.GroupCallState{TransactionID: 9, Participants: []meowcaller.GroupCallParticipant{
		participant(memberPN, memberPN, "connected", 3)}})
	noLeak(t, logs.Bytes())
	if !strings.Contains(logs.String(), `"connected_devices":1`) {
		t.Errorf("line %s", &logs)
	}
}

// OnParticipantAudio passes a member's packet on as meowcaller names it, and leaves
// AudioOut as it is.
func TestLegParticipantAudio(t *testing.T) {
	l, f := newFakeLeg()
	defer l.finish("test over")
	if f.onVoice != nil {
		t.Fatal("a Leg nobody asked registers for the members' packets")
	}
	var got []meowcaller.ParticipantAudioFrame
	l.OnParticipantAudio(func(f meowcaller.ParticipantAudioFrame) { got = append(got, f) })
	f.onVoice(meowcaller.ParticipantAudioFrame{Device: memberLID, SequenceNumber: 7, PCM: []float32{0.5}})
	if len(got) != 1 || got[0].Device != memberLID || got[0].SequenceNumber != 7 || len(got[0].PCM) != 1 {
		t.Errorf("got %+v", got)
	}
	if rx, _ := l.Stats(); rx.In != 0 {
		t.Errorf("%d samples in AudioOut", rx.In)
	}
}
