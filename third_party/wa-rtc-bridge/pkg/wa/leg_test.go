package wa

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"

	"wa-rtc-bridge/pkg/media"
)

// The adapters must satisfy meowcaller's contract (design §0): ReadFrame returns
// exactly FrameSamples or nil (= silence), never blocks; WriteFrame takes any length.
var (
	_ meowcaller.AudioSource = (*sourceAdapter)(nil)
	_ meowcaller.AudioSink   = sinkAdapter{}
)

func TestAdaptersThroughRings(t *testing.T) {
	if meowcaller.FrameSamples != 3*media.FrameSamples || meowcaller.SampleRate != media.SampleRate {
		t.Fatalf("meowcaller format changed: %d samples at %d Hz", meowcaller.FrameSamples, meowcaller.SampleRate)
	}
	tx := DefaultRing.new()
	src := &sourceAdapter{src: tx}
	if f, err := src.ReadFrame(); f != nil || err != nil {
		t.Fatalf("empty ring: %v %v", len(f), err)
	}
	frame := make([]float32, media.FrameSamples)
	for i := range 5 { // 100 ms = prefill
		frame[0] = float32(i + 1)
		tx.WritePCM(frame)
	}
	f, err := src.ReadFrame()
	if err != nil || len(f) != meowcaller.FrameSamples {
		t.Fatalf("got %d samples, %v", len(f), err)
	}
	if f[0] != 1 || f[media.FrameSamples] != 2 || f[2*media.FrameSamples] != 3 {
		t.Fatal("frames out of order")
	}
	if f, _ := src.ReadFrame(); f != nil { // 40 ms left < 60 ms
		t.Fatal("expected silence on underrun")
	}
	// Three pulls, two of them silence.
	if st := src.take(); st.Out != 3*meowcaller.FrameSamples || st.Underruns != 2 || st.Fill != 0 {
		t.Fatalf("tx stats %+v", st)
	}
	if st := src.take(); st != (media.RingStats{}) {
		t.Fatalf("tx stats not reset: %+v", st)
	}

	rx := DefaultRing.new()
	sink := sinkAdapter{rx}
	_ = sink.WriteFrame(make([]float32, 1920)) // SplitRed: two frames in one packet
	_ = sink.WriteFrame(make([]float32, 700))  // aligned to a timestamp gap
	if st := rx.Take(); st.In != 2620 || st.Writes != 2 {
		t.Fatalf("rx stats %+v", st)
	}
}

// fakeCall stands in for *meowcaller.Call: like meowcaller it reports the end via
// onEnd synchronously inside Reject/Hangup (finishCall runs before the stanza is sent),
// unless the call is already over. The video stanzas come from the Leg's stanza
// goroutine, so the calls are recorded under a lock.
type fakeCall struct {
	onEnd       func(reason string)
	ended       bool
	sendErr     error
	video       bool  // IsVideo
	acceptErr   error // AcceptVideo's
	keyframeErr error // RequestPeerKeyframe's

	mu    sync.Mutex
	calls []string
}

func (f *fakeCall) record(call string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)
}

func (f *fakeCall) got() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *fakeCall) Answer() error { f.record("answer"); return nil }
func (f *fakeCall) Reject() error { return f.finish("reject", "rejected") }
func (f *fakeCall) Hangup() error { return f.finish("hangup", "hangup") }
func (f *fakeCall) IsVideo() bool { return f.video }
func (f *fakeCall) AcceptVideo() error {
	f.record("accept video")
	return f.acceptErr
}
func (f *fakeCall) SetVideoEnabled(enabled bool) error {
	f.record(fmt.Sprintf("video enabled %v", enabled))
	return nil
}
func (f *fakeCall) StopVideo() error { f.record("stop video"); return nil }
func (f *fakeCall) RequestPeerKeyframe() error {
	f.record("keyframe")
	return f.keyframeErr
}

func (f *fakeCall) finish(call, reason string) error {
	f.record(call)
	if !f.ended {
		f.ended = true
		f.onEnd(reason)
	}
	return f.sendErr
}

func newFakeLeg() (*Leg, *fakeCall) { return newFakeCallLeg(&fakeCall{}, zerolog.Nop()) }

// newFakeCallLeg wires a Leg to f as NewLeg wires one to a *meowcaller.Call.
func newFakeCallLeg(f *fakeCall, log zerolog.Logger) (*Leg, *fakeCall) {
	l := newLeg(f, DefaultRing, log)
	f.onEnd = l.finish
	return l, f
}

func isDone(l *Leg) bool {
	select {
	case <-l.Done():
		return true
	default:
		return false
	}
}

func TestLegReject(t *testing.T) {
	for _, sendErr := range []error{nil, errors.New("send reject: offline")} {
		l, f := newFakeLeg()
		f.sendErr = sendErr
		if err := l.Reject(); err != sendErr {
			t.Fatalf("Reject() = %v, want %v", err, sendErr)
		}
		// Done is closed on return, even when the send failed (no retry possible).
		if !isDone(l) || l.EndReason() != "rejected" {
			t.Fatalf("after Reject (err %v): done %v, reason %q", sendErr, isDone(l), l.EndReason())
		}
		l.Hangup("later") // no-op on the outcome
		if l.EndReason() != "rejected" {
			t.Fatalf("reason changed to %q", l.EndReason())
		}
	}

	// The call already ended remotely: meowcaller reports nothing, the peer's reason stays.
	l, f := newFakeLeg()
	f.ended = true
	l.finish("accepted_elsewhere")
	_ = l.Reject()
	if !isDone(l) || l.EndReason() != "accepted_elsewhere" {
		t.Fatalf("after remote end: done %v, reason %q", isDone(l), l.EndReason())
	}

	// meowcaller does not report the end (media already died): Done still closes.
	l, f = newFakeLeg()
	f.ended = true
	_ = l.Reject()
	if !isDone(l) || l.EndReason() != "rejected" {
		t.Fatalf("unreported end: done %v, reason %q", isDone(l), l.EndReason())
	}
}

func TestLegHangupReason(t *testing.T) {
	l, f := newFakeLeg()
	l.Hangup("watchdog")
	if calls := f.got(); !isDone(l) || l.EndReason() != "watchdog" || len(calls) != 1 || calls[0] != "hangup" {
		t.Fatalf("done %v, reason %q, calls %v", isDone(l), l.EndReason(), calls)
	}
}

func TestLegPlay(t *testing.T) {
	l, _ := newFakeLeg()
	if f, _ := l.src.ReadFrame(); f != nil {
		t.Fatal("audio before Play")
	}
	tone := make([]float32, meowcaller.FrameSamples)
	for i := range tone {
		tone[i] = 0.25
	}
	l.Play(media.NewClip(tone, true))
	if f, _ := l.src.ReadFrame(); len(f) != meowcaller.FrameSamples || f[0] != 0.25 {
		t.Fatalf("after Play: %d samples", len(f))
	}
	l.Play(nil)
	if f, _ := l.src.ReadFrame(); f != nil {
		t.Fatal("audio after Play(nil)")
	}
	if _, tx := l.Stats(); tx.Out != 3*meowcaller.FrameSamples || tx.Underruns != 2 {
		t.Fatalf("tx stats %+v", tx)
	}
}

func TestRemoteReason(t *testing.T) {
	if got := remoteReason(""); got != PeerHungUp {
		t.Fatalf(`remoteReason("") = %q`, got)
	}
	if got := remoteReason("timeout"); got != "timeout" {
		t.Fatalf(`remoteReason("timeout") = %q`, got)
	}
}

func TestLegHangupAfterEnd(t *testing.T) {
	// The peer ended the call: meowcaller already dropped it, a hangup would send a
	// stray terminate.
	l, f := newFakeLeg()
	l.finish("rejected")
	l.Hangup("dial timeout")
	if len(f.got()) != 0 || l.EndReason() != "rejected" {
		t.Fatalf("calls %v, reason %q", f.got(), l.EndReason())
	}
}

func TestLegAccepted(t *testing.T) {
	l, _ := newFakeLeg()
	select {
	case <-l.Accepted():
		t.Fatal("accepted before the peer accepted")
	default:
	}
	l.markAccepted()
	l.markAccepted() // closes once
	select {
	case <-l.Accepted():
	default:
		t.Fatal("not accepted")
	}
	if isDone(l) {
		t.Fatal("accept ended the call")
	}
}

// meowcaller ends a call whose offer WhatsApp's server refused with "server:<code>".
func TestLegRefused(t *testing.T) {
	for reason, want := range map[string]bool{"server:463": true, "rejected": false, "timeout": false, "": false} {
		l, _ := newFakeLeg()
		if reason != "" {
			l.finish(reason)
		}
		if got := l.Refused(); got != want {
			t.Errorf("end %q: Refused() = %v, want %v", reason, got, want)
		}
	}
}
