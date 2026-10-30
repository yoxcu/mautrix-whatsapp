package bridge

import (
	"strings"
	"testing"

	"maunium.net/go/mautrix/event"

	"wa-rtc-bridge/pkg/matrix/rtc"
)

func TestGate(t *testing.T) {
	var g Gate
	if ok, why := g.Admit(true); ok || !strings.Contains(why, "video") {
		t.Fatalf("video admitted: %v %q", ok, why)
	}
	if ok, _ := g.Admit(false); !ok {
		t.Fatal("first voice call refused (a video offer must not close the gate)")
	}
	if ok, why := g.Admit(false); ok || !strings.Contains(why, "another call") {
		t.Fatalf("second call admitted while busy: %v %q", ok, why)
	}
	g.Release()
	if ok, _ := g.Admit(false); !ok {
		t.Fatal("refused after release")
	}
}

// Routed lets through what the call acts on, with or without the type class set (the
// syncer sets it, an appservice transaction may not).
func TestRouted(t *testing.T) {
	key := "k"
	for _, c := range []struct {
		name     string
		typ      event.Type
		stateKey *string
		want     bool
	}{
		{"call.member", rtc.CallMemberEventType, &key, true},
		{"call.member without class", event.Type{Type: rtc.CallMemberType}, &key, true},
		{"call.member in the timeline without a state key", event.Type{Type: rtc.CallMemberType, Class: event.MessageEventType}, nil, false},
		{"m.room.member", event.StateMember, &key, true},
		{"m.room.member without a state key", event.Type{Type: event.StateMember.Type}, nil, false},
		{"decline", rtc.DeclineEventType, nil, true},
		{"decline without class", event.Type{Type: rtc.DeclineType}, nil, true},
		{"decline as state", event.Type{Type: rtc.DeclineType, Class: event.StateEventType}, &key, false},
		{"notification", rtc.NotificationEventType, nil, false}, // the call never reads one
		{"message", event.EventMessage, nil, false},
		{"legacy invite", event.CallInvite, nil, false},
		{"sticky rtc.member", event.Type{Type: "org.matrix.msc4143.rtc.member", Class: event.MessageEventType}, nil, false},
	} {
		if got := Routed(&event.Event{Type: c.typ, StateKey: c.stateKey}); got != c.want {
			t.Errorf("%s: Routed = %v, want %v", c.name, got, c.want)
		}
	}
}
