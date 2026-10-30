package lk

import (
	"testing"

	lksdk "github.com/livekit/server-sdk-go/v2"
	"github.com/rs/zerolog"
)

// A duplicate-identity kick must be told apart from every other disconnect: the
// caller then abandons the membership the new instance shares instead of leaving it.
func TestDisconnectSuperseded(t *testing.T) {
	for reason, want := range map[lksdk.DisconnectionReason]bool{
		lksdk.DuplicateIdentity: true,
		lksdk.RoomClosed:        false,
		lksdk.Failed:            false,
	} {
		r := &Room{o: Options{Log: zerolog.Nop()}, done: make(chan struct{})}
		r.lk = lksdk.NewRoom(&lksdk.RoomCallback{})
		r.callbacks().OnDisconnectedWithReason(reason)
		select {
		case <-r.Done():
		default:
			t.Fatalf("%s: Done not closed", reason)
		}
		if r.Superseded() != want || r.Reason() == "" {
			t.Errorf("%s: Superseded() = %v, Reason() = %q", reason, r.Superseded(), r.Reason())
		}
	}
}
