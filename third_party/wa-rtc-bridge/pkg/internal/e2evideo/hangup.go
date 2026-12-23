package e2evideo

import (
	"testing"

	lksdk "github.com/livekit/server-sdk-go/v2"
)

// HangUp makes token's identity leave its LiveKit room on purpose: it joins and
// disconnects. The bridge tells a hangup from a lost connection by that (D75), so a test
// whose human has a membership only hangs up with this and then the leave. It publishes
// nothing, so LiveKit tells the others up to 3 s later.
func HangUp(t testing.TB, url, token string) {
	t.Helper()
	room := lksdk.NewRoom(&lksdk.RoomCallback{})
	if err := room.JoinWithToken(url, token, lksdk.WithAutoSubscribe(false)); err != nil {
		t.Errorf("hanging up in LiveKit: %v", err)
	}
	room.Disconnect()
}
