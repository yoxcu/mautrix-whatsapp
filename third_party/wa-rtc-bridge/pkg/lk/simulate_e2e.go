//go:build e2e

package lk

import lksdk "github.com/livekit/server-sdk-go/v2"

// Simulate runs an SDK failure scenario on the room (pkg/bridge's e2e, m7-plan E11): only
// in the e2e build.
func (r *Room) Simulate(s lksdk.SimulateScenario) { r.lk.Simulate(s) }
