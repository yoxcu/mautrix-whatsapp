package portal

import (
	"slices"
	"time"

	up "go.mau.fi/util/configupgrade"
	"maunium.net/go/mautrix/id"
)

// Config is the network.calls section of mautrix-whatsapp's config (m5-plan §2, m8-plan D65).
type Config struct {
	// Enabled bridges 1:1 voice and video calls; false is upstream behaviour (New returns nil).
	Enabled bool `yaml:"enabled"`
	// RingRecipientWorkaround switches on both halves of the Element Call ring-recipient
	// workaround: (b) the bot's pulse at the accept, (a) the bot's decline when the
	// contact does not answer (m5-plan §4.5).
	RingRecipientWorkaround bool `yaml:"ring_recipient_workaround"`
	// RingRecipientPulse is how long the bot stays in the call, from Synapse's answer to
	// its join; 0 = DefaultRingRecipientPulse.
	RingRecipientPulse time.Duration `yaml:"ring_recipient_pulse"`
	// HoldPauseMedia pauses what the contact gets while an answered call is held for you
	// after a connection loss (D75), so that their phone shows a lost connection; false =
	// they hear silence. The call is held either way.
	HoldPauseMedia bool `yaml:"hold_pause_media"`
	// GroupCalls switches on group calls in group portals (m8-plan D65).
	GroupCalls GroupCalls `yaml:"group_calls"`
}

// GroupCalls is who may call WhatsApp groups from their group portals, and how far
// (m8-plan D65): `call` there, the call button's hint and the call power levels.
type GroupCalls struct {
	// Users are the Matrix users whose logins may; empty = none, and group portals behave
	// as without calls.
	Users []id.UserID `yaml:"users"`
	// Multi allows groups with 2 to 31 other members too (a WhatsApp group call); false
	// = only groups with one other member, called 1:1 (D51).
	Multi bool `yaml:"multi"`
	// Video allows video to the groups Users and Multi allow: `call video`, a video call
	// with your camera (m8b-plan 4.1), and the members' cameras on their tiles in every group
	// call (4.2); false = group calls are voice calls.
	Video bool `yaml:"video"`
}

// DefaultRingRecipientPulse is ExampleConfig's ring_recipient_pulse (a test keeps the two
// equal): probe 3 held 3 s, 1.5 s is the start of the tuning (m5-plan §8 O1).
const DefaultRingRecipientPulse = 1500 * time.Millisecond

// ExampleConfig is the calls block of the network section, which the fork appends to
// mautrix-whatsapp's example config: the upgrader keeps only the keys present there.
// A Go constant, not a .yaml file: mautrix-whatsapp's .gitignore ignores *.yaml.
const ExampleConfig = `
# Bridge 1:1 WhatsApp voice and video calls to Element Call (MatrixRTC) in DM portals. Needs unencrypted portals,
# Synapse with MSC4140 (max_event_delay_duration) and MSC4143 rtc/transports, and a LiveKit + lk-jwt focus.
# false = upstream behaviour: no call handling on the WhatsApp connection, no power-level changes.
calls:
    enabled: false
    # Element Call (all versions up to main 6793a4b) may treat the bridge bot as the person being called and hang up
    # an outgoing call after 90 s. With this on, the bot joins the call briefly when the contact answers, and
    # declines for you when the contact does not. Turn it off once your Element X / Element Web embed an Element Call
    # that respects io.element.functional_members.
    ring_recipient_workaround: true
    # How long the bot stays in the call, as a duration (1.5s, 2s). Measured from Synapse's answer to its join, so its
    # join and leave never reach Element X in the same sync (EC would then never see the bot and hang up at 90 s again).
    ring_recipient_pulse: 1.5s
    # When your connection is lost during a call, the call is held for 30 s until you are back. true = the contact
    # gets no audio and video meanwhile, which their phone should show as "Reconnecting"; false = they hear silence.
    # Set it to false if phones hang up during such a pause.
    hold_pause_media: true
    # WhatsApp group calls from group portals: "!wa call" in a group portal rings you, and your answer calls the
    # group on WhatsApp as a voice call. Not in group portals shared with another Matrix user's login or with a relay.
    group_calls:
        # The Matrix users whose logins may call their groups, e.g. ["@you:example.com"]. Empty = nobody: group
        # portals stay as they are. A group portal's first call allows call memberships and call declines there
        # for good (its power levels), which enables Element's call buttons in it.
        users: []
        # false = only groups with one other member, called 1:1. true = groups with up to 31 other members too:
        # every member's phone rings.
        multi: false
        # true = "!wa call video" calls a group as a WhatsApp video call, with your camera, and every group call shows
        # the members' cameras on their tiles, at most 6 at once. Not tried with real WhatsApp groups yet.
        # false = the command refuses it and rings nobody, and nobody's camera is shown. "!wa call" never sends yours.
        video: false
`

// UpgradeConfig copies the calls block from an existing config into the new one; the
// fork's upgradeConfig calls it with the network section's helper.
func UpgradeConfig(h up.Helper) {
	h.Copy(up.Bool, "calls", "enabled")
	h.Copy(up.Bool, "calls", "ring_recipient_workaround")
	// A duration string only: yaml.v3 refuses an integer for a time.Duration, so one is
	// dropped (the base's value stays) instead of stopping the bridge at startup.
	h.Copy(up.Str, "calls", "ring_recipient_pulse")
	h.Copy(up.Bool, "calls", "hold_pause_media")
	h.Copy(up.List, "calls", "group_calls", "users")
	h.Copy(up.Bool, "calls", "group_calls", "multi")
	h.Copy(up.Bool, "calls", "group_calls", "video")
	if h.GetBaseNode("calls") != nil { // the blank line above the block; yaml drops it otherwise
		h.AddSpaceBeforeComment("calls")
	}
}

// groupCalls reports whether user's logins may use group calls (D65).
func (c Config) groupCalls(user id.UserID) bool { return slices.Contains(c.GroupCalls.Users, user) }

// pulse is the configured pulse, defaulted.
func (c Config) pulse() time.Duration {
	if c.RingRecipientPulse <= 0 {
		return DefaultRingRecipientPulse
	}
	return c.RingRecipientPulse
}
