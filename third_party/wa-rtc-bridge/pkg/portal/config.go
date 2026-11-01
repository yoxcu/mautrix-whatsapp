package portal

import (
	"time"

	up "go.mau.fi/util/configupgrade"
)

// Config is the network.calls section of mautrix-whatsapp's config (m5-plan §2).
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
`

// UpgradeConfig copies the calls block from an existing config into the new one; the
// fork's upgradeConfig calls it with the network section's helper.
func UpgradeConfig(h up.Helper) {
	h.Copy(up.Bool, "calls", "enabled")
	h.Copy(up.Bool, "calls", "ring_recipient_workaround")
	// A duration string only: yaml.v3 refuses an integer for a time.Duration, so one is
	// dropped (the base's value stays) instead of stopping the bridge at startup.
	h.Copy(up.Str, "calls", "ring_recipient_pulse")
	if h.GetBaseNode("calls") != nil { // the blank line above the block; yaml drops it otherwise
		h.AddSpaceBeforeComment("calls")
	}
}

// pulse is the configured pulse, defaulted.
func (c Config) pulse() time.Duration {
	if c.RingRecipientPulse <= 0 {
		return DefaultRingRecipientPulse
	}
	return c.RingRecipientPulse
}
