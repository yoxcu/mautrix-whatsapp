package portal

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"maunium.net/go/mautrix/id"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/logid"
)

// Setting is a user's choice for their WhatsApp calls (m6-plan D21), one value per Matrix
// account, changed with the bot command `calls` and stored in the bridge DB. It is read
// once per call, at its admission, and a running call keeps the value it was admitted with.
type Setting int

const (
	// SettingOff is upstream behaviour for the user's calls: an incoming call is left to
	// the phones (mautrix-whatsapp posts its notice), a call started in a portal is not
	// dialled.
	SettingOff Setting = iota
	// SettingVoice bridges every call as a voice call: no camera track, a WhatsApp video
	// call rings as a voice call.
	SettingVoice
	// SettingVideo is the whole of M6: a WhatsApp video call rings as one (D12) and the
	// contact's camera shows.
	SettingVideo
)

// DefaultSetting is the setting of a user who never chose one: one constant, not the
// iota order (as wa.DefaultCamera).
const DefaultSetting = SettingVideo

const (
	// settingPrefix + the Matrix user ID is the KV key of a user's setting (kvPrefix's
	// keys are "wa_rtc_calls:" + a login ID, so the two never meet).
	settingPrefix = "wa_rtc_calls_setting:"

	// CommandName, CommandArgs and CommandHelp are the bot command's (bridgev2's
	// commands.FullHandler Name and HelpMeta Args, Description), registered by the glue.
	CommandName = "calls"
	CommandArgs = "[off/voice/video]"
	CommandHelp = "Show or change how your WhatsApp calls are bridged: off, voice or video (the default)."
)

var settingNames = [...]string{SettingOff: "off", SettingVoice: "voice", SettingVideo: "video"}

// settingTexts say what each setting does, in the command's replies.
var settingTexts = [...]string{
	SettingOff:   "WhatsApp calls are not bridged: they ring only on your phone.",
	SettingVoice: "WhatsApp calls ring in Matrix as voice calls, video calls too (without the contact's camera).",
	SettingVideo: "WhatsApp calls ring in Matrix; a video call rings as a video call and shows the contact's camera.",
}

// errUnknownSetting is a stored value this version does not know (only a newer one could
// have written it). Not the value itself: it is ours, but the log rule keeps stored data out.
var errUnknownSetting = errors.New("the stored call setting is none of off, voice or video")

// ParseSetting is the Setting named s ("off", "voice" or "video").
func ParseSetting(s string) (Setting, bool) {
	for v, name := range settingNames {
		if s == name {
			return Setting(v), true
		}
	}
	return 0, false
}

func (s Setting) String() string {
	if s >= 0 && int(s) < len(settingNames) {
		return settingNames[s]
	}
	return fmt.Sprintf("Setting(%d)", int(s))
}

// limit is m, the mode a call has with full video, as s allows it: m for video,
// bridge.VideoNone for voice (and for off, which bridges nothing). D12's mirror stays
// bridge.IncomingVideo's alone: an incoming call passes bridge.IncomingVideo of its offer,
// an outgoing one the zero value (D13).
func (s Setting) limit(m bridge.VideoMode) bridge.VideoMode {
	if s == SettingVideo {
		return m
	}
	return bridge.VideoNone
}

// setting is user's setting: the one reader of the key. No key is DefaultSetting; an
// unknown value is an error. It bounds the read itself, so callers pass a live context:
// a lookup's context is cancelled once the lookup returned, and the read would fail.
func (h *Hub) setting(ctx context.Context, user id.UserID) (Setting, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	raw, err := h.d.KV.Get(ctx, settingPrefix+string(user))
	switch {
	case err != nil:
		return 0, err
	case raw == "":
		return DefaultSetting, nil
	}
	s, ok := ParseSetting(raw)
	if !ok {
		return 0, errUnknownSetting
	}
	return s, nil
}

// setSetting stores user's setting, also the default one: what was chosen stays chosen if
// the default ever changes.
func (h *Hub) setSetting(ctx context.Context, user id.UserID, s Setting) error {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return h.d.KV.Set(ctx, settingPrefix+string(user), s.String())
}

// Command runs the bot command `calls` for user with its arguments and returns the reply
// (Markdown, for bridgev2's commands.Event.Reply): no argument shows the setting, one
// setting name (any case) changes it from the next call on. The glue registers the command
// only when calls are enabled, so a nil Hub never gets it.
func (h *Hub) Command(ctx context.Context, user id.UserID, args []string) string {
	if h == nil {
		return ""
	}
	cmd := func(arg string) string { return "`" + h.d.CommandPrefix + " " + CommandName + arg + "`" }
	if len(args) == 0 {
		s, err := h.setting(ctx, user)
		if err != nil {
			h.log.Warn().Err(err).Str("user", logid.Mask(string(user))).Msg("reading the call setting failed")
			return "Failed to read your call setting: " + err.Error()
		}
		return fmt.Sprintf("Your WhatsApp calls: **%s**. %s Change it with %s, %s or %s.", s, settingTexts[s],
			cmd(" off"), cmd(" voice"), cmd(" video"))
	}
	s, ok := ParseSetting(strings.ToLower(args[0]))
	if !ok || len(args) > 1 {
		return "Usage: " + cmd(" "+CommandArgs)
	}
	log := h.log.With().Str("user", logid.Mask(string(user))).Logger()
	was, readErr := h.setting(ctx, user) // for the log only: a broken value is overwritten
	if err := h.setSetting(ctx, user, s); err != nil {
		log.Warn().Err(err).Msg("saving the call setting failed")
		return "Failed to save your call setting: " + err.Error()
	}
	changed := log.Info().Stringer("setting", s)
	if readErr == nil {
		changed = changed.Stringer("was", was)
	}
	changed.Msg("call setting changed")
	return fmt.Sprintf("Your WhatsApp calls: **%s**, from the next call on. %s", s, settingTexts[s])
}
