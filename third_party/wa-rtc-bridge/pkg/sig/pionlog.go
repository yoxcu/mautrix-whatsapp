package sig

import (
	"fmt"
	"strings"

	"github.com/pion/logging"
	"github.com/rs/zerolog"
)

// pionLogs feeds pion's own logs into zerolog, Warn and Error only: its debug and info
// lines are per connectivity check, far too many for a probe's log. A caller's agents
// share the offer's broadcast candidates and credentials, so they routinely get checks
// from callee devices they are not bound to, and from their own before their start:
// pion's Warn for those is Debug for a caller's agents only (SD64).
type pionLogs struct {
	z      zerolog.Logger
	caller bool
}

func (f pionLogs) NewLogger(scope string) logging.LeveledLogger {
	return pionLogger{z: f.z.With().Str("pion", scope).Logger(), caller: f.caller}
}

// wrongUsername is the start of pion's Warn for a check with another agent's ufrag
// (ice/agent.go:1768).
const wrongUsername = "Discard request with wrong username"

type pionLogger struct {
	z      zerolog.Logger
	caller bool
}

func (pionLogger) Trace(string)          {}
func (pionLogger) Tracef(string, ...any) {}
func (pionLogger) Debug(string)          {}
func (pionLogger) Debugf(string, ...any) {}
func (pionLogger) Info(string)           {}
func (pionLogger) Infof(string, ...any)  {}
func (l pionLogger) Warn(msg string)     { l.warn(msg, msg) }
func (l pionLogger) Warnf(format string, args ...any) {
	l.warn(format, fmt.Sprintf(format, args...))
}

func (l pionLogger) warn(format, msg string) {
	if l.caller && strings.HasPrefix(format, wrongUsername) {
		l.z.Debug().Msg(msg)
		return
	}
	l.z.Warn().Msg(msg)
}
func (l pionLogger) Error(msg string) { l.z.Error().Msg(msg) }
func (l pionLogger) Errorf(format string, args ...any) {
	l.z.Error().Msg(fmt.Sprintf(format, args...))
}
