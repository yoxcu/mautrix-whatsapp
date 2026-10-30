package lk

import (
	protoLogger "github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/logger/zaputil"
	"github.com/rs/zerolog"
)

// sdkLogger feeds the SDK's (and through it pion's) logs into zerolog. It implements
// protoLogger.Logger directly because the logr bridge turns Warnw into Info
// (m2-verify livekit §1), which would hide ICE and publish trouble at -lk-log-level warn.
// Sampling, call depth and deferred values are SDK internals we do not need.
type sdkLogger struct {
	z    zerolog.Logger
	name string // dotted WithName/WithComponent path, e.g. "lksdk.engine"
}

func newSDKLogger(z zerolog.Logger) protoLogger.Logger { return sdkLogger{z: z} }

func (l sdkLogger) Debugw(msg string, kv ...any) { l.emit(l.z.Debug(), msg, kv) }
func (l sdkLogger) Infow(msg string, kv ...any)  { l.emit(l.z.Info(), msg, kv) }
func (l sdkLogger) Warnw(msg string, err error, kv ...any) {
	l.emit(l.z.Warn().Err(err), msg, kv)
}
func (l sdkLogger) Errorw(msg string, err error, kv ...any) {
	l.emit(l.z.Error().Err(err), msg, kv)
}

func (l sdkLogger) emit(e *zerolog.Event, msg string, kv []any) {
	if e == nil { // level disabled: skip formatting the fields
		return
	}
	if l.name != "" {
		e = e.Str("lk", l.name)
	}
	e.Fields(pairs(kv)).Msg(msg)
}

func (l sdkLogger) WithValues(kv ...any) protoLogger.Logger {
	l.z = l.z.With().Fields(pairs(kv)).Logger()
	return l
}

func (l sdkLogger) WithUnlikelyValues(kv ...any) protoLogger.UnlikelyLogger {
	return protoLogger.NewUnlikelyLogger(l, kv...)
}

func (l sdkLogger) WithName(name string) protoLogger.Logger {
	if l.name != "" {
		name = l.name + "." + name
	}
	l.name = name
	return l
}

// WithComponent would pick a per-component level; ours is the one zerolog level.
func (l sdkLogger) WithComponent(component string) protoLogger.Logger { return l.WithName(component) }
func (l sdkLogger) WithCallDepth(int) protoLogger.Logger              { return l }
func (l sdkLogger) WithItemSampler() protoLogger.Logger               { return l }
func (l sdkLogger) WithoutSampler() protoLogger.Logger                { return l }

func (l sdkLogger) WithDeferredValues() (protoLogger.Logger, protoLogger.DeferredFieldResolver) {
	return l, zaputil.NoOpDeferrer{}
}

// pairs pads an odd key/value list: zerolog indexes kv[i+1] unchecked and would panic.
func pairs(kv []any) []any {
	if len(kv)%2 == 1 {
		return append(kv[:len(kv):len(kv)], "(missing)")
	}
	return kv
}
