package daramjwee

import (
	"os"
	"reflect"
	"sync"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
)

var (
	diagnosticsEnabledOnce sync.Once
	diagnosticsEnabledVal  bool
)

func isNoopLogger(logger log.Logger) bool {
	if logger == nil {
		return true
	}
	typ := reflect.TypeOf(logger)
	return typ != nil && typ.PkgPath() == "github.com/go-kit/log" && typ.Name() == "nopLogger"
}

func (c *DaramjweeCache) debugLog(keyvals ...any) {
	if c.config.loggingDisabled || c.logger == nil {
		return
	}
	_ = level.Debug(c.logger).Log(keyvals...)
}

// debugEnabled reports whether debug logging is enabled. Hot paths must
// check this before calling debugLog to avoid variadic argument packing
// allocations when logging is disabled.
func (c *DaramjweeCache) debugEnabled() bool {
	return !c.config.loggingDisabled && c.logger != nil
}

func (c *DaramjweeCache) infoLog(keyvals ...any) {
	if c.config.loggingDisabled || c.logger == nil {
		return
	}
	_ = level.Info(c.logger).Log(keyvals...)
}

func (c *DaramjweeCache) warnLog(keyvals ...any) {
	if c.config.loggingDisabled || c.logger == nil {
		return
	}
	_ = level.Warn(c.logger).Log(keyvals...)
}

func (c *DaramjweeCache) errorLog(keyvals ...any) {
	if c.config.loggingDisabled || c.logger == nil {
		return
	}
	_ = level.Error(c.logger).Log(keyvals...)
}

func (c *DaramjweeCache) diagnosticLog(event, key string, generation uint64, keyvals ...any) {
	if c.config.loggingDisabled || c.logger == nil || !cacheDiagnosticsEnabled() {
		return
	}
	diagnostic := make([]any, 0, 8+len(keyvals))
	diagnostic = append(diagnostic,
		"msg", "cache diagnostic",
		"event", event,
		"key", key,
		"generation", generation,
	)
	diagnostic = append(diagnostic, keyvals...)
	c.debugLog(diagnostic...)
}

func cacheDiagnosticsEnabled() bool {
	diagnosticsEnabledOnce.Do(func() {
		diagnosticsEnabledVal = os.Getenv("DJ_CACHE_DIAGNOSTICS") == "1" || os.Getenv("DJ_REPRO_CACHE_STUCK") == "1"
	})
	return diagnosticsEnabledVal
}
