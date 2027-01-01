package daramjwee

import (
	"context"
	"log/slog"
	"os"
	"sync"
)

var (
	diagnosticsEnabledOnce sync.Once
	diagnosticsEnabledVal  bool
)

func isNoopLogger(logger *slog.Logger) bool {
	return logger == nil || logger.Handler() == slog.DiscardHandler
}

func (c *DaramjweeCache) logKV(lvl slog.Level, keyvals ...any) {
	if c.config.loggingDisabled || c.logger == nil || !c.logger.Enabled(context.Background(), lvl) {
		return
	}
	msg := ""
	attrs := keyvals
	if len(keyvals) >= 2 {
		if k, ok := keyvals[0].(string); ok && k == "msg" {
			if m, ok := keyvals[1].(string); ok {
				msg = m
				attrs = keyvals[2:]
			}
		}
	}
	c.logger.Log(context.Background(), lvl, msg, attrs...)
}

func (c *DaramjweeCache) debugLog(keyvals ...any) {
	c.logKV(slog.LevelDebug, keyvals...)
}

// debugEnabled reports whether debug logging is enabled. Hot paths must
// check this before calling debugLog to avoid variadic argument packing
// allocations when logging is disabled.
func (c *DaramjweeCache) debugEnabled() bool {
	return !c.config.loggingDisabled && c.logger != nil && c.logger.Enabled(context.Background(), slog.LevelDebug)
}

func (c *DaramjweeCache) infoLog(keyvals ...any) {
	c.logKV(slog.LevelInfo, keyvals...)
}

func (c *DaramjweeCache) warnLog(keyvals ...any) {
	c.logKV(slog.LevelWarn, keyvals...)
}

func (c *DaramjweeCache) errorLog(keyvals ...any) {
	c.logKV(slog.LevelError, keyvals...)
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
