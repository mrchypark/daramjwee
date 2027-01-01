package worker

import (
	"context"
	"log/slog"
)

func runJobSafely(logger *slog.Logger, job Job, ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error("worker job panicked", "panic", r)
		}
	}()

	job(ctx)
}
