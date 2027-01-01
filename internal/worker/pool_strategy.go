package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// ErrShutdownTimeout is returned when a shutdown operation times out.
var ErrShutdownTimeout = errors.New("worker: shutdown timed out")

// PoolStrategy processes jobs using a fixed-size pool of workers.
// It implements the Strategy interface.
type PoolStrategy struct {
	logger       *slog.Logger
	timeout      time.Duration
	poolSize     int
	jobs         chan Job
	wg           sync.WaitGroup
	shutdownOnce sync.Once

	submitMu   sync.Mutex // Protects isShutdown and jobs channel operations.
	isShutdown bool       // Flag to indicate if the pool is shutting down.
}

// NewPoolStrategy creates a new PoolStrategy with the specified logger, pool size, queue size, and job timeout.
// If poolSize or queueSize are non-positive, default values are used.
func NewPoolStrategy(logger *slog.Logger, poolSize int, queueSize int, timeout time.Duration) *PoolStrategy {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	if poolSize <= 0 {
		poolSize = 10 // Default pool size
	}
	if queueSize <= 0 {
		queueSize = 100 // Default queue size
	}
	p := &PoolStrategy{
		logger:   logger,
		poolSize: poolSize,
		timeout:  timeout,
		jobs:     make(chan Job, queueSize),
	}
	p.start()
	return p
}

// start initializes and runs the worker goroutines.
func (p *PoolStrategy) start() {
	p.wg.Add(p.poolSize)
	for i := 0; i < p.poolSize; i++ {
		go func(workerID int) {
			defer p.wg.Done()
			logger := p.logger.With("worker_id", workerID)
			logger.Info("worker started")

			for job := range p.jobs {
				ctx, cancel := context.WithTimeout(context.Background(), p.timeout)
				runJobSafely(logger, job, ctx)
				cancel()
			}
			logger.Info("worker stopped")
		}(i)
	}
}

// Submit attempts to submit a job to the worker pool.
// It returns true if the job was successfully submitted, false if the queue is full or the pool is shutting down.
func (s *PoolStrategy) Submit(job Job) bool {
	s.submitMu.Lock()
	defer s.submitMu.Unlock()

	if s.isShutdown {
		s.logger.Warn("worker is shutdown, dropping job")
		return false
	}

	select {
	case s.jobs <- job:
		return true
	default:
		s.logger.Warn("worker queue is full, dropping job")
		return false
	}
}

// Shutdown gracefully shuts down the worker pool.
// It closes the job channel and waits for all active workers to finish their current jobs
// or until the specified timeout is reached.
func (p *PoolStrategy) Shutdown(timeout time.Duration) error {
	p.shutdownOnce.Do(func() {
		p.submitMu.Lock()
		defer p.submitMu.Unlock()

		p.isShutdown = true
		close(p.jobs)
	})

	doneCh := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(doneCh)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-doneCh:
		return nil
	case <-timer.C:
		p.logger.Error("shutdown timed out", "timeout", timeout)
		return ErrShutdownTimeout
	}
}
