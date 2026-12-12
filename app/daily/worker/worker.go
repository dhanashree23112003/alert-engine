// Package worker checks daily rules whenever new data is expected.
package worker

import (
	"context"
	"log/slog"
	"time"

	"golang.org/x/sync/errgroup"

	"alert-engine/app/daily/service"
)

const (
	parallel   = 16
	maxIdle    = 5 * time.Second
	purgeEvery = time.Hour
)

// Checker hands out symbols to check.
type Checker interface {
	Next(now time.Time) (service.Job, time.Duration, bool)
	Check(ctx context.Context, job service.Job) error
	Added() <-chan struct{}
}

// Purger deletes cached data that has expired.
type Purger interface {
	Purge(ctx context.Context) error
}

// Worker checks daily rules.
type Worker struct {
	checker Checker
	cache   Purger
}

// New returns a worker.
func New(checker Checker, cache Purger) *Worker { return &Worker{checker, cache} }

// Run works until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	for range parallel {
		group.Go(func() error { w.check(ctx); return nil })
	}
	group.Go(func() error { w.purge(ctx); return nil })
	return group.Wait()
}

func (w *Worker) check(ctx context.Context) {
	for ctx.Err() == nil {
		job, wait, ok := w.checker.Next(time.Now())
		if ok {
			if err := w.checker.Check(ctx, job); err != nil && ctx.Err() == nil {
				slog.Error("daily check failed, will try again", "symbol", job.Symbol, "error", err)
			}
			continue
		}
		select {
		case <-ctx.Done():
		case <-w.checker.Added():
		case <-time.After(min(wait, maxIdle)):
		}
	}
}

func (w *Worker) purge(ctx context.Context) {
	for {
		if err := w.cache.Purge(ctx); err != nil {
			slog.Error("could not purge the cache", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(purgeEvery):
		}
	}
}
