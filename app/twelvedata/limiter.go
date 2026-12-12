package twelvedata

import (
	"context"
	"sync"
	"time"
)

// Priority decides who gets credits when they run short.
type Priority int

const (
	// Background is for scheduled work. It leaves a share of every minute to the others.
	Background Priority = iota
	// Interactive is for work that someone waits for: backtests and warming up indicators.
	Interactive
)

// limiter spends at most budget credits per clock minute, which is how the API counts them.
type limiter struct {
	budget  int
	reserve int // credits per minute that background work may not use
	now     func() time.Time

	mu     sync.Mutex
	minute time.Time
	used   int
}

func newLimiter(budget int) *limiter {
	return &limiter{budget: budget, reserve: budget / 5, now: time.Now}
}

// acquire waits until one credit may be spent.
func (l *limiter) acquire(ctx context.Context, p Priority) error {
	for {
		wait, ok := l.take(p)
		if ok {
			return nil
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func (l *limiter) take(p Priority) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if minute := now.Truncate(time.Minute); minute.After(l.minute) {
		l.minute, l.used = minute, 0
	}
	limit := l.budget
	if p == Background {
		limit -= l.reserve
	}
	if l.used < limit {
		l.used++
		return 0, true
	}
	// A little after the minute starts, in case the API's clock is behind ours.
	return l.minute.Add(time.Minute + 500*time.Millisecond).Sub(now), false
}

// exhausted records that the API has refused a request: nothing more is sent this minute.
func (l *limiter) exhausted() { l.atLeast(l.budget) }

// atLeast corrects the count from what the API reports, for example after a restart in the middle of a minute.
func (l *limiter) atLeast(used int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if minute := l.now().Truncate(time.Minute); minute.After(l.minute) {
		l.minute, l.used = minute, 0
	}
	l.used = max(l.used, min(used, l.budget))
}
