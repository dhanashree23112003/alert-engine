// Package service checks rules on every tick, whether it comes from the WebSocket or from POST /eval/ticks.
package service

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"alert-engine/app/candle"
	"alert-engine/app/rule"
	"alert-engine/app/stream"
	"alert-engine/app/stream/stats"
)

// Repository saves and loads symbol states.
type Repository interface {
	Load(ctx context.Context, symbol string) (stream.State, error)
	Save(ctx context.Context, c stream.Changes) error
	ReplaceCandles(ctx context.Context, symbol, interval string, candles []candle.Candle) error
}

// Engine keeps one lane per symbol. A tick locks only its own symbol and checks only the rules for it.
type Engine struct {
	repo  Repository
	stats stats.Stats

	mu      sync.Mutex
	lanes   map[string]*lane
	changed chan struct{}
	warmups chan stream.Warmup
}

// maxWarmups bounds the queue of history requests. A request that does not fit is made again on the next tick.
const maxWarmups = 4096

// New returns an engine without rules.
func New(repo Repository) *Engine {
	return &Engine{
		repo:    repo,
		lanes:   map[string]*lane{},
		changed: make(chan struct{}, 1),
		warmups: make(chan stream.Warmup, maxWarmups),
	}
}

// Stats returns the engine's live numbers.
func (e *Engine) Stats() *stats.Stats { return &e.stats }

// Changed signals that LiveSymbols may return something new.
func (e *Engine) Changed() <-chan struct{} { return e.changed }

// Warmups returns the history requests to serve with Merge or WarmupFailed.
func (e *Engine) Warmups() <-chan stream.Warmup { return e.warmups }

// LiveSymbols returns the symbols that need WebSocket prices, sorted.
func (e *Engine) LiveSymbols() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []string
	for symbol, l := range e.lanes {
		if l.live {
			out = append(out, symbol)
		}
	}
	slices.Sort(out)
	return out
}

// acquire returns the symbol's lane, locked but not necessarily loaded. The caller must unlock it.
func (e *Engine) acquire(symbol string) *lane {
	for {
		e.mu.Lock()
		l, ok := e.lanes[symbol]
		if !ok {
			l = &lane{symbol: symbol, live: !rule.IsEval(symbol)}
			e.lanes[symbol] = l
		}
		e.mu.Unlock()

		l.mu.Lock()
		if !l.dead {
			return l
		}
		l.mu.Unlock()
	}
}

// lock is acquire for callers that need the symbol's state.
func (e *Engine) lock(ctx context.Context, symbol string) (*lane, error) {
	l := e.acquire(symbol)
	if l.loaded {
		return l, nil
	}
	state, err := e.repo.Load(ctx, symbol)
	if err == nil {
		err = l.restore(state)
	}
	if err != nil {
		e.unlock(l)
		return nil, fmt.Errorf("load %s: %w", symbol, err)
	}
	return l, nil
}

// unlock releases a lane. One without rules is dropped, which bounds memory; its state stays in the database.
func (e *Engine) unlock(l *lane) {
	if len(l.rules) == 0 {
		l.dead = true
		e.mu.Lock()
		delete(e.lanes, l.symbol)
		e.mu.Unlock()
	}
	l.mu.Unlock()
}

func (e *Engine) signal() {
	select {
	case e.changed <- struct{}{}:
	default:
	}
}

// Add starts checking a rule. The next tick of its symbols is checked against it.
func (e *Engine) Add(_ context.Context, r *rule.Rule) error {
	for _, symbol := range r.Symbols {
		if err := e.addTo(symbol, r); err != nil {
			return err
		}
	}
	e.signal()
	return nil
}

func (e *Engine) addTo(symbol string, r *rule.Rule) error {
	l := e.acquire(symbol)
	defer e.unlock(l)
	w := &watched{rule: r}
	l.rules = append(l.rules, w)
	if !l.loaded {
		return nil // the first tick loads the state of all rules at once, which keeps restarts fast
	}
	if err := l.bind(w, nil); err != nil {
		return err
	}
	e.requestWarmups(l)
	return nil
}

// Remove stops checking a rule.
func (e *Engine) Remove(r *rule.Rule) {
	for _, symbol := range r.Symbols {
		e.mu.Lock()
		l, ok := e.lanes[symbol]
		e.mu.Unlock()
		if !ok {
			continue
		}
		l.mu.Lock()
		if l.dead {
			l.mu.Unlock()
			continue
		}
		l.unbind(r.ID)
		e.unlock(l)
	}
	e.signal()
}

// changeSet collects changes. states holds the rules whose state differs from the saved one, so a rule that changes
// and changes back within a batch is not written.
type changeSet struct {
	stream.Changes
	states   map[*watched]string
	received []time.Time // for each alert, when its tick arrived
}

// Apply processes ticks of any symbols in order and saves the outcome in one transaction.
// Either all ticks are applied or, if an error is returned, none.
func (e *Engine) Apply(ctx context.Context, ticks []stream.Tick) error {
	lanes := map[string]*lane{}
	for _, t := range ticks {
		lanes[t.Symbol] = nil
	}
	// Locking in a fixed order means two batches cannot wait for each other.
	symbols := make([]string, 0, len(lanes))
	for symbol := range lanes {
		symbols = append(symbols, symbol)
	}
	slices.Sort(symbols)
	for _, symbol := range symbols {
		l, err := e.lock(ctx, symbol)
		if err != nil {
			return err
		}
		defer e.unlock(l)
		lanes[symbol] = l
	}

	if err := checkOrder(ticks, lanes); err != nil {
		return err
	}
	changes := changeSet{states: map[*watched]string{}}
	for _, t := range ticks {
		lanes[t.Symbol].tick(t, &changes)
	}
	for _, symbol := range symbols {
		l := lanes[symbol]
		changes.Last = append(changes.Last, stream.Tick{Symbol: symbol, Price: l.last.Price, Time: l.clock})
	}
	for w, symbol := range changes.states {
		changes.States = append(changes.States, stream.RuleState{RuleID: w.rule.ID, Symbol: symbol, Active: w.active})
	}
	saving := time.Now()
	if err := e.repo.Save(ctx, changes.Changes); err != nil {
		// Nothing was saved, so memory is ahead of the database. Read it again before the next tick.
		for _, l := range lanes {
			l.loaded = false
		}
		return fmt.Errorf("save ticks: %w", err)
	}
	e.record(saving, len(ticks), changes.received)
	for _, l := range lanes {
		e.requestWarmups(l)
	}
	return nil
}

// record updates the live numbers after a save.
func (e *Engine) record(saving time.Time, ticks int, received []time.Time) {
	now := time.Now()
	e.stats.Saved(now, ticks, len(received))
	e.stats.Commit.Observe(now, now.Sub(saving))
	latencies := make([]time.Duration, 0, len(received))
	for _, at := range received {
		if !at.IsZero() {
			latencies = append(latencies, now.Sub(at))
		}
	}
	e.stats.Detection.Observe(now, latencies...)
}

// checkOrder rejects EVAL: ticks that go back in time. For live symbols such ticks are corrections, see lane.correct.
func checkOrder(ticks []stream.Tick, lanes map[string]*lane) error {
	previous := map[string]time.Time{}
	for symbol, l := range lanes {
		previous[symbol] = l.clock
	}
	for i, t := range ticks {
		if lanes[t.Symbol].live {
			continue
		}
		if t.Time.Before(previous[t.Symbol]) {
			return rule.Invalid(fmt.Sprintf("ticks[%d]", i), "%s timestamp %s is before the previous tick (%s)",
				t.Symbol, t.Time.Format(time.RFC3339Nano), previous[t.Symbol].Format(time.RFC3339Nano))
		}
		previous[t.Symbol] = t.Time
	}
	return nil
}

func (e *Engine) requestWarmups(l *lane) {
	for _, w := range l.warmups() {
		select {
		case e.warmups <- w:
		default:
			l.retryWarmup(w.Interval)
		}
	}
}

// Disconnected tells the engine that live ticks may have been missed from now on.
func (e *Engine) Disconnected() {
	e.mu.Lock()
	lanes := make([]*lane, 0, len(e.lanes))
	for _, l := range e.lanes {
		lanes = append(lanes, l)
	}
	e.mu.Unlock()
	for _, l := range lanes {
		l.mu.Lock()
		l.session = false
		l.mu.Unlock()
	}
}

// Merge adds candles fetched for a warm-up request to the symbol's history.
func (e *Engine) Merge(ctx context.Context, w stream.Warmup, fetched []candle.Candle) error {
	return e.withSeries(w, func(l *lane, s *series) error {
		if !s.ownFrom.Equal(w.Before) {
			// The connection dropped while the request was running, so it misses the newest candles.
			s.needWarmup = true
			return nil
		}
		if err := l.merge(s, fetched, w.Count); err != nil {
			return err
		}
		if err := e.repo.ReplaceCandles(ctx, l.symbol, s.interval, s.closed); err != nil {
			l.loaded = false
			return fmt.Errorf("save history of %s: %w", l.symbol, err)
		}
		slog.Info("indicators warmed up", "symbol", l.symbol, "interval", s.interval, "candles", len(s.closed))
		e.requestWarmups(l)
		return nil
	})
}

// WarmupFailed makes the engine ask for the history again on the next tick.
func (e *Engine) WarmupFailed(w stream.Warmup) {
	_ = e.withSeries(w, func(l *lane, s *series) error {
		l.retryWarmup(s.interval)
		return nil
	})
}

func (l *lane) retryWarmup(interval string) {
	for _, s := range l.series {
		if s.interval == interval {
			s.needWarmup, s.warming = true, false
		}
	}
}

// withSeries runs f on the series of a warm-up request, if a rule still uses it.
func (e *Engine) withSeries(w stream.Warmup, f func(*lane, *series) error) error {
	e.mu.Lock()
	l, ok := e.lanes[w.Symbol]
	e.mu.Unlock()
	if !ok {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, s := range l.series {
		if s.interval == w.Interval && l.loaded {
			s.warming = false
			return f(l, s)
		}
	}
	return nil
}
