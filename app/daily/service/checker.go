package service

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"alert-engine/app/alert"
	"alert-engine/app/daily"
	"alert-engine/app/rule"
	"alert-engine/app/twelvedata"
)

// freshNews is how old a news item may be and still fire a rule.
const freshNews = 24 * time.Hour

// Repository stores the states of daily rules.
type Repository interface {
	States(ctx context.Context, symbol string) (map[string]daily.State, error)
	Save(ctx context.Context, c daily.Changes) error
}

// Checker knows which symbols have daily rules and when each has to be checked next.
type Checker struct {
	source Loader
	repo   Repository

	mu      sync.Mutex
	symbols map[string]*schedule
	added   chan struct{}
}

type schedule struct {
	rules   []*rule.Rule
	due     time.Time
	running bool
}

// NewChecker returns a checker without rules.
func NewChecker(source Loader, repo Repository) *Checker {
	return &Checker{source: source, repo: repo, symbols: map[string]*schedule{}, added: make(chan struct{}, 1)}
}

// Add starts checking a rule, beginning with the latest closed candle.
func (c *Checker) Add(_ context.Context, r *rule.Rule) error {
	c.mu.Lock()
	for _, symbol := range r.Symbols {
		s, ok := c.symbols[symbol]
		if !ok {
			s = &schedule{}
			c.symbols[symbol] = s
		}
		// Copied, because a running check reads the old slice.
		s.rules = append(slices.Clone(s.rules), r)
		s.due = time.Time{}
	}
	c.mu.Unlock()
	select {
	case c.added <- struct{}{}:
	default:
	}
	return nil
}

// Remove stops checking a rule.
func (c *Checker) Remove(r *rule.Rule) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, symbol := range r.Symbols {
		s, ok := c.symbols[symbol]
		if !ok {
			continue
		}
		s.rules = slices.DeleteFunc(slices.Clone(s.rules), func(x *rule.Rule) bool { return x.ID == r.ID })
		if len(s.rules) == 0 && !s.running {
			delete(c.symbols, symbol)
		}
	}
}

// Added signals that a rule was added, so a symbol may be due sooner than Next said.
func (c *Checker) Added() <-chan struct{} { return c.added }

// Job is one symbol to check.
type Job struct {
	Symbol string
	rules  []*rule.Rule
}

// Next returns the symbol that has been due the longest, or how long to wait for one. The caller must pass the
// job to Check, which makes the symbol available again.
func (c *Checker) Next(now time.Time) (Job, time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var first *schedule
	job := Job{}
	for symbol, s := range c.symbols {
		if !s.running && (first == nil || s.due.Before(first.due)) {
			first, job.Symbol = s, symbol
		}
	}
	if first == nil {
		return Job{}, time.Hour, false
	}
	if wait := first.due.Sub(now); wait > 0 {
		return Job{}, wait, false
	}
	// Moving the due time now means a rule added during the check makes the symbol due again.
	first.running, first.due = true, now.Add(retryDelay)
	job.rules = first.rules
	return job, 0, true
}

// retryDelay is when a symbol is checked again if its check fails.
const retryDelay = time.Minute

// unknownDelay is when to look again for a symbol the API does not know, so that a typo does not cost a credit a minute.
const unknownDelay = 6 * time.Hour

// Check checks a symbol's rules and schedules it for when newer data is expected.
func (c *Checker) Check(ctx context.Context, job Job) error {
	next, err := c.check(ctx, job)

	c.mu.Lock()
	defer c.mu.Unlock()
	s := c.symbols[job.Symbol]
	s.running = false
	if len(s.rules) == 0 {
		delete(c.symbols, job.Symbol)
	} else if !s.due.IsZero() { // zero if a rule was added meanwhile
		switch {
		case err == nil:
			s.due = next
		case twelvedata.NoData(err):
			s.due = time.Now().Add(unknownDelay)
		}
	}
	return err
}

func (c *Checker) check(ctx context.Context, job Job) (time.Time, error) {
	var operands []rule.Operand
	onNews := false
	for _, r := range job.rules {
		operands = append(operands, r.Operands()...)
		onNews = onNews || r.OnNews()
	}
	slices.SortFunc(operands, func(a, b rule.Operand) int { return strings.Compare(a.Key, b.Key) })
	operands = slices.CompactFunc(operands, func(a, b rule.Operand) bool { return a.Key == b.Key })

	data, err := c.source.Load(ctx, twelvedata.Background, job.Symbol, operands, 30)
	if err != nil {
		return time.Time{}, fmt.Errorf("load daily data of %s: %w", job.Symbol, err)
	}
	var news []daily.News
	if onNews {
		if news, err = c.source.News(ctx, twelvedata.Background, job.Symbol); err != nil {
			return time.Time{}, fmt.Errorf("load news about %s: %w", job.Symbol, err)
		}
	}
	states, err := c.repo.States(ctx, job.Symbol)
	if err != nil {
		return time.Time{}, err
	}
	var changes daily.Changes
	for _, r := range job.rules {
		state, known := states[r.ID]
		next, alerts, err := checkRule(r, data, state, known)
		if err != nil {
			return time.Time{}, err
		}
		if next != state {
			changes.States = append(changes.States, next)
		}
		changes.Alerts = append(changes.Alerts, alerts...)
		changes.Alerts = append(changes.Alerts, checkNews(r, data, news, time.Now())...)
	}
	if len(changes.States)+len(changes.Alerts) > 0 {
		if err := c.repo.Save(ctx, changes); err != nil {
			return time.Time{}, err
		}
	}
	next := data.Expires
	if soon := time.Now().Add(newsTTL); onNews && soon.Before(next) {
		next = soon
	}
	return next, nil
}

// checkRule checks the candles that closed since the last check. Without new ones the latest is checked again,
// because fundamentals may have changed. A new rule starts with the latest candle.
func checkRule(r *rule.Rule, data *daily.Dataset, state daily.State, known bool) (daily.State, []alert.Alert, error) {
	last := len(data.Dates) - 1
	from := last
	if known {
		for from > 0 && data.Dates[from-1] > state.LastCandle {
			from--
		}
	}
	firings, active := data.Run(r, from, state.Active)
	alerts := make([]alert.Alert, 0, len(firings))
	for _, f := range firings {
		at, err := time.Parse(time.DateOnly, f.Date)
		if err != nil {
			return state, nil, fmt.Errorf("candle date: %w", err)
		}
		alerts = append(alerts, alert.New(r, data.Symbol, at, f.Values))
	}
	return daily.State{RuleID: r.ID, Symbol: data.Symbol, Active: active, LastCandle: data.Dates[last]}, alerts, nil
}

// checkNews fires once for every fresh news item for which the rest of the condition holds. The item's ID goes with
// the alert, and the database accepts each only once per rule.
func checkNews(r *rule.Rule, data *daily.Dataset, news []daily.News, now time.Time) []alert.Alert {
	if !r.OnNews() {
		return nil
	}
	var alerts []alert.Alert
	env := withNews{data.At(len(data.Dates) - 1)}
	for _, item := range news {
		if now.Sub(item.Time) > freshNews || !r.Condition.Eval(env) {
			continue
		}
		values := r.Values(env)
		values[rule.NewsKey] = item.Title
		a := alert.New(r, data.Symbol, item.Time, values)
		a.Event = item.ID
		alerts = append(alerts, a)
	}
	return alerts
}

// withNews adds a news item to the operand values.
type withNews struct{ rule.Env }

func (e withNews) Lookup(key string) rule.Pair {
	if key == rule.NewsKey {
		return rule.Constant(1)
	}
	return e.Env.Lookup(key)
}
