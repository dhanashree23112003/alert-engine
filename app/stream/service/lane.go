package service

import (
	"slices"
	"sync"
	"time"

	"alert-engine/app/alert"
	"alert-engine/app/candle"
	"alert-engine/app/rule"
	"alert-engine/app/stream"
)

// lane owns everything about one symbol. Its lock keeps the symbol's ticks in order.
type lane struct {
	mu     sync.Mutex
	symbol string
	live   bool // false for EVAL: symbols
	loaded bool // false when memory has to be read from the database
	dead   bool // removed from the engine; whoever waited for the lock must look the lane up again

	rules []*watched

	last    *stream.Tick
	clock   time.Time // the latest tick time; decides which candles are open
	session bool      // a live tick has arrived since the last connection

	price      rule.Pair
	series     []*series
	indicators map[string]*indicator
}

// watched is a rule with its state for this lane's symbol.
type watched struct {
	rule   *rule.Rule
	active bool
	needs  []*indicator
}

// series is the candle history of one interval.
type series struct {
	interval string
	length   time.Duration
	closed   []candle.Candle
	// ownFrom is the first candle built from this session's ticks. Earlier ones come from the API.
	ownFrom    time.Time
	needWarmup bool
	warming    bool
	// closedBy is the time of the tick that gave the latest closed candle its close.
	closedBy time.Time
}

type indicator struct {
	series *series
	spec   candle.Spec
	output string
	state  candle.Indicator
	pair   rule.Pair
	// pending means the history is not there yet. Rules that use it wait instead of seeing a false condition.
	pending bool
}

// Lookup implements rule.Env.
func (l *lane) Lookup(key string) rule.Pair {
	if key == rule.PriceKey {
		return l.price
	}
	if ind, ok := l.indicators[key]; ok {
		return ind.pair
	}
	return rule.Pair{}
}

// restore replaces the lane's memory with the saved state, keeping its rules.
func (l *lane) restore(s stream.State) error {
	l.last, l.clock, l.session = s.Last, time.Time{}, false
	l.price, l.series, l.indicators = rule.Pair{}, nil, map[string]*indicator{}
	if s.Last != nil {
		l.clock = s.Last.Time
	}
	for _, interval := range candle.StreamIntervals() {
		// EVAL: symbols have no other source of history, so their candles are kept even before a rule needs them.
		if !l.live {
			l.addSeries(interval).closed = s.Candles[interval]
		}
	}
	for _, w := range l.rules {
		w.active = s.Active[w.rule.ID]
		if err := l.bind(w, s.Candles); err != nil {
			return err
		}
	}
	l.loaded = true
	return nil
}

func (l *lane) addSeries(interval string) *series {
	for _, s := range l.series {
		if s.interval == interval {
			return s
		}
	}
	length, _ := candle.StreamInterval(interval) // validated when the rule was parsed
	s := &series{interval: interval, length: length, ownFrom: l.clock.Truncate(length)}
	l.series = append(l.series, s)
	return s
}

// bind connects a rule to the indicators it uses, creating the missing ones from the candle history.
func (l *lane) bind(w *watched, saved map[string][]candle.Candle) error {
	w.needs = nil
	for _, o := range w.rule.Operands() {
		if o.Kind != rule.KindIndicator {
			continue
		}
		ind, ok := l.indicators[o.Key]
		if !ok {
			spec, _ := o.Indicator.Spec() // checked when the rule was parsed
			s := l.addSeries(o.Indicator.Interval)
			if s.closed == nil {
				s.closed = saved[s.interval]
			}
			ind = &indicator{series: s, spec: spec, output: o.Indicator.Output}
			if err := ind.rebuild(); err != nil {
				return err
			}
			if l.session && (len(s.closed) < spec.History() || s.gapBefore(l.clock)) {
				ind.pending, s.needWarmup = true, true
			}
			l.indicators[o.Key] = ind
		}
		w.needs = append(w.needs, ind)
	}
	return nil
}

// unbind drops a rule and the live indicators and series that nothing uses any more.
func (l *lane) unbind(ruleID string) {
	l.rules = slices.DeleteFunc(l.rules, func(w *watched) bool { return w.rule.ID == ruleID })
	used := map[*indicator]bool{}
	usedSeries := map[*series]bool{}
	for _, w := range l.rules {
		for _, ind := range w.needs {
			used[ind], usedSeries[ind.series] = true, true
		}
	}
	for key, ind := range l.indicators {
		if !used[ind] {
			delete(l.indicators, key)
		}
	}
	l.series = slices.DeleteFunc(l.series, func(s *series) bool { return l.live && !usedSeries[s] })
}

// rebuild computes the indicator from the candle history.
func (ind *indicator) rebuild() error {
	state, err := candle.New(ind.spec)
	if err != nil {
		return err
	}
	for _, c := range ind.series.closed {
		state.Update(c.Close)
	}
	ind.state = state
	ind.refresh()
	ind.hold()
	return nil
}

func (ind *indicator) refresh() { ind.pair.Cur, ind.pair.HasCur = ind.state.Value(ind.output) }

// hold makes the current value the previous one.
func (ind *indicator) hold() { ind.pair.Prev, ind.pair.HasPrev = ind.pair.Cur, ind.pair.HasCur }

// gapBefore reports whether candles are missing between the history and the candle open at now.
func (s *series) gapBefore(now time.Time) bool {
	if len(s.closed) == 0 {
		return true
	}
	return now.Truncate(s.length).Sub(s.closed[len(s.closed)-1].Start) > s.length
}

// tick processes one tick: closes candles, updates indicators, then checks the rules.
func (l *lane) tick(t stream.Tick, out *changeSet) {
	now := t.Time
	if now.Before(l.clock) {
		l.correct(t, out)
		return
	}
	l.price = rule.Pair{Cur: t.Price, HasCur: true}
	if l.last != nil {
		l.price.Prev, l.price.HasPrev = l.last.Price, true
	}
	for _, ind := range l.indicators {
		ind.hold()
	}
	for _, s := range l.series {
		l.closeCandle(s, now, out)
	}
	if l.live && !l.session {
		l.startSession(now)
	}
	l.last, l.clock = &t, now

	for _, w := range l.rules {
		l.check(w, t, out)
	}
}

// closeCandle closes the open candle of a series if now belongs to a later one.
func (l *lane) closeCandle(s *series, now time.Time, out *changeSet) {
	if l.last == nil {
		return
	}
	open := l.clock.Truncate(s.length)
	if !now.Truncate(s.length).After(open) {
		return
	}
	if n := len(s.closed); n > 0 && !open.After(s.closed[n-1].Start) {
		return // already known from the API
	}
	c := candle.Candle{Start: open, Close: l.last.Price}
	s.closed, s.closedBy = append(s.closed, c), l.clock
	out.Candles = append(out.Candles, stream.ClosedCandle{Symbol: l.symbol, Interval: s.interval, Candle: c})

	// Trimming in steps keeps memory bounded without moving the whole history on every candle.
	if limit := candle.HistoryLimit; len(s.closed) > limit+limit/4 {
		s.closed = slices.Clone(s.closed[len(s.closed)-limit:])
		out.Prune = append(out.Prune, stream.Prune{Symbol: l.symbol, Interval: s.interval, Before: s.closed[0].Start})
	}
	for _, ind := range l.indicators {
		if ind.series == s {
			ind.state.Update(c.Close)
			ind.refresh()
		}
	}
}

// correct handles a live price for a minute before the latest one. It is not the current price, so no rule is checked,
// but it replaces the close of the candles that end with that minute. EVAL: ticks never go back in time.
func (l *lane) correct(t stream.Tick, out *changeSet) {
	for _, s := range l.series {
		start := t.Time.Truncate(s.length)
		if !start.Before(l.clock.Truncate(s.length)) {
			continue // still open, and it has a later price
		}
		i, found := slices.BinarySearchFunc(s.closed, start, func(c candle.Candle, start time.Time) int { return c.Start.Compare(start) })
		c := candle.Candle{Start: start, Close: t.Price}
		switch {
		case !found && i == 0 && len(s.closed) > 0:
			continue // older than the history
		case !found:
			s.closed = slices.Insert(s.closed, i, c) // the minute had no price until now
		case s.closedBy.Truncate(s.length).Equal(start) && t.Time.Before(s.closedBy):
			continue // the candle has a later price
		case !s.closedBy.Truncate(s.length).Equal(start) && t.Time.Add(time.Minute).Before(start.Add(s.length)):
			continue // only the last minute of an older candle is known to be its close
		default:
			s.closed[i] = c
		}
		if i == len(s.closed)-1 {
			s.closedBy = t.Time
		}
		out.Candles = append(out.Candles, stream.ClosedCandle{Symbol: l.symbol, Interval: s.interval, Candle: c})
		for _, ind := range l.indicators {
			if ind.series == s {
				// The new value also becomes the previous one: a correction is not a crossing.
				_ = ind.rebuild() // fails only for an unknown indicator, and this one was built before
			}
		}
	}
}

// startSession runs on the first live tick after a connection. Ticks may have been missed before it, so the
// history is fetched again. Until then indicators are used only if no candle is missing.
func (l *lane) startSession(now time.Time) {
	l.session = true
	for _, s := range l.series {
		s.ownFrom, s.needWarmup = now.Truncate(s.length), true
	}
	for _, ind := range l.indicators {
		ind.pending = len(ind.series.closed) < ind.spec.History() || ind.series.gapBefore(now)
	}
}

// check fires a rule if its condition has become true.
func (l *lane) check(w *watched, t stream.Tick, out *changeSet) {
	for _, ind := range w.needs {
		if ind.pending {
			return
		}
	}
	holds := w.rule.Condition.Eval(l)
	if holds == w.active {
		return
	}
	w.active = holds
	if _, changed := out.states[w]; changed {
		delete(out.states, w) // back to what is saved
	} else {
		out.states[w] = l.symbol
	}
	if holds {
		at := t.Time
		if l.live {
			at = t.Received // its time is only the minute
		}
		a := alert.New(w.rule, l.symbol, at, w.rule.Values(l))
		if l.live {
			a.ReceivedAt = t.Received
		}
		out.received = append(out.received, t.Received)
		out.Alerts = append(out.Alerts, a)
	}
}

// merge puts candles from the API in front of the ones built from this session's ticks. An indicator that needs more
// than the requested number, because its rule was added after the request, keeps waiting for a longer history.
func (l *lane) merge(s *series, fetched []candle.Candle, requested int) error {
	merged := make([]candle.Candle, 0, len(fetched)+len(s.closed))
	for _, c := range fetched {
		if c.Start.Before(s.ownFrom) {
			merged = append(merged, c)
		}
	}
	for _, c := range s.closed {
		if !c.Start.Before(s.ownFrom) {
			merged = append(merged, c)
		}
	}
	s.closed = merged
	for _, ind := range l.indicators {
		if ind.series != s {
			continue
		}
		if err := ind.rebuild(); err != nil {
			return err
		}
		ind.pending = ind.spec.History()+extraCandles > requested
		s.needWarmup = s.needWarmup || ind.pending
	}
	return nil
}

// extraCandles are requested on top of what the indicators need: the latest candle may be open or already our own.
const extraCandles = 2

// warmups returns the history requests that are due.
func (l *lane) warmups() []stream.Warmup {
	var out []stream.Warmup
	for _, s := range l.series {
		if !l.live || !s.needWarmup || s.warming {
			continue
		}
		count := 0
		for _, ind := range l.indicators {
			if ind.series == s {
				count = max(count, ind.spec.History())
			}
		}
		s.needWarmup, s.warming = false, true
		out = append(out, stream.Warmup{Symbol: l.symbol, Interval: s.interval, Count: count + extraCandles, Before: s.ownFrom})
	}
	return out
}
