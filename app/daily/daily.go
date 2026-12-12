// Package daily holds the types shared by the parts that check rules on daily candles.
package daily

import (
	"time"

	"alert-engine/app/alert"
	"alert-engine/app/rule"
)

// Dataset is what is known about one symbol: closed daily candles, oldest first, and values that go with them.
type Dataset struct {
	Symbol string
	Dates  []string
	// Columns holds one value per date for every operand that changes daily.
	Columns map[string][]Value
	// Fields holds fundamentals, which have only a current value.
	Fields map[string]Value
	// Problems says why the API refused an operand, whose values are then missing.
	Problems map[string]string
	// Expires is when newer data may be available.
	Expires time.Time
}

// Value is a number that may be missing.
type Value struct {
	Number float64
	OK     bool
}

// At returns the operand values as of the candle at index i.
func (d *Dataset) At(i int) rule.Env { return day{d, i} }

type day struct {
	data *Dataset
	i    int
}

// Lookup implements rule.Env.
func (d day) Lookup(key string) rule.Pair {
	if f, ok := d.data.Fields[key]; ok {
		return rule.Pair{Cur: f.Number, Prev: f.Number, HasCur: f.OK, HasPrev: f.OK}
	}
	column, ok := d.data.Columns[key]
	if !ok {
		return rule.Pair{}
	}
	p := rule.Pair{Cur: column[d.i].Number, HasCur: column[d.i].OK}
	if d.i > 0 {
		p.Prev, p.HasPrev = column[d.i-1].Number, column[d.i-1].OK
	}
	return p
}

// Firing is a candle on which a rule's condition became true.
type Firing struct {
	Symbol string
	Date   string
	Values map[string]any
}

// Run checks a rule on the candles from index from to the last one. It starts with the given state and returns the
// final one. Backtests and the daily worker both use it, so they cannot disagree.
func (d *Dataset) Run(r *rule.Rule, from int, active bool) ([]Firing, bool) {
	var firings []Firing
	for i := from; i < len(d.Dates); i++ {
		env := d.At(i)
		holds := r.Condition.Eval(env)
		if holds && !active {
			firings = append(firings, Firing{d.Symbol, d.Dates[i], r.Values(env)})
		}
		active = holds
	}
	return firings, active
}

// News is a press release.
type News struct {
	ID    string    `json:"id"`
	Time  time.Time `json:"datetime"`
	Title string    `json:"title"`
}

// State is a daily rule's saved state for one symbol.
type State struct {
	RuleID, Symbol string
	Active         bool
	LastCandle     string
}

// Changes is the outcome of checking one symbol. It is saved as a whole or not at all.
type Changes struct {
	States []State
	Alerts []alert.Alert
}
