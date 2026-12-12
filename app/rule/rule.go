// Package rule defines alert rules: their format, validation and evaluation.
package rule

import (
	"encoding/json"
	"errors"
	"strings"
	"time"

	"alert-engine/app/candle"
)

// ErrNotFound is returned when a user has no such rule.
var ErrNotFound = errors.New("rule not found")

// EvalPrefix marks symbols that only get ticks from POST /eval/ticks.
const EvalPrefix = "EVAL:"

// IsEval reports whether the symbol exists only for POST /eval/ticks.
func IsEval(symbol string) bool { return strings.HasPrefix(symbol, EvalPrefix) }

// Rule is a validated rule.
type Rule struct {
	ID        string
	UserID    string
	Name      string
	Symbols   []string
	Condition Condition
	// Source is the condition as the user wrote it.
	Source    json.RawMessage
	CreatedAt time.Time
}

// Daily reports whether the rule is checked on daily candles instead of on every tick.
func (r *Rule) Daily() bool {
	for _, o := range r.Operands() {
		if o.daily() {
			return true
		}
	}
	return false
}

// Operands returns every distinct operand of the condition that needs market data.
func (r *Rule) Operands() []Operand {
	seen := map[string]bool{}
	var out []Operand
	r.Condition.visit(func(o Operand) {
		if o.Kind != KindValue && !seen[o.Key] {
			seen[o.Key] = true
			out = append(out, o)
		}
	})
	return out
}

// OnNews reports whether the rule waits for news items.
func (r *Rule) OnNews() bool {
	for _, o := range r.Operands() {
		if o.Kind == KindNews {
			return true
		}
	}
	return false
}

// Values returns the known operand values, for the alert.
func (r *Rule) Values(env Env) map[string]any {
	values := map[string]any{}
	for _, o := range r.Operands() {
		if p := o.resolve(env); p.HasCur && o.Kind != KindNews {
			values[o.Key] = p.Cur
		}
	}
	return values
}

// intervals lists the intervals accepted in rules, for error messages.
func intervals() string {
	return strings.Join(candle.StreamIntervals(), ", ") + " (stream) or " + candle.Daily + " (daily)"
}
