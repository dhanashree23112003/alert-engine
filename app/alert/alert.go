// Package alert defines fired alerts.
package alert

import (
	"crypto/rand"
	"time"

	"alert-engine/app/rule"
)

// Alert is one firing of a rule for one symbol.
type Alert struct {
	ID          string
	RuleID      string
	UserID      string
	Symbol      string
	TriggeredAt time.Time
	// ReceivedAt is when the live tick arrived, or zero. The stream rounds tick times down to the minute, so this is
	// what DetectedAt has to be compared with to see how fast the engine is.
	ReceivedAt time.Time
	DetectedAt time.Time
	Values     map[string]any
	// Event identifies what fired the rule, if that must not fire it twice, for example a news item.
	Event string
}

// New creates an alert for a rule that fired. DetectedAt is set when it is saved.
func New(r *rule.Rule, symbol string, at time.Time, values map[string]any) Alert {
	return Alert{ID: "a_" + rand.Text(), RuleID: r.ID, UserID: r.UserID, Symbol: symbol, TriggeredAt: at, Values: values}
}
