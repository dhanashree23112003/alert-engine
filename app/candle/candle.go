// Package candle holds candles, their intervals and the indicators computed from them.
package candle

import "time"

// Candle is a closed candle. Every supported indicator is price based, so only the close is kept.
type Candle struct {
	Start time.Time
	Close float64
}

// Daily is the interval of daily rules.
const Daily = "1day"

var streamIntervals = map[string]time.Duration{
	"1min":  time.Minute,
	"5min":  5 * time.Minute,
	"15min": 15 * time.Minute,
	"30min": 30 * time.Minute,
	"1h":    time.Hour,
}

// StreamInterval returns the length of an interval that can be built from ticks.
func StreamInterval(name string) (time.Duration, bool) {
	d, ok := streamIntervals[name]
	return d, ok
}

// StreamIntervals lists the intervals that can be built from ticks, shortest first.
func StreamIntervals() []string {
	return []string{"1min", "5min", "15min", "30min", "1h"}
}
