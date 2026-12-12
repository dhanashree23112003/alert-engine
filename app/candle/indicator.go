package candle

import (
	"fmt"
	"math"
)

// MaxPeriod bounds the periods of incrementally computed indicators, and so the candle history kept for them.
const MaxPeriod = 300

// HistoryLimit is how many closed candles are enough to warm up any supported indicator.
const HistoryLimit = 10*MaxPeriod + 1

// Indicator is updated once per closed candle.
type Indicator interface {
	// Update takes the close of the next candle.
	Update(close float64)
	// Value returns one output by its API name. It is false while the indicator is warming up.
	Value(output string) (float64, bool)
}

// Spec describes an indicator with all of its defaults filled in.
type Spec struct {
	Name   string
	Period int
	Fast   int
	Slow   int
	Signal int
	StdDev float64
}

type definition struct {
	build func(Spec) Indicator
	// history is how many candles make the value independent of where the series starts.
	history func(Spec) int
}

var definitions = map[string]definition{
	"sma":    {func(s Spec) Indicator { return newSMA(s.Period) }, windowHistory},
	"ema":    {func(s Spec) Indicator { return newEMA(s.Period) }, recursiveHistory},
	"rsi":    {func(s Spec) Indicator { return &rsi{period: s.Period} }, recursiveHistory},
	"roc":    {func(s Spec) Indicator { return &roc{window: newWindow(s.Period + 1)} }, windowHistory},
	"bbands": {func(s Spec) Indicator { return &bbands{window: newWindow(s.Period), dev: s.StdDev} }, windowHistory},
	"macd": {func(s Spec) Indicator {
		return &macd{fast: newEMA(s.Fast), slow: newEMA(s.Slow), signal: newEMA(s.Signal), slowPeriod: s.Slow, fastPeriod: s.Fast}
	}, func(s Spec) int { return 10 * max(s.Slow, s.Signal) }},
}

func windowHistory(s Spec) int    { return s.Period + 1 }
func recursiveHistory(s Spec) int { return 10 * s.Period }

// Incremental reports whether the engine computes this indicator itself.
func Incremental(name string) bool {
	_, ok := definitions[name]
	return ok
}

// New builds an empty indicator.
func New(s Spec) (Indicator, error) {
	d, ok := definitions[s.Name]
	if !ok {
		return nil, fmt.Errorf("indicator %q is not computed incrementally", s.Name)
	}
	return d.build(s), nil
}

// History returns how many closed candles the indicator needs before its value can be trusted.
func (s Spec) History() int {
	return definitions[s.Name].history(s)
}

// round drops the noise of binary arithmetic: digits beyond the 12th, counted from the size of the prices involved.
// Without it an average of equal prices could differ from that price, and price > sma would be true at random.
func round(v, size float64) float64 {
	if size == 0 {
		return v
	}
	digits := 11 - math.Floor(math.Log10(math.Abs(size)))
	if digits < 0 || digits > 300 {
		return v
	}
	scale := math.Pow(10, digits)
	return math.Round(v*scale) / scale
}

// window is a ring buffer of the latest closes.
type window struct {
	values []float64
	next   int
	full   bool
}

func newWindow(size int) window { return window{values: make([]float64, size)} }

func (w *window) push(v float64) {
	w.values[w.next] = v
	w.next++
	if w.next == len(w.values) {
		w.next, w.full = 0, true
	}
}

// oldest is only meaningful once the window is full.
func (w *window) oldest() float64 { return w.values[w.next] }

// mean is summed afresh rather than kept as a running total, which would drift over a long run.
func (w *window) mean() float64 {
	sum := 0.0
	for _, v := range w.values {
		sum += v
	}
	mean := sum / float64(len(w.values))
	return round(mean, mean)
}

type sma struct{ window }

func newSMA(period int) *sma { return &sma{newWindow(period)} }

func (s *sma) Update(v float64) { s.push(v) }

func (s *sma) Value(string) (float64, bool) {
	if !s.full {
		return 0, false
	}
	return s.mean(), true
}

// ema is seeded with the simple average of its first period values.
type ema struct {
	period int
	count  int
	value  float64
}

func newEMA(period int) *ema { return &ema{period: period} }

func (e *ema) Update(v float64) {
	if e.count < e.period {
		e.count++
		e.value += (v - e.value) / float64(e.count)
		return
	}
	e.value += (v - e.value) * 2 / float64(e.period+1)
}

func (e *ema) Value(string) (float64, bool) {
	return round(e.value, e.value), e.count >= e.period
}

// rsi uses Wilder's smoothing.
type rsi struct {
	period  int
	started bool
	last    float64
	count   int
	gain    float64
	loss    float64
}

func (r *rsi) Update(v float64) {
	if !r.started {
		r.started, r.last = true, v
		return
	}
	change := v - r.last
	r.last = v
	if r.count < r.period {
		r.count++
	}
	n := float64(r.count)
	r.gain += (math.Max(change, 0) - r.gain) / n
	r.loss += (math.Max(-change, 0) - r.loss) / n
}

func (r *rsi) Value(string) (float64, bool) {
	if r.count < r.period {
		return 0, false
	}
	if r.gain+r.loss == 0 {
		return 0, true // the API reports 0 for a flat series
	}
	return round(100*r.gain/(r.gain+r.loss), 100), true
}

type roc struct{ window }

func (r *roc) Update(v float64) { r.push(v) }

func (r *roc) Value(string) (float64, bool) {
	if !r.full || r.oldest() == 0 {
		return 0, false
	}
	latest := r.values[(r.next+len(r.values)-1)%len(r.values)]
	return round((latest/r.oldest()-1)*100, 100), true
}

type bbands struct {
	window
	dev float64
}

func (b *bbands) Update(v float64) { b.push(v) }

func (b *bbands) Value(output string) (float64, bool) {
	if !b.full {
		return 0, false
	}
	mean := b.mean()
	if output == "middle_band" {
		return mean, true
	}
	sum := 0.0
	for _, v := range b.values {
		sum += (v - mean) * (v - mean)
	}
	width := b.dev * math.Sqrt(sum/float64(len(b.values)))
	if output == "lower_band" {
		return round(mean-width, mean), true
	}
	return round(mean+width, mean), true
}

type macd struct {
	fast, slow, signal     *ema
	fastPeriod, slowPeriod int
	count                  int
}

func (m *macd) Update(v float64) {
	m.count++
	// Both averages start on the same candle, as in TA-Lib: the fast one skips the candles only the slow one needs.
	if m.count > m.slowPeriod-m.fastPeriod {
		m.fast.Update(v)
	}
	m.slow.Update(v)
	if line, ok := m.line(); ok {
		m.signal.Update(line)
	}
}

func (m *macd) line() (float64, bool) {
	return m.fast.value - m.slow.value, m.slow.count >= m.slow.period
}

func (m *macd) Value(output string) (float64, bool) {
	line, ok := m.line()
	signal, signalOK := m.signal.value, m.signal.count >= m.signal.period
	switch output {
	case "macd_signal":
		return round(signal, m.slow.value), signalOK
	case "macd_hist":
		return round(line-signal, m.slow.value), signalOK
	default:
		return round(line, m.slow.value), ok
	}
}
