// Package stats counts what the stream engine does, for GET /stats.
package stats

import (
	"math/bits"
	"sync"
	"sync/atomic"
	"time"
)

// Stats collects numbers since the start of the process. Counters are updated per tick, the rest once per batch.
type Stats struct {
	Received atomic.Int64 // ticks that arrived over the WebSocket or POST /eval/ticks
	Applied  atomic.Int64 // ticks checked and saved
	Dropped  atomic.Int64 // live ticks given up: no room in the queue, or not saved in time
	Waits    atomic.Int64 // how often the WebSocket reader had to wait for room in a queue
	Alerts   atomic.Int64
	Batch    atomic.Int64 // size of the latest batch
	MaxBatch atomic.Int64

	Commit    Latency // from handing a batch to the database until it is saved, including the wait for other writers
	Detection Latency // from the arrival of a tick until its alert is saved
	Rate      Rate
}

// Saved records a saved batch.
func (s *Stats) Saved(now time.Time, ticks, alerts int) {
	n := int64(ticks)
	s.Applied.Add(n)
	s.Alerts.Add(int64(alerts))
	s.Batch.Store(n)
	for {
		biggest := s.MaxBatch.Load()
		if n <= biggest || s.MaxBatch.CompareAndSwap(biggest, n) {
			break
		}
	}
	s.Rate.add(now, n)
}

// rateSeconds is how many whole seconds the rate is averaged over.
const rateSeconds = 5

// Rate counts events per second.
type Rate struct {
	mu    sync.Mutex
	slots [rateSeconds + 1]struct{ second, count int64 }
}

func (r *Rate) add(now time.Time, n int64) {
	second := now.Unix()
	r.mu.Lock()
	defer r.mu.Unlock()
	slot := &r.slots[second%int64(len(r.slots))]
	if slot.second != second {
		slot.second, slot.count = second, 0
	}
	slot.count += n
}

// PerSecond is the average over the last whole seconds.
func (r *Rate) PerSecond(now time.Time) float64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var sum int64
	for _, slot := range r.slots {
		if age := now.Unix() - slot.second; age >= 1 && age <= rateSeconds {
			sum += slot.count
		}
	}
	return float64(sum) / rateSeconds
}

// window is the shortest time that percentiles cover. The longest is twice that.
const window = 30 * time.Second

// Latency is a histogram of recent durations. Its buckets are at most 1/16 wide, so percentiles are up to 6% too high.
// Without new durations it keeps the latest ones.
type Latency struct {
	mu        sync.Mutex
	started   time.Time
	cur, prev histogram
}

type histogram struct {
	count   uint64
	max     time.Duration
	buckets [976]uint64
}

// Observe adds durations measured at now.
func (l *Latency) Observe(now time.Time, durations ...time.Duration) {
	if len(durations) == 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if age := now.Sub(l.started); age >= window {
		l.prev = l.cur
		if age >= 2*window {
			l.prev = histogram{}
		}
		l.cur, l.started = histogram{}, now
	}
	for _, d := range durations {
		l.cur.count++
		l.cur.max = max(l.cur.max, d)
		l.cur.buckets[bucket(d)]++
	}
}

// bucket groups microseconds: exact below 32, then 16 buckets for every doubling.
func bucket(d time.Duration) int {
	v := uint64(max(d.Microseconds(), 0))
	if v < 32 {
		return int(v)
	}
	shift := bits.Len64(v) - 5
	return 16*shift + int(v>>shift)
}

// upper is the longest duration in a bucket.
func upper(b int) time.Duration {
	if b < 32 {
		return time.Duration(b) * time.Microsecond
	}
	shift := b/16 - 1
	return time.Duration(uint64(b%16+17)<<shift-1) * time.Microsecond
}

// Percentiles are in milliseconds.
type Percentiles struct {
	P50   float64 `json:"p50"`
	P99   float64 `json:"p99"`
	Max   float64 `json:"max"`
	Count uint64  `json:"count"`
}

// Percentiles returns nil if nothing was measured yet.
func (l *Latency) Percentiles() *Percentiles {
	l.mu.Lock()
	defer l.mu.Unlock()
	total := l.cur.count + l.prev.count
	if total == 0 {
		return nil
	}
	longest := max(l.cur.max, l.prev.max)
	at := func(percent uint64) float64 {
		rank, seen := (total*percent+99)/100, uint64(0)
		for b := range l.cur.buckets {
			if seen += l.cur.buckets[b] + l.prev.buckets[b]; seen >= rank {
				return millis(min(upper(b), longest))
			}
		}
		return millis(longest)
	}
	return &Percentiles{P50: at(50), P99: at(99), Max: millis(longest), Count: total}
}

func millis(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }
