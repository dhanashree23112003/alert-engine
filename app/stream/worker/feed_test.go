package worker

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"alert-engine/app/stream"
	"alert-engine/app/stream/stats"
)

// recorder is an engine that fails a number of times first.
type recorder struct {
	mu     sync.Mutex
	fail   int
	prices []float64
	stats  stats.Stats
}

func (r *recorder) Apply(_ context.Context, ticks []stream.Tick) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail > 0 {
		r.fail--
		return errors.New("database is locked")
	}
	for _, t := range ticks {
		r.prices = append(r.prices, t.Price)
	}
	return nil
}

func (r *recorder) LiveSymbols() []string    { return nil }
func (r *recorder) Changed() <-chan struct{} { return nil }
func (r *recorder) Disconnected()            {}
func (r *recorder) Stats() *stats.Stats      { return &r.stats }

func TestFailedSaveIsRepeatedInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		engine := &recorder{fail: 3}
		f := NewFeed(engine, nil)
		go f.dispatch(t.Context(), f.queue("A"))
		var want []float64
		for i := range 1000 {
			want = append(want, float64(i))
			if err := f.enqueue(t.Context(), stream.Tick{Symbol: "A", Price: float64(i)}); err != nil {
				t.Fatal(err)
			}
		}
		f.settle(t.Context())
		if !slices.Equal(engine.prices, want) {
			t.Errorf("%d ticks applied, want all %d in order", len(engine.prices), len(want))
		}
		if n := f.stats.Dropped.Load(); n != 0 {
			t.Errorf("%d ticks counted as dropped", n)
		}
	})
}

func TestBatchThatNeverSavesIsCounted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := NewFeed(&recorder{fail: 1 << 30}, nil)
		f.apply(t.Context(), make([]stream.Tick, 7))
		if n := f.stats.Dropped.Load(); n != 7 {
			t.Errorf("%d ticks counted as dropped, want 7", n)
		}
	})
}

func TestFullQueueHoldsTheReaderOnlyBriefly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := NewFeed(&recorder{}, nil) // nothing empties the queues
		for range queueSize {
			if err := f.enqueue(t.Context(), stream.Tick{Symbol: "A"}); err != nil {
				t.Fatal(err)
			}
		}
		began := time.Now()
		if err := f.enqueue(t.Context(), stream.Tick{Symbol: "A"}); err != nil {
			t.Fatal(err)
		}
		if waited := time.Since(began); waited != maxWait || waited >= silence {
			t.Errorf("the reader waited %v", waited)
		}
		if f.stats.Dropped.Load() != 1 || f.stats.Waits.Load() != 1 || f.pending.Load() != queueSize {
			t.Errorf("dropped %d, full %d, pending %d", f.stats.Dropped.Load(), f.stats.Waits.Load(), f.pending.Load())
		}
	})
}
