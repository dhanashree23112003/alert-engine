package service_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"alert-engine/app/alert"
	alerts "alert-engine/app/alert/repository"
	"alert-engine/app/candle"
	"alert-engine/app/rule"
	rules "alert-engine/app/rule/repository"
	ruleservice "alert-engine/app/rule/service"
	"alert-engine/app/storage"
	"alert-engine/app/stream"
	"alert-engine/app/stream/repository"
	"alert-engine/app/stream/service"
)

var start = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

// bench is an engine on a database file, which survives a restart of the engine.
type bench struct {
	t      *testing.T
	path   string
	db     *storage.DB
	engine *service.Engine
	rules  *ruleservice.Service
	repo   *failing
}

// failing is the real repository with a switch to make saving fail.
type failing struct {
	*repository.Repository
	err   error
	mu    sync.Mutex
	saved stream.Changes // the latest
}

func (f *failing) Save(ctx context.Context, c stream.Changes) error {
	if f.err != nil {
		return f.err
	}
	f.mu.Lock()
	f.saved = c
	f.mu.Unlock()
	return f.Repository.Save(ctx, c)
}

func newBench(t *testing.T) *bench {
	b := &bench{t: t, path: filepath.Join(t.TempDir(), "test.db")}
	b.start()
	t.Cleanup(func() { _ = b.db.Close() })
	return b
}

func (b *bench) start() {
	b.t.Helper()
	db, err := storage.Open(b.t.Context(), b.path)
	if err != nil {
		b.t.Fatal(err)
	}
	b.db, b.repo = db, &failing{Repository: repository.New(db)}
	b.engine = service.New(b.repo)
	b.rules = ruleservice.New(rules.New(db), b.engine, nil)
	if _, err := b.rules.Load(b.t.Context()); err != nil {
		b.t.Fatal(err)
	}
}

// restart drops everything in memory, as kill -9 does.
func (b *bench) restart() {
	b.t.Helper()
	if err := b.db.Close(); err != nil {
		b.t.Fatal(err)
	}
	b.start()
}

func (b *bench) rule(symbol, condition string) *rule.Rule {
	b.t.Helper()
	r, err := b.rules.Create(b.t.Context(), "u", fmt.Appendf(nil, `{"symbols": [%q], "condition": %s}`, symbol, condition))
	if err != nil {
		b.t.Fatal(err)
	}
	return r
}

// tick applies prices one second apart, starting at the given second.
func (b *bench) tick(symbol string, second int, prices ...float64) {
	b.t.Helper()
	var batch []stream.Tick
	for i, p := range prices {
		batch = append(batch, stream.Tick{Symbol: symbol, Price: p, Time: start.Add(time.Duration(second+i) * time.Second)})
	}
	if err := b.engine.Apply(b.t.Context(), batch); err != nil {
		b.t.Fatal(err)
	}
}

// fired returns the seconds at which alerts were triggered.
func (b *bench) fired() []int {
	b.t.Helper()
	out := []int{}
	for _, a := range b.alerts() {
		out = append(out, int(a.TriggeredAt.Sub(start)/time.Second))
	}
	return out
}

func (b *bench) alerts() []alert.Alert {
	b.t.Helper()
	found, err := alerts.New(b.db).Since(b.t.Context(), "u", time.Time{})
	if err != nil {
		b.t.Fatal(err)
	}
	return found
}

func (b *bench) want(seconds ...int) {
	b.t.Helper()
	if got := b.fired(); !slices.Equal(got, seconds) {
		b.t.Errorf("fired at %v, want %v", got, seconds)
	}
}

const above100 = `{"left": {"price": {}}, "op": "gt", "right": {"value": 100}}`

func smaRule(interval string) string {
	return `{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "` + interval + `", "time_period": 2}}}`
}

func TestFiresOnceAndAgainAfterFalse(t *testing.T) {
	b := newBench(t)
	b.rule("EVAL:A", above100)
	b.tick("EVAL:A", 0, 101, 102, 100, 101, 99, 103)
	b.want(0, 3, 5)
}

func TestRestartNeitherRepeatsNorForgets(t *testing.T) {
	b := newBench(t)
	b.rule("EVAL:A", above100)
	b.rule("EVAL:A", `{"left": {"price": {}}, "op": "crosses_below", "right": {"value": 100}}`)
	b.tick("EVAL:A", 0, 101)
	b.restart()
	b.tick("EVAL:A", 1, 102) // still above: no repeat
	b.want(0)
	b.restart()
	b.tick("EVAL:A", 2, 99) // the previous tick was before the restart
	b.want(0, 2)
	b.restart()
	b.tick("EVAL:A", 3, 101) // it was false, so it fires again
	b.want(0, 2, 3)
}

func TestBatchSavesOnlyWhatChanged(t *testing.T) {
	b := newBench(t)
	b.rule("EVAL:A", above100)
	saves := func(candles, states, alerts int) {
		t.Helper()
		s := b.repo.saved
		if len(s.Last) != 1 || len(s.Candles) != candles || len(s.States) != states || len(s.Alerts) != alerts {
			t.Errorf("saved %d last ticks, %d candles, %d states, %d alerts; want 1, %d, %d, %d",
				len(s.Last), len(s.Candles), len(s.States), len(s.Alerts), candles, states, alerts)
		}
	}
	b.tick("EVAL:A", 0, 99, 98, 99)
	saves(0, 0, 0)
	b.tick("EVAL:A", 3, 101, 99, 102, 99) // fires twice but ends as it was
	saves(0, 0, 2)
	b.restart()
	b.tick("EVAL:A", 7, 101, 102)
	saves(0, 1, 1)
	b.tick("EVAL:A", 9, 99, 101) // fires again and is still active
	saves(0, 0, 1)
	b.restart()
	b.tick("EVAL:A", 60, 102) // no repeat after a restart; the 1min candle closes
	saves(1, 0, 0)
	b.want(3, 5, 7, 10)
}

func TestCandlesCloseOnTheFirstTickOfTheNextInterval(t *testing.T) {
	b := newBench(t)
	b.rule("EVAL:A", smaRule("1min"))
	// Closes 10 and 20 give an average of 15, known from the first tick of the third minute.
	b.tick("EVAL:A", 0, 12, 10)
	b.tick("EVAL:A", 60, 30, 20)
	b.want()
	b.restart() // the candles so far must survive, including the open one
	b.tick("EVAL:A", 120, 16)
	b.want(120)
	// Minutes without ticks have no candle: the closes are now 20 and 16.
	b.tick("EVAL:A", 600, 18)
	b.tick("EVAL:A", 601, 18.1)
	b.want(120, 601)
}

func TestRejectedBatchChangesNothing(t *testing.T) {
	b := newBench(t)
	b.rule("EVAL:A", above100)
	b.rule("EVAL:B", above100)
	b.tick("EVAL:A", 10, 99)
	err := b.engine.Apply(t.Context(), []stream.Tick{
		{Symbol: "EVAL:B", Price: 101, Time: start},
		{Symbol: "EVAL:A", Price: 101, Time: start.Add(10 * time.Second)}, // an equal time is fine
		{Symbol: "EVAL:A", Price: 101, Time: start.Add(9 * time.Second)},
	})
	var invalid *rule.ValidationError
	if !errors.As(err, &invalid) {
		t.Fatalf("got %v, want a validation error", err)
	}
	b.want()
	b.tick("EVAL:B", 0, 101) // would be too old had the batch been applied
	b.want(0)
}

func TestFailedSaveChangesNothing(t *testing.T) {
	b := newBench(t)
	b.rule("EVAL:A", above100)
	b.repo.err = errors.New("disk full")
	if err := b.engine.Apply(t.Context(), []stream.Tick{{Symbol: "EVAL:A", Price: 101, Time: start.Add(time.Minute)}}); err == nil {
		t.Fatal("the error was lost")
	}
	b.repo.err = nil
	b.tick("EVAL:A", 0, 101)
	b.want(0)
}

func TestDeletedRuleStopsFiring(t *testing.T) {
	b := newBench(t)
	r := b.rule("EVAL:A", above100)
	b.tick("EVAL:A", 0, 101, 99)
	if err := b.rules.Delete(t.Context(), "u", r.ID); err != nil {
		t.Fatal(err)
	}
	b.tick("EVAL:A", 2, 101)
	b.want(0)
	if err := b.rules.Delete(t.Context(), "u", r.ID); !errors.Is(err, rule.ErrNotFound) {
		t.Errorf("deleting twice: %v, want not found", err)
	}
}

func warmup(t *testing.T, b *bench) stream.Warmup {
	t.Helper()
	select {
	case w := <-b.engine.Warmups():
		return w
	default:
		t.Fatal("no history was requested")
		return stream.Warmup{}
	}
}

func TestLiveSymbolWaitsForItsHistory(t *testing.T) {
	b := newBench(t)
	b.rule("BTC/USD", smaRule("1min"))
	b.tick("BTC/USD", 125, 50) // in the candle that starts at 120
	b.want()
	w := warmup(t, b)
	if !w.Before.Equal(start.Add(2 * time.Minute)) {
		t.Errorf("history requested before %v, want the first candle of our own", w.Before)
	}
	history := []candle.Candle{{Start: start, Close: 10}, {Start: start.Add(time.Minute), Close: 20}}
	if err := b.engine.Merge(t.Context(), w, history); err != nil {
		t.Fatal(err)
	}
	b.tick("BTC/USD", 126, 14)     // average 15
	b.tick("BTC/USD", 127, 40)     // fires, and the candle closes at 40
	b.tick("BTC/USD", 180, 31, 29) // average 30: still true, then false
	b.tick("BTC/USD", 185, 31)
	b.want(127, 185)
}

func TestGapDoesNotRepeatAnAlert(t *testing.T) {
	b := newBench(t)
	b.rule("BTC/USD", smaRule("1min"))
	b.tick("BTC/USD", 125, 50)
	history := []candle.Candle{{Start: start, Close: 10}, {Start: start.Add(time.Minute), Close: 20}}
	if err := b.engine.Merge(t.Context(), warmup(t, b), history); err != nil {
		t.Fatal(err)
	}
	b.tick("BTC/USD", 126, 50)
	b.want(126)

	// Ten minutes are missing. Until they are fetched the average is unknown, which must not count as false.
	b.restart()
	b.tick("BTC/USD", 725, 50, 51)
	w := warmup(t, b)
	history = []candle.Candle{{Start: start.Add(10 * time.Minute), Close: 10}, {Start: start.Add(11 * time.Minute), Close: 20}}
	if err := b.engine.Merge(t.Context(), w, history); err != nil {
		t.Fatal(err)
	}
	b.tick("BTC/USD", 727, 52)
	b.want(126)
}

// Run with -race.
func TestConcurrentUse(t *testing.T) {
	b := newBench(t)
	var wg sync.WaitGroup
	const workers, ticks = 8, 50
	for n := range workers {
		own := fmt.Sprintf("EVAL:%d", n)
		b.rule(own, above100)
		wg.Go(func() {
			for i := range ticks {
				at := start.Add(time.Duration(i) * time.Second)
				batch := []stream.Tick{{Symbol: own, Price: 100 + float64(i%2), Time: at}, {Symbol: "EVAL:shared", Price: 1, Time: start}}
				if err := b.engine.Apply(t.Context(), batch); err != nil {
					t.Error(err)
				}
			}
		})
		wg.Go(func() {
			for range 10 {
				r := b.rule("EVAL:shared", above100)
				if err := b.rules.Delete(t.Context(), "u", r.ID); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	if got := len(b.alerts()); got != workers*ticks/2 {
		t.Errorf("%d alerts, want %d", got, workers*ticks/2)
	}
}
