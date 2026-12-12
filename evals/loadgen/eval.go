package main

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"
)

// request is one POST /eval/ticks.
type request struct {
	body  []byte
	ticks []int
}

// floodEval sends all ticks. Each sender has its own symbols, so a symbol's ticks stay in order.
func floodEval(ctx context.Context, o options, e *engine, ticks []tick) error {
	plans := make([][]request, o.parallel)
	total := 0
	for sender := range plans {
		var mine []int
		for i, t := range ticks {
			if t.symbol%o.parallel == sender {
				mine = append(mine, i)
			}
		}
		for len(mine) > 0 {
			n := min(o.batch, len(mine))
			plans[sender] = append(plans[sender], newRequest(ticks, mine[:n]))
			mine = mine[n:]
			total++
		}
	}

	var done, uncertain atomic.Int64
	flood, cancel := context.WithCancel(ctx)
	defer cancel()
	killed := make(chan error, 1)
	go func() { killed <- killDuring(flood, o.kills, total, &done, e) }()

	began := time.Now()
	group, gctx := errgroup.WithContext(ctx)
	for _, plan := range plans {
		group.Go(func() error {
			for _, r := range plan {
				if err := send(gctx, o, e, r, ticks, &uncertain); err != nil {
					return err
				}
				done.Add(1)
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return err
	}
	took := time.Since(began)
	if err := <-killed; err != nil {
		return err
	}
	fmt.Printf("%d ticks in %.2f s: %.0f ticks a second, in %d requests of up to %d, %d at a time\n",
		len(ticks), took.Seconds(), float64(len(ticks))/took.Seconds(), total, o.batch, o.parallel)
	if o.kills > 0 {
		fmt.Printf("kill -9 %d times; %d requests had been saved although the answer was lost\n", o.kills, uncertain.Load())
	}
	return nil
}

func newRequest(ticks []tick, indexes []int) request {
	var b strings.Builder
	b.WriteString(`{"ticks":[`)
	for n, i := range indexes {
		if n > 0 {
			b.WriteByte(',')
		}
		t := ticks[i]
		_, _ = fmt.Fprintf(&b, `{"symbol":%q,"price":%v,"timestamp":%q}`, symbolName("eval", t.symbol), t.price, t.at.Format(time.RFC3339))
	}
	b.WriteString(`]}`)
	return request{[]byte(b.String()), indexes}
}

// send posts a request until the engine has it. After a kill nobody knows whether the last request was saved, so it is
// sent again: the engine either takes it, or refuses it because its ticks are older than what it has saved.
func send(ctx context.Context, o options, e *engine, r request, ticks []tick, uncertain *atomic.Int64) error {
	now := time.Now()
	for _, i := range r.ticks {
		ticks[i].sent = now
	}
	for attempt := 0; ; attempt++ {
		status, data, err := e.call(ctx, http.MethodPost, "/eval/ticks", r.body)
		switch {
		case err == nil && status == http.StatusOK:
			return nil
		case err == nil && attempt > 0 && strings.Contains(string(data), "is before the previous tick"):
			uncertain.Add(1)
			return nil
		case err == nil:
			return fmt.Errorf("POST /eval/ticks: %d %.200s", status, data)
		case o.kills == 0 || attempt > 2000 || ctx.Err() != nil:
			return fmt.Errorf("POST /eval/ticks: %w", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// killDuring kills the engine at even distances through the flood and starts it again.
func killDuring(ctx context.Context, kills, total int, done *atomic.Int64, e *engine) error {
	for n := 1; n <= kills; n++ {
		for done.Load() < int64(total*n/(kills+1)) {
			if ctx.Err() != nil {
				return nil
			}
			time.Sleep(time.Millisecond)
		}
		at := done.Load()
		e.kill()
		began := time.Now()
		if err := e.start(ctx); err != nil {
			return err
		}
		fmt.Printf("kill -9 after %d of %d requests; answering again after %v\n", at, total, time.Since(began).Round(time.Millisecond))
	}
	return nil
}
