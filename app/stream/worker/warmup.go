package worker

import (
	"context"
	"log/slog"
	"time"

	"golang.org/x/sync/errgroup"

	"alert-engine/app/candle"
	"alert-engine/app/stream"
)

const (
	warmupWorkers = 8
	// settleTime is how long after a candle closes the API has it. Measured: 16 to 21 seconds.
	settleTime = 25 * time.Second
	// After that a missing candle is looked for a few more times. An illiquid symbol may really have none.
	lateCandleRetries = 2
	lateCandleDelay   = 5 * time.Second
	failureDelay      = 5 * time.Second
)

// WarmupEngine asks for candle history.
type WarmupEngine interface {
	Warmups() <-chan stream.Warmup
	Merge(ctx context.Context, w stream.Warmup, candles []candle.Candle) error
	WarmupFailed(w stream.Warmup)
}

// CandleSource returns closed candles, oldest first.
type CandleSource interface {
	Candles(ctx context.Context, symbol, interval string, count int) ([]candle.Candle, error)
}

// Warmup serves the engine's requests for history.
type Warmup struct {
	engine WarmupEngine
	source CandleSource
}

// NewWarmup returns a warm-up worker.
func NewWarmup(engine WarmupEngine, source CandleSource) *Warmup { return &Warmup{engine, source} }

// Run works until ctx is cancelled.
func (w *Warmup) Run(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	for range warmupWorkers {
		group.Go(func() error {
			for {
				select {
				case <-ctx.Done():
					return nil
				case request := <-w.engine.Warmups():
					w.serve(ctx, request)
				}
			}
		})
	}
	return group.Wait()
}

func (w *Warmup) serve(ctx context.Context, request stream.Warmup) {
	candles, err := w.fetch(ctx, request)
	if err == nil {
		err = w.engine.Merge(ctx, request, candles)
	}
	if err == nil || ctx.Err() != nil {
		return
	}
	slog.Error("could not warm up indicators", "symbol", request.Symbol, "interval", request.Interval, "error", err)
	time.AfterFunc(failureDelay, func() { w.engine.WarmupFailed(request) })
}

func (w *Warmup) fetch(ctx context.Context, request stream.Warmup) ([]candle.Candle, error) {
	length, _ := candle.StreamInterval(request.Interval) // the engine only asks for intervals it supports
	if err := sleep(ctx, settleTime-time.Since(request.Before)); err != nil {
		return nil, err
	}
	for attempt := 0; ; attempt++ {
		candles, err := w.source.Candles(ctx, request.Symbol, request.Interval, request.Count)
		if err != nil {
			return nil, err
		}
		complete := len(candles) > 0 && !candles[len(candles)-1].Start.Before(request.Before.Add(-length))
		if complete || attempt == lateCandleRetries {
			return candles, nil
		}
		if err := sleep(ctx, lateCandleDelay); err != nil {
			return nil, err
		}
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}
