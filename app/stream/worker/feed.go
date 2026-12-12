// Package worker feeds the stream engine: live prices and the history to warm up indicators.
package worker

import (
	"context"
	"errors"
	"hash/fnv"
	"log/slog"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"

	"alert-engine/app/stream"
	"alert-engine/app/twelvedata"
)

const (
	heartbeatEvery = 10 * time.Second
	// silence is how long the connection may be quiet before it counts as dead. Heartbeats are answered, so a
	// healthy one is never quiet for long.
	silence = 25 * time.Second
	// subscribeEvery groups subscriptions. With heartbeats it stays well under 100 messages a minute.
	subscribeEvery = time.Second
	// subscribeBatch keeps a message far below the 1 MB limit.
	subscribeBatch = 1000
	maxBackoff     = 5 * time.Second

	dispatchers = 8
	queueSize   = 4096
	batchSize   = 256
)

// Engine checks live ticks.
type Engine interface {
	Apply(ctx context.Context, ticks []stream.Tick) error
	LiveSymbols() []string
	Changed() <-chan struct{}
	Disconnected()
}

// Feed keeps the WebSocket connected and passes prices to the engine.
type Feed struct {
	engine Engine
	dial   func(context.Context) (*twelvedata.Socket, error)
	queues []chan stream.Tick
}

// NewFeed returns a feed that opens connections with dial.
func NewFeed(engine Engine, dial func(context.Context) (*twelvedata.Socket, error)) *Feed {
	f := &Feed{engine: engine, dial: dial, queues: make([]chan stream.Tick, dispatchers)}
	for i := range f.queues {
		f.queues[i] = make(chan stream.Tick, queueSize)
	}
	return f
}

// Run works until ctx is cancelled. It connects again whenever the connection is lost.
func (f *Feed) Run(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	for _, q := range f.queues {
		group.Go(func() error { f.dispatch(ctx, q); return nil })
	}
	group.Go(func() error { f.stayConnected(ctx); return nil })
	return group.Wait()
}

func (f *Feed) stayConnected(ctx context.Context) {
	backoff := 250 * time.Millisecond
	for ctx.Err() == nil {
		if len(f.engine.LiveSymbols()) == 0 {
			select {
			case <-ctx.Done():
			case <-f.engine.Changed():
			}
			continue
		}
		started := time.Now()
		err := f.connection(ctx)
		f.engine.Disconnected()
		if ctx.Err() != nil {
			return
		}
		if time.Since(started) > time.Minute {
			backoff = 250 * time.Millisecond
		}
		slog.Warn("price stream lost, connecting again", "error", err, "in", backoff)
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

// connection runs one connection until it fails.
func (f *Feed) connection(ctx context.Context) error {
	socket, err := f.dial(ctx)
	if err != nil {
		return err
	}
	defer socket.Close()
	slog.Info("price stream connected")

	group, ctx := errgroup.WithContext(ctx)
	subscribed := newSubscriptions()
	group.Go(func() error { return f.read(ctx, socket, subscribed) })
	group.Go(func() error { return f.subscribe(ctx, socket, subscribed) })
	group.Go(func() error {
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(heartbeatEvery):
				if err := socket.Heartbeat(ctx); err != nil {
					return err
				}
			}
		}
	})
	return group.Wait()
}

// subscribe keeps the subscriptions equal to the symbols that have rules.
func (f *Feed) subscribe(ctx context.Context, socket *twelvedata.Socket, subscribed *subscriptions) error {
	for {
		wanted := f.engine.LiveSymbols()
		added, removed := subscribed.update(wanted)
		for chunk := range slices.Chunk(added, subscribeBatch) {
			if err := socket.Subscribe(ctx, chunk); err != nil {
				return err
			}
		}
		for chunk := range slices.Chunk(removed, subscribeBatch) {
			if err := socket.Unsubscribe(ctx, chunk); err != nil {
				return err
			}
		}
		if len(added)+len(removed) > 0 {
			slog.Info("subscriptions changed", "added", len(added), "removed", len(removed), "total", len(wanted))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(subscribeEvery):
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.engine.Changed():
		}
	}
}

func (f *Feed) read(ctx context.Context, socket *twelvedata.Socket, subscribed *subscriptions) error {
	for {
		event, err := socket.Read(ctx, silence)
		if err != nil {
			return err
		}
		if event.Price == nil {
			if len(event.Refused) > 0 {
				slog.Warn("price stream refused symbols", "status", event.Status, "symbols", event.Refused)
			}
			continue
		}
		p, received := event.Price, time.Now()
		// A rule may name the exchange, as in RY:TSX, while the event carries it separately.
		for _, symbol := range []string{p.Symbol, p.Symbol + ":" + p.Exchange} {
			if !subscribed.has(symbol) {
				continue
			}
			select {
			case f.queue(symbol) <- stream.Tick{Symbol: symbol, Price: p.Price, Time: p.Time, Received: received}:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}

// queue always returns the same queue for a symbol, so its ticks stay in order.
func (f *Feed) queue(symbol string) chan stream.Tick {
	h := fnv.New32a()
	_, _ = h.Write([]byte(symbol)) // never fails
	return f.queues[h.Sum32()%uint32(len(f.queues))]
}

// dispatch passes ticks to the engine. Whatever has queued up goes in one batch, so a burst shares one commit.
func (f *Feed) dispatch(ctx context.Context, queue <-chan stream.Tick) {
	batch := make([]stream.Tick, 0, batchSize)
	for {
		batch = batch[:0]
		select {
		case <-ctx.Done():
			return
		case t := <-queue:
			batch = append(batch, t)
		}
	fill:
		for len(batch) < batchSize {
			select {
			case t := <-queue:
				batch = append(batch, t)
			default:
				break fill
			}
		}
		if err := f.engine.Apply(ctx, batch); err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("live ticks were not applied", "ticks", len(batch), "error", err)
		}
	}
}
