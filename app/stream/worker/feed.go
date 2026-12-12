// Package worker feeds the stream engine: live prices and the history to warm up indicators.
package worker

import (
	"context"
	"hash/fnv"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"alert-engine/app/stream"
	"alert-engine/app/stream/stats"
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
	// batchSize bounds a transaction. A batch is whatever has queued up, so under load commits get bigger, not more.
	batchSize = 4096
	// queueSize is how many ticks of one queue may wait while the database is slow. Together the queues hold half a
	// million ticks in about 40 MB.
	queueSize = 1 << 16
	// maxWait is how long the reader waits for room in a full queue. It must stay well below silence, because the
	// reader answers no pings meanwhile.
	maxWait = 5 * time.Second
	// A batch that could not be saved is tried again, so a database that is blocked for a while loses no ticks.
	retryFor   = time.Minute
	retryEvery = 100 * time.Millisecond
)

// Engine checks live ticks.
type Engine interface {
	Apply(ctx context.Context, ticks []stream.Tick) error
	LiveSymbols() []string
	Changed() <-chan struct{}
	Disconnected()
	Stats() *stats.Stats
}

// Feed keeps the WebSocket connected and passes prices to the engine.
type Feed struct {
	engine Engine
	stats  *stats.Stats
	dial   func(context.Context) (*twelvedata.Socket, error)
	queues []chan stream.Tick

	maxWait, retryFor time.Duration

	pending     atomic.Int64 // ticks that are queued or being applied
	state       atomic.Value // string, see stream.FeedStatus
	connections atomic.Int64
	lastTick    atomic.Int64 // Unix microseconds, 0 before the first live tick
}

// NewFeed returns a feed that opens connections with dial.
func NewFeed(engine Engine, dial func(context.Context) (*twelvedata.Socket, error)) *Feed {
	f := &Feed{
		engine: engine, stats: engine.Stats(), dial: dial, queues: make([]chan stream.Tick, dispatchers),
		maxWait: maxWait, retryFor: retryFor,
	}
	f.state.Store("off")
	for i := range f.queues {
		f.queues[i] = make(chan stream.Tick, queueSize)
	}
	return f
}

// Status describes the price stream.
func (f *Feed) Status() stream.FeedStatus {
	s := stream.FeedStatus{State: f.state.Load().(string), Connections: f.connections.Load(), Capacity: queueSize}
	if at := f.lastTick.Load(); at != 0 {
		s.LastTick = time.UnixMicro(at)
	}
	for _, q := range f.queues {
		s.Depths = append(s.Depths, len(q))
	}
	return s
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
			f.state.Store("idle")
			select {
			case <-ctx.Done():
			case <-f.engine.Changed():
			}
			continue
		}
		f.state.Store("connecting")
		started := time.Now()
		err := f.connection(ctx)
		f.state.Store("connecting")
		// Ticks of the old connection must not be taken for the first ones of the next.
		f.settle(ctx)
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
	f.connections.Add(1)
	f.state.Store("connected")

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
			if err := f.enqueue(ctx, stream.Tick{Symbol: symbol, Price: p.Price, Time: p.Time, Received: received}); err != nil {
				return err
			}
		}
	}
}

// enqueue queues a tick. It waits for room if it has to, but not so long that the connection suffers.
func (f *Feed) enqueue(ctx context.Context, t stream.Tick) error {
	q := f.queue(t.Symbol)
	f.stats.Received.Add(1)
	f.lastTick.Store(t.Received.UnixMicro())
	f.pending.Add(1)
	select {
	case q <- t:
		return nil
	default:
	}
	f.stats.Waits.Add(1)
	select {
	case q <- t:
		return nil
	case <-time.After(f.maxWait):
		f.pending.Add(-1)
		slog.Error("live tick dropped, its queue is full", "symbol", t.Symbol, "dropped", f.stats.Dropped.Add(1))
		return nil
	case <-ctx.Done():
		f.pending.Add(-1)
		slog.Error("live tick dropped, the connection ended", "symbol", t.Symbol, "dropped", f.stats.Dropped.Add(1))
		return ctx.Err()
	}
}

// settle waits until the queued ticks are applied, at most for maxWait.
func (f *Feed) settle(ctx context.Context) {
	for began := time.Now(); f.pending.Load() > 0 && time.Since(began) < f.maxWait && ctx.Err() == nil; {
		time.Sleep(time.Millisecond)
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
		f.apply(ctx, batch)
		f.pending.Add(-int64(len(batch)))
	}
}

// apply passes a batch to the engine. A failed batch has changed nothing, so it can be applied again. Later ticks of the
// same symbols wait in the queue meanwhile, which keeps them in order.
func (f *Feed) apply(ctx context.Context, batch []stream.Tick) {
	for began := time.Now(); ; {
		err := f.engine.Apply(ctx, batch)
		if err == nil || ctx.Err() != nil {
			return
		}
		if time.Since(began) > f.retryFor {
			slog.Error("live ticks dropped, they could not be saved", "ticks", len(batch),
				"dropped", f.stats.Dropped.Add(int64(len(batch))), "error", err)
			return
		}
		slog.Warn("live ticks were not saved, trying again", "ticks", len(batch), "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryEvery):
		}
	}
}
