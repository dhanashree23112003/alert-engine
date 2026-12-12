package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
)

// fakeFeed plays the Twelve Data WebSocket.
type fakeFeed struct {
	server *httptest.Server

	mu          sync.Mutex
	conn        *websocket.Conn
	subscribed  map[string]bool
	connections int
}

func newFakeFeed() *fakeFeed {
	f := &fakeFeed{}
	f.server = httptest.NewServer(http.HandlerFunc(f.serve))
	return f
}

func (f *fakeFeed) close() { f.server.CloseClientConnections() }

func (f *fakeFeed) serve(w http.ResponseWriter, r *http.Request) {
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(4 << 20)
	f.mu.Lock()
	f.conn, f.subscribed = conn, map[string]bool{}
	f.connections++
	f.mu.Unlock()
	for {
		_, body, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		var in struct {
			Action string `json:"action"`
			Params struct {
				Symbols string `json:"symbols"`
			} `json:"params"`
		}
		if err := json.Unmarshal(body, &in); err != nil {
			return
		}
		if in.Action == "subscribe" {
			f.mu.Lock()
			for symbol := range strings.SplitSeq(in.Params.Symbols, ",") {
				f.subscribed[symbol] = true
			}
			f.mu.Unlock()
		}
		if err := conn.Write(r.Context(), websocket.MessageText, fmt.Appendf(nil, `{"event":%q,"status":"ok"}`, in.Action)); err != nil {
			return
		}
	}
}

func (f *fakeFeed) state() (*websocket.Conn, int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conn, len(f.subscribed), f.connections
}

// ready waits for a connection that has subscribed to all symbols.
func (f *fakeFeed) ready(symbols, connection int) error {
	for began := time.Now(); time.Since(began) < 30*time.Second; time.Sleep(10 * time.Millisecond) {
		if _, n, c := f.state(); n == symbols && c == connection {
			return nil
		}
	}
	return fmt.Errorf("the engine did not subscribe to all symbols")
}

// floodLive sends all ticks over the WebSocket.
func floodLive(ctx context.Context, o options, e *engine, f *fakeFeed, ticks []tick, rules int) error {
	if err := f.ready(min(o.symbols, rules), 1); err != nil {
		return err
	}
	messages := make([][]byte, len(ticks))
	for i, t := range ticks {
		messages[i] = fmt.Appendf(nil, `{"event":"price","symbol":%q,"currency":"USD","exchange":"LOAD","type":"Digital Currency","timestamp":%d,"price":%v}`,
			symbolName("live", t.symbol), t.at.Unix(), t.price)
	}

	conn, _, _ := f.state()
	drops := 0
	var slowest time.Duration
	stalled := make(chan error, 1)
	began := time.Now()
	for i := range ticks {
		if o.stall > 0 && i == len(ticks)/10 {
			go func() { stalled <- e.stall(ctx, o.stall) }()
		}
		if drops < o.drops && i == len(ticks)*(drops+1)/(o.drops+1) {
			// A proper close lets the engine read everything sent before it, so no alert may be missing.
			drops++
			_ = conn.Close(websocket.StatusGoingAway, "test")
			lost := time.Now()
			if err := f.ready(min(o.symbols, rules), drops+1); err != nil {
				return err
			}
			conn, _, _ = f.state()
			fmt.Printf("connection closed after %d ticks; subscribed again after %v\n", i, time.Since(lost).Round(time.Millisecond))
		}
		if o.rate > 0 {
			if early := time.Duration(i)*time.Second/time.Duration(o.rate) - time.Since(began); early > time.Millisecond {
				time.Sleep(early)
			}
		}
		ticks[i].sent = time.Now()
		if err := conn.Write(ctx, websocket.MessageText, messages[i]); err != nil {
			return fmt.Errorf("the engine dropped the connection after %d ticks: %w", i, err)
		}
		slowest = max(slowest, time.Since(ticks[i].sent))
	}
	took := time.Since(began)
	fmt.Printf("%d ticks sent in %.2f s: %.0f ticks a second; longest wait for the engine to read: %v\n",
		len(ticks), took.Seconds(), float64(len(ticks))/took.Seconds(), slowest.Round(time.Millisecond))
	if o.stall > 0 {
		if err := <-stalled; err != nil {
			return err
		}
	}
	if _, _, n := f.state(); n != drops+1 {
		return fmt.Errorf("the engine connected %d times, want %d", n, drops+1)
	}
	return nil
}
