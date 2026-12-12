package twelvedata

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
)

// Price is a price event from the WebSocket.
type Price struct {
	Symbol   string
	Exchange string
	Price    float64
	Time     time.Time
}

// Socket is one WebSocket connection.
type Socket struct{ conn *websocket.Conn }

// Dial opens a connection to the price stream at address.
func Dial(ctx context.Context, address, key string) (*Socket, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, address, &websocket.DialOptions{HTTPHeader: http.Header{"X-TD-APIKEY": {key}}})
	if err != nil {
		return nil, fmt.Errorf("connect to the price stream: %w", err)
	}
	conn.SetReadLimit(4 << 20) // a subscription status lists every symbol
	return &Socket{conn}, nil
}

// Close closes the connection.
func (s *Socket) Close() { _ = s.conn.CloseNow() }

type message struct {
	Action string         `json:"action"`
	Params map[string]any `json:"params,omitempty"`
}

// Subscribe adds symbols.
func (s *Socket) Subscribe(ctx context.Context, symbols []string) error {
	return s.send(ctx, message{"subscribe", map[string]any{"symbols": strings.Join(symbols, ",")}})
}

// Unsubscribe removes symbols.
func (s *Socket) Unsubscribe(ctx context.Context, symbols []string) error {
	return s.send(ctx, message{"unsubscribe", map[string]any{"symbols": strings.Join(symbols, ",")}})
}

// Heartbeat keeps the connection open.
func (s *Socket) Heartbeat(ctx context.Context) error {
	return s.send(ctx, message{Action: "heartbeat"})
}

func (s *Socket) send(ctx context.Context, m message) error {
	body, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("encode %s: %w", m.Action, err)
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := s.conn.Write(ctx, websocket.MessageText, body); err != nil {
		return fmt.Errorf("send %s: %w", m.Action, err)
	}
	return nil
}

// Event is a message from the server: a price, or a status with the symbols it refused.
type Event struct {
	Price   *Price
	Status  string
	Refused []string
}

// Read waits for the next event, at most for timeout.
func (s *Socket) Read(ctx context.Context, timeout time.Duration) (Event, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	_, body, err := s.conn.Read(ctx)
	if err != nil {
		return Event{}, fmt.Errorf("read the price stream: %w", err)
	}
	return parseEvent(body)
}

func parseEvent(body []byte) (Event, error) {
	var in struct {
		Event     string      `json:"event"`
		Status    string      `json:"status"`
		Symbol    string      `json:"symbol"`
		Exchange  string      `json:"exchange"`
		Price     *float64    `json:"price"`
		Timestamp json.Number `json:"timestamp"`
		Fails     []struct {
			Symbol string `json:"symbol"`
		} `json:"fails"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		return Event{}, fmt.Errorf("decode stream event: %w", err)
	}
	if in.Event != "price" {
		e := Event{Status: strings.TrimSpace(in.Event + " " + in.Status)}
		for _, f := range in.Fails {
			e.Refused = append(e.Refused, f.Symbol)
		}
		return e, nil
	}
	seconds, err := in.Timestamp.Float64()
	if err != nil || in.Price == nil {
		return Event{}, fmt.Errorf("price event for %s without a price or time", in.Symbol)
	}
	return Event{Price: &Price{
		Symbol: in.Symbol, Exchange: in.Exchange, Price: *in.Price,
		Time: time.UnixMilli(int64(seconds * 1000)).UTC(),
	}}, nil
}
