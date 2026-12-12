package twelvedata

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"time"

	"alert-engine/app/candle"
)

// Series is a list of values by candle, oldest first.
type Series struct {
	// Timezone is the exchange's. It is empty for crypto and forex, whose days are in UTC.
	Timezone string
	Rows     []Row
}

// Row holds the values of one candle by their API names.
type Row struct {
	Datetime string
	Values   map[string]float64
}

// MaxRows is the most candles the API returns at once.
const MaxRows = 5000

// Series gets /time_series or an indicator endpoint. size is the number of candles, the latest of which may be open.
func (c *Client) Series(ctx context.Context, p Priority, endpoint, symbol, interval string, size int, params url.Values) (Series, error) {
	q := url.Values{"symbol": {symbol}, "interval": {interval}, "outputsize": {strconv.Itoa(min(size, MaxRows))}}
	for k, v := range params {
		q[k] = v
	}
	if interval != candle.Daily {
		q.Set("timezone", "UTC")
	}
	body, err := c.Get(ctx, p, endpoint, q)
	if err != nil {
		return Series{}, err
	}
	var in struct {
		Meta struct {
			Timezone string `json:"exchange_timezone"`
		} `json:"meta"`
		Values []map[string]string `json:"values"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		return Series{}, fmt.Errorf("decode %s: %w", endpoint, err)
	}
	s := Series{Timezone: in.Meta.Timezone, Rows: make([]Row, 0, len(in.Values))}
	for _, v := range in.Values {
		row := Row{Datetime: v["datetime"], Values: map[string]float64{}}
		for name, text := range v {
			if n, err := strconv.ParseFloat(text, 64); err == nil && name != "datetime" {
				row.Values[name] = n
			}
		}
		s.Rows = append(s.Rows, row)
	}
	slices.Reverse(s.Rows)
	return s, nil
}

// Candles returns the latest intraday candles that are closed, oldest first.
func (c *Client) Candles(ctx context.Context, symbol, interval string, count int) ([]candle.Candle, error) {
	length, ok := candle.StreamInterval(interval)
	if !ok {
		return nil, fmt.Errorf("interval %q is not intraday", interval)
	}
	s, err := c.Series(ctx, Interactive, "time_series", symbol, interval, count, nil)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	out := make([]candle.Candle, 0, len(s.Rows))
	for _, r := range s.Rows {
		start, err := time.Parse(time.DateTime, r.Datetime)
		if err != nil {
			return nil, fmt.Errorf("candle time: %w", err)
		}
		if closing, ok := r.Values["close"]; ok && !start.Add(length).After(now) {
			out = append(out, candle.Candle{Start: start, Close: closing})
		}
	}
	return out, nil
}
