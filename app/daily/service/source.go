package service

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"log/slog"
	"net/url"
	"strconv"
	"time"

	"golang.org/x/sync/singleflight"

	"alert-engine/app/candle"
	"alert-engine/app/daily"
	"alert-engine/app/rule"
	"alert-engine/app/twelvedata"
)

const (
	fundamentalsTTL = 20 * time.Hour
	newsTTL         = 15 * time.Minute
	newsPerRequest  = "10" // the API refuses more
	// lateCandleTTL is how soon to look again when the API does not have the latest candle yet.
	lateCandleTTL = 30 * time.Minute
	fetchTimeout  = 10 * time.Minute // waiting for credits can take minutes
)

// Cache keeps API data across restarts.
type Cache interface {
	Cached(ctx context.Context, key string) ([]byte, time.Time, bool, error)
	Cache(ctx context.Context, key string, body []byte, expires time.Time) error
}

// Source loads daily data. Each piece is fetched once and shared by all rules until it expires.
type Source struct {
	api   *twelvedata.Client
	cache Cache
	group singleflight.Group
	now   func() time.Time
}

// NewSource returns a source.
func NewSource(api *twelvedata.Client, cache Cache) *Source {
	return &Source{api: api, cache: cache, now: time.Now}
}

// Load gets everything the operands need for at least the last days candles. The closes alone give the price and the
// common indicators, so a typical symbol costs one credit a day however many rules it has.
func (s *Source) Load(ctx context.Context, p twelvedata.Priority, symbol string, operands []rule.Operand, days int) (*daily.Dataset, error) {
	need := days + 1
	for _, o := range operands {
		if o.Kind != rule.KindIndicator {
			continue
		}
		if spec, ok := o.Indicator.Spec(); ok {
			need = max(need, days+1+2*spec.History())
		}
	}
	price, expires, err := s.series(ctx, p, "time_series", symbol, seriesSize(need), nil)
	if err != nil {
		return nil, err
	}
	d := &daily.Dataset{Symbol: symbol, Columns: map[string][]daily.Value{}, Fields: map[string]daily.Value{}, Problems: map[string]string{}, Expires: expires}
	closes := make([]daily.Value, len(price.Rows))
	for i, r := range price.Rows {
		closing, ok := r.Values["close"]
		d.Dates, closes[i] = append(d.Dates, r.Datetime), daily.Value{Number: closing, OK: ok}
	}
	d.Columns[rule.PriceKey] = closes

	for _, o := range operands {
		var expires time.Time
		switch o.Kind {
		case rule.KindIndicator:
			d.Columns[o.Key], expires, err = s.indicator(ctx, p, d, o.Indicator, days)
		case rule.KindField:
			var problem string
			if d.Fields[o.Key], problem, expires, err = s.field(ctx, p, symbol, o.Field); problem != "" {
				d.Problems[o.Key] = problem
			}
		default:
			continue
		}
		if twelvedata.Refused(err) {
			// Only the comparisons that use the operand are lost, not everything about the symbol.
			slog.Warn("the API refused an operand", "operand", o.Key, "symbol", symbol, "error", err)
			d.Problems[o.Key] = err.Error()
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("%s of %s: %w", o.Key, symbol, err)
		}
		if expires.Before(d.Expires) {
			d.Expires = expires
		}
	}
	return d, nil
}

// seriesSize rounds up, so rules with different needs share one cached series.
func seriesSize(need int) int {
	if need <= 1000 {
		return 1000
	}
	return twelvedata.MaxRows
}

func (s *Source) indicator(ctx context.Context, p twelvedata.Priority, d *daily.Dataset, ind *rule.Indicator, days int) ([]daily.Value, time.Time, error) {
	out := make([]daily.Value, len(d.Dates))
	if spec, ok := ind.Spec(); ok {
		state, err := candle.New(spec)
		if err != nil {
			return nil, time.Time{}, err
		}
		for i, c := range d.Columns[rule.PriceKey] {
			if c.OK {
				state.Update(c.Number)
			}
			out[i].Number, out[i].OK = state.Value(ind.Output)
		}
		return out, d.Expires, nil
	}

	params := url.Values{}
	for k, v := range ind.Params {
		params.Set(k, v)
	}
	size := 100
	if days+2 > size {
		size = twelvedata.MaxRows
	}
	series, expires, err := s.series(ctx, p, ind.Name, d.Symbol, size, params)
	if err != nil {
		return nil, time.Time{}, err
	}
	byDate := make(map[string]map[string]float64, len(series.Rows))
	for _, r := range series.Rows {
		byDate[r.Datetime] = r.Values
	}
	for i, date := range d.Dates {
		out[i].Number, out[i].OK = byDate[date][ind.Output]
	}
	return out, expires, nil
}

// series returns closed daily candles or indicator values.
func (s *Source) series(ctx context.Context, p twelvedata.Priority, endpoint, symbol string, size int, params url.Values) (twelvedata.Series, time.Time, error) {
	key := "daily " + endpoint + " " + symbol + " " + strconv.Itoa(size) + " " + params.Encode()
	return cached(ctx, s, key, func(ctx context.Context) (twelvedata.Series, time.Time, error) {
		series, err := s.api.Series(ctx, p, endpoint, symbol, candle.Daily, size, params)
		if err != nil {
			return twelvedata.Series{}, time.Time{}, err
		}
		cal, err := calendarFor(series.Timezone)
		if err != nil {
			return twelvedata.Series{}, time.Time{}, err
		}
		now := s.now()
		for len(series.Rows) > 0 && !cal.closed(series.Rows[len(series.Rows)-1].Datetime, now) {
			series.Rows = series.Rows[:len(series.Rows)-1]
		}
		if len(series.Rows) == 0 {
			return twelvedata.Series{}, time.Time{}, &twelvedata.APIError{Code: 404, Message: "no closed daily candles for " + symbol}
		}
		if endpoint == "time_series" {
			// Only closes are used, and the rest would make the cache several times larger.
			for i, r := range series.Rows {
				if closing, ok := r.Values["close"]; ok {
					series.Rows[i].Values = map[string]float64{"close": closing}
				}
			}
		}
		expires := cal.next(now)
		if late := now.Add(lateCandleTTL); series.Rows[len(series.Rows)-1].Datetime < cal.latest(now) && late.Before(expires) {
			expires = late
		}
		return series, expires, nil
	})
}

// fundamentals is a cached response, or the reason why there is none.
type fundamentals struct {
	Body    json.RawMessage
	Problem string
}

func (s *Source) field(ctx context.Context, p twelvedata.Priority, symbol string, f *rule.Field) (daily.Value, string, time.Time, error) {
	answer, expires, err := cached(ctx, s, "field "+f.Endpoint+" "+symbol, func(ctx context.Context) (fundamentals, time.Time, error) {
		body, err := s.api.Get(ctx, p, f.Endpoint, url.Values{"symbol": {symbol}})
		if twelvedata.NoData(err) {
			// For example earnings of an ETF. That is an answer too, and worth remembering.
			body, err = []byte("null"), nil
		}
		answer := fundamentals{Body: body}
		if twelvedata.Refused(err) {
			slog.Warn("the API refused fundamentals", "endpoint", f.Endpoint, "symbol", symbol, "error", err)
			answer, err = fundamentals{Body: []byte("null"), Problem: err.Error()}, nil
		}
		return answer, s.now().Add(fundamentalsTTL), err
	})
	if err != nil {
		return daily.Value{}, "", time.Time{}, err
	}
	var root any
	if err := json.Unmarshal(answer.Body, &root); err != nil {
		return daily.Value{}, "", time.Time{}, fmt.Errorf("decode %s: %w", f.Endpoint, err)
	}
	return lookup(root, f), answer.Problem, expires, nil
}

// lookup follows a path. It may start at the response itself, as in earnings.earnings.0.eps_actual, or inside the
// object named after the endpoint, as in statistics.valuations_metrics.trailing_pe.
func lookup(root any, f *rule.Field) daily.Value {
	if v := walk(root, f.Path); v.OK {
		return v
	}
	if object, ok := root.(map[string]any); ok {
		return walk(object[f.Endpoint], f.Path)
	}
	return daily.Value{}
}

func walk(node any, path []string) daily.Value {
	for _, step := range path {
		switch n := node.(type) {
		case map[string]any:
			node = n[step]
		case []any:
			i, err := strconv.Atoi(step)
			if err != nil || i < 0 || i >= len(n) {
				return daily.Value{}
			}
			node = n[i]
		default:
			return daily.Value{}
		}
	}
	switch v := node.(type) {
	case float64:
		return daily.Value{Number: v, OK: true}
	case string:
		n, err := strconv.ParseFloat(v, 64)
		return daily.Value{Number: n, OK: err == nil}
	default:
		return daily.Value{}
	}
}

// News returns the latest press releases about a symbol.
func (s *Source) News(ctx context.Context, p twelvedata.Priority, symbol string) ([]daily.News, error) {
	news, _, err := cached(ctx, s, "news "+symbol, func(ctx context.Context) ([]daily.News, time.Time, error) {
		expires := s.now().Add(newsTTL)
		body, err := s.api.Get(ctx, p, "press_releases", url.Values{"symbol": {symbol}, "outputsize": {newsPerRequest}})
		if twelvedata.NoData(err) {
			return []daily.News{}, expires, nil
		}
		if err != nil {
			return nil, time.Time{}, err
		}
		var in struct {
			Items []daily.News `json:"press_releases"`
		}
		if err := json.Unmarshal(body, &in); err != nil {
			return nil, time.Time{}, fmt.Errorf("decode press releases: %w", err)
		}
		for i := range in.Items {
			in.Items[i].Title = html.UnescapeString(in.Items[i].Title)
		}
		return in.Items, expires, nil
	})
	return news, err
}

type entry[T any] struct {
	value   T
	expires time.Time
}

// cached returns a value from the cache or fetches it. Simultaneous requests for one key share one fetch.
func cached[T any](ctx context.Context, s *Source, key string, fetch func(context.Context) (T, time.Time, error)) (T, time.Time, error) {
	result := s.group.DoChan(key, func() (any, error) {
		// The fetch is shared, so it must not stop when the caller that started it goes away.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), fetchTimeout)
		defer cancel()
		var e entry[T]
		body, expires, ok, err := s.cache.Cached(ctx, key)
		if err != nil {
			return nil, err
		}
		if ok {
			e.expires = expires
			if err := json.Unmarshal(body, &e.value); err != nil {
				return nil, fmt.Errorf("decode cached %s: %w", key, err)
			}
			return e, nil
		}
		if e.value, e.expires, err = fetch(ctx); err != nil {
			return nil, err
		}
		if body, err = json.Marshal(e.value); err != nil {
			return nil, fmt.Errorf("encode %s: %w", key, err)
		}
		return e, s.cache.Cache(ctx, key, body, e.expires)
	})
	select {
	case <-ctx.Done():
		var zero T
		return zero, time.Time{}, ctx.Err()
	case r := <-result:
		if r.Err != nil {
			var zero T
			return zero, time.Time{}, r.Err
		}
		e := r.Val.(entry[T])
		return e.value, e.expires, nil
	}
}
