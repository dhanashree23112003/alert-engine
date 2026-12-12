package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	alerts "alert-engine/app/alert/repository"
	"alert-engine/app/daily"
	"alert-engine/app/daily/repository"
	"alert-engine/app/rule"
	rules "alert-engine/app/rule/repository"
	"alert-engine/app/storage"
	"alert-engine/app/twelvedata"
)

// recordedNow is the time the public cases were made for.
var recordedNow = time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)

// fakeAPI serves closes and fundamentals and counts requests.
type fakeAPI struct {
	mu     sync.Mutex
	closes map[string][]dayClose
	bodies map[string]string // by endpoint and symbol
	calls  map[string]int
}

type dayClose struct {
	Date  string  `json:"date"`
	Close float64 `json:"close"`
	SMA20 float64 `json:"sma_20"`
}

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	symbol := r.URL.Query().Get("symbol")
	f.calls[r.URL.Path+" "+symbol]++
	if body, ok := f.bodies[r.URL.Path+" "+symbol]; ok {
		_, _ = fmt.Fprint(w, body)
		return
	}
	closes, ok := f.closes[symbol]
	if r.URL.Path != "/time_series" || !ok {
		_, _ = fmt.Fprint(w, `{"code": 404, "message": "no data", "status": "error"}`)
		return
	}
	var out struct {
		Meta   map[string]string   `json:"meta"`
		Values []map[string]string `json:"values"`
		Status string              `json:"status"`
	}
	out.Meta, out.Status = map[string]string{}, "ok"
	if len(symbol) < 6 {
		out.Meta["exchange_timezone"] = newYork
	}
	for _, c := range slices.Backward(closes) {
		out.Values = append(out.Values, map[string]string{"datetime": c.Date, "close": strconv.FormatFloat(c.Close, 'f', -1, 64)})
	}
	_ = json.NewEncoder(w).Encode(out)
}

type fixture struct {
	api     *fakeAPI
	db      *storage.DB
	source  *Source
	checker *Checker
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	api := &fakeAPI{closes: map[string][]dayClose{}, bodies: map[string]string{}, calls: map[string]int{}}
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	db, err := storage.Open(t.Context(), filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	repo := repository.New(db)
	source := NewSource(twelvedata.NewClient(server.URL, "key"), repo)
	return &fixture{api, db, source, NewChecker(source, repo)}
}

func (f *fixture) rule(t *testing.T, body string) *rule.Rule {
	t.Helper()
	r, err := rule.Parse([]byte(body))
	if err != nil {
		t.Fatal(err)
	}
	r.ID, r.UserID, r.CreatedAt = fmt.Sprintf("r%p", r), "u", time.Now()
	if err := rules.New(f.db).Insert(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	if err := f.checker.Add(t.Context(), r); err != nil {
		t.Fatal(err)
	}
	return r
}

// check runs everything that is due and returns the dates of all alerts so far.
func (f *fixture) check(t *testing.T) []string {
	t.Helper()
	for {
		job, _, ok := f.checker.Next(time.Now())
		if !ok {
			break
		}
		if err := f.checker.Check(t.Context(), job); err != nil {
			t.Fatal(err)
		}
	}
	found, err := alerts.New(f.db).Since(t.Context(), "u", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	dates := []string{}
	for _, a := range found {
		dates = append(dates, a.TriggeredAt.Format(time.DateOnly))
	}
	return dates
}

func TestPublicCases(t *testing.T) {
	f := newFixture(t)
	var recorded struct {
		Candles  map[string][]dayClose      `json:"candles"`
		Earnings map[string]json.RawMessage `json:"earnings"`
	}
	readJSON(t, "../../../evals/public_candles.json", &recorded)
	for symbol, candles := range recorded.Candles {
		f.api.closes[symbol] = append(earlier(t, candles), candles...)
	}
	for symbol, body := range recorded.Earnings {
		f.api.bodies["/earnings "+symbol] = string(body)
	}
	f.source.now = func() time.Time { return recordedNow }

	type testCase struct {
		ID       string          `json:"id"`
		Rule     json.RawMessage `json:"rule"`
		Days     int             `json:"days"`
		Expected []struct{ Symbol, Date string }
	}
	var cases struct{ Daily, Fundamentals []testCase }
	readJSON(t, "../../../evals/public_cases.json", &cases)
	for _, tt := range append(cases.Daily, cases.Fundamentals...) {
		r, err := rule.Parse(tt.Rule)
		if err != nil {
			t.Fatal(err)
		}
		// The recording has 40 candles, too few for the RSI to settle. Its exact values are checked in the candle package.
		if slices.ContainsFunc(r.Operands(), func(o rule.Operand) bool { return o.Kind == rule.KindIndicator && o.Indicator.Name == "rsi" }) {
			continue
		}
		t.Run(tt.ID, func(t *testing.T) {
			firings, err := Backtest(t.Context(), f.source, r, tt.Days)
			if err != nil {
				t.Fatal(err)
			}
			var got, want []string
			for _, x := range firings {
				got = append(got, x.Symbol+" "+x.Date)
			}
			for _, x := range tt.Expected {
				want = append(want, x.Symbol+" "+x.Date)
			}
			slices.Sort(got)
			slices.Sort(want)
			if !slices.Equal(got, want) {
				t.Errorf("got %v\nwant %v", got, want)
			}
		})
	}
}

// earlier returns the 19 closes before a recording, which its first averages depend on. From one day to the next the
// average changes by a twentieth of the difference between the close that enters it and the one that leaves.
func earlier(t *testing.T, recorded []dayClose) []dayClose {
	t.Helper()
	first, err := time.Parse(time.DateOnly, recorded[0].Date)
	if err != nil {
		t.Fatal(err)
	}
	var out []dayClose
	for i := 1; i < 20; i++ {
		left := recorded[i].Close - 20*(recorded[i].SMA20-recorded[i-1].SMA20)
		out = append(out, dayClose{Date: first.AddDate(0, 0, i-20).Format(time.DateOnly), Close: left})
	}
	return out
}

func readJSON(t *testing.T, path string, into any) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatal(err)
	}
}

func day(back int) string { return time.Now().UTC().AddDate(0, 0, -back).Format(time.DateOnly) }

const aboveAverage = `{"symbols": ["BTC/USD"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 1}}}}`

func TestDailyCheckUsesClosedCandlesAndCatchesUp(t *testing.T) {
	f := newFixture(t)
	above := `{"symbols": ["BTC/USD"], "condition": {"all": [
		{"left": {"price": {}}, "op": "gt", "right": {"value": 100}},
		{"left": {"indicator": {"name": "sma", "interval": "1day", "time_period": 1}}, "op": "gt", "right": {"value": 0}}]}}`
	f.api.closes["BTC/USD"] = []dayClose{{Date: day(5), Close: 101}, {Date: day(4), Close: 90}, {Date: day(0), Close: 150}} // today's candle is still open
	f.rule(t, above)
	if got := f.check(t); len(got) != 0 {
		t.Fatalf("fired on %v, but the latest closed candle is below 100", got)
	}
	// The engine was down for three days: every candle counts, not just the last.
	f.api.closes["BTC/USD"] = []dayClose{{Date: day(5), Close: 101}, {Date: day(4), Close: 90}, {Date: day(3), Close: 101}, {Date: day(2), Close: 99}, {Date: day(1), Close: 102}, {Date: day(0), Close: 50}}
	expire(t, f)
	want := []string{day(3), day(1)}
	if got := f.check(t); !slices.Equal(got, want) {
		t.Errorf("fired on %v, want %v", got, want)
	}
	expire(t, f)
	if got := f.check(t); !slices.Equal(got, want) {
		t.Errorf("checking the same candles again changed the alerts to %v", got)
	}
}

func TestManyRulesShareOneRequest(t *testing.T) {
	f := newFixture(t)
	f.api.closes["BTC/USD"] = []dayClose{{Date: day(2), Close: 1}, {Date: day(1), Close: 2}}
	for range 50 {
		f.rule(t, aboveAverage)
	}
	f.check(t)
	f.rule(t, aboveAverage)
	f.check(t)
	if n := f.api.calls["/time_series BTC/USD"]; n != 1 {
		t.Errorf("51 rules cost %d requests, want 1", n)
	}
}

func TestNewsFiresOncePerItem(t *testing.T) {
	f := newFixture(t)
	f.api.closes["AAPL"] = []dayClose{{Date: day(5), Close: 10}}
	item := func(id string, age time.Duration) string {
		return fmt.Sprintf(`{"id": %q, "datetime": %q, "title": "A &amp; B"}`, id, time.Now().Add(-age).UTC().Format(time.RFC3339))
	}
	f.api.bodies["/press_releases AAPL"] = `{"press_releases": [` + item("old", 48*time.Hour) + `]}`
	f.rule(t, `{"symbols": ["AAPL"], "condition": {"news": {}}}`)
	f.rule(t, `{"symbols": ["AAPL"], "condition": {"all": [{"news": {}}, {"left": {"price": {}}, "op": "gt", "right": {"value": 1000}}]}}`)
	for step, want := range []int{0, 2, 2, 3} {
		switch step {
		case 1:
			f.api.bodies["/press_releases AAPL"] = `{"press_releases": [` + item("a", time.Hour) + `,` + item("b", 2*time.Hour) + `]}`
		case 3:
			f.api.bodies["/press_releases AAPL"] = `{"press_releases": [` + item("c", 0) + `,` + item("a", time.Hour) + `]}`
		}
		expire(t, f)
		if got := f.check(t); len(got) != want {
			t.Errorf("step %d: %d alerts, want %d", step, len(got), want)
		}
	}
	found, err := alerts.New(f.db).Since(t.Context(), "u", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	if title := found[0].Values[rule.NewsKey]; title != "A & B" {
		t.Errorf("title %q still has HTML entities", title)
	}
}

// expire makes the engine fetch everything again, as it would the next day.
func expire(t *testing.T, f *fixture) {
	t.Helper()
	f.source.cache = noCache{}
	for _, s := range f.checker.symbols {
		s.due = time.Time{}
	}
}

type noCache struct{}

func (noCache) Cached(context.Context, string) ([]byte, time.Time, bool, error) {
	return nil, time.Time{}, false, nil
}

func (noCache) Cache(context.Context, string, []byte, time.Time) error { return nil }

func TestFieldLookup(t *testing.T) {
	var root any
	if err := json.Unmarshal([]byte(`{"statistics": {"pe": 38.5, "text": "n/a"}, "earnings": [{"eps": 1.5}, {"eps": null}]}`), &root); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		endpoint string
		path     []string
		want     daily.Value
	}{
		{"statistics", []string{"pe"}, daily.Value{Number: 38.5, OK: true}},
		{"statistics", []string{"statistics", "pe"}, daily.Value{Number: 38.5, OK: true}},
		{"earnings", []string{"earnings", "0", "eps"}, daily.Value{Number: 1.5, OK: true}},
		{"earnings", []string{"earnings", "1", "eps"}, daily.Value{}},
		{"earnings", []string{"earnings", "2", "eps"}, daily.Value{}},
		{"earnings", []string{"earnings", "x", "eps"}, daily.Value{}},
		{"statistics", []string{"text"}, daily.Value{}},
		{"statistics", []string{"pe", "deeper"}, daily.Value{}},
	}
	for _, tt := range tests {
		if got := lookup(root, &rule.Field{Endpoint: tt.endpoint, Path: tt.path}); got != tt.want {
			t.Errorf("%s %v = %v, want %v", tt.endpoint, tt.path, got, tt.want)
		}
	}
}

func TestCalendar(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	tests := []struct {
		zone, now, latest, next string
	}{
		{"", "2026-12-12T09:00:00Z", "2026-12-11", "2026-12-13T00:00:00Z"},
		{"", "2026-12-13T00:00:00Z", "2026-12-12", "2026-12-14T00:00:00Z"},
		{newYork, "2026-12-12T09:00:00Z", "2026-12-11", "2026-12-14T21:15:00Z"}, // Saturday
		{newYork, "2026-12-11T21:14:00Z", "2026-12-10", "2026-12-11T21:15:00Z"}, // Friday, just before the candle is final
		{newYork, "2026-12-11T21:15:00Z", "2026-12-11", "2026-12-14T21:15:00Z"},
		{newYork, "2026-07-01T20:15:00Z", "2026-07-01", "2026-07-02T20:15:00Z"}, // summer time
	}
	for _, tt := range tests {
		c, err := calendarFor(tt.zone)
		if err != nil {
			t.Fatal(err)
		}
		now := at(tt.now)
		if got := c.latest(now); got != tt.latest || !c.closed(got, now) {
			t.Errorf("%s at %s: latest candle %s, want %s", tt.zone, tt.now, got, tt.latest)
		}
		if got := c.next(now); !got.Equal(at(tt.next)) {
			t.Errorf("%s at %s: next close %v, want %s", tt.zone, tt.now, got.UTC(), tt.next)
		}
	}
}

func TestRefusedFieldDoesNotStopOtherRules(t *testing.T) {
	f := newFixture(t)
	f.api.closes["AAPL"] = []dayClose{{Date: day(5), Close: 10}}
	f.api.bodies["/price_target AAPL"] = `{"code": 403, "message": "needs another plan", "status": "error"}`
	refused := f.rule(t, `{"symbols": ["AAPL"], "condition": {"left": {"field": "price_target.price_target.high"}, "op": "gt", "right": {"value": 1}}}`)
	f.rule(t, `{"symbols": ["AAPL"], "condition": {"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "atr", "interval": "1day"}}}}`)
	f.api.bodies["/atr AAPL"] = `{"meta": {"exchange_timezone": "America/New_York"}, "values": [{"datetime": "` + day(5) + `", "atr": "2"}], "status": "ok"}`
	if got := f.check(t); len(got) != 1 {
		t.Errorf("%d alerts, want 1 from the rule that does not need the refused field", len(got))
	}
	for range 2 { // the second answer comes from the cache
		var invalid *rule.ValidationError
		if _, err := Backtest(t.Context(), f.source, refused, 30); !errors.As(err, &invalid) || !strings.Contains(invalid.Reason, "needs another plan") {
			t.Errorf("got %v, want the API's reason", err)
		}
	}
}

func TestUnknownSymbolIsNotRequestedEveryMinute(t *testing.T) {
	f := newFixture(t)
	f.rule(t, strings.ReplaceAll(aboveAverage, "BTC/USD", "NOPE"))
	job, _, _ := f.checker.Next(time.Now())
	if err := f.checker.Check(t.Context(), job); !twelvedata.NoData(err) {
		t.Fatalf("got %v, want no data", err)
	}
	if _, _, ok := f.checker.Next(time.Now().Add(time.Hour)); ok {
		t.Error("the symbol is due again within the hour")
	}
}
