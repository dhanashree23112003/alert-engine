package twelvedata

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"
)

func TestLimiterNeverExceedsBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(20 * time.Second) // start in the middle of a minute
		l := newLimiter(10)
		spent := map[time.Time]int{}
		for range 35 {
			if err := l.acquire(t.Context(), Interactive); err != nil {
				t.Fatal(err)
			}
			spent[time.Now().Truncate(time.Minute)]++
		}
		for minute, n := range spent {
			if n > 10 {
				t.Errorf("%d credits spent in minute %v, the budget is 10", n, minute)
			}
		}
		if len(spent) != 4 {
			t.Errorf("35 credits took %d minutes, want 4", len(spent))
		}
	})
}

func TestBackgroundLeavesCreditsForInteractive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := newLimiter(10)
		for range 8 {
			if _, ok := l.take(Background); !ok {
				t.Fatal("background work should get 8 of 10 credits")
			}
		}
		if _, ok := l.take(Background); ok {
			t.Error("background work took reserved credits")
		}
		if _, ok := l.take(Interactive); !ok {
			t.Error("interactive work should get the reserved credits")
		}
	})
}

type transport func(*http.Request) (*http.Response, error)

func (f transport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestClientWaitsForNextMinuteAfter429(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(10 * time.Second)
		var calls []time.Time
		c := NewClient("http://api", "key")
		c.http.Transport = transport(func(*http.Request) (*http.Response, error) {
			calls = append(calls, time.Now())
			w := httptest.NewRecorder()
			if len(calls) == 1 {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.WriteString(`{"code": 429, "message": "out of credits", "status": "error"}`)
			} else {
				_, _ = w.WriteString(`{"status": "ok"}`)
			}
			return w.Result(), nil
		})
		if _, err := c.Get(context.Background(), Interactive, "time_series", nil); err != nil {
			t.Fatal(err)
		}
		if len(calls) != 2 || !calls[1].Truncate(time.Minute).After(calls[0]) {
			t.Errorf("called at %v, want the second call in the next minute", calls)
		}
	})
}

func TestClientReportsErrorsSentWithStatus200(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code": 404, "message": "symbol not found", "status": "error"}`))
	}))
	defer server.Close()
	_, err := NewClient(server.URL, "key").Get(t.Context(), Interactive, "time_series", nil)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != 404 || !NoData(err) {
		t.Errorf("got %v, want a 404", err)
	}
}

func TestParseEvent(t *testing.T) {
	e, err := parseEvent([]byte(`{"event":"price","symbol":"BTC/USD","exchange":"Binance","timestamp":1797066180,"price":47587.51}`))
	if err != nil || e.Price == nil || e.Price.Price != 47587.51 || !e.Price.Time.Equal(time.Unix(1797066180, 0)) {
		t.Errorf("got %+v, %v", e.Price, err)
	}
	e, err = parseEvent([]byte(`{"event":"subscribe-status","status":"error","success":null,"fails":[{"symbol":"NOPE"}]}`))
	if err != nil || len(e.Refused) != 1 || e.Refused[0] != "NOPE" {
		t.Errorf("got %+v, %v", e, err)
	}
}
