package rule

import (
	"errors"
	"strings"
	"testing"
)

type env map[string]Pair

func (e env) Lookup(key string) Pair { return e[key] }

func pair(prev, cur float64) Pair { return Pair{Cur: cur, Prev: prev, HasCur: true, HasPrev: true} }

func parse(t *testing.T, condition string) *Rule {
	t.Helper()
	r, err := Parse([]byte(`{"name": "test", "symbols": ["EUR/USD"], "condition": ` + condition + `}`))
	if err != nil {
		t.Fatalf("%s: %v", condition, err)
	}
	return r
}

func TestOperators(t *testing.T) {
	first := Pair{Cur: 11, HasCur: true} // the first tick: nothing to compare with yet
	tests := []struct {
		op    string
		price Pair
		want  bool
	}{
		{"gt", pair(0, 10), false}, {"gt", pair(0, 11), true}, {"gt", first, true},
		{"gte", pair(0, 10), true}, {"gte", pair(0, 9), false},
		{"lt", pair(0, 10), false}, {"lt", pair(0, 9), true},
		{"lte", pair(0, 10), true}, {"lte", pair(0, 11), false},
		{"crosses_above", pair(9, 11), true}, {"crosses_above", pair(10, 11), true},
		{"crosses_above", pair(9, 10), false}, {"crosses_above", pair(11, 12), false}, {"crosses_above", first, false},
		{"crosses_below", pair(11, 9), true}, {"crosses_below", pair(10, 9), true},
		{"crosses_below", pair(11, 10), false}, {"crosses_below", pair(9, 8), false}, {"crosses_below", first, false},
		{"gt", Pair{}, false}, {"lt", Pair{}, false}, {"lte", Pair{}, false},
	}
	for _, tt := range tests {
		r := parse(t, `{"left": {"price": {}}, "op": "`+tt.op+`", "right": {"value": 10}}`)
		if got := r.Condition.Eval(env{"price": tt.price}); got != tt.want {
			t.Errorf("%+v %s 10 = %v, want %v", tt.price, tt.op, got, tt.want)
		}
	}
}

func TestCrossingWhenBothSidesMove(t *testing.T) {
	r := parse(t, `{"left": {"price": {}}, "op": "crosses_above", "right": {"indicator": {"name": "sma", "interval": "1min", "time_period": 5}}}`)
	// The price stands still while the average falls below it.
	if !r.Condition.Eval(env{"price": pair(10, 10), "sma(1min,time_period=5)": pair(11, 9)}) {
		t.Error("the average falling through the price is a crossing")
	}
}

func TestNestedConditions(t *testing.T) {
	gt := func(v string) string { return `{"left": {"price": {}}, "op": "gt", "right": {"value": ` + v + `}}` }
	deep := gt("5")
	for range 200 {
		deep = `{"any": [{"all": [` + deep + `]}]}`
	}
	tests := map[string]bool{
		`{"all": [` + gt("5") + `, ` + gt("20") + `]}`:                             false,
		`{"any": [` + gt("5") + `, ` + gt("20") + `]}`:                             true,
		`{"all": [` + gt("5") + `, {"any": [` + gt("20") + `, ` + gt("9") + `]}]}`: true,
		deep: true,
	}
	for condition, want := range tests {
		if got := parse(t, condition).Condition.Eval(env{"price": pair(0, 10)}); got != want {
			t.Errorf("%.120s = %v, want %v", condition, got, want)
		}
	}
}

func TestParseSaysWhatToFix(t *testing.T) {
	cond := func(c string) string { return `{"symbols": ["AAPL"], "condition": ` + c + `}` }
	left := func(o string) string { return cond(`{"left": ` + o + `, "op": "gt", "right": {"value": 1}}`) }
	tests := []struct{ body, reason string }{
		{`{"name": `, "body: "},
		{`[]`, "body: "},
		{`{"symbols": "AAPL"}`, "symbols: must be an array"},
		{`{"symbols": [], "condition": {}}`, "symbols: "},
		{`{"symbols": [" "], "condition": {}}`, "symbols[0]: "},
		{`{"symbols": ["AAPL"]}`, "condition: is required"},
		{cond(`{}`), "condition.left: is required"},
		{cond(`{"all": []}`), "condition.all: "},
		{cond(`{"all": [{"any": [{"left": {"price": {}}, "op": "between", "right": {"value": 1}}]}]}`), "condition.all[0].any[0].op: "},
		{cond(`{"all": [], "any": []}`), "condition: "},
		{cond(`{"left": {"price": {}}, "op": "gt"}`), "condition.right: is required"},
		{left(`{"vibes": {}}`), "condition.left: unknown operand"},
		{left(`{"price": {}, "value": 1}`), "condition.left: must have exactly one key"},
		{left(`{"value": "1"}`), "condition.left.value: "},
		{left(`{"value": null}`), "condition.left.value: "},
		{left(`{"price": {"interval": "1day"}}`), "condition.left.price: "},
		{left(`{"indicator": {"name": "rsi"}}`), "condition.left.indicator.interval: is required"},
		{left(`{"indicator": {"name": "rsi", "interval": "13min"}}`), "condition.left.indicator.interval: "},
		{left(`{"indicator": {"name": "nope", "interval": "1day"}}`), "condition.left.indicator.name: "},
		{left(`{"indicator": {"name": "rsi", "interval": "1day", "time_period": 0}}`), "condition.left.indicator.time_period: "},
		{left(`{"indicator": {"name": "rsi", "interval": "1day", "period": 14}}`), "condition.left.indicator.period: "},
		{left(`{"indicator": {"name": "bbands", "interval": "1day", "output": "top"}}`), "condition.left.indicator.output: "},
		{left(`{"indicator": {"name": "atr", "interval": "1min"}}`), "condition.left.indicator.name: "},
		{left(`{"field": "vibes.x"}`), "condition.left.field: unknown endpoint"},
		{left(`{"field": "earnings"}`), "condition.left.field: "},
		{cond(`{"left": {"field": "earnings.earnings.0.eps_actual"}, "op": "gt", "right": {"indicator": {"name": "rsi", "interval": "1min"}}}`), "condition: "},
		{`{"symbols": ["EVAL:A"], "condition": {"left": {"indicator": {"name": "rsi", "interval": "1day"}}, "op": "gt", "right": {"value": 1}}}`, "symbols[0]: "},
	}
	for _, tt := range tests {
		_, err := Parse([]byte(tt.body))
		var invalid *ValidationError
		if !errors.As(err, &invalid) || !strings.HasPrefix(invalid.Reason, tt.reason) {
			t.Errorf("%s\n got %v\nwant %s...", tt.body, err, tt.reason)
		}
	}
}

func TestDailyOrStream(t *testing.T) {
	tests := map[string]bool{
		`{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`:                                              false,
		`{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "5min"}}}`:        false,
		`{"left": {"price": {}}, "op": "gt", "right": {"indicator": {"name": "sma", "interval": "1day"}}}`:        true,
		`{"left": {"price": {}}, "op": "gt", "right": {"field": "statistics.valuations_metrics.trailing_pe"}}`:    true,
		`{"left": {"indicator": {"name": "supertrend", "interval": "1day"}}, "op": "lt", "right": {"price": {}}}`: true,
		`{"news": {}}`: true,
	}
	for condition, want := range tests {
		if got := parse(t, condition).Daily(); got != want {
			t.Errorf("%s: daily = %v, want %v", condition, got, want)
		}
	}
}
