package rule

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"

	"alert-engine/app/candle"
)

// Kind says where an operand's value comes from.
type Kind string

// The operand kinds, named as in the rule format.
const (
	KindValue     Kind = "value"
	KindPrice     Kind = "price"
	KindIndicator Kind = "indicator"
	KindField     Kind = "field"
	KindNews      Kind = "news"
)

// PriceKey is the key of the price operand.
const PriceKey = "price"

// NewsKey is the key of the news event.
const NewsKey = "news"

// Operand is one side of a comparison.
type Operand struct {
	Kind Kind
	// Key identifies the operand's data. Equal operands have equal keys, so their data is shared.
	Key       string
	constant  Pair
	Indicator *Indicator
	Field     *Field
}

// Indicator is a validated indicator operand.
type Indicator struct {
	Name     string
	Interval string
	// Params are the API parameters, with defaults filled in.
	Params map[string]string
	// Output is the API name of the value to use, for example macd_signal.
	Output string
}

// Field is a path into the response of a fundamentals endpoint.
type Field struct {
	Endpoint string
	Path     []string
}

func (o Operand) resolve(env Env) Pair {
	if o.Kind == KindValue {
		return o.constant
	}
	return env.Lookup(o.Key)
}

func (o Operand) daily() bool {
	switch o.Kind {
	case KindField, KindNews:
		return true
	case KindIndicator:
		return o.Indicator.Interval == candle.Daily
	default:
		return false
	}
}

func (o Operand) onStream() bool {
	return o.Kind == KindIndicator && o.Indicator.Interval != candle.Daily
}

// operandParsers is where a new operand is added.
var operandParsers = map[Kind]func(path string, raw json.RawMessage) (Operand, error){
	KindValue:     parseValue,
	KindPrice:     parsePrice,
	KindIndicator: parseIndicator,
	KindField:     parseField,
}

func parseValue(path string, raw json.RawMessage) (Operand, error) {
	var v *float64
	if err := json.Unmarshal(raw, &v); err != nil || v == nil {
		return Operand{}, invalid(path, "must be a number, got %s", clip(raw))
	}
	return Operand{Kind: KindValue, constant: Constant(*v)}, nil
}

func parsePrice(path string, raw json.RawMessage) (Operand, error) {
	fields, err := object(path, raw)
	if err != nil {
		return Operand{}, err
	}
	if len(fields) > 0 {
		return Operand{}, invalid(path, `takes no parameters; write {"price": {}}`)
	}
	return Operand{Kind: KindPrice, Key: PriceKey}, nil
}

type parameter struct {
	Type    string   `json:"type"`
	Default any      `json:"default"`
	Enum    []string `json:"enum"`
}

type catalogEntry struct {
	Params  map[string]parameter `json:"params"`
	Outputs []string             `json:"outputs"`
}

// indicators.json lists the API's indicators with their parameters and outputs, taken from its OpenAPI description.
//
//go:embed indicators.json
var catalogJSON []byte

var catalog = func() map[string]catalogEntry {
	var c map[string]catalogEntry
	if err := json.Unmarshal(catalogJSON, &c); err != nil {
		panic("indicators.json: " + err.Error())
	}
	return c
}()

func parseIndicator(path string, raw json.RawMessage) (Operand, error) {
	fields, err := object(path, raw)
	if err != nil {
		return Operand{}, err
	}
	name, err := text(path, fields, "name")
	if err != nil {
		return Operand{}, err
	}
	entry, ok := catalog[name]
	if !ok {
		return Operand{}, invalid(path+".name", "unknown indicator %q; use an API indicator such as sma, ema, rsi, macd, bbands or roc", name)
	}
	interval, err := text(path, fields, "interval")
	if err != nil {
		return Operand{}, err
	}
	if _, ok := candle.StreamInterval(interval); !ok && interval != candle.Daily {
		return Operand{}, invalid(path+".interval", "%q is not supported; use %s", interval, intervals())
	}

	ind := &Indicator{Name: name, Interval: interval, Params: map[string]string{}, Output: entry.Outputs[0]}
	for param, p := range entry.Params {
		if p.Default != nil {
			ind.Params[param] = fmt.Sprint(p.Default)
		}
	}
	for param, value := range fields {
		at := path + "." + param
		switch param {
		case "name", "interval":
		case "output":
			output, err := text(path, fields, "output")
			if err != nil {
				return Operand{}, err
			}
			if !slices.Contains(entry.Outputs, output) {
				return Operand{}, invalid(at, "%s has no output %q; use one of %s", name, output, strings.Join(entry.Outputs, ", "))
			}
			ind.Output = output
		default:
			p, ok := entry.Params[param]
			if !ok {
				return Operand{}, invalid(at, "%s has no such parameter; it takes %s", name, parameterNames(entry))
			}
			if ind.Params[param], err = parseParameter(at, p, value); err != nil {
				return Operand{}, err
			}
		}
	}
	if err := ind.check(path); err != nil {
		return Operand{}, err
	}
	return Operand{Kind: KindIndicator, Key: ind.key(entry), Indicator: ind}, nil
}

func parameterNames(e catalogEntry) string {
	names := []string{"name", "interval"}
	for n := range e.Params {
		names = append(names, n)
	}
	if len(e.Outputs) > 1 {
		names = append(names, "output")
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

func parseParameter(path string, p parameter, raw json.RawMessage) (string, error) {
	switch p.Type {
	case "integer":
		var n *int
		if err := json.Unmarshal(raw, &n); err != nil || n == nil || *n < 1 || *n > 5000 {
			return "", invalid(path, "must be a whole number from 1 to 5000, got %s", clip(raw))
		}
		return strconv.Itoa(*n), nil
	case "number":
		var n *float64
		if err := json.Unmarshal(raw, &n); err != nil || n == nil {
			return "", invalid(path, "must be a number, got %s", clip(raw))
		}
		return strconv.FormatFloat(*n, 'g', -1, 64), nil
	case "boolean":
		var b *bool
		if err := json.Unmarshal(raw, &b); err != nil || b == nil {
			return "", invalid(path, "must be true or false, got %s", clip(raw))
		}
		return strconv.FormatBool(*b), nil
	default:
		var s string
		if err := json.Unmarshal(raw, &s); err != nil || s == "" {
			return "", invalid(path, "must be a non-empty string, got %s", clip(raw))
		}
		for _, allowed := range p.Enum {
			if strings.EqualFold(s, allowed) {
				return allowed, nil
			}
		}
		if len(p.Enum) > 0 {
			return "", invalid(path, "%q is not supported; use one of %s", s, strings.Join(p.Enum, ", "))
		}
		return s, nil
	}
}

func (i *Indicator) check(path string) error {
	if i.Name == "rsi" && i.number("time_period") < 2 {
		return invalid(path+".time_period", "must be at least 2 for rsi")
	}
	if i.Name == "macd" && i.number("fast_period") >= i.number("slow_period") {
		return invalid(path+".fast_period", "must be smaller than slow_period (%s)", i.Params["slow_period"])
	}
	if i.Interval == candle.Daily {
		return nil
	}
	if !candle.Incremental(i.Name) {
		return invalid(path+".name", "%s is available only with interval %s; on the stream use sma, ema, rsi, macd, bbands or roc", i.Name, candle.Daily)
	}
	if !i.fromCloses() {
		return invalid(path, "on the stream indicators are computed from closes only: series_type must be close and ma_type must be SMA")
	}
	for p := range i.Params {
		if strings.HasSuffix(p, "_period") && i.number(p) > candle.MaxPeriod {
			return invalid(path+"."+p, "must be at most %d on the stream", candle.MaxPeriod)
		}
	}
	return nil
}

func (i *Indicator) number(param string) int {
	n, _ := strconv.Atoi(i.Params[param]) // validated by parseParameter
	return n
}

func (i *Indicator) fromCloses() bool {
	series, ma := i.Params["series_type"], i.Params["ma_type"]
	return (series == "" || series == "close") && (ma == "" || ma == "SMA")
}

// Spec returns how to compute the indicator from closes. It is false if only the API can provide it.
func (i *Indicator) Spec() (candle.Spec, bool) {
	if !candle.Incremental(i.Name) || !i.fromCloses() {
		return candle.Spec{}, false
	}
	dev, _ := strconv.ParseFloat(i.Params["sd"], 64) // validated by parseParameter, absent for most indicators
	return candle.Spec{
		Name:   i.Name,
		Period: i.number("time_period"),
		Fast:   i.number("fast_period"),
		Slow:   i.number("slow_period"),
		Signal: i.number("signal_period"),
		StdDev: dev,
	}, true
}

// key looks like rsi(1day,time_period=14). Parameters left at a text default are omitted to keep it short.
func (i *Indicator) key(entry catalogEntry) string {
	parts := make([]string, 0, len(i.Params))
	for name, value := range i.Params {
		if p := entry.Params[name]; p.Type == "string" && value == p.Default {
			continue
		}
		parts = append(parts, name+"="+value)
	}
	sort.Strings(parts)
	key := i.Name + "(" + strings.Join(append([]string{i.Interval}, parts...), ",") + ")"
	if i.Output != entry.Outputs[0] {
		key += "." + i.Output
	}
	return key
}

// endpoints are the per-symbol fundamentals endpoints of the API.
var endpoints = []string{
	"analyst_ratings/light", "analyst_ratings/us_equities", "balance_sheet", "balance_sheet/consolidated",
	"cash_flow", "cash_flow/consolidated", "direct_holders", "dividends", "earnings", "earnings_estimate",
	"eps_revisions", "eps_trend", "etfs/world", "etfs/world/composition", "etfs/world/performance",
	"etfs/world/risk", "etfs/world/summary", "fund_holders", "growth_estimates", "income_statement",
	"income_statement/consolidated", "insider_transactions", "institutional_holders", "key_executives",
	"market_cap", "mutual_funds/world", "mutual_funds/world/composition", "mutual_funds/world/performance",
	"mutual_funds/world/purchase_info", "mutual_funds/world/ratings", "mutual_funds/world/risk",
	"mutual_funds/world/summary", "mutual_funds/world/sustainability", "price_target", "profile", "quote",
	"recommendations", "revenue_estimate", "splits", "statistics", "tax_info",
}

func parseField(path string, raw json.RawMessage) (Operand, error) {
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return Operand{}, invalid(path, `must be a string such as "statistics.valuations_metrics.trailing_pe", got %s`, clip(raw))
	}
	parts := strings.Split(s, ".")
	if !slices.Contains(endpoints, parts[0]) {
		return Operand{}, invalid(path, "unknown endpoint %q; start the path with one of %s", parts[0], strings.Join(endpoints, ", "))
	}
	if len(parts) < 2 || slices.Contains(parts, "") {
		return Operand{}, invalid(path, "%q must be an endpoint and a path in its response, for example earnings.earnings.0.surprise_prc", s)
	}
	return Operand{Kind: KindField, Key: s, Field: &Field{Endpoint: parts[0], Path: parts[1:]}}, nil
}
