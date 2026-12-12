// Command loadgen floods a local engine with ticks whose alerts are known in advance and checks every single one.
//
//	go build -o alert-engine . && go run ./evals/loadgen                  # flood POST /eval/ticks
//	go run ./evals/loadgen -kills 3                                       # the same, with kill -9 during the flood
//	go run ./evals/loadgen -mode live                                     # flood the WebSocket path from a fake price stream
//	go run ./evals/loadgen -mode live -rate 20000                         # the same at a steady rate, to measure latency
//	go run ./evals/loadgen -mode live -rate 5000 -ticks 200000 -stall 30s # the same while the database takes no writes
//
// It starts its own engine on an empty database with a made-up API key, so it spends no credits and touches no real data.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"net/http"
	"os"
	"slices"
	"time"
)

type options struct {
	mode, engine                  string
	rules, symbols, users         int
	ticks, batch, parallel, kills int
	rate, drops                   int
	seed                          uint64
	keep                          bool
	stall                         time.Duration
}

// watch is a rule of the test.
type watch struct {
	user, symbol, op string
	value            float64
	id               string
}

// tick is one price. sent is when it left for the engine.
type tick struct {
	symbol int
	price  float64
	at     time.Time
	sent   time.Time
}

// firing identifies an alert that has to exist exactly once. The time of a live alert is when the engine received the
// tick, which is not known in advance, so every live price of a symbol is different and identifies the tick instead.
type firing struct {
	rule  string
	at    int64 // microseconds, eval only
	price float64
}

func newFiring(mode, rule string, at time.Time, price float64) firing {
	if mode == "live" {
		return firing{rule: rule, price: price}
	}
	return firing{rule, at.UnixMicro(), price}
}

func main() {
	var o options
	flag.StringVar(&o.mode, "mode", "eval", "eval floods POST /eval/ticks, live floods the WebSocket")
	flag.StringVar(&o.engine, "engine", "./alert-engine", "engine binary")
	flag.IntVar(&o.rules, "rules", 5000, "number of rules")
	flag.IntVar(&o.symbols, "symbols", 200, "number of symbols")
	flag.IntVar(&o.users, "users", 300, "number of users")
	flag.IntVar(&o.ticks, "ticks", 500000, "number of ticks")
	flag.IntVar(&o.batch, "batch", 500, "eval: ticks per request")
	flag.IntVar(&o.parallel, "parallel", 16, "eval: requests at the same time")
	flag.IntVar(&o.kills, "kills", 0, "eval: how many times to kill -9 the engine during the flood")
	flag.IntVar(&o.rate, "rate", 0, "live: ticks per second, 0 for as fast as possible")
	flag.IntVar(&o.drops, "drops", 0, "live: how many times to close the connection during the flood")
	flag.DurationVar(&o.stall, "stall", 0, "live: block the engine's database for this long in the middle of the flood")
	flag.Uint64Var(&o.seed, "seed", 7, "random seed")
	flag.BoolVar(&o.keep, "keep", false, "keep the database and the engine's log")
	flag.Parse()
	if err := run(context.Background(), o); err != nil {
		fmt.Println("FAIL:", err)
		os.Exit(1)
	}
	fmt.Println("PASS")
}

func run(ctx context.Context, o options) error {
	if o.mode != "eval" && o.mode != "live" {
		return fmt.Errorf("unknown mode %q", o.mode)
	}
	rng := rand.New(rand.NewPCG(o.seed, o.seed))
	rules, ticks := plan(o, rng)

	var feed *fakeFeed
	if o.mode == "live" {
		feed = newFakeFeed()
		defer feed.close()
	}
	e, err := startEngine(ctx, o, feed)
	if err != nil {
		return err
	}
	defer e.stop(o.keep)

	began := time.Now()
	if err := e.createRules(ctx, rules); err != nil {
		return err
	}
	fmt.Printf("%d rules for %d users on %d symbols created in %.1f s\n", o.rules, o.users, o.symbols, time.Since(began).Seconds())
	want := expected(o.mode, rules, ticks)

	if o.mode == "live" {
		err = floodLive(ctx, o, e, feed, ticks, len(rules))
	} else {
		err = floodEval(ctx, o, e, ticks)
	}
	if err != nil {
		return err
	}
	return check(ctx, o, e, rules, ticks, want)
}

// plan makes the rules and a random walk for every symbol. Symbols take turns, so each one's times go up.
func plan(o options, rng *rand.Rand) ([]watch, []tick) {
	ops := []string{"gt", "lt", "crosses_above", "crosses_below"}
	rules := make([]watch, o.rules)
	for i := range rules {
		rules[i] = watch{
			user: fmt.Sprintf("load-%d", i%o.users), symbol: symbolName(o.mode, i%o.symbols),
			op: ops[rng.IntN(len(ops))], value: 95 + math.Round(rng.Float64()*1000)/100,
		}
	}
	start := time.Now().UTC().Truncate(time.Hour).Add(-24 * time.Hour)
	prices := slices.Repeat([]float64{100}, o.symbols)
	ticks := make([]tick, o.ticks)
	for i := range ticks {
		s := i % o.symbols
		prices[s] = math.Round((prices[s]+[]float64{-0.5, -0.1, 0.1, 0.5}[rng.IntN(4)])*100) / 100
		// One candle closes every 60 ticks of a symbol.
		ticks[i] = tick{symbol: s, price: prices[s], at: start.Add(time.Duration(i/o.symbols) * time.Second)}
		if o.mode == "live" {
			ticks[i].at = ticks[i].at.Truncate(time.Minute)
			ticks[i].price += float64(i/o.symbols) * 1e-8 // makes it unique
		}
	}
	return rules, ticks
}

func symbolName(mode string, i int) string {
	if mode == "live" {
		return fmt.Sprintf("LOAD%d/USD", i)
	}
	return fmt.Sprintf("EVAL:LOAD%d", i)
}

// expected works out the alerts without any of the engine's code. The value is the index of the tick that fires.
func expected(mode string, rules []watch, ticks []tick) map[firing]int {
	type state struct {
		active bool
		rule   *watch
	}
	bySymbol := map[string][]*state{}
	for i := range rules {
		bySymbol[rules[i].symbol] = append(bySymbol[rules[i].symbol], &state{rule: &rules[i]})
	}
	out := map[firing]int{}
	previous := map[int]float64{}
	symbols := map[int][]*state{}
	for i, t := range ticks {
		before, known := previous[t.symbol]
		if !known {
			symbols[t.symbol] = bySymbol[symbolName(mode, t.symbol)]
		}
		for _, s := range symbols[t.symbol] {
			var holds bool
			switch v := s.rule.value; s.rule.op {
			case "gt":
				holds = t.price > v
			case "lt":
				holds = t.price < v
			case "crosses_above":
				holds = known && before <= v && t.price > v
			case "crosses_below":
				holds = known && before >= v && t.price < v
			}
			if holds && !s.active {
				out[newFiring(mode, s.rule.id, t.at, t.price)] = i
			}
			s.active = holds
		}
		previous[t.symbol] = t.price
	}
	return out
}

// check compares the engine's alerts with the expected ones, one by one.
func check(ctx context.Context, o options, e *engine, rules []watch, ticks []tick, want map[firing]int) error {
	found, err := e.settledAlerts(ctx, rules, len(want))
	if err != nil {
		return err
	}
	seen := map[firing]int{}
	var extra, repeated int
	var sinceSent, sinceTriggered []time.Duration
	var finished time.Time
	for _, a := range found {
		k := newFiring(o.mode, a.RuleID, a.TriggeredAt, a.Values.Price)
		i, ok := want[k]
		seen[k]++
		switch {
		case !ok:
			extra++
			continue
		case seen[k] > 1:
			repeated++
			continue
		}
		sinceSent = append(sinceSent, a.DetectedAt.Sub(ticks[i].sent))
		if a.DetectedAt.After(finished) {
			finished = a.DetectedAt
		}
		if o.mode == "live" {
			sinceTriggered = append(sinceTriggered, a.DetectedAt.Sub(a.TriggeredAt))
		}
	}
	missing := 0
	for k := range want {
		if seen[k] == 0 {
			missing++
		}
	}
	fmt.Printf("alerts: %d fired, %d expected; %d missing, %d repeated, %d unexpected\n",
		len(found), len(want), missing, repeated, extra)
	if took := finished.Sub(ticks[0].sent).Seconds(); o.mode == "live" && took > 0 {
		fmt.Printf("from the first tick to the last alert: %.2f s, so the engine handled %.0f ticks a second\n", took, float64(len(ticks))/took)
	}
	if o.kills == 0 { // a request that was sent again has no single sending time
		printLatency("detected_at - sent by loadgen", sinceSent)
		printLatency("detected_at - triggered_at", sinceTriggered)
	}
	if status, stats, err := e.call(ctx, http.MethodGet, "/stats", nil); err == nil && status == http.StatusOK {
		fmt.Printf("the engine's own numbers: %s\n", stats)
	}
	if missing+repeated+extra > 0 {
		return errors.New("the alerts are wrong")
	}
	return nil
}

func printLatency(name string, d []time.Duration) {
	if len(d) == 0 {
		return // the times of EVAL: ticks are made up
	}
	slices.Sort(d)
	at := func(p float64) time.Duration {
		return d[min(len(d)-1, int(float64(len(d))*p))].Round(10 * time.Microsecond)
	}
	fmt.Printf("%s: p50 %v, p99 %v, max %v\n", name, at(.5), at(.99), at(1))
}
