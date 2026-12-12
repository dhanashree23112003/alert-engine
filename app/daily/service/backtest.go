// Package service checks rules on daily candles, for backtests and every day.
package service

import (
	"context"
	"slices"
	"strings"

	"golang.org/x/sync/errgroup"

	"alert-engine/app/candle"
	"alert-engine/app/daily"
	"alert-engine/app/rule"
	"alert-engine/app/twelvedata"
)

// MaxDays is the longest backtest window.
const MaxDays = 1000

const parallelLoads = 16

// Loader loads daily data for a symbol.
type Loader interface {
	Load(ctx context.Context, p twelvedata.Priority, symbol string, operands []rule.Operand, days int) (*daily.Dataset, error)
	News(ctx context.Context, p twelvedata.Priority, symbol string) ([]daily.News, error)
}

// Backtest returns when a rule would have fired over the last days trading days of each symbol, oldest first.
func Backtest(ctx context.Context, source Loader, r *rule.Rule, days int) ([]daily.Firing, error) {
	if err := checkBacktest(r); err != nil {
		return nil, err
	}
	perSymbol := make([][]daily.Firing, len(r.Symbols))
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(parallelLoads)
	for i, symbol := range r.Symbols {
		group.Go(func() error {
			data, err := source.Load(ctx, twelvedata.Interactive, symbol, r.Operands(), days+1)
			if twelvedata.NoData(err) {
				return rule.Invalid("symbols", "no daily data for %s: %v", symbol, err)
			}
			if err != nil {
				return err
			}
			for _, o := range r.Operands() {
				if problem, ok := data.Problems[o.Key]; ok {
					return rule.Invalid("backtest", "%s is not available for %s: %s", o.Key, symbol, problem)
				}
			}
			// The day before the window only tells whether the condition already held.
			from, active := len(data.Dates)-days, false
			if from > 0 {
				active = r.Condition.Eval(data.At(from - 1))
			}
			perSymbol[i], _ = data.Run(r, max(from, 0), active)
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	firings := slices.Concat(perSymbol...)
	slices.SortStableFunc(firings, func(a, b daily.Firing) int { return strings.Compare(a.Date, b.Date) })
	return firings, nil
}

func checkBacktest(r *rule.Rule) error {
	if r.OnNews() {
		return rule.Invalid("backtest", "news rules have no history to test on")
	}
	for _, o := range r.Operands() {
		if o.Kind == rule.KindIndicator && o.Indicator.Interval != candle.Daily {
			return rule.Invalid("backtest", "runs on daily candles, but the rule uses %s; change its interval to %s", o.Key, candle.Daily)
		}
	}
	for _, s := range r.Symbols {
		if rule.IsEval(s) {
			return rule.Invalid("backtest", "%s has no daily candles", s)
		}
	}
	return nil
}
