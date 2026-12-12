// Package repository stores the state of the stream engine.
package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	alerts "alert-engine/app/alert/repository"
	"alert-engine/app/candle"
	"alert-engine/app/storage"
	"alert-engine/app/stream"
)

// Repository stores ticks, candles and rule states.
type Repository struct{ db *storage.DB }

// New returns a repository.
func New(db *storage.DB) *Repository { return &Repository{db} }

// Load reads a symbol's state.
func (r *Repository) Load(ctx context.Context, symbol string) (stream.State, error) {
	s := stream.State{Candles: map[string][]candle.Candle{}, Active: map[string]bool{}}

	var price float64
	var at int64
	err := r.db.Read.QueryRowContext(ctx, `SELECT price, time FROM last_ticks WHERE symbol = ?`, symbol).Scan(&price, &at)
	switch {
	case err == nil:
		s.Last = &stream.Tick{Symbol: symbol, Price: price, Time: storage.Time(at)}
	case !errors.Is(err, sql.ErrNoRows):
		return s, fmt.Errorf("load last tick: %w", err)
	}

	for _, interval := range candle.StreamIntervals() {
		if s.Candles[interval], err = r.candles(ctx, symbol, interval); err != nil {
			return s, err
		}
	}

	rows, err := r.db.Read.QueryContext(ctx, `SELECT rule_id, active FROM rule_states WHERE symbol = ?`, symbol)
	if err != nil {
		return s, fmt.Errorf("load rule states: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var id string
		var active bool
		if err := rows.Scan(&id, &active); err != nil {
			return s, fmt.Errorf("read rule state: %w", err)
		}
		s.Active[id] = active
	}
	return s, rows.Err()
}

func (r *Repository) candles(ctx context.Context, symbol, interval string) ([]candle.Candle, error) {
	rows, err := r.db.Read.QueryContext(ctx, `
		SELECT start, close FROM candles WHERE symbol = ? AND interval = ? ORDER BY start DESC LIMIT ?`,
		symbol, interval, candle.HistoryLimit)
	if err != nil {
		return nil, fmt.Errorf("load candles: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var out []candle.Candle
	for rows.Next() {
		var c candle.Candle
		var start int64
		if err := rows.Scan(&start, &c.Close); err != nil {
			return nil, fmt.Errorf("read candle: %w", err)
		}
		c.Start = storage.Time(start)
		out = append(out, c)
	}
	slices.Reverse(out)
	return out, rows.Err()
}

// Save writes the changes in one transaction, so an alert and the state that stops it from repeating cannot be separated.
func (r *Repository) Save(ctx context.Context, c stream.Changes) error {
	return r.db.Update(ctx, func(tx *sql.Tx) error {
		for _, t := range c.Last {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO last_ticks (symbol, price, time) VALUES (?, ?, ?)
				ON CONFLICT (symbol) DO UPDATE SET price = excluded.price, time = excluded.time`,
				t.Symbol, t.Price, storage.Micros(t.Time)); err != nil {
				return fmt.Errorf("save last tick: %w", err)
			}
		}
		for _, x := range c.Candles {
			if err := insertCandle(ctx, tx, x.Symbol, x.Interval, x.Candle); err != nil {
				return err
			}
		}
		for _, p := range c.Prune {
			if _, err := tx.ExecContext(ctx, `DELETE FROM candles WHERE symbol = ? AND interval = ? AND start < ?`,
				p.Symbol, p.Interval, storage.Micros(p.Before)); err != nil {
				return fmt.Errorf("prune candles: %w", err)
			}
		}
		for _, s := range c.States {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO rule_states (rule_id, symbol, active) VALUES (?, ?, ?)
				ON CONFLICT (rule_id, symbol) DO UPDATE SET active = excluded.active`,
				s.RuleID, s.Symbol, s.Active); err != nil {
				return fmt.Errorf("save rule state: %w", err)
			}
		}
		return alerts.Insert(ctx, tx, c.Alerts)
	})
}

// ReplaceCandles stores a warmed-up history in place of the old one.
func (r *Repository) ReplaceCandles(ctx context.Context, symbol, interval string, candles []candle.Candle) error {
	return r.db.Update(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM candles WHERE symbol = ? AND interval = ?`, symbol, interval); err != nil {
			return fmt.Errorf("clear candles: %w", err)
		}
		for _, c := range candles {
			if err := insertCandle(ctx, tx, symbol, interval, c); err != nil {
				return err
			}
		}
		return nil
	})
}

func insertCandle(ctx context.Context, tx *sql.Tx, symbol, interval string, c candle.Candle) error {
	if _, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO candles (symbol, interval, start, close) VALUES (?, ?, ?, ?)`,
		symbol, interval, storage.Micros(c.Start), c.Close); err != nil {
		return fmt.Errorf("save candle: %w", err)
	}
	return nil
}
