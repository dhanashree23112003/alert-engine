// Package repository stores daily rule states and cached API data.
package repository

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"time"

	alerts "alert-engine/app/alert/repository"
	"alert-engine/app/daily"
	"alert-engine/app/storage"
)

// Repository stores states and the cache in SQLite.
type Repository struct{ db *storage.DB }

// New returns a repository.
func New(db *storage.DB) *Repository { return &Repository{db} }

// States returns the saved states for a symbol by rule ID.
func (r *Repository) States(ctx context.Context, symbol string) (map[string]daily.State, error) {
	rows, err := r.db.Read.QueryContext(ctx, `SELECT rule_id, active, last_candle FROM rule_states WHERE symbol = ?`, symbol)
	if err != nil {
		return nil, fmt.Errorf("load daily states: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]daily.State{}
	for rows.Next() {
		s := daily.State{Symbol: symbol}
		if err := rows.Scan(&s.RuleID, &s.Active, &s.LastCandle); err != nil {
			return nil, fmt.Errorf("read daily state: %w", err)
		}
		out[s.RuleID] = s
	}
	return out, rows.Err()
}

// Save writes states and alerts in one transaction.
func (r *Repository) Save(ctx context.Context, c daily.Changes) error {
	return r.db.Update(ctx, func(tx *sql.Tx) error {
		for _, s := range c.States {
			// The rule may have been deleted while it was being checked.
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO rule_states (rule_id, symbol, active, last_candle)
				SELECT ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM rules WHERE id = ?)
				ON CONFLICT (rule_id, symbol) DO UPDATE SET active = excluded.active, last_candle = excluded.last_candle`,
				s.RuleID, s.Symbol, s.Active, s.LastCandle, s.RuleID); err != nil {
				return fmt.Errorf("save daily state: %w", err)
			}
		}
		return alerts.Insert(ctx, tx, c.Alerts)
	})
}

// Cached returns a cached value and its expiry, if it has not expired.
func (r *Repository) Cached(ctx context.Context, key string) ([]byte, time.Time, bool, error) {
	var body []byte
	var expires int64
	err := r.db.Read.QueryRowContext(ctx, `SELECT body, expires_at FROM api_cache WHERE key = ? AND expires_at > ?`,
		key, storage.Micros(time.Now())).Scan(&body, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, time.Time{}, false, nil
	}
	if err != nil {
		return nil, time.Time{}, false, fmt.Errorf("read cache: %w", err)
	}
	if body, err = unpack(body); err != nil {
		return nil, time.Time{}, false, fmt.Errorf("unpack cached %s: %w", key, err)
	}
	return body, storage.Time(expires), true, nil
}

// Cache stores a value until it expires.
func (r *Repository) Cache(ctx context.Context, key string, body []byte, expires time.Time) error {
	packed, err := pack(body)
	if err != nil {
		return fmt.Errorf("pack %s: %w", key, err)
	}
	return r.db.Update(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO api_cache (key, body, expires_at) VALUES (?, ?, ?)`,
			key, packed, storage.Micros(expires))
		if err != nil {
			return fmt.Errorf("write cache: %w", err)
		}
		return nil
	})
}

// Purge deletes expired cache entries.
func (r *Repository) Purge(ctx context.Context) error {
	return r.db.Update(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM api_cache WHERE expires_at <= ?`, storage.Micros(time.Now())); err != nil {
			return fmt.Errorf("purge cache: %w", err)
		}
		return nil
	})
}

// Compressed, the candles of a thousand symbols take megabytes instead of a tenth of the volume.
func pack(body []byte) ([]byte, error) {
	var out bytes.Buffer
	w := gzip.NewWriter(&out)
	if _, err := w.Write(body); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func unpack(packed []byte) ([]byte, error) {
	r, err := gzip.NewReader(bytes.NewReader(packed))
	if err != nil {
		return nil, err
	}
	return io.ReadAll(r)
}
