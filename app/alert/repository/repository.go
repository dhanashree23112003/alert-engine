// Package repository stores alerts.
package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"alert-engine/app/alert"
	"alert-engine/app/storage"
)

// Repository reads alerts.
type Repository struct{ db *storage.DB }

// New returns a repository.
func New(db *storage.DB) *Repository { return &Repository{db} }

// Insert saves alerts in the caller's transaction, together with the state that says they have fired.
// The detection time is taken here: the write lock is held, so alerts are numbered in the order they become visible.
func Insert(ctx context.Context, tx *sql.Tx, alerts []alert.Alert) error {
	if len(alerts) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO alerts (id, rule_id, user_id, symbol, triggered_at, received_at, detected_at, vals, dedupe_key)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT (dedupe_key) DO NOTHING`)
	if err != nil {
		return fmt.Errorf("prepare alerts: %w", err)
	}
	defer func() { _ = stmt.Close() }()

	now := time.Now()
	for _, a := range alerts {
		values, err := json.Marshal(a.Values)
		if err != nil {
			return fmt.Errorf("encode alert values: %w", err)
		}
		var dedupe, received any
		if !a.ReceivedAt.IsZero() {
			received = storage.Micros(a.ReceivedAt)
		}
		if a.Event != "" {
			dedupe = a.RuleID + " " + a.Symbol + " " + a.Event
		}
		if _, err := stmt.ExecContext(ctx, a.ID, a.RuleID, a.UserID, a.Symbol,
			storage.Micros(a.TriggeredAt), received, storage.Micros(now), string(values), dedupe); err != nil {
			return fmt.Errorf("insert alert: %w", err)
		}
	}
	return nil
}

// Since returns a user's alerts detected at or after since, oldest first.
func (r *Repository) Since(ctx context.Context, userID string, since time.Time) ([]alert.Alert, error) {
	from := storage.Micros(since)
	if since.Nanosecond()%1000 != 0 {
		from++ // stored times have microseconds, so round up to stay at or after since
	}
	rows, err := r.db.Read.QueryContext(ctx, `
		SELECT id, rule_id, symbol, triggered_at, received_at, detected_at, vals FROM alerts
		WHERE user_id = ? AND detected_at >= ? ORDER BY detected_at, seq`, userID, from)
	if err != nil {
		return nil, fmt.Errorf("query alerts: %w", err)
	}
	defer func() { _ = rows.Close() }()

	alerts := []alert.Alert{}
	for rows.Next() {
		a := alert.Alert{UserID: userID}
		var triggered, detected int64
		var received sql.NullInt64
		var values string
		if err := rows.Scan(&a.ID, &a.RuleID, &a.Symbol, &triggered, &received, &detected, &values); err != nil {
			return nil, fmt.Errorf("read alert: %w", err)
		}
		if err := json.Unmarshal([]byte(values), &a.Values); err != nil {
			return nil, fmt.Errorf("decode values of alert %s: %w", a.ID, err)
		}
		a.TriggeredAt, a.DetectedAt = storage.Time(triggered), storage.Time(detected)
		if received.Valid {
			a.ReceivedAt = storage.Time(received.Int64)
		}
		alerts = append(alerts, a)
	}
	return alerts, rows.Err()
}
