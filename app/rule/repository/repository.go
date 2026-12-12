// Package repository stores rules.
package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"alert-engine/app/rule"
	"alert-engine/app/storage"
)

// Repository stores rules in SQLite.
type Repository struct{ db *storage.DB }

// New returns a repository.
func New(db *storage.DB) *Repository { return &Repository{db} }

const columns = `id, user_id, name, symbols, condition, created_at`

// Insert saves a new rule.
func (r *Repository) Insert(ctx context.Context, x *rule.Rule) error {
	symbols, err := json.Marshal(x.Symbols)
	if err != nil {
		return fmt.Errorf("encode symbols: %w", err)
	}
	return r.db.Update(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO rules (`+columns+`) VALUES (?, ?, ?, ?, ?, ?)`,
			x.ID, x.UserID, x.Name, string(symbols), string(x.Source), storage.Micros(x.CreatedAt))
		if err != nil {
			return fmt.Errorf("insert rule: %w", err)
		}
		return nil
	})
}

// Delete removes a rule and its state. Alerts it has fired stay.
func (r *Repository) Delete(ctx context.Context, id string) error {
	return r.db.Update(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM rules WHERE id = ?`, id); err != nil {
			return fmt.Errorf("delete rule: %w", err)
		}
		return nil
	})
}

// Get returns a user's rule, or rule.ErrNotFound.
func (r *Repository) Get(ctx context.Context, userID, id string) (*rule.Rule, error) {
	x, err := scan(r.db.Read.QueryRowContext(ctx, `SELECT `+columns+` FROM rules WHERE id = ? AND user_id = ?`, id, userID))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, rule.ErrNotFound
	}
	return x, err
}

// ByUser returns a user's rules, oldest first.
func (r *Repository) ByUser(ctx context.Context, userID string) ([]*rule.Rule, error) {
	return r.query(ctx, `WHERE user_id = ? ORDER BY created_at, rowid`, userID)
}

// All returns every rule.
func (r *Repository) All(ctx context.Context) ([]*rule.Rule, error) {
	return r.query(ctx, `ORDER BY created_at, rowid`)
}

func (r *Repository) query(ctx context.Context, clause string, args ...any) ([]*rule.Rule, error) {
	rows, err := r.db.Read.QueryContext(ctx, `SELECT `+columns+` FROM rules `+clause, args...)
	if err != nil {
		return nil, fmt.Errorf("query rules: %w", err)
	}
	defer func() { _ = rows.Close() }()
	rules := []*rule.Rule{}
	for rows.Next() {
		x, err := scan(rows)
		if err != nil {
			return nil, err
		}
		rules = append(rules, x)
	}
	return rules, rows.Err()
}

func scan(row interface{ Scan(...any) error }) (*rule.Rule, error) {
	var id, userID, name, symbols, condition string
	var created int64
	if err := row.Scan(&id, &userID, &name, &symbols, &condition, &created); err != nil {
		return nil, fmt.Errorf("read rule: %w", err)
	}
	// Going through the parser again keeps one definition of what a valid rule is.
	body, err := json.Marshal(map[string]any{
		"name": name, "symbols": json.RawMessage(symbols), "condition": json.RawMessage(condition),
	})
	if err != nil {
		return nil, fmt.Errorf("encode rule %s: %w", id, err)
	}
	x, err := rule.Parse(body)
	if err != nil {
		return nil, fmt.Errorf("parse stored rule %s: %w", id, err)
	}
	x.ID, x.UserID, x.CreatedAt = id, userID, storage.Time(created)
	return x, nil
}
