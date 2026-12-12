// Package storage opens the engine's SQLite database.
package storage

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite" // registers the sqlite driver
)

//go:embed schema.sql
var schema string

// DB has one writing connection, because SQLite allows a single writer, and a pool of readers that never wait for it.
type DB struct {
	write *sql.DB
	Read  *sql.DB
}

// Open opens the database file and creates missing tables.
func Open(ctx context.Context, path string) (*DB, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create database folder: %w", err)
	}
	// With WAL and synchronous=NORMAL a committed transaction survives a killed process without an fsync per commit.
	dsn := (&url.URL{Scheme: "file", Opaque: url.PathEscape(path)}).String() +
		"?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)&_pragma=busy_timeout(5000)"
	write, err := sql.Open("sqlite", dsn+"&_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	write.SetMaxOpenConns(1)
	if _, err := write.ExecContext(ctx, schema); err != nil {
		return nil, errors.Join(fmt.Errorf("create tables: %w", err), write.Close())
	}
	read, err := sql.Open("sqlite", dsn+"&_pragma=query_only(1)")
	if err != nil {
		return nil, errors.Join(fmt.Errorf("open database for reading: %w", err), write.Close())
	}
	read.SetMaxOpenConns(8)
	read.SetMaxIdleConns(8)
	return &DB{write: write, Read: read}, nil
}

// Close closes the database.
func (db *DB) Close() error { return errors.Join(db.Read.Close(), db.write.Close()) }

// Update runs f in a transaction that is committed only if f succeeds.
// It ignores cancellation, so a client that goes away cannot interrupt a commit.
func (db *DB) Update(ctx context.Context, f func(tx *sql.Tx) error) error {
	tx, err := db.write.BeginTx(context.WithoutCancel(ctx), nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	if err := f(tx); err != nil {
		return errors.Join(err, tx.Rollback())
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// Micros converts a time to its stored form.
func Micros(t time.Time) int64 { return t.UnixMicro() }

// Time converts a stored time back.
func Time(micros int64) time.Time { return time.UnixMicro(micros).UTC() }
