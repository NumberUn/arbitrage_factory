package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// =============================================================================
// Postgres connection wrapper for the daily-report-runner.
//
// One-shot binary: we open a pool, run the daily aggregation, close the pool.
// Mirrors parsers/go-parser/db.go in shape, trimmed to what the runner needs.
// =============================================================================

// PGConn wraps a pgx connection pool used by the daily aggregation.
type PGConn struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

// NewPGConn opens a connection pool and verifies the connection.
func NewPGConn(ctx context.Context, dsn string, logger *zap.Logger) (*PGConn, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.New: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	logger.Info("connected to PostgreSQL")
	return &PGConn{pool: pool, logger: logger}, nil
}

// Pool returns the underlying pgx pool.
func (pg *PGConn) Pool() *pgxpool.Pool {
	return pg.pool
}

// Close releases the pool.
func (pg *PGConn) Close() {
	if pg.pool != nil {
		pg.pool.Close()
	}
}
