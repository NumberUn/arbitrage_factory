package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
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
//
// Two non-default settings are applied to make the pool safe for the daily
// 24h analytical workload (T-136):
//
//  1. MaxConns = 12. The runner fans out spread analysis across all pair
//     combinations (~520 in T-130). Unbounded concurrency saturated
//     TimescaleDB and produced wall-clock timeouts on every query. With 12
//     connections the worker pool naturally serializes on connection
//     acquisition, so the database sees at most 12 concurrent reads.
//
//  2. AfterConnect runs `SET statement_timeout = '15min'` on every session.
//     The cluster has a global statement_timeout of 5 minutes (set in T-126
//     to prevent stuck OLTP writes), but our 24h aggregations over
//     uncompressed orderbook_snapshots chunks legitimately need longer.
//     15min gives headroom; the runner's per-pair budget (10min in daily.go)
//     and the outer context (6h in main.go) remain the real upper bounds,
//     so a runaway query still cannot stall the binary indefinitely.
func NewPGConn(ctx context.Context, dsn string, logger *zap.Logger) (*PGConn, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.ParseConfig: %w", err)
	}
	cfg.MaxConns = 12
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		if _, err := conn.Exec(ctx, "SET statement_timeout = '15min'"); err != nil {
			return fmt.Errorf("set statement_timeout: %w", err)
		}
		return nil
	}

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.NewWithConfig: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}
	logger.Info("connected to PostgreSQL",
		zap.Int32("max_conns", cfg.MaxConns),
		zap.String("statement_timeout", "15min"),
	)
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
