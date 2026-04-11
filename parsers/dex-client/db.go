package main

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// PGConn wraps PostgreSQL connection pool
type PGConn struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

// NewPGConn creates a new PostgreSQL connection pool
func NewPGConn(ctx context.Context, connStr string, logger *zap.Logger) (*PGConn, error) {
	logger.Info("connecting to PostgreSQL", zap.String("url", "***"))

	pool, err := pgxpool.New(ctx, connStr)
	if err != nil {
		return nil, fmt.Errorf("pgxpool.New: %w", err)
	}

	// Verify connection
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping database: %w", err)
	}

	logger.Info("connected to PostgreSQL")
	return &PGConn{pool: pool, logger: logger}, nil
}

// GetExchangeID retrieves the exchange ID by slug
func (pg *PGConn) GetExchangeID(ctx context.Context, slug string) (int, error) {
	var id int
	err := pg.pool.QueryRow(ctx,
		"SELECT id FROM exchanges WHERE slug = $1",
		slug,
	).Scan(&id)

	if err != nil {
		return 0, fmt.Errorf("get exchange id for %s: %w", slug, err)
	}

	return id, nil
}

// Close closes the database connection pool
func (pg *PGConn) Close() {
	if pg.pool != nil {
		pg.pool.Close()
	}
}

// Exec executes a query with the given arguments
func (pg *PGConn) Exec(ctx context.Context, query string, args ...interface{}) (interface{}, error) {
	result, err := pg.pool.Exec(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("exec: %w", err)
	}
	return result, nil
}
