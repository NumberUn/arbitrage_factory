package main

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// =============================================================================
// PostgreSQL connection wrapper
// =============================================================================

type PGConn struct {
	pool   *pgxpool.Pool
	logger *zap.Logger
}

func NewPGConn(ctx context.Context, connStr string, logger *zap.Logger) (*PGConn, error) {
	logger.Info("connecting to PostgreSQL", zap.String("url", maskConnStr(connStr)))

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

// Pool returns the underlying pgxpool.Pool for direct query access
func (pg *PGConn) Pool() *pgxpool.Pool {
	return pg.pool
}

func (pg *PGConn) ExecBatch(ctx context.Context, query string, args [][]interface{}) error {
	// Flatten args for single Exec call
	flatArgs := make([]interface{}, 0)
	for _, row := range args {
		flatArgs = append(flatArgs, row...)
	}

	if len(flatArgs) == 0 {
		return nil
	}

	_, err := pg.pool.Exec(ctx, query, flatArgs...)
	if err != nil {
		return fmt.Errorf("exec batch: %w", err)
	}

	return nil
}

func (pg *PGConn) GetExchangeID(ctx context.Context, slug string) (int, error) {
	var id int
	err := pg.pool.QueryRow(ctx,
		"SELECT id FROM exchanges WHERE slug = $1",
		slug,
	).Scan(&id)

	if err != nil {
		return 0, fmt.Errorf("get exchange id: %w", err)
	}

	return id, nil
}

func (pg *PGConn) Close() {
	if pg.pool != nil {
		pg.pool.Close()
	}
}

// =============================================================================
// Redis connection wrapper
// =============================================================================

type RedisConnImpl struct {
	client *redis.Client
	logger *zap.Logger
}

func NewRedisConn(ctx context.Context, addr string, logger *zap.Logger) (*RedisConnImpl, error) {
	logger.Info("connecting to Redis", zap.String("url", addr))

	// Parse Redis URL
	opt, err := redis.ParseURL(addr)
	if err != nil {
		return nil, fmt.Errorf("parse redis url: %w", err)
	}

	// Create client
	client := redis.NewClient(opt)

	// Verify connection
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("ping redis: %w", err)
	}

	logger.Info("connected to Redis")
	return &RedisConnImpl{client: client, logger: logger}, nil
}

func (r *RedisConnImpl) Publish(ctx context.Context, channel string, message string) error {
	if err := r.client.Publish(ctx, channel, message).Err(); err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	return nil
}

func (r *RedisConnImpl) Set(ctx context.Context, key string, value string, ttl time.Duration) error {
	if err := r.client.Set(ctx, key, value, ttl).Err(); err != nil {
		return fmt.Errorf("set: %w", err)
	}
	return nil
}

func (r *RedisConnImpl) Close() error {
	return r.client.Close()
}

// maskConnStr hides password in connection string for logging
func maskConnStr(s string) string {
	// Simple masking — replace password between : and @ 
	return "postgres://***@***"
}
