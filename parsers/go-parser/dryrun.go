package main

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Shared interfaces used by both real and dry-run modes

// AppDB is the full database interface used in main() — superset of DBConn
type AppDB interface {
	DBConn
	GetExchangeID(ctx context.Context, slug string) (int, error)
	Close()
}

// WriterConn is the writer interface used in main()
type WriterConn interface {
	Add(tob *EffectiveTOB)
	Start(ctx context.Context)
	GetStats() map[string]interface{}
}

// =============================================================================
// DRY_RUN mode — no DB or Redis required
//
// Set DRY_RUN=true to run the parser locally without Postgres/Redis.
// All orderbook snapshots are printed to stdout instead of written to DB.
// Exchange IDs are assigned sequentially (1, 2, ...).
// Useful for testing new parsers before deploying.
// =============================================================================

// NullDB satisfies DBConn, silently drops writes
type NullDB struct {
	logger *zap.Logger
}

func (n *NullDB) ExecBatch(ctx context.Context, query string, args [][]interface{}) error {
	return nil // silently drop
}

// NullPGConn satisfies the full PGConn interface used in main()
// Uses a slug→id map built at startup from config (no DB needed)
type NullPGConn struct {
	slugIDs map[string]int
}

func (n *NullPGConn) ExecBatch(ctx context.Context, query string, args [][]interface{}) error {
	return nil
}

func (n *NullPGConn) GetExchangeID(ctx context.Context, slug string) (int, error) {
	if id, ok := n.slugIDs[slug]; ok {
		return id, nil
	}
	return 0, fmt.Errorf("exchange not found (dry-run): %s", slug)
}

func (n *NullPGConn) Close() {}

// NullRedis satisfies RedisConn, does nothing
type NullRedis struct{}

func (r *NullRedis) Publish(ctx context.Context, channel string, message string) error { return nil }
func (r *NullRedis) Set(ctx context.Context, key string, value string, ttl time.Duration) error {
	return nil
}
func (r *NullRedis) Close() error { return nil }

// DryRunExchangeMap returns sequential IDs for exchanges (1, 2, ...)
// mirroring what GetExchangeID would return from real DB
func DryRunExchangeMap(exchanges []ExchangeConfig) map[string]int {
	m := make(map[string]int, len(exchanges))
	for i, ex := range exchanges {
		m[ex.Slug] = i + 1
	}
	return m
}

// DryRunWriter wraps BatchWriter but also prints each TOB to stdout
type DryRunWriter struct {
	inner    *BatchWriter
	logger   *zap.Logger
	count    int64
	idToSlug map[int]string // exchange_id → slug for readable logs
}

func NewDryRunWriter(logger *zap.Logger, idToSlug map[int]string) *DryRunWriter {
	nullDB := &NullDB{logger: logger}
	inner := NewBatchWriter(nullDB, 100, 1000, 50000, logger)
	return &DryRunWriter{inner: inner, logger: logger, idToSlug: idToSlug}
}

func (dw *DryRunWriter) Start(ctx context.Context) {
	dw.inner.Start(ctx)
}

func (dw *DryRunWriter) Add(tob *EffectiveTOB) {
	dw.count++
	dw.inner.Add(tob)

	// Exchange name (slug) for readable output
	exchange := dw.idToSlug[tob.ExchangeID]
	if exchange == "" {
		exchange = fmt.Sprintf("id=%d", tob.ExchangeID)
	}

	// Latency display:
	//   "net=Xms"  — real network latency from exchange timestamp
	//   "~est=Xms" — interval-estimated latency (no exchange timestamp)
	//   "int=Xµs"  — only internal processing time (no data yet for estimation)
	var latStr string
	switch {
	case tob.LatencyMs != 0 && tob.LatencyEstimated:
		latStr = fmt.Sprintf("~est=%dms", tob.LatencyMs)
	case tob.LatencyMs != 0:
		latStr = fmt.Sprintf("net=%dms", tob.LatencyMs)
	default:
		latStr = fmt.Sprintf("int=%dµs", tob.InternalLatencyUs)
	}

	dw.logger.Info("◀ ob",
		zap.String("exchange", exchange),
		zap.String("pair", tob.Pair),
		zap.String("market", tob.MarketType),
		zap.Float64("bid", tob.BidPrice),
		zap.Float64("ask", tob.AskPrice),
		zap.Float64("spread_bps", (tob.AskPrice-tob.BidPrice)/tob.BidPrice*10000),
		zap.String("lat", latStr),
		zap.Int64("n", dw.count),
	)
}

func (dw *DryRunWriter) GetStats() map[string]interface{} {
	return dw.inner.GetStats()
}
