package main

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// BatchWriter — buffers TOB snapshots and flushes to PostgreSQL in batches
// This is critical for performance: individual INSERTs would kill throughput
// =============================================================================

type BatchWriter struct {
	db               DBConn // interface for testability
	buffer           []*EffectiveTOB
	mu               sync.Mutex
	batchSize        int
	flushInterval    time.Duration
	maxInternalLatUs int64
	logger           *zap.Logger

	// Metrics
	totalWrites    int64
	totalFlushes   int64
	latencyAlerts  int64
	lastFlushTime  time.Time
}

// DBConn — database connection interface (for testing/mocking)
type DBConn interface {
	ExecBatch(ctx context.Context, query string, args [][]interface{}) error
}

func NewBatchWriter(db DBConn, batchSize int, flushIntervalMs int, maxLatUs int64, logger *zap.Logger) *BatchWriter {
	bw := &BatchWriter{
		db:               db,
		buffer:           make([]*EffectiveTOB, 0, batchSize*2),
		batchSize:        batchSize,
		flushInterval:    time.Duration(flushIntervalMs) * time.Millisecond,
		maxInternalLatUs: maxLatUs,
		logger:           logger,
		lastFlushTime:    time.Now(),
	}
	return bw
}

// Start begins the periodic flush goroutine
func (bw *BatchWriter) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(bw.flushInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				// Final flush on shutdown
				bw.flush(context.Background())
				return
			case <-ticker.C:
				bw.flush(ctx)
			}
		}
	}()
}

// Add adds a TOB snapshot to the buffer. If buffer is full, triggers flush.
func (bw *BatchWriter) Add(tob *EffectiveTOB) {
	bw.mu.Lock()
	defer bw.mu.Unlock()

	bw.buffer = append(bw.buffer, tob)

	// Track latency alerts
	if tob.LatencyAlert {
		bw.latencyAlerts++
		bw.logger.Warn("internal latency exceeded threshold",
			zap.Int("exchange_id", tob.ExchangeID),
			zap.String("pair", tob.Pair),
			zap.Int64("latency_us", tob.InternalLatencyUs),
			zap.Int64("threshold_us", bw.maxInternalLatUs),
		)
	}

	// Flush if buffer is full
	if len(bw.buffer) >= bw.batchSize {
		// Swap buffer under lock, flush outside lock
		batch := bw.buffer
		bw.buffer = make([]*EffectiveTOB, 0, bw.batchSize*2)
		bw.mu.Unlock()
		bw.flushBatch(context.Background(), batch)
		bw.mu.Lock()
	}
}

// flush grabs the current buffer and writes it
func (bw *BatchWriter) flush(ctx context.Context) {
	bw.mu.Lock()
	if len(bw.buffer) == 0 {
		bw.mu.Unlock()
		return
	}
	batch := bw.buffer
	bw.buffer = make([]*EffectiveTOB, 0, bw.batchSize*2)
	bw.mu.Unlock()

	bw.flushBatch(ctx, batch)
}

// flushBatch writes a batch of TOBs to PostgreSQL using multi-row INSERT
func (bw *BatchWriter) flushBatch(ctx context.Context, batch []*EffectiveTOB) {
	if len(batch) == 0 {
		return
	}

	start := time.Now()

	// Build multi-row INSERT for efficiency
	// INSERT INTO orderbook_snapshots (...) VALUES ($1,$2,...), ($N+1,...), ...
	cols := []string{
		"ts_local", "ts_exchange", "exchange_id", "pair",
		"bid_price", "bid_qty", "bid_depth_usd", "bid_levels",
		"ask_price", "ask_qty", "ask_depth_usd", "ask_levels",
		"latency_ms", "latency_us", "internal_latency_us", "latency_alert",
		"quote_asset", "market_type",
	}
	numCols := len(cols)

	var sb strings.Builder
	sb.WriteString(fmt.Sprintf("INSERT INTO orderbook_snapshots (%s) VALUES ", strings.Join(cols, ",")))

	args := make([][]interface{}, len(batch))
	for i, tob := range batch {
		if i > 0 {
			sb.WriteString(",")
		}

		placeholders := make([]string, numCols)
		for j := 0; j < numCols; j++ {
			placeholders[j] = fmt.Sprintf("$%d", i*numCols+j+1)
		}
		sb.WriteString(fmt.Sprintf("(%s)", strings.Join(placeholders, ",")))

		args[i] = []interface{}{
			tob.TsLocal, tob.TsExchange, tob.ExchangeID, tob.Pair,
			tob.BidPrice, tob.BidQty, tob.BidDepthUSD, tob.BidLevels,
			tob.AskPrice, tob.AskQty, tob.AskDepthUSD, tob.AskLevels,
			tob.LatencyMs, tob.LatencyUs, tob.InternalLatencyUs, tob.LatencyAlert,
			tob.QuoteAsset, tob.MarketType,
		}
	}

	// Flatten args for pgx
	flatArgs := make([]interface{}, 0, len(batch)*numCols)
	for _, row := range args {
		flatArgs = append(flatArgs, row...)
	}

	query := sb.String()
	flushStart := time.Now()
	err := bw.db.ExecBatch(ctx, query, [][]interface{}{flatArgs})
	if err != nil {
		bw.logger.Error("failed to flush batch",
			zap.Int("batch_size", len(batch)),
			zap.Error(err),
		)
		return
	}

	elapsed := time.Since(start)
	flushDur := time.Since(flushStart)
	bw.totalWrites += int64(len(batch))
	bw.totalFlushes++
	bw.lastFlushTime = time.Now()

	bw.logger.Info("PERF_DEBUG: batch flush",
		zap.Int("rows", len(batch)),
		zap.Duration("flush_duration", flushDur),
		zap.Duration("total_elapsed", elapsed),
		zap.Int64("total_writes", bw.totalWrites),
	)
}

// GetStats returns current writer statistics
func (bw *BatchWriter) GetStats() map[string]interface{} {
	bw.mu.Lock()
	defer bw.mu.Unlock()

	return map[string]interface{}{
		"buffer_size":     len(bw.buffer),
		"total_writes":    bw.totalWrites,
		"total_flushes":   bw.totalFlushes,
		"latency_alerts":  bw.latencyAlerts,
		"last_flush_time": bw.lastFlushTime,
	}
}
