package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
)

// DEXBatchWriter writes DEX price snapshots to the orderbook_snapshots table.
// When dryRun=true, snapshots are logged to stdout instead of written to DB.
type DEXBatchWriter struct {
	db              *PGConn
	batchSize       int
	flushIntervalMs int
	logger          *zap.Logger
	queue           []*PriceSnapshot
	mu              sync.Mutex
	ctx             context.Context
	cancel          context.CancelFunc
	done            chan struct{}
	lastBlockNumber uint64
	blockMu         sync.RWMutex
	dryRun          bool
}

// NewDEXDryRunWriter creates a writer that logs snapshots to stdout instead of DB.
// Used when DRY_RUN=true — no database connection required.
func NewDEXDryRunWriter(logger *zap.Logger) *DEXBatchWriter {
	ctx, cancel := context.WithCancel(context.Background())
	return &DEXBatchWriter{
		db:              nil,
		batchSize:       1,
		flushIntervalMs: 1000,
		logger:          logger,
		queue:           make([]*PriceSnapshot, 0, 1),
		ctx:             ctx,
		cancel:          cancel,
		done:            make(chan struct{}),
		dryRun:          true,
	}
}

// NewDEXBatchWriter creates a new DEX batch writer
func NewDEXBatchWriter(db *PGConn, batchSize int, flushIntervalMs int, logger *zap.Logger) *DEXBatchWriter {
	ctx, cancel := context.WithCancel(context.Background())
	return &DEXBatchWriter{
		db:              db,
		batchSize:       batchSize,
		flushIntervalMs: flushIntervalMs,
		logger:          logger,
		queue:           make([]*PriceSnapshot, 0, batchSize),
		ctx:             ctx,
		cancel:          cancel,
		done:            make(chan struct{}),
	}
}

// Start begins the periodic flush goroutine
func (dbw *DEXBatchWriter) Start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(time.Duration(dbw.flushIntervalMs) * time.Millisecond)
		defer ticker.Stop()
		defer close(dbw.done)

		for {
			select {
			case <-ctx.Done():
				dbw.Flush()
				return
			case <-ticker.C:
				dbw.Flush()
			}
		}
	}()
}

// Add queues a price snapshot for writing
func (dbw *DEXBatchWriter) Add(snapshot *PriceSnapshot) {
	if snapshot == nil {
		return
	}

	dbw.mu.Lock()
	defer dbw.mu.Unlock()

	dbw.queue = append(dbw.queue, snapshot)

	// Track latest block number
	dbw.blockMu.Lock()
	if snapshot.BlockNumber > dbw.lastBlockNumber {
		dbw.lastBlockNumber = snapshot.BlockNumber
	}
	dbw.blockMu.Unlock()

	if len(dbw.queue) >= dbw.batchSize {
		go dbw.flush()
	}
}

// Flush writes all queued snapshots to the database
func (dbw *DEXBatchWriter) Flush() {
	dbw.mu.Lock()
	defer dbw.mu.Unlock()
	dbw.flush()
}

func (dbw *DEXBatchWriter) flush() {
	if len(dbw.queue) == 0 {
		return
	}

	// DRY_RUN: log to stdout instead of writing to DB
	if dbw.dryRun {
		for _, snap := range dbw.queue {
			dbw.logger.Info("DEX snapshot",
				zap.String("protocol", snap.Protocol),
				zap.String("pair", snap.Pair),
				zap.String("source", snap.Source),
				zap.Float64("bid_price", snap.BidPrice),
				zap.Float64("ask_price", snap.AskPrice),
				zap.Float64("depth_usd", snap.DepthUSD),
				zap.Uint64("block", snap.BlockNumber),
				zap.Time("block_time", snap.BlockTime),
			)
		}
		dbw.queue = dbw.queue[:0]
		return
	}

	ctx, cancel := context.WithTimeout(dbw.ctx, 5*time.Second)
	defer cancel()

	// Build batch insert query
	query := `
		INSERT INTO orderbook_snapshots (
			ts_local, ts_exchange, exchange_id, pair,
			bid_price, bid_qty, bid_depth_usd, bid_levels,
			ask_price, ask_qty, ask_depth_usd, ask_levels,
			latency_ms, internal_latency_us, latency_alert,
			quote_asset, market_type
		) VALUES
	`

	values := make([]interface{}, 0)
	valIdx := 1

	// We'll need exchange IDs — get them from the first unique protocol
	exchangeIDs := make(map[string]int) // protocol slug -> exchange_id

	for i, snap := range dbw.queue {
		// Get exchange ID if we don't have it yet
		if _, ok := exchangeIDs[snap.Protocol]; !ok {
			id, err := dbw.db.GetExchangeID(ctx, snap.Protocol)
			if err != nil {
				dbw.logger.Error("failed to get exchange id",
					zap.String("protocol", snap.Protocol),
					zap.Error(err),
				)
				continue
			}
			exchangeIDs[snap.Protocol] = id
		}

		exchangeID := exchangeIDs[snap.Protocol]

		if i > 0 {
			query += ","
		}

		query += fmt.Sprintf(`
			(NOW(), $%d, $%d, $%d,
			 $%d, $%d, $%d, $%d,
			 $%d, $%d, $%d, $%d,
			 $%d, $%d, $%d,
			 $%d, $%d)
		`, valIdx, valIdx+1, valIdx+2,
			valIdx+3, valIdx+4, valIdx+5, valIdx+6,
			valIdx+7, valIdx+8, valIdx+9, valIdx+10,
			valIdx+11, valIdx+12, valIdx+13,
			valIdx+14, valIdx+15)

		// Calculate bid and ask quantities from depth
		bidQty := 0.0
		askQty := 0.0
		if snap.BidPrice > 0 {
			bidQty = snap.DepthUSD / snap.BidPrice
		}
		if snap.AskPrice > 0 {
			askQty = snap.DepthUSD / snap.AskPrice
		}

		values = append(values,
			snap.BlockTime,           // ts_exchange
			exchangeID,               // exchange_id
			snap.Pair,                // pair
			snap.BidPrice,            // bid_price
			bidQty,                   // bid_qty
			snap.DepthUSD,            // bid_depth_usd
			1,                        // bid_levels (AMM = 1)
			snap.AskPrice,            // ask_price
			askQty,                   // ask_qty
			snap.DepthUSD,            // ask_depth_usd
			1,                        // ask_levels (AMM = 1)
			0,                        // latency_ms (N/A for DEX)
			0,                        // internal_latency_us
			false,                    // latency_alert
			snap.QuoteAsset,          // quote_asset
			snap.MarketType,          // market_type
		)

		valIdx += 16
	}

	// Execute batch insert
	_, err := dbw.db.Exec(ctx, query, values...)
	if err != nil {
		dbw.logger.Error("failed to flush batch",
			zap.Int("count", len(dbw.queue)),
			zap.Error(err),
		)
		return
	}

	dbw.logger.Debug("flushed dex snapshots to database",
		zap.Int("count", len(dbw.queue)),
	)

	dbw.queue = dbw.queue[:0]
}

// Stop gracefully stops the writer and flushes remaining data
func (dbw *DEXBatchWriter) Stop() {
	dbw.cancel()
	// Wait for flush goroutine to finish
	<-dbw.done
}
