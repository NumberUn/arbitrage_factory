package main

import (
	"database/sql"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
	"go.uber.org/zap"
)

// TradeRecord holds comprehensive metrics for a single executed arbitrage trade.
type TradeRecord struct {
	// Identifiers
	ID        int64
	Pair      string
	BuyExch   string
	SellExch  string

	// Signal (expected)
	ExpBuyPrice  float64
	ExpSellPrice float64
	ExpSpreadBps float64
	ExpNetBps    float64

	// Execution (actual)
	ActBuyPrice   float64
	ActSellPrice  float64
	BuyFilledSize float64
	SellFilledSize float64
	BuyStatus    string
	SellStatus   string

	// Slippage (per leg)
	BuySlippageBps  float64
	SellSlippageBps float64

	// Profit
	RealizedBps float64
	RealizedUSD float64

	// Latency
	DetectToOrderMs int64
	BuyOrderMs      int64
	SellOrderMs     int64

	// Fees
	BuyFeeBps  float64
	SellFeeBps float64

	// Timestamps
	Timestamp time.Time

	// Order IDs for debugging
	BuyOrderID  string
	SellOrderID string
}

// TradeStore manages persistent storage of trade records in SQLite.
type TradeStore struct {
	db  *sql.DB
	log *zap.Logger
}

// NewTradeStore opens the SQLite database at dbPath, creates the trades table if needed,
// and returns a new TradeStore instance.
func NewTradeStore(dbPath string, log *zap.Logger) (*TradeStore, error) {
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open sqlite db: %w", err)
	}

	// Test the connection
	if err := db.Ping(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to ping sqlite db: %w", err)
	}

	// Enable WAL mode for concurrent read/write and set busy timeout
	pragmas := []string{
		"PRAGMA journal_mode = WAL",
		"PRAGMA busy_timeout = 5000",
	}
	for _, p := range pragmas {
		if _, err := db.Exec(p); err != nil {
			log.Warn("failed to set pragma", zap.String("pragma", p), zap.Error(err))
		}
	}

	// Create trades table
	createTableSQL := `
	CREATE TABLE IF NOT EXISTS trades (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		pair TEXT NOT NULL,
		buy_exch TEXT NOT NULL,
		sell_exch TEXT NOT NULL,
		exp_buy_price REAL,
		exp_sell_price REAL,
		exp_spread_bps REAL,
		exp_net_bps REAL,
		act_buy_price REAL,
		act_sell_price REAL,
		buy_filled_size REAL,
		sell_filled_size REAL,
		buy_status TEXT,
		sell_status TEXT,
		buy_slippage_bps REAL,
		sell_slippage_bps REAL,
		realized_bps REAL,
		realized_usd REAL,
		detect_to_order_ms INTEGER,
		buy_order_ms INTEGER,
		sell_order_ms INTEGER,
		buy_fee_bps REAL,
		sell_fee_bps REAL,
		timestamp DATETIME NOT NULL,
		buy_order_id TEXT,
		sell_order_id TEXT
	);
	`

	if _, err := db.Exec(createTableSQL); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to create trades table: %w", err)
	}

	return &TradeStore{
		db:  db,
		log: log,
	}, nil
}

// RecordTrade inserts a trade record into the database and logs key metrics.
func (ts *TradeStore) RecordTrade(record TradeRecord) error {
	insertSQL := `
	INSERT INTO trades (
		pair, buy_exch, sell_exch,
		exp_buy_price, exp_sell_price, exp_spread_bps, exp_net_bps,
		act_buy_price, act_sell_price, buy_filled_size, sell_filled_size,
		buy_status, sell_status,
		buy_slippage_bps, sell_slippage_bps,
		realized_bps, realized_usd,
		detect_to_order_ms, buy_order_ms, sell_order_ms,
		buy_fee_bps, sell_fee_bps,
		timestamp,
		buy_order_id, sell_order_id
	) VALUES (
		?, ?, ?,
		?, ?, ?, ?,
		?, ?, ?, ?,
		?, ?,
		?, ?,
		?, ?,
		?, ?, ?,
		?, ?,
		?,
		?, ?
	)
	`

	_, err := ts.db.Exec(insertSQL,
		record.Pair, record.BuyExch, record.SellExch,
		record.ExpBuyPrice, record.ExpSellPrice, record.ExpSpreadBps, record.ExpNetBps,
		record.ActBuyPrice, record.ActSellPrice, record.BuyFilledSize, record.SellFilledSize,
		record.BuyStatus, record.SellStatus,
		record.BuySlippageBps, record.SellSlippageBps,
		record.RealizedBps, record.RealizedUSD,
		record.DetectToOrderMs, record.BuyOrderMs, record.SellOrderMs,
		record.BuyFeeBps, record.SellFeeBps,
		record.Timestamp,
		record.BuyOrderID, record.SellOrderID,
	)

	if err != nil {
		return fmt.Errorf("failed to insert trade: %w", err)
	}

	ts.log.Info("trade recorded",
		zap.String("pair", record.Pair),
		zap.Float64("realized_bps", record.RealizedBps),
		zap.Float64("realized_usd", record.RealizedUSD),
	)

	return nil
}

// Close closes the database connection.
func (ts *TradeStore) Close() error {
	if ts.db != nil {
		return ts.db.Close()
	}
	return nil
}

// TradeStats holds aggregate statistics for a set of trades.
type TradeStats struct {
	TotalTrades     int
	HedgedTrades    int     // both buy_status='filled' AND sell_status='filled'
	SingleLegTrades int     // one side 'failed'
	WinRate         float64 // % of hedged trades with realized_bps > 0
	AvgProfitBps    float64 // average realized_bps of hedged trades
	TotalPnLUSD     float64 // sum of realized_usd
}

// GetTradesSince returns all trades recorded since the given time.
func (ts *TradeStore) GetTradesSince(since time.Time) ([]TradeRecord, error) {
	query := `
	SELECT id, pair, buy_exch, sell_exch,
		exp_buy_price, exp_sell_price, exp_spread_bps, exp_net_bps,
		act_buy_price, act_sell_price, buy_filled_size, sell_filled_size,
		buy_status, sell_status,
		buy_slippage_bps, sell_slippage_bps,
		realized_bps, realized_usd,
		detect_to_order_ms, buy_order_ms, sell_order_ms,
		buy_fee_bps, sell_fee_bps,
		timestamp,
		buy_order_id, sell_order_id
	FROM trades
	WHERE timestamp >= ?
	ORDER BY timestamp ASC
	`

	rows, err := ts.db.Query(query, since)
	if err != nil {
		return nil, fmt.Errorf("query trades since %s: %w", since, err)
	}
	defer rows.Close()

	var records []TradeRecord
	for rows.Next() {
		var r TradeRecord
		if err := rows.Scan(
			&r.ID, &r.Pair, &r.BuyExch, &r.SellExch,
			&r.ExpBuyPrice, &r.ExpSellPrice, &r.ExpSpreadBps, &r.ExpNetBps,
			&r.ActBuyPrice, &r.ActSellPrice, &r.BuyFilledSize, &r.SellFilledSize,
			&r.BuyStatus, &r.SellStatus,
			&r.BuySlippageBps, &r.SellSlippageBps,
			&r.RealizedBps, &r.RealizedUSD,
			&r.DetectToOrderMs, &r.BuyOrderMs, &r.SellOrderMs,
			&r.BuyFeeBps, &r.SellFeeBps,
			&r.Timestamp,
			&r.BuyOrderID, &r.SellOrderID,
		); err != nil {
			return nil, fmt.Errorf("scan trade row: %w", err)
		}
		records = append(records, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate trade rows: %w", err)
	}
	return records, nil
}

// GetTradeStats returns aggregate statistics for trades since the given time.
func (ts *TradeStore) GetTradeStats(since time.Time) (*TradeStats, error) {
	var stats TradeStats

	// Total trades and total PnL
	err := ts.db.QueryRow(`
		SELECT COUNT(*), COALESCE(SUM(realized_usd), 0)
		FROM trades
		WHERE timestamp >= ?
	`, since).Scan(&stats.TotalTrades, &stats.TotalPnLUSD)
	if err != nil {
		return nil, fmt.Errorf("query total trades: %w", err)
	}

	// Hedged trades (both legs filled)
	err = ts.db.QueryRow(`
		SELECT COUNT(*)
		FROM trades
		WHERE timestamp >= ?
		  AND buy_status = 'filled'
		  AND sell_status = 'filled'
	`, since).Scan(&stats.HedgedTrades)
	if err != nil {
		return nil, fmt.Errorf("query hedged trades: %w", err)
	}

	// Single-leg trades (one side failed)
	err = ts.db.QueryRow(`
		SELECT COUNT(*)
		FROM trades
		WHERE timestamp >= ?
		  AND (buy_status = 'failed' OR sell_status = 'failed')
		  AND NOT (buy_status = 'failed' AND sell_status = 'failed')
	`, since).Scan(&stats.SingleLegTrades)
	if err != nil {
		return nil, fmt.Errorf("query single-leg trades: %w", err)
	}

	// Win rate and avg profit bps among hedged trades
	if stats.HedgedTrades > 0 {
		var winners int
		var avgBps float64
		err = ts.db.QueryRow(`
			SELECT
				SUM(CASE WHEN realized_bps > 0 THEN 1 ELSE 0 END),
				AVG(realized_bps)
			FROM trades
			WHERE timestamp >= ?
			  AND buy_status = 'filled'
			  AND sell_status = 'filled'
		`, since).Scan(&winners, &avgBps)
		if err != nil {
			return nil, fmt.Errorf("query hedged trade stats: %w", err)
		}
		stats.WinRate = float64(winners) / float64(stats.HedgedTrades) * 100
		stats.AvgProfitBps = avgBps
	}

	return &stats, nil
}
