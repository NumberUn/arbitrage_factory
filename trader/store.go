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
