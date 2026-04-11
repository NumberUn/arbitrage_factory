package main

import "time"

// =============================================================================
// Core types for orderbook parsing
// =============================================================================

// ExchangeConfig — per-exchange configuration loaded from YAML
type ExchangeConfig struct {
	Slug              string   `yaml:"slug"`
	Name              string   `yaml:"name"`
	Type              string   `yaml:"type"` // CEX | DEX
	WSURL             string   `yaml:"ws_url"`
	RestURL           string   `yaml:"rest_url"`
	Pairs             []string `yaml:"pairs"`
	RateLimitMs       int      `yaml:"rate_limit_ms"`
	SubscribeTemplate string   `yaml:"subscribe_template"`
	// How to extract data from WS messages
	Parser string `yaml:"parser"` // binance | generic_ccxt | custom
}

// Config — global parser configuration
type Config struct {
	MinDepthUSD          float64         `yaml:"min_depth_usd"`
	MaxInternalLatencyUs int64           `yaml:"max_internal_latency_us"` // microseconds
	BatchSize            int             `yaml:"batch_size"`
	FlushIntervalMs      int             `yaml:"flush_interval_ms"`
	Exchanges            []ExchangeConfig `yaml:"exchanges"`
}

// OrderLevel — single price level in the orderbook
type OrderLevel struct {
	Price float64
	Qty   float64
}

// EffectiveTOB — Top of Book at minimum USD depth
// This is the key data structure: instead of raw best bid/ask,
// we accumulate levels until we reach MinDepthUSD
type EffectiveTOB struct {
	ExchangeID int
	Pair       string

	TsLocal    time.Time // server UTC time (nanosecond precision)
	TsExchange time.Time // exchange-reported time

	// Effective bid (sell side) — weighted average price at $50+ depth
	BidPrice    float64
	BidQty      float64
	BidDepthUSD float64
	BidLevels   int

	// Effective ask (buy side) — weighted average price at $50+ depth
	AskPrice    float64
	AskQty      float64
	AskDepthUSD float64
	AskLevels   int

	LatencyMs        int   // network latency: TsLocal - TsExchange
	InternalLatencyUs int64 // processing time in microseconds
	LatencyAlert     bool  // true if InternalLatencyUs > threshold
}

// RawOrderbook — full orderbook snapshot from exchange
type RawOrderbook struct {
	Exchange   string
	Pair       string
	TsExchange time.Time
	Bids       []OrderLevel // sorted desc by price
	Asks       []OrderLevel // sorted asc by price
}

// HealthStatus — parser health metrics
type HealthStatus struct {
	ExchangeID    int
	Pair          string
	Status        string  // ok | slow | error | dead
	AvgLatencyUs  int64
	MsgPerSec     float64
	ErrorMessage  string
	UptimePct     float64
}
