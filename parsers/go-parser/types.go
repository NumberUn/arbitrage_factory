package main

import (
	"context"
	"time"
)

// =============================================================================
// Core types for orderbook parsing
// =============================================================================

// PairSelectionConfig controls dynamic pair selection at startup
type PairSelectionConfig struct {
	Mode         string  `yaml:"mode"`           // "static" | "dynamic"
	MaxPairs     int     `yaml:"max_pairs"`      // max subscriptions for this market
	ExcludeTopN  int     `yaml:"exclude_top_n"`  // skip top N pairs by 24h volume
	QuoteFilter  string  `yaml:"quote_filter"`   // only pairs quoted in this asset (e.g. "USDT")
	MinVolumeUSD float64 `yaml:"min_volume_usd"` // skip dust pairs below this 24h volume
}

// MarketConfig defines configuration for a specific market type (spot, perp, etc)
type MarketConfig struct {
	Pairs         []string             `yaml:"pairs"`           // trading pairs (static or fallback)
	WSEndpoint    string               `yaml:"ws_endpoint"`     // WebSocket URL for this market
	PairSelection *PairSelectionConfig `yaml:"pair_selection"`  // nil = static mode (use Pairs as-is)
}

// ExchangeConfig — per-exchange configuration loaded from YAML
type ExchangeConfig struct {
	Slug              string                `yaml:"slug"`
	Name              string                `yaml:"name"`
	Type              string                `yaml:"type"` // CEX | DEX
	RestURL           string                `yaml:"rest_url"`
	RateLimitMs       int                   `yaml:"rate_limit_ms"`
	SubscribeTemplate string                `yaml:"subscribe_template"`
	Parser            string                `yaml:"parser"` // binance | mexc | custom
	Markets           map[string]MarketConfig `yaml:"markets"` // "spot" -> config, "perp" -> config
	SymbolMap         map[string]string     `yaml:"symbol_map"` // native symbol -> canonical pair

	// Legacy fields for backward compatibility (will be removed once all exchanges use Markets)
	WSURL             string   `yaml:"ws_url"`
	Pairs             []string `yaml:"pairs"`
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

	LatencyMs         int   // network latency in milliseconds (ms precision, backward compat)
	LatencyUs         int64 // network latency in microseconds (µs precision)
	LatencyEstimated  bool  // true if LatencyMs is interval-estimated, not real
	InternalLatencyUs int64 // processing time in microseconds
	LatencyAlert      bool  // true if InternalLatencyUs > threshold

	QuoteAsset string // "USDT" | "USDC" | other quote asset
	MarketType string // "SPOT" | "PERP" | other market type
}

// RawOrderbook — full orderbook snapshot from exchange
type RawOrderbook struct {
	Exchange   string
	Pair       string
	TsExchange time.Time
	Bids       []OrderLevel // sorted desc by price
	Asks       []OrderLevel // sorted asc by price
	MarketType string       // "SPOT" | "PERP"
	QuoteAsset string       // "USDT" | "USDC" | etc

	// PushIntervalMs: exchange's declared update frequency in ms.
	// Set this when the exchange does NOT include a timestamp in messages.
	// Used by CalcEffectiveTOB for inter-arrival latency estimation.
	// Leave 0 if exchange provides TsExchange (real latency will be used).
	// Examples: Binance Spot @depth20@100ms → 100, @depth20@250ms → 250
	PushIntervalMs int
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

// =============================================================================
// HTTPPoller interface for exchanges that support REST polling instead of WebSocket
// =============================================================================

// HTTPPoller defines the interface for exchanges that support HTTP REST polling
// instead of (or in addition to) WebSocket streaming.
type HTTPPoller interface {
	// FetchOrderbook fetches the orderbook for a single pair via HTTP REST.
	// Returns *RawOrderbook on success, or error if fetch/parse fails.
	FetchOrderbook(ctx context.Context, pair string) (*RawOrderbook, error)

	// GetPollInterval returns the recommended polling interval for this exchange.
	// Examples: 500ms, 1s, 5s. Used to avoid rate limits and unnecessary requests.
	GetPollInterval() time.Duration

	// GetMarketType returns the market type this poller handles: "SPOT" or "PERP".
	GetMarketType() string
}
