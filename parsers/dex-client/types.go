package main

import (
	"math/big"
	"time"
)

// PoolConfig defines configuration for a DEX liquidity pool
type PoolConfig struct {
	Name           string `yaml:"name"`
	Address        string `yaml:"address"`
	PoolType       string `yaml:"type"`      // velodrome_v2, curve_stable, uniswap_v3
	Token0         string `yaml:"token0"`
	Token1         string `yaml:"token1"`
	Token0Decimals int    `yaml:"token0_decimals"`
	Token1Decimals int    `yaml:"token1_decimals"`
	Priority       int    `yaml:"priority"` // 1 = primary price source
}

// StablecoinConfig defines the stablecoin being tracked
type StablecoinConfig struct {
	Symbol      string  `yaml:"symbol"`
	Address     string  `yaml:"address"`
	Decimals    int     `yaml:"decimals"`
	PegTarget   float64 `yaml:"peg_target"`
	PegCurrency string  `yaml:"peg_currency"`
}

// ProtocolConfig defines configuration for a DEX protocol
type ProtocolConfig struct {
	Slug        string              `yaml:"slug"`
	Name        string              `yaml:"name"`
	Chain       string              `yaml:"chain"`
	ChainID     int                 `yaml:"chain_id"`
	Stablecoin  StablecoinConfig    `yaml:"stablecoin"`
	Pools       []PoolConfig        `yaml:"pools"`
	Pairs       []string            `yaml:"pairs"`
	MarketType  string              `yaml:"market_type"`
	CanonicalPair string            `yaml:"canonical_pair"`
}

// DexConfig is the top-level configuration
type DexConfig struct {
	RPCProvider    string            `yaml:"rpc_provider"`
	RPCURL         string            `yaml:"rpc_url"`
	ChainID        int               `yaml:"chain_id"`
	PollIntervalMs int               `yaml:"poll_interval_ms"`
	Protocols      []ProtocolConfig  `yaml:"protocols"`
}

// SwapData represents a parsed swap event from the AMM
type SwapData struct {
	BlockNumber uint64
	TxHash      string
	Timestamp   time.Time
	Amount0In   *big.Int
	Amount1In   *big.Int
	Amount0Out  *big.Int
	Amount1Out  *big.Int
	BidPrice    float64 // sell stablecoin price
	AskPrice    float64 // buy stablecoin price
}

// SyncData represents a parsed sync/reserve event from the AMM
type SyncData struct {
	BlockNumber uint64
	Timestamp   time.Time
	Reserve0    *big.Int
	Reserve1    *big.Int
	Price       float64
}

// PriceSnapshot represents a computed price from pool events
type PriceSnapshot struct {
	Protocol    string
	Pair        string
	MarketType  string
	QuoteAsset  string
	BidPrice    float64   // sell stablecoin for quote
	AskPrice    float64   // buy stablecoin with quote
	DepthUSD    float64   // total pool TVL / 2 (available one-sided)
	BlockNumber uint64
	BlockTime   time.Time
	Source      string    // "swap" or "sync"
}

// ProtocolParser defines the interface for DEX protocol implementations
type ProtocolParser interface {
	GetPoolAddresses() []string
	GetSwapEventTopic() string
	GetSyncEventTopic() string
	ParseSwapEvent(logData []byte, topics []string) (*SwapData, error)
	ParseSyncEvent(logData []byte) (*SyncData, error)
	CalcPrice(swap *SwapData) (bidPrice, askPrice float64, err error)
	CalcPriceFromReserves(reserve0, reserve1 *big.Int) float64
	GetCanonicalPair() string
	GetMarketType() string
	GetQuoteAsset() string
}
