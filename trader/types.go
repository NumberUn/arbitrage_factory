package main

import "time"

// =============================================================================
// Core types shared across all exchange clients
// =============================================================================

// Side represents order side (buy or sell)
type Side string

const (
	SideBuy  Side = "buy"
	SideSell Side = "sell"
)

// OrderType represents order type
type OrderType string

const (
	OrderTypeMarket OrderType = "market"
	OrderTypeLimit  OrderType = "limit"
)

// TimeInForce represents order time-in-force policy
type TimeInForce string

const (
	TifIOC TimeInForce = "ioc" // Immediate-or-Cancel
	TifFOK TimeInForce = "fok" // Fill-or-Kill
	TifGTC TimeInForce = "gtc" // Good-Till-Cancel
)

// OrderRequest is what the strategy sends to an exchange client
type OrderRequest struct {
	Symbol      string      // Exchange-native symbol: "SOL_USDC-PERPETUAL", "XBTUSD"
	Side        Side        // buy or sell
	Type        OrderType   // market or limit
	Size        float64     // Size in base currency units (e.g. 10 SOL, 0.01 BTC)
	Price       float64     // Limit price (ignored for market orders)
	TimeInForce TimeInForce // IOC for taker strategy
	ReduceOnly  bool        // Only reduce existing position
	ClientID    string      // Client-generated order ID for tracking
}

// OrderResult is what we get back after placing an order
type OrderResult struct {
	OrderID    string    // Exchange-assigned order ID
	ClientID   string    // Our client ID (echo back)
	Symbol     string    // Exchange-native symbol
	Side       Side      // buy or sell
	FilledSize float64   // How much was actually filled
	FilledPrice float64  // Average fill price
	Status     string    // "filled", "partial", "rejected", "cancelled"
	Fee        float64   // Fee charged (in quote currency)
	Timestamp  time.Time // When the fill happened
	RawJSON    string    // Raw exchange response for debugging
}

// Position represents an open position on one exchange
type Position struct {
	Symbol        string
	Side          Side    // buy = long, sell = short
	Size          float64 // Absolute size in base units
	EntryPrice    float64
	UnrealizedPnL float64
	LiquidationPx float64
	Timestamp     time.Time
}

// Balance represents account balance on one exchange
type Balance struct {
	Currency        string  // "USDC", "BTC", "XBt"
	Total           float64 // Total balance
	Available       float64 // Available for trading
	UnrealizedPnL   float64
	Timestamp       time.Time
}

// TopOfBook represents the best bid/ask from an exchange WS feed
type TopOfBook struct {
	Exchange  string
	Symbol    string
	BidPrice  float64
	BidSize   float64
	AskPrice  float64
	AskSize   float64
	Timestamp time.Time
}

// SpreadSignal is emitted when a profitable spread is detected
type SpreadSignal struct {
	Pair       string  // Normalized pair: "SOL/$"
	BuyExch    string  // Exchange to buy on (lower ask)
	SellExch   string  // Exchange to sell on (higher bid)
	BuySymbol  string  // Exchange-native symbol for buy side
	SellSymbol string  // Exchange-native symbol for sell side
	BuyPrice   float64 // Ask price on buy exchange
	SellPrice  float64 // Bid price on sell exchange
	SpreadBps  float64 // Gross spread in basis points
	NetBps     float64 // Net spread after fees
	DepthUSD   float64 // Min executable depth in USD
	Timestamp  time.Time
}
