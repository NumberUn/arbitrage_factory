package main

import "time"

// =============================================================================
// Core types for the btc-hedger binary.
//
// Kept minimal: only what the standing XBTUSD auto-hedge loop needs.
// =============================================================================

// Side represents order side.
type Side string

const (
	SideBuy  Side = "buy"
	SideSell Side = "sell"
)

// MarketOrder is a market-only order request used by the hedger.
//
// For XBTUSD inverse: ContractsUSD is the order size in $1-USD contracts
// (1 contract = $1 USD notional). The hedger only ever places XBTUSD orders,
// so we keep the shape symmetric with funding-executor but drop the
// base-unit-conversion code path.
type MarketOrder struct {
	Symbol       string
	Side         Side
	ContractsUSD float64 // XBTUSD inverse: 1 contract = $1 USD notional
	ReduceOnly   bool
	ClientID     string
}

// OrderResult captures the post-trade state we need for logging + telegram.
type OrderResult struct {
	OrderID     string
	Symbol      string
	Side        Side
	FilledQty   float64 // contracts (USD for XBTUSD inverse)
	FilledPrice float64
	Status      string
	FeeUSD      float64
	Timestamp   time.Time
	RawJSON     string
}

// WalletBalance describes the BitMEX XBt sub-wallet equity in USD-equivalent.
//
// XBtSatoshi is the raw marginBalance returned by /api/v1/user/margin?currency=XBt
// (in satoshi). XBT is the conversion to whole BTC (XBtSatoshi/1e8). USD is
// XBT * MarkPrice (XBTUSD mark from /api/v1/instrument).
type WalletBalance struct {
	XBtSatoshi float64
	XBT        float64
	MarkPrice  float64
	USD        float64
}

// PositionInfo describes the current XBTUSD position state.
//
// CurrentQty is the signed contract count (+long, -short). For XBTUSD inverse,
// 1 contract = $1, so NotionalUSD == CurrentQty (sign preserved).
type PositionInfo struct {
	Symbol      string
	CurrentQty  float64 // signed contracts (+long, -short)
	NotionalUSD float64 // signed: + long, - short, 0 flat
	MarkPrice   float64
	AvgEntry    float64
}

// FundingPayment is one observed crystallization on a BitMEX perp.
//
// Mirrors cmd/funding-executor/types.go FundingPayment so the two structs can
// later be lifted into a shared package. For XBTUSD inverse the rate is the
// raw decimal rate (e.g. 0.0001 == 1 bp), Symbol is "XBTUSD", and
// IntervalHours is parsed from the BitMEX `fundingInterval` ISO offset (8h
// for XBTUSD as of writing).
//
// Amount is NOT returned by BitMEX directly — the funding endpoint only
// yields ts + rate. Callers compute the USD amount from the position size at
// crystallization time using `amount_usd = -currentQty * rate` for inverse
// contracts (1 ct = $1, sign convention: short→positive amount when rate>0).
type FundingPayment struct {
	Ts            time.Time
	Rate          float64
	Symbol        string
	IntervalHours int
}
