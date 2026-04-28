package main

import "time"

// =============================================================================
// Core types for the funding-executor binary.
//
// Intentionally kept minimal: only what the open / close / monitor flow needs.
// Mirrors trader/types.go style but does NOT import from the trader package
// (per task constraint: code duplication is acceptable for MVP).
// =============================================================================

// Side represents order side.
type Side string

const (
	SideBuy  Side = "buy"
	SideSell Side = "sell"
)

// MarketOrder is a market-only order request used by the executor.
type MarketOrder struct {
	Symbol     string
	Side       Side
	Size       float64 // base units (e.g., ETH)
	ReduceOnly bool
	ClientID   string
}

// OrderResult captures the post-trade state we need to persist.
type OrderResult struct {
	OrderID     string
	Symbol      string
	Side        Side
	FilledSize  float64
	FilledPrice float64
	Status      string
	FeeUSD      float64
	Timestamp   time.Time
	RawJSON     string
}

// PositionInfo describes the current on-exchange position state for one leg.
type PositionInfo struct {
	Symbol            string
	Size              float64 // signed: + = long, - = short
	MarkPrice         float64
	MarginUsedUSD     float64
	MaintenanceMargin float64 // USD-denominated maintenance margin requirement
}

// FundingInfo is the live funding state for a perp.
type FundingInfo struct {
	Rate          float64 // raw rate (0.0001 = 1 bps)
	IntervalHours int     // 1 or 8 typically
	NextFundingTs time.Time
}

// FundingPayment is one observed crystallization on a leg.
type FundingPayment struct {
	Ts   time.Time
	Rate float64
}

// ArbPosition is the funding_arb_positions row mirrored in Go.
type ArbPosition struct {
	ID                      int64
	ComboName               string
	ExchLong                string
	ExchShort               string
	Symbol                  string
	Status                  string
	OpenedAt                time.Time
	ClosedAt                time.Time
	NotionalUSD             float64
	LegLongSize             float64
	LegShortSize            float64
	LegLongEntryPrice       float64
	LegShortEntryPrice      float64
	LegLongExitPrice        float64
	LegShortExitPrice       float64
	ExpectedAPRPct          float64
	RealizedPnLUSD          float64
	TotalEntryFeesUSD       float64
	TotalExitFeesUSD        float64
	TotalFundingReceivedUSD float64
	CloseReason             string
	Notes                   string
}
