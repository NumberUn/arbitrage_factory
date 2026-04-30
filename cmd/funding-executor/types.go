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

	// T-091 extensions.
	Leverage          int     // 1..6 (validated by CLI)
	PartialCloseCount int     // 0..2; 3rd RED triggers full close instead
	ComboType         string  // duplicate of ComboName for queries; "dydx-bitmex-eth" or "dydx-bitmex-eth-b"
	LegHedgeSize      float64 // base units of leg-3 (XBTUSDT short), 0 for 2-leg combos
	LegHedgeEntryPrice float64
	LegHedgeExitPrice  float64
	LegHedgeExchange   string // "bitmex" for Scenario B
	LegHedgeSymbol     string // "XBTUSDT" for Scenario B
}

// MarginTier is the categorical health bucket per leg.
type MarginTier string

const (
	TierGreen    MarginTier = "GREEN"
	TierYellow   MarginTier = "YELLOW"
	TierOrange   MarginTier = "ORANGE"
	TierRed      MarginTier = "RED"
	TierHardStop MarginTier = "HARD_STOP"
)

// MarginEventRow is one inserted row in funding_arb_margin_events.
type MarginEventRow struct {
	ID                 int64
	PositionID         int64
	Ts                 time.Time
	Severity           string
	AffectedLeg        string
	MarginPct          float64
	RecommendedAction  string
	ResolvedAt         time.Time // zero if active
}

// PartialCloseRow is one inserted row in funding_arb_partial_closes.
type PartialCloseRow struct {
	PositionID       int64
	TriggerReason    string
	MarginPctBefore  string  // JSON
	SizeClosedPct    float64
	FeesUSD          float64
	MarginPctAfter   string // JSON; may be ""
}
