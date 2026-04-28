package main

import "context"

// =============================================================================
// Exchange interface — the executor's view of one venue.
//
// Each method has the precise shape the funding-executor needs (open, close,
// monitor). Implemented by client_dydx.go and client_bitmex.go for production,
// and by mock structs in *_test.go for unit tests.
// =============================================================================

// Exchange is the trading + read-only state interface used by open/close/monitor.
type Exchange interface {
	// Name returns the exchange identifier ("dydx", "bitmex").
	Name() string

	// PlaceMarketOrder submits a market order and waits for fill.
	PlaceMarketOrder(ctx context.Context, o MarketOrder) (*OrderResult, error)

	// CancelOrder cancels a single order by exchange ID.
	CancelOrder(ctx context.Context, orderID string) error

	// GetPosition returns the current on-exchange position for the given symbol.
	// If no position exists, Size will be 0.
	GetPosition(ctx context.Context, symbol string) (*PositionInfo, error)

	// GetCurrentFunding returns the live funding rate, interval, and next ts.
	GetCurrentFunding(ctx context.Context, symbol string) (*FundingInfo, error)

	// GetLastFundingPayment returns the timestamp + rate of the most recent
	// crystallized funding period for the given symbol.
	GetLastFundingPayment(ctx context.Context, symbol string) (*FundingPayment, error)
}
