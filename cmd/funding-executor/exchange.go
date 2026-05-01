package main

import "context"

// =============================================================================
// Exchange interface — the executor's view of one venue.
//
// Each method has the precise shape the funding-executor needs (open, close,
// monitor). Implemented by client_dydx.go and client_bitmex.go for production,
// and by mock structs in *_test.go for unit tests.
// =============================================================================

// AccountBalance summarises one exchange's wallet/subaccount in USD-equivalent.
//
// For BitMEX (T-092): TotalEquityUSD = sum(XBt wallet * mark + USDt wallet);
// FreeUSD computed analogously from availableMargin. BitmexBalanceXBtUSD and
// BitmexBalanceUSDtUSD expose the per-currency split for diagnostic clarity.
// For dYdX: a single quote-balance (USDC) so the per-currency split is unused.
type AccountBalance struct {
	Exchange       string  // "dydx", "bitmex"
	TotalEquityUSD float64 // total account equity in USD-equivalent
	FreeUSD        float64 // free margin / available balance in USD-equivalent
	Currency       string  // "USDC" / "USDT" / "XBt" — primary currency (or "MIXED" for bitmex 2-wallet)
	Raw            string  // raw JSON snippet for audit (truncated to 500 chars)

	// BitMEX-only: per-currency USD breakdown when both wallets are present.
	// Zero for dYdX or single-currency BitMEX accounts.
	BitmexBalanceXBtUSD  float64
	BitmexBalanceUSDtUSD float64

	// T-101: raw BTC equity in the XBt sub-wallet and the XBTUSD mark price
	// used for the USD conversion. Surfaced so funding-payment rows can record
	// the exact snapshot used at observation time. Zero when not applicable
	// (dYdX, or BitMEX call returned no XBt balance).
	BitmexXBTBalance float64
	MarkPriceXBTUSD  float64
}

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

	// SetLeverage configures position leverage on the exchange. Best-effort:
	// some venues (dYdX v4) don't expose per-symbol leverage and treat this
	// as a no-op. Returns nil on no-op, error if the venue REJECTED the value.
	SetLeverage(ctx context.Context, symbol string, leverage int) error

	// GetAccountBalance returns the live wallet/subaccount equity + free
	// collateral, expressed in USD-equivalent. T-092: surfaced in funding-event
	// Telegram messages so each notification doubles as a portfolio snapshot.
	GetAccountBalance(ctx context.Context) (*AccountBalance, error)
}
