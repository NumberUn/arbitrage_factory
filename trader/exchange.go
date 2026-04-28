package main

import "context"

// =============================================================================
// Exchange is the interface every trading client must implement.
//
// The strategy engine talks to exchanges only through this interface.
// Each method either places/cancels orders or queries state.
// Market data (WS orderbook) is handled separately via PriceFeed.
// =============================================================================

// Exchange is the authenticated trading interface
type Exchange interface {
	// Name returns the exchange identifier ("deribit", "dydx", "bitmex")
	Name() string

	// PlaceOrder submits an order and blocks until fill/reject
	PlaceOrder(ctx context.Context, req OrderRequest) (*OrderResult, error)

	// CancelOrder cancels a single order by exchange ID
	CancelOrder(ctx context.Context, orderID string) error

	// GetPositions returns all open positions
	GetPositions(ctx context.Context) ([]Position, error)

	// GetBalance returns account balance for the given currency
	GetBalance(ctx context.Context, currency string) (*Balance, error)

	// SymbolFor converts a normalized pair ("SOL/$") to exchange-native symbol
	// e.g. "SOL/$" → "SOL_USDC-PERPETUAL" (Deribit) or "SOLUSD" (dYdX)
	SymbolFor(normPair string) string

	// FeesBps returns taker fee in basis points
	FeesBps() float64

	// MinBaseQty returns the minimum base quantity for the given symbol.
	// Returns 0 if no minimum is known (treated as "no constraint").
	MinBaseQty(symbol string) float64

	// CloseAllPositions closes all open positions on this exchange with market orders.
	// Returns the number of positions closed and any error.
	CloseAllPositions(ctx context.Context) (int, error)

	// GetInstrumentMeta returns the trading constraints (min qty, lot step,
	// tick size, etc.) for the given exchange-native symbol. Used by the
	// pre-flight validator to avoid placing orders that the exchange would
	// reject — see trader/preflight.go.
	GetInstrumentMeta(ctx context.Context, symbol string) (InstrumentMeta, error)
}

// SpotBalancer is optionally implemented by exchanges that have separate spot wallets.
type SpotBalancer interface {
	GetSpotBalance(ctx context.Context, currency string) (*Balance, error)
}

// PriceFeed delivers real-time top-of-book updates from an exchange.
// Each exchange client also implements this to stream its own orderbook.
type PriceFeed interface {
	// Subscribe starts streaming TOB for the given symbols.
	// Updates are pushed to the returned channel.
	Subscribe(ctx context.Context, symbols []string) (<-chan TopOfBook, error)
}
