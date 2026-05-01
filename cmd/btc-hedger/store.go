package main

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// =============================================================================
// Postgres store for btc-hedger.
//
// Single table (see infra/sql/011_btc_hedger_funding.sql):
//   btc_hedger_funding_payments
//
// Modeled on cmd/funding-executor/store.go but stripped to the only operation
// btc-hedger needs: idempotent insert of one funding crystallization.
// =============================================================================

// Store wraps a pgx connection pool used by the funding tracker.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore connects to Postgres using the given DSN.
func NewStore(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pgx ping: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close releases the pool.
func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

// HedgeFundingRow is the in-memory representation of one
// btc_hedger_funding_payments row.
//
// Pointer fields distinguish "no data" (BitMEX balance fetch failed) from
// a true zero. CumulativeUSD is the running sum since service start; it
// resets across restarts but is persisted as a redundant audit value.
type HedgeFundingRow struct {
	Ts                    time.Time
	Symbol                string
	Rate                  float64
	IntervalHours         int
	PositionSizeContracts float64
	AmountUSD             float64
	BitmexXBTBalance      *float64
	BitmexBalanceUSD      *float64
	MarkPriceXBTUSD       *float64
	CumulativeUSD         float64
}

// InsertFundingPayment inserts one row idempotently. Returns:
//   - id, true, nil   on a successful insert
//   - 0,  false, nil  on UNIQUE conflict (re-run for same (symbol, ts))
//   - 0,  false, err  on a real error
func (s *Store) InsertFundingPayment(ctx context.Context, r HedgeFundingRow) (int64, bool, error) {
	const q = `
		INSERT INTO btc_hedger_funding_payments (
			ts, symbol, rate, interval_hours,
			position_size_contracts, amount_usd,
			bitmex_xbt_balance, bitmex_balance_usd, mark_price_xbtusd,
			cumulative_usd
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (symbol, ts) DO NOTHING
		RETURNING id`
	var id int64
	err := s.pool.QueryRow(ctx, q,
		r.Ts, r.Symbol, r.Rate, r.IntervalHours,
		r.PositionSizeContracts, r.AmountUSD,
		r.BitmexXBTBalance, r.BitmexBalanceUSD, r.MarkPriceXBTUSD,
		r.CumulativeUSD,
	).Scan(&id)
	if err == pgx.ErrNoRows || err == sql.ErrNoRows {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("insert btc-hedger funding payment: %w", err)
	}
	return id, true, nil
}
