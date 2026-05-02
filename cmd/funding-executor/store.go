package main

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

// =============================================================================
// Postgres store for the funding-executor.
//
// Tables (see infra/sql/006_funding_arb.sql):
//   funding_arb_positions
//   funding_arb_funding_payments
//   funding_arb_health_snapshots
//
// Plus reads from funding_rates_historical (for anomalous-funding detection)
// and funding_rates_live (for status output).
// =============================================================================

// Store wraps a pgx connection pool.
type Store struct {
	pool *pgxpool.Pool
	log  *zap.Logger
}

// NewStore connects to Postgres using the given connection string.
func NewStore(ctx context.Context, dsn string, log *zap.Logger) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pgx ping: %w", err)
	}
	return &Store{pool: pool, log: log}, nil
}

// Close releases the pool.
func (s *Store) Close() {
	if s.pool != nil {
		s.pool.Close()
	}
}

// HasActiveCombo returns true if any non-terminal position exists for the combo.
func (s *Store) HasActiveCombo(ctx context.Context, combo string) (bool, error) {
	const q = `
		SELECT EXISTS (
			SELECT 1 FROM funding_arb_positions
			WHERE combo_name = $1
			  AND status IN ('opening','holding','closing')
		)`
	var exists bool
	if err := s.pool.QueryRow(ctx, q, combo).Scan(&exists); err != nil {
		return false, fmt.Errorf("check active combo: %w", err)
	}
	return exists, nil
}

// InsertOpeningPosition inserts a new row in status='opening'. Returns id.
// T-091: persists leverage, combo_type, hedge exchange/symbol when set.
func (s *Store) InsertOpeningPosition(ctx context.Context, p ArbPosition) (int64, error) {
	leverage := p.Leverage
	if leverage <= 0 {
		leverage = 1
	}
	comboType := p.ComboType
	if comboType == "" {
		comboType = p.ComboName
	}
	const q = `
		INSERT INTO funding_arb_positions (
			combo_name, exch_long, exch_short, symbol, status,
			notional_usd, expected_apr_pct,
			leverage, combo_type, leg_hedge_exchange, leg_hedge_symbol
		) VALUES ($1, $2, $3, $4, 'opening', $5, $6, $7, $8, NULLIF($9,''), NULLIF($10,''))
		RETURNING id`
	var id int64
	err := s.pool.QueryRow(ctx, q,
		p.ComboName, p.ExchLong, p.ExchShort, p.Symbol,
		p.NotionalUSD, p.ExpectedAPRPct,
		leverage, comboType, p.LegHedgeExchange, p.LegHedgeSymbol,
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("insert opening position: %w", err)
	}
	return id, nil
}

// MarkHoldingHedge persists the hedge leg's entry data after a successful 3-leg
// open. Called immediately after MarkHolding for combos with HasHedge=true.
func (s *Store) MarkHoldingHedge(ctx context.Context, id int64, hedgeSize, hedgeEntry float64) error {
	const q = `
		UPDATE funding_arb_positions
		SET leg_hedge_size=$2, leg_hedge_entry_price=$3
		WHERE id=$1`
	_, err := s.pool.Exec(ctx, q, id, hedgeSize, hedgeEntry)
	if err != nil {
		return fmt.Errorf("mark holding hedge: %w", err)
	}
	return nil
}

// SetHedgeExit persists the hedge leg's exit price after full close.
func (s *Store) SetHedgeExit(ctx context.Context, id int64, hedgeExit float64) error {
	const q = `UPDATE funding_arb_positions SET leg_hedge_exit_price=$2 WHERE id=$1`
	_, err := s.pool.Exec(ctx, q, id, hedgeExit)
	if err != nil {
		return fmt.Errorf("set hedge exit: %w", err)
	}
	return nil
}

// RecordPartialClose updates leg sizes after a successful partial close,
// increments partial_close_count, and inserts an audit row.
func (s *Store) RecordPartialClose(ctx context.Context, id int64,
	newLong, newShort, newHedge, feesUSD, fraction float64, reason string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("tx begin: %w", err)
	}
	defer tx.Rollback(ctx)

	const updateQ = `
		UPDATE funding_arb_positions
		SET leg_long_size=$2,
		    leg_short_size=$3,
		    leg_hedge_size = CASE WHEN leg_hedge_size IS NOT NULL THEN $4 ELSE NULL END,
		    partial_close_count = partial_close_count + 1,
		    total_exit_fees_usd = COALESCE(total_exit_fees_usd, 0) + $5
		WHERE id=$1`
	if _, err := tx.Exec(ctx, updateQ, id, newLong, newShort, newHedge, feesUSD); err != nil {
		return fmt.Errorf("update partial close: %w", err)
	}

	const insertQ = `
		INSERT INTO funding_arb_partial_closes (
			position_id, trigger_reason, margin_pct_before, size_closed_pct, fees_usd
		) VALUES ($1, $2, '{}'::jsonb, $3, $4)`
	if _, err := tx.Exec(ctx, insertQ, id, reason, fraction, feesUSD); err != nil {
		return fmt.Errorf("insert partial close audit: %w", err)
	}

	return tx.Commit(ctx)
}

// InsertMarginEvent records a margin tier transition. Returns the new row id
// so callers can resolve it later when margin recovers.
func (s *Store) InsertMarginEvent(ctx context.Context, e MarginEventRow) (int64, error) {
	const q = `
		INSERT INTO funding_arb_margin_events (
			position_id, severity, affected_leg, margin_pct, recommended_action
		) VALUES ($1, $2, $3, $4, NULLIF($5,''))
		RETURNING id`
	var id int64
	err := s.pool.QueryRow(ctx, q,
		e.PositionID, e.Severity, e.AffectedLeg, e.MarginPct, e.RecommendedAction,
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("insert margin event: %w", err)
	}
	return id, nil
}

// ResolveMarginEvent sets resolved_at=NOW() on an active margin event.
func (s *Store) ResolveMarginEvent(ctx context.Context, id int64) error {
	const q = `UPDATE funding_arb_margin_events SET resolved_at=NOW() WHERE id=$1 AND resolved_at IS NULL`
	_, err := s.pool.Exec(ctx, q, id)
	if err != nil {
		return fmt.Errorf("resolve margin event: %w", err)
	}
	return nil
}

// MarkHolding updates the row with entry data and sets status='holding'.
func (s *Store) MarkHolding(ctx context.Context, id int64, longSize, shortSize, longEntry, shortEntry, entryFees float64) error {
	const q = `
		UPDATE funding_arb_positions
		SET status='holding',
		    opened_at=NOW(),
		    leg_long_size=$2,
		    leg_short_size=$3,
		    leg_long_entry_price=$4,
		    leg_short_entry_price=$5,
		    total_entry_fees_usd=$6
		WHERE id=$1`
	_, err := s.pool.Exec(ctx, q, id, longSize, shortSize, longEntry, shortEntry, entryFees)
	if err != nil {
		return fmt.Errorf("mark holding: %w", err)
	}
	return nil
}

// MarkClosing flips status to 'closing'.
func (s *Store) MarkClosing(ctx context.Context, id int64) error {
	_, err := s.pool.Exec(ctx, `UPDATE funding_arb_positions SET status='closing' WHERE id=$1`, id)
	if err != nil {
		return fmt.Errorf("mark closing: %w", err)
	}
	return nil
}

// MarkClosed records exit data and flips status to 'closed'.
func (s *Store) MarkClosed(ctx context.Context, id int64, longExit, shortExit, exitFees, realizedPnL float64, reason string) error {
	const q = `
		UPDATE funding_arb_positions
		SET status='closed',
		    closed_at=NOW(),
		    leg_long_exit_price=$2,
		    leg_short_exit_price=$3,
		    total_exit_fees_usd=$4,
		    realized_pnl_usd=$5,
		    close_reason=$6
		WHERE id=$1`
	_, err := s.pool.Exec(ctx, q, id, longExit, shortExit, exitFees, realizedPnL, reason)
	if err != nil {
		return fmt.Errorf("mark closed: %w", err)
	}
	return nil
}

// MarkFailed sets status='failed' with a reason and free-form notes.
func (s *Store) MarkFailed(ctx context.Context, id int64, reason, notes string) error {
	const q = `
		UPDATE funding_arb_positions
		SET status='failed', closed_at=NOW(), close_reason=$2, notes=$3
		WHERE id=$1`
	_, err := s.pool.Exec(ctx, q, id, reason, notes)
	if err != nil {
		return fmt.Errorf("mark failed: %w", err)
	}
	return nil
}

// GetPosition fetches one position row by id.
func (s *Store) GetPosition(ctx context.Context, id int64) (*ArbPosition, error) {
	const q = `
		SELECT id, combo_name, exch_long, exch_short, symbol, status,
		       COALESCE(opened_at, '0001-01-01'::timestamptz),
		       COALESCE(closed_at, '0001-01-01'::timestamptz),
		       notional_usd,
		       COALESCE(leg_long_size, 0), COALESCE(leg_short_size, 0),
		       COALESCE(leg_long_entry_price, 0), COALESCE(leg_short_entry_price, 0),
		       COALESCE(leg_long_exit_price, 0), COALESCE(leg_short_exit_price, 0),
		       COALESCE(expected_apr_pct, 0),
		       COALESCE(realized_pnl_usd, 0),
		       COALESCE(total_entry_fees_usd, 0),
		       COALESCE(total_exit_fees_usd, 0),
		       COALESCE(total_funding_received_usd, 0),
		       COALESCE(close_reason, ''),
		       COALESCE(notes, ''),
		       COALESCE(leverage, 1),
		       COALESCE(partial_close_count, 0),
		       COALESCE(combo_type, combo_name),
		       COALESCE(leg_hedge_size, 0),
		       COALESCE(leg_hedge_entry_price, 0),
		       COALESCE(leg_hedge_exit_price, 0),
		       COALESCE(leg_hedge_exchange, ''),
		       COALESCE(leg_hedge_symbol, '')
		FROM funding_arb_positions
		WHERE id = $1`
	row := s.pool.QueryRow(ctx, q, id)
	var p ArbPosition
	err := row.Scan(
		&p.ID, &p.ComboName, &p.ExchLong, &p.ExchShort, &p.Symbol, &p.Status,
		&p.OpenedAt, &p.ClosedAt,
		&p.NotionalUSD,
		&p.LegLongSize, &p.LegShortSize,
		&p.LegLongEntryPrice, &p.LegShortEntryPrice,
		&p.LegLongExitPrice, &p.LegShortExitPrice,
		&p.ExpectedAPRPct,
		&p.RealizedPnLUSD,
		&p.TotalEntryFeesUSD, &p.TotalExitFeesUSD,
		&p.TotalFundingReceivedUSD,
		&p.CloseReason, &p.Notes,
		&p.Leverage, &p.PartialCloseCount, &p.ComboType,
		&p.LegHedgeSize, &p.LegHedgeEntryPrice, &p.LegHedgeExitPrice,
		&p.LegHedgeExchange, &p.LegHedgeSymbol,
	)
	if err == pgx.ErrNoRows || err == sql.ErrNoRows {
		return nil, fmt.Errorf("position id=%d not found", id)
	}
	if err != nil {
		return nil, fmt.Errorf("get position: %w", err)
	}
	return &p, nil
}

// ListActivePositions returns all rows in status != 'closed'.
func (s *Store) ListActivePositions(ctx context.Context) ([]ArbPosition, error) {
	const q = `
		SELECT id, combo_name, exch_long, exch_short, symbol, status,
		       COALESCE(opened_at, '0001-01-01'::timestamptz),
		       notional_usd,
		       COALESCE(leg_long_size, 0), COALESCE(leg_short_size, 0),
		       COALESCE(leg_long_entry_price, 0), COALESCE(leg_short_entry_price, 0),
		       COALESCE(expected_apr_pct, 0),
		       COALESCE(realized_pnl_usd, 0),
		       COALESCE(total_funding_received_usd, 0)
		FROM funding_arb_positions
		WHERE status != 'closed' AND status != 'failed'
		ORDER BY id`
	rows, err := s.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("list active: %w", err)
	}
	defer rows.Close()
	var out []ArbPosition
	for rows.Next() {
		var p ArbPosition
		if err := rows.Scan(
			&p.ID, &p.ComboName, &p.ExchLong, &p.ExchShort, &p.Symbol, &p.Status,
			&p.OpenedAt, &p.NotionalUSD,
			&p.LegLongSize, &p.LegShortSize,
			&p.LegLongEntryPrice, &p.LegShortEntryPrice,
			&p.ExpectedAPRPct, &p.RealizedPnLUSD, &p.TotalFundingReceivedUSD,
		); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// ListHoldingPositions returns positions in status='holding' (used by monitor).
func (s *Store) ListHoldingPositions(ctx context.Context) ([]ArbPosition, error) {
	const q = `
		SELECT id, combo_name, exch_long, exch_short, symbol, status,
		       COALESCE(opened_at, '0001-01-01'::timestamptz),
		       notional_usd,
		       COALESCE(leg_long_size, 0), COALESCE(leg_short_size, 0),
		       COALESCE(leg_long_entry_price, 0), COALESCE(leg_short_entry_price, 0),
		       COALESCE(expected_apr_pct, 0),
		       COALESCE(realized_pnl_usd, 0),
		       COALESCE(total_funding_received_usd, 0),
		       COALESCE(leverage, 1),
		       COALESCE(partial_close_count, 0),
		       COALESCE(leg_hedge_size, 0),
		       COALESCE(leg_hedge_exchange, ''),
		       COALESCE(leg_hedge_symbol, '')
		FROM funding_arb_positions
		WHERE status='holding'
		ORDER BY id`
	rows, err := s.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("list holding: %w", err)
	}
	defer rows.Close()
	var out []ArbPosition
	for rows.Next() {
		var p ArbPosition
		if err := rows.Scan(
			&p.ID, &p.ComboName, &p.ExchLong, &p.ExchShort, &p.Symbol, &p.Status,
			&p.OpenedAt, &p.NotionalUSD,
			&p.LegLongSize, &p.LegShortSize,
			&p.LegLongEntryPrice, &p.LegShortEntryPrice,
			&p.ExpectedAPRPct, &p.RealizedPnLUSD, &p.TotalFundingReceivedUSD,
			&p.Leverage, &p.PartialCloseCount,
			&p.LegHedgeSize, &p.LegHedgeExchange, &p.LegHedgeSymbol,
		); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// ActivePositionForCombo returns the first non-terminal position for the given
// combo name (status IN 'opening','holding','closing'), or nil if none exists.
// Used by the auto-open loop to skip when a position is already open.
func (s *Store) ActivePositionForCombo(ctx context.Context, combo string) (*ArbPosition, error) {
	const q = `
		SELECT id, combo_name, exch_long, exch_short, symbol, status,
		       COALESCE(opened_at, '0001-01-01'::timestamptz),
		       COALESCE(closed_at, '0001-01-01'::timestamptz),
		       notional_usd,
		       COALESCE(leg_long_size, 0), COALESCE(leg_short_size, 0),
		       COALESCE(leg_long_entry_price, 0), COALESCE(leg_short_entry_price, 0),
		       COALESCE(leg_long_exit_price, 0), COALESCE(leg_short_exit_price, 0),
		       COALESCE(expected_apr_pct, 0),
		       COALESCE(realized_pnl_usd, 0),
		       COALESCE(total_entry_fees_usd, 0),
		       COALESCE(total_exit_fees_usd, 0),
		       COALESCE(total_funding_received_usd, 0),
		       COALESCE(close_reason, ''),
		       COALESCE(notes, ''),
		       COALESCE(leverage, 1),
		       COALESCE(partial_close_count, 0),
		       COALESCE(combo_type, combo_name),
		       COALESCE(leg_hedge_size, 0),
		       COALESCE(leg_hedge_entry_price, 0),
		       COALESCE(leg_hedge_exit_price, 0),
		       COALESCE(leg_hedge_exchange, ''),
		       COALESCE(leg_hedge_symbol, '')
		FROM funding_arb_positions
		WHERE combo_name = $1
		  AND status IN ('opening','holding','closing')
		ORDER BY id ASC
		LIMIT 1`
	row := s.pool.QueryRow(ctx, q, combo)
	var p ArbPosition
	err := row.Scan(
		&p.ID, &p.ComboName, &p.ExchLong, &p.ExchShort, &p.Symbol, &p.Status,
		&p.OpenedAt, &p.ClosedAt,
		&p.NotionalUSD,
		&p.LegLongSize, &p.LegShortSize,
		&p.LegLongEntryPrice, &p.LegShortEntryPrice,
		&p.LegLongExitPrice, &p.LegShortExitPrice,
		&p.ExpectedAPRPct,
		&p.RealizedPnLUSD,
		&p.TotalEntryFeesUSD, &p.TotalExitFeesUSD,
		&p.TotalFundingReceivedUSD,
		&p.CloseReason, &p.Notes,
		&p.Leverage, &p.PartialCloseCount, &p.ComboType,
		&p.LegHedgeSize, &p.LegHedgeEntryPrice, &p.LegHedgeExitPrice,
		&p.LegHedgeExchange, &p.LegHedgeSymbol,
	)
	if err == pgx.ErrNoRows || err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("active position for combo: %w", err)
	}
	return &p, nil
}

// MostRecentClosedPositionForCombo returns the latest closed/failed position for
// the given combo, ordered by closed_at DESC. Returns nil if none exist.
// Used by the auto-open loop to enforce the after-close cooldown.
func (s *Store) MostRecentClosedPositionForCombo(ctx context.Context, combo string) (*ArbPosition, error) {
	const q = `
		SELECT id, combo_name, exch_long, exch_short, symbol, status,
		       COALESCE(opened_at, '0001-01-01'::timestamptz),
		       COALESCE(closed_at, '0001-01-01'::timestamptz),
		       notional_usd,
		       COALESCE(leg_long_size, 0), COALESCE(leg_short_size, 0),
		       COALESCE(leg_long_entry_price, 0), COALESCE(leg_short_entry_price, 0),
		       COALESCE(leg_long_exit_price, 0), COALESCE(leg_short_exit_price, 0),
		       COALESCE(expected_apr_pct, 0),
		       COALESCE(realized_pnl_usd, 0),
		       COALESCE(total_entry_fees_usd, 0),
		       COALESCE(total_exit_fees_usd, 0),
		       COALESCE(total_funding_received_usd, 0),
		       COALESCE(close_reason, ''),
		       COALESCE(notes, ''),
		       COALESCE(leverage, 1),
		       COALESCE(partial_close_count, 0),
		       COALESCE(combo_type, combo_name),
		       COALESCE(leg_hedge_size, 0),
		       COALESCE(leg_hedge_entry_price, 0),
		       COALESCE(leg_hedge_exit_price, 0),
		       COALESCE(leg_hedge_exchange, ''),
		       COALESCE(leg_hedge_symbol, '')
		FROM funding_arb_positions
		WHERE combo_name = $1
		  AND status IN ('closed','failed')
		ORDER BY closed_at DESC NULLS LAST
		LIMIT 1`
	row := s.pool.QueryRow(ctx, q, combo)
	var p ArbPosition
	err := row.Scan(
		&p.ID, &p.ComboName, &p.ExchLong, &p.ExchShort, &p.Symbol, &p.Status,
		&p.OpenedAt, &p.ClosedAt,
		&p.NotionalUSD,
		&p.LegLongSize, &p.LegShortSize,
		&p.LegLongEntryPrice, &p.LegShortEntryPrice,
		&p.LegLongExitPrice, &p.LegShortExitPrice,
		&p.ExpectedAPRPct,
		&p.RealizedPnLUSD,
		&p.TotalEntryFeesUSD, &p.TotalExitFeesUSD,
		&p.TotalFundingReceivedUSD,
		&p.CloseReason, &p.Notes,
		&p.Leverage, &p.PartialCloseCount, &p.ComboType,
		&p.LegHedgeSize, &p.LegHedgeEntryPrice, &p.LegHedgeExitPrice,
		&p.LegHedgeExchange, &p.LegHedgeSymbol,
	)
	if err == pgx.ErrNoRows || err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("most recent closed for combo: %w", err)
	}
	return &p, nil
}

// InsertHealthSnapshot writes one row to funding_arb_health_snapshots.
func (s *Store) InsertHealthSnapshot(ctx context.Context, snap HealthSnapshot) error {
	const q = `
		INSERT INTO funding_arb_health_snapshots (
			position_id, ts, exch_long_margin_pct, exch_short_margin_pct,
			exch_long_funding_current, exch_short_funding_current,
			spread_apr_current, net_pnl_usd, alert_flags
		) VALUES ($1, NOW(), $2, $3, $4, $5, $6, $7, $8)`
	_, err := s.pool.Exec(ctx, q,
		snap.PositionID, snap.LongMarginPct, snap.ShortMarginPct,
		snap.LongFunding, snap.ShortFunding,
		snap.SpreadAPRPct, snap.NetPnLUSD, snap.AlertFlagsJSON,
	)
	if err != nil {
		return fmt.Errorf("insert snapshot: %w", err)
	}
	return nil
}

// InsertFundingPayment records one observed crystallization. Updates the
// running total_funding_received_usd on the position row.
//
// T-100: idempotent on (position_id, exchange, ts) via the UNIQUE constraint
// added in 009_funding_arb_crashsafe.sql. Returns (rowID, inserted, error):
//   - inserted=true  → new row written and total updated
//   - inserted=false → duplicate skipped; total NOT updated
// Callers use `inserted` to decide whether to send a Telegram notification.
func (s *Store) InsertFundingPayment(ctx context.Context, p FundingPaymentRow) (int64, bool, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, false, fmt.Errorf("tx begin: %w", err)
	}
	defer tx.Rollback(ctx)

	const insert = `
		INSERT INTO funding_arb_funding_payments (
			position_id, exchange, ts, rate, position_size, amount_usd,
			dydx_balance_usd, bitmex_balance_usd, bitmex_xbt_balance, mark_price_xbtusd
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (position_id, exchange, ts) DO NOTHING
		RETURNING id`
	var rowID int64
	err = tx.QueryRow(ctx, insert,
		p.PositionID, p.Exchange, p.Ts, p.Rate, p.PositionSize, p.AmountUSD,
		p.DydxBalanceUSD, p.BitmexBalanceUSD, p.BitmexXBTBalance, p.MarkPriceXBTUSD,
	).Scan(&rowID)
	if err == pgx.ErrNoRows || err == sql.ErrNoRows {
		// Conflict → duplicate. Commit the empty tx and report inserted=false.
		if cerr := tx.Commit(ctx); cerr != nil {
			return 0, false, fmt.Errorf("commit (no-op): %w", cerr)
		}
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("insert payment: %w", err)
	}

	const update = `
		UPDATE funding_arb_positions
		SET total_funding_received_usd = COALESCE(total_funding_received_usd, 0) + $2
		WHERE id = $1`
	if _, err := tx.Exec(ctx, update, p.PositionID, p.AmountUSD); err != nil {
		return 0, false, fmt.Errorf("update funding total: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, false, fmt.Errorf("commit: %w", err)
	}
	return rowID, true, nil
}

// LastFundingPaymentTs returns the most recent observed funding ts for one leg
// of one position. Returns zero time if none.
func (s *Store) LastFundingPaymentTs(ctx context.Context, positionID int64, exchange string) (time.Time, error) {
	const q = `
		SELECT COALESCE(MAX(ts), '0001-01-01'::timestamptz)
		FROM funding_arb_funding_payments
		WHERE position_id = $1 AND exchange = $2`
	var ts time.Time
	if err := s.pool.QueryRow(ctx, q, positionID, exchange).Scan(&ts); err != nil {
		return time.Time{}, fmt.Errorf("last payment ts: %w", err)
	}
	return ts, nil
}

// RecentShortFundingRates returns the last n funding rates recorded for the
// short leg, ordered newest-first. Used by the funding-flip Tier-1 check.
func (s *Store) RecentShortFundingRates(ctx context.Context, positionID int64, exchange string, n int) ([]float64, error) {
	const q = `
		SELECT rate
		FROM funding_arb_funding_payments
		WHERE position_id = $1 AND exchange = $2
		ORDER BY ts DESC
		LIMIT $3`
	rows, err := s.pool.Query(ctx, q, positionID, exchange, n)
	if err != nil {
		return nil, fmt.Errorf("recent rates: %w", err)
	}
	defer rows.Close()
	var out []float64
	for rows.Next() {
		var r float64
		if err := rows.Scan(&r); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// HistoricalFundingMean reads the per-exchange/symbol mean rate from
// funding_rates_historical (last 30 days). Used by anomalous-rate detection.
func (s *Store) HistoricalFundingMean(ctx context.Context, exchange, symbol string) (float64, error) {
	const q = `
		SELECT COALESCE(AVG(ABS(rate)), 0)
		FROM funding_rates_historical
		WHERE exchange = $1 AND symbol = $2
		  AND funding_ts > NOW() - INTERVAL '30 days'`
	var mean float64
	if err := s.pool.QueryRow(ctx, q, exchange, symbol).Scan(&mean); err != nil {
		return 0, fmt.Errorf("hist mean: %w", err)
	}
	return mean, nil
}

// LatestLiveFundingRow returns the most recent funding_rates_live row for the
// given (exchange, symbol). symbol must be the CANONICAL symbol used by the
// scout (e.g. "ETH", "BTC_USDT") — see analyzer/funding_research/universe.py.
//
// Returns ok=false when no row exists (scout hasn't polled this pair yet) or
// when the query errors. Errors are logged but not returned: callers render
// "no scout data yet" gracefully.
//
// Endpoint context: read against the TimescaleDB hypertable populated by
// analyzer/funding_scout/main.py at 60s cadence.
func (s *Store) LatestLiveFundingRow(ctx context.Context, exchange, canonicalSymbol string) (rate float64, intervalH int, polledAt time.Time, ok bool) {
	const q = `
		SELECT current_rate, interval_hours, polled_at
		FROM funding_rates_live
		WHERE exchange = $1 AND symbol = $2
		ORDER BY polled_at DESC
		LIMIT 1`
	err := s.pool.QueryRow(ctx, q, exchange, canonicalSymbol).Scan(&rate, &intervalH, &polledAt)
	if err == pgx.ErrNoRows || err == sql.ErrNoRows {
		return 0, 0, time.Time{}, false
	}
	if err != nil {
		s.log.Warn("LatestLiveFundingRow query failed",
			zap.String("exchange", exchange),
			zap.String("symbol", canonicalSymbol),
			zap.Error(err),
		)
		return 0, 0, time.Time{}, false
	}
	return rate, intervalH, polledAt, true
}

// LatestBTCHedgerFunding returns the most recent btc_hedger_funding_payments
// row, used by the funding-event Telegram message to display the standing
// XBTUSD hedge's funding APR (separate P&L line — NOT folded into combined
// gross/net). Errors and empty tables both yield ok=false; the caller renders
// nothing in that case.
//
// Schema source: cmd/btc-hedger/store.go HedgeFundingRow + infra/sql/011.
func (s *Store) LatestBTCHedgerFunding(ctx context.Context) (rate float64, intervalH int, ts time.Time, ok bool) {
	const q = `
		SELECT rate, interval_hours, ts
		FROM btc_hedger_funding_payments
		ORDER BY ts DESC
		LIMIT 1`
	err := s.pool.QueryRow(ctx, q).Scan(&rate, &intervalH, &ts)
	if err == pgx.ErrNoRows || err == sql.ErrNoRows {
		return 0, 0, time.Time{}, false
	}
	if err != nil {
		s.log.Warn("LatestBTCHedgerFunding query failed", zap.Error(err))
		return 0, 0, time.Time{}, false
	}
	return rate, intervalH, ts, true
}

// LatestLiveFundingRates fetches the most recent rate for each leg from the
// funding_rates_live table for status display. Returns (longRate, shortRate, ok).
func (s *Store) LatestLiveFundingRates(ctx context.Context, exchLong, exchShort, symbol string) (float64, float64, bool) {
	const q = `
		SELECT
		  (SELECT current_rate FROM funding_rates_live
		     WHERE exchange=$1 AND symbol=$3
		     ORDER BY polled_at DESC LIMIT 1),
		  (SELECT current_rate FROM funding_rates_live
		     WHERE exchange=$2 AND symbol=$3
		     ORDER BY polled_at DESC LIMIT 1)`
	var l, sht sql.NullFloat64
	if err := s.pool.QueryRow(ctx, q, exchLong, exchShort, symbol).Scan(&l, &sht); err != nil {
		return 0, 0, false
	}
	if !l.Valid || !sht.Valid {
		return 0, 0, false
	}
	return l.Float64, sht.Float64, true
}

// =============================================================================
// T-100: persisted tier state + reconciliation support.
// =============================================================================

// TierStateRow mirrors one funding_arb_tier_state row. countdownDeadline /
// lastAlertSent are zero time.Time when the corresponding column is NULL.
type TierStateRow struct {
	PositionID        int64
	Tier              MarginTier
	EnteredAt         time.Time
	CountdownDeadline time.Time
	LastAlertSent     time.Time
	ActiveEventID     int64 // 0 when NULL
}

// LoadActiveTierStates returns every funding_arb_tier_state row joined to the
// matching position. Used at monitor startup to hydrate tierStates.
func (s *Store) LoadActiveTierStates(ctx context.Context) ([]TierStateRow, error) {
	const q = `
		SELECT t.position_id,
		       t.tier,
		       t.entered_at,
		       COALESCE(t.countdown_deadline, '0001-01-01'::timestamptz),
		       COALESCE(t.last_alert_sent, '0001-01-01'::timestamptz),
		       COALESCE(t.active_event_id, 0)
		FROM funding_arb_tier_state t
		JOIN funding_arb_positions p ON p.id = t.position_id
		WHERE p.status = 'holding'`
	rows, err := s.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("load tier states: %w", err)
	}
	defer rows.Close()
	var out []TierStateRow
	for rows.Next() {
		var r TierStateRow
		var tier string
		if err := rows.Scan(&r.PositionID, &tier, &r.EnteredAt,
			&r.CountdownDeadline, &r.LastAlertSent, &r.ActiveEventID); err != nil {
			return nil, fmt.Errorf("scan tier state: %w", err)
		}
		r.Tier = MarginTier(tier)
		out = append(out, r)
	}
	return out, rows.Err()
}

// UpsertTierState writes (or updates) one row in funding_arb_tier_state. Zero
// times are persisted as NULL; zero ActiveEventID becomes NULL.
func (s *Store) UpsertTierState(ctx context.Context, r TierStateRow) error {
	var deadline, alert interface{}
	if !r.CountdownDeadline.IsZero() {
		deadline = r.CountdownDeadline
	}
	if !r.LastAlertSent.IsZero() {
		alert = r.LastAlertSent
	}
	var eventID interface{}
	if r.ActiveEventID != 0 {
		eventID = r.ActiveEventID
	}
	const q = `
		INSERT INTO funding_arb_tier_state (
			position_id, tier, entered_at, countdown_deadline,
			last_alert_sent, active_event_id, updated_at
		) VALUES ($1, $2, $3, $4, $5, $6, NOW())
		ON CONFLICT (position_id) DO UPDATE SET
			tier = EXCLUDED.tier,
			entered_at = EXCLUDED.entered_at,
			countdown_deadline = EXCLUDED.countdown_deadline,
			last_alert_sent = EXCLUDED.last_alert_sent,
			active_event_id = EXCLUDED.active_event_id,
			updated_at = NOW()`
	_, err := s.pool.Exec(ctx, q,
		r.PositionID, string(r.Tier), r.EnteredAt, deadline, alert, eventID)
	if err != nil {
		return fmt.Errorf("upsert tier state: %w", err)
	}
	return nil
}

// DeleteTierState removes the row for a position (called when tier returns to
// GREEN). No-op if the row doesn't exist.
func (s *Store) DeleteTierState(ctx context.Context, positionID int64) error {
	_, err := s.pool.Exec(ctx,
		`DELETE FROM funding_arb_tier_state WHERE position_id = $1`, positionID)
	if err != nil {
		return fmt.Errorf("delete tier state: %w", err)
	}
	return nil
}

// ListNonTerminalPositions returns rows in status IN ('opening','closing').
// Used by reconcileOnStartup to detect rows stuck mid-flight.
func (s *Store) ListNonTerminalPositions(ctx context.Context) ([]ArbPosition, error) {
	const q = `
		SELECT id, combo_name, exch_long, exch_short, symbol, status,
		       COALESCE(opened_at, '0001-01-01'::timestamptz),
		       COALESCE(closed_at, '0001-01-01'::timestamptz),
		       notional_usd,
		       COALESCE(leg_long_size, 0), COALESCE(leg_short_size, 0),
		       COALESCE(leg_long_entry_price, 0), COALESCE(leg_short_entry_price, 0),
		       COALESCE(leg_long_exit_price, 0), COALESCE(leg_short_exit_price, 0),
		       COALESCE(expected_apr_pct, 0),
		       COALESCE(realized_pnl_usd, 0),
		       COALESCE(total_entry_fees_usd, 0),
		       COALESCE(total_exit_fees_usd, 0),
		       COALESCE(total_funding_received_usd, 0),
		       COALESCE(close_reason, ''),
		       COALESCE(notes, ''),
		       COALESCE(leverage, 1),
		       COALESCE(partial_close_count, 0),
		       COALESCE(combo_type, combo_name),
		       COALESCE(leg_hedge_size, 0),
		       COALESCE(leg_hedge_entry_price, 0),
		       COALESCE(leg_hedge_exit_price, 0),
		       COALESCE(leg_hedge_exchange, ''),
		       COALESCE(leg_hedge_symbol, '')
		FROM funding_arb_positions
		WHERE status IN ('opening','closing')
		ORDER BY id`
	rows, err := s.pool.Query(ctx, q)
	if err != nil {
		return nil, fmt.Errorf("list non-terminal: %w", err)
	}
	defer rows.Close()
	var out []ArbPosition
	for rows.Next() {
		var p ArbPosition
		if err := rows.Scan(
			&p.ID, &p.ComboName, &p.ExchLong, &p.ExchShort, &p.Symbol, &p.Status,
			&p.OpenedAt, &p.ClosedAt,
			&p.NotionalUSD,
			&p.LegLongSize, &p.LegShortSize,
			&p.LegLongEntryPrice, &p.LegShortEntryPrice,
			&p.LegLongExitPrice, &p.LegShortExitPrice,
			&p.ExpectedAPRPct,
			&p.RealizedPnLUSD,
			&p.TotalEntryFeesUSD, &p.TotalExitFeesUSD,
			&p.TotalFundingReceivedUSD,
			&p.CloseReason, &p.Notes,
			&p.Leverage, &p.PartialCloseCount, &p.ComboType,
			&p.LegHedgeSize, &p.LegHedgeEntryPrice, &p.LegHedgeExitPrice,
			&p.LegHedgeExchange, &p.LegHedgeSymbol,
		); err != nil {
			return nil, fmt.Errorf("scan: %w", err)
		}
		out = append(out, p)
	}
	return out, rows.Err()
}

// HealthSnapshot is the in-memory representation of one snapshot row.
type HealthSnapshot struct {
	PositionID     int64
	LongMarginPct  float64
	ShortMarginPct float64
	LongFunding    float64
	ShortFunding   float64
	SpreadAPRPct   float64
	NetPnLUSD      float64
	AlertFlagsJSON string
}

// FundingPaymentRow is the in-memory representation of one payment row.
//
// T-101: balance-snapshot pointers persisted alongside the payment so net
// realized profit can be reconstructed from balance deltas + sum(AmountUSD).
// Pointer fields distinguish "no data" (fetch errored) from a true zero.
type FundingPaymentRow struct {
	PositionID   int64
	Exchange     string
	Ts           time.Time
	Rate         float64
	PositionSize float64
	AmountUSD    float64

	// T-101 balance snapshot. Nil when the underlying balance fetch failed.
	DydxBalanceUSD   *float64
	BitmexBalanceUSD *float64
	BitmexXBTBalance *float64
	MarkPriceXBTUSD  *float64
}
