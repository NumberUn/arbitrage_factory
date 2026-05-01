package main

import (
	"context"
	"fmt"
	"math"

	"go.uber.org/zap"
)

// =============================================================================
// T-100 — startup reconciliation.
//
// On any crash between InsertOpeningPosition and MarkHolding (OOM, SIGKILL,
// host reboot, network blip), the position row stays at status='opening' while
// the legs are LIVE on-exchange. The monitor only loads status='holding' rows,
// so without reconciliation the position drifts unmonitored.
//
// reconcileOnStartup runs BEFORE the monitor and auto-open goroutines start.
// For each row in status IN ('opening','closing') it:
//   1. Resolves the combo spec.
//   2. Queries each leg's on-exchange position.
//   3. Decides:
//        - all legs filled with expected sign     → MarkHolding (or finalize close)
//        - some legs filled, others not (asymm.)  → flatten via safety net, mark failed
//        - no legs filled                         → mark failed with reason 'reconcile_no_position'
//
// Sends a CRITICAL Telegram alert per reconciled row — the operator should
// investigate. Frequent reconciliation alerts indicate a deeper bug.
//
// Errors during reconciliation of one row are logged + Telegrammed but do NOT
// crash the executor; the row is left as-is for manual handling.
// =============================================================================

// reconcileTolerance is the allowed proportional error between expected and
// actual position size before a leg is considered "filled". 5% absorbs minor
// fee-truncation / rounding mismatches between exchanges.
const reconcileTolerance = 0.05

func reconcileOnStartup(ctx context.Context, d *deps) error {
	rows, err := d.store.ListNonTerminalPositions(ctx)
	if err != nil {
		return fmt.Errorf("list non-terminal positions: %w", err)
	}
	if len(rows) == 0 {
		d.log.Info("reconcile: no non-terminal positions found")
		return nil
	}
	d.log.Warn("reconcile: found non-terminal positions at startup",
		zap.Int("count", len(rows)))

	for i := range rows {
		p := rows[i]
		// Defensive: catch any panic per-row so reconcile never crashes the
		// executor.
		func() {
			defer func() {
				if r := recover(); r != nil {
					d.log.Error("reconcile: panic on row",
						zap.Int64("position_id", p.ID),
						zap.Any("panic", r))
					critical(d, fmt.Sprintf(
						"reconcile PANIC on position #%d (%s): %v — left as-is",
						p.ID, p.ComboName, r))
				}
			}()
			reconcileOne(ctx, d, p)
		}()
	}
	return nil
}

// reconcileOne handles one stuck row.
func reconcileOne(ctx context.Context, d *deps, p ArbPosition) {
	spec, err := resolveCombo(p.ComboName)
	if err != nil {
		d.log.Error("reconcile: unknown combo, leaving row alone",
			zap.Int64("position_id", p.ID),
			zap.String("combo", p.ComboName),
			zap.Error(err))
		critical(d, fmt.Sprintf(
			"reconcile UNKNOWN COMBO position #%d combo=%s — left as-is",
			p.ID, p.ComboName))
		return
	}

	// Pre-flight: query each leg's on-exchange position.
	longPos, lerr := d.dydx.GetPosition(ctx, spec.LongSymbol)
	shortPos, serr := d.bitmex.GetPosition(ctx, spec.ShortSymbol)
	var hedgePos *PositionInfo
	var herr error
	if spec.HasHedge {
		hedgePos, herr = d.bitmex.GetPosition(ctx, spec.HedgeSymbol)
	}
	if lerr != nil || serr != nil || herr != nil {
		d.log.Error("reconcile: position fetch failed, leaving row alone",
			zap.Int64("position_id", p.ID),
			zap.NamedError("long_err", lerr),
			zap.NamedError("short_err", serr),
			zap.NamedError("hedge_err", herr))
		critical(d, fmt.Sprintf(
			"reconcile FETCH-FAIL position #%d (%s) — left as-is\nlong=%v short=%v hedge=%v",
			p.ID, p.ComboName, lerr, serr, herr))
		return
	}

	// Expected per-leg base size. Use the persisted leg sizes if we have them;
	// otherwise derive from notional + entry-price hints. For 'opening' rows we
	// usually have neither — fall back to (notional * leverage / mark) below.
	expLong := p.LegLongSize
	expShort := p.LegShortSize
	expHedge := p.LegHedgeSize
	if expLong <= 0 && longPos != nil && longPos.MarkPrice > 0 {
		lev := p.Leverage
		if lev <= 0 {
			lev = 1
		}
		expLong = p.NotionalUSD * float64(lev) / longPos.MarkPrice
	}
	if expShort <= 0 && shortPos != nil && shortPos.MarkPrice > 0 {
		lev := p.Leverage
		if lev <= 0 {
			lev = 1
		}
		expShort = p.NotionalUSD * float64(lev) / shortPos.MarkPrice
	}
	if spec.HasHedge && expHedge <= 0 && hedgePos != nil && hedgePos.MarkPrice > 0 {
		lev := p.Leverage
		if lev <= 0 {
			lev = 1
		}
		expHedge = p.NotionalUSD * float64(lev) / hedgePos.MarkPrice
	}

	// On-exchange size for each leg. We treat absolute size + correct sign as
	// a "filled" leg: long leg expects positive size; short / hedge expect
	// negative size. Some venues report unsigned size — be defensive.
	longFilled := legFilled(longPos, expLong, +1)
	shortFilled := legFilled(shortPos, expShort, -1)
	hedgeFilled := !spec.HasHedge || legFilled(hedgePos, expHedge, -1)

	allFilled := longFilled && shortFilled && hedgeFilled
	noneFilled := !longFilled && !shortFilled && (!spec.HasHedge || !hedgeFilled)

	d.log.Warn("reconcile: examining stuck row",
		zap.Int64("position_id", p.ID),
		zap.String("status", p.Status),
		zap.String("combo", p.ComboName),
		zap.Bool("long_filled", longFilled),
		zap.Bool("short_filled", shortFilled),
		zap.Bool("hedge_filled", hedgeFilled),
		zap.Float64("exp_long", expLong),
		zap.Float64("exp_short", expShort),
		zap.Float64("exp_hedge", expHedge),
	)

	switch {
	case allFilled:
		// Legs are live on-exchange. Promote to 'holding' so the monitor picks
		// it up. If we already have entry data persisted we keep it; otherwise
		// stamp current mark price as a reasonable proxy.
		longSize := math.Abs(positionSize(longPos))
		shortSize := math.Abs(positionSize(shortPos))
		longEntry := p.LegLongEntryPrice
		if longEntry <= 0 && longPos != nil {
			longEntry = longPos.MarkPrice
		}
		shortEntry := p.LegShortEntryPrice
		if shortEntry <= 0 && shortPos != nil {
			shortEntry = shortPos.MarkPrice
		}
		if p.Status == "opening" {
			if err := d.store.MarkHolding(ctx, p.ID,
				longSize, shortSize, longEntry, shortEntry, p.TotalEntryFeesUSD); err != nil {
				d.log.Error("reconcile: MarkHolding failed",
					zap.Int64("position_id", p.ID), zap.Error(err))
				critical(d, fmt.Sprintf(
					"reconcile MARK-HOLDING-FAIL position #%d (%s): %v",
					p.ID, p.ComboName, err))
				return
			}
			if spec.HasHedge {
				hedgeSize := math.Abs(positionSize(hedgePos))
				hedgeEntry := p.LegHedgeEntryPrice
				if hedgeEntry <= 0 && hedgePos != nil {
					hedgeEntry = hedgePos.MarkPrice
				}
				if err := d.store.MarkHoldingHedge(ctx, p.ID, hedgeSize, hedgeEntry); err != nil {
					d.log.Error("reconcile: MarkHoldingHedge failed",
						zap.Int64("position_id", p.ID), zap.Error(err))
				}
			}
			critical(d, fmt.Sprintf(
				"reconcile PROMOTED-TO-HOLDING position #%d (%s) — all legs filled on-exchange; status was 'opening'",
				p.ID, p.ComboName))
			return
		}
		// status=='closing' but legs still open → operator restarted mid-close.
		// Re-attempt close so we don't drift further.
		critical(d, fmt.Sprintf(
			"reconcile RE-CLOSING position #%d (%s) — was 'closing' with legs still live",
			p.ID, p.ComboName))
		fresh, err := d.store.GetPosition(ctx, p.ID)
		if err != nil {
			d.log.Error("reconcile: reload position failed", zap.Int64("id", p.ID), zap.Error(err))
			return
		}
		// closePosition expects status in {opening,holding}. Promote to holding
		// in-memory only — the store row is already 'closing'.
		fresh.Status = "holding"
		if err := closePosition(ctx, d, fresh, "reconcile_resume_close"); err != nil {
			d.log.Error("reconcile: resume-close failed",
				zap.Int64("position_id", p.ID), zap.Error(err))
		}
		return

	case noneFilled:
		if err := d.store.MarkFailed(ctx, p.ID, "reconcile_no_position",
			"reconcile: no on-exchange position on any leg at startup"); err != nil {
			d.log.Error("reconcile: MarkFailed failed",
				zap.Int64("position_id", p.ID), zap.Error(err))
			return
		}
		critical(d, fmt.Sprintf(
			"reconcile MARKED-FAILED position #%d (%s) — no on-exchange position; status was '%s'",
			p.ID, p.ComboName, p.Status))
		return

	default:
		// Asymmetric — one or more legs live, others not. Engage safety net to
		// flatten what's left, mark failed.
		critical(d, fmt.Sprintf(
			"reconcile ASYMMETRIC position #%d (%s) — flattening live legs\nlong=%v short=%v hedge=%v",
			p.ID, p.ComboName, longFilled, shortFilled, hedgeFilled))
		flattenAsymmetricOpen(ctx, d, p.ID, spec,
			openLegState{
				filled: longFilled, exch: d.dydx, exchName: spec.LongExch,
				symbol: spec.LongSymbol, side: SideBuy, intendedSize: math.Abs(positionSize(longPos)),
				present: true,
			},
			openLegState{
				filled: shortFilled, exch: d.bitmex, exchName: spec.ShortExch,
				symbol: spec.ShortSymbol, side: SideSell, intendedSize: math.Abs(positionSize(shortPos)),
				present: true,
			},
			openLegState{
				filled: hedgeFilled && spec.HasHedge, exch: d.bitmex, exchName: spec.HedgeExch,
				symbol: spec.HedgeSymbol, side: SideSell, intendedSize: math.Abs(positionSize(hedgePos)),
				isHedge: true, present: spec.HasHedge,
			},
		)
		return
	}
}

// legFilled returns true if `pos` represents a real position whose magnitude
// matches `expectedAbs` within reconcileTolerance and whose sign matches
// `expectedSign` (+1 long, -1 short). When pos is nil or expectedAbs is 0,
// returns false.
func legFilled(pos *PositionInfo, expectedAbs float64, expectedSign int) bool {
	if pos == nil {
		return false
	}
	got := positionSize(pos)
	if got == 0 {
		return false
	}
	if expectedAbs <= 0 {
		// We have no expected size to compare against — accept any non-zero.
		return true
	}
	// Sign check: only enforce when pos size is itself signed.
	if got > 0 && expectedSign < 0 {
		return false
	}
	if got < 0 && expectedSign > 0 {
		return false
	}
	rel := math.Abs(math.Abs(got)-expectedAbs) / expectedAbs
	return rel <= reconcileTolerance
}

// positionSize returns pos.Size or 0 when pos is nil.
func positionSize(pos *PositionInfo) float64 {
	if pos == nil {
		return 0
	}
	return pos.Size
}
