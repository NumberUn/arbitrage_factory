package main

import (
	"context"
	"fmt"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// T-097 — auto-open monitor goroutine.
//
// On its own (5-min default) ticker, runAutoOpen checks the configured combo
// (FUNDING_ARB_AUTO_OPEN_COMBO) and opens a position when ALL of the following
// hold:
//   1. No active position exists for the combo.
//   2. The most-recent closed position is outside the cooldown window.
//   3. The live spread APR (from funding_rates_live) exceeds the threshold.
//   4. computeAutoNotional yields a notional within [min, max].
//
// Existing manual `open` and `close` CLI flows are unchanged. The auto-open
// goroutine runs alongside `runMonitor` only when AutoOpenEnabled=true.
// =============================================================================

// runAutoOpen is the long-running auto-open loop. Returns when ctx is done.
// No-op (returns immediately) when cfg.AutoOpenEnabled=false.
func runAutoOpen(ctx context.Context, d *deps, cfg AutoConfig) {
	if !cfg.AutoOpenEnabled {
		d.log.Info("auto-open disabled (set FUNDING_ARB_AUTO_OPEN_ENABLED=true to enable)")
		return
	}
	d.log.Info("auto-open loop starting",
		zap.String("combo", cfg.AutoOpenCombo),
		zap.Duration("check_interval", cfg.AutoOpenCheckInterval),
	)
	ticker := time.NewTicker(cfg.AutoOpenCheckInterval)
	defer ticker.Stop()

	// Run once immediately so a freshly-restarted monitor doesn't sit idle for
	// the full check interval before its first evaluation.
	tryAutoOpen(ctx, d, cfg)

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tryAutoOpen(ctx, d, cfg)
		}
	}
}

// tryAutoOpen evaluates the auto-open conditions and opens if all met.
// All checks are idempotent and silent (debug log) when conditions aren't met.
func tryAutoOpen(ctx context.Context, d *deps, cfg AutoConfig) {
	// 1. Skip if active position already exists for this combo.
	active, err := d.store.ActivePositionForCombo(ctx, cfg.AutoOpenCombo)
	if err != nil {
		d.log.Warn("auto-open: list positions failed", zap.Error(err))
		return
	}
	if active != nil {
		d.log.Debug("auto-open: active position exists, skipping",
			zap.Int64("position_id", active.ID),
			zap.String("status", active.Status),
		)
		return
	}

	// 2. Skip if last close was within cooldown.
	lastClose, err := d.store.MostRecentClosedPositionForCombo(ctx, cfg.AutoOpenCombo)
	if err != nil {
		d.log.Warn("auto-open: most-recent closed lookup failed", zap.Error(err))
		// Don't return — proceed without cooldown check rather than hanging.
	}
	if lastClose != nil && !lastClose.ClosedAt.IsZero() {
		elapsed := time.Since(lastClose.ClosedAt)
		if elapsed < cfg.AutoOpenReopenCooldown {
			d.log.Debug("auto-open: cooldown active",
				zap.Duration("elapsed", elapsed),
				zap.Duration("cooldown", cfg.AutoOpenReopenCooldown),
				zap.Duration("remaining", cfg.AutoOpenReopenCooldown-elapsed),
			)
			return
		}
	}

	// 3. Skip if current spread APR below threshold.
	spreadAPR, err := liveSpreadAPR(ctx, d, cfg.AutoOpenCombo)
	if err != nil {
		d.log.Warn("auto-open: spread fetch failed", zap.Error(err))
		return
	}
	if spreadAPR*100 < cfg.AutoOpenMinAPRPct {
		d.log.Debug("auto-open: spread below threshold",
			zap.Float64("spread_apr_pct", spreadAPR*100),
			zap.Float64("min_apr_pct", cfg.AutoOpenMinAPRPct),
		)
		return
	}

	// 4. Compute auto-sized notional.
	notional, err := computeAutoNotional(ctx, d, cfg.DefaultLeverage, cfg.CapitalBufferPct,
		cfg.MinNotionalUSD, cfg.MaxNotionalUSD)
	if err != nil {
		d.log.Warn("auto-open: insufficient capital", zap.Error(err))
		sendAutoOpenFailedAlert(d, cfg.AutoOpenCombo, err)
		return
	}

	// 5. Pre-open Telegram alert (informational).
	dyBal, _ := d.dydx.GetAccountBalance(ctx)
	bmBal, _ := d.bitmex.GetAccountBalance(ctx)
	notify(d, formatAutoOpenAlert(cfg, dyBal, bmBal, notional, spreadAPR))

	// 6. Open the position.
	//
	// Semantics mismatch: computeAutoNotional returns the LEVERAGED position
	// notional (capital × buffer × leverage = $175 say). openPosition's
	// `notionalUSD` parameter is "capital deployed per leg" — it multiplies
	// internally by `leverage` to get the on-exchange size. So we must divide
	// our auto-computed notional by leverage before handing it off, otherwise
	// openPosition computes notionalPerLeg = $175 × 5 = $875 and the dYdX
	// leg gets rejected for exceeding margin (T-099 root cause).
	capitalPerLeg := notional / float64(cfg.DefaultLeverage)
	id, err := openPosition(ctx, d, cfg.AutoOpenCombo, capitalPerLeg, cfg.DefaultLeverage)
	if err != nil {
		d.log.Error("auto-open: openPosition failed",
			zap.String("combo", cfg.AutoOpenCombo),
			zap.Error(err),
		)
		sendAutoOpenFailedAlert(d, cfg.AutoOpenCombo, err)
		return
	}
	d.log.Info("auto-open success",
		zap.Int64("position_id", id),
		zap.String("combo", cfg.AutoOpenCombo),
		zap.Float64("notional_usd", notional),
		zap.Int("leverage", cfg.DefaultLeverage),
	)
}

// liveSpreadAPR computes the current expected spread APR (decimal, NOT percent)
// for the given combo from the funding_rates_live table.
//
// Sign convention matches T-073 / projectedAPR:
//   spread_per_period = -rate_long + rate_short
//   spread_apr        = annualize(spread, max(interval_long, interval_short))
//
// Hedge leg is intentionally ignored — it doesn't add to the spread arbitrage,
// only to fee/margin offset; using the same headline APR as the open trigger
// keeps the threshold semantics aligned with what the operator sees in the
// auto-open Telegram message.
func liveSpreadAPR(ctx context.Context, d *deps, combo string) (float64, error) {
	spec, err := resolveCombo(combo)
	if err != nil {
		return 0, err
	}
	canonLong, ok := canonicalSymbolFor(spec.LongExch, spec.LongSymbol)
	if !ok {
		return 0, fmt.Errorf("liveSpreadAPR: no canonical mapping for %s/%s", spec.LongExch, spec.LongSymbol)
	}
	canonShort, ok := canonicalSymbolFor(spec.ShortExch, spec.ShortSymbol)
	if !ok {
		return 0, fmt.Errorf("liveSpreadAPR: no canonical mapping for %s/%s", spec.ShortExch, spec.ShortSymbol)
	}

	rateLong, intervalLong, _, okLong := d.store.LatestLiveFundingRow(ctx, spec.LongExch, canonLong)
	rateShort, intervalShort, _, okShort := d.store.LatestLiveFundingRow(ctx, spec.ShortExch, canonShort)
	if !okLong || !okShort {
		return 0, fmt.Errorf("liveSpreadAPR: missing scout data (long_ok=%t short_ok=%t)", okLong, okShort)
	}
	intervalH := intervalLong
	if intervalShort > intervalH {
		intervalH = intervalShort
	}
	if intervalH <= 0 {
		intervalH = 8
	}
	spread := -rateLong + rateShort
	return annualize(spread, intervalH), nil
}

// =============================================================================
// Telegram message formatters for auto-open.
// =============================================================================

// formatAutoOpenAlert renders the pre-open informational Telegram message.
func formatAutoOpenAlert(cfg AutoConfig, dyBal, bmBal *AccountBalance,
	notional, spreadAPR float64) string {
	dyFree := 0.0
	bmFree := 0.0
	if dyBal != nil {
		dyFree = dyBal.FreeUSD
	}
	if bmBal != nil {
		bmFree = bmBal.FreeUSD
	}
	minCap := dyFree
	if bmFree < minCap {
		minCap = bmFree
	}
	return fmt.Sprintf(
		"\U0001F916 AUTO-OPEN triggered — Combo: %s\n"+
			"─────────────────\n"+
			"Live spread APR : %.2f%% (threshold %.2f%%)\n"+
			"Balances        :\n"+
			"  dYdX free      : $%.2f USDC\n"+
			"  BitMEX free    : $%.2f USD-equiv\n"+
			"Min capital     : $%.2f\n"+
			"Auto-sized notional: $%.2f ($%.2f × buffer %.2f × leverage %d)\n"+
			"─────────────────\n"+
			"Opening position now... (~5 sec)",
		cfg.AutoOpenCombo,
		spreadAPR*100, cfg.AutoOpenMinAPRPct,
		dyFree, bmFree, minCap,
		notional, minCap, cfg.CapitalBufferPct, cfg.DefaultLeverage,
	)
}

// sendAutoOpenFailedAlert sends a critical Telegram alert when the auto-open
// path fails (insufficient capital, openPosition error, etc.).
func sendAutoOpenFailedAlert(d *deps, combo string, err error) {
	critical(d, fmt.Sprintf(
		"⚠ AUTO-OPEN failed — Combo: %s\nReason: %s\n"+
			"Will retry next check unless cooldown engaged.",
		combo, truncErr(err),
	))
}
