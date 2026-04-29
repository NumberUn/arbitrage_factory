package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
)

// =============================================================================
// Position lifecycle: open + close + safety net.
//
// MVP combo support: ONLY "dydx-bitmex-eth" — long ETH-USD on dYdX, short
// ETHUSD on BitMEX. Other combos return an error.
//
// Spread sign convention (T-073):
//   spread_per_period = -rate_long + rate_short
//   spread_apr        = annualize(spread_per_period, max(interval_long, interval_short))
//
// Safety net (mirror of trader/safety_net.go T-066, but no trader/ import):
//   On asymmetric fill (one leg succeeded, the other did not), place a
//   ReduceOnly market order on the filled exchange to flatten the naked leg.
//   Retry once. On unrecoverable failure, mark position as failed and send a
//   CRITICAL Telegram alert.
// =============================================================================

const (
	comboDYDXBitMEXETH = "dydx-bitmex-eth"

	// Per-leg minimums for the MVP combo. Hardcoded; verified against
	// dYdX ETH-USD market metadata and BitMEX ETHUSD spec.
	dydxETHMinSize  = 0.001
	bitmexETHMinSize = 0.001

	// Symbols on each venue for the MVP combo.
	dydxETHSymbol   = "ETH-USD"
	bitmexETHSymbol = "ETHUSD"

	// Safety-net retry policy: one attempt + one retry = max 2 attempts.
	safetyNetAttempts = 2
)

// comboSpec returns the resolved leg pair for the named combo.
type comboSpec struct {
	Combo       string
	LongExch    string
	ShortExch   string
	LongSymbol  string
	ShortSymbol string
	Symbol      string // canonical, e.g. "ETH"
	MinSizeLong float64
	MinSizeShort float64
}

func resolveCombo(combo string) (*comboSpec, error) {
	if combo != comboDYDXBitMEXETH {
		return nil, fmt.Errorf("unsupported combo %q (MVP supports only %q)", combo, comboDYDXBitMEXETH)
	}
	return &comboSpec{
		Combo:        comboDYDXBitMEXETH,
		LongExch:     "dydx",
		ShortExch:    "bitmex",
		LongSymbol:   dydxETHSymbol,
		ShortSymbol:  bitmexETHSymbol,
		Symbol:       "ETH",
		MinSizeLong:  dydxETHMinSize,
		MinSizeShort: bitmexETHMinSize,
	}, nil
}

// openPosition runs the full open flow: pre-flight checks, parallel order
// placement, persistence, and safety net on asymmetric fill.
// Returns the new position id on success.
func openPosition(ctx context.Context, d *deps, combo string, notionalUSD float64) (int64, error) {
	spec, err := resolveCombo(combo)
	if err != nil {
		return 0, err
	}

	// Pre-flight: parallel funding + position fetch on both venues.
	type preflight struct {
		longFunding  *FundingInfo
		shortFunding *FundingInfo
		longPos      *PositionInfo
		shortPos     *PositionInfo
	}
	pf := preflight{}
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		f, err := d.dydx.GetCurrentFunding(gctx, spec.LongSymbol)
		if err != nil {
			return fmt.Errorf("dydx funding: %w", err)
		}
		pf.longFunding = f
		return nil
	})
	g.Go(func() error {
		f, err := d.bitmex.GetCurrentFunding(gctx, spec.ShortSymbol)
		if err != nil {
			return fmt.Errorf("bitmex funding: %w", err)
		}
		pf.shortFunding = f
		return nil
	})
	g.Go(func() error {
		p, err := d.dydx.GetPosition(gctx, spec.LongSymbol)
		if err != nil {
			return fmt.Errorf("dydx position: %w", err)
		}
		pf.longPos = p
		return nil
	})
	g.Go(func() error {
		p, err := d.bitmex.GetPosition(gctx, spec.ShortSymbol)
		if err != nil {
			return fmt.Errorf("bitmex position: %w", err)
		}
		pf.shortPos = p
		return nil
	})
	if err := g.Wait(); err != nil {
		return 0, err
	}

	// Mark price for sizing: prefer position's MarkPrice, fall back to funding info.
	longMark := pf.longPos.MarkPrice
	shortMark := pf.shortPos.MarkPrice
	if longMark <= 0 || shortMark <= 0 {
		return 0, fmt.Errorf("preflight: zero mark price (long=%.4f short=%.4f)", longMark, shortMark)
	}

	// T-073 spread sign convention.
	rateLong := pf.longFunding.Rate
	rateShort := pf.shortFunding.Rate
	intervalH := pf.longFunding.IntervalHours
	if pf.shortFunding.IntervalHours > intervalH {
		intervalH = pf.shortFunding.IntervalHours
	}
	if intervalH <= 0 {
		intervalH = 8
	}
	spreadPerPeriod := -rateLong + rateShort
	spreadAPR := annualize(spreadPerPeriod, intervalH)
	if spreadAPR <= 0 {
		return 0, fmt.Errorf("spread APR not positive: %.4f%% (rate_long=%.6f rate_short=%.6f) — refusing to open into flipped market",
			spreadAPR*100, rateLong, rateShort)
	}

	// Leg sizing.
	sizeLong := notionalUSD / longMark
	sizeShort := notionalUSD / shortMark
	if sizeLong < spec.MinSizeLong {
		return 0, fmt.Errorf("long size %.6f < min %.6f", sizeLong, spec.MinSizeLong)
	}
	if sizeShort < spec.MinSizeShort {
		return 0, fmt.Errorf("short size %.6f < min %.6f", sizeShort, spec.MinSizeShort)
	}

	// Persist row in 'opening' status. We need the id for client-order-ids.
	id, err := d.store.InsertOpeningPosition(ctx, ArbPosition{
		ComboName:      spec.Combo,
		ExchLong:       spec.LongExch,
		ExchShort:      spec.ShortExch,
		Symbol:         spec.Symbol,
		NotionalUSD:    notionalUSD,
		ExpectedAPRPct: spreadAPR * 100,
	})
	if err != nil {
		return 0, fmt.Errorf("insert opening: %w", err)
	}
	d.log.Info("opening funding-arb position",
		zap.Int64("id", id),
		zap.String("combo", spec.Combo),
		zap.Float64("notional_usd", notionalUSD),
		zap.Float64("size_long", sizeLong),
		zap.Float64("size_short", sizeShort),
		zap.Float64("spread_apr_pct", spreadAPR*100),
	)

	// Place both legs concurrently.
	type legResult struct {
		res *OrderResult
		err error
	}
	var longRes, shortRes legResult
	og, ogctx := errgroup.WithContext(ctx)
	og.Go(func() error {
		r, err := d.dydx.PlaceMarketOrder(ogctx, MarketOrder{
			Symbol:   spec.LongSymbol,
			Side:     SideBuy,
			Size:     sizeLong,
			ClientID: fmt.Sprintf("funding-arb-%d-long", id),
		})
		longRes.res = r
		longRes.err = err
		return nil // capture errors per-leg, never abort the group
	})
	og.Go(func() error {
		r, err := d.bitmex.PlaceMarketOrder(ogctx, MarketOrder{
			Symbol:   spec.ShortSymbol,
			Side:     SideSell,
			Size:     sizeShort,
			ClientID: fmt.Sprintf("funding-arb-%d-short", id),
		})
		shortRes.res = r
		shortRes.err = err
		return nil
	})
	_ = og.Wait()

	longFilled := isFilled(longRes.res, longRes.err)
	shortFilled := isFilled(shortRes.res, shortRes.err)

	switch {
	case longFilled && shortFilled:
		entryFees := longRes.res.FeeUSD + shortRes.res.FeeUSD
		if err := d.store.MarkHolding(ctx, id,
			longRes.res.FilledSize, shortRes.res.FilledSize,
			longRes.res.FilledPrice, shortRes.res.FilledPrice,
			entryFees,
		); err != nil {
			d.log.Error("mark holding failed", zap.Error(err))
			return id, err
		}
		notify(d, formatOpenMessage(
			id, spec, longRes.res.FilledSize, longRes.res.FilledPrice,
			shortRes.res.FilledSize, shortRes.res.FilledPrice,
			notionalUSD, entryFees, spreadAPR*100,
		))
		return id, nil

	case !longFilled && !shortFilled:
		notes := fmt.Sprintf("long_err=%v short_err=%v", longRes.err, shortRes.err)
		if err := d.store.MarkFailed(ctx, id, "both_legs_failed_open", notes); err != nil {
			d.log.Error("mark failed (both legs) failed", zap.Error(err))
		}
		critical(d, fmt.Sprintf(
			"CRITICAL OPEN-FAIL %s id=%d both legs failed\nlong_err=%v\nshort_err=%v",
			spec.Combo, id, longRes.err, shortRes.err))
		return id, fmt.Errorf("both legs failed to open")

	default:
		// Asymmetric fill — engage safety net.
		var nl nakedLeg
		var fl failedLeg
		if longFilled {
			nl = nakedLeg{
				exch:         d.dydx,
				exchName:     spec.LongExch,
				symbol:       spec.LongSymbol,
				origSide:     SideBuy,
				intendedSize: sizeLong,
				res:          longRes.res,
			}
			fl = failedLeg{exchName: spec.ShortExch, err: shortRes.err, status: orderStatus(shortRes.res)}
		} else {
			nl = nakedLeg{
				exch:         d.bitmex,
				exchName:     spec.ShortExch,
				symbol:       spec.ShortSymbol,
				origSide:     SideSell,
				intendedSize: sizeShort,
				res:          shortRes.res,
			}
			fl = failedLeg{exchName: spec.LongExch, err: longRes.err, status: orderStatus(longRes.res)}
		}
		handleNakedLegOnOpen(ctx, d, id, spec, nl, fl)
		return id, fmt.Errorf("asymmetric fill — safety net engaged")
	}
}

// closePosition runs the close flow: parallel ReduceOnly closes + persistence.
// Used both by manual `close` and by monitor URGENT triggers.
func closePosition(ctx context.Context, d *deps, p *ArbPosition, reason string) error {
	if p.Status != "holding" && p.Status != "opening" {
		return fmt.Errorf("position id=%d status=%s — cannot close", p.ID, p.Status)
	}
	spec, err := resolveCombo(p.ComboName)
	if err != nil {
		return err
	}

	if err := d.store.MarkClosing(ctx, p.ID); err != nil {
		return err
	}

	type legResult struct {
		res *OrderResult
		err error
	}
	var longRes, shortRes legResult
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		r, err := d.dydx.PlaceMarketOrder(gctx, MarketOrder{
			Symbol:     spec.LongSymbol,
			Side:       SideSell,
			Size:       p.LegLongSize,
			ReduceOnly: true,
			ClientID:   fmt.Sprintf("funding-arb-%d-long-close", p.ID),
		})
		longRes.res = r
		longRes.err = err
		return nil
	})
	g.Go(func() error {
		r, err := d.bitmex.PlaceMarketOrder(gctx, MarketOrder{
			Symbol:     spec.ShortSymbol,
			Side:       SideBuy,
			Size:       p.LegShortSize,
			ReduceOnly: true,
			ClientID:   fmt.Sprintf("funding-arb-%d-short-close", p.ID),
		})
		shortRes.res = r
		shortRes.err = err
		return nil
	})
	_ = g.Wait()

	longFilled := isFilled(longRes.res, longRes.err)
	shortFilled := isFilled(shortRes.res, shortRes.err)

	switch {
	case longFilled && shortFilled:
		exitFees := longRes.res.FeeUSD + shortRes.res.FeeUSD
		realized := p.TotalFundingReceivedUSD - p.TotalEntryFeesUSD - exitFees
		if err := d.store.MarkClosed(ctx, p.ID,
			longRes.res.FilledPrice, shortRes.res.FilledPrice,
			exitFees, realized, reason,
		); err != nil {
			d.log.Error("mark closed failed", zap.Error(err))
			return err
		}
		notify(d, formatCloseMessage(
			p, spec, reason,
			longRes.res.FilledPrice, shortRes.res.FilledPrice,
			exitFees, realized,
		))
		return nil

	default:
		// Asymmetric or both-failed close — safety net for the leg that won't close.
		var nl nakedLeg
		var fl failedLeg
		// Pick the un-closed leg as the "naked" one (we still hold it).
		if !longFilled && shortFilled {
			nl = nakedLeg{
				exch:         d.dydx,
				exchName:     spec.LongExch,
				symbol:       spec.LongSymbol,
				origSide:     SideBuy, // we are LONG; needs SELL to flatten
				intendedSize: p.LegLongSize,
				res:          longRes.res,
				closeMode:    true,
			}
			fl = failedLeg{exchName: spec.LongExch, err: longRes.err, status: orderStatus(longRes.res)}
		} else if longFilled && !shortFilled {
			nl = nakedLeg{
				exch:         d.bitmex,
				exchName:     spec.ShortExch,
				symbol:       spec.ShortSymbol,
				origSide:     SideSell, // we are SHORT; needs BUY to flatten
				intendedSize: p.LegShortSize,
				res:          shortRes.res,
				closeMode:    true,
			}
			fl = failedLeg{exchName: spec.ShortExch, err: shortRes.err, status: orderStatus(shortRes.res)}
		} else {
			// Both close-orders failed — neither leg closed. Two naked legs.
			notes := fmt.Sprintf("close-both-fail long_err=%v short_err=%v", longRes.err, shortRes.err)
			if err := d.store.MarkFailed(ctx, p.ID, "naked_close_unable_to_flatten", notes); err != nil {
				d.log.Error("mark failed (close both) failed", zap.Error(err))
			}
			critical(d, fmt.Sprintf(
				"CRITICAL CLOSE-FAIL %s id=%d both close orders failed — UNCOVERED EXPOSURE on both venues\nlong_err=%v\nshort_err=%v",
				p.ComboName, p.ID, longRes.err, shortRes.err))
			return fmt.Errorf("both close legs failed")
		}
		handleNakedLegOnClose(ctx, d, p, nl, fl)
		return fmt.Errorf("asymmetric close — safety net engaged")
	}
}

// =============================================================================
// Safety net.
// =============================================================================

// nakedLeg describes the leg whose position we still hold and need to flatten.
type nakedLeg struct {
	exch         Exchange
	exchName     string
	symbol       string
	origSide     Side    // the SIDE WE TRADED to acquire / hold the position
	intendedSize float64
	res          *OrderResult // may be nil if the call errored entirely
	closeMode    bool         // true if this is during close (vs. open)
}

// failedLeg describes the leg that did NOT fill.
type failedLeg struct {
	exchName string
	err      error
	status   string
}

// handleNakedLegOnOpen flattens any filled portion of the naked leg, then
// marks the position 'failed' (we never reached 'holding').
func handleNakedLegOnOpen(ctx context.Context, d *deps, posID int64, spec *comboSpec, naked nakedLeg, failed failedLeg) {
	// If nothing actually filled, no naked exposure — just record the failure.
	filled := nakedFilledSize(naked)
	if filled <= 0 {
		notes := fmt.Sprintf("naked_open: filled=0 failed_leg=%s reason=%s",
			failed.exchName, failureReason(failed))
		_ = d.store.MarkFailed(ctx, posID, "both_legs_failed_open", notes)
		critical(d, fmt.Sprintf(
			"CRITICAL OPEN-FAIL %s id=%d (no fill on either leg)\nfailed=%s reason=%s",
			spec.Combo, posID, failed.exchName, failureReason(failed)))
		return
	}

	closeRes, action, status := flattenNakedLeg(ctx, d, naked, posID)
	notes := fmt.Sprintf("naked_open: filled=%.6f failed_leg=%s reason=%s action=%s status=%s",
		filled, failed.exchName, failureReason(failed), action, status)

	closeReason := "naked_open_flattened"
	if status != "OK" {
		closeReason = "naked_open_unable_to_flatten"
	}
	_ = d.store.MarkFailed(ctx, posID, closeReason, notes)

	exitPrice := 0.0
	if closeRes != nil {
		exitPrice = closeRes.FilledPrice
	}

	alertSeverity := "CRITICAL"
	if status == "OK" {
		alertSeverity = "WARN"
	}
	critical(d, fmt.Sprintf(
		"%s NAKED-OPEN %s id=%d\nnaked=%s side=%s filled=%.6f exit=%.2f\nfailed=%s reason=%s\naction=%s status=%s",
		alertSeverity, spec.Combo, posID,
		naked.exchName, string(naked.origSide), filled, exitPrice,
		failed.exchName, failureReason(failed), action, status))
}

// handleNakedLegOnClose retries the failed close once. On unrecoverable failure,
// records uncovered exposure and alerts.
func handleNakedLegOnClose(ctx context.Context, d *deps, p *ArbPosition, naked nakedLeg, failed failedLeg) {
	closeRes, action, status := flattenNakedLeg(ctx, d, naked, p.ID)
	notes := fmt.Sprintf("naked_close: leg=%s side=%s size=%.6f failed_reason=%s action=%s status=%s",
		naked.exchName, string(naked.origSide), naked.intendedSize, failureReason(failed), action, status)

	closeReason := "naked_close_flattened"
	if status != "OK" {
		closeReason = "naked_close_unable_to_flatten"
	}
	_ = d.store.MarkFailed(ctx, p.ID, closeReason, notes)

	exitPrice := 0.0
	if closeRes != nil {
		exitPrice = closeRes.FilledPrice
	}
	severity := "CRITICAL"
	if status == "OK" {
		severity = "WARN"
	}
	critical(d, fmt.Sprintf(
		"%s NAKED-CLOSE %s id=%d\nleg=%s side=%s size=%.6f exit=%.2f\nreason=%s action=%s status=%s",
		severity, p.ComboName, p.ID,
		naked.exchName, string(naked.origSide), naked.intendedSize, exitPrice,
		failureReason(failed), action, status))
}

// flattenNakedLeg places an opposing ReduceOnly market order, retrying once on
// failure. Returns (last result, action description, "OK" or "FAILED").
func flattenNakedLeg(ctx context.Context, d *deps, naked nakedLeg, posID int64) (*OrderResult, string, string) {
	closeSide := SideSell
	if naked.origSide == SideSell {
		closeSide = SideBuy
	}
	size := nakedFilledSize(naked)
	if size <= 0 {
		size = naked.intendedSize
	}
	var actions []string
	var lastErr error
	var lastRes *OrderResult
	for attempt := 1; attempt <= safetyNetAttempts; attempt++ {
		callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		req := MarketOrder{
			Symbol:     naked.symbol,
			Side:       closeSide,
			Size:       size,
			ReduceOnly: true,
			ClientID:   fmt.Sprintf("safetynet-%d-%d", posID, time.Now().UnixNano()),
		}
		res, err := naked.exch.PlaceMarketOrder(callCtx, req)
		cancel()
		lastRes = res
		if err == nil && res != nil && res.FilledSize > 0 {
			actions = append(actions, fmt.Sprintf("flatten attempt=%d filled=%.6f", attempt, res.FilledSize))
			d.log.Warn("safety net: flatten succeeded",
				zap.String("exchange", naked.exchName),
				zap.Float64("filled", res.FilledSize),
				zap.Int("attempt", attempt),
			)
			return res, strings.Join(actions, "; "), "OK"
		}
		if err != nil {
			lastErr = err
			actions = append(actions, fmt.Sprintf("flatten attempt=%d ERR=%s", attempt, truncErr(err)))
			d.log.Error("safety net: flatten errored",
				zap.Int("attempt", attempt),
				zap.String("exchange", naked.exchName),
				zap.Error(err),
			)
			continue
		}
		actions = append(actions, fmt.Sprintf("flatten attempt=%d zero-fill", attempt))
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("zero-fill")
	}
	d.log.Error("CRITICAL: flatten failed after retries",
		zap.String("exchange", naked.exchName),
		zap.Float64("size", size),
		zap.Error(lastErr),
	)
	return lastRes, strings.Join(actions, "; "), "FAILED"
}

// nakedFilledSize returns the filled size of the naked leg, defaulting to 0.
func nakedFilledSize(n nakedLeg) float64 {
	if n.res == nil {
		return 0
	}
	return n.res.FilledSize
}

// orderStatus returns the order status string or "" if no result.
func orderStatus(r *OrderResult) string {
	if r == nil {
		return ""
	}
	return r.Status
}

// failureReason builds a human-readable reason for the failed leg.
func failureReason(f failedLeg) string {
	if f.err != nil {
		return truncErr(f.err)
	}
	if f.status != "" {
		return "status=" + f.status
	}
	return "zero-fill (no error)"
}

// truncErr trims very long error strings.
func truncErr(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	if len(s) > 300 {
		return s[:300] + "...(truncated)"
	}
	return s
}

// isFilled returns true iff the order was placed without error AND filled > 0.
func isFilled(r *OrderResult, err error) bool {
	return err == nil && r != nil && r.FilledSize > 0
}

// =============================================================================
// Helpers.
// =============================================================================

// annualize converts a per-period funding rate into an APR using the period
// length in hours. Periods per year = 24*365 / hours.
func annualize(perPeriodRate float64, intervalHours int) float64 {
	if intervalHours <= 0 {
		return 0
	}
	periodsPerYear := float64(24*365) / float64(intervalHours)
	return perPeriodRate * periodsPerYear
}

// notify sends a routine Telegram message (no-op if telegram is nil).
func notify(d *deps, msg string) {
	if d.telegram != nil {
		d.telegram.SendNotification(msg)
	}
	d.log.Info("notify", zap.String("msg", msg))
}

// critical sends a high-priority Telegram alert (no-op if telegram is nil).
func critical(d *deps, msg string) {
	if d.telegram != nil {
		_ = d.telegram.SendCriticalAlert(msg)
	}
	d.log.Error("CRITICAL", zap.String("msg", msg))
}

// =============================================================================
// Telegram message formatters.
// =============================================================================

// formatHumanDuration renders a duration as "Xd Yh" (with days+hours).
func formatHumanDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	total := int64(d / time.Hour)
	days := total / 24
	hours := total % 24
	return fmt.Sprintf("%dd %dh", days, hours)
}

// effectiveAPRPct returns the running effective APR percent given total funding
// received, the per-leg notional, and elapsed hold hours. Returns 0 and ok=false
// when the elapsed window is too short to be meaningful (< 1h).
func effectiveAPRPct(totalFundingUSD, notionalUSD, holdHours float64) (float64, bool) {
	if holdHours < 1 || notionalUSD <= 0 {
		return 0, false
	}
	apr := (totalFundingUSD / notionalUSD) * (365.25 * 24.0 / holdHours) * 100
	return apr, true
}

// formatOpenMessage builds the structured open-notification text.
func formatOpenMessage(id int64, spec *comboSpec,
	longSize, longPrice, shortSize, shortPrice,
	notionalUSD, entryFeesUSD, expectedAPRPct float64) string {
	totalDeployed := 2 * notionalUSD
	return fmt.Sprintf(
		"✅ Funding-arb position OPENED #%d\n"+
			"Combo: %s\n"+
			"─────────────────\n"+
			"Long  : %.4f %s @ $%.2f on %s\n"+
			"Short : %.4f %s @ $%.2f on %s\n"+
			"Notional per leg : $%.2f\n"+
			"Total deployed   : $%.2f (1× leverage isolated, both legs)\n"+
			"Entry fees       : $%.2f\n"+
			"─────────────────\n"+
			"Expected APR at 1× leverage: %.2f%%\n"+
			"Sign convention: net = -funding_long + funding_short",
		id, spec.Combo,
		longSize, spec.Symbol, longPrice, spec.LongExch,
		shortSize, spec.Symbol, shortPrice, spec.ShortExch,
		notionalUSD, totalDeployed, entryFeesUSD, expectedAPRPct,
	)
}

// formatCloseMessage builds the structured close-notification text for a
// successfully-flat position.
func formatCloseMessage(p *ArbPosition, spec *comboSpec, reason string,
	longExit, shortExit, exitFees, realized float64) string {
	holdDur := time.Duration(0)
	if !p.OpenedAt.IsZero() {
		holdDur = time.Since(p.OpenedAt)
	}
	holdHours := holdDur.Hours()
	effAPR, effOK := effectiveAPRPct(p.TotalFundingReceivedUSD, p.NotionalUSD, holdHours)
	effStr := "N/A"
	if effOK {
		effStr = fmt.Sprintf("%.2f%%", effAPR)
	}
	return fmt.Sprintf(
		"\U0001F3C1 Funding-arb position CLOSED #%d\n"+
			"Combo  : %s\n"+
			"Reason : %s\n"+
			"─────────────────\n"+
			"Long exit  : %.2f on %s\n"+
			"Short exit : %.2f on %s\n"+
			"─────────────────\n"+
			"Total funding received : $%.2f\n"+
			"Total entry fees       : $%.2f\n"+
			"Total exit fees        : $%.2f\n"+
			"Realized P&L           : $%.2f\n"+
			"─────────────────\n"+
			"Hold duration  : %s\n"+
			"Expected APR   : %.2f%%\n"+
			"Effective APR  : %s",
		p.ID, p.ComboName, reason,
		longExit, spec.LongExch,
		shortExit, spec.ShortExch,
		p.TotalFundingReceivedUSD, p.TotalEntryFeesUSD, exitFees, realized,
		formatHumanDuration(holdDur), p.ExpectedAPRPct, effStr,
	)
}

// formatFundingEventMessage builds the per-crystallization notification.
// totalFundingAfter is the running total AFTER this event has been added.
func formatFundingEventMessage(p *ArbPosition, exchange string, intervalHours int,
	rate, amountUSD, totalFundingAfter, notionalUSD float64, holdDur time.Duration) string {
	holdHours := holdDur.Hours()
	effAPR, effOK := effectiveAPRPct(totalFundingAfter, notionalUSD, holdHours)
	effStr := "N/A"
	if effOK {
		effStr = fmt.Sprintf("%.2f%%", effAPR)
	}
	icon := "\U0001F4B0" // 💰
	flow := "received"
	if amountUSD < 0 {
		icon = "\U0001F4E4" // 📤
		flow = "paid"
	}
	return fmt.Sprintf(
		"%s Funding event — Position #%d %s\n"+
			"Exchange : %s (interval %dh)\n"+
			"Rate     : %.4f%% per period\n"+
			"Amount   : $%.2f (%s)\n"+
			"─────────────────\n"+
			"Total funding received this position : $%.2f\n"+
			"Hold elapsed                          : %s\n"+
			"Effective APR (running)               : %s",
		icon, p.ID, p.ComboName,
		exchange, intervalHours,
		rate*100,
		amountUSD, flow,
		totalFundingAfter,
		formatHumanDuration(holdDur),
		effStr,
	)
}
