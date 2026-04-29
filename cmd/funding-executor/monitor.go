package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Monitor — daemon loop tasked with health checks and Tier-1 URGENT closes.
//
// Tick: every 30s. For each holding position:
//   1. Pull current position, funding, last-payment from each exchange.
//   2. Compute margin %, current spread APR, net P&L.
//   3. Persist a health snapshot row.
//   4. Detect funding crystallization → record payment row.
//   5. Check Tier-1 conditions; trigger close on first match.
// =============================================================================

const (
	monitorTickInterval = 30 * time.Second

	// Tier-1 thresholds.
	marginBreachPct      = 0.80 // margin_used / maintenance_margin
	fundingFlipWindow    = 3    // last N consecutive payments
	anomalousFundingMult = 10.0 // current_rate > 10 * historical_mean
	maxHoldDuration      = 60 * 24 * time.Hour
)

// runMonitor is the long-running monitor entry point. Returns when ctx is done.
func runMonitor(ctx context.Context, d *deps) {
	// Cache previous funding-payment timestamps per (positionID, exchange) so we
	// can detect crystallization without re-querying our DB on every tick.
	var mu sync.Mutex
	lastPayTs := map[string]time.Time{}

	tick := time.NewTicker(monitorTickInterval)
	defer tick.Stop()

	doTick := func() {
		positions, err := d.store.ListHoldingPositions(ctx)
		if err != nil {
			d.log.Error("monitor: list holding failed", zap.Error(err))
			return
		}
		var wg sync.WaitGroup
		for i := range positions {
			p := positions[i]
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() {
					if r := recover(); r != nil {
						d.log.Error("monitor: panic in monitorOne",
							zap.Int64("position_id", p.ID), zap.Any("panic", r))
					}
				}()
				monitorOne(ctx, d, p, &mu, lastPayTs)
			}()
		}
		wg.Wait()
	}

	// Run one tick immediately so tests can drive the loop with a single iteration.
	doTick()

	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			doTick()
		}
	}
}

// monitorOne runs the per-position health/Tier-1 logic.
func monitorOne(ctx context.Context, d *deps, p ArbPosition, mu *sync.Mutex, lastPayTs map[string]time.Time) {
	spec, err := resolveCombo(p.ComboName)
	if err != nil {
		d.log.Warn("monitor: unknown combo, skipping", zap.String("combo", p.ComboName))
		return
	}

	// Pull state in parallel — six fetches, with bounded concurrency via fixed goroutines.
	var (
		longPos, shortPos       *PositionInfo
		longFunding, shortFunding *FundingInfo
		longPay, shortPay       *FundingPayment
		errs                    []error
		emu                     sync.Mutex
	)
	addErr := func(e error) { emu.Lock(); errs = append(errs, e); emu.Unlock() }
	var wg sync.WaitGroup
	wg.Add(6)
	go func() { defer wg.Done(); r, e := d.dydx.GetPosition(ctx, spec.LongSymbol); longPos = r; if e != nil { addErr(fmt.Errorf("long pos: %w", e)) } }()
	go func() { defer wg.Done(); r, e := d.bitmex.GetPosition(ctx, spec.ShortSymbol); shortPos = r; if e != nil { addErr(fmt.Errorf("short pos: %w", e)) } }()
	go func() { defer wg.Done(); r, e := d.dydx.GetCurrentFunding(ctx, spec.LongSymbol); longFunding = r; if e != nil { addErr(fmt.Errorf("long fund: %w", e)) } }()
	go func() { defer wg.Done(); r, e := d.bitmex.GetCurrentFunding(ctx, spec.ShortSymbol); shortFunding = r; if e != nil { addErr(fmt.Errorf("short fund: %w", e)) } }()
	go func() { defer wg.Done(); r, e := d.dydx.GetLastFundingPayment(ctx, spec.LongSymbol); longPay = r; if e != nil { addErr(fmt.Errorf("long pay: %w", e)) } }()
	go func() { defer wg.Done(); r, e := d.bitmex.GetLastFundingPayment(ctx, spec.ShortSymbol); shortPay = r; if e != nil { addErr(fmt.Errorf("short pay: %w", e)) } }()
	wg.Wait()

	if len(errs) > 0 {
		d.log.Warn("monitor: partial fetch errors", zap.Int64("position_id", p.ID), zap.Errors("errors", errs))
	}

	// Compute health metrics.
	longMarginPct := safeRatio(longPos)
	shortMarginPct := safeRatio(shortPos)
	var spreadAPR float64
	if longFunding != nil && shortFunding != nil {
		intervalH := longFunding.IntervalHours
		if shortFunding.IntervalHours > intervalH {
			intervalH = shortFunding.IntervalHours
		}
		if intervalH <= 0 {
			intervalH = 8
		}
		spreadAPR = annualize(-longFunding.Rate+shortFunding.Rate, intervalH) * 100
	}
	netPnL := p.TotalFundingReceivedUSD - p.TotalEntryFeesUSD - p.TotalExitFeesUSD

	// Detect funding crystallizations & record payments.
	if longPay != nil && longPay.Ts.After(time.Time{}) {
		recordCrystallizationIfNew(ctx, d, p, spec.LongExch, *longPay, p.LegLongSize, intervalHoursOf(longFunding), mu, lastPayTs)
	}
	if shortPay != nil && shortPay.Ts.After(time.Time{}) {
		// On the short leg, when the rate is positive shorts RECEIVE → amount positive for us.
		recordCrystallizationIfNew(ctx, d, p, spec.ShortExch, *shortPay, p.LegShortSize, intervalHoursOf(shortFunding), mu, lastPayTs)
	}

	// Tier-1 URGENT close checks. First match wins.
	flags := []string{}
	closeReason := ""

	if longMarginPct > marginBreachPct {
		flags = append(flags, "margin_long_high")
		if closeReason == "" {
			closeReason = "margin_breach_long"
		}
	}
	if shortMarginPct > marginBreachPct {
		flags = append(flags, "margin_short_high")
		if closeReason == "" {
			closeReason = "margin_breach_short"
		}
	}
	if closeReason == "" {
		// Funding flip on short: last 3 rates ≤ 0.
		recent, err := d.store.RecentShortFundingRates(ctx, p.ID, spec.ShortExch, fundingFlipWindow)
		if err == nil && len(recent) >= fundingFlipWindow {
			allFlip := true
			for _, r := range recent {
				if r > 0 {
					allFlip = false
					break
				}
			}
			if allFlip {
				flags = append(flags, "funding_flip_short")
				closeReason = "funding_flip_short"
			}
		}
	}
	if closeReason == "" && longFunding != nil {
		mean, err := d.store.HistoricalFundingMean(ctx, spec.LongExch, spec.Symbol)
		if err != nil {
			d.log.Warn("monitor: hist mean fetch failed (skipping anomalous check)", zap.Error(err))
		} else if mean > 0 && absVal(longFunding.Rate) > anomalousFundingMult*mean {
			flags = append(flags, "anomalous_funding_"+spec.LongExch)
			closeReason = "anomalous_funding_" + spec.LongExch
		}
	}
	if closeReason == "" && shortFunding != nil {
		mean, err := d.store.HistoricalFundingMean(ctx, spec.ShortExch, spec.Symbol)
		if err != nil {
			d.log.Warn("monitor: hist mean fetch failed (skipping anomalous check)", zap.Error(err))
		} else if mean > 0 && absVal(shortFunding.Rate) > anomalousFundingMult*mean {
			flags = append(flags, "anomalous_funding_"+spec.ShortExch)
			closeReason = "anomalous_funding_" + spec.ShortExch
		}
	}
	if closeReason == "" && !p.OpenedAt.IsZero() && time.Since(p.OpenedAt) > maxHoldDuration {
		flags = append(flags, "max_hold_reached")
		closeReason = "max_hold_reached"
	}

	flagsJSON, _ := json.Marshal(flags)
	snap := HealthSnapshot{
		PositionID:     p.ID,
		LongMarginPct:  longMarginPct,
		ShortMarginPct: shortMarginPct,
		LongFunding:    fundingRate(longFunding),
		ShortFunding:   fundingRate(shortFunding),
		SpreadAPRPct:   spreadAPR,
		NetPnLUSD:      netPnL,
		AlertFlagsJSON: string(flagsJSON),
	}
	if err := d.store.InsertHealthSnapshot(ctx, snap); err != nil {
		d.log.Error("monitor: insert health snapshot failed", zap.Int64("id", p.ID), zap.Error(err))
	}

	if closeReason != "" {
		d.log.Warn("monitor: URGENT close triggered",
			zap.Int64("position_id", p.ID),
			zap.String("reason", closeReason),
			zap.Strings("flags", flags),
		)
		critical(d, fmt.Sprintf("URGENT CLOSE %s id=%d reason=%s flags=%v",
			p.ComboName, p.ID, closeReason, flags))
		// Reload the position to capture any totals updated by recordCrystallizationIfNew.
		fresh, err := d.store.GetPosition(ctx, p.ID)
		if err != nil {
			d.log.Error("monitor: reload position failed", zap.Int64("id", p.ID), zap.Error(err))
			return
		}
		if err := closePosition(ctx, d, fresh, closeReason); err != nil {
			d.log.Error("monitor: close failed", zap.Int64("id", p.ID), zap.Error(err))
		}
	}
}

// recordCrystallizationIfNew inserts a new funding_arb_funding_payments row
// only if pay.Ts strictly advanced past the last seen ts for this leg.
func recordCrystallizationIfNew(ctx context.Context, d *deps, p ArbPosition, exch string, pay FundingPayment, legSize float64, intervalHours int, mu *sync.Mutex, cache map[string]time.Time) {
	key := fmt.Sprintf("%d:%s", p.ID, exch)

	mu.Lock()
	prev, hasCache := cache[key]
	mu.Unlock()
	if !hasCache {
		// On first observation, seed the cache from the DB rather than recording
		// a duplicate of the last persisted payment.
		dbTs, err := d.store.LastFundingPaymentTs(ctx, p.ID, exch)
		if err != nil {
			d.log.Warn("monitor: last payment ts fetch failed", zap.Error(err))
			dbTs = time.Time{}
		}
		mu.Lock()
		cache[key] = dbTs
		mu.Unlock()
		prev = dbTs
	}
	if !pay.Ts.After(prev) {
		return
	}

	// Sign: positive when we receive, negative when we pay.
	// Long leg pays funding when rate>0 (sign flipped: -rate).
	// Short leg receives funding when rate>0 (sign flipped: +rate).
	var sign float64
	switch exch {
	case "dydx":
		sign = -1.0
	default:
		sign = 1.0
	}
	// We use the per-leg base size; notional = size * mark, but we approximate
	// with the entry price embedded in p.LegLong/ShortEntryPrice.
	var notional float64
	if exch == "dydx" {
		notional = legSize * p.LegLongEntryPrice
	} else {
		notional = legSize * p.LegShortEntryPrice
	}
	amount := sign * pay.Rate * notional

	row := FundingPaymentRow{
		PositionID:   p.ID,
		Exchange:     exch,
		Ts:           pay.Ts,
		Rate:         pay.Rate,
		PositionSize: legSize,
		AmountUSD:    amount,
	}
	if err := d.store.InsertFundingPayment(ctx, row); err != nil {
		d.log.Error("monitor: insert funding payment failed",
			zap.Int64("position_id", p.ID),
			zap.String("exchange", exch),
			zap.Error(err))
		return
	}
	mu.Lock()
	cache[key] = pay.Ts
	mu.Unlock()
	d.log.Info("funding crystallization recorded",
		zap.Int64("position_id", p.ID),
		zap.String("exchange", exch),
		zap.Float64("rate", pay.Rate),
		zap.Float64("amount_usd", amount),
	)

	// Telegram notify with running totals. We compute the post-event running total
	// locally rather than re-querying the DB — the InsertFundingPayment SQL added
	// `amount` to total_funding_received_usd atomically.
	totalAfter := p.TotalFundingReceivedUSD + amount
	holdDur := time.Duration(0)
	if !p.OpenedAt.IsZero() {
		holdDur = time.Since(p.OpenedAt)
	}
	notify(d, formatFundingEventMessage(&p, exch, intervalHours, pay.Rate, amount, totalAfter, p.NotionalUSD, holdDur))
}

// intervalHoursOf returns the funding interval for a leg, defaulting to 8h
// (the fallback used elsewhere in this file) when info is missing.
func intervalHoursOf(f *FundingInfo) int {
	if f == nil || f.IntervalHours <= 0 {
		return 8
	}
	return f.IntervalHours
}

// safeRatio returns posMargin / maintMargin with NaN/zero guards.
func safeRatio(p *PositionInfo) float64 {
	if p == nil || p.MaintenanceMargin <= 0 {
		return 0
	}
	v := p.MarginUsedUSD / p.MaintenanceMargin
	if v < 0 || v != v {
		return 0
	}
	return v
}

func fundingRate(f *FundingInfo) float64 {
	if f == nil {
		return 0
	}
	return f.Rate
}

func absVal(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}
