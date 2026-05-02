package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Monitor — daemon loop tasked with health checks, tiered margin alerts and
// (T-091) partial-close countdowns.
//
// Tick: every 30s. For each holding position:
//   1. Pull current position, funding, last-payment from each exchange (3 legs
//      for Scenario B, 2 for Scenario C).
//   2. Compute margin %, current spread APR, net P&L.
//   3. Persist a health snapshot row.
//   4. Detect funding crystallization → record payment row.
//   5. Run tier-state-machine: GREEN → YELLOW → ORANGE → RED → HARD_STOP.
//      On RED: arm a 30-min countdown. On expiration → partial close (or full
//      close if max partials reached). On HARD_STOP: full close immediately.
//   6. Continue legacy Tier-1 checks (funding-flip, anomalous-funding, max-hold).
// =============================================================================

const (
	monitorTickInterval = 30 * time.Second

	// Legacy Tier-1 thresholds (still active).
	fundingFlipWindow    = 3    // last N consecutive payments
	anomalousFundingMult = 10.0 // current_rate > 10 * historical_mean
	maxHoldDuration      = 60 * 24 * time.Hour

	// Default margin-tier thresholds (env-overridable).
	defaultYellowPct   = 0.30
	defaultOrangePct   = 0.45
	defaultRedPct      = 0.60
	defaultHardstopPct = 0.75
	defaultRedCountdownMinutes = 30
)

// marginThresholds is built once per monitor (env-readable at startup).
type marginThresholds struct {
	Yellow   float64
	Orange   float64
	Red      float64
	HardStop float64
	// Recovery threshold: while in RED, if margin drops below this we cancel
	// the countdown and demote to ORANGE.
	RedRecover     float64 // 50% per task spec
	RedCountdown   time.Duration
}

func loadMarginThresholds() marginThresholds {
	return marginThresholds{
		Yellow:       envFloat("FUNDING_ARB_MARGIN_YELLOW_PCT", defaultYellowPct),
		Orange:       envFloat("FUNDING_ARB_MARGIN_ORANGE_PCT", defaultOrangePct),
		Red:          envFloat("FUNDING_ARB_MARGIN_RED_PCT", defaultRedPct),
		HardStop:     envFloat("FUNDING_ARB_MARGIN_HARDSTOP_PCT", defaultHardstopPct),
		RedRecover:   envFloat("FUNDING_ARB_MARGIN_RED_RECOVER_PCT", 0.50),
		RedCountdown: time.Duration(envInt("FUNDING_ARB_RED_COUNTDOWN_MIN", defaultRedCountdownMinutes)) * time.Minute,
	}
}

func envFloat(key string, def float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return def
	}
	return f
}

func envInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

// marginState is the per-position tier-state-machine record. Lives in memory;
// recreated on monitor restart (acceptable: countdowns reset, but next tick
// will re-detect RED if margin is still elevated).
type marginState struct {
	tier              MarginTier
	enteredAt         time.Time
	countdownDeadline time.Time // for RED tier
	lastAlertSent     time.Time
	activeEventID     int64 // funding_arb_margin_events row id; 0 if none
}

// alertCooldown returns the per-tier cooldown between repeat alerts.
func alertCooldown(t MarginTier) time.Duration {
	switch t {
	case TierYellow:
		return 5 * time.Minute
	case TierOrange:
		return 2 * time.Minute
	case TierRed:
		return 30 * time.Second
	case TierHardStop:
		return 0 // always alert
	}
	return 24 * time.Hour
}

// runMonitor is the long-running monitor entry point. Returns when ctx is done.
func runMonitor(ctx context.Context, d *deps) {
	// Cache previous funding-payment timestamps per (positionID, exchange) so we
	// can detect crystallization without re-querying our DB on every tick.
	var mu sync.Mutex
	lastPayTs := map[string]time.Time{}

	// Per-position tier state, keyed by position ID. T-100: hydrated from
	// funding_arb_tier_state on startup so RED countdowns and active alerts
	// survive monitor restart.
	tierStates := map[int64]*marginState{}
	thresholds := loadMarginThresholds()
	if rows, err := d.store.LoadActiveTierStates(ctx); err != nil {
		d.log.Error("monitor: tier-state hydrate failed (continuing with empty state)",
			zap.Error(err))
	} else {
		for _, r := range rows {
			tierStates[r.PositionID] = &marginState{
				tier:              r.Tier,
				enteredAt:         r.EnteredAt,
				countdownDeadline: r.CountdownDeadline,
				lastAlertSent:     r.LastAlertSent,
				activeEventID:     r.ActiveEventID,
			}
		}
		if len(rows) > 0 {
			d.log.Info("monitor: tier-state hydrated", zap.Int("rows", len(rows)))
		}
	}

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
				mu.Lock()
				st := tierStates[p.ID]
				if st == nil {
					st = &marginState{tier: TierGreen}
					tierStates[p.ID] = st
				}
				mu.Unlock()
				monitorOne(ctx, d, p, &mu, lastPayTs, st, thresholds)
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

// monitorOne runs the per-position health logic, including the tiered
// margin state machine and the legacy Tier-1 close triggers.
func monitorOne(ctx context.Context, d *deps, p ArbPosition,
	mu *sync.Mutex, lastPayTs map[string]time.Time,
	st *marginState, th marginThresholds) {
	spec, err := resolveCombo(p.ComboName)
	if err != nil {
		d.log.Warn("monitor: unknown combo, skipping", zap.String("combo", p.ComboName))
		return
	}

	// Pull state in parallel. Two combos: 2-leg → 6 fetches; 3-leg → 7 fetches.
	var (
		longPos, shortPos, hedgePos *PositionInfo
		longFunding, shortFunding   *FundingInfo
		longPay, shortPay           *FundingPayment
		errs                        []error
		emu                         sync.Mutex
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
	if spec.HasHedge {
		wg.Add(1)
		go func() { defer wg.Done(); r, e := d.bitmex.GetPosition(ctx, spec.HedgeSymbol); hedgePos = r; if e != nil { addErr(fmt.Errorf("hedge pos: %w", e)) } }()
	}
	wg.Wait()

	if len(errs) > 0 {
		d.log.Warn("monitor: partial fetch errors", zap.Int64("position_id", p.ID), zap.Errors("errors", errs))
	}

	// Compute health metrics.
	longMarginPct := safeRatio(longPos)
	shortMarginPct := safeRatio(shortPos)
	hedgeMarginPct := 0.0
	if spec.HasHedge {
		hedgeMarginPct = safeRatio(hedgePos)
	}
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
		recordCrystallizationIfNew(ctx, d, p, spec, spec.LongExch, spec.LongSymbol, *longPay, p.LegLongSize, intervalHoursOf(longFunding), mu, lastPayTs)
	}
	if shortPay != nil && shortPay.Ts.After(time.Time{}) {
		recordCrystallizationIfNew(ctx, d, p, spec, spec.ShortExch, spec.ShortSymbol, *shortPay, p.LegShortSize, intervalHoursOf(shortFunding), mu, lastPayTs)
	}

	// Determine current worst-leg margin tier.
	// For SharedWallet combos (Scenario E), BitMEX legs are cross-margined within
	// a single XBt wallet — combine them into a wallet-level pct rather than
	// taking per-leg max. dYdX leg stays separate.
	var maxPct float64
	var worstLeg string
	if spec.SharedWallet && spec.HasHedge {
		// Both BitMEX legs report the same wallet equity in marginBalance — use
		// whichever leg responded.
		bitmexEquity := 0.0
		if shortPos != nil && shortPos.EquityUSD > 0 {
			bitmexEquity = shortPos.EquityUSD
		} else if hedgePos != nil && hedgePos.EquityUSD > 0 {
			bitmexEquity = hedgePos.EquityUSD
		}
		maxPct, worstLeg = worstMarginCrossWallet(longMarginPct, shortPos, hedgePos, bitmexEquity)
	} else {
		maxPct, worstLeg = worstMargin(longMarginPct, shortMarginPct, hedgeMarginPct, spec.HasHedge)
	}
	curTier := classifyTier(maxPct, th)

	// Tier state machine.
	tierAction := evolveTierState(ctx, d, &p, st, curTier, maxPct, worstLeg, th, longMarginPct, shortMarginPct, hedgeMarginPct, spec)

	// Persist health snapshot (always).
	flags := []string{}
	if curTier != TierGreen {
		flags = append(flags, "margin_"+string(curTier))
	}
	closeReason := ""

	// Legacy Tier-1: funding flip / anomalous funding / max-hold (only run if
	// margin is not already triggering a close — avoids double-close).
	if tierAction == tierActionNone {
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

	// Execute the tier-driven action (full close or partial close).
	switch tierAction {
	case tierActionFullClose:
		fresh, err := d.store.GetPosition(ctx, p.ID)
		if err != nil {
			d.log.Error("monitor: reload position failed", zap.Int64("id", p.ID), zap.Error(err))
			return
		}
		if err := closePosition(ctx, d, fresh, "margin_hard_stop"); err != nil {
			d.log.Error("monitor: hard-stop close failed", zap.Int64("id", p.ID), zap.Error(err))
		}
		return
	case tierActionPartialClose:
		fresh, err := d.store.GetPosition(ctx, p.ID)
		if err != nil {
			d.log.Error("monitor: reload position failed", zap.Int64("id", p.ID), zap.Error(err))
			return
		}
		if fresh.PartialCloseCount >= maxPartialClosesBeforeFull {
			if err := closePosition(ctx, d, fresh, "margin_red_full_close_after_max_partials"); err != nil {
				d.log.Error("monitor: full close after max partials failed", zap.Int64("id", p.ID), zap.Error(err))
			}
		} else {
			if err := partialClosePosition(ctx, d, fresh, partialCloseFraction, "margin_red_countdown_expired"); err != nil {
				d.log.Error("monitor: partial close failed", zap.Int64("id", p.ID), zap.Error(err))
			}
		}
		// After partial/full close, reset tier state.
		st.tier = TierGreen
		st.countdownDeadline = time.Time{}
		st.activeEventID = 0
		if err := d.store.DeleteTierState(ctx, p.ID); err != nil {
			d.log.Warn("monitor: DeleteTierState (post-partial) failed",
				zap.Int64("position_id", p.ID), zap.Error(err))
		}
		return
	}

	// Run legacy Tier-1 close last.
	if closeReason != "" {
		d.log.Warn("monitor: URGENT close triggered",
			zap.Int64("position_id", p.ID),
			zap.String("reason", closeReason),
			zap.Strings("flags", flags),
		)
		critical(d, fmt.Sprintf("URGENT CLOSE %s id=%d reason=%s flags=%v",
			p.ComboName, p.ID, closeReason, flags))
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

// persistTierState upserts the in-memory marginState into the
// funding_arb_tier_state table. Errors are logged, never returned, so a
// transient DB blip can't break the tier transition itself.
func persistTierState(ctx context.Context, d *deps, posID int64, st *marginState) {
	row := TierStateRow{
		PositionID:        posID,
		Tier:              st.tier,
		EnteredAt:         st.enteredAt,
		CountdownDeadline: st.countdownDeadline,
		LastAlertSent:     st.lastAlertSent,
		ActiveEventID:     st.activeEventID,
	}
	if err := d.store.UpsertTierState(ctx, row); err != nil {
		d.log.Warn("monitor: UpsertTierState failed",
			zap.Int64("position_id", posID), zap.Error(err))
	}
}

// =============================================================================
// Tier state machine
// =============================================================================

type tierAction int

const (
	tierActionNone         tierAction = 0
	tierActionPartialClose tierAction = 1
	tierActionFullClose    tierAction = 2
)

// classifyTier maps a margin pct to a tier using the configured thresholds.
func classifyTier(pct float64, th marginThresholds) MarginTier {
	switch {
	case pct >= th.HardStop:
		return TierHardStop
	case pct >= th.Red:
		return TierRed
	case pct >= th.Orange:
		return TierOrange
	case pct >= th.Yellow:
		return TierYellow
	}
	return TierGreen
}

// worstMargin returns the highest margin pct across legs and the leg name.
func worstMargin(long, short, hedge float64, hasHedge bool) (float64, string) {
	worst := long
	leg := "long"
	if short > worst {
		worst = short
		leg = "short"
	}
	if hasHedge && hedge > worst {
		worst = hedge
		leg = "hedge"
	}
	return worst, leg
}

// worstMarginCrossWallet computes the worst danger pct accounting for BitMEX
// cross-margin between the short and hedge legs (Scenario E). Both BitMEX
// positions sit in the same XBt wallet, so a single equity figure backs both
// maintenance-margin requirements. We compute the wallet-level pct as
// (combined MaintenanceMargin) / bitmexEquity — the fraction of wallet
// equity locked in maintenance margin across both legs.
//
// dYdX leg stays as a separate dimension (different exchange, different wallet).
//
// Returns (max(longPct, bitmexCombinedPct), worstLeg).
//   worstLeg ∈ {"long", "bitmex_combined"}.
func worstMarginCrossWallet(longPct float64, shortPos, hedgePos *PositionInfo, bitmexEquity float64) (float64, string) {
	combinedMaint := 0.0
	if shortPos != nil && shortPos.MaintenanceMargin > 0 {
		combinedMaint += shortPos.MaintenanceMargin
	}
	if hedgePos != nil && hedgePos.MaintenanceMargin > 0 {
		combinedMaint += hedgePos.MaintenanceMargin
	}
	bitmexPct := 0.0
	if bitmexEquity > 0 {
		bitmexPct = combinedMaint / bitmexEquity
	}
	if bitmexPct < 0 || bitmexPct != bitmexPct {
		bitmexPct = 0
	}
	if bitmexPct > longPct {
		return bitmexPct, "bitmex_combined"
	}
	return longPct, "long"
}

// evolveTierState advances the per-position state machine on this tick.
// Returns the action the caller should perform.
func evolveTierState(ctx context.Context, d *deps, p *ArbPosition, st *marginState,
	cur MarginTier, maxPct float64, worstLeg string, th marginThresholds,
	longPct, shortPct, hedgePct float64, spec *comboSpec) tierAction {

	now := time.Now()
	prev := st.tier

	// HARD_STOP: immediate full close.
	if cur == TierHardStop {
		if prev != TierHardStop {
			st.tier = TierHardStop
			st.enteredAt = now
			st.lastAlertSent = now
			id, _ := d.store.InsertMarginEvent(ctx, MarginEventRow{
				PositionID:        p.ID,
				Severity:          string(TierHardStop),
				AffectedLeg:       worstLeg,
				MarginPct:         maxPct,
				RecommendedAction: "immediate full close (no countdown)",
			})
			st.activeEventID = id
			persistTierState(ctx, d, p.ID, st)
			critical(d, formatHardStopMessage(p, spec, worstLeg, maxPct, longPct, shortPct, hedgePct))
		}
		return tierActionFullClose
	}

	// Tier transitions.
	if cur != prev {
		// Resolve previous active event when leaving a non-green tier.
		if st.activeEventID != 0 {
			_ = d.store.ResolveMarginEvent(ctx, st.activeEventID)
			st.activeEventID = 0
		}
		st.tier = cur
		st.enteredAt = now
		st.countdownDeadline = time.Time{}
		st.lastAlertSent = time.Time{}

		if cur == TierRed {
			st.countdownDeadline = now.Add(th.RedCountdown)
		}
		// Insert a margin event row for non-green transitions (alerts).
		if cur != TierGreen {
			rec := tierRecommendedAction(cur, spec, p)
			id, _ := d.store.InsertMarginEvent(ctx, MarginEventRow{
				PositionID:        p.ID,
				Severity:          string(cur),
				AffectedLeg:       worstLeg,
				MarginPct:         maxPct,
				RecommendedAction: rec,
			})
			st.activeEventID = id
			notifyTierTransition(d, p, spec, cur, worstLeg, maxPct, longPct, shortPct, hedgePct, st.countdownDeadline)
			st.lastAlertSent = now
			persistTierState(ctx, d, p.ID, st)
		} else {
			// Returned to GREEN: clear the persisted row.
			if err := d.store.DeleteTierState(ctx, p.ID); err != nil {
				d.log.Warn("monitor: DeleteTierState failed",
					zap.Int64("position_id", p.ID), zap.Error(err))
			}
		}
	} else if cur != TierGreen {
		// Same tier as before — re-alert on cooldown.
		cd := alertCooldown(cur)
		if cd > 0 && now.Sub(st.lastAlertSent) >= cd {
			notifyTierTransition(d, p, spec, cur, worstLeg, maxPct, longPct, shortPct, hedgePct, st.countdownDeadline)
			st.lastAlertSent = now
			persistTierState(ctx, d, p.ID, st)
		}
	}

	// RED tier countdown.
	if cur == TierRed && !st.countdownDeadline.IsZero() && now.After(st.countdownDeadline) {
		// Countdown expired. Recovery check: if margin is below Red but ABOVE
		// RedRecover, we just reset the countdown for a fresh window.
		if maxPct < th.RedRecover {
			// Should not happen — classifyTier would have demoted us — but guard.
			return tierActionNone
		}
		return tierActionPartialClose
	}

	return tierActionNone
}

// tierRecommendedAction returns the recommended-action string per tier.
func tierRecommendedAction(t MarginTier, spec *comboSpec, p *ArbPosition) string {
	switch t {
	case TierYellow:
		return "Stress on at least one leg. Consider transferring collateral. No urgency."
	case TierOrange:
		return "Transfer collateral to stressed leg within 15 min."
	case TierRed:
		return fmt.Sprintf("30-min countdown active. If margin doesn't drop below %.0f%%, partial close (50%%) of all legs.", 50.0)
	case TierHardStop:
		return "Hard stop: immediate full close, no countdown."
	}
	return ""
}

// notifyTierTransition sends the structured Telegram alert for the new tier.
func notifyTierTransition(d *deps, p *ArbPosition, spec *comboSpec,
	t MarginTier, worstLeg string, maxPct, longPct, shortPct, hedgePct float64,
	countdownDeadline time.Time) {
	switch t {
	case TierYellow:
		notify(d, formatTierMessage("\U0001F7E1", "YELLOW", p, spec, longPct, shortPct, hedgePct,
			"Stress on "+worstLeg+" leg. Consider transferring collateral if you expect further price move. No urgency yet."))
	case TierOrange:
		notify(d, formatTierMessage("\U0001F7E0", "ORANGE — URGENT", p, spec, longPct, shortPct, hedgePct,
			"ACTION: transfer collateral to the "+worstLeg+" leg within 15 min. If margin doesn't drop below 30%, system will move to RED and start partial-close countdown."))
	case TierRed:
		body := fmt.Sprintf("COUNTDOWN: partial close at %s UTC unless margin drops < %.0f%%.\n"+
			"Partial close = 50%% size reduction on ALL legs simultaneously.\n"+
			"Subsequent RED triggers will partial-close again (max %d times) then full close.",
			countdownDeadline.UTC().Format("15:04"), 50.0, maxPartialClosesBeforeFull)
		critical(d, formatTierMessage("\U0001F534", "RED", p, spec, longPct, shortPct, hedgePct, body))
	}
}

// formatTierMessage builds a structured Telegram message for a tier alert.
func formatTierMessage(icon, label string, p *ArbPosition, spec *comboSpec,
	longPct, shortPct, hedgePct float64, body string) string {
	hedgeLine := ""
	if spec.HasHedge {
		hedgeLine = fmt.Sprintf("Short %s %s : margin %.1f%%\n", spec.HedgeExch, spec.HedgeSymbol, hedgePct*100)
	}
	lev := p.Leverage
	if lev <= 0 {
		lev = 1
	}
	return fmt.Sprintf(
		"%s Margin %s — Position #%d %s (%d× lev)\n"+
			"─────────────────\n"+
			"Long  %s %s    : margin %.1f%%\n"+
			"Short %s %s : margin %.1f%%\n"+
			"%s"+
			"─────────────────\n"+
			"%s",
		icon, label, p.ID, p.ComboName, lev,
		spec.LongExch, spec.LongSymbol, longPct*100,
		spec.ShortExch, spec.ShortSymbol, shortPct*100,
		hedgeLine,
		body,
	)
}

// formatHardStopMessage is the ⚫ HARD STOP alert.
func formatHardStopMessage(p *ArbPosition, spec *comboSpec, worstLeg string,
	maxPct, longPct, shortPct, hedgePct float64) string {
	lev := p.Leverage
	if lev <= 0 {
		lev = 1
	}
	hedgeLine := ""
	if spec.HasHedge {
		hedgeLine = fmt.Sprintf("Short %s %s : margin %.1f%%\n", spec.HedgeExch, spec.HedgeSymbol, hedgePct*100)
	}
	return fmt.Sprintf(
		"⚫ HARD STOP — Position #%d %s (%d× lev) — closing immediately\n"+
			"─────────────────\n"+
			"Long  %s %s    : margin %.1f%%\n"+
			"Short %s %s : margin %.1f%%\n"+
			"%s"+
			"─────────────────\n"+
			"Margin breach %.0f%% on %s leg. No countdown.\n"+
			"Triggering full close on all legs.",
		p.ID, p.ComboName, lev,
		spec.LongExch, spec.LongSymbol, longPct*100,
		spec.ShortExch, spec.ShortSymbol, shortPct*100,
		hedgeLine,
		maxPct*100, worstLeg,
	)
}

// recordCrystallizationIfNew inserts a new funding_arb_funding_payments row
// only if pay.Ts strictly advanced past the last seen ts for this leg.
//
// T-092: also fetches both exchange balances and the live projected APR for
// the position's combo, then emits the enriched funding-event Telegram message
// with that snapshot embedded.
func recordCrystallizationIfNew(ctx context.Context, d *deps, p ArbPosition, spec *comboSpec, exch, legSymbol string, pay FundingPayment, legSize float64, intervalHours int, mu *sync.Mutex, cache map[string]time.Time) {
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

	// T-101: capture both legs' balance snapshots BEFORE persisting so the
	// Postgres row reflects the exact state at observation time. The same
	// values feed the enriched Telegram message below — no duplicate REST.
	dydxBal, dydxBalErr := d.dydx.GetAccountBalance(ctx)
	bmBal, bmBalErr := d.bitmex.GetAccountBalance(ctx)

	row := FundingPaymentRow{
		PositionID:   p.ID,
		Exchange:     exch,
		Ts:           pay.Ts,
		Rate:         pay.Rate,
		PositionSize: legSize,
		AmountUSD:    amount,
	}
	// Net-profit math: balance deltas at funding events. TotalEquityUSD captures
	// realized + unrealized P&L on the account at the snapshot — FreeUSD would
	// miss locked margin and skew running attribution.
	// Persist a true zero when the fetch SUCCEEDED but the wallet is empty;
	// nil-pointer is reserved for genuine fetch errors.
	if dydxBalErr == nil && dydxBal != nil {
		v := dydxBal.TotalEquityUSD
		row.DydxBalanceUSD = &v
	}
	if bmBalErr == nil && bmBal != nil {
		usd := bmBal.TotalEquityUSD
		row.BitmexBalanceUSD = &usd
		xbt := bmBal.BitmexXBTBalance
		row.BitmexXBTBalance = &xbt
		if bmBal.MarkPriceXBTUSD != 0 {
			mp := bmBal.MarkPriceXBTUSD
			row.MarkPriceXBTUSD = &mp
		}
	}

	_, inserted, err := d.store.InsertFundingPayment(ctx, row)
	if err != nil {
		d.log.Error("monitor: insert funding payment failed",
			zap.Int64("position_id", p.ID),
			zap.String("exchange", exch),
			zap.Error(err))
		return
	}
	// Always advance the in-memory cache past this ts so we don't re-attempt
	// the same row on every tick — duplicates are caught by ON CONFLICT.
	mu.Lock()
	cache[key] = pay.Ts
	mu.Unlock()
	if !inserted {
		// Defense-in-depth: UNIQUE caught a duplicate the in-memory cache
		// missed (e.g. after a restart, ts microsecond-truncation). Do NOT
		// update the running total or notify Telegram.
		d.log.Warn("monitor: duplicate funding payment skipped",
			zap.Int64("position_id", p.ID),
			zap.String("exchange", exch),
			zap.Time("ts", pay.Ts))
		return
	}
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

	// T-092: enrich with current balances + projected APR. Failures from the
	// pre-insert balance fetches above (dydxBalErr / bmBalErr) MUST NOT block
	// the notification — render an inline error and continue.
	//
	// T-125 (bug 2): capital_deployed is the SUM of real exchange equities at
	// observation time (not 2× or 3× notional × leverage, which double-counted
	// leverage). Both gross APR (denominator) and the printed "Capital deployed"
	// line MUST use this same value.
	capitalDeployedUSD := 0.0
	if dydxBalErr == nil && dydxBal != nil {
		capitalDeployedUSD += dydxBal.TotalEquityUSD
	}
	if bmBalErr == nil && bmBal != nil {
		capitalDeployedUSD += bmBal.TotalEquityUSD
	}

	gross, net, _, info, noData, _ := projectedAPR(ctx, d.store, &p, spec, capitalDeployedUSD)

	// T-125 (bug 3): standing XBTUSD hedger funding — separate P&L line, NOT
	// folded into the combined APR. Missing rows render no line.
	hedgerRate, hedgerIntervalH, _, hedgerOk := d.store.LatestBTCHedgerFunding(ctx)
	hedgerAPRPct := 0.0
	if hedgerOk {
		if hedgerIntervalH <= 0 {
			hedgerIntervalH = 8
		}
		hedgerAPRPct = hedgerRate * (24.0 / float64(hedgerIntervalH)) * 365.0 * 100
	}

	notify(d, formatEnrichedFundingMessage(
		&p, spec, exch, legSymbol, intervalHours,
		pay.Rate, amount, totalAfter, p.NotionalUSD, holdDur,
		dydxBal, bmBal, dydxBalErr, bmBalErr,
		gross, net, info, noData, time.Now(),
		capitalDeployedUSD,
		hedgerAPRPct, hedgerOk,
	))
}

// intervalHoursOf returns the funding interval for a leg, defaulting to 8h
// (the fallback used elsewhere in this file) when info is missing.
func intervalHoursOf(f *FundingInfo) int {
	if f == nil || f.IntervalHours <= 0 {
		return 8
	}
	return f.IntervalHours
}

// safeRatio returns the leg's "danger pct" — MaintenanceMargin / EquityUSD —
// with NaN/zero guards. The metric rises 0 → 1 as equity erodes toward the
// maintenance-margin floor (i.e. liquidation), and aligns with the existing
// marginThresholds (Yellow 0.30, Orange 0.45, Red 0.60, HardStop 0.75) being
// interpreted as "fraction of equity locked in maintenance margin".
//
// Historical note: this used to be MarginUsedUSD/MaintenanceMargin (initial
// margin / maintenance margin), which is mechanically ≈ IM/MM ≈ 1.67 on a
// healthy fresh open and instantly tripped HardStop — see Position #14.
func safeRatio(p *PositionInfo) float64 {
	if p == nil || p.EquityUSD <= 0 {
		return 0
	}
	v := p.MaintenanceMargin / p.EquityUSD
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
