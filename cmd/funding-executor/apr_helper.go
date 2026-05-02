package main

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// =============================================================================
// T-092 — projected-APR helper + enriched funding-event message formatter.
//
// projectedAPR reads the most recent funding_rates_live row for each leg of a
// position (the scout polls at 60s cadence) and computes the live expected APR
// at right-now's funding rates.
//
// Sign convention preserved from T-073:
//   Long  leg  (we acquired LONG  exposure): sign = -1 (we PAY     when rate>0)
//   Short leg  (we acquired SHORT exposure): sign = +1 (we RECEIVE when rate>0)
//   Hedge leg in Scenario B is XBTUSDT short on bitmex → sign = +1 too.
//
// Annualization: apr = rate * (24 / interval_hours) * 365.
// Capital used for the "APR on capital" metric:
//   2-leg: 2 * leg_notional   (matches the convention used in formatOpenMessage)
//   3-leg: 3 * leg_notional
// where leg_notional = position.NotionalUSD * leverage.
//
// Fee drag (matches T-087/T-091):
//   2-leg: 243 bps APR
//   3-leg: 365 bps APR
// =============================================================================

// Per-leg sign in our favor: positive contribution to gross APR.
//   long  leg: rate < 0 → in our favor (+1 * (-rate) > 0)  → "we receive"
//   short leg: rate > 0 → in our favor (+1 * rate    > 0)  → "we receive"
//   hedge leg: rate > 0 → in our favor (short XBTUSDT)

// scoutStaleThreshold defines when scout data is "stale" — older than 10 min
// at message-render time, we add a warning footer.
const scoutStaleThreshold = 10 * time.Minute

// twoLegFeeDragAPRPct  = 2.43% APR fee drag (243 bps).
// threeLegFeeDragAPRPct = 3.65% APR fee drag (365 bps).
const (
	twoLegFeeDragAPRPct   = 2.43
	threeLegFeeDragAPRPct = 3.65
)

// legAPRInfo is one leg's row in the projected-APR breakdown.
type legAPRInfo struct {
	Role          string  // "long" / "short" / "hedge"
	Exchange      string  // "dydx" / "bitmex"
	LegSymbol     string  // venue-specific symbol displayed in the message
	Sign          float64 // +1 or -1 for the funding cashflow in our favor
	Rate          float64 // raw per-period rate (from funding_rates_live)
	IntervalHours int
	APRPct        float64 // raw annualized rate * 100 (NOT signed)
	NotionalUSD   float64 // per-leg deployed notional
	PolledAt      time.Time
	HasData       bool // false if scout has no row yet for this (exchange, canonical_symbol)
}

// inOurFavor returns true if this leg's funding cashflow contributes positively
// to the combined gross APR. (Sign × rate > 0 ⇒ we receive funding.)
func (l legAPRInfo) inOurFavor() bool {
	return l.Sign*l.Rate > 0
}

// canonicalSymbolFor maps a (exchange, leg_symbol) pair to the canonical symbol
// stored by the funding-scout (analyzer/funding_research/universe.py).
//
// Only the venues + symbols actually used by funding-executor combos are
// mapped. Unrecognized pairs return ("", false).
func canonicalSymbolFor(exchange, legSymbol string) (string, bool) {
	switch exchange {
	case "dydx":
		switch legSymbol {
		case "ETH-USD":
			return "ETH", true
		case "BTC-USD":
			return "BTC", true
		}
	case "bitmex":
		switch legSymbol {
		case "ETHUSD":
			return "ETH", true
		case "XBTUSD":
			return "BTC", true
		case "ETHUSDT":
			return "ETH_USDT", true
		case "XBTUSDT":
			return "BTC_USDT", true
		}
	}
	return "", false
}

// projectedAPR computes the current expected APR for a position based on the
// latest funding-scout poll for each leg.
//
// capitalDeployedUSD is the denominator used for the gross/net "APR on capital"
// figure. When > 0, gross = sum(sign × annualized_rate × leg_notional) /
// capitalDeployedUSD × 100. When 0 or negative, falls back to the legacy
// notional-weighted blend (sum of notionals as denominator) — useful for unit
// tests that don't yet plumb live equity through.
//
// Returns:
//   gross  : sum over legs of (sign × annualized_rate × leg_notional) / capital, in %
//   net    : gross - fee_drag (% APR)
//   perLeg : map[role] -> annualized rate * 100 (raw, NOT signed)
//   info   : per-leg detail for the renderer (role, sign, in-our-favor flag, etc.)
//   noData : true when one or more legs lack a funding_rates_live row (caller
//            renders "N/A" gracefully but the gross/net are still partial sums)
func projectedAPR(ctx context.Context, store storeIface, p *ArbPosition, spec *comboSpec, capitalDeployedUSD float64) (
	gross, net float64,
	perLeg map[string]float64,
	info []legAPRInfo,
	noData bool,
	err error,
) {
	perLeg = map[string]float64{}

	// p.NotionalUSD is already the LEVERAGED position notional per T-101
	// (see lifecycle.go store comment). Do NOT multiply by leverage again —
	// that produced a ×leverage inflation in gross/net APR (T-127 fix).
	legNotional := p.NotionalUSD

	legs := []struct {
		role     string
		exch     string
		symbol   string
		sign     float64
		notional float64
	}{
		{"long", spec.LongExch, spec.LongSymbol, -1.0, legNotional},
		{"short", spec.ShortExch, spec.ShortSymbol, 1.0, legNotional},
	}
	if spec.HasHedge {
		legs = append(legs, struct {
			role     string
			exch     string
			symbol   string
			sign     float64
			notional float64
		}{"hedge", spec.HedgeExch, spec.HedgeSymbol, 1.0, legNotional})
	}

	// Denominator for gross APR. Prefer the live capitalDeployedUSD (= sum of
	// real exchange equities at observation time); fall back to sum-of-notionals
	// if the caller didn't (or couldn't) supply it.
	denom := capitalDeployedUSD
	if denom <= 0 {
		for _, l := range legs {
			denom += l.notional
		}
	}
	if denom <= 0 {
		return 0, 0, perLeg, nil, true, fmt.Errorf("projectedAPR: zero capital")
	}

	for _, l := range legs {
		canonical, mapOk := canonicalSymbolFor(l.exch, l.symbol)
		entry := legAPRInfo{
			Role:        l.role,
			Exchange:    l.exch,
			LegSymbol:   l.symbol,
			Sign:        l.sign,
			NotionalUSD: l.notional,
		}
		if !mapOk {
			noData = true
			info = append(info, entry)
			continue
		}
		rate, intervalH, polledAt, ok := store.LatestLiveFundingRow(ctx, l.exch, canonical)
		if !ok {
			noData = true
			info = append(info, entry)
			continue
		}
		if intervalH <= 0 {
			intervalH = 8
		}
		legAPR := rate * (24.0 / float64(intervalH)) * 365.0 // unitless decimal APR
		entry.Rate = rate
		entry.IntervalHours = intervalH
		entry.APRPct = legAPR * 100
		entry.PolledAt = polledAt
		entry.HasData = true
		perLeg[l.role] = legAPR * 100

		// Contribution to gross combined APR (signed, weighted by leg notional /
		// capital_deployed). With denom = sum-of-notionals this collapses to the
		// legacy 1/legCount weighting; with denom = real equity it gives the true
		// gross APR on dollars actually committed.
		gross += l.sign * legAPR * (l.notional / denom) * 100
		info = append(info, entry)
	}

	if spec.HasHedge {
		net = gross - threeLegFeeDragAPRPct
	} else {
		net = gross - twoLegFeeDragAPRPct
	}

	return gross, net, perLeg, info, noData, nil
}

// formatProjectionBlock renders the "Live projection" + "Current balances"
// section of the enriched funding-event message. Self-contained so it can be
// unit-tested in isolation.
//
// capitalDeployedUSD: actual dollars committed to this position (sum of
// exchange equities). When > 0 it's printed verbatim; otherwise we fall back
// to legCount × leg_notional (legacy display, useful for tests without live
// balances).
//
// hedgerFundingAPRPct + hedgerHasData: optional XBTUSD standing-hedge funding
// rate displayed under "Live projection" as a separate P&L line. NOT included
// in the Combined gross/net figures (the hedge has its own ledger).
func formatProjectionBlock(spec *comboSpec, p *ArbPosition,
	dydxBal, bmBal *AccountBalance,
	dydxBalErr, bmBalErr error,
	gross, net float64,
	info []legAPRInfo, noData bool, now time.Time,
	capitalDeployedUSD float64,
	hedgerFundingAPRPct float64, hedgerHasData bool) string {

	// Capital deployed for APR-on-capital projection.
	capital := capitalDeployedUSD
	capitalLabel := "Capital deployed"
	if capital <= 0 {
		// Fallback for callers without live balances.
		leverage := p.Leverage
		if leverage <= 0 {
			leverage = 1
		}
		legNotional := p.NotionalUSD * float64(leverage)
		legCount := 2
		if spec.HasHedge {
			legCount = 3
		}
		capital = float64(legCount) * legNotional
	}

	var b strings.Builder
	b.WriteString("─────────────────\n")
	b.WriteString("Current balances (snapshot)\n")
	if dydxBalErr != nil {
		fmt.Fprintf(&b, "  dYdX     : error fetching balance: %s\n", truncErr(dydxBalErr))
	} else if dydxBal != nil {
		fmt.Fprintf(&b, "  dYdX     : equity $%.2f, free $%.2f  (%s)\n",
			dydxBal.TotalEquityUSD, dydxBal.FreeUSD, dydxBal.Currency)
	}
	if bmBalErr != nil {
		fmt.Fprintf(&b, "  BitMEX   : error fetching balance: %s\n", truncErr(bmBalErr))
	} else if bmBal != nil {
		// Show the per-currency breakdown when both wallets have balance.
		if bmBal.BitmexBalanceXBtUSD > 0 && bmBal.BitmexBalanceUSDtUSD > 0 {
			fmt.Fprintf(&b, "  BitMEX   : equity $%.2f (XBt $%.2f + USDt $%.2f), free $%.2f\n",
				bmBal.TotalEquityUSD, bmBal.BitmexBalanceXBtUSD, bmBal.BitmexBalanceUSDtUSD, bmBal.FreeUSD)
		} else {
			fmt.Fprintf(&b, "  BitMEX   : equity $%.2f, free $%.2f  (%s)\n",
				bmBal.TotalEquityUSD, bmBal.FreeUSD, bmBal.Currency)
		}
	}

	b.WriteString("─────────────────\n")
	b.WriteString("Live projection (at current funding rates)\n")
	stalest := time.Time{}
	for _, l := range info {
		// e.g. "  dYdX  ETH-USD     funding : +1.234% APR (in our favor: yes)"
		if !l.HasData {
			fmt.Fprintf(&b, "  %s %s  funding : N/A (no scout data yet)\n",
				strings.ToUpper(l.Exchange[:1])+l.Exchange[1:], l.LegSymbol)
			continue
		}
		fav := "no"
		if l.inOurFavor() {
			fav = "yes"
		}
		fmt.Fprintf(&b, "  %s %s  funding : %+.3f%% APR (in our favor: %s)\n",
			strings.ToUpper(l.Exchange[:1])+l.Exchange[1:], l.LegSymbol, l.APRPct, fav)
		if !l.PolledAt.IsZero() && (stalest.IsZero() || l.PolledAt.Before(stalest)) {
			stalest = l.PolledAt
		}
	}
	// T-125 (bug 3): standing XBTUSD hedger line — separate P&L, NOT folded
	// into the Combined gross/net.
	if hedgerHasData {
		fmt.Fprintf(&b, "  BTC hedger XBTUSD funding : %+.3f%% APR (standing hedge — separate P&L)\n",
			hedgerFundingAPRPct)
	}

	b.WriteString("  ─────\n")
	if noData {
		// Count legs with data.
		got, want := 0, len(info)
		for _, l := range info {
			if l.HasData {
				got++
			}
		}
		fmt.Fprintf(&b, "  Combined: incomplete data (only %d/%d legs polled)\n", got, want)
	} else {
		feeKind := "2-leg"
		if spec.HasHedge {
			feeKind = "3-leg"
		}
		fmt.Fprintf(&b, "  Combined gross APR on capital : %.2f%%\n", gross)
		fmt.Fprintf(&b, "  Combined net APR on capital   : %.2f%% (after %s fee drag)\n", net, feeKind)
	}
	fmt.Fprintf(&b, "  %s : $%.2f\n", capitalLabel, capital)

	// Stale-data footer.
	if !stalest.IsZero() {
		age := now.Sub(stalest)
		if age > scoutStaleThreshold {
			fmt.Fprintf(&b, "⚠ scout data stale (%d min) — projection may be outdated\n", int(age.Minutes()))
		}
	}

	return b.String()
}

// formatEnrichedFundingMessage builds the full T-092 funding-event Telegram
// message: original cumulative block + balances + live projection.
//
// capitalDeployedUSD = dydxBal.TotalEquityUSD + bmBal.TotalEquityUSD at the
// observation time (the actual dollars at risk). hedgerFundingAPRPct +
// hedgerHasData carry the optional XBTUSD standing-hedge funding rate.
func formatEnrichedFundingMessage(p *ArbPosition, spec *comboSpec,
	exchange, legSymbol string, intervalHours int,
	rate, amountUSD, totalFundingAfter, notionalUSD float64, holdDur time.Duration,
	dydxBal, bmBal *AccountBalance,
	dydxBalErr, bmBalErr error,
	gross, net float64,
	info []legAPRInfo, noData bool, now time.Time,
	capitalDeployedUSD float64,
	hedgerFundingAPRPct float64, hedgerHasData bool,
) string {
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
	leverage := p.Leverage
	if leverage <= 0 {
		leverage = 1
	}

	header := fmt.Sprintf(
		"%s Funding event — Position #%d %s (%d× lev)\n"+
			"Exchange : %s (%s, interval %dh)\n"+
			"Rate     : %+.4f%% per period\n"+
			"Amount   : $%+.2f (%s)\n"+
			"─────────────────\n"+
			"Cumulative for this position\n"+
			"  Total funding received : $%.2f\n"+
			"  Hold elapsed           : %s\n"+
			"  Effective APR (running): %s\n",
		icon, p.ID, p.ComboName, leverage,
		exchange, legSymbol, intervalHours,
		rate*100,
		amountUSD, flow,
		totalFundingAfter,
		formatHumanDuration(holdDur),
		effStr,
	)
	body := formatProjectionBlock(spec, p, dydxBal, bmBal, dydxBalErr, bmBalErr,
		gross, net, info, noData, now,
		capitalDeployedUSD, hedgerFundingAPRPct, hedgerHasData)
	return header + body
}
