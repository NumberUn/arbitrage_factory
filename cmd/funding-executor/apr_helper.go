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

// formatProjectionBlock renders the "Capital" + "Live projection" section of
// the enriched funding-event message. Self-contained so it can be unit-tested
// in isolation.
//
// capitalDeployedUSD: actual dollars committed to this position (sum of
// exchange equities). When > 0 it's printed verbatim; otherwise we fall back
// to legCount × leg_notional (legacy display, useful for tests without live
// balances).
//
// hedgerFundingAPRPct + hedgerHasData: optional XBTUSD standing-hedge funding
// rate displayed under "Live projection" as a separate P&L line. NOT included
// in the Combined gross/net figures (the hedge has its own ledger).
//
// T-132 (bug 4): Capital section is restructured into per-exchange components
// followed by the Total deployed line, all grouped together. The "free"
// columns are dropped (they were leverage-multiplied buying-power values for
// BitMEX — see bug 5 — and inconsistent with dYdX's free-collateral column).
//
// T-132 (bug 3): adds an "All-in APR (incl. hedger drag)" pair of lines below
// Combined gross/net when a standing XBTUSD hedger is present. Hedger drag
// is the hedger's funding APR scaled by hedger_notional / capital_deployed
// (sign preserved — negative XBTUSD funding for shorts is a drag).
func formatProjectionBlock(spec *comboSpec, p *ArbPosition,
	dydxBal, bmBal *AccountBalance,
	dydxBalErr, bmBalErr error,
	gross, net float64,
	info []legAPRInfo, noData bool, now time.Time,
	capitalDeployedUSD float64,
	hedgerFundingAPRPct float64, hedgerHasData bool) string {

	// Capital deployed for APR-on-capital projection.
	capital := capitalDeployedUSD
	capitalLabel := "Total deployed"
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
	// T-132 (bug 4): per-exchange capital components followed by Total deployed.
	b.WriteString("Capital (snapshot)\n")
	if dydxBalErr != nil {
		fmt.Fprintf(&b, "  dYdX                : error fetching balance: %s\n", truncErr(dydxBalErr))
	} else if dydxBal != nil {
		fmt.Fprintf(&b, "  dYdX                : $%.2f (%s)\n",
			dydxBal.TotalEquityUSD, dydxBal.Currency)
	}
	if bmBalErr != nil {
		fmt.Fprintf(&b, "  BitMEX              : error fetching balance: %s\n", truncErr(bmBalErr))
	} else if bmBal != nil {
		// Show only the present sub-wallets — many accounts run all-USDt or
		// all-XBt and a $0.00 line would just be noise.
		if bmBal.BitmexBalanceUSDtUSD > 0 {
			fmt.Fprintf(&b, "  BitMEX USDt         : $%.2f\n", bmBal.BitmexBalanceUSDtUSD)
		}
		if bmBal.BitmexBalanceXBtUSD > 0 {
			fmt.Fprintf(&b, "  BitMEX XBt          : $%.2f  (also collateralizes XBTUSD hedger)\n",
				bmBal.BitmexBalanceXBtUSD)
		}
		// Edge case: TotalEquity > 0 but neither sub-wallet field is populated
		// (e.g. tests using a single-wallet AccountBalance fixture). Fall back
		// to a single BitMEX line so we never silently omit the venue.
		if bmBal.BitmexBalanceUSDtUSD == 0 && bmBal.BitmexBalanceXBtUSD == 0 && bmBal.TotalEquityUSD > 0 {
			fmt.Fprintf(&b, "  BitMEX              : $%.2f (%s)\n",
				bmBal.TotalEquityUSD, bmBal.Currency)
		}
	}
	b.WriteString("  ─────\n")
	fmt.Fprintf(&b, "  %-19s : $%.2f\n", capitalLabel, capital)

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

		// T-132 (bug 3): "All-in" APR including the standing XBTUSD hedger drag.
		// Hedger drag (in APR-on-capital units) =
		//   hedger_funding_apr_pct × hedger_notional_usd / capital_deployed_usd
		// where hedger_notional_usd = bmBal.BitmexBalanceXBtUSD (the XBt wallet
		// equity, which is what the standing hedger sizes itself to). Sign is
		// preserved: when XBTUSD funding is negative the short hedger PAYS,
		// which is a drag on the all-in figure.
		if hedgerHasData && bmBal != nil && bmBal.BitmexBalanceXBtUSD > 0 && capital > 0 {
			hedgerNotional := bmBal.BitmexBalanceXBtUSD
			hedgerDragAPR := hedgerFundingAPRPct * hedgerNotional / capital
			fmt.Fprintf(&b, "  Hedger drag (XBTUSD on $%.0f hedger)  : %+.2f%% APR (drag on $%.0f total capital)\n",
				hedgerNotional, hedgerDragAPR, capital)
			fmt.Fprintf(&b, "  All-in APR (gross incl. hedger)      : %.2f%% APR\n",
				gross+hedgerDragAPR)
			fmt.Fprintf(&b, "  All-in APR (net  incl. hedger + fees): %.2f%% APR\n",
				net+hedgerDragAPR)
		}
	}

	// Stale-data footer.
	if !stalest.IsZero() {
		age := now.Sub(stalest)
		if age > scoutStaleThreshold {
			fmt.Fprintf(&b, "⚠ scout data stale (%d min) — projection may be outdated\n", int(age.Minutes()))
		}
	}

	return b.String()
}

// T-137: formatOpenPositionsBlock renders the "Open positions (legs)" section
// inserted between the cumulative-funding block and the Capital snapshot. The
// goal is to make every funding-event Telegram message self-contained — the
// reader sees exactly which legs are accruing the funding without having to
// cross-reference the original open notification.
//
// Format conventions:
//   - Role prefix is right-padded so "Long  " / "Short " / "Hedge " line up.
//   - Exchange is title-cased (dydx → dYdX, bitmex → BitMEX, etc.) and padded
//     to 6 chars; symbol is padded to 7 chars.
//   - Sizes: 4 decimals + canonical asset symbol from spec (e.g. "0.0780 ETH").
//     XBTUSD inverse hedge sizes are denominated in contracts, expressed as a
//     negative integer with the literal "contracts" unit (we're always short
//     the hedge).
//   - Entry prices: 2 decimals when ≥ $1, 4 decimals when < $1 (handles SEI-
//     style sub-dollar instruments without losing precision).
//
// If spec.HasHedge is true but p.LegHedgeSize == 0 (the hedge leg never opened
// or was already fully closed), the hedge line is silently omitted — printing
// "0.0000 BTC @ $0.00 entry" would just be misleading noise.
func formatOpenPositionsBlock(spec *comboSpec, p *ArbPosition) string {
	var b strings.Builder
	b.WriteString("─────────────────\n")
	b.WriteString("Open positions (legs)\n")
	b.WriteString(formatLegLine("Long ", spec.LongExch, spec.LongSymbol, spec.Symbol,
		p.LegLongSize, p.LegLongEntryPrice))
	b.WriteString(formatLegLine("Short", spec.ShortExch, spec.ShortSymbol, spec.Symbol,
		p.LegShortSize, p.LegShortEntryPrice))
	if spec.HasHedge && p.LegHedgeSize != 0 {
		b.WriteString(formatLegLine("Hedge", spec.HedgeExch, spec.HedgeSymbol, spec.HedgeName,
			p.LegHedgeSize, p.LegHedgeEntryPrice))
	}
	return b.String()
}

// formatLegLine renders a single leg row of the Open-positions block.
// role is the 5-char column ("Long ", "Short", "Hedge"); the function adds a
// trailing space to align with the other roles.
func formatLegLine(role, exchange, legSymbol, baseAsset string,
	size, entryPrice float64) string {
	exchDisplay := titleCaseExchange(exchange)
	sizeStr := formatLegSize(legSymbol, baseAsset, size)
	priceStr := formatLegEntryPrice(entryPrice)
	return fmt.Sprintf("  %s %-6s %-7s : %s @ %s entry\n",
		role, exchDisplay, legSymbol, sizeStr, priceStr)
}

// titleCaseExchange maps lowercase venue names to the casing used everywhere
// else in the funding-event Telegram message ("dydx" → "dYdX",
// "bitmex" → "BitMEX", "hyperliquid" → "Hyperliquid", "bingx" → "BingX").
// Unknown venues fall back to first-letter uppercase, matching the existing
// formatProjectionBlock behaviour.
func titleCaseExchange(exchange string) string {
	switch exchange {
	case "dydx":
		return "dYdX"
	case "bitmex":
		return "BitMEX"
	case "hyperliquid":
		return "Hyperliquid"
	case "bingx":
		return "BingX"
	}
	if exchange == "" {
		return ""
	}
	return strings.ToUpper(exchange[:1]) + exchange[1:]
}

// formatLegSize renders a size with the appropriate unit. BitMEX XBTUSD is an
// inverse contract whose size is denominated in contracts — we always run it
// as a short hedge so we render "-N contracts". Every other leg is base-asset
// denominated and gets 4-decimal precision plus the canonical asset symbol.
func formatLegSize(legSymbol, baseAsset string, size float64) string {
	if legSymbol == "XBTUSD" {
		// Inverse contract: integer contracts, sign reflects short direction.
		return fmt.Sprintf("-%.0f contracts", size)
	}
	return fmt.Sprintf("%.4f %s", size, baseAsset)
}

// formatLegEntryPrice picks a precision based on price magnitude: 2 decimals
// for ≥ $1 (e.g. $2305.30), 4 decimals for < $1 (e.g. $0.4300 — keeps SEI-
// style sub-dollar prices readable).
func formatLegEntryPrice(price float64) string {
	if price >= 1.0 {
		return fmt.Sprintf("$%.2f", price)
	}
	return fmt.Sprintf("$%.4f", price)
}

// formatEnrichedFundingMessage builds the full T-092 funding-event Telegram
// message: original cumulative block + balances + live projection.
//
// capitalDeployedUSD = dydxBal.TotalEquityUSD + bmBal.TotalEquityUSD at the
// observation time (the actual dollars at risk). hedgerFundingAPRPct +
// hedgerHasData carry the optional XBTUSD standing-hedge funding rate.
//
// T-137: an "Open positions (legs)" block is rendered between the cumulative
// block and the Capital snapshot — every funding event tells the reader which
// legs the cashflow was applied to without requiring them to look up the
// original open notification.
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
	// T-132 (bug 1+2): Effective APR is denominated in capital deployed (the
	// same base used for Combined gross/net APR-on-capital below) and gated
	// to >= 24h hold to avoid wildly inflated short-window extrapolations.
	_ = notionalUSD // T-132: kept in signature for source compat; no longer the denominator.
	effAPR, effOK := effectiveAPROnCapital(totalFundingAfter, capitalDeployedUSD, holdHours)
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
			"  Effective APR on capital (running): %s\n",
		icon, p.ID, p.ComboName, leverage,
		exchange, legSymbol, intervalHours,
		rate*100,
		amountUSD, flow,
		totalFundingAfter,
		formatHumanDuration(holdDur),
		effStr,
	)
	// T-137: insert the Open-positions block between the cumulative-funding
	// summary and the Capital snapshot so every funding-event message carries
	// a self-contained record of the legs in play.
	openPositions := formatOpenPositionsBlock(spec, p)
	body := formatProjectionBlock(spec, p, dydxBal, bmBal, dydxBalErr, bmBalErr,
		gross, net, info, noData, now,
		capitalDeployedUSD, hedgerFundingAPRPct, hedgerHasData)
	return header + openPositions + body
}
