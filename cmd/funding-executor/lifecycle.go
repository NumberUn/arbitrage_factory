package main

import (
	"context"
	"fmt"
	"math"
	"strings"
	"sync"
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
	comboDYDXBitMEXETH  = "dydx-bitmex-eth"   // 2-leg (Scenario C, MVP smoke test)
	comboDYDXBitMEXETHB = "dydx-bitmex-eth-b" // 3-leg (Scenario B, with BTC hedge via XBTUSDT linear)
	comboDYDXBitMEXETHE = "dydx-bitmex-eth-e" // 3-leg (Scenario E, with BTC hedge via XBTUSD inverse, cross-margined)

	// Per-leg minimums. Hardcoded; verified against dYdX/BitMEX market metadata.
	dydxETHMinSize          = 0.001
	bitmexETHMinSize        = 0.001
	bitmexBTCMinSize        = 0.0001 // XBTUSDT lot 100 native ≈ 0.0001 BTC.
	bitmexBTCInverseMinSize = 0.0001 // XBTUSD inverse — same notional minimum (1 contract = $1).

	// Symbols on each venue.
	dydxETHSymbol          = "ETH-USD"
	bitmexETHSymbol        = "ETHUSD"
	bitmexBTCSymbol        = "XBTUSDT" // BTC-linear hedge for Scenario B (USDT-collateralised).
	bitmexBTCInverseSymbol = "XBTUSD"  // BTC-inverse hedge for Scenario E (XBt-collateralised, cross-margined with ETHUSD).

	// Safety-net retry policy: one attempt + one retry = max 2 attempts.
	safetyNetAttempts = 2

	// Hard cap on CLI --leverage flag.
	maxLeverage = 6

	// Partial close fraction (50% of CURRENT size). Maximum 2 partial closes
	// per position before full close.
	partialCloseFraction      = 0.50
	maxPartialClosesBeforeFull = 2
)

// comboSpec returns the resolved leg set for the named combo.
//
// 2-leg combo ("dydx-bitmex-eth"): HasHedge=false; long+short legs only.
// 3-leg combo ("dydx-bitmex-eth-b"): HasHedge=true; adds a BTC linear short on
// BitMEX (XBTUSDT) to hedge BTC-margin exposure of the ETHUSD short leg.
type comboSpec struct {
	Combo       string
	LongExch    string
	ShortExch   string
	LongSymbol  string
	ShortSymbol string
	Symbol      string // canonical primary, e.g. "ETH"
	MinSizeLong float64
	MinSizeShort float64

	HasHedge      bool
	HedgeExch     string // "bitmex"
	HedgeSymbol   string // "XBTUSDT" (Scenario B) or "XBTUSD" (Scenario E)
	HedgeMinSize  float64
	HedgeName     string // e.g. "BTC" for logging

	// SharedWallet=true means both BitMEX legs (ShortSymbol + HedgeSymbol) sit in
	// the same XBt wallet → BitMEX automatically applies cross-margin between
	// them. Only true for Scenario E (XBTUSD inverse hedge of ETHUSD quanto).
	// In this mode:
	//   - openPosition sets BitMEX leverage=0 (cross-margin convention) on both
	//     ShortSymbol and HedgeSymbol — gains on one position offset losses on
	//     the other within the wallet, before margin is computed.
	//   - monitor combines the BitMEX legs into a single "wallet-level" margin
	//     percent rather than tracking per-leg max.
	// For Scenario B (XBTUSDT linear hedge) wallets are split (XBt for ETHUSD,
	// USDt for XBTUSDT), so SharedWallet=false and per-leg margin is correct.
	SharedWallet bool
}

func resolveCombo(combo string) (*comboSpec, error) {
	switch combo {
	case comboDYDXBitMEXETH:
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
	case comboDYDXBitMEXETHB:
		return &comboSpec{
			Combo:        comboDYDXBitMEXETHB,
			LongExch:     "dydx",
			ShortExch:    "bitmex",
			LongSymbol:   dydxETHSymbol,
			ShortSymbol:  bitmexETHSymbol,
			Symbol:       "ETH",
			MinSizeLong:  dydxETHMinSize,
			MinSizeShort: bitmexETHMinSize,
			HasHedge:     true,
			HedgeExch:    "bitmex",
			HedgeSymbol:  bitmexBTCSymbol,
			HedgeMinSize: bitmexBTCMinSize,
			HedgeName:    "BTC",
			SharedWallet: false, // XBTUSDT is USDt-margined; ETHUSD is XBt-margined → separate wallets
		}, nil
	case comboDYDXBitMEXETHE:
		// Scenario E — preferred topology per CEO decision:
		//   Long ETH-USD on dYdX (USDC margin)
		//   Short ETHUSD on BitMEX (quanto, XBt-margined)
		//   Short XBTUSD on BitMEX (inverse, XBt-margined) ← hedge in same wallet
		// Both BitMEX legs cross-margined within single XBt wallet.
		// Operationally simpler than Scenario B (one BitMEX collateral type),
		// though gross APR is ~10% lower; cross-margin smooths margin alerts.
		return &comboSpec{
			Combo:        comboDYDXBitMEXETHE,
			LongExch:     "dydx",
			ShortExch:    "bitmex",
			LongSymbol:   dydxETHSymbol,
			ShortSymbol:  bitmexETHSymbol,
			Symbol:       "ETH",
			MinSizeLong:  dydxETHMinSize,
			MinSizeShort: bitmexETHMinSize,
			HasHedge:     true,
			HedgeExch:    "bitmex",
			HedgeSymbol:  bitmexBTCInverseSymbol,
			HedgeMinSize: bitmexBTCInverseMinSize,
			HedgeName:    "BTC",
			SharedWallet: true, // both BitMEX legs in same XBt wallet → cross-margin
		}, nil
	}
	return nil, fmt.Errorf("unsupported combo %q (supported: %q, %q, %q)", combo,
		comboDYDXBitMEXETH, comboDYDXBitMEXETHB, comboDYDXBitMEXETHE)
}

// openPosition runs the full open flow: pre-flight checks, parallel order
// placement, persistence, and safety net on asymmetric fill.
// Returns the new position id on success.
//
// leverage: 1..maxLeverage. Notional per leg = notionalUSD * leverage.
func openPosition(ctx context.Context, d *deps, combo string, notionalUSD float64, leverage int) (int64, error) {
	if leverage < 1 || leverage > maxLeverage {
		return 0, fmt.Errorf("leverage out of range [1,%d]: got %d", maxLeverage, leverage)
	}
	spec, err := resolveCombo(combo)
	if err != nil {
		return 0, err
	}

	// Pre-flight: parallel funding + position fetch on each venue/symbol.
	type preflight struct {
		longFunding  *FundingInfo
		shortFunding *FundingInfo
		longPos      *PositionInfo
		shortPos     *PositionInfo
		hedgePos     *PositionInfo // only used when spec.HasHedge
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
	if spec.HasHedge {
		g.Go(func() error {
			p, err := d.bitmex.GetPosition(gctx, spec.HedgeSymbol)
			if err != nil {
				return fmt.Errorf("bitmex hedge position: %w", err)
			}
			pf.hedgePos = p
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return 0, err
	}

	// Mark price for sizing: prefer position's MarkPrice, fall back to instrument
	// endpoint for BitMEX legs (T-092 — empty position returns MarkPrice=0; the
	// instrument endpoint always returns a valid mark regardless of position).
	longMark, err := resolveMarkPrice(ctx, d, spec.LongExch, spec.LongSymbol, pf.longPos)
	if err != nil {
		return 0, fmt.Errorf("preflight: long mark: %w", err)
	}
	shortMark, err := resolveMarkPrice(ctx, d, spec.ShortExch, spec.ShortSymbol, pf.shortPos)
	if err != nil {
		return 0, fmt.Errorf("preflight: short mark: %w", err)
	}
	if longMark <= 0 || shortMark <= 0 {
		return 0, fmt.Errorf("preflight: zero mark price (long=%.4f short=%.4f)", longMark, shortMark)
	}
	hedgeMark := 0.0
	if spec.HasHedge {
		hm, err := resolveMarkPrice(ctx, d, spec.HedgeExch, spec.HedgeSymbol, pf.hedgePos)
		if err != nil {
			return 0, fmt.Errorf("preflight: hedge mark: %w", err)
		}
		if hm <= 0 {
			return 0, fmt.Errorf("preflight: zero mark price for hedge leg %s", spec.HedgeSymbol)
		}
		hedgeMark = hm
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

	// Leg sizing — apply leverage to per-leg notional.
	notionalPerLeg := notionalUSD * float64(leverage)
	sizeLong := notionalPerLeg / longMark
	sizeShort := notionalPerLeg / shortMark
	if sizeLong < spec.MinSizeLong {
		return 0, fmt.Errorf("long size %.6f < min %.6f", sizeLong, spec.MinSizeLong)
	}
	if sizeShort < spec.MinSizeShort {
		return 0, fmt.Errorf("short size %.6f < min %.6f", sizeShort, spec.MinSizeShort)
	}
	sizeHedge := 0.0
	if spec.HasHedge {
		// Hedge sizing: match the BTC-margin exposure of the ETHUSD short leg.
		// The ETHUSD short on BitMEX is BTC-collateralised — each $1 of notional
		// puts ~$1 worth of BTC at risk. Hedge with the same USD notional in
		// XBTUSDT short (linear, USDT-collateralised), which earns when BTC
		// drops and offsets BTC margin loss when BTC rises.
		sizeHedge = notionalPerLeg / hedgeMark
		if sizeHedge < spec.HedgeMinSize {
			return 0, fmt.Errorf("hedge size %.6f < min %.6f", sizeHedge, spec.HedgeMinSize)
		}
	}

	// Configure exchange-side leverage. Best-effort; dYdX is no-op.
	// For Scenario E (SharedWallet=true), both BitMEX legs use cross-margin —
	// BitMEX convention: leverage=0 means cross. The user-supplied --leverage flag
	// still controls position SIZING (notional per leg), but the margin mode on
	// BitMEX is cross. Leg sizing has already been applied via notionalPerLeg above.
	bitmexLeverage := leverage
	if spec.SharedWallet {
		bitmexLeverage = 0 // cross-margin
	}
	if err := d.dydx.SetLeverage(ctx, spec.LongSymbol, leverage); err != nil {
		d.log.Warn("dydx SetLeverage failed (continuing)", zap.Error(err))
	}
	if err := d.bitmex.SetLeverage(ctx, spec.ShortSymbol, bitmexLeverage); err != nil {
		d.log.Warn("bitmex SetLeverage failed (continuing)", zap.Error(err))
	}
	if spec.HasHedge {
		if err := d.bitmex.SetLeverage(ctx, spec.HedgeSymbol, bitmexLeverage); err != nil {
			d.log.Warn("bitmex SetLeverage hedge failed (continuing)", zap.Error(err))
		}
	}

	// Persist row in 'opening' status. We need the id for client-order-ids.
	pos := ArbPosition{
		ComboName:      spec.Combo,
		ExchLong:       spec.LongExch,
		ExchShort:      spec.ShortExch,
		Symbol:         spec.Symbol,
		// Store the LEVERAGED position notional (not the capital input). Downstream
		// consumers — effective-APR computation, funding-event Telegram messages,
		// daily P&L attribution — divide funding-received by NotionalUSD; using
		// capital here would inflate effective APR by a factor of `leverage`.
		NotionalUSD:    notionalPerLeg,
		ExpectedAPRPct: spreadAPR * 100,
		Leverage:       leverage,
		ComboType:      spec.Combo,
	}
	if spec.HasHedge {
		pos.LegHedgeExchange = spec.HedgeExch
		pos.LegHedgeSymbol = spec.HedgeSymbol
	}
	id, err := d.store.InsertOpeningPosition(ctx, pos)
	if err != nil {
		return 0, fmt.Errorf("insert opening: %w", err)
	}
	d.log.Info("opening funding-arb position",
		zap.Int64("id", id),
		zap.String("combo", spec.Combo),
		zap.Int("leverage", leverage),
		zap.Float64("notional_usd", notionalUSD),
		zap.Float64("notional_per_leg_usd", notionalPerLeg),
		zap.Float64("size_long", sizeLong),
		zap.Float64("size_short", sizeShort),
		zap.Float64("size_hedge", sizeHedge),
		zap.Float64("spread_apr_pct", spreadAPR*100),
	)

	// Place legs concurrently.
	type legResult struct {
		res *OrderResult
		err error
	}
	var longRes, shortRes, hedgeRes legResult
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
	if spec.HasHedge {
		og.Go(func() error {
			r, err := d.bitmex.PlaceMarketOrder(ogctx, MarketOrder{
				Symbol:   spec.HedgeSymbol,
				Side:     SideSell,
				Size:     sizeHedge,
				ClientID: fmt.Sprintf("funding-arb-%d-hedge", id),
			})
			hedgeRes.res = r
			hedgeRes.err = err
			return nil
		})
	}
	_ = og.Wait()

	longFilled := isFilled(longRes.res, longRes.err)
	shortFilled := isFilled(shortRes.res, shortRes.err)
	hedgeFilled := !spec.HasHedge || isFilled(hedgeRes.res, hedgeRes.err)

	allFilled := longFilled && shortFilled && hedgeFilled
	allFailed := !longFilled && !shortFilled && (!spec.HasHedge || !hedgeFilled)

	switch {
	case allFilled:
		entryFees := longRes.res.FeeUSD + shortRes.res.FeeUSD
		if spec.HasHedge {
			entryFees += hedgeRes.res.FeeUSD
		}
		if err := d.store.MarkHolding(ctx, id,
			longRes.res.FilledSize, shortRes.res.FilledSize,
			longRes.res.FilledPrice, shortRes.res.FilledPrice,
			entryFees,
		); err != nil {
			d.log.Error("mark holding failed", zap.Error(err))
			return id, err
		}
		if spec.HasHedge {
			if err := d.store.MarkHoldingHedge(ctx, id,
				hedgeRes.res.FilledSize, hedgeRes.res.FilledPrice,
			); err != nil {
				d.log.Error("mark holding hedge failed", zap.Error(err))
				return id, err
			}
		}
		notify(d, formatOpenMessage(
			id, spec, longRes.res.FilledSize, longRes.res.FilledPrice,
			shortRes.res.FilledSize, shortRes.res.FilledPrice,
			hedgeFilledSize(spec, hedgeRes.res), hedgeFilledPrice(spec, hedgeRes.res),
			notionalUSD, leverage, entryFees, spreadAPR*100,
		))
		return id, nil

	case allFailed:
		notes := fmt.Sprintf("long_err=%v short_err=%v hedge_err=%v",
			longRes.err, shortRes.err, hedgeRes.err)
		if err := d.store.MarkFailed(ctx, id, "both_legs_failed_open", notes); err != nil {
			d.log.Error("mark failed (both legs) failed", zap.Error(err))
		}
		critical(d, fmt.Sprintf(
			"CRITICAL OPEN-FAIL %s id=%d all legs failed\nlong_err=%v\nshort_err=%v\nhedge_err=%v",
			spec.Combo, id, longRes.err, shortRes.err, hedgeRes.err))
		return id, fmt.Errorf("all legs failed to open")

	default:
		// Asymmetric fill — engage safety net to flatten any filled legs.
		flattenAsymmetricOpen(ctx, d, id, spec,
			openLegState{filled: longFilled, exch: d.dydx, exchName: spec.LongExch, symbol: spec.LongSymbol, side: SideBuy, intendedSize: sizeLong, res: longRes.res, err: longRes.err},
			openLegState{filled: shortFilled, exch: d.bitmex, exchName: spec.ShortExch, symbol: spec.ShortSymbol, side: SideSell, intendedSize: sizeShort, res: shortRes.res, err: shortRes.err},
			openLegState{filled: hedgeFilled && spec.HasHedge, exch: d.bitmex, exchName: spec.HedgeExch, symbol: spec.HedgeSymbol, side: SideSell, intendedSize: sizeHedge, res: hedgeRes.res, err: hedgeRes.err, isHedge: true, present: spec.HasHedge},
		)
		return id, fmt.Errorf("asymmetric fill — safety net engaged")
	}
}

// openLegState captures the post-fill state of one leg during open.
type openLegState struct {
	filled       bool
	exch         Exchange
	exchName     string
	symbol       string
	side         Side
	intendedSize float64
	res          *OrderResult
	err          error
	isHedge      bool
	present      bool // false for the hedge slot in 2-leg combos
}

// flattenAsymmetricOpen handles the asymmetric-fill branch for any combo.
// For each leg that filled but should not be left open (because at least one
// other leg failed), place an opposing reduce-only flatten order.
func flattenAsymmetricOpen(ctx context.Context, d *deps, posID int64, spec *comboSpec, legs ...openLegState) {
	var actions []string
	allOK := true
	var anyFilled bool
	for _, leg := range legs {
		if leg.isHedge && !leg.present {
			continue
		}
		if !leg.filled {
			continue
		}
		anyFilled = true
		nl := nakedLeg{
			exch:         leg.exch,
			exchName:     leg.exchName,
			symbol:       leg.symbol,
			origSide:     leg.side,
			intendedSize: leg.intendedSize,
			res:          leg.res,
		}
		_, action, status := flattenNakedLeg(ctx, d, nl, posID)
		actions = append(actions, fmt.Sprintf("[%s/%s] %s status=%s",
			leg.exchName, leg.symbol, action, status))
		if status != "OK" {
			allOK = false
		}
	}

	closeReason := "naked_open_flattened"
	if !allOK {
		closeReason = "naked_open_unable_to_flatten"
	}
	notes := strings.Join(actions, "; ")
	if !anyFilled {
		closeReason = "both_legs_failed_open"
		notes = "no fills on any leg; nothing to flatten"
	}
	_ = d.store.MarkFailed(ctx, posID, closeReason, notes)

	severity := "WARN"
	if !allOK {
		severity = "CRITICAL"
	}
	critical(d, fmt.Sprintf(
		"%s NAKED-OPEN %s id=%d\nactions: %s",
		severity, spec.Combo, posID, notes))
}

// hedgeFilledSize returns the hedge filled size or 0 if no hedge.
func hedgeFilledSize(spec *comboSpec, r *OrderResult) float64 {
	if !spec.HasHedge || r == nil {
		return 0
	}
	return r.FilledSize
}

func hedgeFilledPrice(spec *comboSpec, r *OrderResult) float64 {
	if !spec.HasHedge || r == nil {
		return 0
	}
	return r.FilledPrice
}

// closePosition runs the close flow: parallel ReduceOnly closes + persistence.
// Used both by manual `close` and by monitor URGENT triggers. Supports 2-leg
// and 3-leg combos.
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
	var longRes, shortRes, hedgeRes legResult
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
	if spec.HasHedge && p.LegHedgeSize > 0 {
		g.Go(func() error {
			r, err := d.bitmex.PlaceMarketOrder(gctx, MarketOrder{
				Symbol:     spec.HedgeSymbol,
				Side:       SideBuy,
				Size:       p.LegHedgeSize,
				ReduceOnly: true,
				ClientID:   fmt.Sprintf("funding-arb-%d-hedge-close", p.ID),
			})
			hedgeRes.res = r
			hedgeRes.err = err
			return nil
		})
	}
	_ = g.Wait()

	longFilled := isFilled(longRes.res, longRes.err)
	shortFilled := isFilled(shortRes.res, shortRes.err)
	hedgePresent := spec.HasHedge && p.LegHedgeSize > 0
	hedgeFilled := !hedgePresent || isFilled(hedgeRes.res, hedgeRes.err)

	if longFilled && shortFilled && hedgeFilled {
		exitFees := longRes.res.FeeUSD + shortRes.res.FeeUSD
		if hedgePresent {
			exitFees += hedgeRes.res.FeeUSD
		}
		realized := p.TotalFundingReceivedUSD - p.TotalEntryFeesUSD - exitFees
		if err := d.store.MarkClosed(ctx, p.ID,
			longRes.res.FilledPrice, shortRes.res.FilledPrice,
			exitFees, realized, reason,
		); err != nil {
			d.log.Error("mark closed failed", zap.Error(err))
			return err
		}
		if hedgePresent {
			if err := d.store.SetHedgeExit(ctx, p.ID, hedgeRes.res.FilledPrice); err != nil {
				d.log.Error("set hedge exit failed", zap.Error(err))
			}
		}
		notify(d, formatCloseMessage(
			p, spec, reason,
			longRes.res.FilledPrice, shortRes.res.FilledPrice,
			hedgeExitPrice(hedgePresent, hedgeRes.res),
			exitFees, realized,
		))
		return nil
	}

	// Some leg(s) didn't close. Walk through each, retry the unfilled ones.
	type closeLeg struct {
		filled       bool
		exch         Exchange
		exchName     string
		symbol       string
		origSide     Side
		intendedSize float64
		res          *OrderResult
		err          error
		present      bool
	}
	legs := []closeLeg{
		{filled: longFilled, exch: d.dydx, exchName: spec.LongExch, symbol: spec.LongSymbol, origSide: SideBuy, intendedSize: p.LegLongSize, res: longRes.res, err: longRes.err, present: true},
		{filled: shortFilled, exch: d.bitmex, exchName: spec.ShortExch, symbol: spec.ShortSymbol, origSide: SideSell, intendedSize: p.LegShortSize, res: shortRes.res, err: shortRes.err, present: true},
		{filled: hedgeFilled, exch: d.bitmex, exchName: spec.HedgeExch, symbol: spec.HedgeSymbol, origSide: SideSell, intendedSize: p.LegHedgeSize, res: hedgeRes.res, err: hedgeRes.err, present: hedgePresent},
	}
	var actions []string
	allOK := true
	for _, leg := range legs {
		if !leg.present || leg.filled {
			continue
		}
		nl := nakedLeg{
			exch:         leg.exch,
			exchName:     leg.exchName,
			symbol:       leg.symbol,
			origSide:     leg.origSide,
			intendedSize: leg.intendedSize,
			res:          leg.res,
			closeMode:    true,
		}
		_, action, status := flattenNakedLeg(ctx, d, nl, p.ID)
		actions = append(actions, fmt.Sprintf("[%s/%s] %s status=%s",
			leg.exchName, leg.symbol, action, status))
		if status != "OK" {
			allOK = false
		}
	}
	closeReason := "naked_close_flattened"
	if !allOK {
		closeReason = "naked_close_unable_to_flatten"
	}
	_ = d.store.MarkFailed(ctx, p.ID, closeReason, strings.Join(actions, "; "))
	severity := "WARN"
	if !allOK {
		severity = "CRITICAL"
	}
	critical(d, fmt.Sprintf("%s NAKED-CLOSE %s id=%d\nactions: %s",
		severity, p.ComboName, p.ID, strings.Join(actions, "; ")))
	return fmt.Errorf("asymmetric close — safety net engaged")
}

// hedgeExitPrice returns the hedge fill price or 0 if no hedge.
func hedgeExitPrice(present bool, r *OrderResult) float64 {
	if !present || r == nil {
		return 0
	}
	return r.FilledPrice
}

// =============================================================================
// Partial close — T-091.
//
// On RED tier countdown expiration (and partial_close_count < 2), reduce ALL
// legs by `fraction` of CURRENT size simultaneously. Preserves delta-neutral.
// On any leg failing reduce-only after one retry, fall back to FULL close to
// avoid leaving an asymmetric residual.
// =============================================================================

// partialClosePosition reduces all legs by `fraction` (0..1) of current size.
// On unrecoverable failure: returns error and falls back to full close.
func partialClosePosition(ctx context.Context, d *deps, p *ArbPosition, fraction float64, reason string) error {
	if p.Status != "holding" {
		return fmt.Errorf("position id=%d status=%s — cannot partial-close", p.ID, p.Status)
	}
	if fraction <= 0 || fraction >= 1 {
		return fmt.Errorf("partial close fraction must be in (0,1): got %.3f", fraction)
	}
	spec, err := resolveCombo(p.ComboName)
	if err != nil {
		return err
	}
	if p.PartialCloseCount >= maxPartialClosesBeforeFull {
		// Caller (monitor) should have selected full close instead.
		d.log.Warn("partialClose: count exhausted, escalating to full close", zap.Int64("id", p.ID))
		return closePosition(ctx, d, p, "full_close_after_max_partials")
	}

	hedgePresent := spec.HasHedge && p.LegHedgeSize > 0

	// T-102: Per-leg target tracking. Each attempt only re-issues legs that
	// have NOT yet hit their target; cumulative fills across attempts feed the
	// DB update so on-exchange and local state stay in sync.
	const (
		partialCloseMaxAttempts = 2
		partialCloseTolerance   = 0.95 // accept ≥95% of target as "done"
	)
	const (
		legLong  = "long"
		legShort = "short"
		legHedge = "hedge"
	)

	target := map[string]float64{
		legLong:  p.LegLongSize * fraction,
		legShort: p.LegShortSize * fraction,
	}
	minSize := map[string]float64{
		legLong:  spec.MinSizeLong,
		legShort: spec.MinSizeShort,
	}
	if hedgePresent {
		target[legHedge] = p.LegHedgeSize * fraction
		minSize[legHedge] = spec.HedgeMinSize
	}

	actualClosed := map[string]float64{legLong: 0, legShort: 0, legHedge: 0}
	totalFees := 0.0

	type legResult struct {
		res *OrderResult
		err error
	}

	for attempt := 1; attempt <= partialCloseMaxAttempts; attempt++ {
		// Compute remaining size to close for each leg whose target is not yet met.
		remaining := map[string]float64{}
		for leg, t := range target {
			r := t - actualClosed[leg]
			// Skip if already at/over tolerance OR remaining is below the
			// exchange's per-leg minimum (would be rejected anyway).
			if actualClosed[leg] >= t*partialCloseTolerance {
				continue
			}
			if r < minSize[leg] {
				continue
			}
			remaining[leg] = r
		}
		if len(remaining) == 0 {
			break
		}
		if attempt > 1 {
			d.log.Warn("partialClose: retrying unfilled legs",
				zap.Int64("id", p.ID), zap.Int("attempt", attempt),
				zap.Int("legs_remaining", len(remaining)))
		}

		results := map[string]legResult{}
		var resMu sync.Mutex
		g, gctx := errgroup.WithContext(ctx)
		if size, ok := remaining[legLong]; ok {
			g.Go(func() error {
				r, err := d.dydx.PlaceMarketOrder(gctx, MarketOrder{
					Symbol:     spec.LongSymbol,
					Side:       SideSell,
					Size:       size,
					ReduceOnly: true,
					ClientID:   fmt.Sprintf("funding-arb-%d-long-partial-%d-a%d", p.ID, p.PartialCloseCount+1, attempt),
				})
				resMu.Lock()
				results[legLong] = legResult{res: r, err: err}
				resMu.Unlock()
				return nil
			})
		}
		if size, ok := remaining[legShort]; ok {
			g.Go(func() error {
				r, err := d.bitmex.PlaceMarketOrder(gctx, MarketOrder{
					Symbol:     spec.ShortSymbol,
					Side:       SideBuy,
					Size:       size,
					ReduceOnly: true,
					ClientID:   fmt.Sprintf("funding-arb-%d-short-partial-%d-a%d", p.ID, p.PartialCloseCount+1, attempt),
				})
				resMu.Lock()
				results[legShort] = legResult{res: r, err: err}
				resMu.Unlock()
				return nil
			})
		}
		if size, ok := remaining[legHedge]; ok {
			g.Go(func() error {
				r, err := d.bitmex.PlaceMarketOrder(gctx, MarketOrder{
					Symbol:     spec.HedgeSymbol,
					Side:       SideBuy,
					Size:       size,
					ReduceOnly: true,
					ClientID:   fmt.Sprintf("funding-arb-%d-hedge-partial-%d-a%d", p.ID, p.PartialCloseCount+1, attempt),
				})
				resMu.Lock()
				results[legHedge] = legResult{res: r, err: err}
				resMu.Unlock()
				return nil
			})
		}
		_ = g.Wait()

		// Accumulate fills + fees across the attempt.
		for _, leg := range []string{legLong, legShort, legHedge} {
			lr, ok := results[leg]
			if !ok || lr.err != nil || lr.res == nil {
				continue
			}
			actualClosed[leg] += lr.res.FilledSize
			totalFees += lr.res.FeeUSD
		}
	}

	// Tolerance check: every present leg must be within `tolerance` of target.
	belowTolerance := func() bool {
		for leg, t := range target {
			if actualClosed[leg] < t*partialCloseTolerance {
				return true
			}
		}
		return false
	}

	if belowTolerance() {
		d.log.Error("partialClose: leg(s) below tolerance — falling back to FULL close",
			zap.Int64("id", p.ID),
			zap.Float64("target_long", target[legLong]),
			zap.Float64("closed_long", actualClosed[legLong]),
			zap.Float64("target_short", target[legShort]),
			zap.Float64("closed_short", actualClosed[legShort]),
			zap.Float64("target_hedge", target[legHedge]),
			zap.Float64("closed_hedge", actualClosed[legHedge]),
		)
		critical(d, fmt.Sprintf(
			"PARTIAL-CLOSE FAILED — falling back to FULL close on position #%d (%s)",
			p.ID, p.ComboName))
		// Re-fetch fresh state for the full close.
		fresh, err := d.store.GetPosition(ctx, p.ID)
		if err != nil {
			return fmt.Errorf("partialClose fallback: get position: %w", err)
		}
		return closePosition(ctx, d, fresh, "partial_close_fallback_to_full")
	}

	// Update position sizes in DB using CUMULATIVE fills across all attempts.
	newLong := p.LegLongSize - actualClosed[legLong]
	newShort := p.LegShortSize - actualClosed[legShort]
	newHedge := p.LegHedgeSize
	if hedgePresent {
		newHedge = p.LegHedgeSize - actualClosed[legHedge]
	}

	if err := d.store.RecordPartialClose(ctx, p.ID, newLong, newShort, newHedge, totalFees, fraction, reason); err != nil {
		d.log.Error("RecordPartialClose failed", zap.Error(err))
		return err
	}
	notify(d, formatPartialCloseMessage(p, spec, fraction, totalFees,
		actualClosed[legLong], actualClosed[legShort], actualClosed[legHedge],
	))
	return nil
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
// T-097 — auto-sizing helper.
// T-099 — snap notional to nearest ETHUSD QUANTO contract increment.
// =============================================================================

// ethusdContractUSDValue returns the current USD-equivalent value of 1 ETHUSD
// QUANTO contract on BitMEX.
//
// Formula (verified against BitMEX live instrument metadata in T-098 —
// ETHUSD is QUANTO with multiplier=100, isQuanto=true, settl=XBt):
//
//   1 ETHUSD contract pays multiplier × 1e-8 BTC per $1 of ETH index movement.
//   Base-asset exposure per contract (ETH) = multiplier × 1e-8 × xbt_mark.
//   USD-equivalent value      per contract = base_eth × eth_index_price
//                                          = multiplier × 1e-8 × xbt_mark × eth_index_price.
//
// Worked example (BTC=$80000, ETH=$2000): contract_usd = 100·1e-8·80000·2000 = $160.
//
// fetchBitmexMarkPrice retrieves the live BitMEX mark price for a symbol via
// the instrument endpoint. Implemented as a package var (mirrors
// ethusdContractUSDValue) so tests can stub without a real *BitMEXClient.
//
// Production impl type-asserts the bitmex client to *BitMEXClient and calls
// the existing fetchMarkPrice helper — no new API call sites.
var fetchBitmexMarkPrice = func(ctx context.Context, d *deps, symbol string) (float64, error) {
	bm, ok := d.bitmex.(*BitMEXClient)
	if !ok {
		return 0, fmt.Errorf("fetchBitmexMarkPrice: bitmex client is not *BitMEXClient")
	}
	return bm.fetchMarkPrice(ctx, symbol)
}

// resolveMarkPrice returns the most authoritative mark price for the given leg.
// Prefers an already-fetched PositionInfo.MarkPrice (which dYdX populates from
// the indexer regardless of position state). Falls back to the BitMEX
// instrument endpoint for BitMEX legs whose position is empty/zero.
//
// Background: BitMEX's GET /api/v1/position?filter={"symbol":"X"} returns an
// EMPTY array when no position is open, so PositionInfo.MarkPrice is the
// zero value. dYdX's indexer returns a position record even when size=0,
// populated with the live mark — that one's reliable.
func resolveMarkPrice(ctx context.Context, d *deps, exch, symbol string, pos *PositionInfo) (float64, error) {
	if pos != nil && pos.MarkPrice > 0 {
		return pos.MarkPrice, nil
	}
	if exch == "bitmex" {
		return fetchBitmexMarkPrice(ctx, d, symbol)
	}
	return 0, fmt.Errorf("resolveMarkPrice: no fallback for %s/%s (pos.MarkPrice=0)", exch, symbol)
}

// Implemented as a package var so tests can override it without needing a real
// BitMEX client. Production impl uses the cached *BitMEXClient instrument map
// and the existing fetchMarkPrice("XBTUSD") helper — no new API call sites.
var ethusdContractUSDValue = func(ctx context.Context, d *deps, ethIndexPrice float64) (float64, error) {
	if ethIndexPrice <= 0 {
		return 0, fmt.Errorf("ethusdContractUSDValue: ethIndexPrice must be positive, got %f", ethIndexPrice)
	}
	bm, ok := d.bitmex.(*BitMEXClient)
	if !ok {
		return 0, fmt.Errorf("ethusdContractUSDValue: bitmex client is not *BitMEXClient")
	}
	inst, err := bm.getInstrument(ctx, bitmexETHSymbol)
	if err != nil {
		return 0, fmt.Errorf("ethusd instrument fetch: %w", err)
	}
	if !inst.IsQuanto || inst.Multiplier <= 0 {
		return 0, fmt.Errorf("ethusd instrument not a valid QUANTO (isQuanto=%v multiplier=%f)",
			inst.IsQuanto, inst.Multiplier)
	}
	xbtMark, err := bm.fetchMarkPrice(ctx, "XBTUSD")
	if err != nil {
		return 0, fmt.Errorf("xbt mark fetch: %w", err)
	}
	if xbtMark <= 0 {
		return 0, fmt.Errorf("ethusdContractUSDValue: non-positive xbt mark %f", xbtMark)
	}
	return inst.Multiplier * 1e-8 * xbtMark * ethIndexPrice, nil
}

// computeAutoNotional reads balances on both venues and returns the recommended
// per-leg notional in USD, snapped to the nearest ETHUSD QUANTO contract value.
//
// Formula:
//   capital  = min(dydx_freeUSD, bitmex_freeUSD)
//   notional = capital * buffer * leverage
//   notional = clamp(notional, [minNotional, maxNotional])
//   notional = round(notional / contract_usd) * contract_usd   // T-099 snap
//
// The snap ensures the dYdX leg's ETH amount maps cleanly to an integer number
// of ETHUSD contracts on BitMEX, eliminating the leg-mismatch that otherwise
// occurs because BitMEX rounds to whole contracts (~$160 each at current marks).
//
// Returns (0, error) if either balance fetch fails or capital is too small to
// hit minNotional. Caps at maxNotional with a warning log.
func computeAutoNotional(ctx context.Context, d *deps, leverage int, buffer float64,
	minNotional, maxNotional float64) (float64, error) {
	if leverage < 1 {
		return 0, fmt.Errorf("computeAutoNotional: leverage must be >= 1, got %d", leverage)
	}
	if buffer <= 0 || buffer >= 1 {
		return 0, fmt.Errorf("computeAutoNotional: buffer must be in (0,1), got %.4f", buffer)
	}

	dyBal, err := d.dydx.GetAccountBalance(ctx)
	if err != nil {
		return 0, fmt.Errorf("dydx balance fetch: %w", err)
	}
	bmBal, err := d.bitmex.GetAccountBalance(ctx)
	if err != nil {
		return 0, fmt.Errorf("bitmex balance fetch: %w", err)
	}
	if dyBal == nil || bmBal == nil {
		return 0, fmt.Errorf("computeAutoNotional: nil balance returned without error")
	}

	capital := dyBal.FreeUSD
	if bmBal.FreeUSD < capital {
		capital = bmBal.FreeUSD
	}
	if capital <= 0 {
		return 0, fmt.Errorf("insufficient capital: dYdX free=$%.2f bitmex free=$%.2f",
			dyBal.FreeUSD, bmBal.FreeUSD)
	}

	notional := capital * buffer * float64(leverage)
	if notional < minNotional {
		// Required free capital on each side to reach minNotional.
		needed := minNotional / (buffer * float64(leverage))
		return 0, fmt.Errorf("insufficient capital: need at least $%.2f free on both venues (got dYdX=$%.2f bitmex=$%.2f)",
			needed, dyBal.FreeUSD, bmBal.FreeUSD)
	}
	if notional > maxNotional {
		d.log.Warn("auto-notional capped at max",
			zap.Float64("computed", notional),
			zap.Float64("max", maxNotional),
		)
		notional = maxNotional
	}

	// T-099: snap notional to integer multiple of ETHUSD QUANTO contract value.
	// This ensures dYdX leg sizing produces an ETH amount that maps cleanly to
	// an integer number of ETHUSD contracts on BitMEX, avoiding leg mismatch.
	// Round to NEAREST (not down) so we stay close to target capital deployment;
	// then guard against falling below min (too few contracts) or over max
	// (rounding up past the cap) — for the latter we re-floor to fit.
	//
	// T-092 fix: previously used GetPosition(ETHUSD).MarkPrice to read the index
	// price. That field is populated only when a position is OPEN — for fresh
	// auto-open the position is empty and MarkPrice = 0, which tripped
	// "ethusd mark non-positive" on every cycle. Use the instrument-endpoint
	// mark price directly via fetchBitmexMarkPrice (hookable var, mirrors
	// ethusdContractUSDValue's pattern so tests can stub without a real client).
	ethMark, err := fetchBitmexMarkPrice(ctx, d, bitmexETHSymbol)
	if err != nil {
		return 0, fmt.Errorf("auto-sizing: ethusd mark fetch: %w", err)
	}
	if ethMark <= 0 {
		return 0, fmt.Errorf("auto-sizing: ethusd mark non-positive (%.4f)", ethMark)
	}
	contractUSD, err := ethusdContractUSDValue(ctx, d, ethMark)
	if err != nil {
		return 0, fmt.Errorf("auto-sizing: ethusd contract value: %w", err)
	}
	if contractUSD <= 0 {
		return 0, fmt.Errorf("auto-sizing: ethusd contract value non-positive")
	}

	contracts := math.Round(notional / contractUSD)
	snapped := contracts * contractUSD

	if snapped < minNotional {
		return 0, fmt.Errorf("auto-sizing: snapped notional $%.2f (1 contract = $%.2f) below min $%.2f — capital too small for ETHUSD",
			snapped, contractUSD, minNotional)
	}
	if snapped > maxNotional {
		snapped = math.Floor(maxNotional/contractUSD) * contractUSD
	}

	d.log.Debug("auto-sizing: snapped to ETHUSD contract increments",
		zap.Float64("raw_notional", notional),
		zap.Float64("contract_usd", contractUSD),
		zap.Float64("contracts", contracts),
		zap.Float64("snapped_notional", snapped),
	)

	return snapped, nil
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

// effectiveAPROnCapital returns the running effective APR percent given total
// funding received, capital deployed (sum of exchange equities backing the
// position), and elapsed hold hours. Returns 0 and ok=false when the elapsed
// window is too short to be meaningful (< 24h) or capital is unknown.
//
// T-132 (bug 1): denominator is capitalDeployedUSD (NOT per-leg notional) so
// the figure matches the Combined gross/net APR-on-capital line printed in
// the same Telegram message — they were on different bases before.
//
// T-132 (bug 2): bumped the short-window guard from 1h → 24h. At sub-day
// holds a single 8h crystallization extrapolates to a wildly inflated APR
// that is more misleading than helpful.
func effectiveAPROnCapital(totalFundingUSD, capitalDeployedUSD, holdHours float64) (float64, bool) {
	if holdHours < 24 || capitalDeployedUSD <= 0 {
		return 0, false
	}
	apr := (totalFundingUSD / capitalDeployedUSD) * (365.25 * 24.0 / holdHours) * 100
	return apr, true
}

// formatOpenMessage builds the structured open-notification text.
// hedgeSize/hedgePrice are 0 for 2-leg combos.
func formatOpenMessage(id int64, spec *comboSpec,
	longSize, longPrice, shortSize, shortPrice,
	hedgeSize, hedgePrice,
	notionalUSD float64, leverage int,
	entryFeesUSD, expectedAPRPct float64) string {
	legCount := 2
	if spec.HasHedge {
		legCount = 3
	}
	totalDeployed := float64(legCount) * notionalUSD
	hedgeLine := ""
	if spec.HasHedge {
		hedgeLine = fmt.Sprintf("Hedge : %.4f %s @ $%.2f on %s\n", hedgeSize, spec.HedgeName, hedgePrice, spec.HedgeExch)
	}
	return fmt.Sprintf(
		"✅ Funding-arb position OPENED #%d\n"+
			"Combo: %s (%d× lev)\n"+
			"─────────────────\n"+
			"Long  : %.4f %s @ $%.2f on %s\n"+
			"Short : %.4f %s @ $%.2f on %s\n"+
			"%s"+
			"Notional per leg : $%.2f (capital × %d×)\n"+
			"Total deployed   : $%.2f (%d legs)\n"+
			"Entry fees       : $%.2f\n"+
			"─────────────────\n"+
			"Expected APR at 1× leverage: %.2f%%\n"+
			"Sign convention: net = -funding_long + funding_short",
		id, spec.Combo, leverage,
		longSize, spec.Symbol, longPrice, spec.LongExch,
		shortSize, spec.Symbol, shortPrice, spec.ShortExch,
		hedgeLine,
		notionalUSD*float64(leverage), leverage,
		totalDeployed, legCount, entryFeesUSD, expectedAPRPct,
	)
}

// formatCloseMessage builds the structured close-notification text for a
// successfully-flat position.
func formatCloseMessage(p *ArbPosition, spec *comboSpec, reason string,
	longExit, shortExit, hedgeExit, exitFees, realized float64) string {
	holdDur := time.Duration(0)
	if !p.OpenedAt.IsZero() {
		holdDur = time.Since(p.OpenedAt)
	}
	holdHours := holdDur.Hours()
	// T-132 (bug 1): effective APR is now denominated in capital (matches the
	// Combined APR-on-capital line in the funding-event message). Close path
	// has no live balance fetch, so we derive capital from the leveraged leg
	// notional already stored on the position: capital ≈ legCount × leg_notional / leverage.
	leverage := p.Leverage
	if leverage <= 0 {
		leverage = 1
	}
	legCount := 2
	if spec.HasHedge {
		legCount = 3
	}
	capitalDeployedUSD := float64(legCount) * p.NotionalUSD / float64(leverage)
	effAPR, effOK := effectiveAPROnCapital(p.TotalFundingReceivedUSD, capitalDeployedUSD, holdHours)
	effStr := "N/A"
	if effOK {
		effStr = fmt.Sprintf("%.2f%%", effAPR)
	}
	hedgeLine := ""
	if spec.HasHedge && hedgeExit > 0 {
		hedgeLine = fmt.Sprintf("Hedge exit : %.2f on %s\n", hedgeExit, spec.HedgeExch)
	}
	return fmt.Sprintf(
		"\U0001F3C1 Funding-arb position CLOSED #%d\n"+
			"Combo  : %s\n"+
			"Reason : %s\n"+
			"─────────────────\n"+
			"Long exit  : %.2f on %s\n"+
			"Short exit : %.2f on %s\n"+
			"%s"+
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
		hedgeLine,
		p.TotalFundingReceivedUSD, p.TotalEntryFeesUSD, exitFees, realized,
		formatHumanDuration(holdDur), p.ExpectedAPRPct, effStr,
	)
}

// formatPartialCloseMessage builds the ✂️ partial-close notification.
func formatPartialCloseMessage(p *ArbPosition, spec *comboSpec, fraction, feesUSD,
	closedLong, closedShort, closedHedge float64) string {
	hedgeLine := ""
	if spec.HasHedge {
		hedgeLine = fmt.Sprintf("  Short %s %s : closed %.4f\n", spec.HedgeExch, spec.HedgeSymbol, closedHedge)
	}
	return fmt.Sprintf(
		"✂ Partial close executed — Position #%d (%d/%d)\n"+
			"─────────────────\n"+
			"Reduced size by %.0f%% on all legs:\n"+
			"  Long  %s %s : closed %.4f\n"+
			"  Short %s %s : closed %.4f\n"+
			"%s"+
			"Fees + slippage on this partial close: $%.2f\n"+
			"Position remains OPEN with reduced size; funding stream continues at reduced size.",
		p.ID, p.PartialCloseCount+1, maxPartialClosesBeforeFull,
		fraction*100,
		spec.LongExch, spec.LongSymbol, closedLong,
		spec.ShortExch, spec.ShortSymbol, closedShort,
		hedgeLine,
		feesUSD,
	)
}

// (formatFundingEventMessage was replaced by formatEnrichedFundingMessage in
// apr_helper.go as part of T-092.)
