package main

import (
	"context"
	"fmt"
	"math"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// btc-hedger — standing XBTUSD-short auto-hedger for BitMEX BTC collateral.
//
// Goal: keep |total XBTUSD short notional| ≈ XBt wallet equity (USD).
// Loop: every poll-interval, read wallet + position, compute delta_usd, place
// a market XBTUSD order if |delta| > threshold and we are out of cooldown.
//
// All orders are XBTUSD inverse (1 contract = $1 USD).
//
// State machine per tick:
//   1. Read wallet equity in XBt → convert to USD via XBTUSD mark price.
//   2. Read XBTUSD position → signed notional (currentQty in $).
//   3. Compute target_short_usd = wallet_equity_usd
//      current_short_usd       = -position.NotionalUSD if short, else 0
//      delta_usd = target_short_usd - current_short_usd  (signed)
//   4. Safety guards (long position, tiny wallet, runaway delta).
//   5. If |delta| < threshold or in cooldown: skip.
//   6. delta > 0 → SELL  delta contracts (open more short)
//      delta < 0 → BUY  |delta| contracts (reduce-only, shrink short)
//   7. No per-tick cap. Hedging closes risk; clipping the order leaves residual
//      exposure for an extra polling interval. RunawayMultiplier already
//      protects against API glitches that would request a wildly wrong size.
// =============================================================================

// bitmexAPI is the subset of *BitMEXClient that hedger.go needs. Tests inject
// a hand-rolled fake.
type bitmexAPI interface {
	GetWalletBalance(ctx context.Context) (*WalletBalance, error)
	GetXBTUSDPosition(ctx context.Context) (*PositionInfo, error)
	PlaceMarketOrder(ctx context.Context, o MarketOrder) (*OrderResult, error)
}

// Config bundles the env-driven thresholds.
type Config struct {
	ThresholdUSD      float64       // skip if |delta| < ThresholdUSD
	Cooldown          time.Duration // min wall-clock between hedge orders
	PollInterval      time.Duration
	MinWalletUSD      float64 // skip if wallet equity below this
	RunawayMultiplier float64 // |target/current| > this → CRITICAL, no auto-hedge
}

// DefaultConfig returns the spec defaults.
func DefaultConfig() Config {
	return Config{
		ThresholdUSD:      10,
		Cooldown:          30 * time.Second,
		PollInterval:      60 * time.Second,
		MinWalletUSD:      20,
		RunawayMultiplier: 5,
	}
}

// Hedger runs the per-tick decision + (optionally) places orders.
type Hedger struct {
	cfg       Config
	client    bitmexAPI
	telegram  *Telegram
	log       *zap.Logger
	now       func() time.Time

	lastHedgeAt time.Time
}

// NewHedger constructs a Hedger.
func NewHedger(cfg Config, client bitmexAPI, tg *Telegram, log *zap.Logger) *Hedger {
	return &Hedger{
		cfg:      cfg,
		client:   client,
		telegram: tg,
		log:      log,
		now:      time.Now,
	}
}

// TickResult describes what one tick decided. Used by tests + status command.
type TickResult struct {
	WalletUSD       float64
	WalletXBT       float64
	MarkPrice       float64
	PositionUSD     float64 // signed (+long, -short, 0 flat)
	CurrentShortUSD float64 // |short notional| if short, else 0
	DeltaUSD        float64 // signed: + = need more short, - = need less short
	Action      string  // "open_short", "reduce_short", "skip_threshold",
	                   // "skip_cooldown", "skip_long_position", "skip_tiny_wallet",
	                   // "skip_runaway", "skip_lot_size", "skip_api_error"
	OrderUSD    float64 // contract count actually requested (0 if no order)
	OrderResult     *OrderResult
	Err             error
}

// RunOnce executes a single tick. dryRun=true skips the actual order placement
// but performs all reads + computes the action.
func (h *Hedger) RunOnce(ctx context.Context, dryRun bool) TickResult {
	r := TickResult{}

	wallet, err := h.client.GetWalletBalance(ctx)
	if err != nil {
		h.log.Warn("hedger: GetWalletBalance failed; skipping tick", zap.Error(err))
		r.Action = "skip_api_error"
		r.Err = err
		return r
	}
	r.WalletUSD = wallet.USD
	r.WalletXBT = wallet.XBT
	r.MarkPrice = wallet.MarkPrice

	pos, err := h.client.GetXBTUSDPosition(ctx)
	if err != nil {
		h.log.Warn("hedger: GetXBTUSDPosition failed; skipping tick", zap.Error(err))
		r.Action = "skip_api_error"
		r.Err = err
		return r
	}
	r.PositionUSD = pos.NotionalUSD

	// Safety: existing LONG XBTUSD position is unexpected — hedger only ever opens
	// shorts. A long means another actor (manual, bug, leftover position) is
	// active. Refuse to auto-hedge; alert operator.
	if pos.NotionalUSD > 0 {
		msg := fmt.Sprintf("CRITICAL: btc-hedger refusing to act — XBTUSD position is LONG (notional=$%.2f). Operator must inspect.",
			pos.NotionalUSD)
		h.log.Error("hedger: long XBTUSD position; CRITICAL skip",
			zap.Float64("notional_usd", pos.NotionalUSD))
		if h.telegram != nil {
			_ = h.telegram.SendCriticalAlert(msg)
		}
		r.Action = "skip_long_position"
		return r
	}

	// Safety: account too small to bother hedging.
	if wallet.USD < h.cfg.MinWalletUSD {
		h.log.Info("hedger: wallet below MinWalletUSD; skipping",
			zap.Float64("wallet_usd", wallet.USD),
			zap.Float64("min", h.cfg.MinWalletUSD))
		r.Action = "skip_tiny_wallet"
		return r
	}

	// Compute the signed delta.
	currentShortUSD := 0.0
	if pos.NotionalUSD < 0 {
		currentShortUSD = -pos.NotionalUSD
	}
	r.CurrentShortUSD = currentShortUSD
	target := wallet.USD
	delta := target - currentShortUSD
	r.DeltaUSD = delta

	// Safety: target wildly different from current (e.g. wallet jumped 5×). Catches
	// bug scenarios. Only triggers when there IS a current short to compare with.
	if currentShortUSD > 0 && h.cfg.RunawayMultiplier > 0 {
		ratio := target / currentShortUSD
		if ratio > h.cfg.RunawayMultiplier || ratio < 1.0/h.cfg.RunawayMultiplier {
			msg := fmt.Sprintf("CRITICAL: btc-hedger detected runaway delta — target=$%.2f vs current_short=$%.2f (ratio=%.2fx). Auto-hedge paused; operator must inspect.",
				target, currentShortUSD, ratio)
			h.log.Error("hedger: runaway delta; CRITICAL skip",
				zap.Float64("target_usd", target),
				zap.Float64("current_short_usd", currentShortUSD),
				zap.Float64("ratio", ratio))
			if h.telegram != nil {
				_ = h.telegram.SendCriticalAlert(msg)
			}
			r.Action = "skip_runaway"
			return r
		}
	}

	abs := math.Abs(delta)
	if abs < h.cfg.ThresholdUSD {
		h.log.Info("hedger: in target",
			zap.Float64("delta_usd", delta),
			zap.Float64("threshold", h.cfg.ThresholdUSD))
		r.Action = "skip_threshold"
		return r
	}

	if !h.lastHedgeAt.IsZero() && h.now().Sub(h.lastHedgeAt) < h.cfg.Cooldown {
		h.log.Info("hedger: cooldown active; skipping",
			zap.Duration("since_last", h.now().Sub(h.lastHedgeAt)),
			zap.Duration("cooldown", h.cfg.Cooldown))
		r.Action = "skip_cooldown"
		return r
	}

	// XBTUSD requires order sizes to be multiples of 100 contracts ($100 min lot).
	// Round to the NEAREST lot, not floor: if rounding up reduces residual
	// unhedged exposure (|over-hedge| < |under-hedge|), we step into the lot.
	// Wallet balance is rarely a clean multiple of $100, so leaving e.g. $91.5
	// unhedged is worse than over-hedging by $8.5.
	// No per-tick cap: hedging is risk-reduction, clipping just leaves the
	// position uncovered for an extra polling interval. Runaway protection is
	// handled upstream by RunawayMultiplier.
	const xbtusdLotSize = 100.0
	orderUSD := abs
	floorLotUSD := math.Floor(orderUSD/xbtusdLotSize) * xbtusdLotSize
	ceilLotUSD := floorLotUSD + xbtusdLotSize
	residualFloor := orderUSD - floorLotUSD // unhedged $ if we use floor
	residualCeil := ceilLotUSD - orderUSD   // over-hedged $ if we use ceil
	if residualCeil < residualFloor {
		orderUSD = ceilLotUSD
	} else {
		orderUSD = floorLotUSD
	}
	r.OrderUSD = orderUSD
	if orderUSD == 0 {
		h.log.Info("hedger: residual below half-lot; nearest-lot rounds to 0, skipping",
			zap.Float64("raw_delta_usd", abs),
			zap.Float64("lot_size_usd", xbtusdLotSize))
		r.Action = "skip_lot_size"
		return r
	}

	side := SideSell
	reduceOnly := false
	action := "open_short"
	if delta < 0 {
		side = SideBuy
		reduceOnly = true
		action = "reduce_short"
	}
	r.Action = action

	if dryRun {
		h.log.Info("hedger: dry-run, no order placed",
			zap.String("action", action),
			zap.Float64("order_usd", orderUSD),
			zap.String("side", string(side)),
			zap.Bool("reduce_only", reduceOnly))
		return r
	}

	order := MarketOrder{
		Symbol:       xbtSymbol,
		Side:         side,
		ContractsUSD: orderUSD,
		ReduceOnly:   reduceOnly,
	}
	res, err := h.client.PlaceMarketOrder(ctx, order)
	if err != nil {
		h.log.Warn("hedger: PlaceMarketOrder failed; will retry next tick", zap.Error(err))
		r.Action = "skip_api_error"
		r.Err = err
		return r
	}
	r.OrderResult = res
	h.lastHedgeAt = h.now()

	h.log.Info("hedger: order placed",
		zap.String("side", string(side)),
		zap.Float64("contracts_usd", orderUSD),
		zap.Float64("fill_price", res.FilledPrice),
		zap.Bool("reduce_only", reduceOnly),
	)
	if h.telegram != nil {
		h.telegram.SendNotification(formatHedgeMessage(r, side, reduceOnly))
	}
	return r
}

// Run is the daemon loop. Polls every cfg.PollInterval, calls RunOnce.
// Returns when ctx is cancelled.
func (h *Hedger) Run(ctx context.Context) {
	t := time.NewTicker(h.cfg.PollInterval)
	defer t.Stop()
	// First tick immediately so a fresh deploy isn't blind for a full interval.
	h.RunOnce(ctx, false)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			h.RunOnce(ctx, false)
		}
	}
}

// formatHedgeMessage produces the Telegram body for a successful hedge action.
func formatHedgeMessage(r TickResult, side Side, reduceOnly bool) string {
	header := "BTC auto-hedge — opened"
	if reduceOnly {
		header = "BTC auto-hedge — reduced"
	}
	newShort := r.CurrentShortUSD + r.OrderUSD
	if reduceOnly {
		newShort = r.CurrentShortUSD - r.OrderUSD
		if newShort < 0 {
			newShort = 0
		}
	}
	deltaSign := "+"
	if r.DeltaUSD < 0 {
		deltaSign = "-"
	}
	fillPrice := 0.0
	feeUSD := 0.0
	if r.OrderResult != nil {
		fillPrice = r.OrderResult.FilledPrice
		feeUSD = r.OrderResult.FeeUSD
	}
	return fmt.Sprintf(`%s
Wallet equity   : $%.2f (%.5f XBT @ $%.0f)
XBTUSD short    : $%.2f → $%.2f
Delta closed    : %s$%.2f
Order           : %s %.0f contracts XBTUSD (market%s)
Fill price      : $%.0f
Fees            : $%.2f
─────────────────
Status: BTC delta now within $%.0f threshold`,
		header,
		r.WalletUSD, r.WalletXBT, r.MarkPrice,
		r.CurrentShortUSD, newShort,
		deltaSign, math.Abs(r.DeltaUSD),
		strSide(side), r.OrderUSD, reduceOnlySuffix(reduceOnly),
		fillPrice, feeUSD,
		10.0,
	)
}

func strSide(s Side) string {
	if s == SideSell {
		return "SELL"
	}
	return "BUY"
}

func reduceOnlySuffix(r bool) string {
	if r {
		return ", reduce-only"
	}
	return ""
}
