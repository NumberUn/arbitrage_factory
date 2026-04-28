package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Naked-position safety net (T-066)
//
// When a two-leg arbitrage executes and only one leg results in a fill (the
// other leg errored, returned zero fill, or was rejected), the trader is left
// with a naked, un-hedged position on the filled exchange. Production incident
// 2026-04-27 15:04 UTC: BitMEX leg filled long, Toobit leg rejected (size
// below contract minimum) — naked long sat unhedged until accidentally closed.
//
// This module:
//   1. Cancels leg A if its returned status is still cancelable.
//   2. Places an opposing market order (reduce-only) to flatten any filled
//      portion of leg A.
//   3. Retries the close-at-market once on failure.
//   4. Sends a CRITICAL Telegram alert.
//   5. Persists one row to the naked_position_incidents SQLite table.
//
// Per-exchange "place market order" / "cancel order" endpoints are implemented
// in the existing client_*.go files. The safety net only calls the Exchange
// interface (PlaceOrder / CancelOrder), so the documented endpoint URLs live
// where the calls actually go to the wire:
//
//   BitMEX        POST /api/v1/order, DELETE /api/v1/order
//                 https://www.bitmex.com/api/explorer/#!/Order
//                 (see client_bitmex.go)
//   Toobit        POST /api/v1/futures/order, DELETE /api/v1/futures/order
//                 https://toobit-docs.github.io/apidocs/usdt-perpetual/
//                 (see client_toobit.go)
//   BingX swap    POST /openApi/swap/v2/trade/order, DELETE .../order
//                 https://bingx-api.github.io/docs/#/en-us/swapV2/trade-api.html
//                 (see client_bingx.go)
//   dYdX v4       short-term order via custom relay (cancel = DELETE /order)
//                 https://docs.dydx.exchange/api_integration-trading/short_term_orders
//                 (see client_dydx.go)
//
// All four use the same OrderRequest / OrderResult shape on our side. We pass
// ReduceOnly=true on the corrective close so a downstream exchange will not
// accidentally open a new opposing position if the original leg already
// flattened during our retry window.
// =============================================================================

const (
	// Maximum time we wait for a single corrective close-at-market call. Keep
	// it tight so the alert/log surfaces quickly even if the exchange API hangs.
	safetyNetOrderTimeout = 10 * time.Second
)

// nakedLeg describes the surviving (filled) leg whose position must be neutralized.
type nakedLeg struct {
	exchange     string  // exchange name key in Strategy.exchanges (e.g. "bitmex")
	symbol       string  // exchange-native symbol used for the original order
	side         Side    // original leg side: SideBuy means we are long → close with SELL
	intendedSize float64 // base units we tried to trade
	filledSize   float64 // base units actually filled (may be < intendedSize)
	orderID      string  // exchange order id of leg A (may be empty)
	orderStatus  string  // raw status from OrderResult (may be empty)
}

// failedLeg describes leg B (the one that did not fill).
type failedLeg struct {
	exchange string
	err      error  // PlaceOrder error, may be nil if call returned but with zero fill
	status   string // OrderResult.Status if available
}

// handleNakedPosition is the entry point invoked by the strategy when a single
// leg has filled and the other has failed. It must NEVER panic — the trader is
// running live and any bug here costs money. All errors are logged and an
// incident row is always persisted for post-mortem.
func (s *Strategy) handleNakedPosition(ctx context.Context, sig SpreadSignal, naked nakedLeg, failed failedLeg) {
	startTS := time.Now()
	failureReason := failureReasonString(failed)

	s.log.Error("CRITICAL: naked position detected, activating safety net",
		zap.String("pair", sig.Pair),
		zap.String("naked_exch", naked.exchange),
		zap.String("naked_side", string(naked.side)),
		zap.Float64("intended_size", naked.intendedSize),
		zap.Float64("filled_size", naked.filledSize),
		zap.String("failed_exch", failed.exchange),
		zap.String("failure_reason", failureReason),
	)

	exch, ok := s.exchanges[naked.exchange]
	if !ok {
		s.log.Error("safety net: naked exchange not found in registry", zap.String("exchange", naked.exchange))
		s.persistIncident(sig, naked, failureReason, "no-op (exchange missing)", "FAILED", time.Time{})
		return
	}

	closeAction, closeStatus := s.executeSafetyNet(ctx, exch, naked)

	// Always send a high-priority Telegram alert, regardless of close outcome.
	alertSentAt := s.sendNakedAlert(sig, naked, failed, failureReason, closeAction, closeStatus, startTS)

	// Persist incident row for post-mortem. Best-effort: log on failure but don't crash.
	s.persistIncident(sig, naked, failureReason, closeAction, closeStatus, alertSentAt)
}

// executeSafetyNet performs cancel (if applicable) + close-at-market with one retry.
// Returns (close_action_description, close_status).
func (s *Strategy) executeSafetyNet(ctx context.Context, exch Exchange, naked nakedLeg) (string, string) {
	var actions []string

	// Step 1: cancel leg A if status looks cancelable. For market IOC orders this
	// is rare (they resolve immediately) but we keep the path for safety.
	if naked.orderID != "" && isCancelableStatus(naked.orderStatus) {
		cancelCtx, cancel := context.WithTimeout(ctx, safetyNetOrderTimeout)
		err := exch.CancelOrder(cancelCtx, naked.orderID)
		cancel()
		if err != nil {
			s.log.Warn("safety net: cancel leg A failed (continuing to close)",
				zap.String("order_id", naked.orderID),
				zap.Error(err),
			)
			actions = append(actions, fmt.Sprintf("cancel(%s)=ERR:%s", naked.orderID, truncErr(err)))
		} else {
			actions = append(actions, fmt.Sprintf("cancel(%s)=OK", naked.orderID))
		}
	}

	// Step 2: if any base-unit fill exists, close it with an opposing market order.
	if naked.filledSize <= 0 {
		// Nothing filled → no naked exposure. (e.g. cancel succeeded on an
		// unfilled order, or leg A also returned zero fill.)
		if len(actions) == 0 {
			actions = append(actions, "no-op (no fill)")
		}
		return strings.Join(actions, "; "), "NO_NAKED_EXPOSURE"
	}

	closeSide := SideSell
	if naked.side == SideSell {
		closeSide = SideBuy
	}
	closeReq := OrderRequest{
		Symbol:      naked.symbol,
		Side:        closeSide,
		Type:        OrderTypeMarket,
		Size:        naked.filledSize,
		TimeInForce: TifIOC,
		ReduceOnly:  true,
		ClientID:    fmt.Sprintf("safetynet_%d", time.Now().UnixNano()),
	}

	// Try once, retry once on error. Two attempts maximum per spec.
	var lastErr error
	for attempt := 1; attempt <= 2; attempt++ {
		callCtx, cancel := context.WithTimeout(ctx, safetyNetOrderTimeout)
		res, err := exch.PlaceOrder(callCtx, closeReq)
		cancel()
		if err == nil && res != nil && res.FilledSize > 0 {
			actions = append(actions, fmt.Sprintf("close@market attempt=%d filled=%.8f", attempt, res.FilledSize))
			s.log.Warn("safety net: corrective close succeeded",
				zap.String("exchange", naked.exchange),
				zap.String("symbol", naked.symbol),
				zap.String("close_side", string(closeSide)),
				zap.Float64("size", naked.filledSize),
				zap.Float64("filled", res.FilledSize),
				zap.Int("attempt", attempt),
			)
			return strings.Join(actions, "; "), "OK"
		}
		if err != nil {
			lastErr = err
			actions = append(actions, fmt.Sprintf("close@market attempt=%d ERR:%s", attempt, truncErr(err)))
			s.log.Error("safety net: close-at-market attempt failed",
				zap.Int("attempt", attempt),
				zap.String("exchange", naked.exchange),
				zap.Error(err),
			)
		} else {
			// PlaceOrder returned no error but zero fill — treat as failure for retry purposes.
			lastErr = fmt.Errorf("close-at-market returned zero fill")
			actions = append(actions, fmt.Sprintf("close@market attempt=%d zero-fill", attempt))
			s.log.Error("safety net: close-at-market returned zero fill",
				zap.Int("attempt", attempt),
				zap.String("exchange", naked.exchange),
			)
		}
	}

	s.log.Error("CRITICAL: safety net close-at-market failed twice — naked position remains",
		zap.String("exchange", naked.exchange),
		zap.String("symbol", naked.symbol),
		zap.Float64("filled_size", naked.filledSize),
		zap.Error(lastErr),
	)
	return strings.Join(actions, "; "), "FAILED"
}

// sendNakedAlert formats and sends a CRITICAL Telegram alert. Returns the time
// the alert was sent (zero-time on failure).
func (s *Strategy) sendNakedAlert(sig SpreadSignal, naked nakedLeg, failed failedLeg, failureReason, closeAction, closeStatus string, startTS time.Time) time.Time {
	if s.telegram == nil {
		return time.Time{}
	}

	now := time.Now().UTC()
	msg := fmt.Sprintf(
		"🚨 *NAKED POSITION* 🚨\n"+
			"Pair: `%s`\n"+
			"Naked leg: %s on `%s` (side=%s)\n"+
			"Intended: %.8f | Filled: %.8f\n"+
			"Failed leg: `%s` — %s\n"+
			"━━━━━━━━━━━━━━━\n"+
			"Action: %s\n"+
			"Result: *%s*\n"+
			"━━━━━━━━━━━━━━━\n"+
			"Detected: %s\n"+
			"Resolved: %s",
		sig.Pair,
		naked.exchange, naked.exchange, string(naked.side),
		naked.intendedSize, naked.filledSize,
		failed.exchange, failureReason,
		closeAction,
		closeStatus,
		startTS.UTC().Format("2006-01-02 15:04:05"),
		now.Format("2006-01-02 15:04:05"),
	)

	if err := s.telegram.SendCriticalAlert(msg); err != nil {
		s.log.Error("safety net: failed to send Telegram critical alert", zap.Error(err))
		return time.Time{}
	}
	return now
}

// persistIncident records one row to the naked_position_incidents table.
// Safe to call with s.store == nil (no-op).
func (s *Strategy) persistIncident(sig SpreadSignal, naked nakedLeg, failureReason, closeAction, closeStatus string, alertSentAt time.Time) {
	if s.store == nil {
		return
	}
	otherExch := sig.SellExch
	if naked.exchange == sig.SellExch {
		otherExch = sig.BuyExch
	}
	inc := NakedIncident{
		Timestamp:           time.Now(),
		Pair:                sig.Pair,
		ExchangeA:           naked.exchange,
		ExchangeB:           otherExch,
		SideA:               string(naked.side),
		QtyAIntended:        naked.intendedSize,
		QtyAFilled:          naked.filledSize,
		LegBFailureReason:   failureReason,
		CloseAction:         closeAction,
		CloseStatus:         closeStatus,
		TelegramAlertSentAt: alertSentAt,
	}
	if err := s.store.RecordNakedIncident(inc); err != nil {
		s.log.Error("safety net: failed to persist naked-incident row", zap.Error(err))
	}
}

// isCancelableStatus returns true if the order status string suggests the order
// is still working on the exchange and may be cancelable. Conservative: any
// unknown / empty / "new" / "open" / "partial" is treated as possibly cancelable.
// "filled", "cancelled", "rejected", "expired" are terminal.
func isCancelableStatus(status string) bool {
	s := strings.ToLower(strings.TrimSpace(status))
	switch s {
	case "filled", "cancelled", "canceled", "rejected", "expired", "failed":
		return false
	}
	return true
}

// failureReasonString builds a human-readable reason for the failed leg.
func failureReasonString(f failedLeg) string {
	if f.err != nil {
		return truncErr(f.err)
	}
	if f.status != "" {
		return "status=" + f.status
	}
	return "zero-fill (no error)"
}

// truncErr trims very long error strings so Telegram alerts stay readable.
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
