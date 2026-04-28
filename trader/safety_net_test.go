package main

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Unit tests for the naked-position safety net (T-066).
//
// These tests do NOT hit any real exchange — they use a fake Exchange that
// records calls and returns canned responses. They exercise:
//   (a) leg B reject before leg A fills → no fill on either side, no incident
//   (b) leg B reject after leg A fully fills → close-at-market, incident, alert
//   (c) leg B reject after leg A partially fills → close partial, incident
//   (d) close-at-market itself fails twice → CRITICAL, incident with FAILED
// =============================================================================

// fakeExchange is a hand-rolled stub of the Exchange interface used only by tests.
// It is the simplest possible mock — no external mocking framework — matching the
// pattern of the rest of the codebase (which uses no mock framework either).
type fakeExchange struct {
	mu sync.Mutex

	name string

	// Canned responses for PlaceOrder, consumed in order.
	placeResponses []placeResponse

	// CancelOrder behavior.
	cancelErr error

	// Recorded calls for assertion.
	placeCalls  []OrderRequest
	cancelCalls []string
}

type placeResponse struct {
	res *OrderResult
	err error
}

func (f *fakeExchange) Name() string { return f.name }

func (f *fakeExchange) PlaceOrder(_ context.Context, req OrderRequest) (*OrderResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.placeCalls = append(f.placeCalls, req)
	if len(f.placeResponses) == 0 {
		return nil, errors.New("fakeExchange: no response queued")
	}
	r := f.placeResponses[0]
	f.placeResponses = f.placeResponses[1:]
	return r.res, r.err
}

func (f *fakeExchange) CancelOrder(_ context.Context, orderID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.cancelCalls = append(f.cancelCalls, orderID)
	return f.cancelErr
}

func (f *fakeExchange) GetPositions(_ context.Context) ([]Position, error)  { return nil, nil }
func (f *fakeExchange) GetBalance(_ context.Context, _ string) (*Balance, error) { return nil, nil }
func (f *fakeExchange) SymbolFor(p string) string                           { return p }
func (f *fakeExchange) FeesBps() float64                                    { return 0 }
func (f *fakeExchange) MinBaseQty(_ string) float64                         { return 0 }
func (f *fakeExchange) CloseAllPositions(_ context.Context) (int, error)    { return 0, nil }

func (f *fakeExchange) recordedPlaceCalls() []OrderRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]OrderRequest, len(f.placeCalls))
	copy(out, f.placeCalls)
	return out
}

// newTestStrategy builds a Strategy bound to a temporary SQLite store and a
// nil Telegram reporter (alerts become no-ops). Returns the strategy and a
// helper to read the incident table.
func newTestStrategy(t *testing.T, exchanges map[string]Exchange) (*Strategy, *TradeStore) {
	t.Helper()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "test.db")
	log := zap.NewNop()
	store, err := NewTradeStore(dbPath, log)
	if err != nil {
		t.Fatalf("NewTradeStore: %v", err)
	}
	t.Cleanup(func() {
		store.Close()
		_ = os.Remove(dbPath)
	})
	s := NewStrategy(StrategyConfig{}, exchanges, store, nil, log)
	return s, store
}

func countIncidents(t *testing.T, store *TradeStore) int {
	t.Helper()
	var n int
	err := store.db.QueryRow(`SELECT COUNT(*) FROM naked_position_incidents`).Scan(&n)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("count incidents: %v", err)
	}
	return n
}

func lastIncident(t *testing.T, store *TradeStore) NakedIncident {
	t.Helper()
	row := store.db.QueryRow(`
		SELECT ts, pair, exchange_a, exchange_b, side_a,
		       qty_a_intended, qty_a_filled,
		       leg_b_failure_reason, close_action, close_status,
		       telegram_alert_sent_at
		FROM naked_position_incidents
		ORDER BY id DESC LIMIT 1`)
	var inc NakedIncident
	var ts, alertTS string
	if err := row.Scan(&ts, &inc.Pair, &inc.ExchangeA, &inc.ExchangeB, &inc.SideA,
		&inc.QtyAIntended, &inc.QtyAFilled,
		&inc.LegBFailureReason, &inc.CloseAction, &inc.CloseStatus,
		&alertTS); err != nil {
		t.Fatalf("scan last incident: %v", err)
	}
	inc.Timestamp, _ = time.Parse(time.RFC3339Nano, ts)
	if alertTS != "" {
		inc.TelegramAlertSentAt, _ = time.Parse(time.RFC3339Nano, alertTS)
	}
	return inc
}

// (a) Leg B rejects, leg A also has no fill → no naked exposure, no incident logged.
func TestSafetyNet_LegBRejectBeforeLegAFill(t *testing.T) {
	exchA := &fakeExchange{name: "bitmex"}
	exchB := &fakeExchange{name: "toobit"}
	s, store := newTestStrategy(t, map[string]Exchange{"bitmex": exchA, "toobit": exchB})

	sig := SpreadSignal{
		Pair: "ETH/$", BuyExch: "bitmex", SellExch: "toobit",
		BuySymbol: "ETHUSD", SellSymbol: "ETHUSDT",
	}
	// "Leg A unfilled" — pretend bitmex returned a result with zero fill but no error,
	// and toobit (leg B) rejected. The strategy entry-point only triggers
	// handleNakedPosition when one side has a fill, so this path is "no caller
	// invocation". We simulate by directly calling with naked.filledSize=0.
	naked := nakedLeg{
		exchange: "bitmex", symbol: "ETHUSD", side: SideBuy,
		intendedSize: 1.0, filledSize: 0,
		orderID: "ord-A", orderStatus: "rejected",
	}
	failed := failedLeg{exchange: "toobit", err: errors.New("min size")}
	s.handleNakedPosition(context.Background(), sig, naked, failed)

	if got := len(exchA.recordedPlaceCalls()); got != 0 {
		t.Errorf("expected 0 PlaceOrder calls when leg A has no fill, got %d", got)
	}
	// Status "rejected" is terminal → no cancel attempt.
	if len(exchA.cancelCalls) != 0 {
		t.Errorf("expected 0 cancel calls for terminal status, got %d", len(exchA.cancelCalls))
	}
	// Incident is still recorded for post-mortem visibility, but with NO_NAKED_EXPOSURE.
	if n := countIncidents(t, store); n != 1 {
		t.Fatalf("expected 1 incident row, got %d", n)
	}
	inc := lastIncident(t, store)
	if inc.CloseStatus != "NO_NAKED_EXPOSURE" {
		t.Errorf("expected NO_NAKED_EXPOSURE, got %q", inc.CloseStatus)
	}
	if inc.QtyAFilled != 0 {
		t.Errorf("expected qty_a_filled=0, got %f", inc.QtyAFilled)
	}
}

// (b) Leg B rejects after leg A fully filled → close-at-market placed, incident logged.
func TestSafetyNet_LegBRejectAfterLegAFilled(t *testing.T) {
	exchA := &fakeExchange{
		name: "bitmex",
		placeResponses: []placeResponse{
			// Single response — for the corrective close-at-market call.
			{res: &OrderResult{OrderID: "close-1", FilledSize: 1.0, FilledPrice: 2000, Status: "filled"}},
		},
	}
	exchB := &fakeExchange{name: "toobit"}
	s, store := newTestStrategy(t, map[string]Exchange{"bitmex": exchA, "toobit": exchB})

	sig := SpreadSignal{
		Pair: "ETH/$", BuyExch: "bitmex", SellExch: "toobit",
		BuySymbol: "ETHUSD", SellSymbol: "ETHUSDT",
	}
	naked := nakedLeg{
		exchange: "bitmex", symbol: "ETHUSD", side: SideBuy,
		intendedSize: 1.0, filledSize: 1.0,
		orderID: "ord-A", orderStatus: "filled",
	}
	failed := failedLeg{exchange: "toobit", err: errors.New("ToobitError code=-1100 size below min")}
	s.handleNakedPosition(context.Background(), sig, naked, failed)

	calls := exchA.recordedPlaceCalls()
	if len(calls) != 1 {
		t.Fatalf("expected 1 PlaceOrder (close-at-market), got %d", len(calls))
	}
	close := calls[0]
	if close.Side != SideSell {
		t.Errorf("expected close side=SELL (opposing long), got %v", close.Side)
	}
	if close.Type != OrderTypeMarket {
		t.Errorf("expected market order, got %v", close.Type)
	}
	if !close.ReduceOnly {
		t.Errorf("expected ReduceOnly=true on corrective close")
	}
	if close.Size != 1.0 {
		t.Errorf("expected close size=1.0 (full filled portion), got %f", close.Size)
	}
	// "filled" is terminal → no cancel attempt.
	if len(exchA.cancelCalls) != 0 {
		t.Errorf("expected 0 cancel calls for filled status, got %d", len(exchA.cancelCalls))
	}
	if n := countIncidents(t, store); n != 1 {
		t.Fatalf("expected 1 incident row, got %d", n)
	}
	inc := lastIncident(t, store)
	if inc.CloseStatus != "OK" {
		t.Errorf("expected close_status=OK, got %q", inc.CloseStatus)
	}
	if inc.ExchangeA != "bitmex" || inc.ExchangeB != "toobit" {
		t.Errorf("exchange labels wrong: a=%q b=%q", inc.ExchangeA, inc.ExchangeB)
	}
	if inc.QtyAFilled != 1.0 {
		t.Errorf("expected qty_a_filled=1.0, got %f", inc.QtyAFilled)
	}
}

// (c) Leg B rejects after leg A partially fills → close-at-market for the partial size.
// Status "partial" is non-terminal → cancel attempt is made first.
func TestSafetyNet_LegBRejectAfterLegAPartial(t *testing.T) {
	exchA := &fakeExchange{
		name: "bitmex",
		placeResponses: []placeResponse{
			{res: &OrderResult{OrderID: "close-1", FilledSize: 0.4, FilledPrice: 2000, Status: "filled"}},
		},
	}
	exchB := &fakeExchange{name: "toobit"}
	s, store := newTestStrategy(t, map[string]Exchange{"bitmex": exchA, "toobit": exchB})

	sig := SpreadSignal{
		Pair: "ETH/$", BuyExch: "bitmex", SellExch: "toobit",
		BuySymbol: "ETHUSD", SellSymbol: "ETHUSDT",
	}
	naked := nakedLeg{
		exchange: "bitmex", symbol: "ETHUSD", side: SideBuy,
		intendedSize: 1.0, filledSize: 0.4,
		orderID: "ord-A", orderStatus: "partial",
	}
	failed := failedLeg{exchange: "toobit", status: "rejected"}
	s.handleNakedPosition(context.Background(), sig, naked, failed)

	if len(exchA.cancelCalls) != 1 {
		t.Errorf("expected 1 cancel call (partial is cancelable), got %d", len(exchA.cancelCalls))
	}
	calls := exchA.recordedPlaceCalls()
	if len(calls) != 1 {
		t.Fatalf("expected 1 PlaceOrder (close partial), got %d", len(calls))
	}
	if calls[0].Size != 0.4 {
		t.Errorf("expected close size=0.4 (partial fill), got %f", calls[0].Size)
	}
	if calls[0].Side != SideSell {
		t.Errorf("expected close side=SELL, got %v", calls[0].Side)
	}
	if n := countIncidents(t, store); n != 1 {
		t.Fatalf("expected 1 incident row, got %d", n)
	}
	inc := lastIncident(t, store)
	if inc.CloseStatus != "OK" {
		t.Errorf("expected close_status=OK, got %q", inc.CloseStatus)
	}
	if inc.QtyAFilled != 0.4 {
		t.Errorf("expected qty_a_filled=0.4, got %f", inc.QtyAFilled)
	}
}

// (d) Close-at-market fails twice → status FAILED, incident logged, no panic.
func TestSafetyNet_CloseAtMarketFailsTwice(t *testing.T) {
	exchA := &fakeExchange{
		name: "bitmex",
		placeResponses: []placeResponse{
			{err: errors.New("503 service unavailable")},
			{err: errors.New("503 service unavailable")},
		},
	}
	exchB := &fakeExchange{name: "toobit"}
	s, store := newTestStrategy(t, map[string]Exchange{"bitmex": exchA, "toobit": exchB})

	sig := SpreadSignal{
		Pair: "ETH/$", BuyExch: "bitmex", SellExch: "toobit",
		BuySymbol: "ETHUSD", SellSymbol: "ETHUSDT",
	}
	naked := nakedLeg{
		exchange: "bitmex", symbol: "ETHUSD", side: SideBuy,
		intendedSize: 1.0, filledSize: 1.0,
		orderID: "ord-A", orderStatus: "filled",
	}
	failed := failedLeg{exchange: "toobit", err: errors.New("ToobitError min size")}
	s.handleNakedPosition(context.Background(), sig, naked, failed)

	calls := exchA.recordedPlaceCalls()
	if len(calls) != 2 {
		t.Fatalf("expected exactly 2 PlaceOrder attempts (1 + 1 retry), got %d", len(calls))
	}
	if n := countIncidents(t, store); n != 1 {
		t.Fatalf("expected 1 incident row, got %d", n)
	}
	inc := lastIncident(t, store)
	if inc.CloseStatus != "FAILED" {
		t.Errorf("expected close_status=FAILED, got %q", inc.CloseStatus)
	}
}
