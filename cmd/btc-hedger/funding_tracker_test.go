package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Unit tests for the XBTUSD funding-payment tracker.
//
// fakeFundingBitmex stubs the three BitMEX calls the tracker needs:
// GetLastFundingPayment + GetWalletBalance + GetXBTUSDPosition. We don't go
// through the live HTTP path. Pattern matches fakeBitmex in hedger_test.go.
// =============================================================================

type fakeFundingBitmex struct {
	pay        *FundingPayment
	payErr     error
	wallet     *WalletBalance
	walletErr  error
	position   *PositionInfo
	posErr     error

	calls int // counts GetLastFundingPayment invocations
}

func (f *fakeFundingBitmex) GetLastFundingPayment(_ context.Context, _ string) (*FundingPayment, error) {
	f.calls++
	return f.pay, f.payErr
}
func (f *fakeFundingBitmex) GetWalletBalance(_ context.Context) (*WalletBalance, error) {
	return f.wallet, f.walletErr
}
func (f *fakeFundingBitmex) GetXBTUSDPosition(_ context.Context) (*PositionInfo, error) {
	return f.position, f.posErr
}

// canned snapshot used by all tests where the tracker actually fires.
func canned() *fakeFundingBitmex {
	return &fakeFundingBitmex{
		wallet:   &WalletBalance{XBT: 0.00131, MarkPrice: 76400, USD: 100.05},
		position: &PositionInfo{Symbol: "XBTUSD", CurrentQty: -100, NotionalUSD: -100, MarkPrice: 76400},
	}
}

func mkTracker(t *testing.T, client fundingBitmexAPI, tg *Telegram) *FundingTracker {
	t.Helper()
	return NewFundingTracker(client, tg, nil, 0, zap.NewNop())
}

// mkTrackerWithStore is mkTracker but injects a fake fundingStore so DB
// behaviour can be asserted independently of the BitMEX-side stub.
func mkTrackerWithStore(t *testing.T, client fundingBitmexAPI, tg *Telegram, store fundingStore) *FundingTracker {
	t.Helper()
	return NewFundingTracker(client, tg, store, 0, zap.NewNop())
}

// 1. First poll seeds the cache and does NOT notify (would otherwise blast
// historical funding on every fresh deploy).
func TestFundingTracker_FirstPollSeedsWithoutNotifying(t *testing.T) {
	fb := canned()
	fb.pay = &FundingPayment{
		Ts:            time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC),
		Rate:          0.0001,
		Symbol:        "XBTUSD",
		IntervalHours: 8,
	}
	tr := mkTracker(t, fb, nil)

	tr.pollOnce(context.Background())

	if !tr.seeded {
		t.Fatalf("tracker should be seeded after first poll")
	}
	if !tr.lastTs.Equal(fb.pay.Ts) {
		t.Fatalf("lastTs=%v want=%v", tr.lastTs, fb.pay.Ts)
	}
	if tr.cumulativeUSD != 0 {
		t.Errorf("cumulative=%.4f want 0 on seed", tr.cumulativeUSD)
	}
}

// 2. Second tick with the same Ts as the cache → no notification, cumulative
// stays at zero.
func TestFundingTracker_SameTsNoNotification(t *testing.T) {
	fb := canned()
	ts := time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC)
	fb.pay = &FundingPayment{Ts: ts, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	tr := mkTracker(t, fb, nil)

	tr.pollOnce(context.Background()) // seed
	tr.pollOnce(context.Background()) // same ts

	if tr.cumulativeUSD != 0 {
		t.Errorf("cumulative=%.4f want 0 on duplicate ts", tr.cumulativeUSD)
	}
	if !tr.lastTs.Equal(ts) {
		t.Errorf("lastTs drifted: %v want %v", tr.lastTs, ts)
	}
}

// 3. Strictly newer Ts → notification fires (verified via cumulative update),
// cumulative reflects amount = -currentQty * rate.
func TestFundingTracker_NewerTsNotifiesAndUpdatesCumulative(t *testing.T) {
	fb := canned()
	t1 := time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC)
	t2 := t1.Add(8 * time.Hour)
	fb.pay = &FundingPayment{Ts: t1, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	tr := mkTracker(t, fb, nil)

	tr.pollOnce(context.Background()) // seed at t1

	// Advance the canned payment to t2 with rate 0.0002 (2 bp).
	fb.pay = &FundingPayment{Ts: t2, Rate: 0.0002, Symbol: "XBTUSD", IntervalHours: 8}
	tr.pollOnce(context.Background())

	// currentQty = -100, rate = 0.0002 → amount = -(-100) * 0.0002 = 0.02 USD.
	want := -fb.position.CurrentQty * 0.0002
	if got := tr.cumulativeUSD; got < want-1e-9 || got > want+1e-9 {
		t.Errorf("cumulative=%.6f want %.6f", got, want)
	}
	if !tr.lastTs.Equal(t2) {
		t.Errorf("lastTs=%v want %v", tr.lastTs, t2)
	}
}

// 4. Older Ts (clock skew / API hiccup) → no notification, no state change.
func TestFundingTracker_OlderTsIgnored(t *testing.T) {
	fb := canned()
	t1 := time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC)
	tEarlier := t1.Add(-8 * time.Hour)
	fb.pay = &FundingPayment{Ts: t1, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	tr := mkTracker(t, fb, nil)

	tr.pollOnce(context.Background()) // seed at t1

	fb.pay = &FundingPayment{Ts: tEarlier, Rate: 0.0003, Symbol: "XBTUSD", IntervalHours: 8}
	tr.pollOnce(context.Background())

	if tr.cumulativeUSD != 0 {
		t.Errorf("cumulative=%.4f want 0 on older ts", tr.cumulativeUSD)
	}
	if !tr.lastTs.Equal(t1) {
		t.Errorf("lastTs regressed to %v from %v", tr.lastTs, t1)
	}
}

// 5. Telegram-disabled (nil sender) → no panic, state still updates correctly.
func TestFundingTracker_NilTelegramDoesNotPanic(t *testing.T) {
	fb := canned()
	t1 := time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC)
	t2 := t1.Add(8 * time.Hour)
	fb.pay = &FundingPayment{Ts: t1, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	tr := mkTracker(t, fb, nil) // nil telegram

	tr.pollOnce(context.Background()) // seed

	fb.pay = &FundingPayment{Ts: t2, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	tr.pollOnce(context.Background())

	if tr.cumulativeUSD == 0 {
		t.Fatalf("cumulative not updated; tracker may have panicked silently")
	}
}

// 6. GetLastFundingPayment returning nil (no history yet) → nothing happens,
// not seeded, no cumulative update.
func TestFundingTracker_NilPaymentSkipsCleanly(t *testing.T) {
	fb := canned()
	fb.pay = nil
	tr := mkTracker(t, fb, nil)

	tr.pollOnce(context.Background())

	if tr.seeded {
		t.Errorf("tracker should not be seeded when API returns nil payment")
	}
	if tr.cumulativeUSD != 0 {
		t.Errorf("cumulative=%.4f want 0", tr.cumulativeUSD)
	}
}

// 7. GetLastFundingPayment error → no panic, no state change, ready to retry.
func TestFundingTracker_APIErrorSkipsCleanly(t *testing.T) {
	fb := canned()
	fb.payErr = errors.New("bitmex 503")
	tr := mkTracker(t, fb, nil)

	tr.pollOnce(context.Background())

	if tr.seeded {
		t.Errorf("tracker should not seed on API error")
	}
	if tr.cumulativeUSD != 0 {
		t.Errorf("cumulative=%.4f want 0", tr.cumulativeUSD)
	}
}

// 8. Wallet/position fetch errors during a notification → message still
// formats with <unknown> placeholders, cumulative still updates.
func TestFundingTracker_BalanceFetchFailureFallsBackToUnknown(t *testing.T) {
	fb := canned()
	fb.walletErr = errors.New("xbt wallet 503")
	fb.posErr = errors.New("position 503")
	t1 := time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC)
	t2 := t1.Add(8 * time.Hour)
	fb.pay = &FundingPayment{Ts: t1, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	tr := mkTracker(t, fb, nil)

	tr.pollOnce(context.Background()) // seed

	fb.pay = &FundingPayment{Ts: t2, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	tr.pollOnce(context.Background())

	// currentQty defaults to 0 when posErr fires → amount = 0.
	if tr.cumulativeUSD != 0 {
		t.Errorf("cumulative=%.6f want 0 (no position info)", tr.cumulativeUSD)
	}
	if !tr.lastTs.Equal(t2) {
		t.Errorf("lastTs=%v want %v", tr.lastTs, t2)
	}
}

// 9. formatBTCHedgeFundingMessage smoke test — verify icon/flow flips on sign,
// and unknown placeholders render when wallet/position errors are passed.
func TestFormatBTCHedgeFundingMessage_Variants(t *testing.T) {
	pay := &FundingPayment{
		Ts:            time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC),
		Rate:          0.00005,
		Symbol:        "XBTUSD",
		IntervalHours: 8,
	}
	wallet := &WalletBalance{XBT: 0.00131, MarkPrice: 76400, USD: 100.05}
	pos := &PositionInfo{Symbol: "XBTUSD", CurrentQty: -100, NotionalUSD: -100, MarkPrice: 76400}

	// Positive amount → received + 💰.
	got := formatBTCHedgeFundingMessage(pay, 0.45, 1.23, wallet, nil, pos, nil)
	if !contains(got, "\U0001F4B0") {
		t.Errorf("expected money-bag icon for positive amount, got: %s", got)
	}
	if !contains(got, "(received)") {
		t.Errorf("expected '(received)' for positive amount, got: %s", got)
	}
	if !contains(got, "XBTUSD") {
		t.Errorf("symbol missing from message: %s", got)
	}

	// Negative amount → paid + 📤.
	got = formatBTCHedgeFundingMessage(pay, -0.45, -1.23, wallet, nil, pos, nil)
	if !contains(got, "\U0001F4E4") {
		t.Errorf("expected outbox icon for negative amount, got: %s", got)
	}
	if !contains(got, "(paid)") {
		t.Errorf("expected '(paid)' for negative amount, got: %s", got)
	}

	// Wallet/position errors → <unknown>.
	got = formatBTCHedgeFundingMessage(pay, 0.45, 1.23, nil, errors.New("nope"), nil, errors.New("nope"))
	if !contains(got, "<unknown>") {
		t.Errorf("expected <unknown> placeholder when balances unavailable, got: %s", got)
	}
}

// contains is a tiny helper to keep the assertions readable.
func contains(s, sub string) bool {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return true
		}
	}
	return false
}

// =============================================================================
// fakeFundingStore — minimal in-memory stub for tracker DB-side assertions.
// =============================================================================

type fakeFundingStore struct {
	calls    []HedgeFundingRow
	nextErr  error
	conflict bool // when true, returns inserted=false (UNIQUE conflict)
}

func (f *fakeFundingStore) InsertFundingPayment(_ context.Context, r HedgeFundingRow) (int64, bool, error) {
	f.calls = append(f.calls, r)
	if f.nextErr != nil {
		err := f.nextErr
		f.nextErr = nil
		return 0, false, err
	}
	if f.conflict {
		return 0, false, nil
	}
	return int64(len(f.calls)), true, nil
}

// 10. With a non-nil store, the first NEW (post-seed) observation persists
// exactly one row carrying the expected fields.
func TestFundingTracker_WithStore_PersistsNewObservation(t *testing.T) {
	fb := canned()
	t1 := time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC)
	t2 := t1.Add(8 * time.Hour)
	fb.pay = &FundingPayment{Ts: t1, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	store := &fakeFundingStore{}
	tr := mkTrackerWithStore(t, fb, nil, store)

	tr.pollOnce(context.Background()) // seed — must NOT call store
	if len(store.calls) != 0 {
		t.Fatalf("seed observation should not persist; got %d calls", len(store.calls))
	}

	fb.pay = &FundingPayment{Ts: t2, Rate: 0.0002, Symbol: "XBTUSD", IntervalHours: 8}
	tr.pollOnce(context.Background())

	if got := len(store.calls); got != 1 {
		t.Fatalf("expected exactly 1 store insert, got %d", got)
	}
	row := store.calls[0]
	if !row.Ts.Equal(t2) {
		t.Errorf("row.Ts=%v want %v", row.Ts, t2)
	}
	if row.Symbol != "XBTUSD" {
		t.Errorf("row.Symbol=%q want XBTUSD", row.Symbol)
	}
	if row.Rate != 0.0002 {
		t.Errorf("row.Rate=%v want 0.0002", row.Rate)
	}
	if row.IntervalHours != 8 {
		t.Errorf("row.IntervalHours=%d want 8", row.IntervalHours)
	}
	// currentQty=-100, rate=0.0002 → amount = 0.02
	if row.AmountUSD < 0.0199 || row.AmountUSD > 0.0201 {
		t.Errorf("row.AmountUSD=%v want ~0.02", row.AmountUSD)
	}
	if row.PositionSizeContracts != -100 {
		t.Errorf("row.PositionSizeContracts=%v want -100", row.PositionSizeContracts)
	}
	// Wallet snapshot fields populated from canned wallet (XBT=0.00131, USD=100.05, mark=76400).
	if row.BitmexXBTBalance == nil || *row.BitmexXBTBalance != 0.00131 {
		t.Errorf("row.BitmexXBTBalance=%v want 0.00131", row.BitmexXBTBalance)
	}
	if row.BitmexBalanceUSD == nil || *row.BitmexBalanceUSD != 100.05 {
		t.Errorf("row.BitmexBalanceUSD=%v want 100.05", row.BitmexBalanceUSD)
	}
	if row.MarkPriceXBTUSD == nil || *row.MarkPriceXBTUSD != 76400 {
		t.Errorf("row.MarkPriceXBTUSD=%v want 76400", row.MarkPriceXBTUSD)
	}
	if row.CumulativeUSD < 0.0199 || row.CumulativeUSD > 0.0201 {
		t.Errorf("row.CumulativeUSD=%v want ~0.02", row.CumulativeUSD)
	}
}

// 11. Wallet fetch error → snapshot pointers nil; store still receives the row,
// telegram-less tracker still updates cumulative.
func TestFundingTracker_WithStore_WalletErrorLeavesSnapshotNil(t *testing.T) {
	fb := canned()
	fb.walletErr = errors.New("xbt 503")
	t1 := time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC)
	t2 := t1.Add(8 * time.Hour)
	fb.pay = &FundingPayment{Ts: t1, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	store := &fakeFundingStore{}
	tr := mkTrackerWithStore(t, fb, nil, store)

	tr.pollOnce(context.Background()) // seed
	fb.pay = &FundingPayment{Ts: t2, Rate: 0.0002, Symbol: "XBTUSD", IntervalHours: 8}
	tr.pollOnce(context.Background())

	if len(store.calls) != 1 {
		t.Fatalf("expected exactly 1 store insert, got %d", len(store.calls))
	}
	row := store.calls[0]
	if row.BitmexXBTBalance != nil {
		t.Errorf("row.BitmexXBTBalance should be nil on wallet fetch error, got %v", *row.BitmexXBTBalance)
	}
	if row.BitmexBalanceUSD != nil {
		t.Errorf("row.BitmexBalanceUSD should be nil on wallet fetch error, got %v", *row.BitmexBalanceUSD)
	}
	if row.MarkPriceXBTUSD != nil {
		t.Errorf("row.MarkPriceXBTUSD should be nil on wallet fetch error, got %v", *row.MarkPriceXBTUSD)
	}
}

// 12. UNIQUE conflict from the store (re-run on same crystallization) → no
// panic, tracker logs, in-memory state already advanced.
func TestFundingTracker_WithStore_DuplicateConflict(t *testing.T) {
	fb := canned()
	t1 := time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC)
	t2 := t1.Add(8 * time.Hour)
	fb.pay = &FundingPayment{Ts: t1, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	store := &fakeFundingStore{conflict: true}
	tr := mkTrackerWithStore(t, fb, nil, store)

	tr.pollOnce(context.Background()) // seed
	fb.pay = &FundingPayment{Ts: t2, Rate: 0.0002, Symbol: "XBTUSD", IntervalHours: 8}
	tr.pollOnce(context.Background())

	if len(store.calls) != 1 {
		t.Fatalf("expected 1 store call even on conflict, got %d", len(store.calls))
	}
	if !tr.lastTs.Equal(t2) {
		t.Errorf("lastTs=%v want %v (cache should advance even on duplicate)", tr.lastTs, t2)
	}
}

// 13. Store returning a real error → tracker logs but does not panic.
func TestFundingTracker_WithStore_InsertErrorDoesNotPanic(t *testing.T) {
	fb := canned()
	t1 := time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC)
	t2 := t1.Add(8 * time.Hour)
	fb.pay = &FundingPayment{Ts: t1, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	store := &fakeFundingStore{nextErr: errors.New("connection refused")}
	tr := mkTrackerWithStore(t, fb, nil, store)

	tr.pollOnce(context.Background()) // seed
	fb.pay = &FundingPayment{Ts: t2, Rate: 0.0002, Symbol: "XBTUSD", IntervalHours: 8}
	tr.pollOnce(context.Background())

	if len(store.calls) != 1 {
		t.Fatalf("expected 1 store call, got %d", len(store.calls))
	}
	if !tr.lastTs.Equal(t2) {
		t.Errorf("lastTs=%v want %v", tr.lastTs, t2)
	}
}

// 14. Nil store → tracker still notifies (we already had a no-telegram test;
// this asserts both nil at once and that the seed path doesn't try to insert).
func TestFundingTracker_NilStoreNoDBCall(t *testing.T) {
	fb := canned()
	t1 := time.Date(2026, 4, 30, 8, 0, 0, 0, time.UTC)
	t2 := t1.Add(8 * time.Hour)
	fb.pay = &FundingPayment{Ts: t1, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	tr := mkTrackerWithStore(t, fb, nil, nil) // store nil, telegram nil

	tr.pollOnce(context.Background()) // seed
	fb.pay = &FundingPayment{Ts: t2, Rate: 0.0001, Symbol: "XBTUSD", IntervalHours: 8}
	tr.pollOnce(context.Background())

	if tr.cumulativeUSD == 0 {
		t.Errorf("cumulative should advance even with nil store; got 0")
	}
	if !tr.lastTs.Equal(t2) {
		t.Errorf("lastTs=%v want %v", tr.lastTs, t2)
	}
}
