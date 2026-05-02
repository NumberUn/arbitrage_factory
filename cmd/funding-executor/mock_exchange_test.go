package main

import (
	"context"
	"errors"
	"sync"
	"time"
)

// =============================================================================
// Test mocks for Exchange and storeIface.
//
// Mirrors the trader/safety_net_test.go pattern: hand-rolled stubs, no mocking
// framework. Each method records calls so tests can assert on order placement.
// =============================================================================

// orderResp is one queued PlaceMarketOrder response.
type orderResp struct {
	res *OrderResult
	err error
}

// mockExchange implements Exchange with queued responses and recorded calls.
type mockExchange struct {
	mu sync.Mutex

	name string

	// PlaceMarketOrder responses. Two-tier lookup:
	//   1. If placeRespsBySymbol[symbol] has entries, pop FIFO from that.
	//   2. Otherwise pop FIFO from placeResps.
	// This avoids race-conditions in concurrent multi-leg tests.
	placeResps         []orderResp
	placeRespsBySymbol map[string][]orderResp
	placeCalls         []MarketOrder

	// CancelOrder behaviour.
	cancelErr   error
	cancelCalls []string

	// State queried by monitor + open preflight.
	// `positions` lets a test return different states per symbol (3-leg combos).
	// If empty, `position` is returned for any symbol.
	position    *PositionInfo
	positions   map[string]*PositionInfo
	positionErr error

	funding    *FundingInfo
	fundingErr error

	lastPay    *FundingPayment
	lastPayErr error

	// SetLeverage observed calls (test asserts).
	setLeverageCalls []struct {
		Symbol   string
		Leverage int
	}
	setLeverageErr error

	// GetAccountBalance: configurable response for T-092 enriched funding-event
	// notifications. Default `balance` is non-nil with zero amounts so existing
	// tests don't trip on a nil deref. Set `balanceErr` to simulate failures.
	balance    *AccountBalance
	balanceErr error
}

func (m *mockExchange) Name() string { return m.name }

func (m *mockExchange) PlaceMarketOrder(_ context.Context, o MarketOrder) (*OrderResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.placeCalls = append(m.placeCalls, o)
	if m.placeRespsBySymbol != nil {
		if q, ok := m.placeRespsBySymbol[o.Symbol]; ok && len(q) > 0 {
			r := q[0]
			m.placeRespsBySymbol[o.Symbol] = q[1:]
			return r.res, r.err
		}
	}
	if len(m.placeResps) == 0 {
		return nil, errors.New("mockExchange: no placeResp queued")
	}
	r := m.placeResps[0]
	m.placeResps = m.placeResps[1:]
	return r.res, r.err
}

func (m *mockExchange) CancelOrder(_ context.Context, orderID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cancelCalls = append(m.cancelCalls, orderID)
	return m.cancelErr
}

func (m *mockExchange) GetPosition(_ context.Context, symbol string) (*PositionInfo, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.positions != nil {
		if p, ok := m.positions[symbol]; ok {
			return p, m.positionErr
		}
	}
	return m.position, m.positionErr
}

func (m *mockExchange) GetCurrentFunding(_ context.Context, _ string) (*FundingInfo, error) {
	return m.funding, m.fundingErr
}

func (m *mockExchange) GetLastFundingPayment(_ context.Context, _ string) (*FundingPayment, error) {
	return m.lastPay, m.lastPayErr
}

func (m *mockExchange) SetLeverage(_ context.Context, symbol string, leverage int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.setLeverageCalls = append(m.setLeverageCalls, struct {
		Symbol   string
		Leverage int
	}{symbol, leverage})
	return m.setLeverageErr
}

func (m *mockExchange) GetAccountBalance(_ context.Context) (*AccountBalance, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.balanceErr != nil {
		return nil, m.balanceErr
	}
	if m.balance != nil {
		cp := *m.balance
		return &cp, nil
	}
	// Default: small non-zero balance so existing tests don't break and the
	// enriched message has something to render.
	return &AccountBalance{
		Exchange:       m.name,
		TotalEquityUSD: 50,
		FreeUSD:        50,
		Currency:       "USDC",
	}, nil
}

func (m *mockExchange) calls() []MarketOrder {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]MarketOrder, len(m.placeCalls))
	copy(out, m.placeCalls)
	return out
}

// =============================================================================
// mockStore — in-memory storeIface implementation.
// =============================================================================

type mockStore struct {
	mu sync.Mutex

	nextID    int64
	positions map[int64]*ArbPosition
	snaps     []HealthSnapshot
	payments  []FundingPaymentRow

	// Per-position-per-exchange short funding rates (newest first), used by
	// RecentShortFundingRates. Test sets these directly.
	shortRates map[string][]float64

	// Historical mean by (exchange,symbol). Tests set directly.
	histMean map[string]float64

	// T-092: latest live funding rows by "<exchange>:<canonical_symbol>".
	// Tests set directly via setLiveFundingRow().
	liveFunding map[string]liveFundingRow

	// T-125 (bug 3): latest btc_hedger_funding_payments row, set via
	// setBTCHedgerFunding(). nil means "no row yet".
	btcHedgerFunding *liveFundingRow

	// T-091: margin events + partial closes audit.
	marginEvents      []MarginEventRow
	nextMarginEventID int64
	partialCloses     []struct {
		PositionID int64
		Reason     string
		Fraction   float64
		Fees       float64
	}

	// T-100: persisted tier-state rows + payment id sequence.
	nextPaymentID int64
	tierStates    map[int64]TierStateRow
}

// liveFundingRow is a mock funding_rates_live row.
type liveFundingRow struct {
	rate     float64
	interval int
	polledAt time.Time
}

func newMockStore() *mockStore {
	return &mockStore{
		positions:   map[int64]*ArbPosition{},
		shortRates:  map[string][]float64{},
		histMean:    map[string]float64{},
		liveFunding: map[string]liveFundingRow{},
		tierStates:  map[int64]TierStateRow{},
	}
}

// setLiveFundingRow installs a synthetic latest funding_rates_live entry.
func (m *mockStore) setLiveFundingRow(exchange, canonicalSymbol string, rate float64, intervalH int, polledAt time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.liveFunding[exchange+":"+canonicalSymbol] = liveFundingRow{
		rate: rate, interval: intervalH, polledAt: polledAt,
	}
}

func (m *mockStore) LatestLiveFundingRow(_ context.Context, exchange, canonicalSymbol string) (float64, int, time.Time, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.liveFunding[exchange+":"+canonicalSymbol]
	if !ok {
		return 0, 0, time.Time{}, false
	}
	return r.rate, r.interval, r.polledAt, true
}

// setBTCHedgerFunding installs a synthetic latest btc_hedger_funding_payments
// row for testing the bug-3 standing-hedge display line.
func (m *mockStore) setBTCHedgerFunding(rate float64, intervalH int, ts time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.btcHedgerFunding = &liveFundingRow{rate: rate, interval: intervalH, polledAt: ts}
}

func (m *mockStore) LatestBTCHedgerFunding(_ context.Context) (float64, int, time.Time, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.btcHedgerFunding == nil {
		return 0, 0, time.Time{}, false
	}
	return m.btcHedgerFunding.rate, m.btcHedgerFunding.interval, m.btcHedgerFunding.polledAt, true
}

func (m *mockStore) InsertOpeningPosition(_ context.Context, p ArbPosition) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextID++
	p.ID = m.nextID
	p.Status = "opening"
	m.positions[p.ID] = &p
	return p.ID, nil
}

func (m *mockStore) MarkHolding(_ context.Context, id int64, longSize, shortSize, longEntry, shortEntry, entryFees float64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.positions[id]
	if p == nil {
		return errors.New("not found")
	}
	p.Status = "holding"
	p.OpenedAt = time.Now()
	p.LegLongSize = longSize
	p.LegShortSize = shortSize
	p.LegLongEntryPrice = longEntry
	p.LegShortEntryPrice = shortEntry
	p.TotalEntryFeesUSD = entryFees
	return nil
}

func (m *mockStore) MarkClosing(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.positions[id]
	if p == nil {
		return errors.New("not found")
	}
	p.Status = "closing"
	return nil
}

func (m *mockStore) MarkClosed(_ context.Context, id int64, longExit, shortExit, exitFees, realizedPnL float64, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.positions[id]
	if p == nil {
		return errors.New("not found")
	}
	p.Status = "closed"
	p.ClosedAt = time.Now()
	p.LegLongExitPrice = longExit
	p.LegShortExitPrice = shortExit
	p.TotalExitFeesUSD = exitFees
	p.RealizedPnLUSD = realizedPnL
	p.CloseReason = reason
	return nil
}

func (m *mockStore) MarkFailed(_ context.Context, id int64, reason, notes string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.positions[id]
	if p == nil {
		return errors.New("not found")
	}
	p.Status = "failed"
	p.ClosedAt = time.Now()
	p.CloseReason = reason
	p.Notes = notes
	return nil
}

func (m *mockStore) GetPosition(_ context.Context, id int64) (*ArbPosition, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.positions[id]
	if p == nil {
		return nil, errors.New("not found")
	}
	cp := *p
	return &cp, nil
}

func (m *mockStore) ListActivePositions(_ context.Context) ([]ArbPosition, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []ArbPosition
	for _, p := range m.positions {
		if p.Status != "closed" && p.Status != "failed" {
			out = append(out, *p)
		}
	}
	return out, nil
}

func (m *mockStore) ActivePositionForCombo(_ context.Context, combo string) (*ArbPosition, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, p := range m.positions {
		if p.ComboName != combo {
			continue
		}
		switch p.Status {
		case "opening", "holding", "closing":
			cp := *p
			return &cp, nil
		}
	}
	return nil, nil
}

func (m *mockStore) MostRecentClosedPositionForCombo(_ context.Context, combo string) (*ArbPosition, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var latest *ArbPosition
	for _, p := range m.positions {
		if p.ComboName != combo {
			continue
		}
		if p.Status != "closed" && p.Status != "failed" {
			continue
		}
		if latest == nil || p.ClosedAt.After(latest.ClosedAt) {
			latest = p
		}
	}
	if latest == nil {
		return nil, nil
	}
	cp := *latest
	return &cp, nil
}

func (m *mockStore) ListHoldingPositions(_ context.Context) ([]ArbPosition, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []ArbPosition
	for _, p := range m.positions {
		if p.Status == "holding" {
			out = append(out, *p)
		}
	}
	return out, nil
}

func (m *mockStore) InsertHealthSnapshot(_ context.Context, snap HealthSnapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.snaps = append(m.snaps, snap)
	return nil
}

func (m *mockStore) InsertFundingPayment(_ context.Context, p FundingPaymentRow) (int64, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// T-100: defense-in-depth dedup — mirror the prod UNIQUE behaviour so
	// monitor_test cases that re-tick with the same ts don't double-count.
	for _, ex := range m.payments {
		if ex.PositionID == p.PositionID && ex.Exchange == p.Exchange && ex.Ts.Equal(p.Ts) {
			return 0, false, nil
		}
	}
	m.payments = append(m.payments, p)
	m.nextPaymentID++
	if pos := m.positions[p.PositionID]; pos != nil {
		pos.TotalFundingReceivedUSD += p.AmountUSD
	}
	return m.nextPaymentID, true, nil
}

func (m *mockStore) LastFundingPaymentTs(_ context.Context, positionID int64, exchange string) (time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var latest time.Time
	for _, p := range m.payments {
		if p.PositionID == positionID && p.Exchange == exchange && p.Ts.After(latest) {
			latest = p.Ts
		}
	}
	return latest, nil
}

func (m *mockStore) RecentShortFundingRates(_ context.Context, positionID int64, exchange string, n int) ([]float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rates := m.shortRates[exchange]
	if len(rates) > n {
		rates = rates[:n]
	}
	out := make([]float64, len(rates))
	copy(out, rates)
	return out, nil
}

func (m *mockStore) HistoricalFundingMean(_ context.Context, exchange, symbol string) (float64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.histMean[exchange+":"+symbol], nil
}

func (m *mockStore) MarkHoldingHedge(_ context.Context, id int64, hedgeSize, hedgeEntry float64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.positions[id]
	if p == nil {
		return errors.New("not found")
	}
	p.LegHedgeSize = hedgeSize
	p.LegHedgeEntryPrice = hedgeEntry
	return nil
}

func (m *mockStore) SetHedgeExit(_ context.Context, id int64, hedgeExit float64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.positions[id]
	if p == nil {
		return errors.New("not found")
	}
	p.LegHedgeExitPrice = hedgeExit
	return nil
}

func (m *mockStore) RecordPartialClose(_ context.Context, id int64,
	newLong, newShort, newHedge, feesUSD, fraction float64, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	p := m.positions[id]
	if p == nil {
		return errors.New("not found")
	}
	p.LegLongSize = newLong
	p.LegShortSize = newShort
	if p.LegHedgeSize > 0 {
		p.LegHedgeSize = newHedge
	}
	p.PartialCloseCount++
	p.TotalExitFeesUSD += feesUSD
	m.partialCloses = append(m.partialCloses, struct {
		PositionID int64
		Reason     string
		Fraction   float64
		Fees       float64
	}{id, reason, fraction, feesUSD})
	return nil
}

func (m *mockStore) InsertMarginEvent(_ context.Context, e MarginEventRow) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextMarginEventID++
	e.ID = m.nextMarginEventID
	e.Ts = time.Now()
	m.marginEvents = append(m.marginEvents, e)
	return e.ID, nil
}

func (m *mockStore) ResolveMarginEvent(_ context.Context, id int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.marginEvents {
		if m.marginEvents[i].ID == id && m.marginEvents[i].ResolvedAt.IsZero() {
			m.marginEvents[i].ResolvedAt = time.Now()
			return nil
		}
	}
	return nil
}

// =============================================================================
// T-100: persisted tier state + non-terminal listing on the mock store.
// =============================================================================

func (m *mockStore) ListNonTerminalPositions(_ context.Context) ([]ArbPosition, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []ArbPosition
	for _, p := range m.positions {
		if p.Status == "opening" || p.Status == "closing" {
			out = append(out, *p)
		}
	}
	return out, nil
}

func (m *mockStore) LoadActiveTierStates(_ context.Context) ([]TierStateRow, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []TierStateRow
	for posID, r := range m.tierStates {
		p := m.positions[posID]
		if p == nil || p.Status != "holding" {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

func (m *mockStore) UpsertTierState(_ context.Context, r TierStateRow) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tierStates[r.PositionID] = r
	return nil
}

func (m *mockStore) DeleteTierState(_ context.Context, positionID int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.tierStates, positionID)
	return nil
}
