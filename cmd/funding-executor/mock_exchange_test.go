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

	// PlaceMarketOrder responses, consumed in FIFO order.
	placeResps []orderResp
	placeCalls []MarketOrder

	// CancelOrder behaviour.
	cancelErr   error
	cancelCalls []string

	// State queried by monitor + open preflight.
	position    *PositionInfo
	positionErr error

	funding    *FundingInfo
	fundingErr error

	lastPay    *FundingPayment
	lastPayErr error
}

func (m *mockExchange) Name() string { return m.name }

func (m *mockExchange) PlaceMarketOrder(_ context.Context, o MarketOrder) (*OrderResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.placeCalls = append(m.placeCalls, o)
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

func (m *mockExchange) GetPosition(_ context.Context, _ string) (*PositionInfo, error) {
	return m.position, m.positionErr
}

func (m *mockExchange) GetCurrentFunding(_ context.Context, _ string) (*FundingInfo, error) {
	return m.funding, m.fundingErr
}

func (m *mockExchange) GetLastFundingPayment(_ context.Context, _ string) (*FundingPayment, error) {
	return m.lastPay, m.lastPayErr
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
}

func newMockStore() *mockStore {
	return &mockStore{
		positions:  map[int64]*ArbPosition{},
		shortRates: map[string][]float64{},
		histMean:   map[string]float64{},
	}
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

func (m *mockStore) InsertFundingPayment(_ context.Context, p FundingPaymentRow) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.payments = append(m.payments, p)
	if pos := m.positions[p.PositionID]; pos != nil {
		pos.TotalFundingReceivedUSD += p.AmountUSD
	}
	return nil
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
