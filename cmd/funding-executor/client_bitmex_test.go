package main

import (
	"testing"

	"go.uber.org/zap"
)

func mustZapNop() *zap.Logger { return zap.NewNop() }

// =============================================================================
// Unit tests for BitMEX contract-type sizing (T-091).
//
// We don't hit the live API — we install synthetic instrument records in the
// cache via setInstrumentForTest and call contractQtyForOrder directly.
// =============================================================================

func TestContractQty_Inverse(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	inst := &bitmexInstrument{
		Symbol: "XBTUSD", IsInverse: true, IsQuanto: false,
		Multiplier: -100000000, LotSize: 100, SettlCurrency: "XBt",
	}
	b.setInstrumentForTest(inst)
	// Inverse XBTUSD: 0.01 BTC at $80000 → orderQty = 0.01 * 80000 = 800.
	got, err := b.contractQtyForOrder(inst, 0.01, 80000)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != 800 {
		t.Errorf("inverse qty=%f want 800", got)
	}
}

func TestContractQty_QuantoETHUSD(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	inst := &bitmexInstrument{
		Symbol: "ETHUSD", IsInverse: false, IsQuanto: true,
		Multiplier: 100, LotSize: 1, SettlCurrency: "XBt",
	}
	b.setInstrumentForTest(inst)
	// ETHUSD quanto: 0.5 ETH at $2000 → orderQty = 0.5 * 2000 = 1000.
	got, err := b.contractQtyForOrder(inst, 0.5, 2000)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != 1000 {
		t.Errorf("quanto ETHUSD qty=%f want 1000", got)
	}
}

func TestContractQty_QuantoOtherRejected(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	inst := &bitmexInstrument{
		Symbol: "SOLUSD", IsInverse: false, IsQuanto: true,
		Multiplier: 100, LotSize: 1, SettlCurrency: "XBt",
	}
	b.setInstrumentForTest(inst)
	if _, err := b.contractQtyForOrder(inst, 1.0, 100); err == nil {
		t.Errorf("expected rejection for SOLUSD quanto")
	}
}

func TestContractQty_LinearXBTUSDT(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	// XBTUSDT linear: lotSize=100, underlyingToPositionMultiplier=1e6.
	inst := &bitmexInstrument{
		Symbol: "XBTUSDT", IsInverse: false, IsQuanto: false,
		Multiplier: 1, LotSize: 100, UnderlyingToPositionMultiplier: 1e6,
		SettlCurrency: "USDt",
	}
	b.setInstrumentForTest(inst)
	// 0.01 BTC * 1e6 = 10000 native; lot=100 → round 10000/100 = 100 lots → 10000.
	got, err := b.contractQtyForOrder(inst, 0.01, 80000)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != 10000 {
		t.Errorf("linear qty=%f want 10000", got)
	}

	// Tiny size that rounds below one lot → should clamp to one lot (100).
	got, err = b.contractQtyForOrder(inst, 0.00001, 80000)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	if got != 100 {
		t.Errorf("linear min-lot qty=%f want 100", got)
	}
}

func TestContractQty_LinearMissingMultiplier(t *testing.T) {
	b := NewBitMEXClient("", "", 7.5, mustZapNop())
	inst := &bitmexInstrument{
		Symbol: "BAD", IsInverse: false, IsQuanto: false,
		LotSize: 100, // no multiplier
	}
	b.setInstrumentForTest(inst)
	if _, err := b.contractQtyForOrder(inst, 1.0, 100); err == nil {
		t.Errorf("expected error for linear with no multiplier")
	}
}
