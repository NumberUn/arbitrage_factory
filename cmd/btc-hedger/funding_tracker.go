package main

import (
	"context"
	"fmt"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// XBTUSD funding-payment tracker.
//
// Goal: every time a new funding crystallization lands on the BitMEX XBTUSD
// short, post a Telegram message in the same shape as funding-executor's
// `formatEnrichedFundingMessage`, but with hedge-specific fields (no position
// id / combo / hold-since-open / per-position effective APR — the hedge is
// continuous, not a discrete position).
//
// State (in-memory only, reset on restart):
//   - lastTs:           the ts of the most recent payment we've seen for XBTUSD.
//                       Seeded from the live API on the first poll so a fresh
//                       deploy does NOT blast 24h of historical funding events.
//   - cumulativeUSD:    running sum of payments observed since service start
//                       (signed: + received, - paid).
//
// Ticking: independent goroutine, period BTC_HEDGER_FUNDING_POLL_INTERVAL_SECONDS
// (default 60s). Runs alongside Hedger.Run; both respect ctx cancellation.
// =============================================================================

// fundingBitmexAPI is the subset of BitMEXClient that the tracker calls. Tests
// inject a hand-rolled fake — same pattern as `bitmexAPI` in hedger.go.
type fundingBitmexAPI interface {
	GetLastFundingPayment(ctx context.Context, symbol string) (*FundingPayment, error)
	GetWalletBalance(ctx context.Context) (*WalletBalance, error)
	GetXBTUSDPosition(ctx context.Context) (*PositionInfo, error)
}

// fundingStore is the subset of *Store the tracker calls. Tests inject a
// fakeFundingStore so we don't need a live Postgres in unit tests.
type fundingStore interface {
	InsertFundingPayment(ctx context.Context, r HedgeFundingRow) (int64, bool, error)
}

// FundingTracker polls the BitMEX funding endpoint and notifies on each new
// XBTUSD payment.
type FundingTracker struct {
	client       fundingBitmexAPI
	telegram     *Telegram
	store        fundingStore // nil-safe: when nil, DB writes are skipped
	log          *zap.Logger
	pollInterval time.Duration

	mu             sync.Mutex
	lastTs         time.Time // zero == not seeded yet
	seeded         bool
	cumulativeUSD  float64
}

// NewFundingTracker constructs a tracker. pollInterval must be > 0 in
// production; tests may pass 0 and call ObservePayment directly. store may
// be nil — in that case the tracker only posts to Telegram (no persistence).
func NewFundingTracker(client fundingBitmexAPI, tg *Telegram, store fundingStore, pollInterval time.Duration, log *zap.Logger) *FundingTracker {
	return &FundingTracker{
		client:       client,
		telegram:     tg,
		store:        store,
		log:          log,
		pollInterval: pollInterval,
	}
}

// RunFundingLoop polls the BitMEX funding endpoint every pollInterval and
// notifies on every new XBTUSD crystallization. Returns when ctx is cancelled.
func (f *FundingTracker) RunFundingLoop(ctx context.Context) {
	if f.pollInterval <= 0 {
		f.log.Warn("funding tracker: pollInterval <= 0, loop disabled")
		return
	}
	t := time.NewTicker(f.pollInterval)
	defer t.Stop()
	// First tick immediately so seeding happens at startup, not after a full
	// interval delay.
	f.pollOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			f.pollOnce(ctx)
		}
	}
}

// pollOnce runs a single poll: fetch last payment, observe it, notify if new.
func (f *FundingTracker) pollOnce(ctx context.Context) {
	pay, err := f.client.GetLastFundingPayment(ctx, xbtSymbol)
	if err != nil {
		f.log.Warn("funding tracker: GetLastFundingPayment failed",
			zap.String("symbol", xbtSymbol),
			zap.Error(err))
		return
	}
	if pay == nil {
		f.log.Debug("funding tracker: no payment history yet",
			zap.String("symbol", xbtSymbol))
		return
	}
	f.observePayment(ctx, pay)
}

// observePayment is the core decision: seed cache on first observation (no
// notify), notify on strictly newer ts, ignore stale or equal ts.
//
// Split out for unit testing.
func (f *FundingTracker) observePayment(ctx context.Context, pay *FundingPayment) {
	f.mu.Lock()
	if !f.seeded {
		f.lastTs = pay.Ts
		f.seeded = true
		f.mu.Unlock()
		f.log.Info("funding tracker: seeded from latest payment (no notification)",
			zap.Time("seed_ts", pay.Ts),
			zap.Float64("seed_rate", pay.Rate))
		return
	}
	if !pay.Ts.After(f.lastTs) {
		// Same ts (still the latest, no new crystallization) or older
		// (clock skew / API hiccup). No notification, no state change.
		f.mu.Unlock()
		return
	}
	prevTs := f.lastTs
	f.lastTs = pay.Ts
	f.mu.Unlock()

	// Pull current wallet + position to compute the amount and to render the
	// best-effort balance lines. amount_usd = -currentQty * rate for XBTUSD
	// inverse (1 ct = $1; short→positive amount when rate>0).
	wallet, walletErr := f.client.GetWalletBalance(ctx)
	pos, posErr := f.client.GetXBTUSDPosition(ctx)

	currentQty := 0.0
	if posErr == nil && pos != nil {
		currentQty = pos.CurrentQty
	}
	amountUSD := -currentQty * pay.Rate

	f.mu.Lock()
	f.cumulativeUSD += amountUSD
	cum := f.cumulativeUSD
	f.mu.Unlock()

	f.log.Info("funding tracker: new crystallization",
		zap.String("symbol", pay.Symbol),
		zap.Time("ts", pay.Ts),
		zap.Time("prev_ts", prevTs),
		zap.Float64("rate", pay.Rate),
		zap.Float64("amount_usd", amountUSD),
		zap.Float64("cumulative_usd", cum),
		zap.Float64("current_qty", currentQty),
	)

	// Persist FIRST (audit trail must survive a Telegram outage). Failures
	// here MUST NOT block the Telegram notification — log and continue.
	if f.store != nil {
		row := HedgeFundingRow{
			Ts:                    pay.Ts,
			Symbol:                pay.Symbol,
			Rate:                  pay.Rate,
			IntervalHours:         pay.IntervalHours,
			PositionSizeContracts: currentQty,
			AmountUSD:             amountUSD,
			CumulativeUSD:         cum,
		}
		if walletErr == nil && wallet != nil {
			xbt := wallet.XBT
			row.BitmexXBTBalance = &xbt
			usd := wallet.USD
			row.BitmexBalanceUSD = &usd
			if wallet.MarkPrice > 0 {
				mp := wallet.MarkPrice
				row.MarkPriceXBTUSD = &mp
			}
		}
		_, inserted, err := f.store.InsertFundingPayment(ctx, row)
		if err != nil {
			f.log.Warn("funding tracker: DB insert failed; telegram still sent",
				zap.Error(err))
		} else if !inserted {
			f.log.Info("funding tracker: duplicate (symbol, ts) skipped by DB",
				zap.String("symbol", pay.Symbol),
				zap.Time("ts", pay.Ts))
		}
	}

	if f.telegram == nil {
		return
	}
	msg := formatBTCHedgeFundingMessage(pay, amountUSD, cum, wallet, walletErr, pos, posErr)
	f.telegram.SendNotification(msg)
}

// formatBTCHedgeFundingMessage renders the Telegram body. Adapted from
// funding-executor's formatEnrichedFundingMessage but stripped to hedge-specific
// fields (no position id, no combo, no hold-since-open, no per-position APR).
//
// Best-effort wallet/position rendering: if either fetch errored, write
// "<unknown>" so the notification still goes out.
func formatBTCHedgeFundingMessage(pay *FundingPayment, amountUSD, cumulativeUSD float64,
	wallet *WalletBalance, walletErr error,
	pos *PositionInfo, posErr error,
) string {
	icon := "\U0001F4B0" // 💰 received
	flow := "received"
	if amountUSD < 0 {
		icon = "\U0001F4E4" // 📤 paid
		flow = "paid"
	}

	walletLine := "<unknown>"
	if walletErr == nil && wallet != nil {
		walletLine = fmt.Sprintf("$%.2f (%.5f XBT @ $%.0f mark)",
			wallet.USD, wallet.XBT, wallet.MarkPrice)
	}

	shortLine := "<unknown>"
	if posErr == nil && pos != nil {
		shortUSD := 0.0
		if pos.NotionalUSD < 0 {
			shortUSD = -pos.NotionalUSD
		}
		shortLine = fmt.Sprintf("$%.2f (%.0f contracts)", shortUSD, -pos.CurrentQty)
	}

	return fmt.Sprintf(
		"%s BTC hedge funding — %s (interval %dh)\n"+
			"Rate            : %+.4f%% per period\n"+
			"Amount          : $%+.2f (%s)\n"+
			"─────────────────\n"+
			"Wallet equity    : %s\n"+
			"Net XBTUSD short : %s\n"+
			"─────────────────\n"+
			"Cumulative since service start : $%+.2f",
		icon, pay.Symbol, pay.IntervalHours,
		pay.Rate*100,
		amountUSD, flow,
		walletLine,
		shortLine,
		cumulativeUSD,
	)
}
