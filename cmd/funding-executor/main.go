package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// funding-executor — CLI entry point.
//
// Subcommands:
//   open <combo>  --notional-usd=<N>
//   close <position_id> [--reason=<text>]
//   status
//   monitor
//
// All env vars (POSTGRES_*, BITMEX_*, DYDX_*, TELEGRAM_*) are read by the
// dependency-construction helpers. Logger uses zap production JSON config.
// =============================================================================

func main() {
	if len(os.Args) < 2 {
		printUsageAndExit()
	}
	sub := os.Args[1]

	log, err := zap.NewProduction()
	if err != nil {
		fmt.Fprintf(os.Stderr, "logger init: %v\n", err)
		os.Exit(1)
	}
	defer log.Sync()

	switch sub {
	case "open":
		runOpen(log, os.Args[2:])
	case "close":
		runClose(log, os.Args[2:])
	case "status":
		runStatus(log, os.Args[2:])
	case "monitor":
		runMonitorCmd(log, os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand: %s\n", sub)
		printUsageAndExit()
	}
}

func printUsageAndExit() {
	fmt.Fprintln(os.Stderr, `funding-executor — single-position funding-rate arbitrage executor

Usage:
  funding-executor open <combo> --notional-usd=<N> [--leverage=N]
  funding-executor close <position_id> [--reason=<text>]
  funding-executor status
  funding-executor monitor

Combos:
  dydx-bitmex-eth     2-leg ETH funding-arb (Scenario C, smoke test)
  dydx-bitmex-eth-b   3-leg with BTC hedge on BitMEX (Scenario B)`)
	os.Exit(2)
}

// runOpen parses flags for `open` and dispatches to lifecycle.openPosition.
func runOpen(log *zap.Logger, args []string) {
	fs := flag.NewFlagSet("open", flag.ExitOnError)
	notional := fs.Float64("notional-usd", 0, "capital per leg in USD; the on-exchange notional per leg = notional-usd * leverage")
	leverage := fs.Int("leverage", 1, "position leverage 1..6 (default 1; 6 max)")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if fs.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "open: missing <combo> arg (e.g. dydx-bitmex-eth, dydx-bitmex-eth-b)")
		os.Exit(2)
	}
	combo := fs.Arg(0)
	if *notional <= 0 {
		fmt.Fprintln(os.Stderr, "open: --notional-usd must be > 0")
		os.Exit(2)
	}
	if *leverage < 1 || *leverage > 6 {
		fmt.Fprintf(os.Stderr, "open: --leverage out of range [1,6]: got %d\n", *leverage)
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	deps := mustBuildDeps(ctx, log)
	defer deps.Close()

	id, err := openPosition(ctx, deps, combo, *notional, *leverage)
	if err != nil {
		log.Error("open failed", zap.Error(err))
		os.Exit(1)
	}
	fmt.Printf("opened position id=%d combo=%s notional=%.2f leverage=%d\n",
		id, combo, *notional, *leverage)
}

// runClose parses flags for `close` and dispatches to lifecycle.closePosition.
func runClose(log *zap.Logger, args []string) {
	fs := flag.NewFlagSet("close", flag.ExitOnError)
	reason := fs.String("reason", "manual", "free-form close reason")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if fs.NArg() < 1 {
		fmt.Fprintln(os.Stderr, "close: missing <position_id>")
		os.Exit(2)
	}
	id, err := strconv.ParseInt(fs.Arg(0), 10, 64)
	if err != nil {
		fmt.Fprintf(os.Stderr, "close: invalid position id %q\n", fs.Arg(0))
		os.Exit(2)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	deps := mustBuildDeps(ctx, log)
	defer deps.Close()

	pos, err := deps.store.GetPosition(ctx, id)
	if err != nil {
		log.Error("close: lookup failed", zap.Int64("id", id), zap.Error(err))
		os.Exit(1)
	}
	if err := closePosition(ctx, deps, pos, *reason); err != nil {
		log.Error("close failed", zap.Int64("id", id), zap.Error(err))
		os.Exit(1)
	}
	fmt.Printf("closed position id=%d reason=%s\n", id, *reason)
}

// runStatus prints all non-terminal positions and their current funding rates.
func runStatus(log *zap.Logger, _ []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	deps := mustBuildDeps(ctx, log)
	defer deps.Close()

	rows, err := deps.store.ListActivePositions(ctx)
	if err != nil {
		log.Error("status: list failed", zap.Error(err))
		os.Exit(1)
	}
	if len(rows) == 0 {
		fmt.Println("no active positions")
		return
	}
	fmt.Printf("%-6s %-22s %-9s %-9s %-7s %-9s %-12s %-10s\n",
		"id", "combo", "long", "short", "sym", "status", "notional$", "fund$")
	for _, p := range rows {
		fmt.Printf("%-6d %-22s %-9s %-9s %-7s %-9s %-12.2f %-10.2f\n",
			p.ID, p.ComboName, p.ExchLong, p.ExchShort, p.Symbol,
			p.Status, p.NotionalUSD, p.TotalFundingReceivedUSD)
	}
}

// runMonitorCmd starts the daemon loop. Runs until SIGINT/SIGTERM.
func runMonitorCmd(log *zap.Logger, _ []string) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	deps := mustBuildDeps(ctx, log)
	defer deps.Close()

	// T-097: load + validate auto-config before starting any goroutines so we
	// fail fast on misconfiguration.
	autoCfg := loadAutoConfig()
	if err := autoCfg.validate(); err != nil {
		log.Fatal("invalid auto-config", zap.Error(err))
	}
	logAutoConfig(log, autoCfg)

	// Trap signals so we exit cleanly.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Info("shutdown signal received")
		cancel()
	}()

	log.Info("funding-executor monitor starting")

	// T-100: reconcile any positions stuck in 'opening' / 'closing' BEFORE
	// the monitor and auto-open loops start. Failures are logged + Telegrammed
	// per-row; a top-level error here only happens for catastrophic DB issues.
	if err := reconcileOnStartup(ctx, deps); err != nil {
		log.Error("startup reconcile failed (continuing)", zap.Error(err))
	}

	// T-097: spawn the auto-open loop alongside the existing monitor.
	// It returns immediately if AutoOpenEnabled=false (no goroutine leak).
	autoDone := make(chan struct{})
	go func() {
		defer close(autoDone)
		runAutoOpen(ctx, deps, autoCfg)
	}()

	runMonitor(ctx, deps)

	// Wait for the auto-open goroutine to drain on shutdown.
	<-autoDone
	log.Info("funding-executor monitor stopped")
}

// storeIface is the subset of Store methods used by lifecycle + monitor. The
// real *Store satisfies it; tests inject a mock.
type storeIface interface {
	InsertOpeningPosition(ctx context.Context, p ArbPosition) (int64, error)
	MarkHolding(ctx context.Context, id int64, longSize, shortSize, longEntry, shortEntry, entryFees float64) error
	MarkHoldingHedge(ctx context.Context, id int64, hedgeSize, hedgeEntry float64) error
	MarkClosing(ctx context.Context, id int64) error
	MarkClosed(ctx context.Context, id int64, longExit, shortExit, exitFees, realizedPnL float64, reason string) error
	MarkFailed(ctx context.Context, id int64, reason, notes string) error
	SetHedgeExit(ctx context.Context, id int64, hedgeExit float64) error
	RecordPartialClose(ctx context.Context, id int64, newLong, newShort, newHedge, feesUSD, fraction float64, reason string) error
	GetPosition(ctx context.Context, id int64) (*ArbPosition, error)
	ListActivePositions(ctx context.Context) ([]ArbPosition, error)
	ListHoldingPositions(ctx context.Context) ([]ArbPosition, error)
	ActivePositionForCombo(ctx context.Context, combo string) (*ArbPosition, error)
	MostRecentClosedPositionForCombo(ctx context.Context, combo string) (*ArbPosition, error)
	InsertHealthSnapshot(ctx context.Context, snap HealthSnapshot) error
	InsertFundingPayment(ctx context.Context, p FundingPaymentRow) (int64, bool, error)
	InsertMarginEvent(ctx context.Context, e MarginEventRow) (int64, error)
	ResolveMarginEvent(ctx context.Context, id int64) error
	LastFundingPaymentTs(ctx context.Context, positionID int64, exchange string) (time.Time, error)
	RecentShortFundingRates(ctx context.Context, positionID int64, exchange string, n int) ([]float64, error)
	HistoricalFundingMean(ctx context.Context, exchange, symbol string) (float64, error)
	LatestLiveFundingRow(ctx context.Context, exchange, canonicalSymbol string) (rate float64, intervalH int, polledAt time.Time, ok bool)

	// T-125 (bug 3) — latest btc_hedger_funding_payments row for the
	// standing-hedge funding line in funding-event Telegram messages.
	LatestBTCHedgerFunding(ctx context.Context) (rate float64, intervalH int, ts time.Time, ok bool)

	// T-100 — crash-safe extensions.
	ListNonTerminalPositions(ctx context.Context) ([]ArbPosition, error)
	LoadActiveTierStates(ctx context.Context) ([]TierStateRow, error)
	UpsertTierState(ctx context.Context, r TierStateRow) error
	DeleteTierState(ctx context.Context, positionID int64) error
}

// deps bundles the constructed clients + store + telegram for handlers.
type deps struct {
	store       storeIface
	dydx        Exchange
	bitmex      Exchange
	hyperliquid Exchange // Phase-1: read-only methods only; nil if env not set.
	bingx       Exchange // T-131: read+write client for hl-bingx-sei combo; nil if env not set.
	telegram    *Telegram
	log         *zap.Logger

	// realStore is held only so Close() can release the connection pool. It is
	// the same object as `store` in production; nil in tests.
	realStore *Store
}

// Close releases resources held by the deps bundle.
func (d *deps) Close() {
	if d.realStore != nil {
		d.realStore.Close()
	}
}

// mustBuildDeps reads env vars, constructs all clients, fails fast on missing
// required values. Each subcommand calls this once at startup.
func mustBuildDeps(ctx context.Context, log *zap.Logger) *deps {
	// Postgres — all five vars required.
	pgHost := mustEnv("POSTGRES_HOST")
	pgPort := mustEnv("POSTGRES_PORT")
	pgUser := mustEnv("POSTGRES_USER")
	pgPass := mustEnv("POSTGRES_PASSWORD")
	pgDB := mustEnv("POSTGRES_DB")
	dsn := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=disable",
		pgUser, pgPass, pgHost, pgPort, pgDB)
	store, err := NewStore(ctx, dsn, log)
	if err != nil {
		log.Fatal("postgres connect", zap.Error(err))
	}

	// dYdX — address + relay required for trading; subaccount defaults to 0.
	dydxAddr := os.Getenv("DYDX_ADDRESS")
	dydxRelay := os.Getenv("DYDX_RELAY_URL")
	subN := 0
	if v := os.Getenv("DYDX_SUBACCOUNT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			subN = n
		}
	}
	dydx := NewDYDXClient(dydxAddr, subN, dydxRelay, log)

	// BitMEX — key/secret optional for read-only paths but required for orders.
	bmKey := os.Getenv("BITMEX_API_KEY")
	bmSecret := os.Getenv("BITMEX_API_SECRET")
	bmFeeBps := 7.5 // BitMEX taker default; only used to estimate fees if API omits them.
	bitmex := NewBitMEXClient(bmKey, bmSecret, bmFeeBps, log)

	// Telegram — chat id resolves with fallback chain.
	tgToken := os.Getenv("TELEGRAM_BOT_TOKEN")
	tgChat := firstNonEmpty(
		os.Getenv("TELEGRAM_FUNDING_CHAT_ID"),
		os.Getenv("TELEGRAM_TRADE_CHAT_ID"),
		os.Getenv("TELEGRAM_CHAT_ID"),
	)
	tg := NewTelegram(tgToken, tgChat, log)

	// Hyperliquid — Phase 1 (read-only). Constructed only when both required
	// env vars are present so deploys that don't yet target the hl-bingx-sei
	// combo can keep running unchanged. SignerKey is never logged; only the
	// presence of the env var is reported.
	var hyperliquid Exchange
	hlAddr := os.Getenv("HYPERLIQUID_ACCOUNT_ADDRESS")
	hlKey := os.Getenv("HYPERLIQUID_SIGNER_KEY")
	if hlAddr != "" && hlKey != "" {
		hlURL := os.Getenv("HYPERLIQUID_API_URL")
		// HYPERLIQUID_USE_TESTNET defaults to true (Phase 1 dev runs on testnet).
		// Any non-empty value other than "false"/"0"/"no" keeps testnet on.
		hlUseTestnet := true
		if v := strings.ToLower(strings.TrimSpace(os.Getenv("HYPERLIQUID_USE_TESTNET"))); v == "false" || v == "0" || v == "no" {
			hlUseTestnet = false
		}
		if hlURL == "" {
			if hlUseTestnet {
				hlURL = "https://api.hyperliquid-testnet.xyz"
			} else {
				hlURL = "https://api.hyperliquid.xyz"
			}
		}
		hl, err := NewHyperliquidClient(HyperliquidOpts{
			APIBaseURL:  hlURL,
			AccountAddr: hlAddr,
			SignerKey:   hlKey,
			IsMainnet:   !hlUseTestnet,
		}, log)
		if err != nil {
			log.Fatal("hyperliquid client init", zap.Error(err))
		}
		log.Info("hyperliquid client initialised",
			zap.String("api_url", hlURL),
			zap.Bool("testnet", hlUseTestnet),
			zap.String("account_addr", hlAddr),
		)
		hyperliquid = hl
	}

	// BingX — T-131. Constructed only when both API key + secret are present so
	// deploys that don't yet target the hl-bingx-sei combo can keep running
	// unchanged. Secret is never logged.
	var bingx Exchange
	bxKey := os.Getenv("BINGX_API_KEY")
	bxSecret := os.Getenv("BINGX_API_SECRET")
	if bxKey != "" && bxSecret != "" {
		bx, err := NewBingXClient(BingXOpts{
			APIKey:    bxKey,
			APISecret: bxSecret,
		}, log)
		if err != nil {
			log.Fatal("bingx client init", zap.Error(err))
		}
		log.Info("bingx client initialised")
		bingx = bx
	}

	return &deps{
		store:       store,
		realStore:   store,
		dydx:        dydx,
		bitmex:      bitmex,
		hyperliquid: hyperliquid,
		bingx:       bingx,
		telegram:    tg,
		log:         log,
	}
}

// mustEnv returns os.Getenv or fatals if empty.
func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		fmt.Fprintf(os.Stderr, "missing required env var: %s\n", key)
		os.Exit(1)
	}
	return v
}

// firstNonEmpty returns the first non-empty string in the list.
func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
