package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// btc-hedger — CLI entry point.
//
// Subcommands:
//   run                    daemon: poll every poll-interval, hedge as needed
//   status                 one-shot: print current state, no action taken
//   hedge --dry-run        one-shot: compute and print intended action only
//
// Env vars:
//   BITMEX_API_KEY, BITMEX_API_SECRET                     (required for trading)
//   TELEGRAM_BOT_TOKEN, TELEGRAM_FUNDING_CHAT_ID          (with fallback chain)
//   BTC_HEDGER_THRESHOLD_USD              default 10
//   BTC_HEDGER_COOLDOWN_SECONDS           default 30
//   BTC_HEDGER_POLL_INTERVAL_SECONDS      default 60
//   BTC_HEDGER_MAX_SINGLE_TRADE_USD       default 200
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
	case "run":
		runDaemon(log)
	case "status":
		runStatus(log)
	case "hedge":
		runHedge(log, os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand: %s\n", sub)
		printUsageAndExit()
	}
}

func printUsageAndExit() {
	fmt.Fprintln(os.Stderr, `btc-hedger — standing XBTUSD-short auto-hedger for BitMEX BTC collateral.

Usage:
  btc-hedger run                 # daemon
  btc-hedger status              # one-shot diagnostic, no action
  btc-hedger hedge --dry-run     # one-shot decision preview, no execution`)
	os.Exit(2)
}

func buildHedger(log *zap.Logger) *Hedger {
	cfg := DefaultConfig()
	if v := os.Getenv("BTC_HEDGER_THRESHOLD_USD"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			cfg.ThresholdUSD = f
		}
	}
	if v := os.Getenv("BTC_HEDGER_COOLDOWN_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.Cooldown = time.Duration(n) * time.Second
		}
	}
	if v := os.Getenv("BTC_HEDGER_POLL_INTERVAL_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			cfg.PollInterval = time.Duration(n) * time.Second
		}
	}
	if v := os.Getenv("BTC_HEDGER_MAX_SINGLE_TRADE_USD"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			cfg.MaxSingleTradeUSD = f
		}
	}

	bmKey := os.Getenv("BITMEX_API_KEY")
	bmSecret := os.Getenv("BITMEX_API_SECRET")
	bmFeeBps := 7.5 // BitMEX taker default
	client := NewBitMEXClient(bmKey, bmSecret, bmFeeBps, log)

	tgToken := os.Getenv("TELEGRAM_BOT_TOKEN")
	tgChat := firstNonEmpty(
		os.Getenv("TELEGRAM_FUNDING_CHAT_ID"),
		os.Getenv("TELEGRAM_TRADE_CHAT_ID"),
		os.Getenv("TELEGRAM_CHAT_ID"),
	)
	tg := NewTelegram(tgToken, tgChat, log)

	return NewHedger(cfg, client, tg, log)
}

// runDaemon starts the polling loop. Runs until SIGINT/SIGTERM.
func runDaemon(log *zap.Logger) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	h := buildHedger(log)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sig
		log.Info("shutdown signal received")
		cancel()
	}()

	log.Info("btc-hedger starting",
		zap.Float64("threshold_usd", h.cfg.ThresholdUSD),
		zap.Duration("cooldown", h.cfg.Cooldown),
		zap.Duration("poll_interval", h.cfg.PollInterval),
		zap.Float64("max_single_trade_usd", h.cfg.MaxSingleTradeUSD),
	)
	h.Run(ctx)
	log.Info("btc-hedger stopped")
}

// runStatus prints current wallet + position + computed delta. No order placed.
func runStatus(log *zap.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	h := buildHedger(log)

	wallet, err := h.client.GetWalletBalance(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "GetWalletBalance: %v\n", err)
		os.Exit(1)
	}
	pos, err := h.client.GetXBTUSDPosition(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "GetXBTUSDPosition: %v\n", err)
		os.Exit(1)
	}
	currentShort := 0.0
	if pos.NotionalUSD < 0 {
		currentShort = -pos.NotionalUSD
	}
	delta := wallet.USD - currentShort

	fmt.Printf("BitMEX wallet equity : $%.2f (%.6f XBT @ $%.0f mark)\n",
		wallet.USD, wallet.XBT, wallet.MarkPrice)
	fmt.Printf("XBTUSD position      : %.0f contracts (notional=$%.2f signed)\n",
		pos.CurrentQty, pos.NotionalUSD)
	fmt.Printf("Current short USD    : $%.2f\n", currentShort)
	fmt.Printf("Target short USD     : $%.2f\n", wallet.USD)
	fmt.Printf("Delta (target-cur)   : $%+.2f\n", delta)
	fmt.Printf("Threshold            : $%.2f   Cooldown: %s   Cap: $%.0f\n",
		h.cfg.ThresholdUSD, h.cfg.Cooldown, h.cfg.MaxSingleTradeUSD)
}

// runHedge handles one-shot dry-run: computes action without placing an order.
func runHedge(log *zap.Logger, args []string) {
	fs := flag.NewFlagSet("hedge", flag.ExitOnError)
	dry := fs.Bool("dry-run", false, "compute action only; no order placed")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if !*dry {
		fmt.Fprintln(os.Stderr, "hedge: only --dry-run is supported (live hedging happens via `run`)")
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	h := buildHedger(log)
	res := h.RunOnce(ctx, true)

	fmt.Printf("Wallet USD     : $%.2f\n", res.WalletUSD)
	fmt.Printf("Position USD   : $%+.2f\n", res.PositionUSD)
	fmt.Printf("Current short  : $%.2f\n", res.CurrentShortUSD)
	fmt.Printf("Delta          : $%+.2f\n", res.DeltaUSD)
	fmt.Printf("Action         : %s\n", res.Action)
	if res.OrderUSD > 0 {
		fmt.Printf("Would place    : %.0f contracts XBTUSD\n", res.OrderUSD)
	}
	if res.Err != nil {
		fmt.Printf("Error          : %v\n", res.Err)
	}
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
