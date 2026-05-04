package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Trader entry point
//
// Loads config, creates exchange clients, starts price feeds,
// routes TOB updates to the strategy engine.
// =============================================================================

func main() {
	configPath := flag.String("config", "config.yaml", "Path to config file")
	mode := flag.String("mode", "trade", "Run mode: trade or test")
	flag.Parse()

	// Logger
	log, _ := zap.NewProduction()
	defer log.Sync()

	// Integration test mode
	if *mode == "test" {
		runner := NewTestRunner(log)
		runner.Run()
		return
	}

	// Load config
	cfg, err := LoadConfig(*configPath)
	if err != nil {
		log.Fatal("load config", zap.Error(err))
	}

	// Build exchange clients
	exchanges := make(map[string]Exchange)
	feeds := make(map[string]PriceFeed)

	// Create context for initialization
	initCtx, initCancel := context.WithCancel(context.Background())
	defer initCancel()

	for name, exchCfg := range cfg.Exchanges {
		if !exchCfg.Enabled {
			continue
		}
		key, secret := GetAPIKey(name)

		switch name {
		case "DERIBIT":
			client := NewDeribitClient(key, secret, exchCfg.TakerFee, exchCfg.Symbols, log)
			exchanges["deribit"] = client
			feeds["deribit"] = client
			log.Info("exchange enabled", zap.String("name", "deribit"))

		case "BITMEX":
			client := NewBitMEXClient(key, secret, exchCfg.TakerFee, exchCfg.Symbols, log)
			exchanges["bitmex"] = client
			feeds["bitmex"] = client
			log.Info("exchange enabled", zap.String("name", "bitmex"))

		case "DYDX":
			// dYdX uses address from env, not API key/secret
			address := os.Getenv("DYDX_ADDRESS")
			relayURL := os.Getenv("DYDX_RELAY_URL")
			client := NewDYDXClient(address, 0, relayURL, exchCfg.TakerFee, exchCfg.Symbols, log)
			exchanges["dydx"] = client
			feeds["dydx"] = client
			log.Info("exchange enabled", zap.String("name", "dydx"))

		case "TOOBIT":
			client := NewToobitClient(key, secret, log)
			if exchCfg.TakerFee > 0 {
				client.feeBps = exchCfg.TakerFee
			}
			if err := client.Init(initCtx); err != nil {
				log.Warn("toobit init failed", zap.Error(err))
			}
			exchanges["toobit"] = client
			feeds["toobit"] = client
			log.Info("exchange enabled", zap.String("name", "toobit"))

		case "MEXC":
			client := NewMEXCClient(key, secret, log)
			if exchCfg.TakerFee > 0 {
				client.feeBps = exchCfg.TakerFee
			}
			if err := client.Init(initCtx); err != nil {
				log.Warn("mexc init failed", zap.Error(err))
			}
			exchanges["mexc"] = client
			feeds["mexc"] = client
			log.Info("exchange enabled", zap.String("name", "mexc"))

		case "BINGX":
			client := NewBingXClient(key, secret, log)
			if exchCfg.TakerFee > 0 {
				client.feeBps = exchCfg.TakerFee
			}
			if err := client.Init(initCtx); err != nil {
				log.Warn("bingx init failed", zap.Error(err))
			}
			exchanges["bingx"] = client
			feeds["bingx"] = client
			log.Info("exchange enabled", zap.String("name", "bingx"))

		default:
			log.Warn("unknown exchange in config", zap.String("name", name))
		}
	}

	// Balance snapshot subcommand — emit one NDJSON line per venue to
	// stdout, then exit. Used by scripts/snapshot_balances.sh as the
	// CFO data-pipeline source. Does NOT require ≥ 2 exchanges.
	if *mode == "balance-snapshot" {
		snapCtx, snapCancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer snapCancel()
		os.Exit(RunBalanceSnapshot(snapCtx, exchanges, log))
	}

	if len(exchanges) < 2 {
		log.Fatal("need at least 2 enabled exchanges for arbitrage")
	}

	// Initialize trade store (SQLite)
	store, err := NewTradeStore("trades.db", log)
	if err != nil {
		log.Fatal("init trade store", zap.Error(err))
	}
	defer store.Close()

	// Initialize Telegram reporter
	botToken := cfg.Telegram.BotToken
	if botToken == "" {
		botToken = os.Getenv("TELEGRAM_BOT_TOKEN")
	}
	chatID := cfg.Telegram.ChatID
	if chatID == "" {
		chatID = os.Getenv("TELEGRAM_CHAT_ID")
	}
	// Trade reports go to dedicated trade chat, fallback to general chat
	tradeChatID := os.Getenv("TELEGRAM_TRADE_CHAT_ID")
	if tradeChatID == "" {
		tradeChatID = chatID // fallback to general chat
	}
	telegram := NewTelegramReporter(botToken, tradeChatID, log)

	// Create strategy
	strategy := NewStrategy(cfg.Strategy, exchanges, store, telegram, log)

	// Context with cancellation
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Start price feeds and route to strategy
	var wg sync.WaitGroup
	for exchName, feed := range feeds {
		// Build symbol list for this exchange
		symbols := make([]string, 0, len(cfg.Pairs))
		exch := exchanges[exchName]
		for _, pair := range cfg.Pairs {
			symbols = append(symbols, exch.SymbolFor(pair))
		}

		tobCh, err := feed.Subscribe(ctx, symbols)
		if err != nil {
			log.Fatal("subscribe failed", zap.String("exchange", exchName), zap.Error(err))
		}

		// Build reverse symbol map: exchange symbol → normalized pair
		revMap := make(map[string]string, len(cfg.Pairs))
		for _, pair := range cfg.Pairs {
			revMap[exch.SymbolFor(pair)] = pair
		}

		wg.Add(1)
		go func(name string, ch <-chan TopOfBook, rmap map[string]string) {
			defer wg.Done()
			for tob := range ch {
				pair, ok := rmap[tob.Symbol]
				if !ok {
					continue
				}
				strategy.OnTOBUpdate(ctx, pair, tob)
			}
		}(exchName, tobCh, revMap)

		log.Info("price feed started", zap.String("exchange", exchName), zap.Int("symbols", len(symbols)))
	}

	// Start position balancer (checks every 90s for one-leg exposure)
	balancer := NewBalancer(exchanges, cfg.Pairs, 90*time.Second, log, telegram)
	go balancer.Start(ctx)
	log.Info("position balancer started", zap.Duration("interval", 90*time.Second))

	// Start HTML report scheduler (hourly at :05, daily at 00:05)
	// Reports go to dedicated report chat, fallback to trade chat, then general
	reportChatID := os.Getenv("TELEGRAM_REPORT_CHAT_ID")
	if reportChatID == "" {
		reportChatID = tradeChatID
	}
	reportScheduler := NewReportScheduler(store, exchanges, strategy, balancer, telegram, botToken, reportChatID, log)
	reportScheduler.Start(ctx)
	log.Info("report scheduler started")

	// Start health reporter (balances + positions every 30 min to health chat)
	healthTelegram := NewTelegramReporter(botToken, chatID, log)
	healthReporter := NewHealthReporter(exchanges, healthTelegram, log)
	healthReporter.Start(ctx)
	log.Info("health reporter started", zap.Duration("interval", 3*time.Minute))

	// Wait for shutdown signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Info("shutting down...")
	cancel()
	wg.Wait()
	log.Info("shutdown complete")
}
