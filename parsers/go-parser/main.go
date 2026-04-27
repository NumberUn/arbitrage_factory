package main

import (
	"bytes"
	"compress/flate"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/gorilla/websocket"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/yaml.v3"
)

// =============================================================================
// Main — Parser Orchestrator
//
// Architecture:
//   main goroutine
//     ├── per-exchange goroutine (WebSocket reader)
//     │     └── per-message: CalcEffectiveTOB → BatchWriter.Add
//     ├── BatchWriter flush goroutine (periodic DB writes)
//     ├── Health monitor goroutine (latency tracking, alerts)
//     ├── SelfCheck goroutine (orderbook quality verification)
//     └── Signal handler (graceful shutdown)
// =============================================================================

// globalSelfCheck monitors orderbook quality across all exchanges.
// Initialized in main(), used in parseWebSocket() to observe every emitted orderbook.
var globalSelfCheck *SelfCheck

// globalCrossCheck performs periodic HTTP↔WS orderbook comparison across all exchanges.
// Initialized in main(), parsers register themselves via globalCrossCheck.Register().
var globalCrossCheck *CrossCheck

func main() {
	// --- Logger ---
	logLevel := os.Getenv("LOG_LEVEL")
	var zapLevel zapcore.Level
	switch logLevel {
	case "debug":
		zapLevel = zapcore.DebugLevel
	case "warn":
		zapLevel = zapcore.WarnLevel
	case "error":
		zapLevel = zapcore.ErrorLevel
	default:
		zapLevel = zapcore.InfoLevel
	}

	zapCfg := zap.Config{
		Level:            zap.NewAtomicLevelAt(zapLevel),
		Development:      false,
		Encoding:         "json",
		EncoderConfig:    zap.NewProductionEncoderConfig(),
		OutputPaths:      []string{"stdout"},
		ErrorOutputPaths: []string{"stderr"},
	}
	logger, err := zapCfg.Build()
	if err != nil {
		panic(fmt.Sprintf("failed to init logger: %v", err))
	}
	defer logger.Sync()

	logger.Info("parser starting",
		zap.String("version", "0.1.0"),
		zap.String("log_level", logLevel),
	)

	// --- Load config ---
	// Try Docker path first, then local development path
	configPath := "/app/configs/exchanges.yaml"
	if envPath := os.Getenv("CONFIG_PATH"); envPath != "" {
		configPath = envPath
	} else if _, err := os.Stat(configPath); os.IsNotExist(err) {
		// Fallback for local dev: running from parsers/go-parser/ directory
		configPath = "../../configs/exchanges.yaml"
	}
	config, err := loadConfig(configPath)
	if err != nil {
		logger.Fatal("failed to load config",
			zap.String("path", configPath),
			zap.Error(err),
		)
	}

	// Override from env
	if v := os.Getenv("MIN_DEPTH_USD"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			config.MinDepthUSD = f
		}
	}
	if v := os.Getenv("MAX_INTERNAL_LATENCY_MS"); v != "" {
		if ms, err := strconv.ParseInt(v, 10, 64); err == nil {
			config.MaxInternalLatencyUs = ms * 1000 // convert ms to us
		}
	}

	logger.Info("config loaded",
		zap.Float64("min_depth_usd", config.MinDepthUSD),
		zap.Int64("max_internal_latency_us", config.MaxInternalLatencyUs),
		zap.Int("exchanges", len(config.Exchanges)),
	)

	// --- Context with graceful shutdown ---
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		sig := <-sigChan
		logger.Info("shutdown signal received", zap.String("signal", sig.String()))
		cancel()
	}()

	// --- DRY_RUN mode: no DB or Redis needed ---
	dryRun := os.Getenv("DRY_RUN") == "true"
	if dryRun {
		logger.Info("DRY_RUN mode enabled — no DB/Redis required, snapshots printed to stdout")
	}

	// --- Database + Redis connections (real or dry-run stubs) ---
	var (
		pgConn    AppDB      // interface: ExecBatch + GetExchangeID + Close
		redisConn RedisConn
	)

	if dryRun {
		pgConn = &NullPGConn{slugIDs: DryRunExchangeMap(config.Exchanges)}
		redisConn = &NullRedis{}
	} else {
		dbURL := os.Getenv("DATABASE_URL")
		if dbURL == "" {
			logger.Fatal("DATABASE_URL not set")
		}
		realDB, err := NewPGConn(ctx, dbURL, logger)
		if err != nil {
			logger.Fatal("failed to connect to database", zap.Error(err))
		}
		defer realDB.Close()
		pgConn = realDB

		redisURL := os.Getenv("REDIS_URL")
		if redisURL == "" {
			logger.Fatal("REDIS_URL not set")
		}
		realRedis, err := NewRedisConn(ctx, redisURL, logger)
		if err != nil {
			logger.Fatal("failed to connect to redis", zap.Error(err))
		}
		defer realRedis.Close()
		redisConn = realRedis
	}

	// --- Batch writer ---
	batchSize := config.BatchSize
	if batchSize == 0 {
		batchSize = 100
	}
	flushInterval := config.FlushIntervalMs
	if flushInterval == 0 {
		flushInterval = 1000
	}

	// Build id→slug map for dry-run readable logs
	idToSlug := make(map[int]string)
	if dryRun {
		for slug, id := range DryRunExchangeMap(config.Exchanges) {
			idToSlug[id] = slug
		}
	}

	var writer WriterConn
	if dryRun {
		dw := NewDryRunWriter(logger, idToSlug)
		dw.Start(ctx)
		writer = dw
	} else {
		bw := NewBatchWriter(pgConn, batchSize, flushInterval, config.MaxInternalLatencyUs, logger)
		bw.Start(ctx)
		writer = bw
	}

	// --- Health monitor ---
	healthMon := NewHealthMonitor(redisConn, logger, config.MaxInternalLatencyUs)
	healthMon.Start(ctx)

	// --- Unified pair selection ---
	// Resolve pairs across ALL exchanges before connecting to WebSockets.
	// Ensures common CORE pairs for cross-exchange arbitrage comparison.
	unified := NewUnifiedPairSelector(config, logger)
	resolvedPairs, err := unified.ResolvePairs()
	if err != nil {
		logger.Warn("unified pair selection failed, exchanges will use independent selection", zap.Error(err))
	} else {
		logger.Info("unified pair selection complete")
		// Apply resolved pairs to config
		for i, exchCfg := range config.Exchanges {
			if slugPairs, ok := resolvedPairs[exchCfg.Slug]; ok {
				for mt, pairs := range slugPairs {
					if mktCfg, ok := exchCfg.Markets[mt]; ok {
						mktCfg.Pairs = pairs
						// Switch to resolved mode so connectAndParse won't re-select
						if mktCfg.PairSelection != nil {
							mktCfg.PairSelection.Mode = "resolved"
						}
						config.Exchanges[i].Markets[mt] = mktCfg
					}
				}
			}
		}
	}

	// --- Start SelfCheck monitor (orderbook quality verification) ---
	globalSelfCheck = NewSelfCheck(logger)
	go globalSelfCheck.Start(ctx)

	// --- Start CrossCheck monitor (HTTP↔WS orderbook verification) ---
	globalCrossCheck = NewCrossCheck(logger)
	go globalCrossCheck.Start(ctx)

	// --- Build exchange map and start Telegram reporter ---
	exchangeMap := make(map[int]ExchangeConfig)

	// --- Launch per-exchange parsers ---
	var wg sync.WaitGroup

	skipStatusCheck := os.Getenv("SKIP_STATUS_CHECK") == "1"

	for _, exchCfg := range config.Exchanges {
		exchCfg := exchCfg // capture for goroutine

		// Resolve exchange_id from database (or dry-run map)
		exchangeID, err := pgConn.GetExchangeID(ctx, exchCfg.Slug)
		if err != nil {
			logger.Error("exchange not found in DB, skipping",
				zap.String("slug", exchCfg.Slug),
				zap.Error(err),
			)
			continue
		}

		// Check exchange status in DB (carousel rotation sets 'resting' for disabled)
		if !skipStatusCheck {
			if realPG, ok := pgConn.(*PGConn); ok {
				var status string
				err = realPG.Pool().QueryRow(ctx,
					"SELECT COALESCE(status, 'active') FROM exchanges WHERE id = $1", exchangeID,
				).Scan(&status)
				if err == nil && status != "active" && status != "approved" {
					logger.Info("exchange not active, skipping (carousel rotation)",
						zap.String("slug", exchCfg.Slug),
						zap.String("status", status),
					)
					continue
				}
			}
		}

		// Add to exchange map for telegram reporter
		exchangeMap[exchangeID] = exchCfg

		wg.Add(1)
		go func() {
			defer wg.Done()
			runExchangeParser(ctx, exchCfg, exchangeID, config, writer, healthMon, logger)
		}()
	}

	// --- Start Telegram health reporter ---
	telegramToken := os.Getenv("TELEGRAM_BOT_TOKEN")
	telegramChatID := os.Getenv("TELEGRAM_CHAT_ID")
	if telegramToken != "" && telegramChatID != "" {
		telegramReporter := NewTelegramHealthReporter(healthMon, exchangeMap, telegramToken, telegramChatID, logger)
		telegramReporter.Start(ctx)
		logger.Info("telegram health reporter started",
			zap.String("chat_id", telegramChatID),
		)
	} else {
		logger.Info("telegram health reporter disabled",
			zap.Bool("has_token", telegramToken != ""),
			zap.Bool("has_chat_id", telegramChatID != ""),
		)
	}

	// --- Start hourly arb analyzer ---
	// Reports (hourly/daily scout + HTML) go to dedicated report chat, fallback to trade chat, then general
	reportChatID := os.Getenv("TELEGRAM_REPORT_CHAT_ID")
	if reportChatID == "" {
		reportChatID = os.Getenv("TELEGRAM_TRADE_CHAT_ID")
	}
	if reportChatID == "" {
		reportChatID = telegramChatID
	}
	if telegramToken != "" && telegramChatID != "" && !dryRun {
		realPG := pgConn.(*PGConn)
		arbAnalyzer := NewArbAnalyzer(realPG.Pool(), logger)
		go func() {
			// Run hourly report immediately on startup (DB already has data)
			// Daily report is handled by the separate daily goroutine below
			runArbReport(ctx, arbAnalyzer, telegramToken, reportChatID, logger)

			// Then every hour at HH:02 (2 min past the hour to ensure full hour of data)
			now := time.Now().UTC()
			nextHour := now.Truncate(time.Hour).Add(time.Hour).Add(2 * time.Minute)
			initialDelay := nextHour.Sub(now)

			select {
			case <-ctx.Done():
				return
			case <-time.After(initialDelay):
				runArbReport(ctx, arbAnalyzer, telegramToken, reportChatID, logger)
			}

			ticker := time.NewTicker(time.Hour)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					runArbReport(ctx, arbAnalyzer, telegramToken, reportChatID, logger)
				}
			}
		}()

		// Start daily arb report goroutine — runs on startup + at 00:02 UTC
		go func() {
			// Run daily report on startup (90s delay to let hourly finish first)
			// Hourly runs on startup and typically takes 30-60s on large datasets.
			// Daily must not overlap with hourly to avoid PG contention.
			select {
			case <-ctx.Done():
				return
			case <-time.After(90 * time.Second):
				logger.Info("running daily arb report on startup (for yesterday's data)")
				runDailyArbReport(ctx, arbAnalyzer, telegramToken, reportChatID, logger)
			}

			now := time.Now().UTC()
			// Calculate next 00:02 UTC
			nextDaily := time.Date(now.Year(), now.Month(), now.Day(), 0, 2, 0, 0, time.UTC)
			if now.After(nextDaily) {
				nextDaily = nextDaily.Add(24 * time.Hour)
			}
			initialDelay := nextDaily.Sub(now)
			logger.Info("daily arb report scheduled",
				zap.Duration("initial_delay", initialDelay),
				zap.Time("next_run", nextDaily),
			)

			select {
			case <-ctx.Done():
				return
			case <-time.After(initialDelay):
				runDailyArbReport(ctx, arbAnalyzer, telegramToken, reportChatID, logger)
			}

			ticker := time.NewTicker(24 * time.Hour)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					runDailyArbReport(ctx, arbAnalyzer, telegramToken, reportChatID, logger)
				}
			}
		}()

		logger.Info("hourly arb analyzer started")
	} else {
		logger.Warn("arb analyzer DISABLED",
			zap.Bool("has_telegram_token", telegramToken != ""),
			zap.Bool("has_telegram_chat_id", telegramChatID != ""),
			zap.Bool("dry_run", dryRun),
		)
	}

	// --- Wait for shutdown ---
	<-ctx.Done()
	logger.Info("waiting for parsers to finish...")
	wg.Wait()

	logger.Info("parser shutdown complete",
		zap.Any("writer_stats", writer.GetStats()),
	)
}

// runArbReport executes the hourly arb analysis and sends to Telegram
func runArbReport(ctx context.Context, analyzer *ArbAnalyzer, botToken, chatID string, logger *zap.Logger) {
	logger.Info("running hourly arb report")

	report, err := analyzer.RunHourlyReport(ctx)
	if err != nil {
		logger.Error("failed to run arb report", zap.Error(err))
		return
	}

	report.Location = os.Getenv("SERVER_LOCATION")
	if report.Location == "" {
		report.Location = "Unknown"
	}
	report.ServerLocation = report.Location

	if err := SendArbReport(ctx, report, botToken, chatID, logger); err != nil {
		logger.Error("failed to send arb report to Telegram", zap.Error(err))
	} else {
		logger.Info("hourly arb report sent",
			zap.Int("opportunities", len(report.Opportunities)),
			zap.Int("quality_rows", len(report.Quality)),
		)
	}

	// Send visual HTML report as Telegram document
	func() {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("PANIC in SendScoutHTMLReport", zap.Any("recover", r))
			}
		}()
		logger.Info("sending scout HTML report", zap.String("chatID", chatID))
		if err := SendScoutHTMLReport(ctx, report, botToken, chatID, logger); err != nil {
			logger.Error("failed to send HTML arb report", zap.Error(err))
		} else {
			logger.Info("scout HTML report sent successfully")
		}
	}()
}

// runDailyArbReport executes the daily arb analysis and sends to Telegram
func runDailyArbReport(ctx context.Context, analyzer *ArbAnalyzer, botToken, chatID string, logger *zap.Logger) {
	logger.Info("running daily arb report",
		zap.String("chat_id", chatID),
		zap.Bool("has_bot_token", botToken != ""),
	)

	report, err := analyzer.RunDailyReport(ctx)
	if err != nil {
		logger.Error("failed to run daily arb report", zap.Error(err))
		return
	}

	logger.Info("daily arb report data ready",
		zap.Int("opportunities", len(report.Opportunities)),
		zap.Int("quality_rows", len(report.Quality)),
		zap.Time("period_start", report.PeriodStart),
		zap.Time("period_end", report.PeriodEnd),
	)

	report.Location = os.Getenv("SERVER_LOCATION")
	if report.Location == "" {
		report.Location = "Unknown"
	}
	report.ServerLocation = report.Location

	if err := SendArbReport(ctx, report, botToken, chatID, logger); err != nil {
		logger.Error("failed to send daily arb report to Telegram", zap.Error(err))
	} else {
		logger.Info("daily arb report sent",
			zap.Int("opportunities", len(report.Opportunities)),
			zap.Int("quality_rows", len(report.Quality)),
		)
	}

	// Send visual HTML report as Telegram document
	func() {
		defer func() {
			if r := recover(); r != nil {
				logger.Error("PANIC in SendScoutHTMLReport (daily)", zap.Any("recover", r))
			}
		}()
		logger.Info("sending daily scout HTML report", zap.String("chatID", chatID))
		if err := SendScoutHTMLReport(ctx, report, botToken, chatID, logger); err != nil {
			logger.Error("failed to send daily HTML arb report", zap.Error(err))
		} else {
			logger.Info("daily scout HTML report sent successfully")
		}
	}()
}

// runExchangeParser — main loop for a single exchange
// Handles reconnection, error recovery, health reporting
func runExchangeParser(
	ctx context.Context,
	exchCfg ExchangeConfig,
	exchangeID int,
	config *Config,
	writer WriterConn,
	health *HealthMonitor,
	logger *zap.Logger,
) {
	log := logger.With(
		zap.String("exchange", exchCfg.Slug),
		zap.Int("exchange_id", exchangeID),
	)

	// Select parser implementation
	var parser ExchangeParser
	switch exchCfg.Parser {
	case "binance":
		parser = &BinanceParser{}
	case "binance_futures":
		parser = &BinanceFuturesParser{}
	case "mexc":
		parser = &MEXCParser{}
	case "mexc_futures":
		parser = &MEXCFuturesParser{}
	case "dydx":
		parser = NewDYDXParser()
	case "bitmex":
		parser = NewBitMEXParser()
	case "hyperliquid":
		parser = &HyperliquidPerpParser{}
	case "deribit":
		parser = NewDeribitPerpParser()
	case "coinex":
		parser = &CoinExSpotParser{}
	case "whitebit":
		parser = NewWhiteBITSpotParser()
	case "pionex":
		parser = NewPionexSpotParser()
	case "ascendex":
		parser = NewAscendEXSpotParser()
	case "btse":
		parser = NewBTSESpotParser()
	case "toobit":
		parser = NewToobitSpotParser()
	case "exmo":
		parser = NewEXMOSpotParser()
	case "drift":
		parser = NewDriftPerpParser()
	case "bingx":
		parser = &BingXSpotParser{}
	case "arkham":
		parser = &ArkhamSpotParser{}
	default:
		log.Error("unknown parser type", zap.String("parser", exchCfg.Parser))
		return
	}

	// Register parser with cross-check system
	if globalCrossCheck != nil {
		// Collect all pairs from all market types
		var allPairs []string
		for _, mktCfg := range exchCfg.Markets {
			allPairs = append(allPairs, mktCfg.Pairs...)
		}
		globalCrossCheck.Register(exchCfg.Slug, parserEntry{
			parser:  parser,
			restURL: exchCfg.RestURL,
			pairs:   allPairs,
		})
	}

	log.Info("starting exchange parser with per-market reconnect loops")
	err := connectAndParse(ctx, exchCfg, exchangeID, parser, config, writer, health, log)
	if err != nil {
		log.Error("exchange parser stopped", zap.Error(err))
	}
}

// connectAndParse connects to WebSocket and processes messages
func connectAndParse(
	ctx context.Context,
	exchCfg ExchangeConfig,
	exchangeID int,
	parser ExchangeParser,
	config *Config,
	writer WriterConn,
	health *HealthMonitor,
	log *zap.Logger,
) error {
	// If new Markets structure is used, iterate per market type
	if len(exchCfg.Markets) > 0 {
		var wg sync.WaitGroup
		errChan := make(chan error, len(exchCfg.Markets))

		for marketType, marketCfg := range exchCfg.Markets {
			marketType := marketType // capture for goroutine
			marketCfg := marketCfg

			// Select market-specific parser variant for exchanges with different
			// spot and perp parser types (e.g., BingX, CoinEx, WhiteBIT).
			marketParser := parser
			if marketType == "perp" || marketType == "futures" {
				switch exchCfg.Parser {
				case "bingx":
					marketParser = &BingXPerpParser{}
				case "coinex":
					marketParser = &CoinExFuturesParser{}
				case "whitebit":
					marketParser = NewWhiteBITPerpParser()
				case "ascendex":
					marketParser = NewAscendEXPerpParser()
				case "btse":
					marketParser = NewBTSEPerpParser()
				case "toobit":
					marketParser = NewToobitPerpParser()
				}
			}

			// If pairs were resolved by unified selector, rebuild symbol map
			if marketCfg.PairSelection != nil && marketCfg.PairSelection.Mode == "resolved" {
				exchCfg.SymbolMap = marketParser.BuildSymbolMap(marketCfg.Pairs)
				log.Info("unified pairs active",
					zap.String("market", marketType),
					zap.Int("count", len(marketCfg.Pairs)),
				)
			}

			// Dynamic pair selection: fetch pairs from REST API at startup
			// Note: "resolved" mode means UnifiedPairSelector already set pairs — skip independent selection
			if marketCfg.PairSelection != nil && marketCfg.PairSelection.Mode == "dynamic" {
				restURL := exchCfg.RestURL
				// Futures use a different REST endpoint
				if (marketType == "perp" || marketType == "futures") && exchCfg.Parser == "binance" {
					restURL = "https://fapi.binance.com"
				}

				selector := NewPairSelector(restURL, exchCfg.Parser, marketType, *marketCfg.PairSelection, log)
				selected, err := selector.SelectPairs()
				if err != nil {
					log.Warn("dynamic pair selection failed, using static fallback",
						zap.String("market", marketType),
						zap.Error(err),
					)
					// keep marketCfg.Pairs as-is (static fallback)
				} else {
					marketCfg.Pairs = selected
					// Rebuild symbol_map for dynamically selected pairs
					exchCfg.SymbolMap = marketParser.BuildSymbolMap(selected)
					log.Info("dynamic pairs active",
						zap.String("market", marketType),
						zap.Int("count", len(selected)),
					)
				}
			}

			wg.Add(1)
			go func() {
				defer wg.Done()

				backoff := time.Second
				maxBackoff := 30 * time.Second

				for {
					select {
					case <-ctx.Done():
						return
					default:
					}

					log.Info("connecting market type", zap.String("market", marketType))

					startedAt := time.Now()
					err := connectAndParseMarket(ctx, exchangeID, exchCfg.Slug, marketType, marketCfg, marketParser, exchCfg.Parser, exchCfg.RestURL, config, writer, health, log)
					if err != nil {
						log.Error("market parser disconnected",
							zap.String("market", marketType),
							zap.Error(err),
							zap.Duration("uptime", time.Since(startedAt)),
						)
					}

					// Reset backoff if connection was healthy (lived > 60s)
					if time.Since(startedAt) > 60*time.Second {
						backoff = time.Second
					}

					select {
					case <-ctx.Done():
						return
					case <-time.After(backoff):
						backoff = backoff * 2
						if backoff > maxBackoff {
							backoff = maxBackoff
						}
					}
				}
			}()
		}

		go func() {
			wg.Wait()
			close(errChan)
		}()

		// Wait for all market goroutines to finish. Don't fail-fast:
		// each market type runs independently. A SPOT crash shouldn't kill PERP.
		var lastErr error
		for err := range errChan {
			if err != nil {
				log.Warn("market parser disconnected (other markets continue independently)",
					zap.Error(err),
				)
				lastErr = err
			}
		}
		return lastErr
	}

	// Legacy path: single parser with old-style Pairs/WSURL
	if len(exchCfg.Pairs) == 0 {
		return fmt.Errorf("no pairs configured for exchange %s", exchCfg.Slug)
	}

	wsURL := exchCfg.WSURL
	if wsURL == "" {
		wsURL = parser.GetWSURL()
	}

	// Legacy reconnect loop
	backoff := time.Second
	maxBackoff := 30 * time.Second
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		startedAt := time.Now()
		err := parseWebSocket(ctx, exchangeID, exchCfg.Slug, "default", wsURL, exchCfg.Pairs, parser, config, writer, health, log)
		if err != nil {
			log.Error("parser disconnected", zap.Error(err), zap.Duration("uptime", time.Since(startedAt)))
		}

		if time.Since(startedAt) > 60*time.Second {
			backoff = time.Second
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			backoff = backoff * 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
		}
	}
}

// connectAndParseMarket handles a single market type for an exchange.
// It checks if the parser implements HTTPPoller (REST polling) first,
// then falls back to WebSocket streaming.
func connectAndParseMarket(
	ctx context.Context,
	exchangeID int,
	slug string,
	marketType string,
	marketCfg MarketConfig,
	parser ExchangeParser,
	parserName string,
	restURL string,
	config *Config,
	writer WriterConn,
	health *HealthMonitor,
	log *zap.Logger,
) error {
	log = log.With(zap.String("market_type", marketType))

	if len(marketCfg.Pairs) == 0 {
		return fmt.Errorf("no pairs configured for market type %s", marketType)
	}

	// Determine the appropriate poller/parser for this market type
	var marketParser ExchangeParser
	var httpPoller HTTPPoller

	// Override parser for futures/perp market types
	if marketType == "perp" || marketType == "futures" {
		switch parserName {
		case "binance":
			marketParser = &BinanceFuturesParser{}
		case "mexc":
			marketParser = &MEXCFuturesParser{}
		case "dydx":
			// dYdX is perp-only, main parser is already correct
			marketParser = parser
		case "bitmex":
			// BitMEX is perp-only, main parser is already correct
			marketParser = parser
		case "hyperliquid":
			// Hyperliquid perp uses default parser, spot swapped below
			marketParser = parser
		case "coinex":
			marketParser = &CoinExFuturesParser{}
		case "bingx":
			marketParser = &BingXPerpParser{}
		case "whitebit":
			marketParser = NewWhiteBITPerpParser()
		case "deribit":
			// Deribit default parser is already perp, no swap needed
			marketParser = parser
		case "ascendex":
			marketParser = NewAscendEXPerpParser()
		case "btse":
			marketParser = NewBTSEPerpParser()
		case "toobit":
			marketParser = NewToobitPerpParser()
		case "drift":
			// Drift is perp-only, main parser is already correct
			marketParser = parser
		case "arkham":
			// Arkham uses HTTP polling for perps
			httpPoller = NewArkhamPerpPoller(restURL)
			marketParser = &ArkhamPerpParser{}
		default:
			marketParser = parser
		}
	} else if marketType == "spot" {
		switch parserName {
		case "arkham":
			// Arkham uses HTTP polling for spot
			httpPoller = NewArkhamSpotPoller(restURL)
			marketParser = &ArkhamSpotParser{}
		case "hyperliquid":
			// Hyperliquid spot needs special REST fetch
			marketParser = NewHyperliquidSpotParserWithFetch(restURL, log)
		default:
			marketParser = parser
		}
	} else {
		marketParser = parser
	}

	// If an HTTPPoller is available, use REST polling instead of WebSocket
	if httpPoller != nil {
		log.Info("using HTTP REST polling", zap.String("parser", parserName))
		return parseHTTPPolling(ctx, exchangeID, marketCfg.Pairs, httpPoller, config, writer, health, log)
	}

	// Fall back to WebSocket streaming
	wsURL := marketCfg.WSEndpoint
	if wsURL == "" {
		wsURL = marketParser.GetWSURL()
	}

	return parseWebSocket(ctx, exchangeID, slug, marketType, wsURL, marketCfg.Pairs, marketParser, config, writer, health, log)
}

// parseWebSocket connects to a WebSocket URL and processes depth messages
func parseWebSocket(
	ctx context.Context,
	exchangeID int,
	slug string,
	marketType string,
	wsURL string,
	pairs []string,
	parser ExchangeParser,
	config *Config,
	writer WriterConn,
	health *HealthMonitor,
	log *zap.Logger,
) error {
	// Let the parser embed streams into the URL if it uses combined-stream format
	// (e.g. Binance /stream?streams=...). Other parsers return wsURL unchanged.
	wsURL = parser.BuildStreamURL(wsURL, pairs)

	// Parse URL to validate
	u, err := url.Parse(wsURL)
	if err != nil {
		return fmt.Errorf("invalid ws url: %w", err)
	}

	// Dial WebSocket
	// Create a fresh dialer to avoid mutating the global DefaultDialer.
	dialer := &websocket.Dialer{
		HandshakeTimeout: 10 * time.Second,
	}
	// Enable permessage-deflate (RFC7692) for CoinEx — their v2 WS requires it.
	// V7 had EnableCompression=true but it was globally applied; since V8 it was off.
	// V12: re-enable specifically for CoinEx. If server negotiates it, gorilla
	// handles decompression transparently and we get JSON text frames.
	// For all other exchanges, compression stays OFF (they don't need it).
	switch parser.(type) {
	case *CoinExSpotParser, *CoinExFuturesParser:
		dialer.EnableCompression = true
		fmt.Printf("WS_DIAL: connecting to %s (EnableCompression=true for CoinEx)\n", u.Host+u.Path)
	default:
		fmt.Printf("WS_DIAL: connecting to %s (no EnableCompression)\n", u.Host+u.Path)
	}

	conn, wsResp, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		return fmt.Errorf("dial websocket: %w", err)
	}
	defer conn.Close()

	// Log WS upgrade response headers for compression debugging
	if wsResp != nil {
		ext := wsResp.Header.Get("Sec-WebSocket-Extensions")
		if ext != "" {
			fmt.Printf("WS_UPGRADE: %s extensions=%s\n", u.Host+u.Path, ext)
		} else {
			switch parser.(type) {
			case *CoinExSpotParser, *CoinExFuturesParser:
				fmt.Printf("WS_UPGRADE: %s NO extensions negotiated (CoinEx may send app-level compressed data)\n", u.Host+u.Path)
			}
		}
	}

	log.Info("connected", zap.String("ws_url", u.Host+u.Path))

	// Send SUBSCRIBE messages only when streams are NOT already in the URL.
	// Binance combined-stream endpoint (/stream?streams=...) does not need a
	// SUBSCRIBE message — the streams are baked into the URL at connect time.
	useEmbeddedStreams := u.RawQuery != "" // combined URL has a query string
	if !useEmbeddedStreams {
		subMsg, err := parser.BuildSubscribeMsg(pairs)
		if err != nil {
			return fmt.Errorf("build subscribe msg: %w", err)
		}

		// Some exchanges (e.g. MEXC) require separate subscription messages per pair;
		// these are newline-delimited in the BuildSubscribeMsg output.
		subMsgs := strings.Split(string(subMsg), "\n")
		// Some exchanges (Pionex, EXMO) rate-limit subscription messages.
		// Add a small delay between messages to avoid getting disconnected.
		subDelay := 50 * time.Millisecond
		switch parser.(type) {
		case *PionexSpotParser:
			subDelay = 200 * time.Millisecond // Pionex is particularly sensitive
		case *EXMOSpotParser:
			subDelay = 100 * time.Millisecond
		}
		for i, msg := range subMsgs {
			msg = strings.TrimSpace(msg)
			if msg == "" {
				continue
			}
			if err := conn.WriteMessage(websocket.TextMessage, []byte(msg)); err != nil {
				return fmt.Errorf("write subscribe: %w", err)
			}
			// Debug: log subscription message for exchanges under investigation
			switch parser.(type) {
			case *CoinExSpotParser, *CoinExFuturesParser:
				fmt.Printf("COINEX_SUB: sent: %s\n", msg)
			case *BingXSpotParser, *BingXPerpParser:
				fmt.Printf("BINGX_SUB: sent: %s\n", msg)
			}
			// Throttle between subscription messages (skip delay after last message)
			if i < len(subMsgs)-1 {
				time.Sleep(subDelay)
			}
		}
		log.Debug("subscribed", zap.Strings("pairs", pairs))
	} else {
		log.Debug("using combined stream URL, skipping SUBSCRIBE", zap.Strings("pairs", pairs))
	}

	// Set read deadline and pong handler for connection health.
	// The 60-second deadline is extended every time a message is received so
	// that active streams never time out. A background goroutine also sends
	// periodic WebSocket pings so the server keeps the connection open.
	const readTimeout = 90 * time.Second
	conn.SetReadDeadline(time.Now().Add(readTimeout))
	conn.SetPongHandler(func(string) error {
		conn.SetReadDeadline(time.Now().Add(readTimeout))
		return nil
	})

	// Write-back channel: allows the read loop to request messages be sent
	// back to the server (e.g., Deribit test_request heartbeat response).
	// Buffered to avoid blocking the read loop.
	writeBack := make(chan []byte, 10)

	// Ping goroutine: send keepalive pings every 20 seconds.
	// Some exchanges (MEXC) require application-level JSON pings like {"method":"PING"}
	// in addition to / instead of WebSocket-level ping frames.
	// Also handles write-back messages from the read loop.
	type AppPinger interface {
		BuildPingMsg() []byte
	}
	pingStop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-pingStop:
				return
			case <-ctx.Done():
				return
			case msg := <-writeBack:
				// Send message requested by the read loop (e.g., heartbeat response)
				if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
					log.Debug("write-back failed", zap.Error(err))
					return
				}
			case <-ticker.C:
				// Application-level ping (e.g. MEXC)
				if pinger, ok := parser.(AppPinger); ok {
					if msg := pinger.BuildPingMsg(); msg != nil {
						if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
							log.Debug("app ping failed", zap.Error(err))
							return
						}
					}
				}
				// WebSocket-level ping (always)
				if err := conn.WriteControl(
					websocket.PingMessage,
					nil,
					time.Now().Add(5*time.Second),
				); err != nil {
					log.Debug("ws ping failed", zap.Error(err))
					return
				}
			}
		}
	}()
	defer close(pingStop)

	// Data watchdog (V14): if no depth messages for 60s despite pings/pongs
	// keeping the connection alive, force-close to trigger reconnect.
	// Catches "alive but silent" connections where the WS subscription
	// silently dropped.
	const dataTimeout = 60 * time.Second
	watchdog := NewDataWatchdog(dataTimeout, conn, log)
	watchdog.Start()
	defer watchdog.Stop()

	// Connection tracking for diagnostics + Telegram health Rcon column
	GlobalConnTracker.OnConnect(slug, marketType)
	defer GlobalConnTracker.OnDisconnect(slug, marketType)

	// Debug instrumentation: track processing pipeline performance
	var (
		dbgMsgCount      int64
		dbgTotalParseNs  int64
		dbgTotalCalcNs   int64
		dbgTotalWriteNs  int64
		dbgMaxParseNs    int64
		dbgMaxCalcNs     int64
		dbgMaxWriteNs    int64
		dbgLastReport    = time.Now()
		dbgReportEvery   = 60 * time.Second
	)

	// Message processing loop
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// Read next message
		_, data, err := conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
				log.Warn("ws closed", zap.Error(err))
			}
			return fmt.Errorf("read message: %w", err)
		}

		// Extend read deadline on every received message
		conn.SetReadDeadline(time.Now().Add(readTimeout))
		msgReceivedAt := time.Now()

		// Debug: log first few raw messages per connection for troubleshooting
		if log.Core().Enabled(zapcore.DebugLevel) {
			snippet := string(data)
			if len(snippet) > 300 {
				snippet = snippet[:300] + "..."
			}
			log.Debug("ws raw message", zap.String("data", snippet))
		}

		// Determine which pair this message is for (exchange-specific logic)
		parseStart := time.Now()
		pair, rawOB, err := parseDepthMessage(data, pairs, parser, log, writeBack)
		parseDur := time.Since(parseStart).Nanoseconds()
		if err != nil {
			log.Debug("parse error", zap.Error(err))
			continue
		}

		// Skip non-depth messages
		if rawOB == nil {
			continue
		}

		// Ensure rawOB has required fields
		if rawOB.QuoteAsset == "" {
			rawOB.QuoteAsset = extractQuoteAsset(pair)
		}
		if rawOB.MarketType == "" {
			rawOB.MarketType = parser.GetMarketType()
		}

		// Self-check: observe orderbook quality
		if globalSelfCheck != nil {
			globalSelfCheck.Observe(rawOB)
		}

		// Calculate effective top-of-book
		calcStart := time.Now()
		tob := CalcEffectiveTOB(rawOB, exchangeID, config.MinDepthUSD, config.MaxInternalLatencyUs)
		calcDur := time.Since(calcStart).Nanoseconds()
		tob.QuoteAsset = rawOB.QuoteAsset
		tob.MarketType = rawOB.MarketType

		// Handle empty orderbooks gracefully
		if tob.BidPrice == 0 || tob.AskPrice == 0 {
			log.Info("empty orderbook, skipping", zap.String("pair", pair))
			continue
		}

		// Record in writer and health monitor
		writeStart := time.Now()
		writer.Add(tob)
		writeDur := time.Since(writeStart).Nanoseconds()
		health.RecordLatency(exchangeID, tob.MarketType, tob.LatencyUs)
		watchdog.Kick()
		GlobalConnTracker.OnData(slug, marketType)

		// Debug: detect message queue backlog
		if tob.LatencyUs > 5_000_000 { // > 5 seconds
			log.Warn("PERF_DEBUG: message queue backlog detected",
				zap.Int64("exchange_latency_ms", tob.LatencyUs/1000),
				zap.String("pair", pair),
				zap.Duration("process_time", time.Since(msgReceivedAt)),
			)
		}

		// Update stats
		dbgMsgCount++
		dbgTotalParseNs += parseDur
		dbgTotalCalcNs += calcDur
		dbgTotalWriteNs += writeDur
		if parseDur > dbgMaxParseNs {
			dbgMaxParseNs = parseDur
		}
		if calcDur > dbgMaxCalcNs {
			dbgMaxCalcNs = calcDur
		}
		if writeDur > dbgMaxWriteNs {
			dbgMaxWriteNs = writeDur
		}

		// Periodic reporting
		if time.Since(dbgLastReport) >= dbgReportEvery {
			totalProcessNs := dbgTotalParseNs + dbgTotalCalcNs + dbgTotalWriteNs
			log.Info("PERF_DEBUG: pipeline stats",
				zap.Int64("msg_count", dbgMsgCount),
				zap.Duration("period", time.Since(dbgLastReport)),
				zap.Float64("msg_per_sec", float64(dbgMsgCount)/time.Since(dbgLastReport).Seconds()),
				zap.Int64("avg_parse_us", dbgTotalParseNs/max(dbgMsgCount, 1)/1000),
				zap.Int64("avg_calc_us", dbgTotalCalcNs/max(dbgMsgCount, 1)/1000),
				zap.Int64("avg_write_us", dbgTotalWriteNs/max(dbgMsgCount, 1)/1000),
				zap.Int64("max_parse_us", dbgMaxParseNs/1000),
				zap.Int64("max_calc_us", dbgMaxCalcNs/1000),
				zap.Int64("max_write_us", dbgMaxWriteNs/1000),
				zap.Int64("total_process_us", totalProcessNs/max(dbgMsgCount, 1)/1000),
				zap.Int64("exchange_latency_ms", tob.LatencyUs/1000),
				zap.String("pair", pair),
			)
			// Reset counters
			dbgMsgCount = 0
			dbgTotalParseNs = 0
			dbgTotalCalcNs = 0
			dbgTotalWriteNs = 0
			dbgMaxParseNs = 0
			dbgMaxCalcNs = 0
			dbgMaxWriteNs = 0
			dbgLastReport = time.Now()
		}
	}
}

// parseHTTPPolling polls orderbooks from an HTTP REST API at regular intervals.
// This is an alternative to WebSocket streaming for exchanges like Arkham.
// Launches a goroutine per pair that polls independently.
func parseHTTPPolling(
	ctx context.Context,
	exchangeID int,
	pairs []string,
	poller HTTPPoller,
	config *Config,
	writer WriterConn,
	health *HealthMonitor,
	log *zap.Logger,
) error {
	// Validate we have pairs
	if len(pairs) == 0 {
		return fmt.Errorf("no pairs configured for HTTP polling")
	}

	pollInterval := poller.GetPollInterval()
	if pollInterval == 0 {
		pollInterval = 1 * time.Second
	}

	// Debug instrumentation: track polling pipeline performance
	var (
		dbgMsgCount      int64
		dbgTotalParseNs  int64
		dbgTotalCalcNs   int64
		dbgTotalWriteNs  int64
		dbgMaxParseNs    int64
		dbgMaxCalcNs     int64
		dbgMaxWriteNs    int64
		dbgLastReport    = time.Now()
		dbgReportEvery   = 60 * time.Second
		dbgMutex         sync.Mutex
	)

	// Launch per-pair polling goroutines
	var wg sync.WaitGroup
	errChan := make(chan error, len(pairs))

	for _, pair := range pairs {
		pair := pair // capture for goroutine
		wg.Add(1)

		go func() {
			defer wg.Done()

			ticker := time.NewTicker(pollInterval)
			defer ticker.Stop()

			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					// Fetch orderbook
					parseStart := time.Now()
					rawOB, err := poller.FetchOrderbook(ctx, pair)
					parseDur := time.Since(parseStart).Nanoseconds()

					if err != nil {
						log.Warn("failed to fetch orderbook",
							zap.String("pair", pair),
							zap.Error(err),
						)
						continue
					}

					// Skip nil responses (non-fatal)
					if rawOB == nil {
						continue
					}

					// Ensure rawOB has required fields
					if rawOB.QuoteAsset == "" {
						rawOB.QuoteAsset = extractQuoteAsset(pair)
					}
					if rawOB.MarketType == "" {
						rawOB.MarketType = poller.GetMarketType()
					}

					// Self-check: observe orderbook quality (HTTP polling path)
					if globalSelfCheck != nil {
						globalSelfCheck.Observe(rawOB)
					}

					// Calculate effective top-of-book
					calcStart := time.Now()
					tob := CalcEffectiveTOB(rawOB, exchangeID, config.MinDepthUSD, config.MaxInternalLatencyUs)
					calcDur := time.Since(calcStart).Nanoseconds()
					tob.QuoteAsset = rawOB.QuoteAsset
					tob.MarketType = rawOB.MarketType

					// Handle empty orderbooks gracefully
					if tob.BidPrice == 0 || tob.AskPrice == 0 {
						log.Debug("empty orderbook, skipping",
							zap.String("pair", pair),
						)
						continue
					}

					// Record in writer and health monitor
					writeStart := time.Now()
					writer.Add(tob)
					writeDur := time.Since(writeStart).Nanoseconds()
					health.RecordLatency(exchangeID, tob.MarketType, tob.LatencyUs)

					// Debug: detect high latency
					if tob.LatencyUs > 5_000_000 { // > 5 seconds
						log.Warn("PERF_DEBUG: high latency detected",
							zap.Int64("exchange_latency_ms", tob.LatencyUs/1000),
							zap.String("pair", pair),
						)
					}

					// Update stats (thread-safe)
					dbgMutex.Lock()
					dbgMsgCount++
					dbgTotalParseNs += parseDur
					dbgTotalCalcNs += calcDur
					dbgTotalWriteNs += writeDur
					if parseDur > dbgMaxParseNs {
						dbgMaxParseNs = parseDur
					}
					if calcDur > dbgMaxCalcNs {
						dbgMaxCalcNs = calcDur
					}
					if writeDur > dbgMaxWriteNs {
						dbgMaxWriteNs = writeDur
					}

					// Periodic reporting
					if time.Since(dbgLastReport) >= dbgReportEvery {
						totalProcessNs := dbgTotalParseNs + dbgTotalCalcNs + dbgTotalWriteNs
						log.Info("PERF_DEBUG: HTTP polling stats",
							zap.Int64("msg_count", dbgMsgCount),
							zap.Duration("period", time.Since(dbgLastReport)),
							zap.Float64("msg_per_sec", float64(dbgMsgCount)/time.Since(dbgLastReport).Seconds()),
							zap.Int64("avg_parse_us", dbgTotalParseNs/max(dbgMsgCount, 1)/1000),
							zap.Int64("avg_calc_us", dbgTotalCalcNs/max(dbgMsgCount, 1)/1000),
							zap.Int64("avg_write_us", dbgTotalWriteNs/max(dbgMsgCount, 1)/1000),
							zap.Int64("max_parse_us", dbgMaxParseNs/1000),
							zap.Int64("max_calc_us", dbgMaxCalcNs/1000),
							zap.Int64("max_write_us", dbgMaxWriteNs/1000),
							zap.Int64("total_process_us", totalProcessNs/max(dbgMsgCount, 1)/1000),
							zap.Int64("exchange_latency_ms", tob.LatencyUs/1000),
							zap.String("pair", pair),
						)
						// Reset counters
						dbgMsgCount = 0
						dbgTotalParseNs = 0
						dbgTotalCalcNs = 0
						dbgTotalWriteNs = 0
						dbgMaxParseNs = 0
						dbgMaxCalcNs = 0
						dbgMaxWriteNs = 0
						dbgLastReport = time.Now()
					}
					dbgMutex.Unlock()
				}
			}
		}()
	}

	// Wait for all polling goroutines to finish
	go func() {
		wg.Wait()
		close(errChan)
	}()

	// Collect errors (if any goroutine exits early)
	var lastErr error
	for err := range errChan {
		if err != nil {
			log.Warn("polling goroutine error", zap.Error(err))
			lastErr = err
		}
	}

	return lastErr
}

// parseDepthMessage extracts the pair and parses the depth data
// Returns (pair, rawOrderbook, error)
// If the message is not a depth message, rawOrderbook will be nil (not an error)
func parseDepthMessage(
	data []byte,
	pairs []string,
	parser ExchangeParser,
	log *zap.Logger,
	writeBack chan<- []byte,
) (string, *RawOrderbook, error) {
	// Temporary debug: log raw messages for exchanges under investigation
	switch parser.(type) {
	case *WhiteBITSpotParser, *WhiteBITPerpParser:
		preview := string(data)
		if len(preview) > 500 {
			preview = preview[:500]
		}
		fmt.Printf("WHITEBIT_RAW: %s\n", preview)
	case *CoinExSpotParser, *CoinExFuturesParser:
		preview := string(data)
		if len(preview) > 500 {
			preview = preview[:500]
		}
		fmt.Printf("COINEX_RAW: %s\n", preview)
	case *DeribitPerpParser:
		preview := string(data)
		if len(preview) > 500 {
			preview = preview[:500]
		}
		fmt.Printf("DERIBIT_RAW: %s\n", preview)
	case *BingXSpotParser, *BingXPerpParser:
		// Log first bytes as hex + text for BingX debugging
		hexPreview := ""
		if len(data) >= 4 {
			hexPreview = fmt.Sprintf("[%02x %02x %02x %02x]", data[0], data[1], data[2], data[3])
		}
		textPreview := string(data)
		if len(textPreview) > 200 {
			textPreview = textPreview[:200]
		}
		fmt.Printf("BINGX_RAW: len=%d hex=%s text=%s\n", len(data), hexPreview, textPreview)
	}

	// Step 0: BingX plain-text "Ping" keepalive — respond with "Pong" via writeBack.
	// BingX sends uncompressed text "Ping" periodically. Without a "Pong" response,
	// the server disconnects after ~60 seconds, killing both spot and perp streams.
	if trimmed := bytes.TrimSpace(data); len(trimmed) == 4 && string(trimmed) == "Ping" {
		select {
		case writeBack <- []byte("Pong"):
			// Successfully queued Pong response
		default:
			fmt.Printf("BINGX_PING: WARNING write-back channel full, dropped Pong\n")
		}
		return "", nil, nil
	}

	// Step 1: Try Binance combined stream format: {"stream":"btcusdt@depth20@100ms","data":{...}}
	var combined struct {
		Stream string          `json:"stream"`
		Data   json.RawMessage `json:"data"`
	}

	if err := json.Unmarshal(data, &combined); err == nil && combined.Stream != "" {
		pair := extractPairFromStream(combined.Stream, pairs, parser)
		if pair == "" {
			return "", nil, nil
		}
		rawOB, err := parser.ParseMessage(combined.Data, pair)
		return pair, rawOB, err
	}

	// Step 2: Try MEXC-style format: {"channel":"...", "symbol":"BTCUSDT", "data":{...}}
	var symbolMsg struct {
		Symbol string `json:"symbol"`
	}
	if err := json.Unmarshal(data, &symbolMsg); err == nil && symbolMsg.Symbol != "" {
		// Map native symbol to canonical pair
		pair := ""
		nativeSymbol := symbolMsg.Symbol
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == nativeSymbol {
				pair = p
				break
			}
		}
		if pair == "" {
			// Unknown symbol, skip
			return "", nil, nil
		}
		rawOB, err := parser.ParseMessage(data, pair)
		return pair, rawOB, err
	}

	// Step 3: Try dYdX-style format: {"type":"channel_data","id":"BTC-USD",...}
	var dydxMsg struct {
		Type string `json:"type"`
		ID   string `json:"id"` // dYdX: "BTC-USD"
	}
	if err := json.Unmarshal(data, &dydxMsg); err == nil && dydxMsg.ID != "" {
		// Map native symbol (e.g. "BTC-USD") to canonical pair (e.g. "BTC/USD")
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == dydxMsg.ID {
				rawOB, err := parser.ParseMessage(data, p)
				return p, rawOB, err
			}
		}
		// Unknown symbol — might be a subscription ack for a valid pair
		// Fall through to step 5 to let parser handle it
	}

	// Step 3b: Hyperliquid-style format: {"channel":"l2Book","data":{"coin":"BTC",...}}
	var hlMsg struct {
		Channel string `json:"channel"`
		Data    struct {
			Coin string `json:"coin"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &hlMsg); err == nil && hlMsg.Channel == "l2Book" && hlMsg.Data.Coin != "" {
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == hlMsg.Data.Coin {
				rawOB, err := parser.ParseMessage(data, p)
				return p, rawOB, err
			}
		}
		// Unknown coin symbol, skip
		return "", nil, nil
	}

	// Step 3c: Deribit JSON-RPC subscription format: {"jsonrpc":"2.0","method":"subscription","params":{"channel":"book.BTC-PERPETUAL...","data":{...}}}
	var deribitMsg struct {
		Jsonrpc string `json:"jsonrpc"`
		Method  string `json:"method"`
		Params  struct {
			Channel string `json:"channel"`
		} `json:"params"`
	}
	if err := json.Unmarshal(data, &deribitMsg); err == nil && deribitMsg.Jsonrpc == "2.0" {
		if deribitMsg.Method == "subscription" && strings.HasPrefix(deribitMsg.Params.Channel, "book.") {
			// Extract instrument from channel: "book.BTC-PERPETUAL.100ms" or "book.SOL_USDC-PERPETUAL.100ms"
			parts := strings.Split(deribitMsg.Params.Channel, ".")
			if len(parts) >= 2 {
				instrument := parts[1]
				for _, p := range pairs {
					if parser.GetPairSymbol(p) == instrument {
						rawOB, err := parser.ParseMessage(data, p)
						return p, rawOB, err
					}
				}
			}
			return "", nil, nil
		}
		// Handle Deribit test_request heartbeat — MUST respond with public/test
		// Without this response, Deribit silently stops sending subscription data.
		if deribitMsg.Method == "heartbeat" {
			// Check if it's a test_request (not just an informational heartbeat)
			var fullMsg struct {
				Params struct {
					Type string `json:"type"`
				} `json:"params"`
			}
			if json.Unmarshal(data, &fullMsg) == nil && fullMsg.Params.Type == "test_request" {
				testResp, _ := json.Marshal(map[string]interface{}{
					"jsonrpc": "2.0",
					"id":      9998,
					"method":  "public/test",
					"params":  map[string]interface{}{},
				})
				// Send response via write-back channel (non-blocking)
				select {
				case writeBack <- testResp:
					fmt.Printf("DERIBIT_RPC: responded to test_request with public/test\n")
				default:
					fmt.Printf("DERIBIT_RPC: WARNING write-back channel full, dropped test response\n")
				}
			} else {
				fmt.Printf("DERIBIT_RPC: heartbeat (type=%s)\n", fullMsg.Params.Type)
			}
			return "", nil, nil
		}

		// Other Deribit JSON-RPC messages (subscription ack, ping response, etc.)
		// Log with fmt.Printf for guaranteed output (not filtered by log level)
		preview := string(data)
		if len(preview) > 500 {
			preview = preview[:500]
		}
		fmt.Printf("DERIBIT_RPC: method=%s data=%s\n", deribitMsg.Method, preview)
		return "", nil, nil
	}

	// Step 3d: CoinEx format: {"method":"depth.update","data":{"market":"BTCUSDT",...}}
	var coinexMsg struct {
		Method string `json:"method"`
		Data   struct {
			Market string `json:"market"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &coinexMsg); err == nil && coinexMsg.Method == "depth.update" && coinexMsg.Data.Market != "" {
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == coinexMsg.Data.Market {
				rawOB, err := parser.ParseMessage(data, p)
				return p, rawOB, err
			}
		}
		return "", nil, nil
	}

	// Step 3e: WhiteBIT format: {"method":"depth_update","params":[bool, {data}, "BTC_USDT"]}
	// WhiteBIT docs specify 3 params, but handle 2-param case defensively.
	var whitebitMsg struct {
		Method string            `json:"method"`
		Params []json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(data, &whitebitMsg); err == nil && whitebitMsg.Method == "depth_update" && len(whitebitMsg.Params) >= 2 {
		var matchedPair string

		// Try to extract market name from 3rd param
		if len(whitebitMsg.Params) >= 3 {
			var market string
			if err := json.Unmarshal(whitebitMsg.Params[2], &market); err == nil && market != "" {
				for _, p := range pairs {
					if parser.GetPairSymbol(p) == market {
						matchedPair = p
						break
					}
				}
				if matchedPair == "" {
					// Market name found but doesn't match any subscribed pair — log first few
					fmt.Printf("WHITEBIT_MATCH: market=%s not in pairs (first3=%v) nparams=%d\n",
						market, firstN(pairs, 3), len(whitebitMsg.Params))
				}
			} else {
				fmt.Printf("WHITEBIT_MATCH: failed to parse 3rd param, nparams=%d\n", len(whitebitMsg.Params))
			}
		} else {
			fmt.Printf("WHITEBIT_MATCH: only %d params, no market name\n", len(whitebitMsg.Params))
		}

		// Fallback: if only 2 params or market didn't match, use single-pair routing
		if matchedPair == "" && len(pairs) == 1 {
			matchedPair = pairs[0]
		}

		if matchedPair != "" {
			rawOB, err := parser.ParseMessage(data, matchedPair)
			if err != nil {
				fmt.Printf("WHITEBIT_PARSE: pair=%s err=%v\n", matchedPair, err)
			}
			return matchedPair, rawOB, err
		}
		return "", nil, nil
	}

	// Step 3f-coinex: CoinEx v2 binary message decompression.
	// CoinEx docs say RFC7692 deflate but server may not negotiate the extension,
	// sending app-level compressed data instead. Try ALL methods in order:
	// 1. zlib (0x78 header)
	// 2. gzip (0x1f 0x8b header)
	// 3. raw deflate (any binary)
	// Only for binary data that isn't already JSON.
	if len(data) > 2 && data[0] != '{' && data[0] != '[' {
		var decompressed []byte
		var method string

		// Try 1: zlib (0x78 header)
		if data[0] == 0x78 {
			zlibReader, zlibErr := zlib.NewReader(bytes.NewReader(data))
			if zlibErr == nil {
				d, readErr := io.ReadAll(zlibReader)
				zlibReader.Close()
				if readErr == nil && len(d) > 0 {
					decompressed = d
					method = "zlib"
				}
			}
		}

		// Try 2: gzip (0x1f 0x8b header) — CoinEx may use gzip at app level
		if decompressed == nil && len(data) > 2 && data[0] == 0x1f && data[1] == 0x8b {
			gzReader, gzErr := gzip.NewReader(bytes.NewReader(data))
			if gzErr == nil {
				d, readErr := io.ReadAll(gzReader)
				gzReader.Close()
				if readErr == nil && len(d) > 0 {
					decompressed = d
					method = "gzip"
				}
			}
		}

		// Try 3: raw deflate (no header)
		if decompressed == nil {
			deflateReader := flate.NewReader(bytes.NewReader(data))
			d, readErr := io.ReadAll(deflateReader)
			deflateReader.Close()
			if readErr == nil && len(d) > 2 && (d[0] == '{' || d[0] == '[') {
				decompressed = d
				method = "raw-deflate"
			}
		}

		if decompressed != nil && len(decompressed) > 0 && (decompressed[0] == '{' || decompressed[0] == '[') {
			switch parser.(type) {
			case *CoinExSpotParser, *CoinExFuturesParser:
				fmt.Printf("COINEX_%s: decompressed %d→%d bytes: %.200s\n",
					strings.ToUpper(method), len(data), len(decompressed), string(decompressed))
			}
			return parseDepthMessage(decompressed, pairs, parser, log, writeBack)
		}

		// None of the decompression methods worked — log hex dump for diagnosis
		switch parser.(type) {
		case *CoinExSpotParser, *CoinExFuturesParser:
			hexPreview := ""
			for i := 0; i < len(data) && i < 32; i++ {
				hexPreview += fmt.Sprintf("%02x ", data[i])
			}
			// Also try interpreting as text (maybe it's a pong or error in text form)
			textPreview := string(data)
			if len(textPreview) > 200 {
				textPreview = textPreview[:200]
			}
			fmt.Printf("COINEX_BINARY_UNKNOWN: len=%d hex=[%s] text=[%s]\n",
				len(data), hexPreview, textPreview)
		}
	}

	// Step 3f-gzip: BingX format: GZIP compressed, {"dataType":"BTC-USDT@depth","data":{...}}
	// BingX also sends gzip("Ping") — must respond with "Pong".
	// Try gzip decompression for exchanges that compress WS messages
	if len(data) > 2 && data[0] == 0x1f && data[1] == 0x8b {
		// Looks like gzip magic bytes
		gzReader, gzErr := gzip.NewReader(bytes.NewReader(data))
		if gzErr == nil {
			decompressed, readErr := io.ReadAll(gzReader)
			gzReader.Close()
			if readErr == nil && len(decompressed) > 0 {
				// Log decompressed content for BingX to diagnose routing issues
				switch parser.(type) {
				case *BingXSpotParser, *BingXPerpParser:
					preview := string(decompressed)
					if len(preview) > 300 {
						preview = preview[:300]
					}
					fmt.Printf("BINGX_GZIP_DECOMPRESSED: len=%d content=%s\n", len(decompressed), preview)
				}

				// BingX sends gzip-compressed "Ping" text — respond with "Pong"
				if trimmed := bytes.TrimSpace(decompressed); string(trimmed) == "Ping" {
					select {
					case writeBack <- []byte("Pong"):
						// Pong queued successfully
					default:
						fmt.Printf("BINGX_PING: WARNING write-back channel full, dropped Pong\n")
					}
					return "", nil, nil
				}
				var bingxMsg struct {
					DataType string `json:"dataType"`
				}
				if err := json.Unmarshal(decompressed, &bingxMsg); err == nil {
					if bingxMsg.DataType == "" {
						// DataType is empty — might be subscription ack or other control message
						switch parser.(type) {
						case *BingXSpotParser, *BingXPerpParser:
							// Try to extract any available info for logging
							var allFields map[string]interface{}
							if jsonErr := json.Unmarshal(decompressed, &allFields); jsonErr == nil {
								fmt.Printf("BINGX_EMPTY_DATATYPE: has_keys=%d first_key_sample=%s\n",
									len(allFields), fmt.Sprintf("%v", allFields))
							}
						}
					} else if strings.Contains(bingxMsg.DataType, "@depth") {
						// Spot format: "BTC-USDT@depth" → extract "BTC-USDT"
						symbol := strings.Split(bingxMsg.DataType, "@")[0]
						for _, p := range pairs {
							if parser.GetPairSymbol(p) == symbol {
								rawOB, err := parser.ParseMessage(data, p) // pass original gzipped data — parser handles decompression
								return p, rawOB, err
							}
						}
					} else if strings.Contains(bingxMsg.DataType, "market.depth.") {
						// Swap format: "market.depth.BTC-USDT.step0.level20" → extract "BTC-USDT"
						parts := strings.Split(bingxMsg.DataType, ".")
						if len(parts) >= 3 {
							symbol := parts[2] // "BTC-USDT"
							// Log symbol matching for BingX perp
							switch parser.(type) {
							case *BingXPerpParser:
								fmt.Printf("BINGX_SWAP_SYMBOL: extracted=%s from_datatype=%s pairs_sample=%v\n",
									symbol, bingxMsg.DataType, firstN(pairs, 3))
							}
							for _, p := range pairs {
								if parser.GetPairSymbol(p) == symbol {
									rawOB, err := parser.ParseMessage(data, p)
									return p, rawOB, err
								}
							}
							// Symbol extracted but no matching pair found
							switch parser.(type) {
							case *BingXPerpParser:
								fmt.Printf("BINGX_SWAP_NO_MATCH: symbol=%s not found in subscribed pairs\n", symbol)
							}
						} else {
							// market.depth found but parts split doesn't have 3+ elements
							switch parser.(type) {
							case *BingXPerpParser:
								fmt.Printf("BINGX_SWAP_PARSE_FAIL: datatype=%s split_len=%d\n", bingxMsg.DataType, len(parts))
							}
						}
					} else {
						// DataType doesn't match any known format
						switch parser.(type) {
						case *BingXSpotParser, *BingXPerpParser:
							fmt.Printf("BINGX_UNKNOWN_TYPE: datatype=%s\n", bingxMsg.DataType)
						}
					}
				} else {
					// JSON unmarshal failed
					switch parser.(type) {
					case *BingXSpotParser, *BingXPerpParser:
						fmt.Printf("BINGX_UNMARSHAL_ERR: failed to parse decompressed as BingXMsg, err=%v\n", err)
					}
				}
				return "", nil, nil
			}
		}
	}

	// Step 3g: Arkham format (estimated): {"channel":"orderbook","symbol":"BTC-USDT","data":{...}}
	// Note: Arkham API spec is estimated — this step may need adjustment
	var arkhamMsg struct {
		Channel string `json:"channel"`
		Symbol  string `json:"symbol"`
	}
	if err := json.Unmarshal(data, &arkhamMsg); err == nil && arkhamMsg.Channel == "orderbook" && arkhamMsg.Symbol != "" {
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == arkhamMsg.Symbol {
				rawOB, err := parser.ParseMessage(data, p)
				return p, rawOB, err
			}
		}
		return "", nil, nil
	}

	// Step 3h: BTSE format: {"topic":"orderBookL2Api:BTC-USDT","data":{"symbol":"BTC-USDT",...}}
	// BTSE embeds the symbol inside data.symbol (not at top level).
	var btseMsg struct {
		Topic string `json:"topic"`
		Data  struct {
			Symbol string `json:"symbol"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &btseMsg); err == nil && strings.Contains(btseMsg.Topic, "orderBook") && btseMsg.Data.Symbol != "" {
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == btseMsg.Data.Symbol {
				rawOB, err := parser.ParseMessage(data, p)
				return p, rawOB, err
			}
		}
		return "", nil, nil
	}

	// Step 3i: Toobit format: {"topic":"depth","symbol":"BTCUSDT","data":[...],"f":true}
	var toobitMsg struct {
		Topic  string `json:"topic"`
		Symbol string `json:"symbol"`
	}
	if err := json.Unmarshal(data, &toobitMsg); err == nil && toobitMsg.Topic == "depth" && toobitMsg.Symbol != "" {
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == toobitMsg.Symbol {
				rawOB, err := parser.ParseMessage(data, p)
				return p, rawOB, err
			}
		}
		return "", nil, nil
	}

	// Step 3j: Pionex format: {"topic":"DEPTH","symbol":"BTC_USDT","type":"SNAPSHOT",...}
	var pionexMsg struct {
		Topic  string `json:"topic"`
		Symbol string `json:"symbol"`
	}
	if err := json.Unmarshal(data, &pionexMsg); err == nil && pionexMsg.Topic == "DEPTH" && pionexMsg.Symbol != "" {
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == pionexMsg.Symbol {
				rawOB, err := parser.ParseMessage(data, p)
				return p, rawOB, err
			}
		}
		return "", nil, nil
	}

	// Step 3k: Drift format: {"channel":"orderbook","market":"SOL-PERP","data":{...}}
	// Note: Drift response may have type="update" or type="orderbook" or no type at all.
	// We match on channel="orderbook" + market being non-empty.
	var driftMsg struct {
		Type    string `json:"type"`
		Channel string `json:"channel"`
		Market  string `json:"market"`
	}
	if err := json.Unmarshal(data, &driftMsg); err == nil && driftMsg.Channel == "orderbook" && driftMsg.Market != "" {
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == driftMsg.Market {
				rawOB, err := parser.ParseMessage(data, p)
				return p, rawOB, err
			}
		}
		return "", nil, nil
	}

	// Step 3k: AscendEX format: {"m":"depth","symbol":"BTC/USDT","data":{...}}
	var ascendexMsg struct {
		M      string `json:"m"`
		Symbol string `json:"symbol"`
	}
	if err := json.Unmarshal(data, &ascendexMsg); err == nil && ascendexMsg.M == "depth" && ascendexMsg.Symbol != "" {
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == ascendexMsg.Symbol {
				rawOB, err := parser.ParseMessage(data, p)
				return p, rawOB, err
			}
		}
		return "", nil, nil
	}

	// Step 3l: EXMO format: {"topic":"spot/order_book_snapshots:BTC_USDT","event":"update",...}
	// EXMO embeds the symbol in the topic string after a colon separator.
	var exmoMsg struct {
		Topic string `json:"topic"`
		Event string `json:"event"`
	}
	if err := json.Unmarshal(data, &exmoMsg); err == nil && exmoMsg.Event == "update" && strings.Contains(exmoMsg.Topic, "order_book") {
		if parts := strings.Split(exmoMsg.Topic, ":"); len(parts) >= 2 {
			symbol := parts[1]
			for _, p := range pairs {
				if parser.GetPairSymbol(p) == symbol {
					rawOB, err := parser.ParseMessage(data, p)
					return p, rawOB, err
				}
			}
		}
		return "", nil, nil
	}

	// Step 4: Try BitMEX-style format: {"table":"orderBookL2_25","data":[{"symbol":"XBTUSD",...}]}
	var bitmexMsg struct {
		Table string `json:"table"`
		Data  []struct {
			Symbol string `json:"symbol"`
		} `json:"data"`
	}
	if err := json.Unmarshal(data, &bitmexMsg); err == nil && bitmexMsg.Table != "" && len(bitmexMsg.Data) > 0 {
		nativeSymbol := bitmexMsg.Data[0].Symbol
		for _, p := range pairs {
			if parser.GetPairSymbol(p) == nativeSymbol {
				rawOB, err := parser.ParseMessage(data, p)
				return p, rawOB, err
			}
		}
	}

	// Step 5: Fallback — direct parse with first pair (single-pair connections or non-depth messages)
	if len(pairs) > 0 {
		rawOB, err := parser.ParseMessage(data, pairs[0])
		return pairs[0], rawOB, err
	}

	return "", nil, fmt.Errorf("no pairs available")
}

// extractPairFromStream converts exchange stream name to canonical pair
// Example: "btcusdt@depth20@100ms" -> "BTC/USDT"
func extractPairFromStream(stream string, pairs []string, parser ExchangeParser) string {
	// This is exchange-specific — for Binance, we need to map symbols
	// For now, a simple heuristic: look for a pair that matches when the symbol is lowercased
	for _, pair := range pairs {
		symbol := parser.GetPairSymbol(pair)
		if symbol != "" && len(stream) > len(symbol) && stream[:len(symbol)] == symbol {
			return pair
		}
	}
	return ""
}

// firstN returns the first n elements of a string slice (or all if shorter)
func firstN(s []string, n int) []string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

// extractQuoteAsset extracts the quote asset from a trading pair
// "BTC/USDT" -> "USDT"
func extractQuoteAsset(pair string) string {
	parts := strings.Split(pair, "/")
	if len(parts) == 2 {
		return parts[1]
	}
	return ""
}

// ExchangeParser — interface that each exchange implements
type ExchangeParser interface {
	BuildSubscribeMsg(pairs []string) ([]byte, error)
	ParseMessage(data []byte, pair string) (*RawOrderbook, error)
	GetWSURL() string
	GetMarketType() string // "SPOT" | "PERP" | other
	GetPairSymbol(pair string) string
	// BuildStreamURL returns the full WS URL including embedded stream names, if the
	// exchange supports combined-stream URLs (e.g. Binance /stream?streams=...).
	// Exchanges that use SUBSCRIBE messages instead return baseURL unchanged.
	BuildStreamURL(baseURL string, pairs []string) string
	// BuildSymbolMap generates a native_symbol→canonical_pair map for dynamically selected pairs.
	// Used when pair_selection.mode="dynamic" to replace static symbol_map from config.
	BuildSymbolMap(pairs []string) map[string]string
}

// loadConfig reads the YAML configuration file
func loadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config: %w", err)
	}

	var config Config
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	// Defaults
	if config.MinDepthUSD == 0 {
		config.MinDepthUSD = 50
	}
	if config.MaxInternalLatencyUs == 0 {
		config.MaxInternalLatencyUs = 50000 // 50ms in microseconds
	}
	if config.BatchSize == 0 {
		config.BatchSize = 100
	}
	if config.FlushIntervalMs == 0 {
		config.FlushIntervalMs = 1000
	}

	return &config, nil
}
