package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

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
//     └── Signal handler (graceful shutdown)
// =============================================================================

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
	config, err := loadConfig("/app/configs/exchanges.yaml")
	if err != nil {
		logger.Fatal("failed to load config", zap.Error(err))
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

	// --- Database connection ---
	dbURL := os.Getenv("DATABASE_URL")
	if dbURL == "" {
		logger.Fatal("DATABASE_URL not set")
	}

	db, err := NewPGConn(ctx, dbURL, logger)
	if err != nil {
		logger.Fatal("failed to connect to database", zap.Error(err))
	}
	defer db.Close()

	// --- Redis connection ---
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		logger.Fatal("REDIS_URL not set")
	}

	redis, err := NewRedisConn(ctx, redisURL, logger)
	if err != nil {
		logger.Fatal("failed to connect to redis", zap.Error(err))
	}
	defer redis.Close()

	// --- Batch writer ---
	batchSize := config.BatchSize
	if batchSize == 0 {
		batchSize = 100
	}
	flushInterval := config.FlushIntervalMs
	if flushInterval == 0 {
		flushInterval = 1000
	}

	writer := NewBatchWriter(db, batchSize, flushInterval, config.MaxInternalLatencyUs, logger)
	writer.Start(ctx)

	// --- Health monitor ---
	healthMon := NewHealthMonitor(redis, logger, config.MaxInternalLatencyUs)
	healthMon.Start(ctx)

	// --- Launch per-exchange parsers ---
	var wg sync.WaitGroup

	for _, exchCfg := range config.Exchanges {
		exchCfg := exchCfg // capture for goroutine

		// Resolve exchange_id from database
		exchangeID, err := db.GetExchangeID(ctx, exchCfg.Slug)
		if err != nil {
			logger.Error("exchange not found in DB, skipping",
				zap.String("slug", exchCfg.Slug),
				zap.Error(err),
			)
			continue
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			runExchangeParser(ctx, exchCfg, exchangeID, config, writer, healthMon, logger)
		}()
	}

	// --- Wait for shutdown ---
	<-ctx.Done()
	logger.Info("waiting for parsers to finish...")
	wg.Wait()

	logger.Info("parser shutdown complete",
		zap.Any("writer_stats", writer.GetStats()),
	)
}

// runExchangeParser — main loop for a single exchange
// Handles reconnection, error recovery, health reporting
func runExchangeParser(
	ctx context.Context,
	exchCfg ExchangeConfig,
	exchangeID int,
	config *Config,
	writer *BatchWriter,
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
	default:
		log.Error("unknown parser type", zap.String("parser", exchCfg.Parser))
		return
	}

	backoff := time.Second
	maxBackoff := 30 * time.Second

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		log.Info("connecting to exchange WebSocket")

		err := connectAndParse(ctx, exchCfg, exchangeID, parser, config, writer, health, log)
		if err != nil {
			log.Error("parser disconnected", zap.Error(err))
			health.ReportError(exchangeID, err.Error())
		}

		// Exponential backoff on reconnect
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
}

// connectAndParse connects to WebSocket and processes messages
func connectAndParse(
	ctx context.Context,
	exchCfg ExchangeConfig,
	exchangeID int,
	parser ExchangeParser,
	config *Config,
	writer *BatchWriter,
	health *HealthMonitor,
	log *zap.Logger,
) error {
	wsURL := exchCfg.WSURL
	if wsURL == "" {
		wsURL = parser.GetWSURL()
	}

	// TODO: implement actual WebSocket connection using gorilla/websocket
	// This is the connection skeleton — exchange-specific implementations
	// will fill in the details

	log.Info("connected", zap.String("ws_url", wsURL))

	// Subscribe to pairs
	subMsg, err := parser.BuildSubscribeMsg(exchCfg.Pairs)
	if err != nil {
		return fmt.Errorf("build subscribe msg: %w", err)
	}
	log.Debug("subscribing", zap.ByteString("msg", subMsg))

	// Message processing loop would go here
	// For each message:
	//   1. Parse raw orderbook
	//   2. CalcEffectiveTOB with minDepthUSD
	//   3. writer.Add(tob)
	//   4. health.RecordLatency(exchangeID, tob.InternalLatencyUs)

	// Placeholder — actual WS implementation will replace this
	<-ctx.Done()
	return nil
}

// ExchangeParser — interface that each exchange implements
type ExchangeParser interface {
	BuildSubscribeMsg(pairs []string) ([]byte, error)
	ParseMessage(data []byte, pair string) (*RawOrderbook, error)
	GetWSURL() string
	GetPairSymbol(pair string) string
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
