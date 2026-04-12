package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"gopkg.in/yaml.v3"
)

func main() {
	// Initialize logger
	config := zap.NewProductionConfig()
	logLevel := os.Getenv("LOG_LEVEL")
	if logLevel != "" {
		var level zapcore.Level
		if err := level.UnmarshalText([]byte(logLevel)); err == nil {
			config.Level = zap.NewAtomicLevelAt(level)
		}
	}

	logger, err := config.Build()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to create logger: %v\n", err)
		os.Exit(1)
	}
	defer logger.Sync()

	// Load configuration — try Docker path first, then local dev fallback
	configPath := "/app/configs/dex-exchanges.yaml"
	if envPath := os.Getenv("DEX_CONFIG_PATH"); envPath != "" {
		configPath = envPath
	} else if _, statErr := os.Stat(configPath); os.IsNotExist(statErr) {
		configPath = "../../configs/dex-exchanges.yaml"
	}
	dexConfig, err := loadConfig(configPath, logger)
	if err != nil {
		logger.Fatal("failed to load config", zap.Error(err))
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// DRY_RUN mode: no DB/Redis required, events printed to stdout
	dryRun := os.Getenv("DRY_RUN") == "true"
	if dryRun {
		logger.Info("DRY_RUN mode — no DB/Redis required, events printed to stdout")
	}

	// Initialize PostgreSQL connection (skip in DRY_RUN)
	var pgConn *PGConn
	if !dryRun {
		dbConnStr := os.Getenv("DATABASE_URL")
		if dbConnStr == "" {
			logger.Fatal("DATABASE_URL environment variable not set")
		}
		pgConn, err = NewPGConn(ctx, dbConnStr, logger)
		if err != nil {
			logger.Fatal("failed to connect to database", zap.Error(err))
		}
		defer pgConn.Close()
	}

	// Initialize Redis connection (skip in DRY_RUN)
	var redisClient *redis.Client
	if !dryRun {
		redisURL := os.Getenv("REDIS_URL")
		if redisURL == "" {
			redisURL = "redis://localhost:6379/0"
		}
		redisOpt, err := redis.ParseURL(redisURL)
		if err != nil {
			logger.Fatal("failed to parse redis url", zap.Error(err))
		}
		redisClient = redis.NewClient(redisOpt)
		if err := redisClient.Ping(ctx).Err(); err != nil {
			logger.Fatal("failed to connect to redis", zap.Error(err))
		}
		defer redisClient.Close()
	}

	// Initialize RPC client
	// OPTIMISM_RPC_WSS  — WebSocket endpoint for live log subscriptions (primary)
	// OPTIMISM_RPC_URL  — HTTPS endpoint for block/header calls (fallback)
	// Providers: Alchemy (wss://opt-mainnet.g.alchemy.com/v2/<key>)
	//            Infura   (wss://optimism-mainnet.infura.io/ws/v3/<key>)
	// If only OPTIMISM_RPC_URL is set, it is used for both (works if it's a WSS URL).
	rpcWSS := os.Getenv("OPTIMISM_RPC_WSS")
	rpcHTTPS := os.Getenv("OPTIMISM_RPC_URL")

	// Determine which URL to use for SubscribeFilterLogs (needs WSS)
	rpcURL := rpcWSS
	if rpcURL == "" {
		rpcURL = rpcHTTPS
	}
	if rpcURL == "" {
		logger.Fatal("OPTIMISM_RPC_WSS or OPTIMISM_RPC_URL environment variable must be set")
	}

	rpcClient, err := NewRPCClient(ctx, rpcURL, dexConfig.ChainID, logger)
	if err != nil {
		logger.Fatal("failed to connect to RPC", zap.Error(err))
	}
	defer rpcClient.Close()

	// If separate HTTPS URL provided, create a second client for block header fetches.
	// This avoids putting heavy polling load on the WSS connection.
	if rpcHTTPS != "" && rpcHTTPS != rpcURL {
		rpcClient.SetHTTPSClient(ctx, rpcHTTPS, logger)
	}

	// Initialize batch writer (null writer in DRY_RUN)
	var writer *DEXBatchWriter
	if dryRun {
		writer = NewDEXDryRunWriter(logger)
	} else {
		writer = NewDEXBatchWriter(pgConn, 50, 5000, logger)
	}
	writer.Start(ctx)
	defer writer.Stop()

	// Create protocol parsers from config
	protocols := createProtocolParsers(dexConfig, logger)
	if len(protocols) == 0 {
		logger.Fatal("no protocols configured")
	}

	// Create health tracker and Telegram reporter
	healthTracker := NewDEXHealthTracker()
	healthReporter := NewTelegramHealthReporter(healthTracker, dexConfig, logger)
	if healthReporter != nil {
		healthReporter.Start(ctx)
		logger.Info("started telegram health reporter")
	}

	// Create and start pool monitor
	monitor := NewPoolMonitor(rpcClient, pgConn, redisClient, protocols, dexConfig, writer, logger, healthTracker)
	if err := monitor.Start(ctx); err != nil {
		logger.Fatal("failed to start pool monitor", zap.Error(err))
	}
	defer monitor.Stop()

	logger.Info("dex-client started successfully",
		zap.Int("protocols", len(protocols)),
		zap.String("rpc_url", maskRPCURL(rpcURL)),
		zap.Bool("dry_run", dryRun),
	)

	// Wait for shutdown signal
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	sig := <-sigChan
	logger.Info("received shutdown signal", zap.String("signal", sig.String()))

	// Graceful shutdown with timeout
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	writer.Flush()
	monitor.Stop()

	select {
	case <-shutdownCtx.Done():
		logger.Warn("shutdown timeout exceeded")
	default:
		logger.Info("graceful shutdown complete")
	}
}

// loadConfig loads the DEX configuration from YAML file
func loadConfig(filePath string, logger *zap.Logger) (*DexConfig, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return nil, fmt.Errorf("read config file: %w", err)
	}

	var config DexConfig
	if err := yaml.Unmarshal(data, &config); err != nil {
		return nil, fmt.Errorf("unmarshal yaml: %w", err)
	}

	// Expand environment variables in RPC URL
	config.RPCURL = os.ExpandEnv(config.RPCURL)

	logger.Info("loaded dex config",
		zap.Int("protocols", len(config.Protocols)),
		zap.Int("chain_id", config.ChainID),
		zap.Int("poll_interval_ms", config.PollIntervalMs),
	)

	return &config, nil
}

// createProtocolParsers creates ProtocolParser instances from config
func createProtocolParsers(config *DexConfig, logger *zap.Logger) map[string]ProtocolParser {
	parsers := make(map[string]ProtocolParser)

	for _, protoCfg := range config.Protocols {
		var parser ProtocolParser

		switch protoCfg.Slug {
		case "synthetix_susd":
			parser = NewSynthetixParser(&protoCfg)
		default:
			logger.Warn("unknown protocol",
				zap.String("slug", protoCfg.Slug),
				zap.String("name", protoCfg.Name),
			)
			continue
		}

		parsers[protoCfg.Slug] = parser

		logger.Info("registered protocol parser",
			zap.String("slug", protoCfg.Slug),
			zap.String("name", protoCfg.Name),
			zap.String("canonical_pair", protoCfg.CanonicalPair),
		)
	}

	return parsers
}

// maskRPCURL masks the API key in logs
func maskRPCURL(url string) string {
	if len(url) > 30 {
		return url[:30] + "***"
	}
	return "***"
}
