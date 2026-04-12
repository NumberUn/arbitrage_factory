package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// PoolMonitor manages subscriptions and event processing for multiple pools
type PoolMonitor struct {
	rpcClient      *RPCClient
	db             *PGConn
	redis          *redis.Client
	protocols      map[string]ProtocolParser
	config         *DexConfig
	writer         *DEXBatchWriter
	logger         *zap.Logger
	poolSubscribers map[string]ethereum.Subscription
	mu             sync.RWMutex
	blockTimestampCache map[uint64]time.Time
	blockCacheMu   sync.RWMutex
	healthTracker  *DEXHealthTracker
}

// NewPoolMonitor creates a new pool monitor
func NewPoolMonitor(
	rpcClient *RPCClient,
	db *PGConn,
	redis *redis.Client,
	protocols map[string]ProtocolParser,
	config *DexConfig,
	writer *DEXBatchWriter,
	logger *zap.Logger,
	healthTracker *DEXHealthTracker,
) *PoolMonitor {
	return &PoolMonitor{
		rpcClient:           rpcClient,
		db:                  db,
		redis:               redis,
		protocols:           protocols,
		config:              config,
		writer:              writer,
		logger:              logger,
		poolSubscribers:     make(map[string]ethereum.Subscription),
		blockTimestampCache: make(map[uint64]time.Time),
		healthTracker:       healthTracker,
	}
}

// Start launches monitoring goroutines for all pools
func (pm *PoolMonitor) Start(ctx context.Context) error {
	pm.logger.Info("starting pool monitor", zap.Int("protocols", len(pm.protocols)))

	// Subscribe to logs for all protocol pools
	for slug, parser := range pm.protocols {
		poolAddrs := parser.GetPoolAddresses()
		pm.logger.Info("subscribing to pools",
			zap.String("protocol", slug),
			zap.Int("pool_count", len(poolAddrs)),
		)

		addresses := make([]common.Address, 0)
		for _, addrStr := range poolAddrs {
			addresses = append(addresses, common.HexToAddress(addrStr))
		}

		// Subscribe to Swap and Sync events
		topics := [][]common.Hash{
			{
				common.HexToHash(parser.GetSwapEventTopic()),
				common.HexToHash(parser.GetSyncEventTopic()),
			},
		}

		query := ethereum.FilterQuery{
			Addresses: addresses,
			Topics:    topics,
		}

		logs := make(chan types.Log)
		sub, err := pm.rpcClient.GetClient().SubscribeFilterLogs(ctx, query, logs)
		if err != nil {
			pm.logger.Error("failed to subscribe to logs",
				zap.String("protocol", slug),
				zap.Error(err),
			)
			return err
		}

		pm.mu.Lock()
		pm.poolSubscribers[slug] = sub
		pm.mu.Unlock()

		// Launch event processing goroutine
		go pm.processPoolEvents(ctx, slug, parser, logs, sub)
	}

	// Launch health reporting goroutine
	go pm.reportHealth(ctx)

	pm.logger.Info("pool monitor started")
	return nil
}

// processPoolEvents processes logs from a specific pool
func (pm *PoolMonitor) processPoolEvents(
	ctx context.Context,
	slug string,
	parser ProtocolParser,
	logs chan types.Log,
	sub ethereum.Subscription,
) {
	defer sub.Unsubscribe()

	for {
		select {
		case <-ctx.Done():
			pm.logger.Info("stopping event processing", zap.String("protocol", slug))
			return
		case err := <-sub.Err():
			pm.logger.Error("subscription error", zap.String("protocol", slug), zap.Error(err))
			// Attempt to resubscribe after backoff
			pm.handleSubscriptionError(ctx, slug, parser)
			return
		case log := <-logs:
			pm.processLog(ctx, slug, parser, log)
		}
	}
}

// processLog routes a single log to the appropriate parser
func (pm *PoolMonitor) processLog(ctx context.Context, slug string, parser ProtocolParser, log types.Log) {
	// Get block timestamp (with caching)
	blockTime := pm.getBlockTimestamp(ctx, log.BlockNumber)

	// Check if this is a Swap or Sync event
	if len(log.Topics) == 0 {
		return
	}

	topic := log.Topics[0].Hex()

	switch topic {
	case parser.GetSwapEventTopic():
		pm.handleSwapEvent(ctx, slug, parser, log, blockTime)
	case parser.GetSyncEventTopic():
		pm.handleSyncEvent(ctx, slug, parser, log, blockTime)
	}
}

// handleSwapEvent processes a Swap event
func (pm *PoolMonitor) handleSwapEvent(
	ctx context.Context,
	slug string,
	parser ProtocolParser,
	log types.Log,
	blockTime time.Time,
) {
	// Convert topics from []common.Hash to []string
	topicStrings := make([]string, len(log.Topics))
	for i, t := range log.Topics {
		topicStrings[i] = t.Hex()
	}

	swapData, err := parser.ParseSwapEvent(log.Data, topicStrings)
	if err != nil {
		pm.logger.Debug("failed to parse swap event",
			zap.String("protocol", slug),
			zap.Uint64("block", log.BlockNumber),
			zap.Error(err),
		)
		return
	}

	swapData.BlockNumber = log.BlockNumber
	swapData.TxHash = log.TxHash.Hex()
	swapData.Timestamp = blockTime

	// Calculate price from swap
	bidPrice, askPrice, err := parser.CalcPrice(swapData)
	if err != nil {
		pm.logger.Debug("failed to calculate price from swap",
			zap.String("protocol", slug),
			zap.Error(err),
		)
		return
	}

	if bidPrice <= 0 && askPrice <= 0 {
		// Skip invalid prices
		return
	}

	// Create price snapshot
	snapshot := &PriceSnapshot{
		Protocol:    slug,
		Pair:        parser.GetCanonicalPair(),
		MarketType:  parser.GetMarketType(),
		QuoteAsset:  parser.GetQuoteAsset(),
		BidPrice:    bidPrice,
		AskPrice:    askPrice,
		DepthUSD:    pm.estimatePoolDepth(ctx, slug, parser, log.Address),
		BlockNumber: log.BlockNumber,
		BlockTime:   blockTime,
		Source:      "swap",
	}

	pm.writer.Add(snapshot)

	// Record health event
	if pm.healthTracker != nil {
		// Estimate RPC latency from block time (simplified)
		rpcLatency := int64(50) // Default estimate
		pm.healthTracker.RecordEvent(slug, rpcLatency)
	}

	pm.logger.Debug("processed swap event",
		zap.String("protocol", slug),
		zap.Uint64("block", log.BlockNumber),
		zap.Float64("bid_price", bidPrice),
		zap.Float64("ask_price", askPrice),
	)
}

// handleSyncEvent processes a Sync/reserve update event
func (pm *PoolMonitor) handleSyncEvent(
	ctx context.Context,
	slug string,
	parser ProtocolParser,
	log types.Log,
	blockTime time.Time,
) {
	syncData, err := parser.ParseSyncEvent(log.Data)
	if err != nil {
		pm.logger.Debug("failed to parse sync event",
			zap.String("protocol", slug),
			zap.Uint64("block", log.BlockNumber),
			zap.Error(err),
		)
		return
	}

	syncData.BlockNumber = log.BlockNumber
	syncData.Timestamp = blockTime

	// Calculate price from reserves
	price := parser.CalcPriceFromReserves(syncData.Reserve0, syncData.Reserve1)
	if price <= 0 {
		return
	}

	// For Sync events, we don't have directional bid/ask — use price for both
	snapshot := &PriceSnapshot{
		Protocol:    slug,
		Pair:        parser.GetCanonicalPair(),
		MarketType:  parser.GetMarketType(),
		QuoteAsset:  parser.GetQuoteAsset(),
		BidPrice:    price,
		AskPrice:    price,
		DepthUSD:    pm.estimatePoolDepthFromReserves(ctx, slug, syncData),
		BlockNumber: log.BlockNumber,
		BlockTime:   blockTime,
		Source:      "sync",
	}

	pm.writer.Add(snapshot)

	// Record health event
	if pm.healthTracker != nil {
		// Estimate RPC latency from block time (simplified)
		rpcLatency := int64(50) // Default estimate
		pm.healthTracker.RecordEvent(slug, rpcLatency)
	}

	pm.logger.Debug("processed sync event",
		zap.String("protocol", slug),
		zap.Uint64("block", log.BlockNumber),
		zap.Float64("price", price),
	)
}

// getBlockTimestamp retrieves and caches block timestamps
func (pm *PoolMonitor) getBlockTimestamp(ctx context.Context, blockNum uint64) time.Time {
	// Check cache first (keep last 100 blocks)
	pm.blockCacheMu.RLock()
	if ts, ok := pm.blockTimestampCache[blockNum]; ok {
		pm.blockCacheMu.RUnlock()
		return ts
	}
	pm.blockCacheMu.RUnlock()

	// Fetch from RPC
	header, err := pm.rpcClient.GetClient().HeaderByNumber(ctx, new(big.Int).SetUint64(blockNum))
	if err != nil {
		pm.logger.Debug("failed to get block header",
			zap.Uint64("block", blockNum),
			zap.Error(err),
		)
		return time.Now()
	}

	blockTime := time.Unix(int64(header.Time), 0)

	// Cache it
	pm.blockCacheMu.Lock()
	pm.blockTimestampCache[blockNum] = blockTime

	// Clean old entries (keep last 100 blocks)
	if len(pm.blockTimestampCache) > 100 {
		// Find oldest block number and delete it
		oldestBlock := blockNum
		for bn := range pm.blockTimestampCache {
			if bn < oldestBlock {
				oldestBlock = bn
			}
		}
		delete(pm.blockTimestampCache, oldestBlock)
	}
	pm.blockCacheMu.Unlock()

	return blockTime
}

// estimatePoolDepth estimates TVL from reserves (simplified)
func (pm *PoolMonitor) estimatePoolDepth(ctx context.Context, slug string, parser ProtocolParser, poolAddr common.Address) float64 {
	// Placeholder: would need to fetch reserve0 and reserve1 from pool state
	// For now, return a default estimate
	return 4_000_000.0 // ~$4M for Velodrome v2
}

// estimatePoolDepthFromReserves estimates TVL from sync reserves
func (pm *PoolMonitor) estimatePoolDepthFromReserves(ctx context.Context, slug string, syncData *SyncData) float64 {
	// Estimate based on reserves
	// This is simplified — would need token prices to be accurate
	return 4_000_000.0
}

// handleSubscriptionError handles subscription errors with exponential backoff
func (pm *PoolMonitor) handleSubscriptionError(ctx context.Context, slug string, parser ProtocolParser) {
	pm.logger.Warn("attempting to resubscribe after error", zap.String("protocol", slug))

	backoffDurations := []time.Duration{1 * time.Second, 5 * time.Second, 30 * time.Second}

	for attempt := 0; attempt < len(backoffDurations); attempt++ {
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoffDurations[attempt]):
		}

		// Attempt resubscription
		poolAddrs := parser.GetPoolAddresses()
		addresses := make([]common.Address, 0)
		for _, addrStr := range poolAddrs {
			addresses = append(addresses, common.HexToAddress(addrStr))
		}

		query := ethereum.FilterQuery{
			Addresses: addresses,
			Topics: [][]common.Hash{
				{
					common.HexToHash(parser.GetSwapEventTopic()),
					common.HexToHash(parser.GetSyncEventTopic()),
				},
			},
		}

		logs := make(chan types.Log)
		sub, err := pm.rpcClient.GetClient().SubscribeFilterLogs(ctx, query, logs)
		if err == nil {
			pm.mu.Lock()
			pm.poolSubscribers[slug] = sub
			pm.mu.Unlock()

			pm.logger.Info("successfully resubscribed", zap.String("protocol", slug))
			go pm.processPoolEvents(ctx, slug, parser, logs, sub)
			return
		}

		pm.logger.Warn("resubscription failed, retrying",
			zap.String("protocol", slug),
			zap.Int("attempt", attempt+1),
			zap.Error(err),
		)
	}

	pm.logger.Error("failed to resubscribe after all attempts", zap.String("protocol", slug))
}

// reportHealth publishes health metrics to Redis
func (pm *PoolMonitor) reportHealth(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pm.publishHealthMetrics(ctx)
		}
	}
}

// publishHealthMetrics publishes health status to Redis
func (pm *PoolMonitor) publishHealthMetrics(ctx context.Context) {
	// Skip Redis publish in DRY_RUN mode (redis client is nil)
	if pm.redis == nil {
		return
	}

	for slug := range pm.protocols {
		health := map[string]interface{}{
			"protocol":   slug,
			"status":     "ok",
			"timestamp":  time.Now().Unix(),
			"last_block": pm.writer.lastBlockNumber,
		}

		data, _ := json.Marshal(health)
		key := fmt.Sprintf("health:dex:%s", slug)

		if err := pm.redis.Set(ctx, key, string(data), 2*time.Minute).Err(); err != nil {
			pm.logger.Debug("failed to publish health metric",
				zap.String("protocol", slug),
				zap.Error(err),
			)
		}
	}
}

// Stop closes all subscriptions
func (pm *PoolMonitor) Stop() {
	pm.mu.Lock()
	defer pm.mu.Unlock()

	for slug, sub := range pm.poolSubscribers {
		sub.Unsubscribe()
		pm.logger.Info("unsubscribed from pool", zap.String("protocol", slug))
	}
}
