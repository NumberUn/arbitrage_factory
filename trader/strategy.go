package main

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// Forward-only taker strategy
//
// Monitors top-of-book across exchanges for each pair. When the spread
// (bid on exchange A minus ask on exchange B) exceeds fees + min threshold,
// simultaneously hits both sides as taker: buy on the cheaper exchange,
// sell on the more expensive one.
//
// No round-trip requirement — each detection is independent.
// =============================================================================

// Strategy is the forward-only taker arbitrage engine
type Strategy struct {
	cfg       StrategyConfig
	exchanges map[string]Exchange // name → exchange client
	log       *zap.Logger
	store     *TradeStore        // may be nil
	telegram  *TelegramReporter  // may be nil

	// Latest top-of-book per exchange per symbol
	mu       sync.RWMutex
	books    map[string]map[string]TopOfBook // pair → exchange → TOB
	cooldown map[string]time.Time            // pair → last trade time

	// Trade counter for rebalance tracking
	tradeCounts map[string]map[string]int // pair → exchange → one-sided trade count
}

// NewStrategy creates a new forward-only taker strategy
func NewStrategy(cfg StrategyConfig, exchanges map[string]Exchange, store *TradeStore, telegram *TelegramReporter, log *zap.Logger) *Strategy {
	return &Strategy{
		cfg:         cfg,
		exchanges:   exchanges,
		log:         log,
		store:       store,
		telegram:    telegram,
		books:       make(map[string]map[string]TopOfBook),
		cooldown:    make(map[string]time.Time),
		tradeCounts: make(map[string]map[string]int),
	}
}

// OnTOBUpdate processes a new top-of-book update and checks for opportunities
func (s *Strategy) OnTOBUpdate(ctx context.Context, pair string, tob TopOfBook) {
	s.mu.Lock()
	if s.books[pair] == nil {
		s.books[pair] = make(map[string]TopOfBook)
	}
	s.books[pair][tob.Exchange] = tob
	s.mu.Unlock()

	// Check for arbitrage across all exchange pairs
	s.mu.RLock()
	pairBooks := s.books[pair]
	exchanges := make([]string, 0, len(pairBooks))
	for name := range pairBooks {
		exchanges = append(exchanges, name)
	}
	s.mu.RUnlock()

	// Need at least 2 exchanges to compare
	if len(exchanges) < 2 {
		return
	}

	// Check all exchange pairs for spread
	for i := 0; i < len(exchanges); i++ {
		for j := i + 1; j < len(exchanges); j++ {
			s.checkSpread(ctx, pair, exchanges[i], exchanges[j])
		}
	}
}

// checkSpread evaluates the spread between two exchanges for a given pair
func (s *Strategy) checkSpread(ctx context.Context, pair, exchA, exchB string) {
	s.mu.RLock()
	tobA := s.books[pair][exchA]
	tobB := s.books[pair][exchB]
	s.mu.RUnlock()

	if tobA.BidPrice == 0 || tobA.AskPrice == 0 || tobB.BidPrice == 0 || tobB.AskPrice == 0 {
		return
	}

	// Check both directions: A.bid vs B.ask and B.bid vs A.ask
	// Direction 1: buy on B (ask), sell on A (bid)
	s.evaluateDirection(ctx, pair, exchA, exchB, tobA.BidPrice, tobA.BidSize, tobB.AskPrice, tobB.AskSize)
	// Direction 2: buy on A (ask), sell on B (bid)
	s.evaluateDirection(ctx, pair, exchB, exchA, tobB.BidPrice, tobB.BidSize, tobA.AskPrice, tobA.AskSize)
}

// evaluateDirection checks one direction of the spread
// sellExch has the higher bid, buyExch has the lower ask
func (s *Strategy) evaluateDirection(ctx context.Context, pair, sellExch, buyExch string,
	sellBid, sellBidSize, buyAsk, buyAskSize float64) {

	if sellBid <= buyAsk {
		return // No positive spread
	}

	midPrice := (sellBid + buyAsk) / 2
	spreadBps := (sellBid - buyAsk) / midPrice * 10000

	// Get fees for both exchanges
	sellFee := s.exchanges[sellExch].FeesBps()
	buyFee := s.exchanges[buyExch].FeesBps()
	netBps := spreadBps - sellFee - buyFee

	if netBps < s.cfg.MinNetBps {
		return // Below threshold
	}

	// Check executable depth (min of both sides, in USD)
	sellDepthUSD := sellBidSize * sellBid
	buyDepthUSD := buyAskSize * buyAsk
	depthUSD := math.Min(sellDepthUSD, buyDepthUSD)

	if depthUSD < s.cfg.MinDepthUSD {
		return // Not enough depth
	}

	// Check cooldown
	s.mu.RLock()
	lastTrade, hasCooldown := s.cooldown[pair]
	s.mu.RUnlock()
	if hasCooldown && time.Since(lastTrade).Milliseconds() < int64(s.cfg.CooldownMs) {
		return // In cooldown
	}

	signal := SpreadSignal{
		Pair:       pair,
		BuyExch:    buyExch,
		SellExch:   sellExch,
		BuySymbol:  s.exchanges[buyExch].SymbolFor(pair),
		SellSymbol: s.exchanges[sellExch].SymbolFor(pair),
		BuyPrice:   buyAsk,
		SellPrice:  sellBid,
		SpreadBps:  spreadBps,
		NetBps:     netBps,
		DepthUSD:   depthUSD,
		Timestamp:  time.Now(),
	}

	s.log.Info("spread detected",
		zap.String("pair", pair),
		zap.String("buy", buyExch),
		zap.String("sell", sellExch),
		zap.Float64("net_bps", netBps),
		zap.Float64("depth_usd", depthUSD),
	)

	s.executeTrade(ctx, signal)
}

// executeTrade simultaneously places buy and sell orders
func (s *Strategy) executeTrade(ctx context.Context, sig SpreadSignal) {
	// Calculate order size in base units
	// OrderSizeUSD / price = base units
	buySize := math.Min(s.cfg.OrderSizeUSD/sig.BuyPrice, sig.DepthUSD/sig.BuyPrice)
	sellSize := math.Min(s.cfg.OrderSizeUSD/sig.SellPrice, sig.DepthUSD/sig.SellPrice)
	// Use the smaller to keep balanced
	size := math.Min(buySize, sellSize)

	clientID := fmt.Sprintf("arb_%s_%d", sig.Pair, time.Now().UnixMilli())

	buyReq := OrderRequest{
		Symbol:      sig.BuySymbol,
		Side:        SideBuy,
		Type:        OrderTypeMarket,
		Size:        size,
		TimeInForce: TifIOC,
		ClientID:    clientID + "_buy",
	}
	sellReq := OrderRequest{
		Symbol:      sig.SellSymbol,
		Side:        SideSell,
		Type:        OrderTypeMarket,
		Size:        size,
		TimeInForce: TifIOC,
		ClientID:    clientID + "_sell",
	}

	// Measure detect-to-order latency (from spread detection to order submission)
	detectToOrderMs := time.Since(sig.Timestamp).Milliseconds()

	// Execute both legs concurrently
	type legResult struct {
		side      string
		result    *OrderResult
		err       error
		latencyMs int64
	}
	results := make(chan legResult, 2)

	go func() {
		start := time.Now()
		res, err := s.exchanges[sig.BuyExch].PlaceOrder(ctx, buyReq)
		elapsed := time.Since(start).Milliseconds()
		results <- legResult{"buy", res, err, elapsed}
	}()
	go func() {
		start := time.Now()
		res, err := s.exchanges[sig.SellExch].PlaceOrder(ctx, sellReq)
		elapsed := time.Since(start).Milliseconds()
		results <- legResult{"sell", res, err, elapsed}
	}()

	// Collect results
	var buyResult, sellResult *OrderResult
	var buyErr, sellErr error
	var buyLatencyMs, sellLatencyMs int64
	for i := 0; i < 2; i++ {
		r := <-results
		if r.side == "buy" {
			buyResult, buyErr = r.result, r.err
			buyLatencyMs = r.latencyMs
		} else {
			sellResult, sellErr = r.result, r.err
			sellLatencyMs = r.latencyMs
		}
	}

	// Log results
	if buyErr != nil {
		s.log.Error("buy leg failed", zap.String("pair", sig.Pair), zap.String("exchange", sig.BuyExch), zap.Error(buyErr))
	}
	if sellErr != nil {
		s.log.Error("sell leg failed", zap.String("pair", sig.Pair), zap.String("exchange", sig.SellExch), zap.Error(sellErr))
	}

	// Extract values safely
	var buyFillPrice, sellFillPrice, buyFilledSize, sellFilledSize float64
	var buyStatus, sellStatus, buyOrderID, sellOrderID string
	if buyResult != nil {
		buyFillPrice = buyResult.FilledPrice
		buyFilledSize = buyResult.FilledSize
		buyStatus = "filled"
		buyOrderID = buyResult.OrderID
	} else if buyErr != nil {
		buyStatus = "failed"
	} else {
		buyStatus = "unknown"
	}
	if sellResult != nil {
		sellFillPrice = sellResult.FilledPrice
		sellFilledSize = sellResult.FilledSize
		sellStatus = "filled"
		sellOrderID = sellResult.OrderID
	} else if sellErr != nil {
		sellStatus = "failed"
	} else {
		sellStatus = "unknown"
	}

	// Compute slippage
	buySlippage := 0.0
	if buyResult != nil && sig.BuyPrice > 0 {
		buySlippage = (buyResult.FilledPrice - sig.BuyPrice) / sig.BuyPrice * 10000
	}
	sellSlippage := 0.0
	if sellResult != nil && sig.SellPrice > 0 {
		sellSlippage = (sig.SellPrice - sellResult.FilledPrice) / sig.SellPrice * 10000
	}

	// Compute realized P&L
	realizedBps := 0.0
	realizedUSD := 0.0
	if buyResult != nil && sellResult != nil {
		realizedBps = (sellResult.FilledPrice - buyResult.FilledPrice) / buyResult.FilledPrice * 10000 - s.exchanges[sig.BuyExch].FeesBps() - s.exchanges[sig.SellExch].FeesBps()
		avgSize := (buyResult.FilledSize + sellResult.FilledSize) / 2
		realizedUSD = (sellResult.FilledPrice - buyResult.FilledPrice) * avgSize
	}

	if buyResult != nil && sellResult != nil {
		s.log.Info("trade completed",
			zap.String("pair", sig.Pair),
			zap.String("buy_exch", sig.BuyExch),
			zap.String("sell_exch", sig.SellExch),
			zap.Float64("buy_price", buyResult.FilledPrice),
			zap.Float64("sell_price", sellResult.FilledPrice),
			zap.Float64("realized_bps", realizedBps),
			zap.Float64("buy_filled", buyResult.FilledSize),
			zap.Float64("sell_filled", sellResult.FilledSize),
		)
	}

	// Build TradeRecord and persist
	record := TradeRecord{
		Pair:            sig.Pair,
		BuyExch:         sig.BuyExch,
		SellExch:        sig.SellExch,
		ExpBuyPrice:     sig.BuyPrice,
		ExpSellPrice:    sig.SellPrice,
		ExpSpreadBps:    sig.SpreadBps,
		ExpNetBps:       sig.NetBps,
		ActBuyPrice:     buyFillPrice,
		ActSellPrice:    sellFillPrice,
		BuyFilledSize:   buyFilledSize,
		SellFilledSize:  sellFilledSize,
		BuyStatus:       buyStatus,
		SellStatus:      sellStatus,
		BuySlippageBps:  buySlippage,
		SellSlippageBps: sellSlippage,
		RealizedBps:     realizedBps,
		RealizedUSD:     realizedUSD,
		DetectToOrderMs: detectToOrderMs,
		BuyOrderMs:      buyLatencyMs,
		SellOrderMs:     sellLatencyMs,
		BuyFeeBps:       s.exchanges[sig.BuyExch].FeesBps(),
		SellFeeBps:      s.exchanges[sig.SellExch].FeesBps(),
		Timestamp:       time.Now(),
		BuyOrderID:      buyOrderID,
		SellOrderID:     sellOrderID,
	}

	if s.store != nil {
		if err := s.store.RecordTrade(record); err != nil {
			s.log.Error("failed to record trade", zap.Error(err))
		}
	}
	if s.telegram != nil {
		s.telegram.SendTradeReport(record)
	}

	// Set cooldown
	s.mu.Lock()
	s.cooldown[sig.Pair] = time.Now()
	s.mu.Unlock()
}
