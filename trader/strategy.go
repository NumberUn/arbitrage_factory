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
	cooldown  map[string]time.Time // pair → last trade time
	executing map[string]bool      // pair → true if a goroutine is already executing a trade

	// Trade counter for rebalance tracking
	tradeCounts map[string]map[string]int // pair → exchange → one-sided trade count

	// Net position tracking: positive = long, negative = short
	// Updated after each trade execution
	positions map[string]map[string]float64 // pair → exchange → net_position_usd

	// Inverted TOB anomaly tracking (bid >= ask)
	invertedCount map[string]int64     // exchange → total inverted count
	invertedLast  map[string]time.Time // exchange → last log time (rate limit)

	// Circuit breaker: per-exchange consecutive failure tracking
	exchFailures      map[string]int       // exchange → consecutive failure count
	exchDisabledUntil map[string]time.Time // exchange → disabled-until time
	exchCooldownDur   map[string]time.Duration // exchange → current cooldown duration (doubles on repeat failure)

	// Margin/leverage cache: refreshed every marginCacheTTL to avoid REST spam
	marginMu    sync.Mutex
	marginCache marginCache

	// Pre-flight instrument-metadata cache (T-067).
	metaCache *metaCache

	// Pre-flight rejection counter, keyed by reason code (e.g. "qty_below_min").
	// Mutated under s.mu.
	preflightRejects map[string]int64
}

const (
	circuitBreakerThreshold   = 3
	circuitBreakerCooldown    = 5 * time.Minute
	circuitBreakerMaxCooldown = 30 * time.Minute

	maxLeverage        = 3.5
	marginCacheTTL     = 30 * time.Second
	marginBufferFactor = 1.5
	leverageOrderMult  = 2.0 // both legs count toward total leverage
)

// marginCache holds recently fetched balance and position data to avoid
// hammering REST endpoints on every TOB update.
type marginCache struct {
	balances   map[string]*Balance  // exchange name → balance
	positions  map[string][]Position // exchange name → positions
	lastUpdate time.Time
}

// NewStrategy creates a new forward-only taker strategy
func NewStrategy(cfg StrategyConfig, exchanges map[string]Exchange, store *TradeStore, telegram *TelegramReporter, log *zap.Logger) *Strategy {
	return &Strategy{
		cfg:         cfg,
		exchanges:   exchanges,
		log:         log,
		store:       store,
		telegram:    telegram,
		books:             make(map[string]map[string]TopOfBook),
		cooldown:          make(map[string]time.Time),
		executing:         make(map[string]bool),
		tradeCounts:       make(map[string]map[string]int),
		positions:         make(map[string]map[string]float64),
		invertedCount:     make(map[string]int64),
		invertedLast:      make(map[string]time.Time),
		exchFailures:      make(map[string]int),
		exchDisabledUntil: make(map[string]time.Time),
		exchCooldownDur:   make(map[string]time.Duration),
		metaCache:         newMetaCache(log),
		preflightRejects:  make(map[string]int64),
	}
}

// GetPreflightRejectStats returns a snapshot of the per-reason rejection counters.
func (s *Strategy) GetPreflightRejectStats() map[string]int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]int64, len(s.preflightRejects))
	for k, v := range s.preflightRejects {
		out[k] = v
	}
	return out
}

// GetCircuitBreakerStatus returns a snapshot of the current disabled-until times per exchange.
func (s *Strategy) GetCircuitBreakerStatus() map[string]time.Time {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make(map[string]time.Time, len(s.exchDisabledUntil))
	for k, v := range s.exchDisabledUntil {
		result[k] = v
	}
	return result
}

// isExchangeDisabled returns true if the exchange is currently circuit-broken.
// Must NOT be called with s.mu held.
func (s *Strategy) isExchangeDisabled(exchName string) bool {
	s.mu.RLock()
	until := s.exchDisabledUntil[exchName]
	s.mu.RUnlock()
	return time.Now().Before(until)
}

// recordExchangeResult updates circuit-breaker state after a PlaceOrder call.
// Must NOT be called with s.mu held.
func (s *Strategy) recordExchangeResult(exchName string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if err == nil {
		// Success: reset failure counter
		s.exchFailures[exchName] = 0
		return
	}

	s.exchFailures[exchName]++
	if s.exchFailures[exchName] >= circuitBreakerThreshold {
		// Determine cooldown: double previous duration, cap at max
		prev := s.exchCooldownDur[exchName]
		if prev == 0 {
			prev = circuitBreakerCooldown
		} else {
			prev *= 2
			if prev > circuitBreakerMaxCooldown {
				prev = circuitBreakerMaxCooldown
			}
		}
		s.exchCooldownDur[exchName] = prev
		s.exchDisabledUntil[exchName] = time.Now().Add(prev)
		s.exchFailures[exchName] = 0 // reset counter; next failure cycle starts fresh
		s.log.Warn("exchange disabled by circuit breaker",
			zap.String("exchange", exchName),
			zap.Duration("cooldown", prev),
			zap.Time("until", s.exchDisabledUntil[exchName]),
		)
	}
}

// OnTOBUpdate processes a new top-of-book update and checks for opportunities
func (s *Strategy) OnTOBUpdate(ctx context.Context, pair string, tob TopOfBook) {
	// Reject inverted TOB (bid >= ask) — data quality guard
	if tob.BidPrice > 0 && tob.AskPrice > 0 && tob.BidPrice >= tob.AskPrice {
		s.mu.Lock()
		s.invertedCount[tob.Exchange]++
		count := s.invertedCount[tob.Exchange]
		lastLog := s.invertedLast[tob.Exchange]
		// Log at most once per 60 seconds per exchange
		if time.Since(lastLog) > 60*time.Second {
			s.invertedLast[tob.Exchange] = time.Now()
			s.mu.Unlock()
			s.log.Warn("inverted TOB rejected (bid >= ask)",
				zap.String("exchange", tob.Exchange),
				zap.String("symbol", tob.Symbol),
				zap.Float64("bid", tob.BidPrice),
				zap.Float64("ask", tob.AskPrice),
				zap.Int64("total_inverted", count),
			)
		} else {
			s.mu.Unlock()
		}
		return
	}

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
	s.evaluateDirection(ctx, pair, exchA, exchB, tobA.BidPrice, tobA.BidSize, tobB.AskPrice, tobB.AskSize, tobA.Timestamp, tobB.Timestamp)
	// Direction 2: buy on A (ask), sell on B (bid)
	s.evaluateDirection(ctx, pair, exchB, exchA, tobB.BidPrice, tobB.BidSize, tobA.AskPrice, tobA.AskSize, tobB.Timestamp, tobA.Timestamp)
}

// evaluateDirection checks one direction of the spread
// sellExch has the higher bid, buyExch has the lower ask
func (s *Strategy) evaluateDirection(ctx context.Context, pair, sellExch, buyExch string,
	sellBid, sellBidSize, buyAsk, buyAskSize float64, tobSellTime, tobBuyTime time.Time) {

	// Check TOB staleness before proceeding
	if s.cfg.MaxStalenessMs > 0 {
		sellStalenessMs := time.Since(tobSellTime).Milliseconds()
		buyStalenessMs := time.Since(tobBuyTime).Milliseconds()
		if sellStalenessMs > int64(s.cfg.MaxStalenessMs) || buyStalenessMs > int64(s.cfg.MaxStalenessMs) {
			return // TOB too stale
		}
	}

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

	// Acquire execution lock for this pair — prevent duplicate trades
	s.mu.Lock()
	if s.executing[pair] {
		s.mu.Unlock()
		return // Another goroutine is already executing this pair
	}
	s.executing[pair] = true
	s.cooldown[pair] = time.Now() // Set cooldown early to prevent racing
	s.mu.Unlock()

	// Ensure we release the execution lock when done
	defer func() {
		s.mu.Lock()
		delete(s.executing, pair)
		s.mu.Unlock()
	}()

	// Check position limits
	buySize := math.Min(s.cfg.OrderSizeUSD/buyAsk, depthUSD/buyAsk)
	sellSize := math.Min(s.cfg.OrderSizeUSD/sellBid, depthUSD/sellBid)
	size := math.Min(buySize, sellSize)
	proposedBuyUSD := size * buyAsk
	proposedSellUSD := size * sellBid

	// Reject if size is below either exchange's minimum order quantity
	buyMinQty := s.exchanges[buyExch].MinBaseQty(s.exchanges[buyExch].SymbolFor(pair))
	sellMinQty := s.exchanges[sellExch].MinBaseQty(s.exchanges[sellExch].SymbolFor(pair))
	if (buyMinQty > 0 && size < buyMinQty) || (sellMinQty > 0 && size < sellMinQty) {
		return // size too small for one or both exchanges
	}

	if s.cfg.MaxPositionUSD > 0 {
		s.mu.RLock()
		buyPos := s.positions[pair][buyExch]
		sellPos := s.positions[pair][sellExch]
		s.mu.RUnlock()

		// Buy exchange: net position + proposed order size must not exceed limit
		if buyPos+proposedBuyUSD > s.cfg.MaxPositionUSD {
			return // Would exceed buy position limit
		}
		// Sell exchange: net position - proposed order size must not go below -limit
		if sellPos-proposedSellUSD < -s.cfg.MaxPositionUSD {
			return // Would exceed sell position limit
		}
	}

	// Margin and leverage gate: verify sufficient margin and that adding both legs
	// would not push total portfolio leverage above maxLeverage.
	if !s.checkMarginAndLeverage(ctx, buyExch, sellExch, proposedBuyUSD) {
		return
	}

	// Circuit breaker: skip if either exchange is temporarily disabled
	if s.isExchangeDisabled(buyExch) || s.isExchangeDisabled(sellExch) {
		return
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

	// Pre-flight instrument validation (T-067). Builds the projected leg-A and
	// leg-B order requests and checks them against each exchange's instrument
	// metadata. If either would violate constraints, skip the entire signal —
	// do NOT place leg A.
	buyReq := OrderRequest{
		Symbol: signal.BuySymbol, Side: SideBuy, Type: OrderTypeMarket,
		Size: size, Price: signal.BuyPrice, TimeInForce: TifIOC,
	}
	sellReq := OrderRequest{
		Symbol: signal.SellSymbol, Side: SideSell, Type: OrderTypeMarket,
		Size: size, Price: signal.SellPrice, TimeInForce: TifIOC,
	}
	if !s.preflightCheck(ctx, signal, buyReq, sellReq) {
		return
	}

	s.executeTrade(ctx, signal)
}

// preflightCheck validates both projected legs against cached instrument
// metadata. Returns true if both pass, false (and records the rejection) if
// either fails or if metadata is unavailable. Does NOT mutate trade state.
func (s *Strategy) preflightCheck(ctx context.Context, sig SpreadSignal, buyReq, sellReq OrderRequest) bool {
	type legCheck struct {
		exch string
		req  OrderRequest
	}
	legs := []legCheck{
		{exch: sig.BuyExch, req: buyReq},
		{exch: sig.SellExch, req: sellReq},
	}
	for _, lg := range legs {
		exch, ok := s.exchanges[lg.exch]
		if !ok {
			s.recordPreflightReject(sig, lg.exch, lg.req, "exchange_missing", InstrumentMeta{})
			return false
		}
		meta, err := s.metaCache.get(ctx, lg.exch, lg.req.Symbol, exch.GetInstrumentMeta)
		if err != nil {
			s.log.Warn("preflight: instrument meta unavailable, conservatively rejecting signal",
				zap.String("exchange", lg.exch),
				zap.String("symbol", lg.req.Symbol),
				zap.Error(err),
			)
			s.recordPreflightReject(sig, lg.exch, lg.req, "meta_fetch_failed", InstrumentMeta{})
			return false
		}
		if vErr := ValidateOrder(lg.req, meta); vErr != nil {
			reason := reasonCode(vErr)
			s.log.Warn("preflight: order rejected",
				zap.String("exchange", lg.exch),
				zap.String("pair", sig.Pair),
				zap.String("symbol", lg.req.Symbol),
				zap.String("side", string(lg.req.Side)),
				zap.Float64("qty", lg.req.Size),
				zap.Float64("price", lg.req.Price),
				zap.String("reason", reason),
				zap.Error(vErr),
			)
			s.recordPreflightReject(sig, lg.exch, lg.req, reason, meta)
			return false
		}
	}
	return true
}

// recordPreflightReject increments the in-memory counter and persists one row
// to the orders_rejected_preflight SQLite table. Best-effort — store errors are
// logged, never propagated.
func (s *Strategy) recordPreflightReject(sig SpreadSignal, exch string, req OrderRequest, reason string, meta InstrumentMeta) {
	s.mu.Lock()
	s.preflightRejects[reason]++
	s.mu.Unlock()

	if s.store == nil {
		return
	}
	rec := PreflightRejection{
		Timestamp: time.Now(),
		Exchange:  exch,
		Pair:      sig.Pair,
		Side:      string(req.Side),
		Qty:       req.Size,
		Price:     req.Price,
		Reason:    reason,
		Meta:      meta,
	}
	if err := s.store.RecordPreflightRejection(rec); err != nil {
		s.log.Error("preflight: failed to persist rejection row", zap.Error(err))
	}
}

// refreshMarginCache fetches balances and positions from all exchanges and updates the cache.
// Must be called with s.marginMu held.
func (s *Strategy) refreshMarginCache(ctx context.Context) {
	balances := make(map[string]*Balance, len(s.exchanges))
	positions := make(map[string][]Position, len(s.exchanges))
	for name, exch := range s.exchanges {
		// BitMEX uses "USDt" (lowercase t) for Tether, not "USDT".
		// Try USDt first (USDT margin), fall back to XBt (BTC margin).
		var bal *Balance
		var err error
		if name == "bitmex" {
			bal, err = exch.GetBalance(ctx, "USDt")
			if err != nil {
				// Fallback to XBt (BTC-margined account)
				bal, err = exch.GetBalance(ctx, "XBt")
				if err == nil && bal != nil {
					bal = &Balance{
						Currency:      "USD",
						Total:         bal.Total * 77000,
						Available:     bal.Available * 77000,
						UnrealizedPnL: bal.UnrealizedPnL * 77000,
						Timestamp:     bal.Timestamp,
					}
				}
			}
		} else {
			bal, err = exch.GetBalance(ctx, "USDT")
		}
		if err != nil {
			s.log.Warn("margin cache: GetBalance failed", zap.String("exchange", name), zap.Error(err))
			continue
		}
		balances[name] = bal

		pos, err := exch.GetPositions(ctx)
		if err != nil {
			s.log.Warn("margin cache: GetPositions failed", zap.String("exchange", name), zap.Error(err))
			continue
		}
		positions[name] = pos
	}
	s.marginCache = marginCache{
		balances:   balances,
		positions:  positions,
		lastUpdate: time.Now(),
	}
}

// checkMarginAndLeverage verifies both exchanges have enough margin and total leverage is within limit.
// Returns true if trade is allowed, false if it should be skipped.
func (s *Strategy) checkMarginAndLeverage(ctx context.Context, buyExch, sellExch string, orderSizeUSD float64) bool {
	s.marginMu.Lock()
	if time.Since(s.marginCache.lastUpdate) > marginCacheTTL {
		s.refreshMarginCache(ctx)
	}
	balances := s.marginCache.balances
	positions := s.marginCache.positions
	s.marginMu.Unlock()

	// Check available margin on both exchanges
	for _, exchName := range []string{buyExch, sellExch} {
		bal, ok := balances[exchName]
		if !ok {
			s.log.Warn("margin check: no balance data, skipping trade", zap.String("exchange", exchName))
			return false
		}
		required := orderSizeUSD * marginBufferFactor
		if bal.Available < required {
			s.log.Warn("margin check: insufficient available margin",
				zap.String("exchange", exchName),
				zap.Float64("available", bal.Available),
				zap.Float64("required", required),
			)
			return false
		}
	}

	// Sum total balance and total absolute position value across all exchanges
	var totalBalance, totalPositionUSD float64
	for exchName, bal := range balances {
		totalBalance += bal.Total
		for _, pos := range positions[exchName] {
			totalPositionUSD += math.Abs(pos.Size * pos.EntryPrice)
		}
	}

	if totalBalance <= 0 {
		s.log.Warn("margin check: total balance is zero or negative, skipping trade")
		return false
	}

	// Check whether adding both legs would exceed maxLeverage
	projectedPositionUSD := totalPositionUSD + orderSizeUSD*leverageOrderMult
	projectedLeverage := projectedPositionUSD / totalBalance
	if projectedLeverage > maxLeverage {
		s.log.Warn("margin check: would exceed max leverage",
			zap.Float64("current_leverage", totalPositionUSD/totalBalance),
			zap.Float64("projected_leverage", projectedLeverage),
			zap.Float64("max_leverage", maxLeverage),
		)
		return false
	}

	return true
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
		Price:       sig.BuyPrice, // hint for exchanges that need limit price (dYdX)
		TimeInForce: TifIOC,
		ClientID:    clientID + "_buy",
	}
	sellReq := OrderRequest{
		Symbol:      sig.SellSymbol,
		Side:        SideSell,
		Type:        OrderTypeMarket,
		Size:        size,
		Price:       sig.SellPrice, // hint for exchanges that need limit price (dYdX)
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

	// Update circuit breaker state for both legs
	s.recordExchangeResult(sig.BuyExch, buyErr)
	s.recordExchangeResult(sig.SellExch, sellErr)

	// Log results and check for failure cases
	if buyErr != nil {
		s.log.Error("buy leg failed", zap.String("pair", sig.Pair), zap.String("exchange", sig.BuyExch), zap.Error(buyErr))
	}
	if sellErr != nil {
		s.log.Error("sell leg failed", zap.String("pair", sig.Pair), zap.String("exchange", sig.SellExch), zap.Error(sellErr))
	}

	// Handle both legs failed case
	if buyErr != nil && sellErr != nil {
		s.log.Error("both legs failed", zap.String("pair", sig.Pair), zap.String("buy_exch", sig.BuyExch), zap.String("sell_exch", sig.SellExch))
		return
	}

	// Extract values safely
	var buyFillPrice, sellFillPrice, buyFilledSize, sellFilledSize float64
	var buyStatus, sellStatus, buyOrderID, sellOrderID string
	if buyResult != nil {
		buyFillPrice = buyResult.FilledPrice
		buyFilledSize = buyResult.FilledSize
		if buyFilledSize == 0 {
			buyStatus = "unfilled"
		} else if buyFilledSize < size {
			buyStatus = "partial"
		} else {
			buyStatus = "filled"
		}
		buyOrderID = buyResult.OrderID
	} else if buyErr != nil {
		buyStatus = "failed"
	} else {
		buyStatus = "unknown"
	}
	if sellResult != nil {
		sellFillPrice = sellResult.FilledPrice
		sellFilledSize = sellResult.FilledSize
		if sellFilledSize == 0 {
			sellStatus = "unfilled"
		} else if sellFilledSize < size {
			sellStatus = "partial"
		} else {
			sellStatus = "filled"
		}
		sellOrderID = sellResult.OrderID
	} else if sellErr != nil {
		sellStatus = "failed"
	} else {
		sellStatus = "unknown"
	}

	// Check for single-leg fill (one succeeded, one failed/unfilled) — naked position opened.
	// Also catch the case where one side returned a result but with zero fill (e.g. dYdX empty response).
	// Activate the naked-position safety net (T-066): cancel + close-at-market + critical alert.
	buyFailed := buyErr != nil || (buyResult != nil && buyFilledSize == 0)
	sellFailed := sellErr != nil || (sellResult != nil && sellFilledSize == 0)
	if buyFilledSize > 0 && sellFailed {
		naked := nakedLeg{
			exchange:     sig.BuyExch,
			symbol:       sig.BuySymbol,
			side:         SideBuy,
			intendedSize: size,
			filledSize:   buyFilledSize,
			orderID:      buyOrderID,
			orderStatus:  buyStatus,
		}
		failed := failedLeg{exchange: sig.SellExch, err: sellErr, status: sellStatus}
		s.handleNakedPosition(ctx, sig, naked, failed)
	} else if sellFilledSize > 0 && buyFailed {
		naked := nakedLeg{
			exchange:     sig.SellExch,
			symbol:       sig.SellSymbol,
			side:         SideSell,
			intendedSize: size,
			filledSize:   sellFilledSize,
			orderID:      sellOrderID,
			orderStatus:  sellStatus,
		}
		failed := failedLeg{exchange: sig.BuyExch, err: buyErr, status: buyStatus}
		s.handleNakedPosition(ctx, sig, naked, failed)
	}

	// Check for significant size mismatch
	if buyFilledSize > 0 && sellFilledSize > 0 {
		sizeRatio := math.Min(buyFilledSize, sellFilledSize) / math.Max(buyFilledSize, sellFilledSize)
		if sizeRatio < 0.8 {
			s.log.Warn("size mismatch",
				zap.String("pair", sig.Pair),
				zap.Float64("buy_filled", buyFilledSize),
				zap.Float64("sell_filled", sellFilledSize),
				zap.Float64("ratio", sizeRatio),
			)
		}
	}

	// Compute slippage
	buySlippage := 0.0
	if buyResult != nil && sig.BuyPrice > 0 && buyResult.FilledPrice > 0 {
		buySlippage = (buyResult.FilledPrice - sig.BuyPrice) / sig.BuyPrice * 10000
	}
	sellSlippage := 0.0
	if sellResult != nil && sig.SellPrice > 0 && sellResult.FilledPrice > 0 {
		sellSlippage = (sig.SellPrice - sellResult.FilledPrice) / sig.SellPrice * 10000
	}

	// Compute realized P&L (only when both legs have fills)
	realizedBps := 0.0
	realizedUSD := 0.0
	if buyFilledSize > 0 && sellFilledSize > 0 {
		// Use matched portion (minimum of both fills)
		matchedSize := math.Min(buyFilledSize, sellFilledSize)
		realizedBps = (sellFillPrice - buyFillPrice) / buyFillPrice * 10000 - s.exchanges[sig.BuyExch].FeesBps() - s.exchanges[sig.SellExch].FeesBps()
		realizedUSD = (sellFillPrice - buyFillPrice) * matchedSize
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

	// Update position tracking after successful execution
	if buyFilledSize > 0 || sellFilledSize > 0 {
		s.mu.Lock()
		if s.positions[sig.Pair] == nil {
			s.positions[sig.Pair] = make(map[string]float64)
		}
		// Buy exchange: add long position (positive)
		if buyFilledSize > 0 {
			s.positions[sig.Pair][sig.BuyExch] += buyFilledSize * buyFillPrice
		}
		// Sell exchange: add short position (negative)
		if sellFilledSize > 0 {
			s.positions[sig.Pair][sig.SellExch] -= sellFilledSize * sellFillPrice
		}
		s.mu.Unlock()
	}

	// Set cooldown
	s.mu.Lock()
	s.cooldown[sig.Pair] = time.Now()
	s.mu.Unlock()
}
