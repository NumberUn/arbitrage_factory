package main

import (
	"context"
	"fmt"
	"math"
	"time"

	"go.uber.org/zap"
)

// roughPriceUSD maps normalized pair base asset to a rough USD price for imbalance sizing.
// These are intentionally conservative estimates — they only gate the min/max USD thresholds.
var roughPriceUSD = map[string]float64{
	"BTC": 77_000,
	"ETH": 2_300,
	"SOL": 85,
	"XBT": 77_000, // BitMEX alias for BTC
}

// defaultRoughPrice is used when the pair base asset is not in roughPriceUSD.
const defaultRoughPrice = 1_000

// Balancer periodically checks for net position imbalances across exchanges
// (e.g. one-leg fills, drift) and closes dangling positions with market orders.
type Balancer struct {
	exchanges       map[string]Exchange
	pairs           []string
	interval        time.Duration
	minImbalanceUSD float64
	maxRebalanceUSD float64
	log             *zap.Logger
	telegram        *TelegramReporter
	// Per-pair cooldown after a rebalance to prevent ping-pong
	rebalanceCooldown map[string]time.Time
}

// NewBalancer creates a Balancer. Uses 90s default interval if interval == 0.
func NewBalancer(
	exchanges map[string]Exchange,
	pairs []string,
	interval time.Duration,
	log *zap.Logger,
	telegram *TelegramReporter,
) *Balancer {
	if interval == 0 {
		interval = 90 * time.Second
	}
	return &Balancer{
		exchanges:       exchanges,
		pairs:           pairs,
		interval:        interval,
		minImbalanceUSD:   5,
		maxRebalanceUSD:   15,
		log:               log,
		telegram:          telegram,
		rebalanceCooldown: make(map[string]time.Time),
	}
}

// Start runs the balancer loop until ctx is cancelled.
func (b *Balancer) Start(ctx context.Context) {
	b.log.Info("balancer started", zap.Duration("interval", b.interval))
	ticker := time.NewTicker(b.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			b.log.Info("balancer stopped")
			return
		case <-ticker.C:
			// Give each cycle a generous timeout — exchange APIs can be slow.
			cycleCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
			b.checkAndRebalance(cycleCtx)
			cancel()
		}
	}
}

// checkAndRebalance runs one full rebalance cycle across all configured pairs.
func (b *Balancer) checkAndRebalance(ctx context.Context) {
	for _, pair := range b.pairs {
		// Skip pair if it was recently rebalanced (prevent ping-pong)
		if cooldownUntil, ok := b.rebalanceCooldown[pair]; ok && time.Now().Before(cooldownUntil) {
			continue
		}

		// Collect net position per exchange.
		positions := make(map[string]float64, len(b.exchanges))
		for name, exch := range b.exchanges {
			pos, err := b.getNetPosition(ctx, exch, pair)
			if err != nil {
				// Already logged inside getNetPosition.
				continue
			}
			positions[name] = pos
		}

		b.log.Info("position snapshot", zap.String("pair", pair), zap.Any("positions", positions))

		// Sum net across all exchanges to get the aggregate imbalance.
		var netImbalance float64
		for _, pos := range positions {
			netImbalance += pos
		}

		roughPrice := roughPriceForPair(pair)
		imbalanceUSD := math.Abs(netImbalance) * roughPrice

		if imbalanceUSD < b.minImbalanceUSD {
			continue // within tolerance, nothing to do
		}

		b.log.Warn("position imbalance detected",
			zap.String("pair", pair),
			zap.Float64("net_imbalance", netImbalance),
			zap.Float64("imbalance_usd", imbalanceUSD),
		)

		// Find exchanges that CONTRIBUTE to the imbalance direction.
		// If net > 0 (overall long), find exchanges with positive positions (long) to sell.
		// If net < 0 (overall short), find exchanges with negative positions (short) to buy.
		type exchPos struct {
			name string
			pos  float64
		}
		var candidates []exchPos
		for name, pos := range positions {
			// Only consider exchanges whose position is in the SAME direction as the imbalance
			if netImbalance > 0 && pos > 0 {
				candidates = append(candidates, exchPos{name, pos})
			} else if netImbalance < 0 && pos < 0 {
				candidates = append(candidates, exchPos{name, pos})
			}
		}

		if len(candidates) == 0 {
			b.log.Warn("no exchange has position in imbalance direction — cannot rebalance",
				zap.String("pair", pair),
				zap.Float64("net_imbalance", netImbalance),
				zap.Any("positions", positions),
			)
			continue
		}

		// Sort by descending |position| — close the biggest contributor first
		for i := 1; i < len(candidates); i++ {
			for j := i; j > 0 && math.Abs(candidates[j].pos) > math.Abs(candidates[j-1].pos); j-- {
				candidates[j], candidates[j-1] = candidates[j-1], candidates[j]
			}
		}

		// Size of the close order = net imbalance, capped at max_rebalance_usd.
		closeSize := math.Abs(netImbalance)
		maxSize := b.maxRebalanceUSD / roughPrice
		if closeSize > maxSize {
			closeSize = maxSize
		}

		// Try each candidate in order until one accepts the order.
		// closeSize is capped to the target exchange's own position to prevent overshoot.
		var rebalanced bool
		for _, candidate := range candidates {
			targetName := candidate.name
			targetExch := b.exchanges[targetName]
			// Cap close size to the candidate's own absolute position
			candidateCloseSize := closeSize
			candidateAbsPos := math.Abs(candidate.pos)
			if candidateAbsPos > 0 && candidateCloseSize > candidateAbsPos {
				candidateCloseSize = candidateAbsPos
			}
			if candidateCloseSize <= 0 {
				continue
			}
			err := b.closePosition(ctx, targetName, targetExch, pair, netImbalance, candidateCloseSize)
			if err == nil {
				rebalanced = true
				// Cooldown: skip this pair for 5 minutes after successful rebalance
				b.rebalanceCooldown[pair] = time.Now().Add(5 * time.Minute)
				break
			}
			b.log.Warn("rebalance order failed, trying next exchange",
				zap.String("pair", pair),
				zap.String("exchange", targetName),
				zap.Error(err),
			)
		}
		if !rebalanced {
			b.log.Error("rebalance failed on all exchanges", zap.String("pair", pair))
		}
	}
}

// getNetPosition returns the signed net position size (base units) on one exchange
// for the given pair. Positive = long, negative = short.
// Returns (0, err) on exchange error so the caller can exclude this exchange entirely.
func (b *Balancer) getNetPosition(ctx context.Context, exch Exchange, pair string) (float64, error) {
	symbol := exch.SymbolFor(pair)

	positions, err := exch.GetPositions(ctx)
	if err != nil {
		b.log.Warn("GetPositions failed, skipping exchange this cycle",
			zap.String("exchange", exch.Name()),
			zap.String("pair", pair),
			zap.Error(err),
		)
		return 0, err
	}

	// Sum all positions for this symbol (exchange may return multiple entries,
	// e.g. BingX hedge mode returns separate LONG and SHORT positions).
	var netPos float64
	for _, p := range positions {
		if p.Symbol != symbol {
			continue
		}
		if p.Side == SideBuy {
			netPos += p.Size
		} else {
			netPos -= p.Size
		}
	}
	return netPos, nil
}

// closePosition places a market order in the opposite direction to reduce/close a
// dangling position. netImbalance sign determines the direction: positive imbalance
// means we are net long, so we sell; negative means we are net short, so we buy.
func (b *Balancer) closePosition(
	ctx context.Context,
	exchName string,
	exch Exchange,
	pair string,
	netImbalance float64,
	closeSize float64,
) error {
	symbol := exch.SymbolFor(pair)

	// Close direction is opposite to the imbalance sign.
	side := SideSell
	if netImbalance < 0 {
		side = SideBuy
	}

	req := OrderRequest{
		Symbol:      symbol,
		Side:        side,
		Type:        OrderTypeMarket,
		Size:        closeSize,
		TimeInForce: TifIOC,
		ReduceOnly:  true,
		ClientID:    fmt.Sprintf("rebalance-%d", time.Now().UnixNano()),
	}

	b.log.Info("placing rebalance order",
		zap.String("pair", pair),
		zap.String("exchange", exchName),
		zap.String("side", string(side)),
		zap.Float64("size", closeSize),
	)

	result, err := exch.PlaceOrder(ctx, req)
	if err != nil {
		return fmt.Errorf("PlaceOrder: %w", err)
	}

	roughPrice := roughPriceForPair(pair)
	fillPrice := result.FilledPrice
	if fillPrice == 0 {
		fillPrice = roughPrice
	}
	imbalanceUSD := math.Abs(netImbalance) * roughPrice

	b.log.Info("rebalance order filled",
		zap.String("pair", pair),
		zap.String("exchange", exchName),
		zap.String("side", string(side)),
		zap.Float64("filled_size", result.FilledSize),
		zap.Float64("fill_price", fillPrice),
		zap.String("status", result.Status),
	)

	// Send Telegram alert.
	if b.telegram != nil {
		sideStr := "SELL"
		if side == SideBuy {
			sideStr = "BUY"
		}
		msg := fmt.Sprintf(
			"⚖️ *REBALANCE*\n"+
				"Pair: `%s`\n"+
				"Imbalance: %+.6f (~$%.2f)\n"+
				"Action: %s %.6f on %s\n"+
				"Result: filled @ $%.2f (status: %s)",
			pair,
			netImbalance, imbalanceUSD,
			sideStr, result.FilledSize, exchName,
			fillPrice, result.Status,
		)
		go func() {
			if err := b.telegram.sendMessage(msg); err != nil {
				b.log.Error("failed to send rebalance Telegram alert", zap.Error(err))
			}
		}()
	}

	return nil
}

// roughPriceForPair extracts the base asset from a normalized pair like "BTC/$"
// and returns a rough USD price for sizing calculations.
func roughPriceForPair(pair string) float64 {
	// Pair format: "BASE/$" or "BASE/QUOTE"
	for i, c := range pair {
		if c == '/' {
			base := pair[:i]
			if price, ok := roughPriceUSD[base]; ok {
				return price
			}
			return defaultRoughPrice
		}
	}
	return defaultRoughPrice
}
