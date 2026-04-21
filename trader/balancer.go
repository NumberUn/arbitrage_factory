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
	"BTC": 100_000,
	"ETH": 3_500,
	"SOL": 170,
	"XBT": 100_000, // BitMEX alias for BTC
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
		minImbalanceUSD: 5,
		maxRebalanceUSD: 50,
		log:             log,
		telegram:        telegram,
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

		b.log.Debug("position snapshot", zap.String("pair", pair), zap.Any("positions", positions))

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

		// Find the exchange carrying the largest absolute position — that is the
		// one we close against to bring the aggregate back toward zero.
		var targetName string
		var targetExch Exchange
		var largestAbs float64
		for name, pos := range positions {
			if math.Abs(pos) > largestAbs {
				largestAbs = math.Abs(pos)
				targetName = name
				targetExch = b.exchanges[name]
			}
		}

		if targetExch == nil {
			continue
		}

		// Size of the close order = net imbalance, capped at max_rebalance_usd.
		closeSize := math.Abs(netImbalance)
		maxSize := b.maxRebalanceUSD / roughPrice
		if closeSize > maxSize {
			closeSize = maxSize
		}

		if err := b.closePosition(ctx, targetName, targetExch, pair, netImbalance, closeSize); err != nil {
			b.log.Error("rebalance order failed",
				zap.String("pair", pair),
				zap.String("exchange", targetName),
				zap.Error(err),
			)
		}
	}
}

// getNetPosition returns the signed net position size (base units) on one exchange
// for the given pair. Positive = long, negative = short.
// Returns (0, nil) on exchange error so the cycle can continue for other exchanges.
func (b *Balancer) getNetPosition(ctx context.Context, exch Exchange, pair string) (float64, error) {
	symbol := exch.SymbolFor(pair)

	positions, err := exch.GetPositions(ctx)
	if err != nil {
		b.log.Warn("GetPositions failed, skipping exchange this cycle",
			zap.String("exchange", exch.Name()),
			zap.String("pair", pair),
			zap.Error(err),
		)
		return 0, nil
	}

	for _, p := range positions {
		if p.Symbol != symbol {
			continue
		}
		if p.Side == SideBuy {
			return p.Size, nil
		}
		return -p.Size, nil
	}

	// No position for this symbol — that's fine, return 0.
	return 0, nil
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
