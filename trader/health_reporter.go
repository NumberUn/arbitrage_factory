package main

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"go.uber.org/zap"
)

// HealthReporter periodically reports balances and positions to Telegram
type HealthReporter struct {
	exchanges map[string]Exchange
	telegram  *TelegramReporter // sends to health chat (TELEGRAM_CHAT_ID)
	log       *zap.Logger
	interval  time.Duration
}

// NewHealthReporter creates a HealthReporter that sends to the health chat every 30 minutes.
func NewHealthReporter(exchanges map[string]Exchange, telegram *TelegramReporter, log *zap.Logger) *HealthReporter {
	return &HealthReporter{
		exchanges: exchanges,
		telegram:  telegram,
		log:       log,
		interval:  3 * time.Minute,
	}
}

// Start launches the reporting loop in a goroutine.
func (hr *HealthReporter) Start(ctx context.Context) {
	go hr.runLoop(ctx)
}

func (hr *HealthReporter) runLoop(ctx context.Context) {
	// Send immediately on startup
	hr.sendReport(ctx)

	ticker := time.NewTicker(hr.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			hr.sendReport(ctx)
		}
	}
}

// exchangeSnapshot holds collected data for one exchange.
type exchangeSnapshot struct {
	name        string
	balance     *Balance
	balErr      error
	spotBalance *Balance // spot balance (may be nil)
	spotBalErr  error
	positions   []Position
	posErr      error
}

func (hr *HealthReporter) sendReport(ctx context.Context) {
	// Collect data from all exchanges. Use a short timeout so one slow exchange
	// doesn't stall the whole report.
	collectCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// Stable ordering for consistent output.
	names := make([]string, 0, len(hr.exchanges))
	for name := range hr.exchanges {
		names = append(names, name)
	}
	sort.Strings(names)

	snapshots := make([]exchangeSnapshot, 0, len(names))
	for _, name := range names {
		exch := hr.exchanges[name]
		snap := exchangeSnapshot{name: name}

		// For BitMEX: use USDt (USDT margin), fall back to XBt (BTC margin) if no USDT
		if name == "bitmex" {
			bal, err := exch.GetBalance(collectCtx, "USDt")
			if err != nil {
				// Fallback to XBt
				bal, err = exch.GetBalance(collectCtx, "XBt")
				if err == nil && bal != nil {
					bal = &Balance{
						Currency:  "USD",
						Total:     bal.Total * btcRoughUSD,
						Available: bal.Available * btcRoughUSD,
						Timestamp: bal.Timestamp,
					}
				}
			}
			snap.balance = bal
			snap.balErr = err
		} else {
			bal, err := exch.GetBalance(collectCtx, "USDT")
			snap.balance = bal
			snap.balErr = err
		}

		if sb, ok := exch.(SpotBalancer); ok {
			spotBal, spotErr := sb.GetSpotBalance(collectCtx, "USDT")
			snap.spotBalance = spotBal
			snap.spotBalErr = spotErr
		}

		pos, posErr := exch.GetPositions(collectCtx)
		snap.positions = pos
		snap.posErr = posErr

		snapshots = append(snapshots, snap)
	}

	msg := hr.formatReport(snapshots)

	if hr.telegram == nil {
		hr.log.Warn("health reporter: telegram not configured, skipping send")
		return
	}
	if err := hr.telegram.sendMessage(msg); err != nil {
		hr.log.Error("health reporter: failed to send message", zap.Error(err))
	}
}

const btcRoughUSD = 77_000.0 // rough BTC price for XBt → USD conversion

// formatReport builds the Telegram message text.
func (hr *HealthReporter) formatReport(snapshots []exchangeSnapshot) string {
	var sb strings.Builder

	sb.WriteString("💰 PORTFOLIO STATUS\n\n")

	// ── BALANCES ──────────────────────────────────────────────────────────────
	sb.WriteString("═══ BALANCES ═══\n")

	totalBalance := 0.0
	// Track the longest exchange name for alignment.
	maxNameLen := 0
	for _, s := range snapshots {
		if len(s.name) > maxNameLen {
			maxNameLen = len(s.name)
		}
	}

	for _, s := range snapshots {
		padding := strings.Repeat(" ", maxNameLen-len(s.name))
		if s.balErr != nil {
			hr.log.Warn("health reporter: GetBalance failed",
				zap.String("exchange", s.name),
				zap.Error(s.balErr),
			)
			sb.WriteString(fmt.Sprintf("%s:%s  ERROR: %v\n", s.name, padding, s.balErr))
			continue
		}

		balUSD := s.balance.Total
		availUSD := s.balance.Available
		if s.balance.Currency == "XBt" {
			// Convert satoshi → BTC → USD (GetBalance already divides by 1e8)
			balUSD = s.balance.Total * btcRoughUSD
			availUSD = s.balance.Available * btcRoughUSD
		}

		totalBalance += balUSD
		sb.WriteString(fmt.Sprintf("%s:%s  $%.2f (avail: $%.2f) [PERP]\n",
			s.name, padding, balUSD, availUSD))

		// Spot balance (if available and non-zero)
		if s.spotBalErr != nil {
			hr.log.Warn("health reporter: GetSpotBalance failed",
				zap.String("exchange", s.name),
				zap.Error(s.spotBalErr),
			)
		} else if s.spotBalance != nil && s.spotBalance.Total > 0 {
			spotPadding := strings.Repeat(" ", len(s.name)+1) // align under the exchange name + ':'
			totalBalance += s.spotBalance.Total
			sb.WriteString(fmt.Sprintf("%s%s  $%.2f (avail: $%.2f) [SPOT]\n",
				spotPadding, padding, s.spotBalance.Total, s.spotBalance.Available))
		}
	}

	sb.WriteString("─────────────────\n")
	sb.WriteString(fmt.Sprintf("Total:   $%.2f\n", totalBalance))

	// ── POSITIONS ─────────────────────────────────────────────────────────────
	sb.WriteString("\n═══ POSITIONS ═══\n")

	// For net imbalance: map normalized base asset → signed USD exposure.
	netImbalance := make(map[string]float64)

	totalExposure := 0.0

	for _, s := range snapshots {
		sb.WriteString(s.name + ":\n")

		if s.posErr != nil {
			hr.log.Warn("health reporter: GetPositions failed",
				zap.String("exchange", s.name),
				zap.Error(s.posErr),
			)
			sb.WriteString(fmt.Sprintf("  ERROR: %v\n", s.posErr))
			continue
		}

		if len(s.positions) == 0 {
			sb.WriteString("  (none)\n")
			continue
		}

		for _, pos := range s.positions {
			sideStr := "LONG"
			sign := 1.0
			if pos.Side == SideSell {
				sideStr = "SHORT"
				sign = -1.0
			}

			pnlSign := "+"
			if pos.UnrealizedPnL < 0 {
				pnlSign = ""
			}

			// Display size: round to reasonable precision.
			sizeStr := formatSize(pos.Size)
			priceStr := formatPrice(pos.EntryPrice)

			// BitMEX unrealisedPnl is always in satoshi regardless of margin mode
			pnlUSD := pos.UnrealizedPnL
			if s.name == "bitmex" {
				pnlUSD = pos.UnrealizedPnL / 1e8 * btcRoughUSD
			}

			sb.WriteString(fmt.Sprintf("  %s %s %s @ $%s [PERP] (PnL: %s$%.2f)\n",
				normalizeSymbol(pos.Symbol), sideStr, sizeStr, priceStr, pnlSign, pnlUSD))

			// Accumulate exposure and net imbalance by base asset.
			exposureUSD := pos.Size * pos.EntryPrice
			if pos.EntryPrice <= 0 {
				exposureUSD = pos.Size * roughPriceForSymbol(pos.Symbol)
			}
			if s.name == "bitmex" {
				// BitMEX positions: Size is already in base units (converted in GetPositions)
				// exposureUSD is correct as-is
			}
			totalExposure += exposureUSD

			base := baseAssetFromSymbol(pos.Symbol)
			netImbalance[base] += sign * exposureUSD
		}
	}

	// ── RISK ──────────────────────────────────────────────────────────────────
	sb.WriteString("\n═══ RISK ═══\n")
	sb.WriteString(fmt.Sprintf("Total Exposure: $%.2f\n", totalExposure))

	leverage := 0.0
	if totalBalance > 0 {
		leverage = totalExposure / totalBalance
	}
	maxLeverage := 3.5
	sb.WriteString(fmt.Sprintf("Leverage: %.1fx / %.1fx max\n", leverage, maxLeverage))

	// Net imbalance per asset (skip near-zero values).
	imbalanceParts := make([]string, 0, len(netImbalance))
	assets := make([]string, 0, len(netImbalance))
	for asset := range netImbalance {
		assets = append(assets, asset)
	}
	sort.Strings(assets)
	for _, asset := range assets {
		val := netImbalance[asset]
		if math.Abs(val) < 1.0 {
			continue // ignore sub-dollar imbalances
		}
		sign := ""
		if val > 0 {
			sign = "+"
		}
		imbalanceParts = append(imbalanceParts, fmt.Sprintf("%s %s$%.2f", asset, sign, val))
	}
	if len(imbalanceParts) > 0 {
		sb.WriteString("Net Imbalance: " + strings.Join(imbalanceParts, ", ") + "\n")
	} else {
		sb.WriteString("Net Imbalance: balanced\n")
	}

	sb.WriteString(fmt.Sprintf("\n🕐 %s UTC", time.Now().UTC().Format("2006-01-02 15:04")))

	return sb.String()
}

// formatSize formats a position size with appropriate decimal places.
func formatSize(size float64) string {
	if size >= 100 {
		return fmt.Sprintf("%.0f", size)
	}
	if size >= 1 {
		return fmt.Sprintf("%.2f", size)
	}
	return fmt.Sprintf("%.4f", size)
}

// formatPrice formats an entry price with appropriate decimal places.
func formatPrice(price float64) string {
	if price >= 10_000 {
		return fmt.Sprintf("%.0f", price)
	}
	if price >= 100 {
		return fmt.Sprintf("%.2f", price)
	}
	return fmt.Sprintf("%.4f", price)
}

// normalizeSymbol converts exchange-native symbols to a short readable form.
// e.g. "SOLUSD" → "SOL", "SOL_USDC-PERPETUAL" → "SOL", "XBTUSD" → "BTC"
func normalizeSymbol(symbol string) string {
	// BitMEX aliases
	if symbol == "XBTUSD" || symbol == "XBT" {
		return "BTC"
	}
	// Strip common suffixes — longer/more-specific first to avoid partial matches
	for _, suffix := range []string{"-PERPETUAL", "-SWAP-USDT", "-SWAP-USDC", "-USDT", "-USDC", "-USD", "_USDC", "_USDT", "USDT", "USDC", "USD", "PERP"} {
		if strings.HasSuffix(symbol, suffix) {
			base := strings.TrimSuffix(symbol, suffix)
			if base != "" {
				return base
			}
		}
	}
	// Hyphen-separated: "SOL-USDT" → "SOL"
	if idx := strings.Index(symbol, "-"); idx > 0 {
		return symbol[:idx]
	}
	return symbol
}

// baseAssetFromSymbol extracts the base asset name from an exchange symbol.
// Used to group positions by asset for net imbalance reporting.
func baseAssetFromSymbol(symbol string) string {
	normalized := normalizeSymbol(symbol)
	// Handle dYdX format: "SOL-USD" → "SOL"
	if idx := strings.Index(normalized, "-"); idx > 0 {
		return normalized[:idx]
	}
	return normalized
}

// roughPriceForSymbol returns a rough USD price for a given exchange symbol,
// used as fallback when entry price is zero.
func roughPriceForSymbol(symbol string) float64 {
	base := baseAssetFromSymbol(symbol)
	if price, ok := roughPriceUSD[base]; ok {
		return price
	}
	return defaultRoughPrice
}
