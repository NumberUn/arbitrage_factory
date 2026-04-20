package main

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"sync"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// CrossCheck — HTTP↔WS orderbook cross-verification
// =============================================================================
//
// Integration (already done in main.go):
//   globalCrossCheck = NewCrossCheck(logger)
//   go globalCrossCheck.Start(ctx)
//   // Each parser registers itself in runExchangeParser():
//   globalCrossCheck.Register(slug, parserEntry{parser, restURL, pairs})
//
// Individual parsers opt-in by implementing RESTOrderbookFetcher interface.

// RESTOrderbookFetcher is an optional interface that parsers can implement
// to support HTTP↔WS cross-checking. Parsers that implement this get
// periodic REST snapshot comparison against their WS cache.
type RESTOrderbookFetcher interface {
	// FetchOrderbookREST fetches a fresh orderbook snapshot via REST API.
	// restURL is the base REST URL from config (e.g. "https://api.binance.com").
	// symbol is the native symbol (e.g. "BTCUSDT").
	// Returns top levels (at least 5 per side).
	FetchOrderbookREST(restURL string, symbol string) (*RawOrderbook, error)

	// GetWSBook returns the current WS-cached orderbook for a symbol.
	// Returns nil if no book is cached yet.
	GetWSBook(symbol string) *RawOrderbook
}

// parserEntry groups a parser with its REST URL and subscribed pairs.
type parserEntry struct {
	parser  ExchangeParser
	restURL string
	pairs   []string
}

// CrossCheckConfig holds configurable thresholds
type CrossCheckConfig struct {
	Interval          time.Duration // how often to check (default 10min)
	PriceToleranceBps float64       // price divergence threshold for alert (default 50 bps)
	PriceWarnBps      float64       // price divergence threshold for warning log (default 20 bps)
	SizeTolerancePct  float64       // size divergence threshold (default 50%)
	TopN              int           // how many levels to compare (default 3)
}

// CrossCheck periodically compares REST snapshots against WS cache
type CrossCheck struct {
	mu      sync.Mutex
	logger  *zap.Logger
	config  CrossCheckConfig
	parsers map[string]parserEntry
	results map[string]*crossCheckResult
}

type crossCheckResult struct {
	exchange     string
	pair         string
	lastCheck    time.Time
	okCount      int64
	failCount    int64
	lastDriftBps float64 // max price drift in last check
	suspicious   bool    // set true on critical divergence
}

// NewCrossCheck initializes a new CrossCheck with default config.
// Overrides can be set via environment variables.
func NewCrossCheck(logger *zap.Logger) *CrossCheck {
	cfg := CrossCheckConfig{
		Interval:          10 * time.Minute,
		PriceToleranceBps: 50,
		PriceWarnBps:      20,
		SizeTolerancePct:  50,
		TopN:              3,
	}

	if v := os.Getenv("CROSSCHECK_INTERVAL_MIN"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.Interval = time.Duration(n) * time.Minute
		}
	}
	if v := os.Getenv("CROSSCHECK_PRICE_TOLERANCE_BPS"); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil && n > 0 {
			cfg.PriceToleranceBps = n
		}
	}
	if v := os.Getenv("CROSSCHECK_PRICE_WARN_BPS"); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil && n > 0 {
			cfg.PriceWarnBps = n
		}
	}
	if v := os.Getenv("CROSSCHECK_SIZE_TOLERANCE_PCT"); v != "" {
		if n, err := strconv.ParseFloat(v, 64); err == nil && n > 0 {
			cfg.SizeTolerancePct = n
		}
	}
	if v := os.Getenv("CROSSCHECK_TOP_N"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.TopN = n
		}
	}

	return &CrossCheck{
		logger:  logger,
		config:  cfg,
		parsers: make(map[string]parserEntry),
		results: make(map[string]*crossCheckResult),
	}
}

// Register adds a parser entry to the cross-check registry.
// Thread-safe; can be called from any goroutine after NewCrossCheck.
func (cc *CrossCheck) Register(slug string, entry parserEntry) {
	cc.mu.Lock()
	cc.parsers[slug] = entry
	cc.mu.Unlock()
}

// Start runs the cross-check loop. It waits 2 minutes for WS caches to fill,
// then checks every config.Interval.
func (cc *CrossCheck) Start(ctx context.Context) {
	cc.logger.Info("crosscheck starting",
		zap.Duration("interval", cc.config.Interval),
		zap.Float64("price_tolerance_bps", cc.config.PriceToleranceBps),
		zap.Int("top_n", cc.config.TopN),
	)

	// Initial warmup — let WS caches fill
	select {
	case <-time.After(2 * time.Minute):
	case <-ctx.Done():
		return
	}

	ticker := time.NewTicker(cc.config.Interval)
	defer ticker.Stop()

	// Run immediately after warmup, then on ticker
	cc.runAll(ctx)

	for {
		select {
		case <-ticker.C:
			cc.runAll(ctx)
		case <-ctx.Done():
			cc.logger.Info("crosscheck stopping")
			return
		}
	}
}

// runAll iterates over all parsers and pairs, running cross-checks.
func (cc *CrossCheck) runAll(ctx context.Context) {
	cc.mu.Lock()
	snapshot := make(map[string]parserEntry, len(cc.parsers))
	for k, v := range cc.parsers {
		snapshot[k] = v
	}
	cc.mu.Unlock()

	for slug, entry := range snapshot {
		// Type-assert to RESTOrderbookFetcher — skip if not implemented
		fetcher, ok := entry.parser.(RESTOrderbookFetcher)
		if !ok {
			continue
		}

		for _, pair := range entry.pairs {
			// Respect context cancellation between pairs
			select {
			case <-ctx.Done():
				return
			default:
			}

			symbol := entry.parser.GetPairSymbol(pair)

			wsBook := fetcher.GetWSBook(symbol)
			if wsBook == nil {
				cc.logger.Debug("crosscheck: no WS book yet",
					zap.String("exchange", slug),
					zap.String("pair", pair),
				)
				continue
			}

			restBook, err := fetcher.FetchOrderbookREST(entry.restURL, symbol)
			if err != nil {
				cc.logger.Warn("crosscheck: REST fetch failed",
					zap.String("exchange", slug),
					zap.String("pair", pair),
					zap.Error(err),
				)
				continue
			}

			if restBook == nil || len(restBook.Bids) == 0 || len(restBook.Asks) == 0 {
				cc.logger.Warn("crosscheck: REST book empty",
					zap.String("exchange", slug),
					zap.String("pair", pair),
				)
				continue
			}

			cc.compareLevels(wsBook, restBook, slug, pair)
		}
	}
}

// compareLevels compares top-N bids and asks between WS and REST books.
func (cc *CrossCheck) compareLevels(wsBook, restBook *RawOrderbook, exchange, pair string) {
	topN := cc.config.TopN

	wsBids := wsBook.Bids[:min(topN, len(wsBook.Bids))]
	wsAsks := wsBook.Asks[:min(topN, len(wsBook.Asks))]
	restBids := restBook.Bids[:min(topN, len(restBook.Bids))]
	restAsks := restBook.Asks[:min(topN, len(restBook.Asks))]

	// Compare bid prices
	maxDriftBps := 0.0
	for i := 0; i < min(len(wsBids), len(restBids)); i++ {
		if restBids[i].Price > 0 {
			driftBps := math.Abs(wsBids[i].Price-restBids[i].Price) / restBids[i].Price * 10000
			if driftBps > maxDriftBps {
				maxDriftBps = driftBps
			}
		}
	}
	// Compare ask prices
	for i := 0; i < min(len(wsAsks), len(restAsks)); i++ {
		if restAsks[i].Price > 0 {
			driftBps := math.Abs(wsAsks[i].Price-restAsks[i].Price) / restAsks[i].Price * 10000
			if driftBps > maxDriftBps {
				maxDriftBps = driftBps
			}
		}
	}

	// Check for crossed books
	wsCrossed := len(wsBids) > 0 && len(wsAsks) > 0 && wsBids[0].Price >= wsAsks[0].Price
	restCrossed := len(restBids) > 0 && len(restAsks) > 0 && restBids[0].Price >= restAsks[0].Price

	// Check for side mismatch (WS bid > REST ask or vice versa — indicates side mapping bug)
	sideMismatch := false
	if len(wsBids) > 0 && len(restAsks) > 0 {
		if wsBids[0].Price > restAsks[0].Price*1.01 { // WS best bid > REST best ask by >1%
			sideMismatch = true
		}
	}

	key := exchange + ":" + pair
	cc.mu.Lock()
	result := cc.getOrCreate(key, exchange, pair)
	result.lastCheck = time.Now()
	result.lastDriftBps = maxDriftBps

	// Evaluate
	critical := false
	if maxDriftBps > cc.config.PriceToleranceBps || wsCrossed || sideMismatch {
		result.failCount++
		result.suspicious = true
		critical = true
	} else {
		result.okCount++
		if maxDriftBps < cc.config.PriceWarnBps {
			result.suspicious = false // recovered
		}
	}
	cc.mu.Unlock()

	if critical {
		cc.sendCriticalAlert(exchange, pair, wsBids, wsAsks, restBids, restAsks, maxDriftBps, wsCrossed, sideMismatch, restCrossed)
	} else if maxDriftBps > cc.config.PriceWarnBps {
		cc.logger.Warn("crosscheck: moderate drift",
			zap.String("exchange", exchange),
			zap.String("pair", pair),
			zap.Float64("drift_bps", maxDriftBps),
		)
	} else {
		cc.logger.Debug("crosscheck: OK",
			zap.String("exchange", exchange),
			zap.String("pair", pair),
			zap.Float64("drift_bps", maxDriftBps),
		)
	}
}

// getOrCreate returns the crossCheckResult for the given key, creating it if needed.
// Must be called with cc.mu held.
func (cc *CrossCheck) getOrCreate(key, exchange, pair string) *crossCheckResult {
	r, exists := cc.results[key]
	if !exists {
		r = &crossCheckResult{
			exchange: exchange,
			pair:     pair,
		}
		cc.results[key] = r
	}
	return r
}

// sendCriticalAlert sends a Telegram notification for critical cross-check divergence.
func (cc *CrossCheck) sendCriticalAlert(
	exchange, pair string,
	wsBids, wsAsks, restBids, restAsks []OrderLevel,
	maxDriftBps float64,
	wsCrossed, sideMismatch, restCrossed bool,
) {
	cc.logger.Error("crosscheck: CRITICAL divergence",
		zap.String("exchange", exchange),
		zap.String("pair", pair),
		zap.Float64("drift_bps", maxDriftBps),
		zap.Bool("ws_crossed", wsCrossed),
		zap.Bool("side_mismatch", sideMismatch),
	)

	token := os.Getenv("TELEGRAM_BOT_TOKEN")
	chatID := os.Getenv("TELEGRAM_CHAT_ID")

	if token == "" || chatID == "" {
		cc.logger.Warn("telegram credentials not configured, skipping crosscheck alert")
		return
	}

	yesNo := func(b bool) string {
		if b {
			return "yes"
		}
		return "no"
	}

	message := fmt.Sprintf(
		"🔀 CROSSCHECK ALERT: HTTP↔WS divergence\n\n"+
			"Exchange: %s\nPair: %s\nMax drift: %.1f bps\n"+
			"WS crossed: %s\nSide mismatch: %s\n\n"+
			"WS top-3 bids:  %s\nWS top-3 asks:  %s\n"+
			"REST top-3 bids: %s\nREST top-3 asks: %s\n\n"+
			"⚠️ WS cache likely corrupt. Check parser sequence/delta logic.",
		exchange, pair, maxDriftBps,
		yesNo(wsCrossed), yesNo(sideMismatch),
		formatLevels(wsBids), formatLevels(wsAsks),
		formatLevels(restBids), formatLevels(restAsks),
	)

	go func() {
		apiURL := fmt.Sprintf("https://api.telegram.org/bot%s/sendMessage", token)
		data := url.Values{
			"chat_id": {chatID},
			"text":    {message},
		}

		resp, err := http.PostForm(apiURL, data)
		if err != nil {
			cc.logger.Error("failed to send crosscheck telegram alert", zap.Error(err))
			return
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			cc.logger.Error("crosscheck telegram alert returned non-OK status",
				zap.Int("status_code", resp.StatusCode),
			)
			return
		}

		cc.logger.Info("crosscheck telegram alert sent",
			zap.String("exchange", exchange),
			zap.String("pair", pair),
		)
	}()
}

// formatLevels formats a slice of OrderLevel as "p1@q1 | p2@q2 | p3@q3".
func formatLevels(levels []OrderLevel) string {
	s := ""
	for i, l := range levels {
		if i > 0 {
			s += " | "
		}
		s += fmt.Sprintf("%g@%g", l.Price, l.Qty)
	}
	return s
}

// IsSuspicious returns true if any pair on this exchange is marked suspicious.
func (cc *CrossCheck) IsSuspicious(exchange string) bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()

	for _, r := range cc.results {
		if r.exchange == exchange && r.suspicious {
			return true
		}
	}
	return false
}

// GetResults returns a copy of all cross-check results for health dashboards.
func (cc *CrossCheck) GetResults() map[string]*crossCheckResult {
	cc.mu.Lock()
	defer cc.mu.Unlock()

	out := make(map[string]*crossCheckResult, len(cc.results))
	for k, v := range cc.results {
		cp := *v
		out[k] = &cp
	}
	return out
}
