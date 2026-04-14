package main

import (
	"math/rand"
	"sort"
	"strings"
	"sync"
	"time"

	"go.uber.org/zap"
)

// stableQuotes defines quote assets that are treated as equivalent for pair matching.
// USD (fiat/USDC-settled), USDT, and USDC are all "dollar-equivalent" for arbitrage.
var stableQuotes = map[string]bool{
	"USD":  true,
	"USDT": true,
	"USDC": true,
}

// normalizeQuote returns a canonical base pair for comparison.
// "BTC/USDT" → "BTC/$", "BTC/USD" → "BTC/$", "BTC/USDC" → "BTC/$"
// Non-stable quotes are left unchanged: "BTC/ETH" → "BTC/ETH"
func normalizeQuote(pair string) string {
	parts := strings.Split(pair, "/")
	if len(parts) != 2 {
		return pair
	}
	if stableQuotes[parts[1]] {
		return parts[0] + "/$"
	}
	return pair
}

// =============================================================================
// UnifiedPairSelector — cross-exchange pair coordination
//
// Replaces per-exchange independent pair selection with unified coordination.
// Ensures all exchanges subscribe to the same CORE set of pairs for each
// market type (spot, perp), with optional EXTRA pairs for those with higher
// subscription limits.
//
// Algorithm:
// 1. FetchAllTickers: parallel REST calls to all exchanges, per market type
// 2. FindCommonPairs: intersection of pairs available on ALL exchanges
// 3. SelectCorePairs: exclude top N by avg volume, shuffle tail, pick CORE
// 4. SelectExtraPairs: cross-market candidates, then random fill
// 5. Return resolved pairs per exchange per market type
// =============================================================================

// UnifiedPairSelector resolves pairs across all exchanges
type UnifiedPairSelector struct {
	config *Config
	logger *zap.Logger
}

// ResolvedPairs maps exchange slug → market type → list of canonical pairs
// If a market type maps to nil, unified selection was skipped for that market
// (only 1 participant or all fetch failures)
type ResolvedPairs map[string]map[string][]string

// participantInfo holds info for one exchange in a unified selection round
type participantInfo struct {
	slug    string
	config  PairSelectionConfig
	tickers map[string]float64 // pair → 24h quote volume
}

// NewUnifiedPairSelector creates a new unified pair selector
func NewUnifiedPairSelector(config *Config, logger *zap.Logger) *UnifiedPairSelector {
	return &UnifiedPairSelector{
		config: config,
		logger: logger.With(zap.String("component", "unified_pair_selector")),
	}
}

// ResolvePairs performs the full unified selection across all exchanges.
// Returns ResolvedPairs mapping (exchange slug → market type → pairs).
// For market types with only 1 participant, returns nil to signal independent selection.
// On fetch failures, falls back to nil for that exchange+market (independent selection).
func (ups *UnifiedPairSelector) ResolvePairs() (ResolvedPairs, error) {
	result := make(ResolvedPairs)

	// Phase 1: Fetch tickers from ALL exchanges in parallel
	allTickers := ups.fetchAllTickers()

	// Phase 2: For each market type, do unified selection
	marketTypes := ups.collectMarketTypes()

	for _, mt := range marketTypes {
		// Collect exchanges that have this market type with dynamic selection
		var participants []participantInfo

		for _, exch := range ups.config.Exchanges {
			mktCfg, ok := exch.Markets[mt]
			if !ok || mktCfg.PairSelection == nil || mktCfg.PairSelection.Mode != "dynamic" {
				continue
			}

			key := exch.Slug + "/" + mt
			tickers, ok := allTickers[key]
			if !ok || tickers == nil {
				// Fetch failed for this exchange+market, skip from unified
				continue
			}

			// Build volume map from fetched tickers
			volMap := make(map[string]float64)
			for _, t := range tickers {
				volMap[t.pair] = t.quoteVolume
			}

			participants = append(participants, participantInfo{
				slug:    exch.Slug,
				config:  *mktCfg.PairSelection,
				tickers: volMap,
			})
		}

		if len(participants) < 2 {
			// Only 0 or 1 exchange for this market → skip unified, use independent selection
			// (result[slug][mt] remains unset, callers will use independent SelectPairs)
			continue
		}

		// Phase 2a: Find common pairs (intersection across ALL participants)
		commonPairs := ups.findCommonPairs(participants)

		if len(commonPairs) == 0 {
			ups.logger.Warn("no common pairs found for market type",
				zap.String("market_type", mt),
				zap.Int("num_participants", len(participants)),
			)
			continue
		}

		// Phase 2b: Determine CORE size and exclusion threshold
		// Use MIN slots across participants (everyone must fit CORE).
		// Use MIN exclude_top_n: if ANY exchange wants top pairs (exclude=0),
		// CORE must include them so that exchange gets them via unified selection.
		// Exchanges that want to avoid top pairs can still benefit from CORE
		// because cross-exchange comparison requires matching pairs.
		minSlots := participants[0].config.MaxPairs
		minExcludeTop := participants[0].config.ExcludeTopN
		for _, p := range participants[1:] {
			if p.config.MaxPairs < minSlots {
				minSlots = p.config.MaxPairs
			}
			if p.config.ExcludeTopN < minExcludeTop {
				minExcludeTop = p.config.ExcludeTopN
			}
		}

		// Phase 2c: Sort common pairs by AVERAGE volume, using normalized matching.
		// Group common pairs by normalized form, compute volume for each normalized pair,
		// pick the highest-volume variant as representative for sorting.
		type commonPair struct {
			pair   string
			avgVol float64
		}

		// Group common pairs by normalized form, pick the highest-volume variant as representative
		normGroups := make(map[string][]string)
		for _, pair := range commonPairs {
			norm := normalizeQuote(pair)
			normGroups[norm] = append(normGroups[norm], pair)
		}

		var sortedCommon []commonPair
		for norm, variants := range normGroups {
			_ = norm
			// Calculate average volume across ALL participants for this normalized pair.
			// Each participant contributes the volume of whichever variant they have.
			totalVol := 0.0
			for _, p := range participants {
				bestVol := 0.0
				for _, v := range variants {
					if vol, ok := p.tickers[v]; ok && vol > bestVol {
						bestVol = vol
					}
				}
				totalVol += bestVol
			}
			avgVol := totalVol / float64(len(participants))

			// Use the first variant as representative for now
			sortedCommon = append(sortedCommon, commonPair{pair: variants[0], avgVol: avgVol})
		}

		sort.Slice(sortedCommon, func(i, j int) bool {
			return sortedCommon[i].avgVol > sortedCommon[j].avgVol
		})

		// Exclude top N by average volume
		excludeN := minExcludeTop
		if excludeN >= len(sortedCommon) {
			excludeN = len(sortedCommon) - 1
		}
		if excludeN < 0 {
			excludeN = 0
		}
		tail := sortedCommon[excludeN:]

		// Phase 2d: Shuffle tail, pick CORE
		coreSize := minSlots
		if coreSize > len(tail) {
			coreSize = len(tail)
		}

		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		rng.Shuffle(len(tail), func(i, j int) {
			tail[i], tail[j] = tail[j], tail[i]
		})

		core := make([]string, coreSize)
		for i := 0; i < coreSize; i++ {
			core[i] = tail[i].pair
		}

		// Phase 2e: Assign pairs to participants, using each exchange's own quote variant.
		// Build normalized → core representative mapping to enable lookup of each participant's variant.
		coreNormSet := make(map[string]bool, len(core))
		for _, p := range core {
			coreNormSet[normalizeQuote(p)] = true
		}

		for _, p := range participants {
			// Map core pairs to this participant's own variant
			var final []string
			for _, corePair := range core {
				norm := normalizeQuote(corePair)
				// Find this participant's variant of the normalized pair
				found := false
				for pair := range p.tickers {
					if normalizeQuote(pair) == norm {
						final = append(final, pair)
						found = true
						break
					}
				}
				if !found {
					// Participant doesn't have this variant — shouldn't happen after intersection
					// but be safe, use the core representative
					final = append(final, corePair)
				}
			}

			extraSlots := p.config.MaxPairs - len(final)
			if extraSlots > 0 {
				extra := ups.selectExtraPairs(p.slug, mt, p.tickers, coreNormSet, allTickers, extraSlots, rng)
				final = append(final, extra...)
			}

			if result[p.slug] == nil {
				result[p.slug] = make(map[string][]string)
			}
			result[p.slug][mt] = final

			// Log assignment
			ups.logger.Info("unified pair selection assigned",
				zap.String("exchange", p.slug),
				zap.String("market_type", mt),
				zap.Int("core_pairs", len(core)),
				zap.Int("extra_pairs", len(final)-len(core)),
				zap.Int("total_pairs", len(final)),
			)
		}
	}

	return result, nil
}

// fetchAllTickers fetches tickers from all exchanges in parallel.
// Returns map[slug+"/"+marketType] → []tickerInfo (filtered by quote and min_volume)
func (ups *UnifiedPairSelector) fetchAllTickers() map[string][]tickerInfo {
	type result struct {
		key     string
		tickers []tickerInfo
	}

	var wg sync.WaitGroup
	ch := make(chan result, 10)

	for _, exch := range ups.config.Exchanges {
		for mt, mktCfg := range exch.Markets {
			if mktCfg.PairSelection == nil || mktCfg.PairSelection.Mode != "dynamic" {
				continue
			}

			// Capture loop variables for goroutine
			exch := exch
			mt := mt
			mktCfg := mktCfg

			wg.Add(1)
			go func() {
				defer wg.Done()

				// Determine REST URL for this market type
				restURL := exch.RestURL
				if (mt == "perp" || mt == "futures") && exch.Parser == "binance" {
					restURL = "https://fapi.binance.com"
				}

				// Create PairSelector and fetch tickers
				ps := NewPairSelector(restURL, exch.Parser, mt, *mktCfg.PairSelection, ups.logger)
				tickers, err := ps.fetchTickers()
				if err != nil {
					ups.logger.Warn("fetch tickers failed",
						zap.String("exchange", exch.Slug),
						zap.String("market", mt),
						zap.Error(err),
					)
					ch <- result{key: exch.Slug + "/" + mt, tickers: nil}
					return
				}

				// Apply quote and min_volume filters
				var filtered []tickerInfo
				for _, t := range tickers {
					if mktCfg.PairSelection.QuoteFilter != "" {
						parts := strings.Split(t.pair, "/")
						if len(parts) != 2 || parts[1] != mktCfg.PairSelection.QuoteFilter {
							continue
						}
					}
					if mktCfg.PairSelection.MinVolumeUSD > 0 && t.quoteVolume < mktCfg.PairSelection.MinVolumeUSD {
						continue
					}
					filtered = append(filtered, t)
				}

				ch <- result{key: exch.Slug + "/" + mt, tickers: filtered}
			}()
		}
	}

	go func() {
		wg.Wait()
		close(ch)
	}()

	out := make(map[string][]tickerInfo)
	for r := range ch {
		out[r.key] = r.tickers
	}
	return out
}

// findCommonPairs returns pairs available on ALL participants (intersection).
// Uses normalized quote matching: BTC/USDT, BTC/USD, and BTC/USDC are treated as the same pair.
// Returns all original pair variants whose normalized form is common across all participants.
func (ups *UnifiedPairSelector) findCommonPairs(participants []participantInfo) []string {
	if len(participants) == 0 {
		return nil
	}

	// Count how many participants have each normalized pair
	normCount := make(map[string]int)
	for _, p := range participants {
		seenNorm := make(map[string]bool)
		for pair := range p.tickers {
			norm := normalizeQuote(pair)
			if !seenNorm[norm] {
				normCount[norm]++
				seenNorm[norm] = true
			}
		}
	}

	// A normalized pair is common if ALL participants have it
	required := len(participants)
	commonNorms := make(map[string]bool)
	for norm, count := range normCount {
		if count == required {
			commonNorms[norm] = true
		}
	}

	// Return all original pairs whose normalized form is common.
	// This means if BTC/USDT and BTC/USD both normalize to BTC/$,
	// and BTC/$ is common, both original pairs are returned.
	// Each exchange will only see its own variant in the ticker map.
	var common []string
	seen := make(map[string]bool)
	for _, p := range participants {
		for pair := range p.tickers {
			norm := normalizeQuote(pair)
			if commonNorms[norm] && !seen[pair] {
				common = append(common, pair)
				seen[pair] = true
			}
		}
	}

	return common
}

// selectExtraPairs picks extra pairs for an exchange with more slots than CORE.
// coreNormSet contains normalized forms of core pairs to exclude.
// Priority:
// 1. Cross-market candidates (pairs available on same exchange in other market types)
// 2. Random from remaining volume-filtered pairs on this exchange
func (ups *UnifiedPairSelector) selectExtraPairs(
	slug, marketType string,
	myTickers map[string]float64,
	coreNormSet map[string]bool,
	allTickers map[string][]tickerInfo,
	extraSlots int,
	rng *rand.Rand,
) []string {
	var candidates []string

	// Priority 1: Pairs available on this exchange in OTHER market types
	// (enables cross-market arbitrage: spot↔perp on same exchange)
	for key, tickers := range allTickers {
		parts := strings.SplitN(key, "/", 2)
		if len(parts) != 2 {
			continue
		}
		exchSlug := parts[0]
		otherMT := parts[1]

		// Only consider OTHER market types on the SAME exchange
		if exchSlug != slug || otherMT == marketType {
			continue
		}

		// Build set of pairs available in the other market type
		otherPairs := make(map[string]bool)
		for _, t := range tickers {
			otherPairs[t.pair] = true
		}

		// Add pairs that are in my exchange, not in core (by normalized form), and in other market type
		for pair := range myTickers {
			if !coreNormSet[normalizeQuote(pair)] && otherPairs[pair] {
				candidates = append(candidates, pair)
			}
		}
	}

	// Deduplicate candidates
	seen := make(map[string]bool)
	var deduped []string
	for _, p := range candidates {
		if !seen[p] {
			seen[p] = true
			deduped = append(deduped, p)
		}
	}
	candidates = deduped

	// Shuffle cross-market candidates
	rng.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})

	// Fill first N slots with cross-market candidates
	var extra []string
	for _, c := range candidates {
		if len(extra) >= extraSlots {
			break
		}
		extra = append(extra, c)
	}

	// Priority 2: Fill remaining slots with random non-core pairs from this exchange
	if len(extra) < extraSlots {
		var remaining []string
		for pair := range myTickers {
			if !coreNormSet[normalizeQuote(pair)] && !seen[pair] {
				remaining = append(remaining, pair)
			}
		}

		rng.Shuffle(len(remaining), func(i, j int) {
			remaining[i], remaining[j] = remaining[j], remaining[i]
		})

		for _, r := range remaining {
			if len(extra) >= extraSlots {
				break
			}
			extra = append(extra, r)
		}
	}

	return extra
}

// collectMarketTypes returns unique market types across all exchanges
func (ups *UnifiedPairSelector) collectMarketTypes() []string {
	seen := make(map[string]bool)
	var types []string
	for _, exch := range ups.config.Exchanges {
		for mt := range exch.Markets {
			if !seen[mt] {
				seen[mt] = true
				types = append(types, mt)
			}
		}
	}
	return types
}
