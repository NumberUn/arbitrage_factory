package main

import (
	"fmt"
	"sort"
	"sync"
	"time"
)

// =============================================================================
// Latency estimation for exchanges that don't include timestamps in messages
//
// Binance Spot @depth20 has no exchange timestamp. But we know the push
// interval: 100ms. We can estimate latency from inter-arrival timing:
//
//   Expected arrival:  t0, t0+100ms, t0+200ms, ...
//   Actual arrival:    t0+Δ, t0+100ms+Δ, t0+200ms+Δ, ...
//
// Where Δ = constant network latency (one-way).
// In practice: latency ≈ (arrival_time - expected_push_time) mod push_interval
// Simplified: track rolling average of (arrival_interval - push_interval).
// If intervals are stable at ~100ms, any systematic offset is the latency.
//
// More practical approach used here:
//   Observe actual inter-arrival intervals over a rolling window.
//   p50 of intervals ≈ push_interval (clean signal).
//   Latency estimate = measured_interval - push_interval_ms.
//   When intervals cluster tightly around push_interval → low jitter.
//   High jitter = unstable connection.
// =============================================================================

// IntervalLatencyTracker estimates latency from message inter-arrival timing
// for exchanges that don't provide server-side timestamps.
type IntervalLatencyTracker struct {
	mu              sync.Mutex
	pushIntervalUs  int64     // expected push interval (µs precision)
	lastArrival     time.Time // time we received the previous message
	intervals       []int64   // ring buffer of measured inter-arrival intervals (µs)
	idx             int
	windowSize      int
}

// NewIntervalLatencyTracker creates a tracker for a given push interval.
// pushIntervalMs: the exchange's declared update frequency (e.g. 100 for @100ms streams).
// Internally stores in microseconds for precision.
func NewIntervalLatencyTracker(pushIntervalMs int64) *IntervalLatencyTracker {
	const window = 20 // rolling window of last N intervals
	return &IntervalLatencyTracker{
		pushIntervalUs: pushIntervalMs * 1000, // convert ms to µs
		intervals:      make([]int64, window),
		windowSize:     window,
	}
}

// Record records arrival of a new message and returns estimated latency in µs.
// Returns -1 if not enough data yet (first message or interval out of range).
func (t *IntervalLatencyTracker) Record(now time.Time) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.lastArrival.IsZero() {
		t.lastArrival = now
		return -1
	}

	intervalUs := now.Sub(t.lastArrival).Microseconds()
	t.lastArrival = now

	// Ignore intervals that are clearly anomalous (e.g. reconnections, long gaps)
	// Only count intervals within 5x of the expected push interval
	if intervalUs <= 0 || intervalUs > t.pushIntervalUs*5 {
		return -1
	}

	// Store in ring buffer
	t.intervals[t.idx%t.windowSize] = intervalUs
	t.idx++

	// Need at least half the window filled before estimating
	filled := t.idx
	if filled > t.windowSize {
		filled = t.windowSize
	}
	if filled < t.windowSize/2 {
		return -1
	}

	// Estimate latency using MEDIAN of inter-arrival intervals.
	//
	// Why median, not min?
	// min(intervals) fails when jitter makes some intervals < pushInterval:
	//   min=99800µs, push=100000µs → latency = -200µs → clamped to 0.
	// This caused Binance Spot to always show latency_us=0 from low-latency servers.
	//
	// Median is robust to jitter in both directions:
	//   intervals ≈ [99800, 100200, 100500, 99900, 100800, ...]
	//   median ≈ 100300µs → latency ≈ 300µs ✓
	//
	// latency ≈ median(intervals) - push_interval
	sorted := make([]int64, 0, filled)
	for i := 0; i < filled; i++ {
		if t.intervals[i] > 0 {
			sorted = append(sorted, t.intervals[i])
		}
	}
	if len(sorted) == 0 {
		return -1
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	median := sorted[len(sorted)/2]

	latency := median - t.pushIntervalUs
	if latency < 0 {
		latency = 0 // can't have negative latency
	}

	return latency
}

// Jitter returns the standard deviation of recent intervals in µs.
// High jitter = unstable connection.
func (t *IntervalLatencyTracker) Jitter() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	filled := t.idx
	if filled > t.windowSize {
		filled = t.windowSize
	}
	if filled < 2 {
		return 0
	}

	var sum int64
	count := 0
	for i := 0; i < filled; i++ {
		if t.intervals[i] > 0 {
			sum += t.intervals[i]
			count++
		}
	}
	if count == 0 {
		return 0
	}
	mean := sum / int64(count)

	var variance int64
	for i := 0; i < filled; i++ {
		if t.intervals[i] > 0 {
			d := t.intervals[i] - mean
			variance += d * d
		}
	}
	variance /= int64(count)

	// Integer sqrt approximation
	return isqrt(variance)
}

func isqrt(n int64) int64 {
	if n <= 0 {
		return 0
	}
	x := n
	for {
		x1 := (x + n/x) / 2
		if x1 >= x {
			return x
		}
		x = x1
	}
}

// =============================================================================
// LatencyTrackerRegistry — per-exchange-per-pair trackers
// =============================================================================

// LatencyRegistry holds one IntervalLatencyTracker per (exchangeID, pair) key.
// Used by parsers that need interval-based latency estimation.
var LatencyRegistry = &latencyRegistry{
	trackers: make(map[string]*IntervalLatencyTracker),
}

type latencyRegistry struct {
	mu       sync.Mutex
	trackers map[string]*IntervalLatencyTracker
}

// Get returns (or creates) a tracker for the given exchange+pair.
// pushIntervalMs is used only on first creation.
func (r *latencyRegistry) Get(exchangeID int, pair string, pushIntervalMs int64) *IntervalLatencyTracker {
	key := fmt.Sprintf("%d:%s", exchangeID, pair)

	r.mu.Lock()
	defer r.mu.Unlock()

	if t, ok := r.trackers[key]; ok {
		return t
	}
	t := NewIntervalLatencyTracker(pushIntervalMs)
	r.trackers[key] = t
	return t
}
