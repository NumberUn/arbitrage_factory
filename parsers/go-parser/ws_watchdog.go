package main

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

// =============================================================================
// WS Data Watchdog — detects "alive but silent" WebSocket connections
//
// Problem: A WS connection can stay open (pongs arrive, ReadDeadline resets)
// but stop delivering data messages. The existing 90s ReadDeadline timeout
// only fires when the *connection* is dead, not when data stops flowing.
//
// Solution: A separate timer that resets ONLY on data messages (not pongs).
// If no data arrives within the timeout, the watchdog closes the connection,
// forcing the outer reconnect loop to re-establish it.
//
// Usage in parseWebSocket:
//   wd := NewDataWatchdog(60*time.Second, conn, log)
//   wd.Start()
//   defer wd.Stop()
//   // In read loop, after successful parse:
//   wd.Kick()
// =============================================================================

// Closer is anything that can be closed to kill a connection
type Closer interface {
	Close() error
}

// DataWatchdog monitors data flow on a WS connection.
// If Kick() is not called within the timeout, it closes the connection.
type DataWatchdog struct {
	timeout time.Duration
	conn    Closer
	log     *zap.Logger

	timer   *time.Timer
	stopped int32 // atomic flag
	mu      sync.Mutex
}

// NewDataWatchdog creates a watchdog with the given data timeout.
func NewDataWatchdog(timeout time.Duration, conn Closer, log *zap.Logger) *DataWatchdog {
	return &DataWatchdog{
		timeout: timeout,
		conn:    conn,
		log:     log,
	}
}

// Start begins the watchdog timer.
func (w *DataWatchdog) Start() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.timer = time.AfterFunc(w.timeout, w.fire)
}

// Kick resets the watchdog timer. Call this on every data message.
func (w *DataWatchdog) Kick() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.timer != nil && atomic.LoadInt32(&w.stopped) == 0 {
		w.timer.Reset(w.timeout)
	}
}

// Stop disarms the watchdog. Call in defer after Start().
func (w *DataWatchdog) Stop() {
	atomic.StoreInt32(&w.stopped, 1)
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.timer != nil {
		w.timer.Stop()
	}
}

// fire is called when the timer expires — no data received within timeout.
func (w *DataWatchdog) fire() {
	if atomic.LoadInt32(&w.stopped) != 0 {
		return
	}
	w.log.Warn("DATA_WATCHDOG: no data messages received, forcing reconnect",
		zap.Duration("timeout", w.timeout),
	)
	w.conn.Close() // This will cause ReadMessage() to return error → reconnect
}

// =============================================================================
// WS Connection Tracker — global registry of active WS connections
// with real-time diagnostics for health reports
// =============================================================================

// ConnState represents the current state of a WS connection
type ConnState struct {
	ExchangeSlug    string
	MarketType      string
	ConnectedAt     time.Time
	LastDataAt      time.Time // Last data message (not pong)
	DataMsgCount    int64     // Data messages on this connection
	ReconnectCount  int32     // Number of reconnects since startup
	CurrentStatus   string    // "connected", "reconnecting", "dead"
}

// ConnTracker is a global registry of WS connection states
type ConnTracker struct {
	mu    sync.RWMutex
	conns map[string]*ConnState // key: "slug:marketType"
}

var GlobalConnTracker = &ConnTracker{
	conns: make(map[string]*ConnState),
}

func connKey(slug, marketType string) string {
	return fmt.Sprintf("%s:%s", slug, marketType)
}

// OnConnect records a new connection
func (ct *ConnTracker) OnConnect(slug, marketType string) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	key := connKey(slug, marketType)
	if state, ok := ct.conns[key]; ok {
		atomic.AddInt32(&state.ReconnectCount, 1)
		state.ConnectedAt = time.Now()
		state.LastDataAt = time.Time{}
		state.DataMsgCount = 0
		state.CurrentStatus = "connected"
	} else {
		ct.conns[key] = &ConnState{
			ExchangeSlug:  slug,
			MarketType:    marketType,
			ConnectedAt:   time.Now(),
			CurrentStatus: "connected",
		}
	}
}

// OnDisconnect marks connection as reconnecting
func (ct *ConnTracker) OnDisconnect(slug, marketType string) {
	ct.mu.Lock()
	defer ct.mu.Unlock()
	key := connKey(slug, marketType)
	if state, ok := ct.conns[key]; ok {
		state.CurrentStatus = "reconnecting"
	}
}

// OnData records a data message
func (ct *ConnTracker) OnData(slug, marketType string) {
	ct.mu.RLock()
	defer ct.mu.RUnlock()
	key := connKey(slug, marketType)
	if state, ok := ct.conns[key]; ok {
		state.LastDataAt = time.Now()
		atomic.AddInt64(&state.DataMsgCount, 1)
	}
}

// GetStates returns a snapshot of all connection states
func (ct *ConnTracker) GetStates() []ConnState {
	ct.mu.RLock()
	defer ct.mu.RUnlock()
	states := make([]ConnState, 0, len(ct.conns))
	for _, s := range ct.conns {
		states = append(states, ConnState{
			ExchangeSlug:   s.ExchangeSlug,
			MarketType:     s.MarketType,
			ConnectedAt:    s.ConnectedAt,
			LastDataAt:     s.LastDataAt,
			DataMsgCount:   atomic.LoadInt64(&s.DataMsgCount),
			ReconnectCount: atomic.LoadInt32(&s.ReconnectCount),
			CurrentStatus:  s.CurrentStatus,
		})
	}
	return states
}

// GetState returns the state for a specific connection
func (ct *ConnTracker) GetState(slug, marketType string) (ConnState, bool) {
	ct.mu.RLock()
	defer ct.mu.RUnlock()
	key := connKey(slug, marketType)
	if s, ok := ct.conns[key]; ok {
		return ConnState{
			ExchangeSlug:   s.ExchangeSlug,
			MarketType:     s.MarketType,
			ConnectedAt:    s.ConnectedAt,
			LastDataAt:     s.LastDataAt,
			DataMsgCount:   atomic.LoadInt64(&s.DataMsgCount),
			ReconnectCount: atomic.LoadInt32(&s.ReconnectCount),
			CurrentStatus:  s.CurrentStatus,
		}, true
	}
	return ConnState{}, false
}
