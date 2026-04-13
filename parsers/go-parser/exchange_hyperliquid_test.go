package main

import (
	"encoding/json"
	"testing"
	"time"
)

// TestHyperliquidPerpParser_ParseMessage tests parsing a real-looking l2Book WS message for perpetuals.
func TestHyperliquidPerpParser_ParseMessage(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	// Real-looking perpetual orderbook message
	msgData := []byte(`{
		"channel":"l2Book",
		"data":{
			"coin":"BTC",
			"levels":[
				[{"px":"64500.0","sz":"1.234","n":5},{"px":"64490.0","sz":"2.100","n":3}],
				[{"px":"64510.0","sz":"0.567","n":2},{"px":"64520.0","sz":"1.890","n":4}]
			],
			"time":1764867600518
		}
	}`)

	pair := "BTC/USDC"
	ob, err := parser.ParseMessage(msgData, pair)

	if err != nil {
		t.Fatalf("ParseMessage failed: %v", err)
	}

	if ob == nil {
		t.Fatalf("ParseMessage returned nil orderbook")
	}

	// Verify pair
	if ob.Pair != pair {
		t.Errorf("Pair mismatch: got %s, want %s", ob.Pair, pair)
	}

	// Verify market type
	if ob.MarketType != "PERP" {
		t.Errorf("MarketType mismatch: got %s, want PERP", ob.MarketType)
	}

	// Verify quote asset
	if ob.QuoteAsset != "USDC" {
		t.Errorf("QuoteAsset mismatch: got %s, want USDC", ob.QuoteAsset)
	}

	// Verify bids
	if len(ob.Bids) != 2 {
		t.Errorf("Bids length mismatch: got %d, want 2", len(ob.Bids))
	}
	if len(ob.Bids) > 0 {
		if ob.Bids[0].Price != 64500.0 {
			t.Errorf("BidPrice[0] mismatch: got %f, want 64500.0", ob.Bids[0].Price)
		}
		if ob.Bids[0].Qty != 1.234 {
			t.Errorf("BidQty[0] mismatch: got %f, want 1.234", ob.Bids[0].Qty)
		}
	}

	// Verify asks
	if len(ob.Asks) != 2 {
		t.Errorf("Asks length mismatch: got %d, want 2", len(ob.Asks))
	}
	if len(ob.Asks) > 0 {
		if ob.Asks[0].Price != 64510.0 {
			t.Errorf("AskPrice[0] mismatch: got %f, want 64510.0", ob.Asks[0].Price)
		}
		if ob.Asks[0].Qty != 0.567 {
			t.Errorf("AskQty[0] mismatch: got %f, want 0.567", ob.Asks[0].Qty)
		}
	}

	// Verify TsExchange is not zero
	if ob.TsExchange.IsZero() {
		t.Errorf("TsExchange is zero, expected parsed timestamp")
	}

	// Verify TsExchange value (unix ms 1764867600518 -> correct conversion)
	expectedTime := time.UnixMilli(1764867600518)
	if !ob.TsExchange.Equal(expectedTime) {
		t.Errorf("TsExchange mismatch: got %v, want %v", ob.TsExchange, expectedTime)
	}

	// Verify PushIntervalMs
	if ob.PushIntervalMs != 500 {
		t.Errorf("PushIntervalMs mismatch: got %d, want 500", ob.PushIntervalMs)
	}
}

// TestHyperliquidPerpParser_SkipNonBookMessages tests that subscription responses and other
// non-l2Book messages return nil without error.
func TestHyperliquidPerpParser_SkipNonBookMessages(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	tests := []struct {
		name    string
		msgData []byte
		pair    string
	}{
		{
			name: "subscription response",
			msgData: []byte(`{
				"channel":"subscriptionResponse",
				"data":{"method":"subscribe","subscription":{"type":"l2Book","coin":"BTC"}}
			}`),
			pair: "BTC/USDC",
		},
		{
			name: "unknown channel",
			msgData: []byte(`{
				"channel":"unknown",
				"data":{}
			}`),
			pair: "BTC/USDC",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ob, err := parser.ParseMessage(tt.msgData, tt.pair)

			if err != nil {
				t.Fatalf("ParseMessage failed: %v", err)
			}

			if ob != nil {
				t.Errorf("Expected nil orderbook for non-l2Book message, got %v", ob)
			}
		})
	}
}

// TestHyperliquidPerpParser_GetPairSymbol tests GetPairSymbol conversion.
func TestHyperliquidPerpParser_GetPairSymbol(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	tests := []struct {
		pair     string
		expected string
	}{
		{"BTC/USDC", "BTC"},
		{"ETH/USDC", "ETH"},
		{"SOL/USDC", "SOL"},
		{"TRUMP/USDC", "TRUMP"},
	}

	for _, tt := range tests {
		t.Run(tt.pair, func(t *testing.T) {
			result := parser.GetPairSymbol(tt.pair)
			if result != tt.expected {
				t.Errorf("GetPairSymbol(%q) = %q, want %q", tt.pair, result, tt.expected)
			}
		})
	}
}

// TestHyperliquidPerpParser_BuildSubscribeMsg tests that BuildSubscribeMsg generates correct JSON.
func TestHyperliquidPerpParser_BuildSubscribeMsg(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	pairs := []string{"BTC/USDC", "ETH/USDC"}
	result, err := parser.BuildSubscribeMsg(pairs)

	if err != nil {
		t.Fatalf("BuildSubscribeMsg failed: %v", err)
	}

	messages := string(result)

	// Verify it's newline-delimited JSON
	var msgs []map[string]interface{}
	lines := json.Decoder{}.Decode // Can't easily split and parse, so validate manually

	// Parse first message
	var msg1 map[string]interface{}
	msgBytes := []byte(`{"method":"subscribe","subscription":{"coin":"BTC","type":"l2Book"}}`)
	if err := json.Unmarshal(msgBytes, &msg1); err != nil {
		t.Fatalf("Failed to unmarshal template message: %v", err)
	}

	// Check that output contains expected patterns
	if !contains(messages, `"method":"subscribe"`) {
		t.Errorf("Output missing method:subscribe")
	}
	if !contains(messages, `"type":"l2Book"`) {
		t.Errorf("Output missing type:l2Book")
	}
	if !contains(messages, `"coin":"BTC"`) {
		t.Errorf("Output missing coin:BTC")
	}
	if !contains(messages, `"coin":"ETH"`) {
		t.Errorf("Output missing coin:ETH")
	}

	// Verify newline delimiter
	if !contains(messages, "\n") {
		t.Errorf("Output missing newline delimiter between messages")
	}

	_ = msgs // silence unused
}

// TestHyperliquidPerpParser_BuildSymbolMap tests BuildSymbolMap.
func TestHyperliquidPerpParser_BuildSymbolMap(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	pairs := []string{"BTC/USDC", "ETH/USDC", "SOL/USDC"}
	result := parser.BuildSymbolMap(pairs)

	expected := map[string]string{
		"BTC": "BTC/USDC",
		"ETH": "ETH/USDC",
		"SOL": "SOL/USDC",
	}

	for k, v := range expected {
		if result[k] != v {
			t.Errorf("BuildSymbolMap[%q] = %q, want %q", k, result[k], v)
		}
	}

	if len(result) != len(expected) {
		t.Errorf("BuildSymbolMap length mismatch: got %d, want %d", len(result), len(expected))
	}
}

// TestHyperliquidSpotParser_GetPairSymbol tests GetPairSymbol for spot markets.
func TestHyperliquidSpotParser_GetPairSymbol(t *testing.T) {
	spotIndexMap := map[string]int{
		"HYPE/USDC": 1,
		"JEFF/USDC": 5,
	}
	parser := NewHyperliquidSpotParser(spotIndexMap)

	tests := []struct {
		pair     string
		expected string
	}{
		{"HYPE/USDC", "@1"},
		{"JEFF/USDC", "@5"},
		{"PURR/USDC", "PURR/USDC"}, // special case
		{"UNKNOWN/USDC", "UNKNOWN/USDC"}, // fallback
	}

	for _, tt := range tests {
		t.Run(tt.pair, func(t *testing.T) {
			result := parser.GetPairSymbol(tt.pair)
			if result != tt.expected {
				t.Errorf("GetPairSymbol(%q) = %q, want %q", tt.pair, result, tt.expected)
			}
		})
	}
}

// TestHyperliquidSpotParser_ParseMessage tests parsing a spot market message.
func TestHyperliquidSpotParser_ParseMessage(t *testing.T) {
	spotIndexMap := map[string]int{
		"HYPE/USDC": 1,
	}
	parser := NewHyperliquidSpotParser(spotIndexMap)

	msgData := []byte(`{
		"channel":"l2Book",
		"data":{
			"coin":"@1",
			"levels":[
				[{"px":"25.50","sz":"100.0","n":10}],
				[{"px":"25.60","sz":"50.0","n":5}]
			],
			"time":1764867600518
		}
	}`)

	pair := "HYPE/USDC"
	ob, err := parser.ParseMessage(msgData, pair)

	if err != nil {
		t.Fatalf("ParseMessage failed: %v", err)
	}

	if ob == nil {
		t.Fatalf("ParseMessage returned nil orderbook")
	}

	// Verify market type is SPOT (key difference from perp)
	if ob.MarketType != "SPOT" {
		t.Errorf("MarketType mismatch: got %s, want SPOT", ob.MarketType)
	}

	// Verify other fields
	if ob.Pair != pair {
		t.Errorf("Pair mismatch: got %s, want %s", ob.Pair, pair)
	}

	if len(ob.Bids) != 1 {
		t.Errorf("Bids length mismatch: got %d, want 1", len(ob.Bids))
	}
	if len(ob.Bids) > 0 && ob.Bids[0].Price != 25.50 {
		t.Errorf("BidPrice[0] mismatch: got %f, want 25.50", ob.Bids[0].Price)
	}

	if len(ob.Asks) != 1 {
		t.Errorf("Asks length mismatch: got %d, want 1", len(ob.Asks))
	}
	if len(ob.Asks) > 0 && ob.Asks[0].Price != 25.60 {
		t.Errorf("AskPrice[0] mismatch: got %f, want 25.60", ob.Asks[0].Price)
	}
}

// TestHyperliquidPerpParser_ZeroSizeFiltered tests that levels with sz="0" or sz="0.0" are filtered out.
func TestHyperliquidPerpParser_ZeroSizeFiltered(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	msgData := []byte(`{
		"channel":"l2Book",
		"data":{
			"coin":"ETH",
			"levels":[
				[{"px":"3500.0","sz":"1.5","n":2},{"px":"3490.0","sz":"0","n":0}],
				[{"px":"3510.0","sz":"0.0","n":0},{"px":"3520.0","sz":"2.0","n":1}]
			],
			"time":1764867600518
		}
	}`)

	pair := "ETH/USDC"
	ob, err := parser.ParseMessage(msgData, pair)

	if err != nil {
		t.Fatalf("ParseMessage failed: %v", err)
	}

	if ob == nil {
		t.Fatalf("ParseMessage returned nil orderbook")
	}

	// Verify only non-zero sizes are included
	if len(ob.Bids) != 1 {
		t.Errorf("Bids length mismatch: got %d, want 1 (zero-size filtered)", len(ob.Bids))
	}
	if len(ob.Bids) > 0 && ob.Bids[0].Price != 3500.0 {
		t.Errorf("BidPrice[0] mismatch: got %f, want 3500.0", ob.Bids[0].Price)
	}

	if len(ob.Asks) != 1 {
		t.Errorf("Asks length mismatch: got %d, want 1 (zero-size filtered)", len(ob.Asks))
	}
	if len(ob.Asks) > 0 && ob.Asks[0].Price != 3520.0 {
		t.Errorf("AskPrice[0] mismatch: got %f, want 3520.0", ob.Asks[0].Price)
	}
}

// TestHyperliquidSpotParser_BuildSymbolMap tests BuildSymbolMap for spot markets.
func TestHyperliquidSpotParser_BuildSymbolMap(t *testing.T) {
	spotIndexMap := map[string]int{
		"HYPE/USDC": 1,
		"JEFF/USDC": 5,
	}
	parser := NewHyperliquidSpotParser(spotIndexMap)

	pairs := []string{"HYPE/USDC", "PURR/USDC"}
	result := parser.BuildSymbolMap(pairs)

	expected := map[string]string{
		"@1":         "HYPE/USDC",
		"PURR/USDC": "PURR/USDC",
	}

	for k, v := range expected {
		if result[k] != v {
			t.Errorf("BuildSymbolMap[%q] = %q, want %q", k, result[k], v)
		}
	}

	if len(result) != len(expected) {
		t.Errorf("BuildSymbolMap length mismatch: got %d, want %d", len(result), len(expected))
	}
}

// TestHyperliquidPerpParser_EmptyBook tests with empty levels arrays.
func TestHyperliquidPerpParser_EmptyBook(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	msgData := []byte(`{
		"channel":"l2Book",
		"data":{
			"coin":"BTC",
			"levels":[[],[]],
			"time":1764867600518
		}
	}`)

	pair := "BTC/USDC"
	ob, err := parser.ParseMessage(msgData, pair)

	if err != nil {
		t.Fatalf("ParseMessage failed: %v", err)
	}

	if ob == nil {
		t.Fatalf("ParseMessage returned nil orderbook")
	}

	// Verify empty slices are present (not nil)
	if ob.Bids == nil {
		t.Errorf("Bids is nil, expected empty slice")
	}
	if len(ob.Bids) != 0 {
		t.Errorf("Bids length mismatch: got %d, want 0", len(ob.Bids))
	}

	if ob.Asks == nil {
		t.Errorf("Asks is nil, expected empty slice")
	}
	if len(ob.Asks) != 0 {
		t.Errorf("Asks length mismatch: got %d, want 0", len(ob.Asks))
	}

	// Verify other fields are still valid
	if ob.Pair != pair {
		t.Errorf("Pair mismatch: got %s, want %s", ob.Pair, pair)
	}
	if ob.MarketType != "PERP" {
		t.Errorf("MarketType mismatch: got %s, want PERP", ob.MarketType)
	}
}

// TestHyperliquidPerpParser_GetWSURL tests GetWSURL.
func TestHyperliquidPerpParser_GetWSURL(t *testing.T) {
	parser := &HyperliquidPerpParser{}
	expected := "wss://api.hyperliquid.xyz/ws"
	result := parser.GetWSURL()

	if result != expected {
		t.Errorf("GetWSURL() = %q, want %q", result, expected)
	}
}

// TestHyperliquidPerpParser_GetMarketType tests GetMarketType.
func TestHyperliquidPerpParser_GetMarketType(t *testing.T) {
	parser := &HyperliquidPerpParser{}
	expected := "PERP"
	result := parser.GetMarketType()

	if result != expected {
		t.Errorf("GetMarketType() = %q, want %q", result, expected)
	}
}

// TestHyperliquidPerpParser_BuildStreamURL tests BuildStreamURL.
func TestHyperliquidPerpParser_BuildStreamURL(t *testing.T) {
	parser := &HyperliquidPerpParser{}
	baseURL := "wss://api.hyperliquid.xyz/ws"
	pairs := []string{"BTC/USDC", "ETH/USDC"}
	result := parser.BuildStreamURL(baseURL, pairs)

	// For stateless parsers using SUBSCRIBE messages, URL should remain unchanged
	if result != baseURL {
		t.Errorf("BuildStreamURL() = %q, want %q (unchanged)", result, baseURL)
	}
}

// TestHyperliquidSpotParser_GetWSURL tests GetWSURL for spot.
func TestHyperliquidSpotParser_GetWSURL(t *testing.T) {
	parser := NewHyperliquidSpotParser(map[string]int{})
	expected := "wss://api.hyperliquid.xyz/ws"
	result := parser.GetWSURL()

	if result != expected {
		t.Errorf("GetWSURL() = %q, want %q", result, expected)
	}
}

// TestHyperliquidSpotParser_GetMarketType tests GetMarketType for spot.
func TestHyperliquidSpotParser_GetMarketType(t *testing.T) {
	parser := NewHyperliquidSpotParser(map[string]int{})
	expected := "SPOT"
	result := parser.GetMarketType()

	if result != expected {
		t.Errorf("GetMarketType() = %q, want %q", result, expected)
	}
}

// TestHyperliquidPerpParser_MultipleDepthLevels tests parsing with multiple depth levels.
func TestHyperliquidPerpParser_MultipleDepthLevels(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	msgData := []byte(`{
		"channel":"l2Book",
		"data":{
			"coin":"BTC",
			"levels":[
				[
					{"px":"64500.0","sz":"1.0","n":5},
					{"px":"64495.0","sz":"2.0","n":3},
					{"px":"64490.0","sz":"3.0","n":2}
				],
				[
					{"px":"64505.0","sz":"1.5","n":4},
					{"px":"64510.0","sz":"2.5","n":3},
					{"px":"64515.0","sz":"3.5","n":2}
				]
			],
			"time":1764867600518
		}
	}`)

	pair := "BTC/USDC"
	ob, err := parser.ParseMessage(msgData, pair)

	if err != nil {
		t.Fatalf("ParseMessage failed: %v", err)
	}

	if len(ob.Bids) != 3 {
		t.Errorf("Bids length mismatch: got %d, want 3", len(ob.Bids))
	}

	if len(ob.Asks) != 3 {
		t.Errorf("Asks length mismatch: got %d, want 3", len(ob.Asks))
	}

	// Verify order preservation
	if ob.Bids[0].Price != 64500.0 {
		t.Errorf("First bid price: got %f, want 64500.0", ob.Bids[0].Price)
	}
	if ob.Bids[2].Price != 64490.0 {
		t.Errorf("Last bid price: got %f, want 64490.0", ob.Bids[2].Price)
	}

	if ob.Asks[0].Price != 64505.0 {
		t.Errorf("First ask price: got %f, want 64505.0", ob.Asks[0].Price)
	}
	if ob.Asks[2].Price != 64515.0 {
		t.Errorf("Last ask price: got %f, want 64515.0", ob.Asks[2].Price)
	}
}

// TestHyperliquidPerpParser_InvalidJSON tests error handling for invalid JSON.
func TestHyperliquidPerpParser_InvalidJSON(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	msgData := []byte(`{invalid json}`)
	pair := "BTC/USDC"

	_, err := parser.ParseMessage(msgData, pair)

	if err == nil {
		t.Errorf("Expected error for invalid JSON, got nil")
	}
}

// TestHyperliquidPerpParser_InvalidPrice tests error handling for invalid price strings.
func TestHyperliquidPerpParser_InvalidPrice(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	msgData := []byte(`{
		"channel":"l2Book",
		"data":{
			"coin":"BTC",
			"levels":[
				[{"px":"invalid","sz":"1.0","n":1}],
				[{"px":"64510.0","sz":"1.0","n":1}]
			],
			"time":1764867600518
		}
	}`)

	pair := "BTC/USDC"
	ob, err := parser.ParseMessage(msgData, pair)

	if err != nil {
		t.Fatalf("ParseMessage failed: %v", err)
	}

	// Invalid price should be skipped, result should have no bids
	if len(ob.Bids) != 0 {
		t.Errorf("Expected 0 bids (invalid price skipped), got %d", len(ob.Bids))
	}

	// Valid ask should still be parsed
	if len(ob.Asks) != 1 {
		t.Errorf("Expected 1 ask, got %d", len(ob.Asks))
	}
}

// TestHyperliquidPerpParser_InvalidSize tests error handling for invalid size strings.
func TestHyperliquidPerpParser_InvalidSize(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	msgData := []byte(`{
		"channel":"l2Book",
		"data":{
			"coin":"BTC",
			"levels":[
				[{"px":"64500.0","sz":"invalid","n":1}],
				[{"px":"64510.0","sz":"1.0","n":1}]
			],
			"time":1764867600518
		}
	}`)

	pair := "BTC/USDC"
	ob, err := parser.ParseMessage(msgData, pair)

	if err != nil {
		t.Fatalf("ParseMessage failed: %v", err)
	}

	// Invalid size should be skipped
	if len(ob.Bids) != 0 {
		t.Errorf("Expected 0 bids (invalid size skipped), got %d", len(ob.Bids))
	}

	// Valid ask should still be parsed
	if len(ob.Asks) != 1 {
		t.Errorf("Expected 1 ask, got %d", len(ob.Asks))
	}
}

// TestHyperliquidSpotParser_BuildSubscribeMsg tests BuildSubscribeMsg for spot.
func TestHyperliquidSpotParser_BuildSubscribeMsg(t *testing.T) {
	spotIndexMap := map[string]int{
		"HYPE/USDC": 1,
		"JEFF/USDC": 5,
		"PURR/USDC": 0, // not in map, uses special case
	}
	parser := NewHyperliquidSpotParser(spotIndexMap)

	pairs := []string{"HYPE/USDC", "PURR/USDC"}
	result, err := parser.BuildSubscribeMsg(pairs)

	if err != nil {
		t.Fatalf("BuildSubscribeMsg failed: %v", err)
	}

	messages := string(result)

	// Verify indexed pair
	if !contains(messages, `"coin":"@1"`) {
		t.Errorf("Output missing coin:@1 for HYPE/USDC")
	}

	// Verify special case pair
	if !contains(messages, `"coin":"PURR/USDC"`) {
		t.Errorf("Output missing coin:PURR/USDC for PURR/USDC")
	}

	// Verify general structure
	if !contains(messages, `"method":"subscribe"`) {
		t.Errorf("Output missing method:subscribe")
	}
	if !contains(messages, `"type":"l2Book"`) {
		t.Errorf("Output missing type:l2Book")
	}
}

// TestHyperliquidSpotParser_BuildStreamURL tests BuildStreamURL for spot.
func TestHyperliquidSpotParser_BuildStreamURL(t *testing.T) {
	parser := NewHyperliquidSpotParser(map[string]int{})
	baseURL := "wss://api.hyperliquid.xyz/ws"
	pairs := []string{"HYPE/USDC"}
	result := parser.BuildStreamURL(baseURL, pairs)

	if result != baseURL {
		t.Errorf("BuildStreamURL() = %q, want %q (unchanged)", result, baseURL)
	}
}

// TestHyperliquidPerpParser_HighPrecisionNumbers tests parsing with high precision float numbers.
func TestHyperliquidPerpParser_HighPrecisionNumbers(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	msgData := []byte(`{
		"channel":"l2Book",
		"data":{
			"coin":"BTC",
			"levels":[
				[{"px":"64500.12345678","sz":"1.23456789","n":5}],
				[{"px":"64510.98765432","sz":"0.98765432","n":2}]
			],
			"time":1764867600518
		}
	}`)

	pair := "BTC/USDC"
	ob, err := parser.ParseMessage(msgData, pair)

	if err != nil {
		t.Fatalf("ParseMessage failed: %v", err)
	}

	if len(ob.Bids) != 1 {
		t.Errorf("Expected 1 bid, got %d", len(ob.Bids))
	}

	if len(ob.Asks) != 1 {
		t.Errorf("Expected 1 ask, got %d", len(ob.Asks))
	}

	// Verify precision is maintained in float64
	if ob.Bids[0].Price != 64500.12345678 {
		t.Errorf("Bid price precision lost: got %f, want 64500.12345678", ob.Bids[0].Price)
	}
	if ob.Bids[0].Qty != 1.23456789 {
		t.Errorf("Bid qty precision lost: got %f, want 1.23456789", ob.Bids[0].Qty)
	}
}

// TestHyperliquidPerpParser_ScientificNotation tests parsing scientific notation in prices/sizes.
func TestHyperliquidPerpParser_ScientificNotation(t *testing.T) {
	parser := &HyperliquidPerpParser{}

	msgData := []byte(`{
		"channel":"l2Book",
		"data":{
			"coin":"BTC",
			"levels":[
				[{"px":"6.45e4","sz":"1.234e0","n":5}],
				[{"px":"6.451e4","sz":"5.67e-1","n":2}]
			],
			"time":1764867600518
		}
	}`)

	pair := "BTC/USDC"
	ob, err := parser.ParseMessage(msgData, pair)

	if err != nil {
		t.Fatalf("ParseMessage failed: %v", err)
	}

	if len(ob.Bids) != 1 {
		t.Errorf("Expected 1 bid, got %d", len(ob.Bids))
	}

	if len(ob.Asks) != 1 {
		t.Errorf("Expected 1 ask, got %d", len(ob.Asks))
	}

	// Verify scientific notation is correctly parsed
	expectedBidPrice := 64500.0
	if ob.Bids[0].Price != expectedBidPrice {
		t.Errorf("Bid price from scientific notation: got %f, want %f", ob.Bids[0].Price, expectedBidPrice)
	}

	expectedAskQty := 0.567
	if ob.Asks[0].Qty != expectedAskQty {
		t.Errorf("Ask qty from scientific notation: got %f, want %f", ob.Asks[0].Qty, expectedAskQty)
	}
}

// Helper function to check if a string contains a substring
func contains(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
