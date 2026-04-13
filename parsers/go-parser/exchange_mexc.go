package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// =============================================================================
// MEXC Exchange Parser
//
// WS Endpoint: wss://wbs-api.mexc.com/ws (UPDATED: wbs.mexc.com deprecated Aug 2025)
// Symbol format: BTCUSDT (uppercase, no separator) → canonical BTC/USDT:SPOT
// Depth stream: spot@public.aggre.depth.v3.api.pb@{SPEED}@{SYMBOL}
//   - Uses aggre.depth (incremental deltas), NOT limit.depth
//   - aggre.depth uses ".api.pb" suffix
//   - Speed options: 100ms or 10ms (we use 100ms)
//   - Channel order: speed@SYMBOL (NOT SYMBOL@levels)
// Subscribe format: {"method":"SUBSCRIPTION","params":["spot@public.aggre.depth.v3.api.pb@100ms@BTCUSDT"]}
// Response format:
//   {"channel":"spot@public.aggre.depth.v3.api.pb@100ms@BTCUSDT",
//    "publicincreasedepths":{"asksList":[{"price":"93180.18","quantity":"0.219"},...],
//                            "bidsList":[...],"eventtype":"...","fromVersion":"...","toVersion":"..."},
//    "symbol":"BTCUSDT","sendtime":1736411838730}
//   NOTE: response key is "publicincreasedepths" (NOT "data" or "publiclimitdepths")
// Keepalive: send {"method":"PING"} every 15 seconds. Response: {"id":0,"code":0,"msg":"PONG"}
// Timestamp: sendtime field (milliseconds) in depth messages
// Rate limits: 30 subscriptions per connection
// Source: https://www.mexc.com/api-docs/spot-v3/websocket-market-streams
// =============================================================================

// MEXCPriceLevel represents a single price level in the orderbook
type MEXCPriceLevel struct {
	Price    interface{} `json:"price"`    // string or number
	Quantity interface{} `json:"quantity"` // string or number
}

// MEXCDepthData contains the aggre depth information (incremental deltas)
type MEXCDepthData struct {
	BidsList    []MEXCPriceLevel `json:"bidsList"`
	AsksList    []MEXCPriceLevel `json:"asksList"`
	EventType   string           `json:"eventtype"`
	FromVersion string           `json:"fromVersion"`
	ToVersion   string           `json:"toVersion"`
}

// MEXCDepthMsg represents an aggre.depth message from MEXC
// Response key is "publicincreasedepths" for aggre.depth streams.
// We also keep Data as fallback for compatibility.
type MEXCDepthMsg struct {
	Channel               string       `json:"channel"`
	Symbol                string       `json:"symbol"`
	PublicIncreaseDepths  MEXCDepthData `json:"publicincreasedepths"` // primary key for aggre.depth
	Data                  MEXCDepthData `json:"data"`                 // fallback key
	SendTime              int64        `json:"sendtime"`              // milliseconds
}

// MEXCParser implements ExchangeParser interface for MEXC spot orderbook
type MEXCParser struct{}

// =============================================================================
// Protobuf decoding (manual varint + wire format)
//
// MEXC aggre.depth.v3.api.pb messages use Protocol Buffers (protobuf v3) encoding.
// This implementation decodes without external proto libraries or code generation.
//
// Protobuf wire format:
// - Tag = (field_number << 3) | wire_type
// - Wire type 0 = varint, type 2 = length-delimited (for strings, messages, repeated)
// - Varint: 7 bits per byte, MSB=1 means more bytes follow
//
// Message structure (from MEXC docs):
// - PushDataV3ApiWrapper: channel(1), body(2), symbol(3), sendTime(6)
// - PublicAggreDepthsV3Api (body): asks(1), bids(2), eventtype(3), fromVersion(4), toVersion(5)
// - Each ask/bid: price(1), quantity(2) (both strings)
// =============================================================================

// decodeVarint reads a varint from buf starting at offset pos.
// Returns (value, new_offset, error). If error, offset is unchanged.
func decodeVarint(buf []byte, pos int) (uint64, int, error) {
	var value uint64
	var shift uint
	for i := 0; i < 10; i++ { // varint max 10 bytes
		if pos >= len(buf) {
			return 0, pos, fmt.Errorf("varint: unexpected EOF at pos %d", pos)
		}
		b := buf[pos]
		pos++
		value |= uint64(b&0x7f) << shift
		if (b & 0x80) == 0 {
			return value, pos, nil
		}
		shift += 7
	}
	return 0, pos, fmt.Errorf("varint: too many bytes")
}

// decodeString reads a length-delimited string from buf at offset pos.
// Returns (string, new_offset, error).
func decodeString(buf []byte, pos int) (string, int, error) {
	length, pos, err := decodeVarint(buf, pos)
	if err != nil {
		return "", pos, err
	}
	end := pos + int(length)
	if end > len(buf) {
		return "", pos, fmt.Errorf("string: length %d exceeds buffer at pos %d", length, pos)
	}
	return string(buf[pos:end]), end, nil
}

// decodeInt64 reads a varint as int64 (used for sendTime field).
func decodeInt64(buf []byte, pos int) (int64, int, error) {
	val, newPos, err := decodeVarint(buf, pos)
	return int64(val), newPos, err
}

// decodeSinglePriceQty decodes a PriceQuantity message from buf[start:end].
// Returns (price, quantity) strings, empty if parsing fails.
func decodeSinglePriceQty(buf []byte, start, end int) (string, string) {
	var price, qty string
	pos := start
	for pos < end {
		tag, newPos, err := decodeVarint(buf, pos)
		if err != nil {
			break
		}
		pos = newPos
		fieldNum := tag >> 3
		wireType := tag & 0x7
		if wireType == 2 {
			val, newPos, err := decodeString(buf, pos)
			if err != nil {
				break
			}
			pos = newPos
			switch fieldNum {
			case 1:
				price = val
			case 2:
				qty = val
			}
		} else if wireType == 0 {
			_, newPos, err := decodeVarint(buf, pos)
			if err != nil {
				break
			}
			pos = newPos
		} else {
			break
		}
	}
	return price, qty
}

// decodeMEXCProto decodes a MEXC protobuf depth message.
// Returns nil, nil if data is not a protobuf depth message (e.g., subscription ack).
func decodeMEXCProto(data []byte) (*MEXCDepthMsg, error) {
	if len(data) < 2 {
		return nil, nil // Too short to be a valid proto message
	}

	// DEBUG 1: hex dump first 60 bytes to understand wire format
	if len(data) > 2 && data[0] == 0x0a {
		n := 60
		if len(data) < n { n = len(data) }
		fmt.Fprintf(os.Stderr, "MEXC_PROTO_HEX[%d]: %x\n", len(data), data[:n])
	}

	msg := &MEXCDepthMsg{
		PublicIncreaseDepths: MEXCDepthData{
			BidsList: make([]MEXCPriceLevel, 0),
			AsksList: make([]MEXCPriceLevel, 0),
		},
	}

	pos := 0
	for pos < len(data) {
		tag, newPos, err := decodeVarint(data, pos)
		if err != nil {
			return nil, nil // Malformed, not a protobuf message
		}
		pos = newPos

		fieldNum := tag >> 3
		wireType := tag & 0x7

		switch fieldNum {
		case 1: // channel (string, wire type 2)
			if wireType == 2 {
				val, newPos, err := decodeString(data, pos)
				if err != nil {
					return nil, nil
				}
				pos = newPos
				msg.Channel = val
			}
		case 2: // body (length-delimited message containing asks and bids)
			if wireType == 2 {
				bodyLen, newPos, err := decodeVarint(data, pos)
				if err != nil {
					return nil, nil
				}
				pos = newPos
				bodyEnd := pos + int(bodyLen)
				if bodyEnd > len(data) {
					return nil, nil
				}

				// DEBUG 3: print body length and position
				fmt.Fprintf(os.Stderr, "MEXC_BODY: len=%d pos=%d\n", bodyLen, pos)

				// Parse PublicAggreDepthsV3Api from body — field by field
				bodyPos := pos
				for bodyPos < bodyEnd {
					bodyTag, newBodyPos, err := decodeVarint(data, bodyPos)
					if err != nil {
						break
					}
					bodyPos = newBodyPos

					bodyFieldNum := bodyTag >> 3
					bodyWireType := bodyTag & 0x7

					if bodyWireType != 2 {
						// Unexpected wire type for body fields; skip varint
						if bodyWireType == 0 {
							_, newBodyPos, err = decodeVarint(data, bodyPos)
							if err != nil {
								break
							}
							bodyPos = newBodyPos
						}
						continue
					}

					// All body fields are length-delimited
					itemLen, newBodyPos, err := decodeVarint(data, bodyPos)
					if err != nil {
						break
					}
					bodyPos = newBodyPos
					itemEnd := bodyPos + int(itemLen)
					if itemEnd > len(data) {
						break
					}

					switch bodyFieldNum {
					case 1: // one repeated ask (PriceQuantity)
						price, qty := decodeSinglePriceQty(data, bodyPos, itemEnd)
						if price != "" && qty != "" {
							msg.PublicIncreaseDepths.AsksList = append(msg.PublicIncreaseDepths.AsksList, MEXCPriceLevel{Price: price, Quantity: qty})
							// DEBUG 4: print each ask decoded
							fmt.Fprintf(os.Stderr, "  ASK: price=%q qty=%q\n", price, qty)
						}
					case 2: // one repeated bid (PriceQuantity)
						price, qty := decodeSinglePriceQty(data, bodyPos, itemEnd)
						if price != "" && qty != "" {
							msg.PublicIncreaseDepths.BidsList = append(msg.PublicIncreaseDepths.BidsList, MEXCPriceLevel{Price: price, Quantity: qty})
							// DEBUG 4: print each bid decoded
							fmt.Fprintf(os.Stderr, "  BID: price=%q qty=%q\n", price, qty)
						}
					case 3: // eventtype string
						if s, newPos, err := decodeString(data, bodyPos); err == nil {
							msg.PublicIncreaseDepths.EventType = s
							_ = newPos
						}
					case 4: // fromVersion string
						if s, newPos, err := decodeString(data, bodyPos); err == nil {
							msg.PublicIncreaseDepths.FromVersion = s
							_ = newPos
						}
					case 5: // toVersion string
						if s, newPos, err := decodeString(data, bodyPos); err == nil {
							msg.PublicIncreaseDepths.ToVersion = s
							_ = newPos
						}
					}
					bodyPos = itemEnd
				}

				pos = bodyEnd
			}
		case 3: // symbol (string, wire type 2)
			if wireType == 2 {
				val, newPos, err := decodeString(data, pos)
				if err != nil {
					return nil, nil
				}
				pos = newPos
				msg.Symbol = val
			}
		case 6: // sendTime (varint, wire type 0)
			if wireType == 0 {
				val, newPos, err := decodeInt64(data, pos)
				if err != nil {
					return nil, nil
				}
				pos = newPos
				msg.SendTime = val
			}
		default:
			// Unknown field, skip based on wire type
			// DEBUG 5: print unknown fields being skipped
			fmt.Fprintf(os.Stderr, "MEXC_SKIP_FIELD: field=%d wire=%d pos=%d\n", fieldNum, wireType, pos)
			if wireType == 0 { // varint
				_, newPos, err := decodeVarint(data, pos)
				if err != nil {
					return nil, nil
				}
				pos = newPos
			} else if wireType == 2 { // length-delimited
				length, newPos, err := decodeVarint(data, pos)
				if err != nil {
					return nil, nil
				}
				pos = newPos + int(length)
				if pos > len(data) {
					return nil, nil
				}
			}
		}
	}

	// DEBUG 2: print what was found before the final check
	fmt.Fprintf(os.Stderr, "MEXC_PROTO_RESULT: channel=%q symbol=%q sendtime=%d asks=%d bids=%d\n",
		msg.Channel, msg.Symbol, msg.SendTime, len(msg.PublicIncreaseDepths.AsksList), len(msg.PublicIncreaseDepths.BidsList))

	// Return the decoded message only if it contains depth data
	if len(msg.PublicIncreaseDepths.AsksList) > 0 || len(msg.PublicIncreaseDepths.BidsList) > 0 {
		return msg, nil
	}
	return nil, nil
}

// buildOrderbook converts a parsed MEXC depth message into a RawOrderbook.
// Extracted helper to avoid code duplication between protobuf and JSON paths.
func buildOrderbook(msg *MEXCDepthMsg, pair string) *RawOrderbook {
	// Extract quote asset from pair (e.g., "BTC/USDT:SPOT" -> "USDT")
	quoteAsset := extractMEXCQuoteAsset(pair)

	ob := &RawOrderbook{
		Exchange:   "mexc",
		Pair:       pair,
		MarketType: "SPOT",
		QuoteAsset: quoteAsset,
		Bids:       make([]OrderLevel, 0, len(msg.PublicIncreaseDepths.BidsList)),
		Asks:       make([]OrderLevel, 0, len(msg.PublicIncreaseDepths.AsksList)),
	}

	// Set timestamp if available; zero value if not (same as Binance convention)
	if msg.SendTime > 0 {
		ob.TsExchange = time.UnixMilli(msg.SendTime)
	}

	// Parse bids (buy orders)
	for _, level := range msg.PublicIncreaseDepths.BidsList {
		price, err := parseFloat(level.Price)
		if err != nil {
			continue
		}
		qty, err := parseFloat(level.Quantity)
		if err != nil {
			continue
		}

		// Skip zero quantity (price level removed/canceled)
		if qty > 0 {
			ob.Bids = append(ob.Bids, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Parse asks (sell orders)
	for _, level := range msg.PublicIncreaseDepths.AsksList {
		price, err := parseFloat(level.Price)
		if err != nil {
			continue
		}
		qty, err := parseFloat(level.Quantity)
		if err != nil {
			continue
		}

		// Skip zero quantity (price level removed/canceled)
		if qty > 0 {
			ob.Asks = append(ob.Asks, OrderLevel{Price: price, Qty: qty})
		}
	}

	// Return nil if no valid price levels
	if len(ob.Bids) == 0 && len(ob.Asks) == 0 {
		return nil
	}

	return ob
}

// BuildSubscribeMsg creates the WebSocket subscription message for MEXC
// Uses aggre.depth for incremental deltas with 100ms push frequency.
// MEXC V3 subscription format: {"method":"SUBSCRIPTION","params":["channel1","channel2",...]}
// Channel: spot@public.aggre.depth.v3.api.pb@{SPEED}@{SYMBOL}
// Note: channel order is speed@SYMBOL (not SYMBOL@levels). aggre.depth uses ".api.pb" suffix.
// Source: https://www.mexc.com/api-docs/spot-v3/websocket-market-streams
func (p *MEXCParser) BuildSubscribeMsg(pairs []string) ([]byte, error) {
	// MEXC requires uppercase symbol without separators
	// Convert BTC/USDT -> BTCUSDT
	channels := make([]string, len(pairs))
	for i, pair := range pairs {
		symbol := strings.ToUpper(strings.ReplaceAll(pair, "/", ""))
		channels[i] = fmt.Sprintf("spot@public.aggre.depth.v3.api.pb@100ms@%s", symbol)
	}

	// MEXC V3 API uses a single subscription message with all channels in params array.
	// Format: {"method":"SUBSCRIPTION","params":["ch1","ch2",...]}
	// Max 30 subscriptions per connection.
	msg := map[string]interface{}{
		"method": "SUBSCRIPTION",
		"params": channels,
	}
	data, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("marshal subscription: %w", err)
	}

	return data, nil
}

// ParseMessage parses a MEXC WebSocket depth message into RawOrderbook.
// MEXC aggre.depth.v3.api.pb messages are protobuf-encoded (binary), not JSON.
// Falls back to JSON parsing for subscription acks and other message types.
func (p *MEXCParser) ParseMessage(data []byte, pair string) (*RawOrderbook, error) {
	// Try protobuf decoding first (MEXC aggre.depth.pb uses binary protobuf)
	if msg, err := decodeMEXCProto(data); err == nil && msg != nil {
		return buildOrderbook(msg, pair), nil
	}

	// Fall back to JSON for subscription acks, pong responses, and other message types
	var msg MEXCDepthMsg
	if err := json.Unmarshal(data, &msg); err != nil {
		// Not a valid JSON message either — skip (may be protocol message or garbage)
		return nil, nil
	}

	// Try PublicIncreaseDepths first (primary key for aggre.depth), then Data as fallback
	if msg.PublicIncreaseDepths.BidsList == nil && msg.PublicIncreaseDepths.AsksList == nil {
		msg.PublicIncreaseDepths = msg.Data
	}

	// Skip non-depth messages (subscription confirmations, pings, etc.)
	if msg.PublicIncreaseDepths.BidsList == nil || msg.PublicIncreaseDepths.AsksList == nil {
		return nil, nil
	}

	return buildOrderbook(&msg, pair), nil
}

// GetWSURL returns the WebSocket URL for MEXC
func (p *MEXCParser) GetWSURL() string {
	return "wss://wbs-api.mexc.com/ws"
}

// BuildPingMsg returns MEXC application-level ping message.
// MEXC requires {"method":"PING"} to keep connection alive, in addition to WS-level pings.
func (p *MEXCParser) BuildPingMsg() []byte {
	return []byte(`{"method":"PING"}`)
}

// BuildStreamURL for MEXC is a no-op: MEXC uses SUBSCRIBE messages, not URL-embedded streams.
func (p *MEXCParser) BuildStreamURL(baseURL string, pairs []string) string {
	return baseURL
}

// GetMarketType returns the market type for MEXC (always SPOT)
func (p *MEXCParser) GetMarketType() string {
	return "SPOT"
}

// GetPairSymbol converts normalized pair to MEXC native format
// Input: "BTC/USDT:SPOT" → Output: "BTCUSDT"
func (p *MEXCParser) GetPairSymbol(pair string) string {
	// Remove market type suffix if present
	pair = strings.Split(pair, ":")[0]
	// Convert to uppercase and remove separator
	return strings.ToUpper(strings.ReplaceAll(pair, "/", ""))
}

// BuildSymbolMap for MEXC — uppercase no-slash keys
// "BTC/USDT" → {"BTCUSDT": "BTC/USDT"}
func (p *MEXCParser) BuildSymbolMap(pairs []string) map[string]string {
	m := make(map[string]string, len(pairs))
	for _, pair := range pairs {
		native := strings.ToUpper(strings.ReplaceAll(pair, "/", ""))
		m[native] = pair
	}
	return m
}

// parseFloat handles both string and numeric representations
func parseFloat(v interface{}) (float64, error) {
	switch val := v.(type) {
	case float64:
		return val, nil
	case string:
		return strconv.ParseFloat(val, 64)
	default:
		return 0, fmt.Errorf("unsupported type: %T", v)
	}
}

// extractMEXCQuoteAsset extracts the quote asset from a canonical pair
// Input: "BTC/USDT:SPOT" → Output: "USDT"
func extractMEXCQuoteAsset(pair string) string {
	// Remove market type suffix
	pair = strings.Split(pair, ":")[0]
	// Split by /
	parts := strings.Split(pair, "/")
	if len(parts) >= 2 {
		return parts[1]
	}
	return "USDT" // default fallback
}
