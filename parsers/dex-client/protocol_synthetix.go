package main

import (
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
)

// SynthetixParser implements ProtocolParser for Synthetix sUSD on Optimism
type SynthetixParser struct {
	pools            []PoolConfig
	canonicalPair    string
	marketType       string
	quoteAsset       string
	swapEventTopic   string
	syncEventTopic   string
	primaryPoolAddr  string
}

// NewSynthetixParser creates a new Synthetix sUSD parser
func NewSynthetixParser(protocol *ProtocolConfig) *SynthetixParser {
	parser := &SynthetixParser{
		pools:          protocol.Pools,
		canonicalPair:  protocol.CanonicalPair,
		marketType:     protocol.MarketType,
		quoteAsset:     "USDC", // Synthetix sUSD pairs against USDC
		swapEventTopic: "0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822",
		syncEventTopic: "0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1",
	}

	// Set primary pool (priority 1)
	if len(protocol.Pools) > 0 {
		parser.primaryPoolAddr = protocol.Pools[0].Address
	}

	return parser
}

// GetPoolAddresses returns all pool addresses for this protocol
func (sp *SynthetixParser) GetPoolAddresses() []string {
	addrs := make([]string, 0)
	for _, pool := range sp.pools {
		addrs = append(addrs, pool.Address)
	}
	return addrs
}

// GetSwapEventTopic returns the Swap event topic
func (sp *SynthetixParser) GetSwapEventTopic() string {
	return sp.swapEventTopic
}

// GetSyncEventTopic returns the Sync event topic
func (sp *SynthetixParser) GetSyncEventTopic() string {
	return sp.syncEventTopic
}

// ParseSwapEvent parses a Velodrome Swap event
// Velodrome Swap event:
// event Swap(
//   address indexed sender,
//   address indexed to,
//   uint256 amount0In,
//   uint256 amount1In,
//   uint256 amount0Out,
//   uint256 amount1Out
// )
// We receive logData which contains the non-indexed parameters only
func (sp *SynthetixParser) ParseSwapEvent(logData []byte, topics []string) (*SwapData, error) {
	// Define the ABI for unpacking non-indexed parameters only
	swapABI := abi.ABI{
		Events: map[string]abi.Event{
			"Swap": {
				Name: "Swap",
				Inputs: abi.Arguments{
					{Name: "amount0In", Type: mustParseType("uint256"), Indexed: false},
					{Name: "amount1In", Type: mustParseType("uint256"), Indexed: false},
					{Name: "amount0Out", Type: mustParseType("uint256"), Indexed: false},
					{Name: "amount1Out", Type: mustParseType("uint256"), Indexed: false},
				},
			},
		},
	}

	// Unpack the non-indexed values from logData
	swapEvent := new(SwapEvent)
	if err := swapABI.UnpackIntoInterface(swapEvent, "Swap", logData); err != nil {
		return nil, fmt.Errorf("unpack swap event: %w", err)
	}

	return &SwapData{
		Amount0In:  swapEvent.Amount0In,
		Amount1In:  swapEvent.Amount1In,
		Amount0Out: swapEvent.Amount0Out,
		Amount1Out: swapEvent.Amount1Out,
	}, nil
}

// ParseSyncEvent parses a Velodrome Sync event
// Velodrome Sync event:
// event Sync(uint112 reserve0, uint112 reserve1)
func (sp *SynthetixParser) ParseSyncEvent(logData []byte) (*SyncData, error) {
	if len(logData) < 64 {
		return nil, fmt.Errorf("invalid sync event data length: %d", len(logData))
	}

	// Extract reserve0 (bytes 0-31, left-padded uint256 representation of uint112)
	reserve0 := new(big.Int).SetBytes(logData[0:32])

	// Extract reserve1 (bytes 32-63)
	reserve1 := new(big.Int).SetBytes(logData[32:64])

	return &SyncData{
		Reserve0: reserve0,
		Reserve1: reserve1,
	}, nil
}

// CalcPrice calculates bid/ask prices from a swap event
func (sp *SynthetixParser) CalcPrice(swap *SwapData) (bidPrice, askPrice float64, err error) {
	if swap == nil {
		return 0, 0, fmt.Errorf("swap data is nil")
	}

	// Get the primary pool config (should be USDC/sUSD with priority 1)
	var poolCfg PoolConfig
	if len(sp.pools) > 0 {
		poolCfg = sp.pools[0]
	} else {
		return 0, 0, fmt.Errorf("no pool config available")
	}

	// Calculate prices using helper function
	bidPrice, askPrice = CalcPriceFromSwap(
		swap.Amount0In, swap.Amount1In, swap.Amount0Out, swap.Amount1Out,
		poolCfg.Token0Decimals, poolCfg.Token1Decimals,
	)

	return bidPrice, askPrice, nil
}

// CalcPriceFromReserves calculates price from pool reserves
func (sp *SynthetixParser) CalcPriceFromReserves(reserve0, reserve1 *big.Int) float64 {
	if len(sp.pools) == 0 {
		return 0.0
	}

	poolCfg := sp.pools[0]
	return CalcPriceFromReserves(reserve0, reserve1, poolCfg.Token0Decimals, poolCfg.Token1Decimals)
}

// GetCanonicalPair returns the canonical pair name
func (sp *SynthetixParser) GetCanonicalPair() string {
	return sp.canonicalPair
}

// GetMarketType returns the market type
func (sp *SynthetixParser) GetMarketType() string {
	return sp.marketType
}

// GetQuoteAsset returns the quote asset
func (sp *SynthetixParser) GetQuoteAsset() string {
	return sp.quoteAsset
}

// SwapEvent is a helper struct for decoding
type SwapEvent struct {
	Amount0In  *big.Int
	Amount1In  *big.Int
	Amount0Out *big.Int
	Amount1Out *big.Int
}

// Helper function to parse ABI type strings
func mustParseType(typeStr string) abi.Type {
	t, err := abi.NewType(typeStr, "", nil)
	if err != nil {
		panic(err)
	}
	return t
}
