package main

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/ethclient"
	"go.uber.org/zap"
)

// RPCClient wraps ethclient with connection management.
// Supports two endpoints:
//   - client (WSS): for SubscribeFilterLogs — must be WebSocket
//   - httpClient (HTTPS): for block header polling — avoids overloading WSS
//
// Alchemy: set OPTIMISM_RPC_WSS=wss://opt-mainnet.g.alchemy.com/v2/<key>
//          set OPTIMISM_RPC_URL=https://opt-mainnet.g.alchemy.com/v2/<key>
// Infura:  set OPTIMISM_RPC_WSS=wss://optimism-mainnet.infura.io/ws/v3/<key>
//          set OPTIMISM_RPC_URL=https://optimism-mainnet.infura.io/v3/<key>
// Single URL: set OPTIMISM_RPC_URL=wss://... (used for both — works, but higher load)
type RPCClient struct {
	client     *ethclient.Client  // WSS — used for subscriptions
	httpClient *ethclient.Client  // HTTPS — used for block header polling (optional)
	url        string
	logger     *zap.Logger
	chainID    int
}

// NewRPCClient creates a new RPC client and verifies connection
func NewRPCClient(ctx context.Context, rpcURL string, chainID int, logger *zap.Logger) (*RPCClient, error) {
	logger.Info("connecting to RPC endpoint", zap.String("url", maskRPCURL(rpcURL)), zap.Int("chain_id", chainID))

	client, err := ethclient.DialContext(ctx, rpcURL)
	if err != nil {
		return nil, fmt.Errorf("dial rpc: %w", err)
	}

	// Verify connection by getting chain ID
	cID, err := client.ChainID(ctx)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("get chain id: %w", err)
	}

	if int(cID.Int64()) != chainID {
		client.Close()
		return nil, fmt.Errorf("chain id mismatch: expected %d, got %d", chainID, cID.Int64())
	}

	logger.Info("RPC connected", zap.Int("chain_id", chainID))
	return &RPCClient{
		client:  client,
		url:     rpcURL,
		logger:  logger,
		chainID: chainID,
	}, nil
}

// SetHTTPSClient creates a secondary HTTPS client for block header calls.
// This keeps SubscribeFilterLogs traffic on the WSS client and block polling
// on the HTTPS client — avoids Alchemy/Infura WSS rate limits.
func (rc *RPCClient) SetHTTPSClient(ctx context.Context, httpsURL string, logger *zap.Logger) {
	client, err := ethclient.DialContext(ctx, httpsURL)
	if err != nil {
		logger.Warn("failed to connect HTTPS RPC, falling back to WSS for headers",
			zap.String("url", maskRPCURL(httpsURL)),
			zap.Error(err),
		)
		return
	}
	rc.httpClient = client
	logger.Info("HTTPS RPC client connected (for block headers)",
		zap.String("url", maskRPCURL(httpsURL)),
	)
}

// GetBlockTimestamp retrieves the timestamp for a given block number.
// Uses the HTTPS client if available (avoids overloading the WSS subscription).
func (rc *RPCClient) GetBlockTimestamp(ctx context.Context, blockNumber uint64) (time.Time, error) {
	c := rc.client
	if rc.httpClient != nil {
		c = rc.httpClient
	}
	header, err := c.HeaderByNumber(ctx, new(big.Int).SetUint64(blockNumber))
	if err != nil {
		return time.Time{}, fmt.Errorf("get header: %w", err)
	}
	return time.Unix(int64(header.Time), 0), nil
}

// GetClient returns the WSS ethclient (for subscriptions).
func (rc *RPCClient) GetClient() *ethclient.Client {
	return rc.client
}

// Close closes all RPC connections
func (rc *RPCClient) Close() {
	if rc.client != nil {
		rc.client.Close()
	}
	if rc.httpClient != nil {
		rc.httpClient.Close()
	}
}
