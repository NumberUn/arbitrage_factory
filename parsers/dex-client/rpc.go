package main

import (
	"context"
	"fmt"
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/ethclient"
	"go.uber.org/zap"
)

// RPCClient wraps ethclient with connection management
type RPCClient struct {
	client   *ethclient.Client
	url      string
	logger   *zap.Logger
	chainID  int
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

// GetBlockTimestamp retrieves the timestamp for a given block number
func (rc *RPCClient) GetBlockTimestamp(ctx context.Context, blockNumber uint64) (time.Time, error) {
	header, err := rc.client.HeaderByNumber(ctx, new(big.Int).SetUint64(blockNumber))
	if err != nil {
		return time.Time{}, fmt.Errorf("get header: %w", err)
	}

	return time.Unix(int64(header.Time), 0), nil
}

// GetClient returns the underlying ethclient.Client
func (rc *RPCClient) GetClient() *ethclient.Client {
	return rc.client
}

// Close closes the RPC connection
func (rc *RPCClient) Close() {
	if rc.client != nil {
		rc.client.Close()
	}
}
