package main

import (
	"math/big"
)

// NormalizeAmount converts a big.Int amount to float64 by dividing by 10^decimals
func NormalizeAmount(raw *big.Int, decimals int) float64 {
	if raw == nil || decimals < 0 {
		return 0.0
	}

	// Create divisor: 10^decimals
	divisor := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(decimals)), nil)

	// Convert to float: raw / divisor
	result := new(big.Float).Quo(
		new(big.Float).SetInt(raw),
		new(big.Float).SetInt(divisor),
	)

	f, _ := result.Float64()
	return f
}

// CalcPriceFromSwap calculates bid and ask prices from swap event amounts
// Case 1: Selling token0 (USDC), buying token1 (sUSD)
//   amount0In > 0, amount1Out > 0 → buying sUSD
//   ask_price = amount0In / amount1Out (USDC per sUSD)
// Case 2: Selling token1 (sUSD), buying token0 (USDC)
//   amount1In > 0, amount0Out > 0 → selling sUSD
//   bid_price = amount0Out / amount1In (USDC per sUSD)
func CalcPriceFromSwap(
	amount0In, amount1In, amount0Out, amount1Out *big.Int,
	token0Decimals, token1Decimals int,
) (bidPrice, askPrice float64) {
	// Normalize amounts
	a0In := NormalizeAmount(amount0In, token0Decimals)
	a1In := NormalizeAmount(amount1In, token1Decimals)
	a0Out := NormalizeAmount(amount0Out, token0Decimals)
	a1Out := NormalizeAmount(amount1Out, token1Decimals)

	// Case 1: Buying token1 (sUSD) — compute ask price
	if a0In > 0 && a1Out > 0 {
		askPrice = a0In / a1Out
	}

	// Case 2: Selling token1 (sUSD) — compute bid price
	if a1In > 0 && a0Out > 0 {
		bidPrice = a0Out / a1In
	}

	return bidPrice, askPrice
}

// CalcPriceFromReserves calculates price from pool reserves
// For constant-product AMM: price = reserve0 / reserve1
// Adjusted for decimals
func CalcPriceFromReserves(
	reserve0, reserve1 *big.Int,
	token0Decimals, token1Decimals int,
) float64 {
	if reserve1 == nil || reserve0 == nil {
		return 0.0
	}

	r0 := NormalizeAmount(reserve0, token0Decimals)
	r1 := NormalizeAmount(reserve1, token1Decimals)

	if r1 <= 0 {
		return 0.0
	}

	return r0 / r1
}
