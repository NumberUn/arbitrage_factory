// =============================================================================
// dYdX v4 Order Relay — thin HTTP server wrapping Cosmos SDK signing
//
// The Go trader sends plain JSON order requests to this relay.
// The relay converts them to Cosmos transactions using @dydxprotocol/v4-client-js
// and broadcasts them to the dYdX chain.
//
// ENV (one of these two must be set):
//   DYDX_MNEMONIC     — BIP39 mnemonic (24 words)
//   DYDX_PRIVATE_KEY  — raw hex private key (64 chars, optional 0x prefix)
// Other:
//   DYDX_ADDRESS   — dydx1... address (for validation)
//   PORT           — HTTP port (default 3100)
//
// Endpoints:
//   POST /order    — place an order
//   DELETE /order  — cancel an order
//   POST /deposit  — deposit USDC from bank balance into subaccount
//   GET /health    — health check
// =============================================================================

const express = require('express');
const {
  CompositeClient,
  Network,
  SubaccountClient,
  LocalWallet,
  OrderFlags,
  OrderSide,
  OrderTimeInForce,
  OrderType,
  BECH32_PREFIX,
} = require('@dydxprotocol/v4-client-js');
const { DirectSecp256k1Wallet } = require('@cosmjs/proto-signing');
const { fromHex } = require('@cosmjs/encoding');

const app = express();
app.use(express.json());

// Prevent Node from crashing on unhandled rejections (SDK can throw synchronously inside async)
process.on('unhandledRejection', (err) => {
  console.error('Unhandled rejection (process kept alive):', err.message || err);
});

const PORT = process.env.PORT || 3100;
const MNEMONIC = process.env.DYDX_MNEMONIC;
const PRIVATE_KEY = process.env.DYDX_PRIVATE_KEY;

if (!MNEMONIC && !PRIVATE_KEY) {
  console.error('FATAL: DYDX_MNEMONIC or DYDX_PRIVATE_KEY environment variable required');
  process.exit(1);
}

// Build a LocalWallet from a raw hex private key using @cosmjs primitives.
//
// v3.4.0 changed LocalWallet internals: the class may use TypeScript private
// fields or getters so that setting wallet.address = x on a bare instance is a
// no-op (the getter still returns undefined).  We try three approaches in order:
//
//   1. LocalWallet.fromOfflineSigner(signer) — the official v3.x static factory.
//      Use it only if it returns an object with .address populated.
//   2. new LocalWallet() + set address_ / _address (compiled private-field names
//      used by different TypeScript targets).
//   3. Duck-typed plain object — fully compatible with SubaccountClient because
//      the SDK only reads .address and calls .sign() / .offlineSigner.signDirect.
async function walletFromHex(hexKey) {
  const clean = hexKey.startsWith('0x') ? hexKey.slice(2) : hexKey;
  if (clean.length !== 64) {
    throw new Error(`DYDX_PRIVATE_KEY must be 64 hex chars (32 bytes); got ${clean.length}`);
  }
  const keyBytes = fromHex(clean);
  const signer = await DirectSecp256k1Wallet.fromKey(keyBytes, BECH32_PREFIX);
  const [account] = await signer.getAccounts();

  // Approach 1: official v3.x static factory
  if (typeof LocalWallet.fromOfflineSigner === 'function') {
    try {
      const w = await LocalWallet.fromOfflineSigner(signer, BECH32_PREFIX);
      if (w && w.address) {
        console.log(`walletFromHex: fromOfflineSigner OK. address=${w.address} typeof sign=${typeof w.sign}`);
        return w;
      }
      console.warn('walletFromHex: fromOfflineSigner returned wallet without address, trying fallback');
    } catch (e) {
      console.warn('walletFromHex: fromOfflineSigner threw:', e.message);
    }
  }

  // Approach 2: new LocalWallet() with internal field names used by v3.4.0
  // TypeScript compiles "private address" → this.address (writable) or uses
  // address_ / _address depending on the target.  Try all variants.
  try {
    const w = new LocalWallet();
    // Try the compiled private-field name patterns
    for (const key of ['address_', '_address', 'address']) {
      w[key] = account.address;
    }
    w.offlineSigner = signer;
    w.pubKey = account.pubkey;
    if (w.address === account.address) {
      console.log(`walletFromHex: direct field set OK. address=${w.address} typeof sign=${typeof w.sign}`);
      return w;
    }
    console.warn(`walletFromHex: direct field set did not propagate (w.address=${w.address}), using duck-type fallback`);
  } catch (e) {
    console.warn('walletFromHex: new LocalWallet() threw:', e.message);
  }

  // Approach 3: duck-typed plain object — works because SubaccountClient only
  // needs wallet.address (string) and wallet.offlineSigner (OfflineSigner) or
  // wallet.sign(signerAddress, signDoc) for transaction signing.
  const duckWallet = {
    address: account.address,
    pubKey: account.pubkey,
    offlineSigner: signer,
    sign: async (signerAddress, signDoc) => {
      const { signed, signature } = await signer.signDirect(signerAddress, signDoc);
      return { signed, signature };
    },
  };
  console.log(`walletFromHex: using duck-type wallet. address=${duckWallet.address} typeof sign=${typeof duckWallet.sign}`);
  return duckWallet;
}

let client = null;
let wallet = null;
let subaccountClient = null;
let marketsData = {};  // market ticker → clobPairId
const orderMarkets = new Map();  // clientId → market ticker

// Initialize dYdX client
async function init() {
  if (MNEMONIC) {
    wallet = await LocalWallet.fromMnemonic(MNEMONIC, BECH32_PREFIX);
    console.log(`Wallet loaded from mnemonic. Address: ${wallet.address}`);
  } else {
    wallet = await walletFromHex(PRIVATE_KEY);
    console.log(`Wallet loaded from hex key. Address: ${wallet.address}`);
  }
  if (process.env.DYDX_ADDRESS && wallet.address !== process.env.DYDX_ADDRESS) {
    throw new Error(`Derived address ${wallet.address} does not match DYDX_ADDRESS env ${process.env.DYDX_ADDRESS}`);
  }

  client = await CompositeClient.connect(Network.mainnet());
  subaccountClient = new SubaccountClient(wallet, 0);
  console.log('dYdX v4 CompositeClient connected to mainnet');

  // Pre-fetch market info so SDK can convert sizes to quantums
  try {
    const markets = await client.indexerClient.markets.getPerpetualMarkets();
    const mkt = markets.markets || markets;
    console.log(`Pre-fetched ${Object.keys(mkt).length} perpetual markets`);
    // Store clobPairId mapping for order cancellations
    for (const [ticker, info] of Object.entries(mkt)) {
      marketsData[ticker] = info.clobPairId;
    }
  } catch (e) {
    console.warn('Failed to pre-fetch markets (orders may fail):', e.message);
  }
}

// Map side string to OrderSide enum
function mapSide(side) {
  return side === 'buy' ? OrderSide.BUY : OrderSide.SELL;
}

// Map time_in_force string to OrderTimeInForce
function mapTIF(tif) {
  switch (tif) {
    case 'ioc': return OrderTimeInForce.IOC;
    case 'fok': return OrderTimeInForce.FOK;
    case 'gtc': return OrderTimeInForce.GTT;
    default: return OrderTimeInForce.IOC;
  }
}

// POST /order — place a new order
app.post('/order', async (req, res) => {
  try {
    const {
      market,      // "SOL-USD", "ETH-USD", "BTC-USD"
      side,        // "buy" or "sell"
      type,        // "market" or "limit"
      size,        // float, base units
      price,       // float, limit price
      time_in_force, // "ioc", "fok", "gtc"
      reduce_only, // bool
      client_id,   // string
      subaccount,  // int (default 0)
    } = req.body;

    const subIdx = subaccount || 0;
    console.log(`PlaceOrder: market=${market} side=${side} size=${size} wallet.address=${wallet?.address || 'NULL'}`);
    if (!wallet || !wallet.address) {
      return res.status(500).json({ error: 'Wallet not initialized — address is empty' });
    }
    const sub = new SubaccountClient(wallet, subIdx);
    const clientId = Math.floor(Math.random() * 2147483647); // Random uint32

    // For short-term orders (IOC/FOK), use short-term placement
    // which avoids on-chain gas fees and is faster
    const isShortTerm = (time_in_force === 'ioc' || time_in_force === 'fok' || type === 'market');

    let tx;
    if (isShortTerm) {
      // Short-term order: placed via MsgPlaceOrder with SHORT_TERM flag
      // These are matched in-memory by validators, no gas required
      const goodTilBlock = await client.validatorClient.get.latestBlockHeight() + 10;

      tx = await client.placeShortTermOrder(
        sub,
        market,
        mapSide(side),
        Number(price || 0),
        Number(size),
        clientId,
        goodTilBlock,
        mapTIF(time_in_force || 'ioc'),
        reduce_only || false,
      );
    } else {
      // Long-term/stateful order: placed as a Cosmos transaction
      const goodTilTimeInSeconds = Math.floor(Date.now() / 1000) + 3600; // 1 hour

      tx = await client.placeOrder(
        sub,
        market,
        type === 'limit' ? OrderType.LIMIT : OrderType.MARKET,
        mapSide(side),
        Number(price || 0),
        Number(size),
        clientId,
        mapTIF(time_in_force || 'gtc'),
        goodTilTimeInSeconds,
        reduce_only || false,
        false, // triggerPrice
        false, // marketInfo
        null,  // currentHeight
        true,  // postOnly — required for LIMIT+GTT by SDK
      );
    }

    // Store market for later cancellation
    orderMarkets.set(clientId.toString(), market);

    res.json({
      order_id: clientId.toString(),
      client_id: client_id || '',
      status: 'submitted',
      tx_hash: tx?.hash || '',
      raw: JSON.stringify(tx, (k, v) => typeof v === 'bigint' ? v.toString() : v),
    });
  } catch (err) {
    console.error('PlaceOrder error:', err);
    res.status(500).json({ error: err.message });
  }
});

// DELETE /order — cancel an order
app.delete('/order', async (req, res) => {
  try {
    const { order_id, subaccount, market } = req.body;
    const subIdx = subaccount || 0;
    const sub = new SubaccountClient(wallet, subIdx);

    // Look up market from stored mapping or request body
    const ticker = orderMarkets.get(order_id) || market;
    if (!ticker) {
      return res.status(400).json({ error: 'market/ticker required for cancel (not found in order history)' });
    }

    // Look up clobPairId from markets data
    const clobPairId = marketsData[ticker];
    if (clobPairId === undefined) {
      return res.status(400).json({ error: `unknown market: ${ticker}` });
    }

    const goodTilBlock = await client.validatorClient.get.latestBlockHeight() + 10;

    const tx = await client.cancelOrder(
      sub,
      parseInt(order_id),
      0, // orderFlags = SHORT_TERM
      clobPairId,
      goodTilBlock,
    );

    // Clean up
    orderMarkets.delete(order_id);

    res.json({ status: 'cancelled', tx_hash: tx?.hash || '' });
  } catch (err) {
    console.error('CancelOrder error:', err);
    res.status(500).json({ error: err.message });
  }
});

// POST /deposit — deposit from bank balance into subaccount for trading
app.post('/deposit', async (req, res) => {
  try {
    const { amount, subaccount: subIdx } = req.body; // amount in USDC (float)
    const sub = new SubaccountClient(wallet, subIdx || 0);

    // amount is in human USDC (e.g. 48.0); SDK handles conversion to quantums internally
    if (!amount || amount <= 0) {
      return res.status(400).json({ error: 'amount must be positive USDC value' });
    }

    const tx = await client.depositToSubaccount(sub, amount.toString());

    res.json({
      status: 'deposited',
      amount_usdc: amount,
      tx_hash: tx?.hash || '',
    });
  } catch (err) {
    console.error('Deposit error:', err);
    res.status(500).json({ error: err.message });
  }
});

// GET /health
app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    address: wallet?.address || 'not initialized',
    connected: !!client,
  });
});

// Start server
init().then(() => {
  app.listen(PORT, () => {
    console.log(`dYdX relay listening on port ${PORT}`);
  });
}).catch(err => {
  console.error('Init failed:', err);
  process.exit(1);
});
