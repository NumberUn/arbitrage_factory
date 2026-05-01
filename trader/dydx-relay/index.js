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
//   POST /order     — place an order
//   DELETE /order   — cancel an order
//   POST /deposit   — deposit USDC from bank balance into subaccount
//   POST /withdraw  — withdraw USDC from subaccount to a wallet (own or external).
//                     Builds MsgWithdrawFromSubaccount; the proto's `Recipient`
//                     field can be any dydx1... bech32 address, so a single tx
//                     atomically pulls USDC out of the subaccount and routes it
//                     directly to the recipient's bank balance — no separate
//                     MsgSend needed.
//   GET /health     — health check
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
// @cosmjs imports no longer needed — SDK's LocalWallet.fromPrivateKey handles signing internally
// const { DirectSecp256k1Wallet } = require('@cosmjs/proto-signing');
// const { fromHex } = require('@cosmjs/encoding');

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

// Build a LocalWallet from a raw hex private key.
// Uses the SDK's built-in LocalWallet.fromPrivateKey() which properly sets up
// signer, address, pubKey, and signTransaction — exactly what SubaccountInfo needs.
async function walletFromHex(hexKey) {
  const clean = hexKey.startsWith('0x') ? hexKey.slice(2) : hexKey;
  if (clean.length !== 64) {
    throw new Error(`DYDX_PRIVATE_KEY must be 64 hex chars (32 bytes); got ${clean.length}`);
  }
  const w = await LocalWallet.fromPrivateKey(clean, BECH32_PREFIX);
  console.log(`walletFromHex: fromPrivateKey OK. address=${w.address}`);
  return w;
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
  subaccountClient = new SubaccountClient(wallet, wallet.address, 0);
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
    console.log(`PlaceOrder: market=${market} side=${side} size=${size} price=${price} address=${wallet?.address}`);
    if (!wallet || !wallet.address) {
      return res.status(500).json({ error: 'Wallet not initialized — address is empty' });
    }
    const sub = subIdx === 0 ? subaccountClient : new SubaccountClient(wallet, wallet.address, subIdx);
    const clientId = Math.floor(Math.random() * 2147483647); // Random uint32

    // For short-term orders (IOC/FOK), use short-term placement
    // which avoids on-chain gas fees and is faster
    const isShortTerm = (time_in_force === 'ioc' || time_in_force === 'fok' || type === 'market');

    // dYdX has no true market orders — all orders are limit.
    // For IOC "market" orders, set an aggressive price (5% slippage from mid).
    // If caller provides a price, use it directly.
    let orderPrice = Number(price || 0);
    if (orderPrice <= 0 || type === 'market') {
      // Fetch current oracle/market price from indexer to set aggressive limit
      try {
        const mkts = await client.indexerClient.markets.getPerpetualMarkets();
        const mktsData = mkts.markets || mkts;
        const mktInfo = mktsData[market];
        if (mktInfo && mktInfo.oraclePrice) {
          const oraclePrice = Number(mktInfo.oraclePrice);
          // 5% slippage: buy high, sell low
          if (side === 'buy') {
            orderPrice = oraclePrice * 1.05;
          } else {
            orderPrice = oraclePrice * 0.95;
          }
          console.log(`Market order: using oracle price ${oraclePrice} → aggressive limit ${orderPrice.toFixed(4)} (side=${side})`);
        } else {
          console.warn(`No oracle price for ${market}, using caller price ${price}`);
          orderPrice = Number(price) || 1; // fallback to avoid 0
        }
      } catch (e) {
        console.warn(`Failed to fetch oracle price for ${market}: ${e.message}`);
        orderPrice = Number(price) || 1;
      }
    }

    let tx;
    // T-103 diagnostic: dump the market params the SDK will use to convert
    // size → quantums. SDK 3.4.0 has produced quantums=0 for ALL sizes here,
    // which suggests stepBaseQuantums or atomicResolution is wrong. Logging
    // them lets us decide whether to override or work around.
    try {
      const validatorMkt = await client.validatorClient.get.getPerpetualMarket(market);
      const sizeNum = Number(size);
      const ar = Number(validatorMkt?.params?.atomicResolution ?? validatorMkt?.atomicResolution ?? NaN);
      const step = Number(validatorMkt?.stepBaseQuantums ?? validatorMkt?.params?.stepBaseQuantums ?? NaN);
      const minQ = Number(validatorMkt?.minOrderBaseQuantums ?? validatorMkt?.params?.minOrderBaseQuantums ?? NaN);
      const expectedQ = Number.isFinite(ar) && Number.isFinite(step) && step > 0
        ? Math.round(sizeNum * Math.pow(10, -ar) / step) * step
        : null;
      console.log(`  marketParams: atomicResolution=${ar} stepBaseQuantums=${step} minOrderBaseQuantums=${minQ} expectedQuantums=${expectedQ}`);
      console.log(`  raw market keys: ${Object.keys(validatorMkt || {}).join(',')}`);
    } catch (mErr) {
      console.warn(`  marketParams fetch failed: ${mErr?.message || mErr}`);
    }

    if (isShortTerm) {
      // Short-term order: placed via MsgPlaceOrder with SHORT_TERM flag
      // These are matched in-memory by validators, no gas required
      const goodTilBlock = await client.validatorClient.get.latestBlockHeight() + 10;
      console.log(`  shortTermOrder: price=${orderPrice.toFixed(4)} size=${Number(size)} goodTilBlock=${goodTilBlock}`);

      tx = await client.placeShortTermOrder(
        sub,
        market,
        mapSide(side),
        orderPrice,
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
        orderPrice,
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

    // T-101: return the relay-generated clientId (the value dYdX actually sees
    // and reports back in /v4/fills.clientId). The caller-supplied client_id in
    // the request body is NOT propagated to dYdX — keep it only for log
    // correlation under caller_client_id. clob_pair_id and order_flags let the
    // Go side filter fills with belt-and-suspenders precision.
    res.json({
      order_id: clientId.toString(),
      client_id: clientId.toString(),
      caller_client_id: client_id || '',
      clob_pair_id: marketsData[market] !== undefined ? marketsData[market] : null,
      order_flags: isShortTerm ? 0 : 64, // 0=SHORT_TERM, 64=LONG_TERM per dYdX OrderFlags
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
    const sub = new SubaccountClient(wallet, wallet.address, subIdx);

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
    const sub = new SubaccountClient(wallet, wallet.address, subIdx || 0);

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

// POST /withdraw — withdraw USDC from a subaccount to a wallet (own or external).
//
// Body: { amount: <USDC float>, subaccount?: <int>, recipient?: "dydx1...",
//         dry_run?: <bool> }
//
// Builds a single MsgWithdrawFromSubaccount whose Recipient field is the
// supplied bech32 address. If `recipient` is omitted, USDC lands on the
// signing wallet's own bank balance (recipient defaults to subaccount owner
// inside the SDK's withdrawFromSubaccountMessage). If `recipient` is a
// different dydx1... address, the same tx delivers USDC there atomically.
//
// SDK reference (v4-client-js v3.4.0):
//   CompositeClient.withdrawFromSubaccount(subaccount, amount, recipient?, memo?)
//   amount is a string in human USDC units (e.g. "48.5"); SDK converts via
//   parseUnits(amount, USDC_DECIMALS) before composing the proto.
app.post('/withdraw', async (req, res) => {
  try {
    const { amount, subaccount: subIdx, recipient, dry_run: dryRun } = req.body;
    if (!amount || Number(amount) <= 0) {
      return res.status(400).json({ error: 'amount must be positive USDC value' });
    }
    if (recipient && !/^dydx1[0-9a-z]{38,}$/.test(recipient)) {
      return res.status(400).json({ error: `recipient ${recipient} is not a valid dydx1 bech32 address` });
    }
    const sub = new SubaccountClient(wallet, wallet.address, subIdx || 0);
    const amountStr = String(amount);

    if (dryRun) {
      // Build the message but do not broadcast — lets the operator smoke-test.
      const msg = client.withdrawFromSubaccountMessage(sub, amountStr, recipient);
      return res.json({
        status: 'dry_run',
        amount_usdc: Number(amount),
        sender: wallet.address,
        sender_subaccount: sub.subaccountNumber,
        recipient: recipient || wallet.address,
        message_type: msg.typeUrl,
      });
    }

    const tx = await client.withdrawFromSubaccount(sub, amountStr, recipient);

    res.json({
      status: 'withdrawn',
      amount_usdc: Number(amount),
      sender: wallet.address,
      sender_subaccount: sub.subaccountNumber,
      recipient: recipient || wallet.address,
      tx_hash: tx?.hash || '',
      raw: JSON.stringify(tx, (k, v) => typeof v === 'bigint' ? v.toString() : v),
    });
  } catch (err) {
    console.error('Withdraw error:', err);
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
