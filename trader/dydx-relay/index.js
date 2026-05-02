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
const https = require('https');
const Long = require('long');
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
// Proto enums (Order_Side, Order_TimeInForce, Order_ConditionType) are NOT
// re-exported from @dydxprotocol/v4-client-js, and the underlying
// @dydxprotocol/v4-proto package only ships .ts source (no compiled .js
// resolvable from the top-level node_modules). Inline the integer values —
// these are stable wire-protocol enum tags and won't change without a
// breaking proto bump.
//
// Source: @dydxprotocol/v4-proto/src/codegen/dydxprotocol/clob/order.ts
const PROTO_ORDER_SIDE = {
  SIDE_UNSPECIFIED: 0,
  SIDE_BUY: 1,
  SIDE_SELL: 2,
};
const PROTO_TIME_IN_FORCE = {
  TIME_IN_FORCE_UNSPECIFIED: 0,
  TIME_IN_FORCE_IOC: 1,
  TIME_IN_FORCE_POST_ONLY: 2,
  TIME_IN_FORCE_FILL_OR_KILL: 3,
};
const PROTO_CONDITION_TYPE_UNSPECIFIED = 0;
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

// T-105: manual quantum/subtick computation cache.
// SDK 3.4.0's high-level placeShortTermOrder path is broken — every order
// produces on-chain `quantums=0` despite the JS-side math computing the
// correct value. Workaround: pull market params directly from the indexer
// REST and submit the order via the low-level
// validatorClient.post.placeOrder() with explicit Long quantums + subticks.
//
// Keys are tickers (e.g. "ETH-USD"), values are objects:
//   { clobPairId, atomicResolution, stepBaseQuantums, quantumConversionExponent,
//     subticksPerTick, stepSize, tickSize }
// Numbers are coerced to JS numbers (indexer returns mixed strings/numbers).
const marketParams = new Map();

// Plain HTTPS GET → JSON. Avoids depending on a Node-version-specific fetch
// while keeping the relay zero-extra-deps.
function httpsGetJson(url) {
  return new Promise((resolve, reject) => {
    https
      .get(url, { headers: { Accept: 'application/json' } }, (resp) => {
        let body = '';
        resp.on('data', (chunk) => (body += chunk));
        resp.on('end', () => {
          if (resp.statusCode < 200 || resp.statusCode >= 300) {
            reject(new Error(`HTTP ${resp.statusCode} from ${url}: ${body.slice(0, 200)}`));
            return;
          }
          try {
            resolve(JSON.parse(body));
          } catch (e) {
            reject(new Error(`Bad JSON from ${url}: ${e.message}`));
          }
        });
      })
      .on('error', reject);
  });
}

async function fetchAndCacheMarketParams(ticker) {
  const url = `https://indexer.dydx.trade/v4/perpetualMarkets?ticker=${encodeURIComponent(ticker)}`;
  const data = await httpsGetJson(url);
  const m = data && data.markets && data.markets[ticker];
  if (!m) throw new Error(`indexer returned no market entry for ${ticker}`);
  // Indexer field types observed (verified 2026-05-01):
  //   atomicResolution: number (-9 for ETH-USD)
  //   quantumConversionExponent: number (-9)
  //   stepBaseQuantums: number (1_000_000)
  //   subticksPerTick: number (100_000)
  //   clobPairId: string ("1")
  //   tickSize: string ("0.1")
  //   stepSize: string ("0.001")
  const params = {
    clobPairId: parseInt(m.clobPairId, 10),
    atomicResolution: Number(m.atomicResolution),
    stepBaseQuantums: Number(m.stepBaseQuantums),
    quantumConversionExponent: Number(m.quantumConversionExponent),
    subticksPerTick: Number(m.subticksPerTick),
    stepSize: parseFloat(m.stepSize),
    tickSize: parseFloat(m.tickSize),
  };
  for (const [k, v] of Object.entries(params)) {
    if (!Number.isFinite(v)) {
      throw new Error(`indexer field ${k} for ${ticker} is not a finite number: ${v} (raw=${m[k]})`);
    }
  }
  if (params.stepBaseQuantums <= 0 || params.subticksPerTick <= 0) {
    throw new Error(`indexer returned non-positive step/tick for ${ticker}: ${JSON.stringify(params)}`);
  }
  marketParams.set(ticker, params);
  console.log(`marketParams[${ticker}]: clobPairId=${params.clobPairId} atomicResolution=${params.atomicResolution} stepBaseQuantums=${params.stepBaseQuantums} quantumConversionExponent=${params.quantumConversionExponent} subticksPerTick=${params.subticksPerTick} stepSize=${params.stepSize} tickSize=${params.tickSize}`);
  return params;
}

// Compute quantums (integer base-asset count) from a human-readable size.
// Formula matches the dYdX v4 protocol:
//   raw = round(size * 10^(-atomicResolution))
//   quantums = floor(raw / stepBaseQuantums) * stepBaseQuantums
//   if quantums == 0 → reject (caller's size below one step)
function computeQuantums(sizeFloat, mp) {
  if (!Number.isFinite(sizeFloat) || sizeFloat <= 0) {
    throw new Error(`invalid size ${sizeFloat}`);
  }
  const raw = Math.round(sizeFloat * Math.pow(10, -mp.atomicResolution));
  const stepped = Math.floor(raw / mp.stepBaseQuantums) * mp.stepBaseQuantums;
  return stepped;
}

// Compute subticks (integer price quantum) from a human-readable price.
// dYdX v4 formula (from chain-helpers.calculateSubticks):
//   QUOTE_QUANTUMS_ATOMIC_RESOLUTION = -6
//   exponent = atomicResolution - quantumConversionExponent - QUOTE_ATOMIC
//   raw = price * 10^exponent
//   subticks = floor(raw / subticksPerTick) * subticksPerTick (min subticksPerTick)
function computeSubticks(priceFloat, mp) {
  if (!Number.isFinite(priceFloat) || priceFloat <= 0) {
    throw new Error(`invalid price ${priceFloat}`);
  }
  const QUOTE_QUANTUMS_ATOMIC_RESOLUTION = -6;
  const exponent = mp.atomicResolution - mp.quantumConversionExponent - QUOTE_QUANTUMS_ATOMIC_RESOLUTION;
  const raw = priceFloat * Math.pow(10, exponent);
  const stepped = Math.floor(raw / mp.subticksPerTick) * mp.subticksPerTick;
  return Math.max(stepped, mp.subticksPerTick);
}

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
      // T-117: indexer returns clobPairId as a STRING (e.g. "1"). Go executor's
      // response struct types `clob_pair_id` as `*int` — string-to-int unmarshal
      // fails immediately, returning a JSON parse error in PlaceMarketOrder.
      // Coerce to int here so the JSON response sends a number, not a string.
      const numericId = parseInt(info.clobPairId, 10);
      marketsData[ticker] = Number.isFinite(numericId) ? numericId : info.clobPairId;
    }
  } catch (e) {
    console.warn('Failed to pre-fetch markets (orders may fail):', e.message);
  }

  // T-105: pre-cache full market params (atomicResolution, stepBaseQuantums,
  // quantumConversionExponent, subticksPerTick) for the markets we trade.
  // The manual placement path needs these to convert size → quantums.
  // ETH-USD is the only funding-arb market today; extend if/when more are added.
  for (const ticker of ['ETH-USD']) {
    try {
      await fetchAndCacheMarketParams(ticker);
    } catch (e) {
      console.warn(`Failed to fetch market params for ${ticker}: ${e.message}`);
    }
  }
}

// Map side string to OrderSide enum — case-insensitive (Go client sends "BUY"/"SELL").
function mapSide(side) {
  return String(side || '').toLowerCase() === 'buy' ? OrderSide.BUY : OrderSide.SELL;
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

    // T-105 follow-up: case-insensitive route detection. The Go funding-executor
    // client sends `type: "MARKET"` and `time_in_force: "IOC"` (uppercase), but
    // the previous comparison was strict-lowercase, so isShortTerm was always
    // false → the request fell through to the broken SDK long-term path. Lower
    // before comparing.
    const tifLower = String(time_in_force || '').toLowerCase();
    const typeLower = String(type || '').toLowerCase();
    // For short-term orders (IOC/FOK), use short-term placement which avoids
    // on-chain gas fees and is faster.
    const isShortTerm = (tifLower === 'ioc' || tifLower === 'fok' || typeLower === 'market');

    // dYdX has no true market orders — all orders are limit.
    // For IOC "market" orders, set an aggressive price (5% slippage from mid).
    // If caller provides a price, use it directly.
    let orderPrice = Number(price || 0);
    if (orderPrice <= 0 || typeLower === 'market') {
      // Fetch current oracle/market price from indexer to set aggressive limit
      try {
        const mkts = await client.indexerClient.markets.getPerpetualMarkets();
        const mktsData = mkts.markets || mkts;
        const mktInfo = mktsData[market];
        if (mktInfo && mktInfo.oraclePrice) {
          const oraclePrice = Number(mktInfo.oraclePrice);
          // 5% slippage: buy high, sell low. Case-insensitive (Go client sends "BUY"/"SELL").
          const sideLower = String(side || '').toLowerCase();
          if (sideLower === 'buy') {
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

    if (isShortTerm) {
      // Short-term order: placed via MsgPlaceOrder with SHORT_TERM flag.
      // These are matched in-memory by validators, no gas required.
      //
      // T-105: SDK 3.4.0's high-level placeShortTermOrder() produces on-chain
      // quantums=0 (the chain rejects with "order size quantums cannot be 0").
      // Workaround: compute quantums + subticks manually from cached indexer
      // params and submit via the low-level validatorClient.post.placeOrder()
      // which takes pre-computed Long quantums/subticks directly.
      let mp = marketParams.get(market);
      if (!mp) {
        // First request for an uncached market — fetch and cache lazily.
        mp = await fetchAndCacheMarketParams(market);
      }

      const sizeFloat = Number(size);
      const quantumsInt = computeQuantums(sizeFloat, mp);
      if (quantumsInt <= 0) {
        return res.status(400).json({
          error: `size ${sizeFloat} ${market} below one step (stepSize=${mp.stepSize}, stepBaseQuantums=${mp.stepBaseQuantums}); computed quantums=${quantumsInt}`,
        });
      }
      const subticksInt = computeSubticks(orderPrice, mp);

      const goodTilBlock = await client.validatorClient.get.latestBlockHeight() + 10;
      const sideEnum = String(side || '').toLowerCase() === 'buy' ? PROTO_ORDER_SIDE.SIDE_BUY : PROTO_ORDER_SIDE.SIDE_SELL;
      const tifEnum = (tifLower === 'fok')
        ? PROTO_TIME_IN_FORCE.TIME_IN_FORCE_FILL_OR_KILL
        : PROTO_TIME_IN_FORCE.TIME_IN_FORCE_IOC;

      console.log(`  manualOrder: market=${market} side=${side} clobPairId=${mp.clobPairId} size=${sizeFloat} price=${orderPrice.toFixed(4)} quantums=${quantumsInt} subticks=${subticksInt} goodTilBlock=${goodTilBlock} tif=${tifEnum}`);

      // T-116: FIRE-AND-FORGET broadcast.
      //
      // The SDK's post.placeOrder() awaits Tendermint Sync-mode confirmation,
      // which the SDK 3.4.0's tendermint client cuts at 10s with a timeout
      // error — even when the on-chain tx confirms 2-5s after that. The
      // resulting cycle was: relay returns 500 → executor declares dYdX leg
      // failed → asymmetric → BitMEX flatten → on-chain fill arrives 5s later
      // → naked dYdX long left over (11 consecutive failures with this
      // pattern over ~24h, T-114/T-115 root cause).
      //
      // Fix: kick off the broadcast as a background promise and return to the
      // executor IMMEDIATELY with status="submitted". The executor's pollFill
      // (30s budget, T-112) then polls the dYdX indexer to surface the actual
      // fill via /v4/fills filtered by clientId. If the broadcast fails for a
      // real reason (insufficient margin, etc.), it logs the error here and
      // pollFill times out — same outcome as a chain rejection, no worse than
      // the current state.
      const broadcastPromise = client.validatorClient.post
        .placeOrder(
          sub,
          clientId,
          mp.clobPairId,
          sideEnum,
          Long.fromString(quantumsInt.toString()),   // uint64 base quantums
          Long.fromString(subticksInt.toString()),   // uint64 price subticks
          tifEnum,
          OrderFlags.SHORT_TERM,                      // 0
          reduce_only || false,
          goodTilBlock,
          0,                                          // goodTilBlockTime (short-term uses goodTilBlock)
          0,                                          // clientMetadata
          PROTO_CONDITION_TYPE_UNSPECIFIED,           // conditionType
          Long.fromInt(0),                            // conditionalOrderTriggerSubticks
        )
        .then((bgTx) => {
          console.log(`  manualOrder background OK: clientId=${clientId} txHash=${bgTx?.hash || '<no-hash>'}`);
        })
        .catch((bgErr) => {
          console.error(`  manualOrder background FAILED: clientId=${clientId} err=${bgErr?.message || bgErr}`);
        });
      // We DON'T `await broadcastPromise`. Suppress unhandled rejection warnings:
      broadcastPromise.catch(() => {});
      // tx remains undefined — we have no hash to surface yet. Executor uses
      // clientId for pollFill matching, not txHash.
      tx = null;
    } else {
      // Long-term/stateful order: placed as a Cosmos transaction
      const goodTilTimeInSeconds = Math.floor(Date.now() / 1000) + 3600; // 1 hour

      tx = await client.placeOrder(
        sub,
        market,
        typeLower === 'limit' ? OrderType.LIMIT : OrderType.MARKET,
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
