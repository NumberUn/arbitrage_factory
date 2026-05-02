package main

import (
	"crypto/ecdsa"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/common/math"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/signer/core/apitypes"
	"github.com/vmihailenco/msgpack/v5"
)

// =============================================================================
// Hyperliquid L1-action signing — pure-Go port of the Python SDK's
// signing.py::sign_l1_action. Verified byte-for-byte against the SDK's
// `tests/signing_test.py` golden vectors (see TestHLSign_GoldenVector for
// the pinned cases).
//
// Algorithm (Python reference, hyperliquid/utils/signing.py):
//
//   actionHash = keccak256(
//       msgpack.packb(action)        // canonical, dict-insertion-order keys
//       || bigEndian64(nonce)
//       || (vault==nil ? 0x00 : 0x01||addr20)
//       || (expires==nil ? "" : 0x00||bigEndian64(expires))
//   )
//   phantomAgent = {"source":"a"|"b", "connectionId": actionHash}
//   eip712 = TypedData{Domain:{name:"Exchange",version:"1",chainId:1337,
//                              verifyingContract:0x000…000},
//                      Types:{Agent:[source string, connectionId bytes32]},
//                      PrimaryType:"Agent", Message:phantomAgent}
//   sig    = secp256k1.Sign( keccak256(EIP712Encode(eip712)), privKey )
//   return {r,s,v}  // v ∈ {27,28}
//
// Key encoding gotchas (caught by the golden-vector test):
//
//   1. msgpack key ORDER must follow the action's canonical layout
//      (`type, ...`). vmihailenco msgpack/v5 emits struct fields in
//      declaration order — we therefore mirror Python's insertion order in
//      the Go struct literals (Type first, etc.).
//
//   2. integer width: Python msgpack picks the SMALLEST representation.
//      Plain int values that fit in 7 bits encode as positive fixint (1
//      byte). Values that don't fit pick uint8/16/32/64 by magnitude. To
//      match this in Go we use plain `int` for "small" fields (asset index,
//      cancel oid, leverage) — vmihailenco msgpack/v5 width-optimises ints
//      the same way Python does. Forcing a fixed width (e.g. uint64 for a
//      small value) would emit `cf 00 00 00 00 00 00 00 01` and diverge.
//
//   3. EIP-712 `chainId` is fixed at 1337 for L1 actions on BOTH mainnet
//      and testnet. The mainnet/testnet split lives in the phantom agent's
//      `source` field ("a"=mainnet, "b"=testnet). Same `verifyingContract`
//      on both: 0x000…000.
//
// Source of golden vectors:
//   https://github.com/hyperliquid-dex/hyperliquid-python-sdk
//     tests/signing_test.py @ master (verified 2026-05-02).
// =============================================================================

// hlSignature is the JSON-encodable signature shape Hyperliquid expects on
// /exchange. r/s are 0x-prefixed hex (leading-zero stripped to mimic
// eth_utils.to_hex, which the Python SDK uses); v is 27 or 28.
type hlSignature struct {
	R string `json:"r"`
	S string `json:"s"`
	V int    `json:"v"`
}

// hlParsePrivKey accepts a hex private key with or without "0x" prefix and
// returns the parsed *ecdsa.PrivateKey. Returns a clear error on malformed
// input so callers can fail-fast at constructor time rather than at first
// /exchange call.
func hlParsePrivKey(s string) (*ecdsa.PrivateKey, error) {
	s = strings.TrimPrefix(strings.TrimSpace(s), "0x")
	if len(s) != 64 {
		return nil, fmt.Errorf("hyperliquid: signer key must be 64 hex chars (got %d)", len(s))
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("hyperliquid: signer key hex decode: %w", err)
	}
	pk, err := crypto.ToECDSA(b)
	if err != nil {
		return nil, fmt.Errorf("hyperliquid: signer key parse: %w", err)
	}
	return pk, nil
}

// hlActionHash computes the Hyperliquid L1 action hash:
//
//	keccak256( msgpack.encode(action) || bigEndian64(nonce) ||
//	           (vault?0x01||addr20:0x00) ||
//	           (expires?0x00||bigEndian64(expires):"") )
//
// `action` MUST be a Go value that msgpack marshals with the same key order
// and integer encoding as the Python dict-literal would (see header notes).
// `vault` is nil for the master-account path; non-nil only when trading via
// a Hyperliquid vault subaccount.
// `expires` is nil for "no expiry"; non-nil sets `expiresAfter` on the wire.
func hlActionHash(action interface{}, vault *common.Address, nonce uint64, expires *uint64) (common.Hash, error) {
	actionBytes, err := msgpack.Marshal(action)
	if err != nil {
		return common.Hash{}, fmt.Errorf("hyperliquid: msgpack action: %w", err)
	}
	buf := make([]byte, 0, len(actionBytes)+8+1+20+9)
	buf = append(buf, actionBytes...)
	nb := make([]byte, 8)
	binary.BigEndian.PutUint64(nb, nonce)
	buf = append(buf, nb...)
	if vault == nil {
		buf = append(buf, 0x00)
	} else {
		buf = append(buf, 0x01)
		buf = append(buf, vault.Bytes()...)
	}
	if expires != nil {
		buf = append(buf, 0x00)
		eb := make([]byte, 8)
		binary.BigEndian.PutUint64(eb, *expires)
		buf = append(buf, eb...)
	}
	return crypto.Keccak256Hash(buf), nil
}

// hlPhantomAgentTypedData builds the EIP-712 TypedData for a given action
// hash. `isMainnet` flips the phantom-agent source between "a" (mainnet) and
// "b" (testnet); both networks otherwise share the same domain.
func hlPhantomAgentTypedData(actionHash common.Hash, isMainnet bool) apitypes.TypedData {
	source := "a"
	if !isMainnet {
		source = "b"
	}
	return apitypes.TypedData{
		Domain: apitypes.TypedDataDomain{
			Name:              "Exchange",
			Version:           "1",
			ChainId:           math.NewHexOrDecimal256(1337),
			VerifyingContract: "0x0000000000000000000000000000000000000000",
		},
		Types: apitypes.Types{
			"EIP712Domain": []apitypes.Type{
				{Name: "name", Type: "string"},
				{Name: "version", Type: "string"},
				{Name: "chainId", Type: "uint256"},
				{Name: "verifyingContract", Type: "address"},
			},
			"Agent": []apitypes.Type{
				{Name: "source", Type: "string"},
				{Name: "connectionId", Type: "bytes32"},
			},
		},
		PrimaryType: "Agent",
		Message: apitypes.TypedDataMessage{
			"source":       source,
			"connectionId": actionHash.Bytes(),
		},
	}
}

// hlSignL1Action signs the given action with the supplied secp256k1 private
// key, producing the {r,s,v} triple Hyperliquid's /exchange endpoint expects.
//
// `pk` must be the parsed *ecdsa.PrivateKey (use hlParsePrivKey).
// `action` is the Go value whose msgpack bytes feed actionHash; see hlActionHash.
// `vault`/`expires` are forwarded to actionHash. `isMainnet` flips the phantom
// agent's source.
func hlSignL1Action(pk *ecdsa.PrivateKey, action interface{}, vault *common.Address, nonce uint64, expires *uint64, isMainnet bool) (hlSignature, error) {
	actHash, err := hlActionHash(action, vault, nonce, expires)
	if err != nil {
		return hlSignature{}, err
	}
	td := hlPhantomAgentTypedData(actHash, isMainnet)
	hashed, _, err := apitypes.TypedDataAndHash(td)
	if err != nil {
		return hlSignature{}, fmt.Errorf("hyperliquid: eip-712 hash: %w", err)
	}
	sig, err := crypto.Sign(hashed, pk)
	if err != nil {
		return hlSignature{}, fmt.Errorf("hyperliquid: secp256k1 sign: %w", err)
	}
	r := new(big.Int).SetBytes(sig[0:32])
	s := new(big.Int).SetBytes(sig[32:64])
	v := int(sig[64]) + 27
	return hlSignature{
		R: hexutil.EncodeBig(r),
		S: hexutil.EncodeBig(s),
		V: v,
	}, nil
}
