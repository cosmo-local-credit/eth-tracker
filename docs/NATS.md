## NATS integration guide

The custodial stack heavily utilizes NATS JetStream to emit all relevant events to any connected client. Primarily there are 2 main types of events:

1. **Chain related events**: These are specifically emitted by the eth-tracker component. They only contain GE related smart contract events as they are tracked in realtime from the blockchain. EOA addresses which are registered on the GE accounts index are also tracked for specific events e.g. contract creations and well known stable coin transfers.
2. **Custodial related events**: These are specifically emitted by the `eth-custodial` component to allow integrating clients to keep track of the custodial originating transaction.


### NATS consumer recommendations

Related docs: https://docs.nats.io/nats-concepts/jetstream/consumers#general

* Use a durable client.
* Use a pull type consumer.
* Explicitly ACK a message after processing it. This allows NATS to redeliver the message in case of a failure on the integrating client.


### Chain related events

* **Stream name**: `TRACKER.*`

A consumer can either subscribe to all subjects with `TRACKER.*` or filter individual subjects that are further described below.

The general structure of the message payload is:

```json
{
    "block": Number,
    "contractAddress": String,
    "success": Boolean,
    "timestamp": Number,
    "transactionHash": String,
    "transactionType": String,
    "index": Number,
    "payload": Object
}
```

Where:

* `contractAddress`: The contract address which emitted the specific chain event when success is true, otherwise it is the contract address with which the signer interacted when success is false.
* `success`: True if successfully mined, false if the transaction reverted.
* `transactionType`: The description of the transaction type. This will also match the subject name.
* `index`: The log's index within the block for log-emitting events. `0` for reverted input-data events (no log emitted). `18446744073709551615` (max uint) for `CONTRACT_CREATION` events.
* `payload`: Additional details in relation to the transaction type.

Additionally, the NATS message ID is always in the format: `transactionHash:logIndex` — this allows the client to deduplicate if necessary.

Individual transaction types and their payload are described below. The payload is consistent with both successful and reverted transactions. In certain reverted cases, the zero value of the type is used as the value for certain payload keys.

#### `TRACKER.CONTRACT_CREATION`

This is a special event that is emitted when an EOA account creates a contract.

```json
{
    "from": String // Smart contract publisher
}
```

#### `TRACKER.CUSTODIAL_REGISTRATION`

This event is emitted when an account is created, registered and topped up with gas on-chain by `eth-custodial`. If successful, it signals that the custodial account is ready for use.

```json
{
    "account": String // Account address
}
```

#### `TRACKER.FAUCET_GIVE`

This event is emitted when gas is requested from the faucet.

```json
{
    "recipient": String, // Account address
    "token": String,     // Faucet gifted token address
    "amount": String     // Token amount gifted ("0" for reverted transactions)
}
```

#### `TRACKER.FEE_DEFAULT_UPDATED`

This event is emitted when a pool's `FeePolicy` changes its default fee, which applies to every swap direction without a pair fee. Fees are in parts per million (`1000000` is 100%). `oldFee` is `"0"` for reverted transactions.

```json
{
    "oldFee": String, // Previous default fee
    "newFee": String  // New default fee
}
```

#### `TRACKER.FEE_PAIR_UPDATED`

This event is emitted when a `FeePolicy` sets the fee for one swap direction. A `newFee` of `"0"` stores no override, so the direction falls back to the default fee; no `FEE_PAIR_REMOVED` follows. `oldFee` is `"0"` for reverted transactions.

```json
{
    "tokenIn": String,  // Token in address
    "tokenOut": String, // Token out address
    "oldFee": String,   // Previous fee for the direction, the default fee if it had none
    "newFee": String    // New fee for the direction
}
```

#### `TRACKER.FEE_PAIR_REMOVED`

This event is emitted when a `FeePolicy` removes the fee for one swap direction, which then falls back to the default fee. It is only emitted when the direction had a fee.

```json
{
    "tokenIn": String, // Token in address
    "tokenOut": String // Token out address
}
```

#### `TRACKER.INDEX_ADD`

This event is emitted when an address is added to any GE index.

```json
{
    "address": String // Account address
}
```

#### `TRACKER.INDEX_REMOVE`

This event is emitted when an address is removed from any GE index.

```json
{
    "address": String // Account address
}
```

#### `TRACKER.INDEX_ACTIVE`

This event is emitted when an address is activated or deactivated on any GE index. Deactivation revokes the address from the index's `have()` authorization check while retaining it for enumeration and later reactivation.

```json
{
    "address": String, // Account address
    "active": Boolean  // Whether the address is now active
}
```

#### `TRACKER.LIMIT_SET`

This event represents a configured per-token, per-holder `Limiter` threshold. It is enforced by callers such as `SwapPool`, not by every token transfer. In Protocol v1.1.0, checked incoming swaps and explicit contract deposits compare the Pool's actual token balance plus requested input with that threshold. Ordinary token sends can raise holdings above it. At or above the threshold, further positive incoming swaps of that token are blocked, while eligible output swaps can reduce its balance. An absent limiter dependency and a configured zero threshold are different states.

```json
{
    "token": String,  // Token contract address
    "holder": String, // Contract whose checked input uses the threshold
    "value": String   // Threshold in token base units
}
```

#### `TRACKER.OWNERSHIP_TRANSFERRED`

This event is emitted when a contract's ownership is transferred to another address.

```json
{
    "previousOwner": String, // Previous owner account address
    "newOwner": String       // New owner account address
}
```

#### `TRACKER.SAFE_OWNERS_CHANGED`

Emitted by a Safe or compatible multisig when its signer set or threshold changes. A multisig is watched once `OwnershipTransferred` names it as the new owner and it returns a valid `getOwners()` set; `VERSION()` and `getThreshold()` are not required for detection. An EOA owner is never added through this path. clc-core also registers verified multisig owners in AccountIndex, whose ordinary `AddressAdded` events and enumeration provide tracking and restart recovery. The event carries only one change, so consumers re-read the whole signer set at its block. Custom contracts must emit these standard events for automatic updates; implementations with other events require inspection/reconciliation.

```json
{
    "change": String,    // "added" | "removed" | "threshold"
    "owner": String,     // Added or removed signer (absent for "threshold")
    "threshold": String  // New threshold, decimal (only for "threshold")
}
```

#### `TRACKER.POOL_DEPOSIT`

For tracked Protocol pools, a message with `success: true` represents the Pool's checked `Deposit` event: a successful explicit `deposit()` or the input leg of a successful swap. In Protocol v1.1.0, `amountIn` is the measured amount actually received, in token base units. It does not cover every receipt at a Pool address. Ordinary token sends emit token-transfer events without calling the Pool or emitting its `Deposit` event. The current App **Deposit** action uses that ordinary-send path.

A message with `success: false` describes a reverted attempt, not a settled receipt or emitted chain log. Do not include it in successful flow totals.

A successful swap has both `Deposit` and `Swap` logs for the same input, alongside the token transfer. Preserve those distinct raw logs, but do not count them as separate contributions in derived activity or volume. A Core `deposited` activity label can also classify a direct receipt without a raw Pool `Deposit`. Use token transfers and actual balances for inventory reconciliation, within the tracker's configured recognized-contract coverage. See the maintained [Pool reference](https://software.cosmolocal.credit/contracts/pools#credit-limits-and-direct-contributions) and [tracker overview](https://software.cosmolocal.credit/eth-tracker/).

```json
{
    "initiator": String, // Initiator account address
    "tokenIn": String,   // Token address
    "amountIn": String   // Amount deposited
}
```

#### `TRACKER.POOL_SWAP`

For tracked pools, this event represents a Pool swap, not an owner's liquidity withdrawal. Amounts use each token's base units. `fee` and every amount out are denominated in `tokenOut`, not `tokenIn`. Its input overlaps the `Deposit` log described above; it is one exchange, not an additional contribution.

```json
{
    "initiator": String, // Initiator account address
    "tokenIn": String,   // Token in address
    "tokenOut": String,  // Token out address
    "amountIn": String,  // Swap amount in
    "amountOut": String, // Swap amount out
    "fee": String        // Pool fee amount
}
```

From `chain.pool_settlement_block` onwards the payload is decoded from the pool's `SwapSettlement` event rather than `Swap`, which carries three extra fields. The fields above keep identical meanings, so consumers that ignore the extras need no change.

```json
{
    "initiator": String,        // Initiator account address
    "tokenIn": String,          // Token in address
    "tokenOut": String,         // Token out address
    "amountIn": String,         // Swap amount in
    "amountOut": String,        // Balance increase observed at the recipient
    "fee": String,              // Pool fee amount
    "quotedAmountOut": String,  // Quote before any fee deduction
    "nominalAmountOut": String, // Amount the pool transferred out
    "protocolFee": String       // Protocol fee amount
}
```

`nominalAmountOut` and `amountOut` differ only for fee-on-transfer output tokens. Below `chain.pool_settlement_block` the three extra fields are absent rather than zero, because the legacy event does not carry them.

#### `TRACKER.PROTOCOL_FEE_UPDATED`

This event is emitted when a `ProtocolFeeController` changes the protocol fee, which pools using the controller take on every swap while it is active. Fees are in parts per million. `oldFee` is `"0"` for reverted transactions.

```json
{
    "oldFee": String, // Previous protocol fee
    "newFee": String  // New protocol fee
}
```

#### `TRACKER.PROTOCOL_FEE_RECIPIENT_UPDATED`

This event is emitted when a `ProtocolFeeController` changes the address that receives the protocol fee. `oldRecipient` is the zero address for reverted transactions.

```json
{
    "oldRecipient": String, // Previous recipient address
    "newRecipient": String  // New recipient address
}
```

#### `TRACKER.PROTOCOL_FEE_ACTIVE_UPDATED`

This event is emitted when a `ProtocolFeeController` is switched on or off. While it is off the controller reports a protocol fee of zero; the configured fee is kept and applies again once it is switched back on.

```json
{
    "active": Boolean // Whether the protocol fee is charged
}
```

Outside watchlist mode, the fee policy and protocol fee controller of every pool in the pool index are tracked from the cache bootstrap, alongside the pool's quoter and token registry. A fee policy deployed later through the tracked `ERC1967Factory` is tracked from its `Deployed` event. Its initializer's `DefaultFeeUpdated` log comes earlier in the same transaction, so no `FEE_DEFAULT_UPDATED` is published for the initial fee.

#### `TRACKER.QUOTER_PRICE_INDEX_UPDATED`

This event is emitted when the exchange rate is updated on the pool quoter smart contract. The exchange rate value has a precision of 10^4 ([More details](https://github.com/cosmo-local-credit/price-index-quoter/blob/master/test/PriceIndexQuoter.t.sol#L20)).

```json
{
    "token": String,        // Token address
    "exchangeRate": String  // Updated exchange rate
}
```

#### `TRACKER.QUOTER_UPDATED`

This event is emitted when the quoter address is updated on a pool contract.

```json
{
    "newQuoter": String // New quoter contract address
}
```

#### `TRACKER.SEAL_STATE_CHANGE`

This event is emitted when the seal state changes for any GE related smart contract.

```json
{
    "final": Boolean,    // Final state
    "sealState": String  // State value as a big.Int string
}
```

#### `TRACKER.TOKEN_APPROVE`

This event is emitted when a spend approval is requested on a token.

```json
{
    "owner": String,   // Owner address
    "spender": String, // Spender address
    "value": String    // Value of the approval
}
```

#### `TRACKER.TOKEN_BURN`

This event is emitted when tokens are burnt.

```json
{
    "tokenBurner": String, // Burner address
    "value": String        // Value of the burn
}
```

#### `TRACKER.TOKEN_MINT`

This event is emitted when tokens are minted.

```json
{
    "tokenMinter": String, // Minter address
    "to": String,          // Mint receiver address
    "value": String        // Value of the mint
}
```

#### `TRACKER.TOKEN_TRANSFER`

This event is emitted when tokens are transferred via the `transfer` call.

```json
{
    "from": String,  // Sender address
    "to": String,    // Receiver address
    "value": String  // Value of the transfer
}
```

#### `TRACKER.TOKEN_TRANSFER_FROM`

This event is emitted when tokens are transferred on behalf of another address via the `transferFrom` call.

```json
{
    "from": String,    // Token sender address
    "to": String,      // Token receiver address
    "spender": String, // Address that initiated the transfer
    "value": String    // Value of the transfer
}
```

### Types additional information

* All addresses are checksummed Ethereum addresses.
* All numbers/amount related data in the payload object are of string type (converted from big.Int).
* The zero value of an address is the zero address i.e `0x0000000000000000000000000000000000000000`

### Custodial related events

Track a custodial originating transaction's state.

* **Stream name**: `CUSTODIAL.*`

A consumer can either subscribe to all subjects with `CUSTODIAL.*` or filter individual subjects that are further described below.

The general structure of the message payload is:

```json
{
    "trackingId": String,
    "status": String
}
```

#### Status state change

Generally the status of a transaction changes as follows:

For a successful transaction:

1. `PENDING`: Successfully signed and stored in the OTX store.
2. `IN_NETWORK`: Signed tx successfully dispatched to the RPC node.
3. `SUCCESS`: Signed tx successfully mined on the chain.

For a failed dispatch:

1. `PENDING`: Successfully signed and stored in the OTX store.
2. Any of the below depending on the failure reason:

* `LOW_NONCE`: On chain nonce > internal nonce.
* `NO_GAS`: Signing account does not have enough gas to submit the tx.
* `LOW_GAS_PRICE`: Set gas price is lower than network conditions require.
* `REPLACEMENT_UNDERPRICED`: Replacement tx has lower gas settings.
* `NETWORK_ERROR`: Network related errors.
* `UNKNOWN_RPC_ERROR`: Unknown RPC error (gets logged by the dispatcher in any case).

For a reverted transaction:

1. `PENDING`: Successfully signed and stored in the OTX store.
2. `IN_NETWORK`: Signed tx successfully dispatched to the RPC node.
3. `REVERTED`: Signed tx reverted on chain.

### Go structs

The event structs can be imported from:

* chain events: https://github.com/cosmo-local-credit/eth-tracker/pkg/event
* custodial events: https://github.com/cosmo-local-credit/eth-custodial/pkg/event
