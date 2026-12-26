# Methodology and Caveats

## Block pinning

Each run queries `eth_blockNumber` on both endpoints and selects:

`pinned_block = min(head_a, head_b) - 2`

Both endpoints evaluate every `eth_call`, `eth_getBalance`, and `eth_getBlockByNumber` request at that exact block number. The raw head blocks and `head_block_delta` are kept in each reading.

## Dual-RPC comparison

All decoded values (exact integer Wei strings, counts, booleans, and block timestamp) are flattened and compared field by field.

- `agree` (`rpc_divergence: false`): both RPCs returned identical values for every field.
- `divergent` (`rpc_divergence: true`): one or more fields differed. Top-level `metrics` is set to `null` (neither RPC is silently picked), both `rpc_a.metrics` and `rpc_b.metrics` remain published, and `rpc_divergent_fields` lists each differing field and its signed integer delta.
- `single_source` (`rpc_divergence: null`): only one endpoint responded. The surviving reading is published and flagged as `ELEVATED`.
- `unavailable` (`rpc_divergence: null`): both endpoints failed at the pinned block. Alert level becomes `RPC_DIVERGENCE`.

## Instant coverage ratio

```text
instant_available_eth_wei =
    stETH.getBufferedEther()
  + eth_getBalance(WithdrawalVault)
  + eth_getBalance(ELRewardsVault)

instant_coverage_ratio = instant_available_eth_wei / WithdrawalQueueERC721.unfinalizedStETH()
```

When `unfinalizedStETH()` is `0`, `instant_coverage_ratio` and `instant_coverage_pct` are `null` with `instant_coverage_state: "empty_queue"`.

Low instant coverage measures execution-layer buffer liquidity relative to pending requests. It does not imply protocol insolvency, because Lido fulfills requests exceeding the instant buffer by exiting consensus-layer validators over days.

## Alert classification

Precedence from highest to lowest:

1. `BUNKER_OR_PAUSED`: `isBunkerModeActive`, `WithdrawalQueue.isPaused`, `stETH.isStakingPaused`, `stETH.isStopped`, `CSM 0x01 isPaused`, or `CSM 0x02 isPaused` is true on any responding RPC.
2. `RPC_DIVERGENCE`: endpoints disagree at the pinned block, or both endpoints failed.
3. `ELEVATED`: single RPC source only, `unfinalizedRequestNumber != (lastRequestId - lastFinalizedRequestId)`, or `unfinalizedStETH >= 100,000 ETH` with instant coverage below `5.00%`.
4. `NORMAL`: dual-RPC agreement with none of the conditions above.

## Contract caveats

- `WithdrawalQueueERC721.bunkerModeSinceTimestamp()` returns `type(uint256).max` when bunker mode is inactive. The raw uint256 is preserved in `bunker_mode_since_raw`, and `bunker_mode_since_utc` is `null` when inactive.
- `CSModule.depositQueuePointers(0..5)` reports queue batch pointers `(head, tail)` rather than individual validator key counts. Because batch entries can contain multiple keys, this monitor reports `pending_queue_batches_total` (`sum(max(0, tail - head))`) without estimating key counts.
- `CSModule.QUEUE_LOWEST_PRIORITY()` reverts on the current mainnet proxies and is excluded; priorities `0` through `5` are queried directly.
- Pure-Python Keccak-256 (0x01 domain byte) is used for ABI selectors so the collector runs with Python's standard library only.
