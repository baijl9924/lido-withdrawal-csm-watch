# lido-withdrawal-csm-watch

Public, dual-RPC Ethereum Mainnet monitor for Lido's withdrawal queue, Turbo/Bunker mode, stETH instant buffer coverage, and Community Staking Modules (CSM `0x01` and `0x02`).

- Live dashboard: https://baijl9924.github.io/lido-withdrawal-csm-watch/
- Machine-readable JSON feed: https://baijl9924.github.io/lido-withdrawal-csm-watch/feed.json
- Complete history (JSON array, CC0): https://baijl9924.github.io/lido-withdrawal-csm-watch/readings.json
- Complete history (CSV, CC0): https://baijl9924.github.io/lido-withdrawal-csm-watch/readings.csv

## What it monitors

1. `stETH` / `Lido` (`0xae7ab96520DE3A18E5e111B5EaAb095312D7fE84`): `getTotalPooledEther`, `getTotalShares`, `getBufferedEther`, `getCurrentStakeLimit`, `getStakeLimitFullInfo`, `isStakingPaused`, `isStopped`.
2. `WithdrawalQueueERC721` (`0x889edC2eDab5f40e902b864aD4d7AdE8E412F9B1`): `isPaused`, `isBunkerModeActive`, `bunkerModeSinceTimestamp`, `getLastRequestId`, `getLastFinalizedRequestId`, `unfinalizedRequestNumber`, `unfinalizedStETH`, `getLockedEtherAmount`, contract ETH balance.
3. `WithdrawalVault` (`0xB9D7934878B5FB9610B3fE8A5e441e8fad7E293f`) and `ELRewardsVault` (`0x388C818CA8B9251b393131C08a736A67ccB19297`): live ETH balances.
4. `CSM 0x01 CSModule` (`0xdA7dE2ECdDfccC6c3AF10108Db212ACBBf9EA83F`) and `CSM 0x02 CSModule` (`0x792Cd25e4aE3578375031FB55e048E163A804F7B`): node operator counts, `getStakingModuleSummary` (exited, deposited, active, depositable), `getNonce`, `isPaused`, `getTopUpQueue`, and `depositQueuePointers(0..5)`.

## Dual-RPC and precision policy

- Every reading pins all calls on both RPC endpoints (`https://ethereum-rpc.publicnode.com` and `https://eth.drpc.org`) to `min(head_a, head_b) - 2`.
- Every `as_of_utc` timestamp carries its exact `block_number` and `block_timestamp_unix`.
- Raw Wei amounts are stored as exact base-10 integer strings. Formatted ETH values and ratios use integer/Decimal truncation (`ROUND_DOWN`).
- If the two RPCs disagree on any field, `rpc_agreement` is `"divergent"`, `rpc_divergence` is `true`, top-level `metrics` is `null`, and both `rpc_a.metrics` and `rpc_b.metrics` plus `rpc_divergent_fields` are published.
- If only one RPC answers, `rpc_agreement` is `"single_source"` and `rpc_divergence` is `null`.

See [METHODOLOGY.md](METHODOLOGY.md) for alert thresholds, formulas, and caveats.

## Run locally (zero external dependencies)

Requires Python 3.10+.

```bash
python3 -m unittest discover -s tests -v
python3 -m lido_monitor.collector --dry-run
python3 -m lido_monitor.collector --out-dir site
```

To reproduce a specific historical reading from the feed:

```bash
python3 -m lido_monitor.collector --dry-run --block <BLOCK_NUMBER>
```

## Automation

`.github/workflows/monitor.yml` runs hourly (`0 * * * *`), on manual dispatch, and on pushes to `main`. It updates `site/feed.json`, `site/readings.json`, and `site/readings.csv`, commits any change, and deploys `site/` to GitHub Pages.

## Licenses

- Code and scripts: MIT (`LICENSE`).
- Generated datasets under `site/`: CC0 1.0 Universal (`DATA_LICENSE`).
