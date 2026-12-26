"""Dual-RPC collector for Lido Withdrawal Queue, stETH buffer, and CSM."""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

from . import __version__
from .abi import (
    UINT256_MAX,
    WEI_PER_ETH,
    decode_bool,
    decode_hex_quantity,
    decode_uint256,
    decode_words,
    encode_call,
    format_percent_decimal,
    format_ratio_decimal,
    format_wei_to_eth,
)
from .contracts import (
    CHAIN_ID,
    CHAIN_NAME,
    CONTRACTS,
    DEFAULT_RPC_A,
    DEFAULT_RPC_B,
)

SCHEMA_VERSION = "1.0.0"
DEFAULT_MAX_HISTORY = 2160  # 90 days of hourly readings
DEFAULT_BLOCK_LAG = 2
CSM_QUEUE_PRIORITIES = (0, 1, 2, 3, 4, 5)
LARGE_QUEUE_STETH_THRESHOLD_WEI = 100_000 * WEI_PER_ETH
LOW_INSTANT_COVERAGE_BPS = 500  # 5.00%


CSV_COLUMNS = (
    "as_of_utc",
    "block_number",
    "block_timestamp_unix",
    "rpc_agreement",
    "rpc_divergence",
    "head_block_delta",
    "alert_level",
    "alert_reasons",
    "total_pooled_ether_wei",
    "total_pooled_ether_eth",
    "total_shares_wei",
    "share_rate_wei_per_share",
    "buffered_ether_wei",
    "buffered_ether_eth",
    "withdrawal_vault_balance_wei",
    "withdrawal_vault_balance_eth",
    "el_rewards_vault_balance_wei",
    "el_rewards_vault_balance_eth",
    "instant_available_eth_wei",
    "instant_available_eth",
    "unfinalized_steth_wei",
    "unfinalized_steth_eth",
    "unfinalized_request_count",
    "last_request_id",
    "last_finalized_request_id",
    "instant_coverage_ratio",
    "instant_coverage_pct",
    "instant_coverage_state",
    "shortfall_eth_wei",
    "shortfall_eth",
    "locked_ether_in_queue_wei",
    "wq_eth_balance_wei",
    "wq_unallocated_eth_wei",
    "is_bunker_mode_active",
    "bunker_mode_since_utc",
    "is_withdrawal_queue_paused",
    "is_staking_paused",
    "is_staking_stopped",
    "is_staking_limit_set",
    "current_stake_limit_wei",
    "max_stake_limit_wei",
    "csm_0x01_node_operators",
    "csm_0x01_deposited_validators",
    "csm_0x01_exited_validators",
    "csm_0x01_active_validators",
    "csm_0x01_depositable_validators",
    "csm_0x01_nonce",
    "csm_0x01_is_paused",
    "csm_0x01_topup_queue_enabled",
    "csm_0x01_topup_queue_length",
    "csm_0x01_pending_queue_batches",
    "csm_0x02_node_operators",
    "csm_0x02_deposited_validators",
    "csm_0x02_exited_validators",
    "csm_0x02_active_validators",
    "csm_0x02_depositable_validators",
    "csm_0x02_nonce",
    "csm_0x02_is_paused",
    "csm_0x02_topup_queue_enabled",
    "csm_0x02_topup_queue_length",
    "csm_0x02_pending_queue_batches",
)


class RpcError(RuntimeError):
    """Raised when a JSON-RPC endpoint returns an invalid or error response."""


class JsonRpcClient:
    """Minimal stdlib JSON-RPC client supporting configurable batch sizes."""

    def __init__(
        self,
        endpoint_id: str,
        name: str,
        url: str,
        batch_size: int = 1,
        timeout_seconds: float = 20.0,
        retries: int = 2,
    ) -> None:
        self.endpoint_id = endpoint_id
        self.name = name
        self.url = url
        self.batch_size = max(1, batch_size)
        self.timeout_seconds = timeout_seconds
        self.retries = max(1, retries)

    def _post(self, payload: Any) -> Any:
        body = json.dumps(payload).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "User-Agent": f"lido-withdrawal-csm-watch/{__version__}",
        }
        last_err: Optional[Exception] = None
        for attempt in range(self.retries):
            req = urllib.request.Request(self.url, data=body, headers=headers, method="POST")
            try:
                with urllib.request.urlopen(req, timeout=self.timeout_seconds) as resp:
                    raw = resp.read().decode("utf-8")
                return json.loads(raw)
            except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as exc:
                last_err = exc
                if attempt + 1 < self.retries:
                    time.sleep(0.5 * (attempt + 1))
        raise RpcError(f"{self.endpoint_id} request failed: {last_err}")

    def call_single(self, method: str, params: List[Any]) -> Any:
        response = self._post({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        if not isinstance(response, dict):
            raise RpcError(f"{self.endpoint_id} returned non-object response")
        if "error" in response and response["error"] is not None:
            raise RpcError(f"{self.endpoint_id} RPC error on {method}: {response['error']}")
        if "result" not in response:
            raise RpcError(f"{self.endpoint_id} missing result on {method}")
        return response["result"]

    def call_batch(self, calls: List[Tuple[str, List[Any]]]) -> List[Any]:
        if not calls:
            return []
        results: List[Any] = [None] * len(calls)
        for start in range(0, len(calls), self.batch_size):
            chunk = calls[start : start + self.batch_size]
            if len(chunk) == 1:
                method, params = chunk[0]
                results[start] = self.call_single(method, params)
                continue
            payload = [
                {"jsonrpc": "2.0", "id": start + idx + 1, "method": method, "params": params}
                for idx, (method, params) in enumerate(chunk)
            ]
            response = self._post(payload)
            if not isinstance(response, list):
                raise RpcError(f"{self.endpoint_id} returned non-list batch response")
            by_id: Dict[int, Dict[str, Any]] = {}
            for item in response:
                if isinstance(item, dict) and isinstance(item.get("id"), int):
                    by_id[item["id"]] = item
            for idx in range(len(chunk)):
                req_id = start + idx + 1
                item = by_id.get(req_id)
                if item is None:
                    raise RpcError(f"{self.endpoint_id} missing batch response id {req_id}")
                if "error" in item and item["error"] is not None:
                    raise RpcError(
                        f"{self.endpoint_id} RPC error on {chunk[idx][0]}: {item['error']}"
                    )
                if "result" not in item:
                    raise RpcError(f"{self.endpoint_id} missing result for id {req_id}")
                results[start + idx] = item["result"]
        return results


def build_snapshot_calls(block_hex: str) -> List[Tuple[str, str, List[Any]]]:
    """Return ordered (field_key, rpc_method, rpc_params) calls for one block snapshot."""
    steth = CONTRACTS["steth"]["address"]
    wq = CONTRACTS["withdrawal_queue"]["address"]
    wv = CONTRACTS["withdrawal_vault"]["address"]
    elv = CONTRACTS["el_rewards_vault"]["address"]

    calls: List[Tuple[str, str, List[Any]]] = [
        ("block_header", "eth_getBlockByNumber", [block_hex, False]),
        ("steth_total_pooled_ether", "eth_call", [{"to": steth, "data": encode_call("getTotalPooledEther()")}, block_hex]),
        ("steth_total_shares", "eth_call", [{"to": steth, "data": encode_call("getTotalShares()")}, block_hex]),
        ("steth_buffered_ether", "eth_call", [{"to": steth, "data": encode_call("getBufferedEther()")}, block_hex]),
        ("steth_current_stake_limit", "eth_call", [{"to": steth, "data": encode_call("getCurrentStakeLimit()")}, block_hex]),
        ("steth_stake_limit_full_info", "eth_call", [{"to": steth, "data": encode_call("getStakeLimitFullInfo()")}, block_hex]),
        ("steth_is_staking_paused", "eth_call", [{"to": steth, "data": encode_call("isStakingPaused()")}, block_hex]),
        ("steth_is_stopped", "eth_call", [{"to": steth, "data": encode_call("isStopped()")}, block_hex]),
        ("wq_is_paused", "eth_call", [{"to": wq, "data": encode_call("isPaused()")}, block_hex]),
        ("wq_is_bunker_mode_active", "eth_call", [{"to": wq, "data": encode_call("isBunkerModeActive()")}, block_hex]),
        ("wq_bunker_mode_since_raw", "eth_call", [{"to": wq, "data": encode_call("bunkerModeSinceTimestamp()")}, block_hex]),
        ("wq_last_request_id", "eth_call", [{"to": wq, "data": encode_call("getLastRequestId()")}, block_hex]),
        ("wq_last_finalized_request_id", "eth_call", [{"to": wq, "data": encode_call("getLastFinalizedRequestId()")}, block_hex]),
        ("wq_unfinalized_request_number", "eth_call", [{"to": wq, "data": encode_call("unfinalizedRequestNumber()")}, block_hex]),
        ("wq_unfinalized_steth", "eth_call", [{"to": wq, "data": encode_call("unfinalizedStETH()")}, block_hex]),
        ("wq_locked_ether", "eth_call", [{"to": wq, "data": encode_call("getLockedEtherAmount()")}, block_hex]),
        ("wq_eth_balance", "eth_getBalance", [wq, block_hex]),
        ("withdrawal_vault_balance", "eth_getBalance", [wv, block_hex]),
        ("el_rewards_vault_balance", "eth_getBalance", [elv, block_hex]),
    ]

    for key in ("csm_0x01", "csm_0x02"):
        addr = CONTRACTS[key]["address"]
        calls.extend([
            (f"{key}_node_operators_count", "eth_call", [{"to": addr, "data": encode_call("getNodeOperatorsCount()")}, block_hex]),
            (f"{key}_staking_module_summary", "eth_call", [{"to": addr, "data": encode_call("getStakingModuleSummary()")}, block_hex]),
            (f"{key}_nonce", "eth_call", [{"to": addr, "data": encode_call("getNonce()")}, block_hex]),
            (f"{key}_is_paused", "eth_call", [{"to": addr, "data": encode_call("isPaused()")}, block_hex]),
            (f"{key}_topup_queue", "eth_call", [{"to": addr, "data": encode_call("getTopUpQueue()")}, block_hex]),
        ])
        for priority in CSM_QUEUE_PRIORITIES:
            calls.append(
                (
                    f"{key}_queue_p{priority}",
                    "eth_call",
                    [{"to": addr, "data": encode_call("depositQueuePointers(uint256)", priority)}, block_hex],
                )
            )
    return calls


def unix_to_iso_utc(ts: int) -> str:
    return dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_snapshot_results(keys: List[str], values: List[Any]) -> Tuple[int, Dict[str, Any]]:
    """Decode raw JSON-RPC call responses into exact string/int/bool snapshot fields."""
    by_key = dict(zip(keys, values))
    header = by_key["block_header"]
    if not isinstance(header, dict) or "timestamp" not in header:
        raise RpcError("missing block header timestamp")
    block_timestamp = decode_hex_quantity(header["timestamp"])

    total_pooled_ether = decode_uint256(by_key["steth_total_pooled_ether"])
    total_shares = decode_uint256(by_key["steth_total_shares"])
    buffered_ether = decode_uint256(by_key["steth_buffered_ether"])
    current_stake_limit = decode_uint256(by_key["steth_current_stake_limit"])
    stake_limit_info = decode_words(by_key["steth_stake_limit_full_info"], expected_min_words=7)
    is_staking_paused = decode_bool(by_key["steth_is_staking_paused"])
    is_staking_stopped = decode_bool(by_key["steth_is_stopped"])

    wq_is_paused = decode_bool(by_key["wq_is_paused"])
    wq_is_bunker = decode_bool(by_key["wq_is_bunker_mode_active"])
    bunker_since_raw = decode_uint256(by_key["wq_bunker_mode_since_raw"])
    last_request_id = decode_uint256(by_key["wq_last_request_id"])
    last_finalized_id = decode_uint256(by_key["wq_last_finalized_request_id"])
    unfinalized_req_num = decode_uint256(by_key["wq_unfinalized_request_number"])
    unfinalized_steth = decode_uint256(by_key["wq_unfinalized_steth"])
    wq_locked_ether = decode_uint256(by_key["wq_locked_ether"])
    wq_eth_balance = decode_hex_quantity(by_key["wq_eth_balance"])
    wv_balance = decode_hex_quantity(by_key["withdrawal_vault_balance"])
    elv_balance = decode_hex_quantity(by_key["el_rewards_vault_balance"])

    if stake_limit_info[0] not in (0, 1) or stake_limit_info[1] not in (0, 1):
        raise RpcError("invalid boolean in getStakeLimitFullInfo()")

    bunker_since_utc: Optional[str] = None
    if wq_is_bunker and bunker_since_raw != UINT256_MAX:
        bunker_since_utc = unix_to_iso_utc(bunker_since_raw)

    raw_fields: Dict[str, Any] = {
        "total_pooled_ether_wei": str(total_pooled_ether),
        "total_shares_wei": str(total_shares),
        "buffered_ether_wei": str(buffered_ether),
        "current_stake_limit_wei": str(current_stake_limit),
        "is_staking_paused": is_staking_paused,
        "is_staking_limit_set": stake_limit_info[1] == 1,
        "max_stake_limit_wei": str(stake_limit_info[3]),
        "max_stake_limit_growth_blocks": stake_limit_info[4],
        "is_staking_stopped": is_staking_stopped,
        "is_withdrawal_queue_paused": wq_is_paused,
        "is_bunker_mode_active": wq_is_bunker,
        "bunker_mode_since_raw": str(bunker_since_raw),
        "bunker_mode_since_utc": bunker_since_utc,
        "last_request_id": last_request_id,
        "last_finalized_request_id": last_finalized_id,
        "unfinalized_request_number": unfinalized_req_num,
        "unfinalized_steth_wei": str(unfinalized_steth),
        "locked_ether_in_queue_wei": str(wq_locked_ether),
        "wq_eth_balance_wei": str(wq_eth_balance),
        "withdrawal_vault_balance_wei": str(wv_balance),
        "el_rewards_vault_balance_wei": str(elv_balance),
    }

    for key in ("csm_0x01", "csm_0x02"):
        no_count = decode_uint256(by_key[f"{key}_node_operators_count"])
        summary = decode_words(by_key[f"{key}_staking_module_summary"], expected_min_words=3)
        nonce = decode_uint256(by_key[f"{key}_nonce"])
        paused = decode_bool(by_key[f"{key}_is_paused"])
        topup = decode_words(by_key[f"{key}_topup_queue"], expected_min_words=4)
        if topup[0] not in (0, 1):
            raise RpcError(f"invalid boolean in {key}.getTopUpQueue()")

        queue_priorities: Dict[str, Dict[str, int]] = {}
        pending_batches_total = 0
        for priority in CSM_QUEUE_PRIORITIES:
            head, tail = decode_words(by_key[f"{key}_queue_p{priority}"], expected_min_words=2)[:2]
            pending = max(0, tail - head)
            queue_priorities[str(priority)] = {
                "head": head,
                "tail": tail,
                "pending_batches": pending,
            }
            pending_batches_total += pending

        exited, deposited, depositable = summary[0], summary[1], summary[2]
        raw_fields[key] = {
            "node_operators_count": no_count,
            "total_exited_validators": exited,
            "total_deposited_validators": deposited,
            "active_validators": max(0, deposited - exited),
            "depositable_validators_count": depositable,
            "nonce": nonce,
            "is_paused": paused,
            "topup_queue": {
                "enabled": topup[0] == 1,
                "limit": topup[1],
                "length": topup[2],
                "head": topup[3],
            },
            "deposit_queue_priorities": queue_priorities,
            "pending_queue_batches_total": pending_batches_total,
        }

    return block_timestamp, raw_fields


def compute_derived_metrics(raw: Dict[str, Any]) -> Dict[str, Any]:
    """Compute exact integer-backed derived metrics from decoded snapshot fields."""
    total_pooled_ether = int(raw["total_pooled_ether_wei"])
    total_shares = int(raw["total_shares_wei"])
    buffered_ether = int(raw["buffered_ether_wei"])
    wv_balance = int(raw["withdrawal_vault_balance_wei"])
    elv_balance = int(raw["el_rewards_vault_balance_wei"])
    unfinalized_steth = int(raw["unfinalized_steth_wei"])
    wq_locked = int(raw["locked_ether_in_queue_wei"])
    wq_balance = int(raw["wq_eth_balance_wei"])

    instant_available = buffered_ether + wv_balance + elv_balance
    shortfall = max(0, unfinalized_steth - instant_available)
    wq_unallocated = wq_balance - wq_locked
    share_rate = (total_pooled_ether * WEI_PER_ETH) // total_shares if total_shares > 0 else None
    req_id_delta = raw["last_request_id"] - raw["last_finalized_request_id"]

    if unfinalized_steth == 0:
        coverage_ratio: Optional[str] = None
        coverage_pct: Optional[str] = None
        coverage_state = "empty_queue"
    else:
        coverage_ratio = format_ratio_decimal(instant_available, unfinalized_steth, decimals=6)
        coverage_pct = format_percent_decimal(instant_available, unfinalized_steth, decimals=4)
        coverage_state = "covered" if instant_available >= unfinalized_steth else "partial_buffer"

    return {
        **raw,
        "total_pooled_ether_eth": format_wei_to_eth(total_pooled_ether, 6),
        "buffered_ether_eth": format_wei_to_eth(buffered_ether, 6),
        "withdrawal_vault_balance_eth": format_wei_to_eth(wv_balance, 6),
        "el_rewards_vault_balance_eth": format_wei_to_eth(elv_balance, 6),
        "current_stake_limit_eth": format_wei_to_eth(int(raw["current_stake_limit_wei"]), 6),
        "max_stake_limit_eth": format_wei_to_eth(int(raw["max_stake_limit_wei"]), 6),
        "instant_available_eth_wei": str(instant_available),
        "instant_available_eth": format_wei_to_eth(instant_available, 6),
        "unfinalized_steth_eth": format_wei_to_eth(unfinalized_steth, 6),
        "shortfall_eth_wei": str(shortfall),
        "shortfall_eth": format_wei_to_eth(shortfall, 6),
        "locked_ether_in_queue_eth": format_wei_to_eth(wq_locked, 6),
        "wq_eth_balance_eth": format_wei_to_eth(wq_balance, 6),
        "wq_unallocated_eth_wei": str(wq_unallocated),
        "wq_unallocated_eth": format_wei_to_eth(wq_unallocated, 6),
        "share_rate_wei_per_share": str(share_rate) if share_rate is not None else None,
        "share_rate_eth": format_wei_to_eth(share_rate, 6) if share_rate is not None else None,
        "request_id_delta": req_id_delta,
        "request_count_consistent": req_id_delta == raw["unfinalized_request_number"],
        "instant_coverage_ratio": coverage_ratio,
        "instant_coverage_pct": coverage_pct,
        "instant_coverage_state": coverage_state,
    }


def flatten_for_comparison(obj: Any, prefix: str = "") -> Dict[str, Any]:
    """Flatten nested raw reading dicts into dot-path keys for exact comparison."""
    out: Dict[str, Any] = {}
    if isinstance(obj, dict):
        for key in sorted(obj.keys()):
            child_prefix = f"{prefix}.{key}" if prefix else key
            out.update(flatten_for_comparison(obj[key], child_prefix))
    else:
        out[prefix] = obj
    return out


def _numeric_delta(val_a: Any, val_b: Any) -> Optional[str]:
    try:
        if isinstance(val_a, bool) or isinstance(val_b, bool):
            return None
        if isinstance(val_a, int) and isinstance(val_b, int):
            return str(val_a - val_b)
        if isinstance(val_a, str) and isinstance(val_b, str):
            if val_a.lstrip("-").isdigit() and val_b.lstrip("-").isdigit():
                return str(int(val_a) - int(val_b))
    except ValueError:
        return None
    return None


def compare_rpc_snapshots(
    raw_a: Optional[Dict[str, Any]],
    raw_b: Optional[Dict[str, Any]],
) -> Tuple[str, Optional[bool], List[Dict[str, Any]]]:
    """Compare exact raw snapshot fields from two RPC endpoints.

    Returns (rpc_agreement, rpc_divergence, divergent_fields).
    """
    if raw_a is None and raw_b is None:
        return "unavailable", None, []
    if raw_a is None or raw_b is None:
        return "single_source", None, []

    flat_a = flatten_for_comparison(raw_a)
    flat_b = flatten_for_comparison(raw_b)
    all_keys = sorted(set(flat_a.keys()) | set(flat_b.keys()))
    divergences: List[Dict[str, Any]] = []
    for key in all_keys:
        val_a = flat_a.get(key)
        val_b = flat_b.get(key)
        if val_a != val_b:
            divergences.append(
                {
                    "field": key,
                    "rpc_a": val_a,
                    "rpc_b": val_b,
                    "delta_a_minus_b": _numeric_delta(val_a, val_b),
                }
            )
    if divergences:
        return "divergent", True, divergences
    return "agree", False, []


def classify_alert(
    metrics: Optional[Dict[str, Any]],
    rpc_agreement: str,
    metrics_a: Optional[Dict[str, Any]] = None,
    metrics_b: Optional[Dict[str, Any]] = None,
) -> Tuple[str, List[str]]:
    """Classify reading into NORMAL, ELEVATED, RPC_DIVERGENCE, or BUNKER_OR_PAUSED."""
    reasons: List[str] = []
    candidates = [m for m in (metrics, metrics_a, metrics_b) if m is not None]

    # Critical protocol states take top priority even during RPC disagreement
    critical_found = False
    if any(m["is_bunker_mode_active"] for m in candidates):
        reasons.append("bunker_mode_active")
        critical_found = True
    if any(m["is_withdrawal_queue_paused"] for m in candidates):
        reasons.append("withdrawal_queue_paused")
        critical_found = True
    if any(m["is_staking_paused"] for m in candidates):
        reasons.append("staking_paused")
        critical_found = True
    if any(m["is_staking_stopped"] for m in candidates):
        reasons.append("staking_stopped")
        critical_found = True
    if any(m["csm_0x01"]["is_paused"] for m in candidates):
        reasons.append("csm_0x01_paused")
        critical_found = True
    if any(m["csm_0x02"]["is_paused"] for m in candidates):
        reasons.append("csm_0x02_paused")
        critical_found = True

    if rpc_agreement == "unavailable":
        reasons.append("all_rpcs_unavailable")
    elif rpc_agreement == "divergent":
        reasons.append("rpc_value_divergence")
    elif rpc_agreement == "single_source":
        reasons.append("single_rpc_source")

    if metrics is not None:
        unfinalized = int(metrics["unfinalized_steth_wei"])
        instant_avail = int(metrics["instant_available_eth_wei"])
        if unfinalized >= LARGE_QUEUE_STETH_THRESHOLD_WEI:
            if instant_avail * 10_000 < unfinalized * LOW_INSTANT_COVERAGE_BPS:
                reasons.append("large_unfinalized_queue_low_instant_buffer")
        if not metrics["request_count_consistent"]:
            reasons.append("unfinalized_request_count_mismatch")

    if critical_found:
        return "BUNKER_OR_PAUSED", reasons
    if rpc_agreement in ("divergent", "unavailable"):
        return "RPC_DIVERGENCE", reasons
    if reasons:
        return "ELEVATED", reasons
    return "NORMAL", []


def _fetch_one_rpc(
    client: JsonRpcClient,
    block_hex: str,
) -> Dict[str, Any]:
    start = time.monotonic()
    calls = build_snapshot_calls(block_hex)
    keys = [item[0] for item in calls]
    rpc_requests = [(item[1], item[2]) for item in calls]
    try:
        responses = client.call_batch(rpc_requests)
        block_timestamp, raw = parse_snapshot_results(keys, responses)
        latency_ms = int((time.monotonic() - start) * 1000)
        return {
            "id": client.endpoint_id,
            "name": client.name,
            "url": client.url,
            "ok": True,
            "error": None,
            "latency_ms": latency_ms,
            "block_timestamp_unix": block_timestamp,
            "raw": raw,
            "metrics": compute_derived_metrics(raw),
        }
    except Exception as exc:  # noqa: BLE001 - capture per-RPC failures explicitly
        latency_ms = int((time.monotonic() - start) * 1000)
        return {
            "id": client.endpoint_id,
            "name": client.name,
            "url": client.url,
            "ok": False,
            "error": str(exc),
            "latency_ms": latency_ms,
            "block_timestamp_unix": None,
            "raw": None,
            "metrics": None,
        }


def collect_reading(
    rpc_a: JsonRpcClient,
    rpc_b: JsonRpcClient,
    pinned_block: Optional[int] = None,
    block_lag: int = DEFAULT_BLOCK_LAG,
    now_fn: Optional[Callable[[], dt.datetime]] = None,
) -> Dict[str, Any]:
    """Collect one dual-RPC reading pinned to the same Ethereum Mainnet block."""
    now_utc = (now_fn() if now_fn else dt.datetime.now(tz=dt.timezone.utc)).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )

    head_a: Optional[int] = None
    head_b: Optional[int] = None
    head_err_a: Optional[str] = None
    head_err_b: Optional[str] = None

    if pinned_block is None:
        try:
            head_a = decode_hex_quantity(rpc_a.call_single("eth_blockNumber", []))
        except Exception as exc:  # noqa: BLE001
            head_err_a = str(exc)
        try:
            head_b = decode_hex_quantity(rpc_b.call_single("eth_blockNumber", []))
        except Exception as exc:  # noqa: BLE001
            head_err_b = str(exc)

        available_heads = [h for h in (head_a, head_b) if h is not None]
        if not available_heads:
            raise RpcError(
                f"unable to fetch head block from either RPC: a={head_err_a}; b={head_err_b}"
            )
        target_block = max(0, min(available_heads) - max(0, block_lag))
    else:
        target_block = pinned_block

    block_hex = hex(target_block)
    head_block_delta = abs(head_a - head_b) if (head_a is not None and head_b is not None) else None

    snap_a = _fetch_one_rpc(rpc_a, block_hex)
    snap_b = _fetch_one_rpc(rpc_b, block_hex)
    snap_a["head_block_number"] = head_a
    snap_b["head_block_number"] = head_b
    if head_err_a and not snap_a["error"]:
        snap_a["head_error"] = head_err_a
    if head_err_b and not snap_b["error"]:
        snap_b["head_error"] = head_err_b

    # Include block timestamp divergence check in RPC comparison
    raw_a_cmp = (
        {**snap_a["raw"], "_block_timestamp_unix": snap_a["block_timestamp_unix"]}
        if snap_a["ok"]
        else None
    )
    raw_b_cmp = (
        {**snap_b["raw"], "_block_timestamp_unix": snap_b["block_timestamp_unix"]}
        if snap_b["ok"]
        else None
    )
    rpc_agreement, rpc_divergence, divergent_fields = compare_rpc_snapshots(raw_a_cmp, raw_b_cmp)

    # Never silently pick one RPC when they disagree
    consensus_metrics: Optional[Dict[str, Any]]
    block_ts: Optional[int]
    if rpc_agreement == "agree":
        consensus_metrics = snap_a["metrics"]
        block_ts = snap_a["block_timestamp_unix"]
    elif rpc_agreement == "single_source":
        survivor = snap_a if snap_a["ok"] else snap_b
        consensus_metrics = survivor["metrics"]
        block_ts = survivor["block_timestamp_unix"]
    else:
        consensus_metrics = None
        block_ts = (
            snap_a["block_timestamp_unix"]
            if snap_a["ok"] and snap_b["ok"] and snap_a["block_timestamp_unix"] == snap_b["block_timestamp_unix"]
            else None
        )

    alert_level, alert_reasons = classify_alert(
        consensus_metrics,
        rpc_agreement,
        metrics_a=snap_a["metrics"],
        metrics_b=snap_b["metrics"],
    )

    as_of_utc = unix_to_iso_utc(block_ts) if block_ts is not None else now_utc

    def _strip_raw(snap: Dict[str, Any]) -> Dict[str, Any]:
        return {k: v for k, v in snap.items() if k != "raw"}

    return {
        "as_of_utc": as_of_utc,
        "collected_at_utc": now_utc,
        "block_number": target_block,
        "block_hex": block_hex,
        "block_timestamp_unix": block_ts,
        "head_block_delta": head_block_delta,
        "rpc_agreement": rpc_agreement,
        "rpc_divergence": rpc_divergence,
        "rpc_divergent_fields": divergent_fields,
        "alert_level": alert_level,
        "alert_reasons": alert_reasons,
        "metrics": consensus_metrics,
        "rpc_a": _strip_raw(snap_a),
        "rpc_b": _strip_raw(snap_b),
    }


def reading_to_csv_row(reading: Dict[str, Any]) -> Dict[str, Any]:
    """Flatten a reading into a CSV row. Divergent fields remain blank rather than picked."""
    m = reading.get("metrics") or {}
    c1 = m.get("csm_0x01") or {}
    c2 = m.get("csm_0x02") or {}
    c1_topup = c1.get("topup_queue") or {}
    c2_topup = c2.get("topup_queue") or {}
    reasons = reading.get("alert_reasons") or []

    return {
        "as_of_utc": reading.get("as_of_utc"),
        "block_number": reading.get("block_number"),
        "block_timestamp_unix": reading.get("block_timestamp_unix"),
        "rpc_agreement": reading.get("rpc_agreement"),
        "rpc_divergence": reading.get("rpc_divergence"),
        "head_block_delta": reading.get("head_block_delta"),
        "alert_level": reading.get("alert_level"),
        "alert_reasons": "|".join(reasons),
        "total_pooled_ether_wei": m.get("total_pooled_ether_wei"),
        "total_pooled_ether_eth": m.get("total_pooled_ether_eth"),
        "total_shares_wei": m.get("total_shares_wei"),
        "share_rate_wei_per_share": m.get("share_rate_wei_per_share"),
        "buffered_ether_wei": m.get("buffered_ether_wei"),
        "buffered_ether_eth": m.get("buffered_ether_eth"),
        "withdrawal_vault_balance_wei": m.get("withdrawal_vault_balance_wei"),
        "withdrawal_vault_balance_eth": m.get("withdrawal_vault_balance_eth"),
        "el_rewards_vault_balance_wei": m.get("el_rewards_vault_balance_wei"),
        "el_rewards_vault_balance_eth": m.get("el_rewards_vault_balance_eth"),
        "instant_available_eth_wei": m.get("instant_available_eth_wei"),
        "instant_available_eth": m.get("instant_available_eth"),
        "unfinalized_steth_wei": m.get("unfinalized_steth_wei"),
        "unfinalized_steth_eth": m.get("unfinalized_steth_eth"),
        "unfinalized_request_count": m.get("unfinalized_request_number"),
        "last_request_id": m.get("last_request_id"),
        "last_finalized_request_id": m.get("last_finalized_request_id"),
        "instant_coverage_ratio": m.get("instant_coverage_ratio"),
        "instant_coverage_pct": m.get("instant_coverage_pct"),
        "instant_coverage_state": m.get("instant_coverage_state"),
        "shortfall_eth_wei": m.get("shortfall_eth_wei"),
        "shortfall_eth": m.get("shortfall_eth"),
        "locked_ether_in_queue_wei": m.get("locked_ether_in_queue_wei"),
        "wq_eth_balance_wei": m.get("wq_eth_balance_wei"),
        "wq_unallocated_eth_wei": m.get("wq_unallocated_eth_wei"),
        "is_bunker_mode_active": m.get("is_bunker_mode_active"),
        "bunker_mode_since_utc": m.get("bunker_mode_since_utc"),
        "is_withdrawal_queue_paused": m.get("is_withdrawal_queue_paused"),
        "is_staking_paused": m.get("is_staking_paused"),
        "is_staking_stopped": m.get("is_staking_stopped"),
        "is_staking_limit_set": m.get("is_staking_limit_set"),
        "current_stake_limit_wei": m.get("current_stake_limit_wei"),
        "max_stake_limit_wei": m.get("max_stake_limit_wei"),
        "csm_0x01_node_operators": c1.get("node_operators_count"),
        "csm_0x01_deposited_validators": c1.get("total_deposited_validators"),
        "csm_0x01_exited_validators": c1.get("total_exited_validators"),
        "csm_0x01_active_validators": c1.get("active_validators"),
        "csm_0x01_depositable_validators": c1.get("depositable_validators_count"),
        "csm_0x01_nonce": c1.get("nonce"),
        "csm_0x01_is_paused": c1.get("is_paused"),
        "csm_0x01_topup_queue_enabled": c1_topup.get("enabled"),
        "csm_0x01_topup_queue_length": c1_topup.get("length"),
        "csm_0x01_pending_queue_batches": c1.get("pending_queue_batches_total"),
        "csm_0x02_node_operators": c2.get("node_operators_count"),
        "csm_0x02_deposited_validators": c2.get("total_deposited_validators"),
        "csm_0x02_exited_validators": c2.get("total_exited_validators"),
        "csm_0x02_active_validators": c2.get("active_validators"),
        "csm_0x02_depositable_validators": c2.get("depositable_validators_count"),
        "csm_0x02_nonce": c2.get("nonce"),
        "csm_0x02_is_paused": c2.get("is_paused"),
        "csm_0x02_topup_queue_enabled": c2_topup.get("enabled"),
        "csm_0x02_topup_queue_length": c2_topup.get("length"),
        "csm_0x02_pending_queue_batches": c2.get("pending_queue_batches_total"),
    }


def build_methodology() -> Dict[str, Any]:
    return {
        "block_pinning": (
            f"Each run reads eth_blockNumber from both RPCs and pins all calls to "
            f"min(head_a, head_b) - {DEFAULT_BLOCK_LAG} so both providers evaluate identical state."
        ),
        "dual_rpc_policy": (
            "All decoded fields and block timestamps are compared exactly as integers, strings, "
            "or booleans. If RPCs disagree, rpc_agreement is 'divergent', rpc_divergence is true, "
            "top-level metrics is null, and both rpc_a.metrics and rpc_b.metrics plus "
            "rpc_divergent_fields are published. If only one RPC responds, rpc_agreement is "
            "'single_source' and rpc_divergence is null."
        ),
        "instant_coverage_formula": (
            "(steth.getBufferedEther() + eth_balance(WithdrawalVault) + eth_balance(ELRewardsVault)) "
            "/ WithdrawalQueueERC721.unfinalizedStETH()"
        ),
        "integer_precision": (
            "Raw Wei fields are serialized as exact base-10 integer strings. Formatted ETH strings "
            "and coverage ratios are truncated (ROUND_DOWN) via exact integer/Decimal arithmetic."
        ),
        "alert_thresholds": {
            "BUNKER_OR_PAUSED": (
                "isBunkerModeActive, WithdrawalQueue.isPaused, stETH.isStakingPaused, "
                "stETH.isStopped, or either CSModule.isPaused is true."
            ),
            "RPC_DIVERGENCE": "Two RPC endpoints disagree at the pinned block, or both failed.",
            "ELEVATED": (
                "Single RPC source only, request count mismatch, or unfinalized stETH >= "
                "100,000 ETH with instant coverage ratio < 5.00%."
            ),
            "NORMAL": "Dual-RPC agreement with no pause, bunker, or elevated backlog conditions.",
        },
        "caveats": [
            (
                "Low instant coverage ratio does not imply insolvency. Lido fulfills withdrawal "
                "queues exceeding instant execution-layer ETH by exiting consensus-layer validators "
                "over days, so instant coverage measures buffer liquidity rather than total backing."
            ),
            (
                "WithdrawalQueue.bunkerModeSinceTimestamp() returns uint256 max when bunker mode "
                "is inactive; bunker_mode_since_utc is published as null in that state."
            ),
            (
                "CSModule depositQueuePointers(0..5) reports batch pointer deltas (tail - head), "
                "not individual validator key counts. Batch sizes vary per entry, so this monitor "
                "reports pending queue batches rather than estimating key counts."
            ),
            (
                "CSModule.QUEUE_LOWEST_PRIORITY() reverts on the current mainnet proxies and is "
                "not queried; priorities 0 through 5 are read directly."
            ),
        ],
    }


def load_existing_history(feed_path: Path) -> List[Dict[str, Any]]:
    if not feed_path.exists():
        return []
    try:
        existing = json.loads(feed_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    history = existing.get("history")
    return history if isinstance(history, list) else []


def compact_history_entry(reading: Dict[str, Any]) -> Dict[str, Any]:
    """Keep full per-RPC metrics on non-agreeing rows; trim duplicate metrics when RPCs agree."""
    if reading.get("rpc_agreement") != "agree":
        return reading
    compact = {k: v for k, v in reading.items() if k not in ("rpc_a", "rpc_b")}
    for slot in ("rpc_a", "rpc_b"):
        snap = reading.get(slot)
        if isinstance(snap, dict):
            compact[slot] = {k: v for k, v in snap.items() if k != "metrics"}
    return compact


def update_history(
    existing: List[Dict[str, Any]],
    new_reading: Dict[str, Any],
    max_history: int = DEFAULT_MAX_HISTORY,
) -> List[Dict[str, Any]]:
    """Append reading chronologically, replacing duplicate block_number entries."""
    block_num = new_reading.get("block_number")
    filtered = [row for row in existing if row.get("block_number") != block_num]
    filtered.append(compact_history_entry(new_reading))
    filtered.sort(key=lambda r: (r.get("block_number") or 0, r.get("as_of_utc") or ""))
    if max_history > 0 and len(filtered) > max_history:
        return filtered[-max_history:]
    return filtered


def build_feed(
    latest: Dict[str, Any],
    history: List[Dict[str, Any]],
    rpc_a: JsonRpcClient,
    rpc_b: JsonRpcClient,
) -> Dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "name": "lido-withdrawal-csm-watch",
        "title": "Lido Withdrawal Queue, Turbo/Bunker Mode, stETH Buffer & CSM Monitor",
        "chain_id": CHAIN_ID,
        "chain": CHAIN_NAME,
        "generated_at_utc": latest["collected_at_utc"],
        "license": {
            "code": "MIT",
            "data": "CC0-1.0",
        },
        "source_repository": "https://github.com/baijl9924/lido-withdrawal-csm-watch",
        "contracts": CONTRACTS,
        "rpc_endpoints": {
            "rpc_a": {"id": rpc_a.endpoint_id, "name": rpc_a.name, "url": rpc_a.url},
            "rpc_b": {"id": rpc_b.endpoint_id, "name": rpc_b.name, "url": rpc_b.url},
        },
        "methodology": build_methodology(),
        "history_order": "chronological_asc",
        "history_count": len(history),
        "latest": latest,
        "history": history,
    }


def write_outputs(out_dir: Path, feed: Dict[str, Any]) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    feed_path = out_dir / "feed.json"
    readings_json_path = out_dir / "readings.json"
    readings_csv_path = out_dir / "readings.csv"

    feed_path.write_text(json.dumps(feed, indent=2) + "\n", encoding="utf-8")
    readings_json_path.write_text(json.dumps(feed["history"], indent=2) + "\n", encoding="utf-8")

    with readings_csv_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS, lineterminator="\n")
        writer.writeheader()
        for row in feed["history"]:
            writer.writerow(reading_to_csv_row(row))


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Dual-RPC Ethereum Mainnet collector for Lido Withdrawal Queue and CSM."
    )
    parser.add_argument("--out-dir", default="site", help="Directory for feed.json, readings.json, readings.csv")
    parser.add_argument("--rpc-a-url", default=DEFAULT_RPC_A["url"], help="Primary RPC URL")
    parser.add_argument("--rpc-a-id", default=DEFAULT_RPC_A["id"], help="Primary RPC identifier")
    parser.add_argument("--rpc-a-name", default=DEFAULT_RPC_A["name"], help="Primary RPC display name")
    parser.add_argument("--rpc-a-batch", type=int, default=25, help="Batch size for primary RPC")
    parser.add_argument("--rpc-b-url", default=DEFAULT_RPC_B["url"], help="Secondary RPC URL")
    parser.add_argument("--rpc-b-id", default=DEFAULT_RPC_B["id"], help="Secondary RPC identifier")
    parser.add_argument("--rpc-b-name", default=DEFAULT_RPC_B["name"], help="Secondary RPC display name")
    parser.add_argument("--rpc-b-batch", type=int, default=3, help="Batch size for secondary RPC")
    parser.add_argument("--block", type=int, default=None, help="Optional pinned block number")
    parser.add_argument("--block-lag", type=int, default=DEFAULT_BLOCK_LAG, help="Blocks behind min(head_a, head_b)")
    parser.add_argument("--max-history", type=int, default=DEFAULT_MAX_HISTORY, help="Max readings kept in ring buffer")
    parser.add_argument("--dry-run", action="store_true", help="Print latest reading JSON without writing files")
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    rpc_a = JsonRpcClient(args.rpc_a_id, args.rpc_a_name, args.rpc_a_url, batch_size=args.rpc_a_batch)
    rpc_b = JsonRpcClient(args.rpc_b_id, args.rpc_b_name, args.rpc_b_url, batch_size=args.rpc_b_batch)

    latest = collect_reading(rpc_a, rpc_b, pinned_block=args.block, block_lag=args.block_lag)
    if args.dry_run:
        print(json.dumps(latest, indent=2))
        return 0

    out_dir = Path(args.out_dir)
    existing = load_existing_history(out_dir / "feed.json")
    history = update_history(existing, latest, max_history=args.max_history)
    feed = build_feed(latest, history, rpc_a, rpc_b)
    write_outputs(out_dir, feed)

    print(
        f"block={latest['block_number']} as_of={latest['as_of_utc']} "
        f"rpc_agreement={latest['rpc_agreement']} alert={latest['alert_level']} "
        f"history={len(history)}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
