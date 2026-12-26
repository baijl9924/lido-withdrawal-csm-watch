"""Unit tests for ABI helpers, dual-RPC comparison, alert logic, and feed schema.

Compatible with both pytest and stdlib unittest.
"""

from __future__ import annotations

import csv
import datetime as dt
import json
import tempfile
import unittest
from pathlib import Path
from typing import Any, Dict, List, Tuple

from lido_monitor.abi import (
    UINT256_MAX,
    WEI_PER_ETH,
    decode_bool,
    decode_hex_quantity,
    decode_uint256,
    decode_words,
    encode_call,
    encode_uint256,
    format_percent_decimal,
    format_ratio_decimal,
    format_wei_to_eth,
    function_selector,
    keccak256,
)
from lido_monitor.collector import (
    CSV_COLUMNS,
    JsonRpcClient,
    SCHEMA_VERSION,
    build_feed,
    build_snapshot_calls,
    classify_alert,
    collect_reading,
    compare_rpc_snapshots,
    compute_derived_metrics,
    load_existing_history,
    parse_snapshot_results,
    reading_to_csv_row,
    update_history,
    write_outputs,
)


def _hex_word(val: int) -> str:
    return "0x" + val.to_bytes(32, "big").hex()


def _hex_words(*vals: int) -> str:
    return "0x" + "".join(v.to_bytes(32, "big").hex() for v in vals)


def _sample_raw(
    *,
    buffered: int = 400 * WEI_PER_ETH,
    wv_bal: int = 1_700 * WEI_PER_ETH,
    elv_bal: int = 15 * WEI_PER_ETH,
    unfinalized_steth: int = 50_000 * WEI_PER_ETH,
    last_req_id: int = 145_264,
    last_fin_id: int = 144_163,
    unfinalized_req_num: int = 1_101,
    wq_locked: int = 31_000 * WEI_PER_ETH,
    wq_bal: int = 31_000 * WEI_PER_ETH,
    bunker: bool = False,
    bunker_since_raw: int = UINT256_MAX,
    wq_paused: bool = False,
    staking_paused: bool = False,
    staking_stopped: bool = False,
    csm1_paused: bool = False,
    csm2_paused: bool = False,
    csm1_deposited: int = 27_828,
    csm1_exited: int = 3_855,
) -> Dict[str, Any]:
    return {
        "total_pooled_ether_wei": str(9_614_883 * WEI_PER_ETH),
        "total_shares_wei": str(7_673_609 * WEI_PER_ETH),
        "buffered_ether_wei": str(buffered),
        "current_stake_limit_wei": str(150_000 * WEI_PER_ETH),
        "is_staking_paused": staking_paused,
        "is_staking_limit_set": True,
        "max_stake_limit_wei": str(150_000 * WEI_PER_ETH),
        "max_stake_limit_growth_blocks": 6400,
        "is_staking_stopped": staking_stopped,
        "is_withdrawal_queue_paused": wq_paused,
        "is_bunker_mode_active": bunker,
        "bunker_mode_since_raw": str(bunker_since_raw),
        "bunker_mode_since_utc": "2026-12-26T00:00:00Z" if bunker else None,
        "last_request_id": last_req_id,
        "last_finalized_request_id": last_fin_id,
        "unfinalized_request_number": unfinalized_req_num,
        "unfinalized_steth_wei": str(unfinalized_steth),
        "locked_ether_in_queue_wei": str(wq_locked),
        "wq_eth_balance_wei": str(wq_bal),
        "withdrawal_vault_balance_wei": str(wv_bal),
        "el_rewards_vault_balance_wei": str(elv_bal),
        "csm_0x01": {
            "node_operators_count": 652,
            "total_exited_validators": csm1_exited,
            "total_deposited_validators": csm1_deposited,
            "active_validators": max(0, csm1_deposited - csm1_exited),
            "depositable_validators_count": 0,
            "nonce": 8094,
            "is_paused": csm1_paused,
            "topup_queue": {"enabled": False, "limit": 0, "length": 0, "head": 0},
            "deposit_queue_priorities": {
                str(p): {"head": 0, "tail": 0, "pending_batches": 0} for p in range(6)
            },
            "pending_queue_batches_total": 0,
        },
        "csm_0x02": {
            "node_operators_count": 34,
            "total_exited_validators": 0,
            "total_deposited_validators": 37,
            "active_validators": 37,
            "depositable_validators_count": 0,
            "nonce": 157,
            "is_paused": csm2_paused,
            "topup_queue": {"enabled": True, "limit": 32, "length": 32, "head": 5},
            "deposit_queue_priorities": {
                **{str(p): {"head": 0, "tail": 0, "pending_batches": 0} for p in range(5)},
                "5": {"head": 14, "tail": 42, "pending_batches": 28},
            },
            "pending_queue_batches_total": 28,
        },
    }


def _mock_rpc_responses(
    block_ts: int = 1798272000,
    unfinalized_steth: int = 275919214898965049006686,
    bunker: bool = False,
    bunker_ts: int = UINT256_MAX,
) -> List[Any]:
    return [
        {"timestamp": hex(block_ts)},
        _hex_word(9614883334478392094946637),
        _hex_word(7673609915930616974445737),
        _hex_word(378484023476140001661),
        _hex_word(150000 * WEI_PER_ETH),
        _hex_words(0, 1, 150000 * WEI_PER_ETH, 150000 * WEI_PER_ETH, 6400, 149999 * WEI_PER_ETH, 26713168),
        _hex_word(0),
        _hex_word(0),
        _hex_word(0),
        _hex_word(1 if bunker else 0),
        _hex_word(bunker_ts),
        _hex_word(145264),
        _hex_word(144163),
        _hex_word(1101),
        _hex_word(unfinalized_steth),
        _hex_word(31363839067676172284012),
        hex(31363839067676172284012),
        hex(1709893423710000000000),
        hex(15967543453105506402),
        # csm_0x01
        _hex_word(652),
        _hex_words(3855, 27828, 0),
        _hex_word(8094),
        _hex_word(0),
        _hex_words(0, 0, 0, 0),
        _hex_words(162, 162),
        _hex_words(0, 0),
        _hex_words(0, 0),
        _hex_words(0, 0),
        _hex_words(0, 0),
        _hex_words(1382, 1382),
        # csm_0x02
        _hex_word(34),
        _hex_words(0, 37, 0),
        _hex_word(157),
        _hex_word(0),
        _hex_words(1, 32, 32, 5),
        _hex_words(0, 0),
        _hex_words(0, 0),
        _hex_words(0, 0),
        _hex_words(0, 0),
        _hex_words(0, 0),
        _hex_words(14, 42),
    ]


class FakeRpcClient(JsonRpcClient):
    def __init__(
        self,
        endpoint_id: str,
        head_block: int | None = 26713205,
        responses: List[Any] | None = None,
        fail_batch: bool = False,
        fail_head: bool = False,
    ) -> None:
        super().__init__(endpoint_id, endpoint_id.upper(), f"https://{endpoint_id}.example", batch_size=5)
        self.head_block = head_block
        self.responses = responses
        self.fail_batch = fail_batch
        self.fail_head = fail_head
        self.seen_block_params: List[str] = []

    def call_single(self, method: str, params: List[Any]) -> Any:
        if method == "eth_blockNumber":
            if self.fail_head or self.head_block is None:
                raise RuntimeError("head unavailable")
            return hex(self.head_block)
        raise AssertionError(f"unexpected single call: {method}")

    def call_batch(self, calls: List[Tuple[str, List[Any]]]) -> List[Any]:
        if self.fail_batch:
            raise RuntimeError("batch timeout")
        self.seen_block_params = [str(p[-1]) for m, p in calls if m == "eth_call"]
        assert self.responses is not None
        assert len(calls) == len(self.responses)
        return self.responses


class TestAbiAndMath(unittest.TestCase):
    def test_keccak256_empty_vector(self) -> None:
        self.assertEqual(
            keccak256(b"").hex(),
            "c5d2460186f7233c927e7db2dcc703c0e500b653ca82273b7bfad8045d85a470",
        )

    def test_keccak256_abc_vector(self) -> None:
        self.assertEqual(
            keccak256(b"abc").hex(),
            "4e03657aea45a94fc7d47ba826c8d667c0d1e6e33a64a036ec44f58fa12d6c45",
        )

    def test_keccak256_long_multiblock_vector(self) -> None:
        # 200 bytes spans multiple 136-byte Keccak-256 rate blocks
        data = b"a" * 200
        self.assertEqual(len(keccak256(data)), 32)
        self.assertNotEqual(keccak256(data), keccak256(b"a" * 199))

    def test_known_ethereum_selectors(self) -> None:
        self.assertEqual(function_selector("balanceOf(address)"), "0x70a08231")
        self.assertEqual(function_selector("getTotalPooledEther()"), "0x37cfdaca")
        self.assertEqual(function_selector("unfinalizedStETH()"), "0xd0fb84e8")
        self.assertEqual(function_selector("isBunkerModeActive()"), "0x2b95b781")

    def test_encode_uint256_and_bounds(self) -> None:
        self.assertEqual(encode_uint256(5), "0" * 63 + "5")
        self.assertEqual(encode_uint256(UINT256_MAX), "f" * 64)
        with self.assertRaises(ValueError):
            encode_uint256(-1)
        with self.assertRaises(ValueError):
            encode_uint256(UINT256_MAX + 1)

    def test_encode_call_with_args(self) -> None:
        data = encode_call("depositQueuePointers(uint256)", 5)
        self.assertTrue(data.startswith("0x"))
        self.assertEqual(len(data), 2 + 8 + 64)
        self.assertTrue(data.endswith("0" * 63 + "5"))

    def test_decode_uint256_exact_large_wei(self) -> None:
        big = 9614883334478392094946637
        self.assertEqual(decode_uint256(_hex_word(big)), big)
        with self.assertRaises(ValueError):
            decode_uint256(_hex_words(1, 2))

    def test_decode_bool_strict(self) -> None:
        self.assertFalse(decode_bool(_hex_word(0)))
        self.assertTrue(decode_bool(_hex_word(1)))
        with self.assertRaises(ValueError):
            decode_bool(_hex_word(2))

    def test_decode_words_invalid_inputs(self) -> None:
        for bad in ("", "1234", "0x", "0xabc"):
            with self.assertRaises(ValueError):
                decode_words(bad)

    def test_decode_hex_quantity(self) -> None:
        self.assertEqual(decode_hex_quantity("0x"), 0)
        self.assertEqual(decode_hex_quantity("0x1979c73"), 26713203)
        with self.assertRaises(ValueError):
            decode_hex_quantity("26713203")

    def test_format_wei_to_eth_truncates_and_handles_negative(self) -> None:
        self.assertEqual(format_wei_to_eth(1_999_999_999_999_999_999, 6), "1.999999")
        self.assertEqual(format_wei_to_eth(-1_500_000_000_000_000_000, 4), "-1.5000")
        self.assertEqual(format_wei_to_eth(378484023476140001661, 6), "378.484023")

    def test_ratio_and_percent_zero_denominator(self) -> None:
        self.assertIsNone(format_ratio_decimal(100, 0))
        self.assertIsNone(format_percent_decimal(100, 0))
        self.assertEqual(format_ratio_decimal(1, 3, 6), "0.333333")
        self.assertEqual(format_percent_decimal(1, 3, 4), "33.3333")


class TestDerivedMetricsAndAlerts(unittest.TestCase):
    def test_derived_metrics_exact_coverage_and_wei_strings(self) -> None:
        raw = _sample_raw(
            buffered=378484023476140001661,
            wv_bal=1709893423710000000000,
            elv_bal=15967543453105506402,
            unfinalized_steth=275919214898965049006686,
        )
        m = compute_derived_metrics(raw)
        expected_avail = 378484023476140001661 + 1709893423710000000000 + 15967543453105506402
        self.assertEqual(m["instant_available_eth_wei"], str(expected_avail))
        self.assertEqual(m["shortfall_eth_wei"], str(275919214898965049006686 - expected_avail))
        self.assertEqual(m["instant_coverage_state"], "partial_buffer")
        self.assertEqual(m["instant_coverage_ratio"], "0.007626")
        self.assertEqual(m["instant_coverage_pct"], "0.7626")
        self.assertTrue(m["request_count_consistent"])
        self.assertEqual(m["wq_unallocated_eth_wei"], "0")

    def test_derived_metrics_empty_withdrawal_queue(self) -> None:
        raw = _sample_raw(unfinalized_steth=0, last_req_id=100, last_fin_id=100, unfinalized_req_num=0)
        m = compute_derived_metrics(raw)
        self.assertIsNone(m["instant_coverage_ratio"])
        self.assertIsNone(m["instant_coverage_pct"])
        self.assertEqual(m["instant_coverage_state"], "empty_queue")
        self.assertEqual(m["shortfall_eth_wei"], "0")

    def test_derived_metrics_over_covered_queue(self) -> None:
        raw = _sample_raw(buffered=60_000 * WEI_PER_ETH, unfinalized_steth=50_000 * WEI_PER_ETH)
        m = compute_derived_metrics(raw)
        self.assertEqual(m["instant_coverage_state"], "covered")
        self.assertEqual(m["shortfall_eth_wei"], "0")
        self.assertEqual(m["instant_coverage_ratio"], "1.234300")

    def test_derived_metrics_negative_wq_unallocated(self) -> None:
        raw = _sample_raw(wq_locked=100 * WEI_PER_ETH, wq_bal=95 * WEI_PER_ETH)
        m = compute_derived_metrics(raw)
        self.assertEqual(m["wq_unallocated_eth_wei"], str(-5 * WEI_PER_ETH))
        self.assertEqual(m["wq_unallocated_eth"], "-5.000000")

    def test_parse_snapshot_bunker_sentinel_returns_null_iso(self) -> None:
        keys = [k for k, _, _ in build_snapshot_calls("0x10")]
        _, raw = parse_snapshot_results(keys, _mock_rpc_responses(bunker=False, bunker_ts=UINT256_MAX))
        self.assertFalse(raw["is_bunker_mode_active"])
        self.assertIsNone(raw["bunker_mode_since_utc"])
        self.assertEqual(raw["bunker_mode_since_raw"], str(UINT256_MAX))

    def test_parse_snapshot_bunker_active_decodes_timestamp(self) -> None:
        keys = [k for k, _, _ in build_snapshot_calls("0x10")]
        _, raw = parse_snapshot_results(keys, _mock_rpc_responses(bunker=True, bunker_ts=1798272000))
        self.assertTrue(raw["is_bunker_mode_active"])
        self.assertEqual(raw["bunker_mode_since_utc"], "2026-12-26T08:00:00Z")

    def test_compare_rpc_snapshots_agree_and_divergent(self) -> None:
        a = _sample_raw()
        b = _sample_raw()
        self.assertEqual(compare_rpc_snapshots(a, b), ("agree", False, []))

        b_diff = _sample_raw(unfinalized_steth=50_000 * WEI_PER_ETH + 1234)
        status, div, fields = compare_rpc_snapshots(a, b_diff)
        self.assertEqual(status, "divergent")
        self.assertTrue(div)
        self.assertEqual(len(fields), 1)
        self.assertEqual(fields[0]["field"], "unfinalized_steth_wei")
        self.assertEqual(fields[0]["delta_a_minus_b"], "-1234")

    def test_compare_rpc_snapshots_single_source_and_unavailable(self) -> None:
        self.assertEqual(compare_rpc_snapshots(_sample_raw(), None), ("single_source", None, []))
        self.assertEqual(compare_rpc_snapshots(None, _sample_raw()), ("single_source", None, []))
        self.assertEqual(compare_rpc_snapshots(None, None), ("unavailable", None, []))

    def test_classify_alert_normal(self) -> None:
        level, reasons = classify_alert(compute_derived_metrics(_sample_raw()), "agree")
        self.assertEqual(level, "NORMAL")
        self.assertEqual(reasons, [])

    def test_classify_alert_elevated_backlog(self) -> None:
        raw = _sample_raw(buffered=1_000 * WEI_PER_ETH, unfinalized_steth=250_000 * WEI_PER_ETH)
        level, reasons = classify_alert(compute_derived_metrics(raw), "agree")
        self.assertEqual(level, "ELEVATED")
        self.assertIn("large_unfinalized_queue_low_instant_buffer", reasons)

    def test_classify_alert_rpc_divergence(self) -> None:
        level, reasons = classify_alert(None, "divergent", metrics_a=compute_derived_metrics(_sample_raw()))
        self.assertEqual(level, "RPC_DIVERGENCE")
        self.assertIn("rpc_value_divergence", reasons)

    def test_classify_alert_bunker_and_pause_override_divergence(self) -> None:
        m_a = compute_derived_metrics(_sample_raw(bunker=False))
        m_b = compute_derived_metrics(_sample_raw(bunker=True))
        level, reasons = classify_alert(None, "divergent", metrics_a=m_a, metrics_b=m_b)
        self.assertEqual(level, "BUNKER_OR_PAUSED")
        self.assertIn("bunker_mode_active", reasons)
        self.assertIn("rpc_value_divergence", reasons)

    def test_classify_alert_csm_pause_and_request_mismatch(self) -> None:
        m_csm = compute_derived_metrics(_sample_raw(csm2_paused=True))
        level, reasons = classify_alert(m_csm, "agree")
        self.assertEqual(level, "BUNKER_OR_PAUSED")
        self.assertIn("csm_0x02_paused", reasons)

        m_mismatch = compute_derived_metrics(_sample_raw(unfinalized_req_num=999))
        level2, reasons2 = classify_alert(m_mismatch, "agree")
        self.assertEqual(level2, "ELEVATED")
        self.assertIn("unfinalized_request_count_mismatch", reasons2)


class TestCollectorAndFeed(unittest.TestCase):
    def test_collect_reading_pins_same_block_and_agrees(self) -> None:
        rpc_a = FakeRpcClient("publicnode", head_block=26713205, responses=_mock_rpc_responses())
        rpc_b = FakeRpcClient("drpc", head_block=26713207, responses=_mock_rpc_responses())
        reading = collect_reading(
            rpc_a,
            rpc_b,
            block_lag=2,
            now_fn=lambda: dt.datetime(2026, 12, 26, 8, 10, 0, tzinfo=dt.timezone.utc),
        )
        self.assertEqual(reading["block_number"], 26713203)
        self.assertEqual(reading["head_block_delta"], 2)
        self.assertEqual(reading["rpc_agreement"], "agree")
        self.assertFalse(reading["rpc_divergence"])
        self.assertIsNotNone(reading["metrics"])
        self.assertTrue(all(p == hex(26713203) for p in rpc_a.seen_block_params))
        self.assertTrue(all(p == hex(26713203) for p in rpc_b.seen_block_params))

    def test_collect_reading_divergence_sets_top_level_metrics_null(self) -> None:
        rpc_a = FakeRpcClient("publicnode", responses=_mock_rpc_responses(unfinalized_steth=100 * WEI_PER_ETH))
        rpc_b = FakeRpcClient("drpc", responses=_mock_rpc_responses(unfinalized_steth=200 * WEI_PER_ETH))
        reading = collect_reading(rpc_a, rpc_b, pinned_block=26713203)
        self.assertEqual(reading["rpc_agreement"], "divergent")
        self.assertTrue(reading["rpc_divergence"])
        self.assertIsNone(reading["metrics"])
        self.assertEqual(reading["alert_level"], "RPC_DIVERGENCE")
        self.assertEqual(reading["rpc_a"]["metrics"]["unfinalized_steth_wei"], str(100 * WEI_PER_ETH))
        self.assertEqual(reading["rpc_b"]["metrics"]["unfinalized_steth_wei"], str(200 * WEI_PER_ETH))
        self.assertGreaterEqual(len(reading["rpc_divergent_fields"]), 1)

    def test_collect_reading_single_source_marks_divergence_null(self) -> None:
        rpc_a = FakeRpcClient("publicnode", responses=_mock_rpc_responses())
        rpc_b = FakeRpcClient("drpc", fail_batch=True)
        reading = collect_reading(rpc_a, rpc_b, pinned_block=26713203)
        self.assertEqual(reading["rpc_agreement"], "single_source")
        self.assertIsNone(reading["rpc_divergence"])
        self.assertEqual(reading["alert_level"], "ELEVATED")
        self.assertIn("single_rpc_source", reading["alert_reasons"])
        self.assertFalse(reading["rpc_b"]["ok"])

    def test_feed_schema_history_dedupe_and_csv_roundtrip(self) -> None:
        rpc_a = FakeRpcClient("publicnode", responses=_mock_rpc_responses())
        rpc_b = FakeRpcClient("drpc", responses=_mock_rpc_responses())
        r1 = collect_reading(rpc_a, rpc_b, pinned_block=100)
        r2 = collect_reading(rpc_a, rpc_b, pinned_block=101)
        r2_dup = collect_reading(rpc_a, rpc_b, pinned_block=101)

        hist = update_history([], r2, max_history=2)
        hist = update_history(hist, r1, max_history=2)
        hist = update_history(hist, r2_dup, max_history=2)
        self.assertEqual([r["block_number"] for r in hist], [100, 101])

        r3 = collect_reading(rpc_a, rpc_b, pinned_block=102)
        hist = update_history(hist, r3, max_history=2)
        self.assertEqual([r["block_number"] for r in hist], [101, 102])

        feed = build_feed(r3, hist, rpc_a, rpc_b)
        self.assertEqual(feed["schema_version"], SCHEMA_VERSION)
        self.assertEqual(feed["license"]["code"], "MIT")
        self.assertEqual(feed["license"]["data"], "CC0-1.0")
        self.assertIn("methodology", feed)
        self.assertIn("contracts", feed)
        self.assertEqual(feed["history_count"], 2)

        with tempfile.TemporaryDirectory() as tmpdir:
            out = Path(tmpdir)
            write_outputs(out, feed)
            loaded_hist = load_existing_history(out / "feed.json")
            self.assertEqual(len(loaded_hist), 2)
            readings_json = json.loads((out / "readings.json").read_text(encoding="utf-8"))
            self.assertEqual(len(readings_json), 2)
            with (out / "readings.csv").open(encoding="utf-8") as fh:
                reader = csv.DictReader(fh)
                self.assertEqual(tuple(reader.fieldnames or ()), CSV_COLUMNS)
                rows = list(reader)
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["block_number"], "101")
            self.assertEqual(rows[0]["csm_0x02_pending_queue_batches"], "28")

    def test_csv_row_leaves_divergent_metrics_blank(self) -> None:
        rpc_a = FakeRpcClient("publicnode", responses=_mock_rpc_responses(unfinalized_steth=100 * WEI_PER_ETH))
        rpc_b = FakeRpcClient("drpc", responses=_mock_rpc_responses(unfinalized_steth=200 * WEI_PER_ETH))
        reading = collect_reading(rpc_a, rpc_b, pinned_block=26713203)
        row = reading_to_csv_row(reading)
        self.assertEqual(row["rpc_agreement"], "divergent")
        self.assertIsNone(row["unfinalized_steth_wei"])

    def test_history_compacts_agreeing_rows_but_preserves_divergent_rpc_metrics(self) -> None:
        rpc_a = FakeRpcClient("publicnode", responses=_mock_rpc_responses(unfinalized_steth=100 * WEI_PER_ETH))
        rpc_b_same = FakeRpcClient("drpc", responses=_mock_rpc_responses(unfinalized_steth=100 * WEI_PER_ETH))
        rpc_b_diff = FakeRpcClient("drpc", responses=_mock_rpc_responses(unfinalized_steth=200 * WEI_PER_ETH))
        agree = collect_reading(rpc_a, rpc_b_same, pinned_block=200)
        div = collect_reading(rpc_a, rpc_b_diff, pinned_block=201)
        hist = update_history([], agree)
        hist = update_history(hist, div)
        self.assertNotIn("metrics", hist[0]["rpc_a"])
        self.assertNotIn("metrics", hist[0]["rpc_b"])
        self.assertIn("metrics", hist[1]["rpc_a"])
        self.assertIn("metrics", hist[1]["rpc_b"])
        self.assertEqual(hist[1]["rpc_b"]["metrics"]["unfinalized_steth_wei"], str(200 * WEI_PER_ETH))


if __name__ == "__main__":
    unittest.main()
