from __future__ import annotations

import json
import unittest

from cane_brix_accum.brix_invariant_bench.hetero import (
    EFFECT_IDS,
    LoadProfile,
    build_hetero_scenario,
    run_hetero_mix_acceptance,
    select_pack_strategy,
    planner_probe_profiles,
)
from cane_brix_accum.cli import run_cli_command
from cane_brix_accum.http_api import EvaporatorRouter
from cane_brix_accum.orchestrator import EvaporatorOrchestrator


class TestHeteroScenario(unittest.TestCase):
    def test_scenario_is_deterministic_and_models_staggered_rhythms(self) -> None:
        first = build_hetero_scenario(seed=20261210, horizon_s=240.0, bucket_seconds=12.0)
        second = build_hetero_scenario(seed=20261210, horizon_s=240.0, bucket_seconds=12.0)
        self.assertEqual(first, second)
        self.assertEqual(first.seed, second.seed)

        # Different cadences -> materially different per-effect sample counts.
        totals = first.per_effect_total
        self.assertGreater(totals["E1"], totals["E5"])
        for effect in EFFECT_IDS:
            self.assertGreater(first.per_effect_washout[effect], 0)
            self.assertIn(effect, first.cip_windows)

        # Arrival buckets are genuinely mixed across effects.
        self.assertGreaterEqual(len(first.buckets), 5)
        self.assertGreater(sum(b.effect_width for b in first.buckets), len(first.buckets) * 2)
        for bucket in first.buckets:
            self.assertGreaterEqual(bucket.effect_width, 1)

        # Dedicated CIP empty-sample batches cover every effect plus an all-effect batch.
        keys = {b.batch_key for b in first.cip_empty_batches}
        for effect in EFFECT_IDS:
            self.assertIn(f"hetero-cip-empty-{effect}", keys)
        self.assertIn("hetero-cip-empty-all", keys)
        self.assertEqual(sum(b.washout_count for b in first.cip_empty_batches), 20)
        self.assertTrue(all(r.is_washout for b in first.cip_empty_batches for r in b.readings))

    def test_scenario_changes_with_seed(self) -> None:
        a = build_hetero_scenario(seed=1, horizon_s=120.0)
        b = build_hetero_scenario(seed=2, horizon_s=120.0)
        self.assertNotEqual(
            [r.to_dict() for r in a.readings[:20]],
            [r.to_dict() for r in b.readings[:20]],
        )


class TestLoadAdaptivePlanner(unittest.TestCase):
    def test_wide_high_load_selects_mixed(self) -> None:
        wide, thin = planner_probe_profiles()
        decision = select_pack_strategy(wide)
        self.assertEqual(decision.selected, "mixed")
        self.assertTrue(decision.reasons)

    def test_thin_cip_heavy_isolation_load_selects_per_effect(self) -> None:
        _, thin = planner_probe_profiles()
        decision = select_pack_strategy(thin)
        self.assertEqual(decision.selected, "per_effect")
        joined = " ".join(decision.reasons)
        self.assertIn("CIP", joined)

    def test_measured_memory_budget_forces_per_effect(self) -> None:
        profile = LoadProfile(
            name="memory-pressure",
            total_items=2000,
            mixed_batch_count=100,
            split_batch_count=500,
            mean_effects_per_mixed_batch=5.0,
        )
        decision = select_pack_strategy(
            profile,
            measured={
                "mixed_elapsed_ms": 10.0,
                "split_elapsed_ms": 40.0,
                "mixed_peak_kb": 900.0,
                "full_peak_kb": 200.0,
                "memory_budget_kb": 300.0,
            },
        )
        self.assertEqual(decision.selected, "per_effect")
        self.assertTrue(any("memory" in r for r in decision.reasons))

    def test_measured_speedup_feeds_decision_metrics(self) -> None:
        profile = LoadProfile(
            name="real-hetero",
            total_items=788,
            mixed_batch_count=41,
            split_batch_count=203,
            mean_effects_per_mixed_batch=4.95,
            cip_empty_batch_count=6,
            in_stream_washout_rows=116,
        )
        decision = select_pack_strategy(
            profile,
            measured={
                "mixed_elapsed_ms": 13.4,
                "split_elapsed_ms": 23.9,
                "mixed_peak_kb": 80.9,
                "full_peak_kb": 181.4,
            },
        )
        self.assertEqual(decision.selected, "mixed")
        self.assertAlmostEqual(decision.metrics["measured_mixed_speedup_vs_split"], 23.9 / 13.4, places=2)


class TestHeteroAcceptance(unittest.TestCase):
    def _small_report(self) -> dict:
        orch = EvaporatorOrchestrator(":memory:")
        try:
            return run_hetero_mix_acceptance(
                orch,
                seed=20261210,
                horizon_s=120.0,
                bucket_seconds=10.0,
                repeats=1,
                concurrency_workers=3,
            )
        finally:
            orch.close()

    def test_acceptance_report_all_checks_pass_with_exact_alignment(self) -> None:
        report = self._small_report()
        self.assertTrue(report["all_passed"], msg=json.dumps(report["checks"], ensure_ascii=False, indent=2))
        self.assertEqual(report["alignment_r1"]["mixed_max_overall_delta"], 0.0)
        self.assertTrue(report["alignment_r1"]["mixed_exact_integer_tuple_equal"])
        self.assertEqual(len(report["alignment_r1"]["aligned_effects"]), 5)

        cip = report["cip_empty"]
        self.assertTrue(cip["theta_unchanged"])
        self.assertTrue(cip["exact_tuples_unchanged"])
        self.assertTrue(all(b["active_count"] == 0 for b in cip["batches"]))

        shadow = report["shadow_trial"]
        self.assertEqual(shadow["max_overall_delta"], 0.0)
        self.assertTrue(shadow["exact_integer_tuple_equal"])
        self.assertTrue(shadow["production_r1_untouched"])

        rollback = report["switch_and_concurrent_rollback"]
        self.assertEqual(rollback["switch_max_overall_delta"], 0.0)
        self.assertEqual(rollback["max_theta_reproduce_delta"], 0.0)
        self.assertTrue(rollback["exact_tuple_reproduced"])
        self.assertTrue(rollback["fingerprint_reproducible"])
        storm = rollback["storm"]
        self.assertEqual(storm["errors"], [])
        self.assertEqual(storm["alive_threads"], [])
        self.assertEqual(storm["optimistic_conflicts"], storm["stale_rollback_workers"])
        self.assertGreaterEqual(storm["rollback_ok"], storm["rollback_workers"])

        guard = report["resource"]["guardrails"]
        self.assertTrue(guard["mixed_faster_than_per_effect_split"])
        self.assertTrue(guard["mixed_peak_within_full_baseline_factor"])
        self.assertTrue(guard["engine_bench_linear_bounded"])

        self.assertEqual(report["strategy_selection"]["actual"]["selected"], "mixed")
        self.assertEqual(
            report["strategy_selection"]["probe_thin_staggered_cip_heavy"]["selected"],
            "per_effect",
        )
        self.assertIn("E1-E5", report["conclusion"])

    def test_cli_hetero_mix_command_exits_zero(self) -> None:
        code, payload = run_cli_command(
            [
                "hetero-mix",
                "--horizon",
                "120",
                "--bucket-seconds",
                "10",
                "--repeats",
                "1",
                "--concurrency-workers",
                "3",
            ]
        )
        self.assertEqual(code, 0)
        self.assertTrue(payload["all_passed"])
        self.assertTrue(payload["conclusion"])
        self.assertEqual(payload["command"], "hetero-mix")

    def test_http_router_accepts_hetero_mixed_and_cip_batches(self) -> None:
        scenario = build_hetero_scenario(seed=42, horizon_s=90.0, bucket_seconds=10.0)
        orch = EvaporatorOrchestrator(":memory:")
        try:
            router = EvaporatorRouter(orch)
            for bucket in scenario.buckets[:3]:
                body = json.dumps(
                    {"batch_key": f"http-hetero-{bucket.bucket_id}", "readings": [r.to_dict() for r in bucket.readings]}
                ).encode("utf-8")
                status, payload = router.dispatch("POST", "/api/v1/evaporator/batches", body)
                self.assertEqual(status, 200, msg=payload)
                self.assertGreater(payload["active_count"], 0)

            cip = scenario.cip_empty_batches[0]
            body = json.dumps(
                {"batch_key": cip.batch_key, "readings": [r.to_dict() for r in cip.readings]}
            ).encode("utf-8")
            status, payload = router.dispatch("POST", "/api/v1/evaporator/batches", body)
            self.assertEqual(status, 200, msg=payload)
            self.assertEqual(payload["active_count"], 0)
            self.assertEqual(payload["masked_count"], cip.washout_count)

            status, state = router.dispatch("GET", "/api/v1/evaporator/status")
            self.assertEqual(status, 200)
            self.assertEqual(state["active_version"]["version_id"], "evap-r1")
            self.assertEqual(len(state["theta_by_effect"]), 5)
        finally:
            orch.close()


if __name__ == "__main__":
    unittest.main()
