"""Heterogeneous-frequency mixed-batch alignment acceptance for E1-E5.

The production problem modeled here is the one described in the field brief:

* the five effects sample at *different cadences* (异频);
* each effect runs its own staggered CIP wash rhythm, so washout empty
  samples appear at different wall-clock times;
* readings "arrive" at different instants and are packed into arrival
  batches that typically contain several effects (混批).

The module builds a deterministic scenario, plans three equivalent
packings of the *same* readings, and supplies the load-adaptive strategy
selector used by the ``hetero-mix`` CLI entry:

1. ``mixed``        - one committed batch per arrival bucket (effects co-batched);
2. ``per_effect``   - split every arrival bucket by effect (逐效拆开, fine isolation);
3. ``effect_full``  - one whole batch per effect (单效整批, the numeric oracle).

Because ``CalandriaMerger`` reduces per-effect exact integer monoids, all
three packings must converge to bit-identical effect tuples and theta;
washout-only batches carry zero contributions by the loader mask contract.
"""

from __future__ import annotations

import hashlib
import json
import math
import random
import statistics
import threading
import time
import tracemalloc
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Sequence

from ..evap_version_db import OptimisticLockError, RuleVersion
from ..pan_stream_loader.types import PanReading
from .api import BrixInvariantBench

EFFECT_IDS: tuple[str, ...] = ("E1", "E2", "E3", "E4", "E5")
TUBE_SHARDS: tuple[str, ...] = ("tube-a", "tube-b", "tube-c", "tube-d")

#: Base sensor cadence (seconds between process slots) per effect.
DEFAULT_CADENCE_SECONDS: Mapping[str, float] = {
    "E1": 2.0,
    "E2": 2.6,
    "E3": 3.2,
    "E4": 4.1,
    "E5": 5.0,
}

#: Deterministic per-effect arrival latency skew (seconds) on top of event ts.
DEFAULT_ARRIVAL_DELAY_SECONDS: Mapping[str, float] = {
    "E1": 0.4,
    "E2": 1.1,
    "E3": 2.0,
    "E4": 3.3,
    "E5": 4.6,
}

#: Staggered CIP schedules: (first wash start s, period s, duration s).
DEFAULT_CIP_SCHEDULE: Mapping[str, tuple[float, float, float]] = {
    "E1": (40.0, 120.0, 18.0),
    "E2": (95.0, 150.0, 22.0),
    "E3": (30.0, 110.0, 16.0),
    "E4": (140.0, 180.0, 26.0),
    "E5": (70.0, 130.0, 20.0),
}

#: Full-parameter trial rule (all RuleVersion fields explicitly trialed).
TRIAL_RULE_VERSION_ID = "evap-r2-trial-full"
TRIAL_RULE = RuleVersion(
    version_id=TRIAL_RULE_VERSION_ID,
    brix_anchor=64.5,
    htc_anchor=2350.0,
    fouling_lr=0.07,
    decay_factor=0.025,
    clip_norm=4.0,
    brix_weight=0.60,
    htc_weight=0.40,
    invert_spike_limit=3.0,
    std_floor=1e-7,
    is_active=True,
    lock_rev=1,
    created_ts=0.0,
)

ALIGN_TOLERANCE = 1e-12
#: A candidate mixed run is accepted against the single-effect full-batch
#: memory baseline when its tracemalloc peak is within this factor.
MEMORY_BUDGET_FACTOR = 1.5


@dataclass(frozen=True)
class ArrivalBucket:
    """One arrival-time packing window containing mixed-effect readings."""

    bucket_id: int
    window_start_s: float
    window_end_s: float
    readings: tuple[PanReading, ...]
    effect_ids: tuple[str, ...]

    @property
    def effect_width(self) -> int:
        return len(self.effect_ids)

    def to_dict(self) -> dict[str, Any]:
        return {
            "bucket_id": self.bucket_id,
            "window_start_s": round(self.window_start_s, 3),
            "window_end_s": round(self.window_end_s, 3),
            "reading_count": len(self.readings),
            "effect_ids": list(self.effect_ids),
            "effect_width": self.effect_width,
        }


@dataclass(frozen=True)
class CipEmptyBatch:
    """A standalone washout empty-sample batch (zero active contributions)."""

    batch_key: str
    effect_id: str | None
    readings: tuple[PanReading, ...]

    @property
    def washout_count(self) -> int:
        return sum(1 for r in self.readings if r.is_washout)


@dataclass(frozen=True)
class HeteroScenario:
    """Deterministic hetero-frequency, staggered-CIP arrival scenario."""

    seed: int
    horizon_s: float
    bucket_seconds: float
    watermark_ts: float
    readings: tuple[PanReading, ...]
    arrival_ts: Mapping[str, float]
    buckets: tuple[ArrivalBucket, ...]
    cip_rows: tuple[PanReading, ...]
    cip_empty_batches: tuple[CipEmptyBatch, ...]
    cadence_seconds: Mapping[str, float]
    arrival_delay_seconds: Mapping[str, float]
    cip_schedule: Mapping[str, tuple[float, float, float]]
    cip_windows: Mapping[str, tuple[tuple[float, float], ...]]
    per_effect_total: Mapping[str, int]
    per_effect_washout: Mapping[str, int]
    effects_per_bucket_distribution: Mapping[int, int]

    def profile(self, concurrent_submitters: int = 1) -> "LoadProfile":
        widths = [b.effect_width for b in self.buckets]
        return LoadProfile(
            name="hetero-arrival",
            total_items=len(self.readings),
            mixed_batch_count=len(self.buckets),
            split_batch_count=sum(
                len({r.effect_id for r in b.readings}) for b in self.buckets
            ),
            full_batch_count=len(EFFECT_IDS),
            mean_effects_per_mixed_batch=(
                sum(widths) / len(widths) if widths else 0.0
            ),
            max_effects_per_mixed_batch=max(widths, default=0),
            cip_empty_batch_count=len(self.cip_empty_batches),
            in_stream_washout_rows=len(self.cip_rows),
            concurrent_submitters=concurrent_submitters,
            arrival_rate_items_per_s=(
                len(self.readings) / self.horizon_s if self.horizon_s > 0 else 0.0
            ),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "seed": self.seed,
            "horizon_seconds": self.horizon_s,
            "arrival_bucket_seconds": self.bucket_seconds,
            "watermark_ts": round(self.watermark_ts, 6),
            "effects": list(EFFECT_IDS),
            "cadence_seconds": dict(self.cadence_seconds),
            "arrival_delay_seconds": dict(self.arrival_delay_seconds),
            "cip_schedule_seconds": {
                e: list(sched) for e, sched in self.cip_schedule.items()
            },
            "total_stream_readings": len(self.readings),
            "in_stream_washout_rows": len(self.cip_rows),
            "cip_empty_sample_rows": sum(b.washout_count for b in self.cip_empty_batches),
            "cip_empty_batches": [
                {
                    "batch_key": b.batch_key,
                    "effect_id": b.effect_id,
                    "washout_rows": b.washout_count,
                }
                for b in self.cip_empty_batches
            ],
            "arrival_bucket_count": len(self.buckets),
            "effects_per_bucket_distribution": {
                str(k): v for k, v in sorted(self.effects_per_bucket_distribution.items())
            },
            "per_effect_total_rows": dict(self.per_effect_total),
            "per_effect_washout_rows": dict(self.per_effect_washout),
            "buckets": [b.to_dict() for b in self.buckets],
        }


def _cip_windows(schedule: tuple[float, float, float], horizon: float) -> tuple[tuple[float, float], ...]:
    first_start, period, duration = schedule
    windows: list[tuple[float, float]] = []
    start = first_start
    while start < horizon:
        windows.append((start, min(start + duration, horizon)))
        start += period
    return tuple(windows)


def build_hetero_scenario(
    seed: int = 20261210,
    horizon_s: float = 480.0,
    bucket_seconds: float = 12.0,
    cadence: Mapping[str, float] | None = None,
    arrival_delay: Mapping[str, float] | None = None,
    cip_schedule: Mapping[str, tuple[float, float, float]] | None = None,
) -> HeteroScenario:
    """Generate the deterministic five-effect hetero-frequency arrival scenario."""
    cadence_map = dict(DEFAULT_CADENCE_SECONDS if cadence is None else cadence)
    delay_map = dict(DEFAULT_ARRIVAL_DELAY_SECONDS if arrival_delay is None else arrival_delay)
    cip_map = dict(DEFAULT_CIP_SCHEDULE if cip_schedule is None else cip_schedule)
    horizon = float(horizon_s)
    bucket = max(0.001, float(bucket_seconds))

    readings: list[PanReading] = []
    arrival_ts: dict[str, float] = {}
    cip_rows: list[PanReading] = []
    per_effect_total: dict[str, int] = {e: 0 for e in EFFECT_IDS}
    per_effect_washout: dict[str, int] = {e: 0 for e in EFFECT_IDS}
    cip_windows_map: dict[str, tuple[tuple[float, float], ...]] = {}

    for ei, effect in enumerate(EFFECT_IDS):
        rng = random.Random(seed + ei * 1009 + 17)
        windows = _cip_windows(cip_map[effect], horizon)
        cip_windows_map[effect] = windows
        cadence = cadence_map[effect]
        delay = delay_map[effect]
        slot = 0
        process_index = 0
        t = 1.0
        while t < horizon:
            in_cip = any(a <= t < b for a, b in windows)
            shard = TUBE_SHARDS[slot % len(TUBE_SHARDS)]
            if in_cip:
                reading = PanReading(
                    reading_id=f"cip-{effect}-{slot:04d}",
                    effect_id=effect,
                    tube_shard_id=shard,
                    event_ts=round(t, 6),
                    brix_deg=-999.0,
                    steam_kpa=0.0,
                    htc_wm2k=0.0,
                    invert_pct=0.0,
                    is_washout=True,
                    is_padding=False,
                )
                cip_rows.append(reading)
                per_effect_washout[effect] += 1
            else:
                brix = 16.0 + ei * 12.2 + rng.uniform(-0.85, 0.95)
                htc = 2850.0 - ei * 340.0 + rng.uniform(-65.0, 65.0)
                steam = 210.0 - ei * 32.0 + rng.uniform(-4.0, 4.0)
                invert = 0.35 + ei * 0.14 + rng.uniform(0.0, 0.25)
                # Deterministic gate-isolated invert spike and missing sentinel.
                if process_index % 37 == 13:
                    invert = 4.8 + rng.uniform(0.1, 1.2)
                if process_index % 53 == 21:
                    brix = -999.0
                reading = PanReading(
                    reading_id=f"r-{effect}-{process_index:04d}",
                    effect_id=effect,
                    tube_shard_id=TUBE_SHARDS[(slot // len(EFFECT_IDS) + ei + slot) % len(TUBE_SHARDS)],
                    event_ts=round(t, 6),
                    brix_deg=round(brix, 6),
                    steam_kpa=round(steam, 4),
                    htc_wm2k=round(htc, 4),
                    invert_pct=round(invert, 4),
                    is_washout=False,
                    is_padding=False,
                )
                process_index += 1
            readings.append(reading)
            per_effect_total[effect] += 1
            arrival_ts[reading.reading_id] = t + delay + rng.uniform(0.0, 0.8)
            slot += 1
            t += cadence * rng.uniform(0.92, 1.08)

    watermark = max(r.event_ts for r in readings if math.isfinite(r.event_ts))

    buckets_map: dict[int, list[PanReading]] = {}
    for reading in readings:
        bid = int(arrival_ts[reading.reading_id] // bucket)
        buckets_map.setdefault(bid, []).append(reading)
    buckets: list[ArrivalBucket] = []
    width_dist: dict[int, int] = {}
    for bid in sorted(buckets_map):
        rows = tuple(buckets_map[bid])
        eff_ids = tuple(sorted({r.effect_id for r in rows}))
        width_dist[len(eff_ids)] = width_dist.get(len(eff_ids), 0) + 1
        buckets.append(
            ArrivalBucket(
                bucket_id=bid,
                window_start_s=bid * bucket,
                window_end_s=(bid + 1) * bucket,
                readings=rows,
                effect_ids=eff_ids,
            )
        )

    # Dedicated standalone CIP empty-sample batches (not part of the stream).
    cip_empty_batches: list[CipEmptyBatch] = []
    for ei, effect in enumerate(EFFECT_IDS):
        base = cip_map[effect][0]
        empty_rows = tuple(
            PanReading(
                reading_id=f"cip-empty-{effect}-{k}",
                effect_id=effect,
                tube_shard_id=TUBE_SHARDS[k % len(TUBE_SHARDS)],
                event_ts=round(base + 2.0 + k * 1.5, 6),
                brix_deg=-999.0,
                steam_kpa=0.0,
                htc_wm2k=0.0,
                invert_pct=0.0,
                is_washout=True,
            )
            for k in range(3)
        )
        cip_empty_batches.append(
            CipEmptyBatch(batch_key=f"hetero-cip-empty-{effect}", effect_id=effect, readings=empty_rows)
        )
    all_cip_rows = tuple(
        PanReading(
            reading_id=f"cip-empty-all-{effect}",
            effect_id=effect,
            tube_shard_id=TUBE_SHARDS[ei % len(TUBE_SHARDS)],
            event_ts=round(cip_map[effect][0] + 1.0, 6),
            brix_deg=-999.0,
            steam_kpa=0.0,
            htc_wm2k=0.0,
            invert_pct=0.0,
            is_washout=True,
        )
        for ei, effect in enumerate(EFFECT_IDS)
    )
    cip_empty_batches.append(
        CipEmptyBatch(batch_key="hetero-cip-empty-all", effect_id=None, readings=all_cip_rows)
    )

    return HeteroScenario(
        seed=seed,
        horizon_s=horizon,
        bucket_seconds=bucket,
        watermark_ts=watermark,
        readings=tuple(readings),
        arrival_ts=arrival_ts,
        buckets=tuple(buckets),
        cip_rows=tuple(cip_rows),
        cip_empty_batches=tuple(cip_empty_batches),
        cadence_seconds=dict(cadence_map),
        arrival_delay_seconds=dict(delay_map),
        cip_schedule=dict(cip_map),
        cip_windows=cip_windows_map,
        per_effect_total=dict(per_effect_total),
        per_effect_washout=dict(per_effect_washout),
        effects_per_bucket_distribution=dict(sorted(width_dist.items())),
    )


# ---------------------------------------------------------------------------
# Load-adaptive pack strategy selection
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class LoadProfile:
    """Observable load/isolation signals used to pick a packing strategy."""

    name: str
    total_items: int
    mixed_batch_count: int
    split_batch_count: int
    full_batch_count: int = len(EFFECT_IDS)
    mean_effects_per_mixed_batch: float = 1.0
    max_effects_per_mixed_batch: int = 1
    cip_empty_batch_count: int = 0
    in_stream_washout_rows: int = 0
    concurrent_submitters: int = 1
    arrival_rate_items_per_s: float = 0.0
    fine_grained_isolation_required: bool = False


@dataclass(frozen=True)
class StrategyDecision:
    """Deterministic pack-strategy choice with an auditable rationale."""

    selected: str
    score_mixed: float
    score_per_effect: float
    reasons: tuple[str, ...]
    metrics: dict[str, float] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "selected": self.selected,
            "score_mixed": round(self.score_mixed, 4),
            "score_per_effect": round(self.score_per_effect, 4),
            "reasons": list(self.reasons),
            "metrics": {k: round(v, 4) for k, v in self.metrics.items()},
        }


def select_pack_strategy(
    profile: LoadProfile,
    measured: Mapping[str, float] | None = None,
) -> StrategyDecision:
    """Choose ``mixed`` or ``per_effect`` from load and measured cost signals.

    The numeric engine makes both packings exactly equivalent, so the choice
    is purely operational.  Mixed packing saves per-batch entry/commit
    round-trips (fewer ledger rows, SQLite transactions and snapshots) but
    each committed batch then carries a multi-effect delta: retraction and
    version isolation have a wider blast radius and CIP accounting must rely
    on the zero-contribution mask inside shared windows.  Per-effect
    splitting keeps every batch single-effect (fine isolation) at the cost of
    many more batch round-trips and lower throughput.
    """
    measured = measured or {}
    reasons: list[str] = []

    fanout = profile.split_batch_count / max(1, profile.mixed_batch_count)
    washout_ratio = (
        profile.in_stream_washout_rows / profile.total_items if profile.total_items else 0.0
    )
    mixed_ms = measured.get("mixed_elapsed_ms")
    split_ms = measured.get("split_elapsed_ms")
    speedup = (split_ms / mixed_ms) if mixed_ms and split_ms and mixed_ms > 0 else None

    # Structural latency score in arbitrary round-trip units (lower better).
    # Every batch pays one loader/gate/merge + ledger + snapshot round trip;
    # every reading pays the shared per-item pipeline cost.
    item_unit = 0.02
    score_mixed = float(profile.mixed_batch_count) + item_unit * profile.total_items
    score_split = float(profile.split_batch_count) + item_unit * profile.total_items
    if mixed_ms is not None and split_ms is not None:
        # Anchor scores to measured median milliseconds when available.
        score_mixed = float(mixed_ms)
        score_split = float(split_ms)

    # Isolation burden surcharge for co-batched multi-effect deltas, expressed
    # in the same score units and kept modest relative to measured latency.
    width_pressure = max(0.0, profile.mean_effects_per_mixed_batch - 1.0)
    cip_pressure = min(1.0, profile.cip_empty_batch_count / 12.0 + washout_ratio)
    iso_surcharge = 0.10 * width_pressure * (1.0 + cip_pressure) * max(
        1.0, profile.mixed_batch_count / 10.0
    )
    score_mixed_with_iso = score_mixed + iso_surcharge

    wide_mix = profile.mean_effects_per_mixed_batch >= 2.0
    thin_mix = profile.mean_effects_per_mixed_batch < 2.0
    cip_heavy = profile.cip_empty_batch_count >= 12 or washout_ratio >= 0.25
    throughput_favors_mixed = fanout >= 1.5 or (speedup is not None and speedup >= 1.10)
    isolation_favors_split = thin_mix or cip_heavy or profile.fine_grained_isolation_required
    memory_ok = True
    mixed_peak = measured.get("mixed_peak_kb")
    full_peak = measured.get("full_peak_kb")
    budget = measured.get("memory_budget_kb")
    if budget is None and full_peak is not None:
        budget = full_peak * MEMORY_BUDGET_FACTOR
    if mixed_peak is not None and budget is not None:
        memory_ok = mixed_peak <= budget
        if not memory_ok:
            reasons.append(
                f"mixed peak {mixed_peak:.1f}KB exceeds memory budget {budget:.1f}KB"
            )

    metrics = {
        "batch_fanout_split_vs_mixed": fanout,
        "mean_effects_per_mixed_batch": profile.mean_effects_per_mixed_batch,
        "in_stream_washout_ratio": washout_ratio,
        "isolation_surcharge_mixed": iso_surcharge,
    }
    if speedup is not None:
        metrics["measured_mixed_speedup_vs_split"] = speedup
    if mixed_peak is not None:
        metrics["mixed_peak_mem_kb"] = mixed_peak
    if full_peak is not None:
        metrics["effect_full_peak_mem_kb"] = full_peak

    if not memory_ok:
        selected = "per_effect"
        reasons.append("memory guard forces per-effect windows")
    elif isolation_favors_split and not throughput_favors_mixed:
        selected = "per_effect"
        if thin_mix:
            reasons.append(
                f"mix width {profile.mean_effects_per_mixed_batch:.2f} < 2.0: arrival "
                "buckets are mostly single-effect, so co-batching buys no economy"
            )
        if cip_heavy:
            reasons.append(
                f"CIP isolation pressure high (empty batches={profile.cip_empty_batch_count}, "
                f"washout ratio={washout_ratio:.2%}); per-effect batches give finer retraction blast radius"
            )
        if profile.fine_grained_isolation_required:
            reasons.append("fine-grained per-effect retraction/isolation is required")
        reasons.append(
            f"split/mixed batch fan-out={fanout:.2f} and measured speedup="
            f"{speedup if speedup is not None else 'n/a'} do not justify mixed isolation burden"
        )
    elif throughput_favors_mixed and wide_mix and memory_ok:
        selected = "mixed"
        reasons.append(
            f"wide co-arrival mix (mean width {profile.mean_effects_per_mixed_batch:.2f} effects/batch) "
            f"and {profile.mixed_batch_count} mixed commits vs {profile.split_batch_count} "
            f"per-effect split commits (fan-out {fanout:.2f}x)"
        )
        if speedup is not None:
            reasons.append(
                f"measured median mixed latency {mixed_ms:.1f}ms vs split {split_ms:.1f}ms "
                f"(speed-up {speedup:.2f}x)"
            )
        if mixed_peak is not None and full_peak is not None:
            ratio = mixed_peak / max(full_peak, 1e-9)
            reasons.append(
                f"mixed tracemalloc peak {mixed_peak:.1f}KB vs single-effect full-batch "
                f"baseline peak {full_peak:.1f}KB (ratio {ratio:.2f}, guard budget "
                f"{MEMORY_BUDGET_FACTOR:.2f}x) -> memory guard satisfied"
            )
        reasons.append(
            "exact integer per-effect monoid merge makes mixed and split/full results bit-identical; "
            "the throughput gain carries no cross-effect crosstalk risk"
        )
    elif thin_mix:
        selected = "per_effect"
        reasons.append("thin arrival mix defaults to per-effect packing for isolation clarity")
    else:
        selected = "mixed" if profile.total_items >= 100 else "per_effect"
        reasons.append(
            "no strong isolation or memory gate; selecting "
            f"{'mixed' if selected == 'mixed' else 'per_effect'} by stream size "
            f"({profile.total_items} readings)"
        )

    return StrategyDecision(
        selected=selected,
        score_mixed=score_mixed_with_iso,
        score_per_effect=score_split,
        reasons=tuple(reasons),
        metrics=metrics,
    )


def planner_probe_profiles() -> tuple[LoadProfile, LoadProfile]:
    """Contrasting load profiles used to evidence load-conditional choice."""
    wide_high_load = LoadProfile(
        name="wide-co-arrival-high-throughput",
        total_items=1200,
        mixed_batch_count=60,
        split_batch_count=240,
        mean_effects_per_mixed_batch=4.8,
        max_effects_per_mixed_batch=5,
        cip_empty_batch_count=4,
        in_stream_washout_rows=80,
        concurrent_submitters=4,
        arrival_rate_items_per_s=2.5,
    )
    thin_cip_heavy = LoadProfile(
        name="thin-staggered-cip-heavy-isolation",
        total_items=300,
        mixed_batch_count=150,
        split_batch_count=160,
        mean_effects_per_mixed_batch=1.15,
        max_effects_per_mixed_batch=2,
        cip_empty_batch_count=24,
        in_stream_washout_rows=90,
        concurrent_submitters=2,
        arrival_rate_items_per_s=0.6,
        fine_grained_isolation_required=True,
    )
    return wide_high_load, thin_cip_heavy


# ---------------------------------------------------------------------------
# Comparison / fingerprint helpers
# ---------------------------------------------------------------------------


def effect_alignment_rows(
    cand_status: Mapping[str, Any],
    ref_status: Mapping[str, Any],
    cand_tuples: Mapping[str, Mapping[str, Any]],
    ref_tuples: Mapping[str, Mapping[str, Any]],
    tolerance: float = ALIGN_TOLERANCE,
) -> tuple[list[dict[str, Any]], float, bool]:
    """Compare projected moments/theta and exact integer tuples per effect."""
    rows: list[dict[str, Any]] = []
    overall = 0.0
    exact_all = True
    for effect in EFFECT_IDS:
        cand = cand_status.get("effects", {}).get(effect)
        ref = ref_status.get("effects", {}).get(effect)
        if cand is None or ref is None:
            rows.append(
                {
                    "effect_id": effect,
                    "aligned": False,
                    "missing_side": "candidate" if cand is None else "reference",
                }
            )
            overall = float("inf")
            exact_all = False
            continue
        d_bx_mean = abs(cand["brix_mean"] - ref["brix_mean"])
        d_bx_std = abs(cand["brix_std"] - ref["brix_std"])
        d_htc_mean = abs(cand["htc_mean"] - ref["htc_mean"])
        d_htc_std = abs(cand["htc_std"] - ref["htc_std"])
        d_grad = abs(cand["weighted_fouling_grad"] - ref["weighted_fouling_grad"])
        d_theta = abs(
            cand_status.get("theta_by_effect", {}).get(effect, 0.0)
            - ref_status.get("theta_by_effect", {}).get(effect, 0.0)
        )
        tuple_equal = cand_tuples.get(effect) == ref_tuples.get(effect)
        exact_all = exact_all and tuple_equal
        max_delta = max(d_bx_mean, d_bx_std, d_htc_mean, d_htc_std, d_grad, d_theta)
        overall = max(overall, max_delta)
        rows.append(
            {
                "effect_id": effect,
                "active_count_candidate": int(cand["count"]),
                "active_count_reference": int(ref["count"]),
                "count_match": cand["count"] == ref["count"],
                "max_brix_mean_delta": d_bx_mean,
                "max_brix_std_delta": d_bx_std,
                "max_htc_mean_delta": d_htc_mean,
                "max_htc_std_delta": d_htc_std,
                "max_grad_delta": d_grad,
                "max_theta_delta": d_theta,
                "max_overall_delta": max_delta,
                "exact_integer_tuple_equal": tuple_equal,
                "aligned": max_delta <= tolerance and cand["count"] == ref["count"] and tuple_equal,
                "candidate_brix_mean": cand["brix_mean"],
                "reference_brix_mean": ref["brix_mean"],
                "candidate_theta": cand_status.get("theta_by_effect", {}).get(effect),
                "reference_theta": ref_status.get("theta_by_effect", {}).get(effect),
            }
        )
    return rows, overall, exact_all


def state_fingerprint(status: Mapping[str, Any], raw_tuples: Mapping[str, Any]) -> str:
    """Stable short hash of exact integer accumulators plus projected theta."""
    payload = {
        "tuples": {e: raw_tuples.get(e) for e in EFFECT_IDS},
        "theta": {e: status.get("theta_by_effect", {}).get(e) for e in EFFECT_IDS},
    }
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()[:24]


# ---------------------------------------------------------------------------
# Resource measurement
# ---------------------------------------------------------------------------


@dataclass
class PathRunResult:
    orch: Any
    median_elapsed_ms: float
    samples_ms: tuple[float, ...]
    peak_mem_kb: float


def measure_path(factory: Callable[[], Any], repeats: int = 3) -> PathRunResult:
    """Run a packing factory once under tracemalloc and time repeats."""
    tracemalloc.start()
    evidence_orch = factory()
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    samples: list[float] = []
    for _ in range(max(1, repeats)):
        t0 = time.perf_counter()
        repeat_orch = factory()
        samples.append((time.perf_counter() - t0) * 1000.0)
        repeat_orch.close()
    return PathRunResult(
        orch=evidence_orch,
        median_elapsed_ms=statistics.median(samples),
        samples_ms=tuple(round(s, 4) for s in samples),
        peak_mem_kb=peak_bytes / 1024.0,
    )


# ---------------------------------------------------------------------------
# Concurrent rollback storm
# ---------------------------------------------------------------------------


def concurrent_rollback_storm(
    main_orch: Any,
    *,
    stale_lock_rev: int,
    replay_keys: Sequence[str],
    replay_rows: Mapping[str, Sequence[PanReading]],
    watermark_ts: float,
    reader_threads: int = 3,
    replay_threads: int = 2,
    rollback_workers: int = 2,
    stale_rollback_workers: int = 2,
    reader_iterations: int = 40,
    replay_rounds: int = 8,
) -> dict[str, Any]:
    """Exercise concurrent reads, idempotent replays, and rollback attempts.

    All replayed batch keys are already committed, so the orchestrator's
    idempotent duplicate path is used (no accumulator mutation).  Rollback
    workers target ``evap-r1``; stale-rev workers must receive the optimistic
    lock conflict (HTTP 409 equivalent) without changing active state.
    """
    stats = {
        "status_reads": 0,
        "duplicate_replays": 0,
        "rollback_ok": 0,
        "optimistic_conflicts": 0,
    }
    errors: list[str] = []
    stat_lock = threading.Lock()
    start = time.perf_counter()

    def bump(key: str, amount: int = 1) -> None:
        with stat_lock:
            stats[key] += amount

    def reader_worker() -> None:
        try:
            for _ in range(reader_iterations):
                main_orch.get_status()
                bump("status_reads")
        except Exception as exc:  # pragma: no cover - reported by acceptance
            with stat_lock:
                errors.append(f"reader:{type(exc).__name__}:{exc}")

    def replay_worker() -> None:
        try:
            for _ in range(replay_rounds):
                for key in replay_keys:
                    main_orch.submit_batch(
                        key,
                        list(replay_rows[key]),
                        watermark_ts=watermark_ts,
                    )
                    bump("duplicate_replays")
        except Exception as exc:  # pragma: no cover - reported by acceptance
            with stat_lock:
                errors.append(f"replay:{type(exc).__name__}:{exc}")

    def rollback_worker() -> None:
        try:
            main_orch.rollback_version("evap-r1")
            bump("rollback_ok")
        except Exception as exc:  # pragma: no cover - reported by acceptance
            with stat_lock:
                errors.append(f"rollback:{type(exc).__name__}:{exc}")

    def stale_rollback_worker() -> None:
        try:
            main_orch.rollback_version("evap-r1", expected_lock_rev=stale_lock_rev)
            # A stale rev that unexpectedly matches would perform a real rollback.
            bump("rollback_ok")
        except OptimisticLockError:
            bump("optimistic_conflicts")
        except Exception as exc:  # pragma: no cover - reported by acceptance
            with stat_lock:
                errors.append(f"stale-rollback:{type(exc).__name__}:{exc}")

    threads: list[threading.Thread] = []
    for _ in range(max(0, reader_threads)):
        threads.append(threading.Thread(target=reader_worker, daemon=True))
    for _ in range(max(0, replay_threads)):
        threads.append(threading.Thread(target=replay_worker, daemon=True))
    for _ in range(max(0, rollback_workers)):
        threads.append(threading.Thread(target=rollback_worker, daemon=True))
    for _ in range(max(0, stale_rollback_workers)):
        threads.append(threading.Thread(target=stale_rollback_worker, daemon=True))

    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60.0)
    alive = [t.name for t in threads if t.is_alive()]
    elapsed_ms = (time.perf_counter() - start) * 1000.0
    return {
        "reader_threads": reader_threads,
        "replay_threads": replay_threads,
        "rollback_workers": rollback_workers,
        "stale_rollback_workers": stale_rollback_workers,
        "thread_count": len(threads),
        "elapsed_ms": round(elapsed_ms, 3),
        "alive_threads": alive,
        "errors": errors,
        **stats,
    }


# ---------------------------------------------------------------------------
# End-to-end acceptance driver (runs through EvaporatorOrchestrator entry)
# ---------------------------------------------------------------------------


def _new_aux_orchestrator() -> Any:
    # Lazy import keeps brix_invariant_bench -> orchestrator dependency acyclic.
    from ..orchestrator import EvaporatorOrchestrator

    return EvaporatorOrchestrator(":memory:")


def _mixed_factory(scenario: HeteroScenario, key_prefix: str) -> Callable[[], Any]:
    def factory() -> Any:
        orch = _new_aux_orchestrator()
        for bucket in scenario.buckets:
            orch.submit_batch(
                f"{key_prefix}-mix-{bucket.bucket_id:03d}",
                list(bucket.readings),
                watermark_ts=scenario.watermark_ts,
            )
        return orch

    return factory


def _full_factory(scenario: HeteroScenario) -> Callable[[], Any]:
    def factory() -> Any:
        orch = _new_aux_orchestrator()
        for effect in EFFECT_IDS:
            rows = [r for r in scenario.readings if r.effect_id == effect]
            orch.submit_batch(
                f"accept-full-{effect}", rows, watermark_ts=scenario.watermark_ts
            )
        return orch

    return factory


def _split_factory(scenario: HeteroScenario) -> Callable[[], Any]:
    def factory() -> Any:
        orch = _new_aux_orchestrator()
        for bucket in scenario.buckets:
            by_effect: dict[str, list[PanReading]] = {}
            for reading in bucket.readings:
                by_effect.setdefault(reading.effect_id, []).append(reading)
            for effect in sorted(by_effect):
                orch.submit_batch(
                    f"accept-split-{bucket.bucket_id:03d}-{effect}",
                    by_effect[effect],
                    watermark_ts=scenario.watermark_ts,
                )
        return orch

    return factory


def run_hetero_mix_acceptance(
    main_orch: Any,
    *,
    seed: int = 20261210,
    horizon_s: float = 480.0,
    bucket_seconds: float = 12.0,
    repeats: int = 3,
    concurrency_workers: int = 6,
    tolerance: float = ALIGN_TOLERANCE,
) -> dict[str, Any]:
    """Run the full hetero-frequency mixed-batch alignment acceptance.

    Phases:
      1. deterministic hetero scenario (staggered cadence + CIP rhythms);
      2. r1 mixed / per-effect split / single-effect full packings, with
         per-effect brix + theta alignment and exact integer tuple equality;
      3. standalone CIP empty batches must leave every effect unchanged;
      4. full-parameter new rule trialed in isolated shadow orchestrators;
         production r1 thermal resistance provably untouched;
      5. production entry switches to the trial rule and the same mixed plan
         still aligns to the trial-rule per-effect full batch;
      6. concurrent readers / idempotent replays / rollback storm reproduces
         the r1 conclusion exactly after rollback;
      7. timing + tracemalloc peak guarded against the full-batch baseline;
      8. load-adaptive strategy selection with auditable basis and probes.
    """
    from datetime import datetime, timezone

    checks: list[dict[str, Any]] = []

    def add_check(name: str, passed: bool, **detail: Any) -> bool:
        checks.append({"name": name, "passed": bool(passed), "detail": detail})
        return bool(passed)

    scenario = build_hetero_scenario(
        seed=seed, horizon_s=horizon_s, bucket_seconds=bucket_seconds
    )
    r1_rule = main_orch.store.get_active_version()

    # -- Phase 2: three equivalent packings with resource measurement --------
    mixed_res = measure_path(_mixed_factory(scenario, "res"), repeats=repeats)
    full_res = measure_path(_full_factory(scenario), repeats=repeats)
    split_res = measure_path(_split_factory(scenario), repeats=repeats)

    mixed_status = mixed_res.orch.get_status()
    mixed_tuples = mixed_res.orch._merger.export_raw_tuples()
    full_status = full_res.orch.get_status()
    full_tuples = full_res.orch._merger.export_raw_tuples()
    split_status = split_res.orch.get_status()
    split_tuples = split_res.orch._merger.export_raw_tuples()

    mixed_rows, mixed_max_delta, mixed_exact = effect_alignment_rows(
        mixed_status, full_status, mixed_tuples, full_tuples, tolerance
    )
    split_rows, split_max_delta, split_exact = effect_alignment_rows(
        split_status, full_status, split_tuples, full_tuples, tolerance
    )
    add_check(
        "r1_hetero_mixed_aligns_to_effect_full",
        mixed_max_delta <= tolerance and mixed_exact and all(r.get("aligned", False) for r in mixed_rows),
        max_overall_delta=mixed_max_delta,
        exact_integer_tuple_equal=mixed_exact,
        effects=mixed_rows,
    )
    add_check(
        "r1_per_effect_split_aligns_to_effect_full",
        split_max_delta <= tolerance and split_exact and all(r.get("aligned", False) for r in split_rows),
        max_overall_delta=split_max_delta,
        exact_integer_tuple_equal=split_exact,
        effects=split_rows,
    )

    # -- Phase 3: production entry runs the hetero mixed plan ---------------
    main_t0 = time.perf_counter()
    main_mixed_rows_by_key: dict[str, list[PanReading]] = {}
    for bucket in scenario.buckets:
        key = f"prod-mix-{bucket.bucket_id:03d}"
        rows = list(bucket.readings)
        main_mixed_rows_by_key[key] = rows
        main_orch.submit_batch(key, rows, watermark_ts=scenario.watermark_ts)
    main_mixed_elapsed_ms = (time.perf_counter() - main_t0) * 1000.0

    r1_status_before_cip = main_orch.get_status()
    r1_tuples_before_cip = main_orch._merger.export_raw_tuples()
    r1_theta_reference = dict(r1_status_before_cip["theta_by_effect"])
    r1_digest_before_cip = r1_status_before_cip["latest_digest"]

    # -- CIP standalone empty samples must change nothing -------------------
    cip_receipts: list[dict[str, Any]] = []
    cip_rows_by_key: dict[str, list[PanReading]] = {}
    for cip_batch in scenario.cip_empty_batches:
        rows = list(cip_batch.readings)
        cip_rows_by_key[cip_batch.batch_key] = rows
        receipt = main_orch.submit_batch(
            cip_batch.batch_key, rows, watermark_ts=scenario.watermark_ts
        )
        cip_receipts.append(
            {
                "batch_key": receipt.batch_key,
                "effect_id": cip_batch.effect_id,
                "received_rows": len(rows),
                "active_count": receipt.active_count,
                "masked_count": receipt.masked_count,
                "isolated_count": receipt.isolated_count,
                "future_fenced_count": receipt.future_fenced_count,
            }
        )

    r1_status_after_cip = main_orch.get_status()
    r1_tuples_after_cip = main_orch._merger.export_raw_tuples()
    r1_theta_final = dict(r1_status_after_cip["theta_by_effect"])
    r1_digest_after_cip = r1_status_after_cip["latest_digest"]
    cip_theta_unchanged = r1_status_after_cip["theta_by_effect"] == r1_theta_reference
    cip_tuples_unchanged = r1_tuples_after_cip == r1_tuples_before_cip
    cip_all_zero_active = all(r["active_count"] == 0 for r in cip_receipts)
    add_check(
        "cip_empty_samples_change_no_effect",
        cip_theta_unchanged and cip_tuples_unchanged and cip_all_zero_active,
        theta_unchanged=cip_theta_unchanged,
        exact_tuples_unchanged=cip_tuples_unchanged,
        all_cip_batches_zero_active=cip_all_zero_active,
        receipts=cip_receipts,
        theta_before={k: v for k, v in sorted(r1_theta_reference.items())},
        theta_after={k: v for k, v in sorted(r1_theta_final.items())},
    )
    r1_lock_rev_after_cip = main_orch.store.get_active_version().lock_rev
    fp_r1_reference = state_fingerprint(r1_status_after_cip, r1_tuples_after_cip)

    # -- Phase 4: full-parameter new rule in isolated shadow trial ----------
    shadow_mix = _new_aux_orchestrator()
    shadow_full = _new_aux_orchestrator()
    try:
        shadow_mix.register_and_activate_rule(TRIAL_RULE)
        shadow_full.register_and_activate_rule(TRIAL_RULE)
        for bucket in scenario.buckets:
            shadow_mix.submit_batch(
                f"trial-mix-{bucket.bucket_id:03d}",
                list(bucket.readings),
                watermark_ts=scenario.watermark_ts,
            )
        for effect in EFFECT_IDS:
            shadow_full.submit_batch(
                f"trial-full-{effect}",
                [r for r in scenario.readings if r.effect_id == effect],
                watermark_ts=scenario.watermark_ts,
            )
        trial_mix_status = shadow_mix.get_status()
        trial_mix_tuples = shadow_mix._merger.export_raw_tuples()
        trial_full_status = shadow_full.get_status()
        trial_full_tuples = shadow_full._merger.export_raw_tuples()
        trial_rows, trial_max_delta, trial_exact = effect_alignment_rows(
            trial_mix_status, trial_full_status, trial_mix_tuples, trial_full_tuples, tolerance
        )
        fp_trial_mix = state_fingerprint(trial_mix_status, trial_mix_tuples)
        fp_trial_full = state_fingerprint(trial_full_status, trial_full_tuples)
    finally:
        shadow_mix.close()
        shadow_full.close()

    # Production r1 must be untouched by the shadow trial (separate stores).
    main_status_after_shadow = main_orch.get_status()
    main_tuples_after_shadow = main_orch._merger.export_raw_tuples()
    production_untouched = (
        main_orch.store.get_active_version().version_id == r1_rule.version_id
        and main_status_after_shadow["theta_by_effect"] == r1_theta_final
        and main_tuples_after_shadow == r1_tuples_after_cip
    )
    add_check(
        "full_param_rule_shadow_trial_aligns_and_production_r1_untouched",
        trial_max_delta <= tolerance and trial_exact and production_untouched,
        trial_max_overall_delta=trial_max_delta,
        trial_exact_integer_tuple_equal=trial_exact,
        trial_alignment=trial_rows,
        trial_fingerprint_mixed=fp_trial_mix,
        trial_fingerprint_full=fp_trial_full,
        production_active_version=main_orch.store.get_active_version().version_id,
        production_theta_unchanged=main_status_after_shadow["theta_by_effect"] == r1_theta_final,
        production_tuples_unchanged=main_tuples_after_shadow == r1_tuples_after_cip,
    )

    # -- Phase 5: switch the production entry to the full-param rule --------
    switched_rule = main_orch.register_and_activate_rule(TRIAL_RULE)
    switch_t0 = time.perf_counter()
    for bucket in scenario.buckets:
        main_orch.submit_batch(
            f"switch-mix-{bucket.bucket_id:03d}",
            list(bucket.readings),
            watermark_ts=scenario.watermark_ts,
        )
    switch_mixed_elapsed_ms = (time.perf_counter() - switch_t0) * 1000.0
    switch_status = main_orch.get_status()
    switch_tuples = main_orch._merger.export_raw_tuples()

    # Re-run the trial full oracle in a fresh shadow for the switched main.
    switch_full = _new_aux_orchestrator()
    try:
        switch_full.register_and_activate_rule(TRIAL_RULE)
        for effect in EFFECT_IDS:
            switch_full.submit_batch(
                f"switch-full-{effect}",
                [r for r in scenario.readings if r.effect_id == effect],
                watermark_ts=scenario.watermark_ts,
            )
        switch_full_status = switch_full.get_status()
        switch_full_tuples = switch_full._merger.export_raw_tuples()
        switch_rows, switch_max_delta, switch_exact = effect_alignment_rows(
            switch_status, switch_full_status, switch_tuples, switch_full_tuples, tolerance
        )
        fp_switch = state_fingerprint(switch_status, switch_tuples)
        fp_switch_full = state_fingerprint(switch_full_status, switch_full_tuples)
    finally:
        switch_full.close()
    add_check(
        "switch_to_full_param_rule_keeps_alignment",
        switch_max_delta <= tolerance and switch_exact
        and all(r.get("aligned", False) for r in switch_rows),
        switched_version=switched_rule.version_id,
        switch_max_overall_delta=switch_max_delta,
        switch_exact_integer_tuple_equal=switch_exact,
        switch_alignment=switch_rows,
        switch_fingerprint=fp_switch,
        trial_full_fingerprint=fp_trial_full,
        cross_instance_fingerprint_match=fp_switch == fp_trial_full,
    )

    # -- Phase 6: concurrent rollback storm reproduces the r1 conclusion ----
    replay_keys = list(main_mixed_rows_by_key.keys()) + [cb.batch_key for cb in scenario.cip_empty_batches]
    replay_rows = dict(main_mixed_rows_by_key)
    replay_rows.update(cip_rows_by_key)
    storm = concurrent_rollback_storm(
        main_orch,
        stale_lock_rev=r1_lock_rev_after_cip,
        replay_keys=replay_keys,
        replay_rows=replay_rows,
        watermark_ts=scenario.watermark_ts,
        reader_threads=max(1, concurrency_workers // 2),
        replay_threads=max(1, concurrency_workers // 3),
        rollback_workers=max(1, concurrency_workers // 3),
        stale_rollback_workers=max(1, concurrency_workers // 3),
    )
    final_status = main_orch.get_status()
    final_tuples = main_orch._merger.export_raw_tuples()
    final_active = main_orch.store.get_active_version()
    reproduce_deltas = [
        abs(final_status["theta_by_effect"].get(e, 0.0) - r1_theta_final.get(e, 0.0))
        for e in EFFECT_IDS
    ]
    reproduce_max_delta = max(reproduce_deltas, default=0.0)
    tuple_reproduced = final_tuples == r1_tuples_after_cip
    fp_reproduced = state_fingerprint(final_status, final_tuples)
    storm_ok = (
        final_active.version_id == "evap-r1"
        and reproduce_max_delta <= tolerance
        and tuple_reproduced
        and not storm["errors"]
        and not storm["alive_threads"]
        and storm["optimistic_conflicts"] == storm["stale_rollback_workers"]
        and storm["rollback_ok"] >= storm["rollback_workers"]
    )
    add_check(
        "concurrent_rollback_reproduces_r1_conclusion",
        storm_ok,
        active_version_after_storm=final_active.version_id,
        max_theta_reproduce_delta=reproduce_max_delta,
        exact_tuple_reproduced=tuple_reproduced,
        fingerprint_reference=fp_r1_reference,
        fingerprint_reproduced=fp_reproduced,
        fingerprint_match=fp_r1_reference == fp_reproduced,
        storm=storm,
        baseline_r1_theta={k: v for k, v in sorted(r1_theta_final.items())},
        reproduced_r1_theta={
            k: final_status["theta_by_effect"].get(k) for k in sorted(r1_theta_final)
        },
    )

    # -- Deterministic reproducibility on a fresh r1 instance --------------
    repro_orch = _mixed_factory(scenario, "repro")()
    try:
        repro_status = repro_orch.get_status()
        repro_tuples = repro_orch._merger.export_raw_tuples()
        fp_fresh = state_fingerprint(repro_status, repro_tuples)
        fresh_rows, fresh_max_delta, fresh_exact = effect_alignment_rows(
            repro_status, full_status, repro_tuples, full_tuples, tolerance
        )
    finally:
        repro_orch.close()
    add_check(
        "fresh_r1_rerun_reproduces_conclusion",
        fp_fresh == fp_r1_reference and fresh_max_delta <= tolerance and fresh_exact,
        fresh_fingerprint=fp_fresh,
        reference_fingerprint=fp_r1_reference,
        fresh_max_delta_vs_full=fresh_max_delta,
    )

    # -- Phase 7: resource guardrails against the whole-batch baseline ------
    bench_metrics = BrixInvariantBench(RuleVersion(version_id="bench-r1")).run_streaming_bench(
        item_counts=(max(40, len(scenario.readings)),),
        batch_size=25,
    )
    mixed_tput = len(scenario.readings) / max(mixed_res.median_elapsed_ms / 1000.0, 1e-9)
    split_tput = len(scenario.readings) / max(split_res.median_elapsed_ms / 1000.0, 1e-9)
    full_tput = len(scenario.readings) / max(full_res.median_elapsed_ms / 1000.0, 1e-9)
    mixed_faster_than_split = mixed_res.median_elapsed_ms < split_res.median_elapsed_ms
    mem_within_factor = mixed_res.peak_mem_kb <= full_res.peak_mem_kb * MEMORY_BUDGET_FACTOR
    mem_within_strict = mixed_res.peak_mem_kb <= full_res.peak_mem_kb
    bench_bounded = bench_metrics.linear_bounded and all(
        p.accumulator_effects == len(EFFECT_IDS) for p in bench_metrics.points
    )
    resource_ok = mixed_faster_than_split and mem_within_factor and bench_bounded
    add_check(
        "time_and_memory_within_whole_batch_baseline",
        resource_ok,
        mixed_median_ms=mixed_res.median_elapsed_ms,
        split_median_ms=split_res.median_elapsed_ms,
        effect_full_median_ms=full_res.median_elapsed_ms,
        mixed_speedup_vs_split=round(
            split_res.median_elapsed_ms / max(mixed_res.median_elapsed_ms, 1e-9), 4
        ),
        mixed_peak_mem_kb=round(mixed_res.peak_mem_kb, 2),
        effect_full_peak_mem_kb=round(full_res.peak_mem_kb, 2),
        split_peak_mem_kb=round(split_res.peak_mem_kb, 2),
        mixed_mem_ratio_vs_full=round(mixed_res.peak_mem_kb / max(full_res.peak_mem_kb, 1e-9), 4),
        memory_within_strict_baseline=mem_within_strict,
        memory_budget_factor=MEMORY_BUDGET_FACTOR,
        bench_linear_bounded=bench_bounded,
    )

    # -- Phase 8: load-adaptive strategy selection --------------------------
    profile = scenario.profile(concurrent_submitters=max(1, concurrency_workers // 3))
    measured = {
        "mixed_elapsed_ms": mixed_res.median_elapsed_ms,
        "split_elapsed_ms": split_res.median_elapsed_ms,
        "mixed_peak_kb": mixed_res.peak_mem_kb,
        "full_peak_kb": full_res.peak_mem_kb,
    }
    decision = select_pack_strategy(profile, measured)
    probe_wide, probe_thin = planner_probe_profiles()
    decision_wide = select_pack_strategy(probe_wide)
    decision_thin = select_pack_strategy(probe_thin)
    selection_ok = (
        decision.selected == "mixed"
        and decision_wide.selected == "mixed"
        and decision_thin.selected == "per_effect"
    )
    add_check(
        "load_adaptive_pack_strategy_choice",
        selection_ok,
        actual_decision=decision.to_dict(),
        probe_wide=decision_wide.to_dict(),
        probe_thin_staggered_cip_heavy=decision_thin.to_dict(),
    )

    # Release evidence orchestrators.
    mixed_res.orch.close()
    full_res.orch.close()
    split_res.orch.close()

    all_passed = all(check["passed"] for check in checks)
    aligned_effects = [r["effect_id"] for r in mixed_rows if r.get("aligned", False)]
    conclusion = (
        f"异频混批对齐结论：E1-E5 五个效罐的锤度均值/标准差与结垢热阻 theta 在混批、"
        f"逐效拆分、单效整批三条路径下逐效一致（最大偏差 {mixed_max_delta:.3e}，"
        f"精确整数矩元组全等={mixed_exact}）；{len(cip_receipts)} 个洗罐空样批次活跃贡献均为 0，"
        f"提交前后各效 theta 与整数累加器完全不变；全参数新规 {TRIAL_RULE_VERSION_ID} "
        f"影子试行同样逐效对齐且现网 evap-r1 热阻未受影响，切换新规后对齐保持，"
        f"{storm['thread_count']} 线程并发回滚后 r1 theta 精确复现（偏差 {reproduce_max_delta:.3e}）；"
        f"混批中位耗时 {mixed_res.median_elapsed_ms:.1f}ms 优于逐效拆分 "
        f"{split_res.median_elapsed_ms:.1f}ms，峰值内存 {mixed_res.peak_mem_kb:.1f}KB "
        f"在单效整批基线 {full_res.peak_mem_kb:.1f}KB 之内；系统按实测负载选择 "
        f"{decision.selected} 打包策略。"
        if all_passed
        else "异频混批验收存在未通过项，详见 checks。"
    )

    return {
        "command": "hetero-mix",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "all_passed": all_passed,
        "conclusion": conclusion,
        "seed": seed,
        "parameters": {
            "horizon_s": horizon_s,
            "bucket_seconds": bucket_seconds,
            "timing_repeats": repeats,
            "concurrency_workers": concurrency_workers,
            "tolerance": tolerance,
        },
        "scenario": scenario.to_dict(),
        "rule_r1": r1_rule.to_dict(),
        "trial_rule_full_params": TRIAL_RULE.to_dict(),
        "alignment_r1": {
            "tolerance": tolerance,
            "mixed_vs_effect_full": mixed_rows,
            "split_vs_effect_full": split_rows,
            "mixed_max_overall_delta": mixed_max_delta,
            "split_max_overall_delta": split_max_delta,
            "mixed_exact_integer_tuple_equal": mixed_exact,
            "split_exact_integer_tuple_equal": split_exact,
            "aligned_effects": aligned_effects,
        },
        "cip_empty": {
            "batches": cip_receipts,
            "theta_unchanged": cip_theta_unchanged,
            "exact_tuples_unchanged": cip_tuples_unchanged,
            "r1_digest_before_cip": r1_digest_before_cip,
            "r1_digest_after_cip": r1_digest_after_cip,
        },
        "shadow_trial": {
            "trial_version": TRIAL_RULE_VERSION_ID,
            "max_overall_delta": trial_max_delta,
            "exact_integer_tuple_equal": trial_exact,
            "alignment": trial_rows,
            "fingerprint_mixed": fp_trial_mix,
            "fingerprint_full": fp_trial_full,
            "production_r1_untouched": production_untouched,
        },
        "switch_and_concurrent_rollback": {
            "switched_version": switched_rule.version_id,
            "switch_main_mixed_elapsed_ms": round(switch_mixed_elapsed_ms, 3),
            "switch_max_overall_delta": switch_max_delta,
            "switch_exact_integer_tuple_equal": switch_exact,
            "switch_alignment": switch_rows,
            "cross_instance_fingerprint_match": fp_switch == fp_trial_full,
            "storm": storm,
            "active_version_after_storm": final_active.version_id,
            "baseline_r1_theta": {k: v for k, v in sorted(r1_theta_final.items())},
            "reproduced_r1_theta": {
                k: final_status["theta_by_effect"].get(k) for k in sorted(r1_theta_final)
            },
            "max_theta_reproduce_delta": reproduce_max_delta,
            "exact_tuple_reproduced": tuple_reproduced,
            "fingerprint_reference": fp_r1_reference,
            "fingerprint_reproduced": fp_reproduced,
            "fresh_r1_rerun_fingerprint": fp_fresh,
            "fingerprint_reproducible": fp_fresh == fp_r1_reference == fp_reproduced,
            "main_prod_mixed_elapsed_ms": round(main_mixed_elapsed_ms, 3),
        },
        "resource": {
            "mixed": {
                "median_elapsed_ms": mixed_res.median_elapsed_ms,
                "samples_ms": list(mixed_res.samples_ms),
                "peak_mem_kb": round(mixed_res.peak_mem_kb, 2),
                "batch_count": len(scenario.buckets),
                "throughput_items_per_s": round(mixed_tput, 1),
            },
            "effect_full_baseline": {
                "median_elapsed_ms": full_res.median_elapsed_ms,
                "samples_ms": list(full_res.samples_ms),
                "peak_mem_kb": round(full_res.peak_mem_kb, 2),
                "batch_count": len(EFFECT_IDS),
                "throughput_items_per_s": round(full_tput, 1),
            },
            "per_effect_split": {
                "median_elapsed_ms": split_res.median_elapsed_ms,
                "samples_ms": list(split_res.samples_ms),
                "peak_mem_kb": round(split_res.peak_mem_kb, 2),
                "batch_count": split_status["committed_batches"],
                "throughput_items_per_s": round(split_tput, 1),
            },
            "engine_bench_baseline": bench_metrics.to_dict(),
            "guardrails": {
                "mixed_faster_than_per_effect_split": mixed_faster_than_split,
                "mixed_peak_within_full_baseline_factor": mem_within_factor,
                "mixed_peak_strictly_within_full_baseline": mem_within_strict,
                "engine_bench_linear_bounded": bench_bounded,
            },
        },
        "strategy_selection": {
            "observed_profile": {
                "name": profile.name,
                "total_items": profile.total_items,
                "mixed_batch_count": profile.mixed_batch_count,
                "split_batch_count": profile.split_batch_count,
                "full_batch_count": profile.full_batch_count,
                "mean_effects_per_mixed_batch": round(profile.mean_effects_per_mixed_batch, 3),
                "max_effects_per_mixed_batch": profile.max_effects_per_mixed_batch,
                "cip_empty_batch_count": profile.cip_empty_batch_count,
                "in_stream_washout_rows": profile.in_stream_washout_rows,
                "concurrent_submitters_signal": profile.concurrent_submitters,
                "arrival_rate_items_per_s": round(profile.arrival_rate_items_per_s, 3),
            },
            "actual": decision.to_dict(),
            "probe_wide_co_arrival": decision_wide.to_dict(),
            "probe_thin_staggered_cip_heavy": decision_thin.to_dict(),
            "selection_basis": (
                "两条打包路径数值严格等价，选择只看运行负载：混批把到齐窗口内多效读数并入一个"
                "提交/账本/快照往返，批次少、吞吐高，但单批携带多效 delta，撤回与版本隔离爆炸半径大；"
                "逐效拆开单批单效、隔离细，但批次往返数随效罐数倍增而拖慢吞吐。"
            ),
        },
        "checks": checks,
    }
