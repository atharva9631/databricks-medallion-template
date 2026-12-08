"""Unit tests for the pure-Python QualityGate.

These run anywhere with `python -m pytest tests/` — no Spark, no Databricks
workspace. That's deliberate: gate logic is the safety net, so it must be
verifiable cheaply, on CI, on a laptop, before any cluster is involved.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from medallion.quality import (
    GateFailure,
    QualityGate,
    RunMetrics,
)


def _metrics(rows: int = 100, loaded: int = 100, nulls=None, age_hours: float | None = None):
    ts = None
    if age_hours is not None:
        ts = datetime.now(timezone.utc) - timedelta(hours=age_hours)
    return RunMetrics(
        source_rows=rows,
        loaded_rows=loaded,
        null_fractions=nulls or {},
        max_source_ts=ts,
    )


def test_clean_run_passes_all_rules():
    gate = QualityGate().row_count_delta(5.0).null_check(["customer_id"], 0.0)
    m = _metrics(rows=100, loaded=100, nulls={"customer_id": 0.0}, age_hours=0.5)
    result = gate.evaluate(m)
    assert result.passed
    assert result.failures == []


def test_row_count_delta_catches_big_drop():
    gate = QualityGate().row_count_delta(5.0)
    m = _metrics(rows=100, loaded=70)  # 30% drop
    result = gate.evaluate(m)
    assert not result.passed
    assert any("row_count_delta" in f for f in result.failures)


def test_row_count_delta_allows_small_drop():
    gate = QualityGate().row_count_delta(5.0)
    m = _metrics(rows=100, loaded=97)  # 3% drop, under threshold
    assert gate.evaluate(m).passed


def test_null_check_rejects_beyond_cap():
    gate = QualityGate().null_check(["customer_id"], 0.0)
    m = _metrics(nulls={"customer_id": 0.04})  # 4% nulls, cap is 0%
    result = gate.evaluate(m)
    assert not result.passed
    assert any("null_check" in f for f in result.failures)


def test_freshness_rejects_stale_feed():
    gate = QualityGate().freshness(max_lag_hours=24)
    m = _metrics(age_hours=48)
    result = gate.evaluate(m)
    assert not result.passed
    assert any("freshness" in f for f in result.failures)


def test_freshness_missing_timestamp_is_a_failure():
    gate = QualityGate().freshness(max_lag_hours=24)
    m = _metrics()  # no source timestamp at all
    result = gate.evaluate(m)
    assert not result.passed
    assert any("freshness" in f for f in result.failures)


def test_enforce_raises_gate_failure():
    gate = QualityGate().row_count_delta(0.0)
    m = _metrics(rows=10, loaded=0)
    with pytest.raises(GateFailure):
        gate.evaluate(m, enforce=True)


def test_null_predicate_is_pure_and_empty_safe():
    assert QualityGate.build_null_predicate([]) is None
    assert (
        QualityGate.build_null_predicate(["a", "b"])
        == "NOT (a IS NULL) AND NOT (b IS NULL)"
    )


def test_gate_collects_multiple_failures():
    gate = (
        QualityGate()
        .row_count_delta(0.0)
        .null_check(["x"], 0.0)
        .freshness(1)
    )
    m = _metrics(rows=10, loaded=0, nulls={"x": 0.5}, age_hours=10)
    result = gate.evaluate(m)
    assert not result.passed
    assert len(result.failures) == 3
