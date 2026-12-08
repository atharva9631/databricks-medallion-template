"""Quality gates for the Bronze -> Silver handoff.

Design rule that makes this testable anywhere: the gate is *pure Python*.
It never imports Spark. A caller (notebook cell, Airflow task, or test)
collects numbers into a `RunMetrics` and hands them here; the gate says
pass/fail and *why*. Row-level work (filtering bad records) stays in
`transform.py` where a DataFrame is available.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional


@dataclass
class RunMetrics:
    """Numbers the caller measures once per run, then feeds to the gate."""

    source_rows: int
    loaded_rows: int
    #: Per-column null fraction, measured on the *source* (0.0 - 1.0).
    null_fractions: dict[str, float] = field(default_factory=dict)
    #: Max timestamp seen in the source feed (business time, not load time).
    max_source_ts: Optional[datetime] = None
    #: Wall clock the run started, for freshness math. Defaults to "now".
    run_started: Optional[datetime] = None


@dataclass
class GateResult:
    """Outcome of a gate evaluation. `failures` is empty iff passed."""

    passed: bool
    failures: list[str]

    def __str__(self) -> str:
        if self.passed:
            return "gate passed"
        return "gate FAILED: " + "; ".join(self.failures)


class GateFailure(Exception):
    """Raised only when the caller opts in via `enforce=True`."""


class QualityGate:
    """Stackable rules. Add any subset; unset rules are not checked."""

    def __init__(self) -> None:
        self._max_drop_pct: Optional[float] = None
        self._null_cols: list[tuple[str, float]] = []
        self._max_lag_hours: Optional[float] = None

    # -- rule builders (chain-friendly) ---------------------------------
    def row_count_delta(self, max_drop_pct: float) -> "QualityGate":
        """Reject the run if Silver loses more than `max_drop_pct` of Bronze."""
        self._max_drop_pct = max_drop_pct
        return self

    def null_check(self, columns: list[str], max_null_pct: float = 0.0) -> "QualityGate":
        """Reject if any listed column is null more than `max_null_pct` percent."""
        for col in columns:
            self._null_cols.append((col, max_null_pct))
        return self

    def freshness(self, max_lag_hours: float) -> "QualityGate":
        """Reject if the newest source record is older than `max_lag_hours`."""
        self._max_lag_hours = max_lag_hours
        return self

    # -- evaluation -------------------------------------------------------
    def evaluate(self, m: RunMetrics, enforce: bool = False) -> GateResult:
        failures: list[str] = []

        if self._max_drop_pct is not None and m.source_rows > 0:
            drop_pct = (m.source_rows - m.loaded_rows) / m.source_rows * 100.0
            if drop_pct > self._max_drop_pct:
                failures.append(
                    f"row_count_delta: lost {drop_pct:.1f}% of source rows "
                    f"(> {self._max_drop_pct}% allowed)"
                )

        for col, cap in self._null_cols:
            frac = m.null_fractions.get(col, 0.0)
            if frac * 100.0 > cap:
                failures.append(
                    f"null_check: {col} is {frac:.1%} null (> {cap:.1%} allowed)"
                )

        if self._max_lag_hours is not None:
            if m.max_source_ts is None:
                failures.append("freshness: no source timestamp found (empty feed?)")
            else:
                started = m.run_started or datetime.now(timezone.utc)
                if started.tzinfo is None:
                    started = started.replace(tzinfo=timezone.utc)
                lag = started - m.max_source_ts.astimezone(timezone.utc)
                if lag > timedelta(hours=self._max_lag_hours):
                    failures.append(
                        f"freshness: source is {lag.total_seconds() / 3600:.1f}h old "
                        f"(> {self._max_lag_hours}h allowed)"
                    )

        result = GateResult(passed=not failures, failures=failures)
        if enforce and not result.passed:
            raise GateFailure(result)
        return result

    # -- row-level helper for transform.py --------------------------------
    @staticmethod
    def build_null_predicate(columns: list[str]) -> Optional[str]:
        """Spark filter string: row is *clean* iff none of `columns` is null.

        Kept here (pure) so it's unit-testable without a Spark session.
        Returns None when there's nothing to filter on.
        """
        if not columns:
            return None
        return " AND ".join(f"NOT ({c} IS NULL)" for c in columns)

    def null_checked_columns(self) -> list[str]:
        seen, out = set(), []
        for col, _ in self._null_cols:
            if col not in seen:
                seen.add(col)
                out.append(col)
        return out
