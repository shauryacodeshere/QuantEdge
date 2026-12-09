"""Bounded read-only coverage probe workflow for owner-authorized Phase 1B.2 checks.

All queries run strictly through an injected `HistoricalDataProvider` bounded by
`CoverageProbeSpec.max_requests`; tests inject mocked transports and make no network calls.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from pydantic import BaseModel, ConfigDict, Field

from quantedge.ingestion.contracts import (
    HistoricalCandleRequest,
    HistoricalDataProvider,
    ResponseStatus,
)
from quantedge.ingestion.exceptions import IngestionError
from quantedge.market_data import Timeframe

DEFAULT_PROBE_TARGET_IDS: tuple[str, ...] = (
    "NSE:EQ:RELIANCE",
    "NSE:EQ:TCS",
    "NSE:EQ:HDFCBANK",
    "NSE:EQ:SBIN",
    "NSE:EQ:INFY",
    "NSE:IDX:NIFTY50",
)


class CoverageProbeSpec(BaseModel):
    """Strictly bounded specification for a future read-only FYERS coverage probe."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_ids: tuple[str, ...] = Field(default=DEFAULT_PROBE_TARGET_IDS, min_length=1)
    max_requests: int = Field(default=24, ge=1, le=50)
    recent_1m_days: int = Field(default=3, ge=1, le=10)
    recent_1d_days: int = Field(default=30, ge=1, le=366)
    older_1m_lookback_days: int = Field(default=365, ge=30, le=3650)
    older_1d_lookback_days: int = Field(default=1095, ge=90, le=3650)


class ProbeCheckResult(BaseModel):
    """Non-secret summary of a single bounded probe query."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    instrument_id: str
    probe_label: str
    timeframe: Timeframe
    status: str
    row_count: int = Field(ge=0)
    first_bar_open_utc: datetime | None = Field(default=None)
    last_bar_close_utc: datetime | None = Field(default=None)
    null_volume_rows: int = Field(ge=0)
    validation_clean: bool
    issue_counts: dict[str, int] = Field(default_factory=dict)
    error_type: str | None = Field(default=None)


class CoverageProbeReport(BaseModel):
    """Aggregate read-only coverage probe summary."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    provider: str
    executed_at_utc: datetime
    requests_executed: int = Field(ge=0)
    max_requests: int = Field(ge=1)
    results: tuple[ProbeCheckResult, ...] = Field(default=())


def run_coverage_probe(
    *,
    provider: HistoricalDataProvider,
    spec: CoverageProbeSpec,
    reference_time_utc: datetime | None = None,
) -> CoverageProbeReport:
    """Execute a strictly bounded set of read-only historical probe queries."""
    ref_utc = (
        reference_time_utc.astimezone(UTC) if reference_time_utc is not None else datetime.now(UTC)
    )
    # Close window at least 2 minutes before ref_utc to avoid live in-progress bar noise.
    recent_end = ref_utc - timedelta(minutes=2)

    planned: list[tuple[str, str, Timeframe, datetime, datetime]] = []
    for inst_id in spec.instrument_ids:
        planned.append(
            (
                inst_id,
                "recent_1m",
                Timeframe.M1,
                recent_end - timedelta(days=spec.recent_1m_days),
                recent_end,
            )
        )
        planned.append(
            (
                inst_id,
                "recent_1d",
                Timeframe.D1,
                recent_end - timedelta(days=spec.recent_1d_days),
                recent_end,
            )
        )
        older_1m_end = recent_end - timedelta(days=spec.older_1m_lookback_days)
        planned.append(
            (
                inst_id,
                "older_1m",
                Timeframe.M1,
                older_1m_end - timedelta(days=2),
                older_1m_end,
            )
        )
        older_1d_end = recent_end - timedelta(days=spec.older_1d_lookback_days)
        planned.append(
            (
                inst_id,
                "older_1d",
                Timeframe.D1,
                older_1d_end - timedelta(days=30),
                older_1d_end,
            )
        )

    bounded_plan = planned[: spec.max_requests]
    results: list[ProbeCheckResult] = []

    for inst_id, label, timeframe, start_utc, end_utc in bounded_plan:
        req = HistoricalCandleRequest(
            instrument_id=inst_id,
            timeframe=timeframe,
            start_time_utc=start_utc,
            end_time_utc=end_utc,
        )
        try:
            resp = provider.fetch_historical_candles(req)
            df = resp.candles
            first_open = df["bar_open_time"].min() if df.height > 0 else None
            last_close = df["bar_close_time"].max() if df.height > 0 else None
            null_vol = int(df["volume"].null_count()) if df.height > 0 else 0
            results.append(
                ProbeCheckResult(
                    instrument_id=inst_id,
                    probe_label=label,
                    timeframe=timeframe,
                    status=resp.status.value,
                    row_count=df.height,
                    first_bar_open_utc=first_open if isinstance(first_open, datetime) else None,
                    last_bar_close_utc=last_close if isinstance(last_close, datetime) else None,
                    null_volume_rows=null_vol,
                    validation_clean=resp.validation_report.is_clean,
                    issue_counts=resp.validation_report.issue_counts,
                )
            )
        except IngestionError as exc:
            results.append(
                ProbeCheckResult(
                    instrument_id=inst_id,
                    probe_label=label,
                    timeframe=timeframe,
                    status=ResponseStatus.UNAVAILABLE.value,
                    row_count=0,
                    null_volume_rows=0,
                    validation_clean=False,
                    error_type=type(exc).__name__,
                )
            )

    return CoverageProbeReport(
        provider=provider.capabilities.provider_name,
        executed_at_utc=ref_utc,
        requests_executed=len(bounded_plan),
        max_requests=spec.max_requests,
        results=tuple(results),
    )
