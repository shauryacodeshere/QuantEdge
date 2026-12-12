"""One unprofiled feature pass over the representative synthetic candle workload."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import timedelta
from time import perf_counter

from scripts.benchmark_backtest_replay import _build_universe_and_calendar
from scripts.benchmark_phase2b_vs_phase2c import _peak_rss_mib

from quantedge.backtesting import resolve_source_identity
from quantedge.features import FeatureConfig, FeatureEngine, FeatureKind, FeatureSource, FeatureSpec
from quantedge.features.contracts import ADVANCED_KINDS, OpeningGapEvidence, feature_digest
from quantedge.market_data import AdjustmentStatus, AvailabilitySource, ExchangeCalendar, Timeframe
from quantedge.strategies import CandleObservation, ObservationBatch


def benchmark(
    config: FeatureConfig | None = None, *, volatile: bool = False, varying_volume: bool = False
) -> dict[str, object]:
    _, base, instruments, days = _build_universe_and_calendar(num_instruments=50, num_days=54)
    opening = base.session_bounds_utc(days[0])[0]
    ending = base.session_bounds_utc(days[-1])[1]
    calendar = ExchangeCalendar.from_entries(
        base.get_entry(days[0] + timedelta(days=offset)).model_copy(
            update={"availability_source": "OBSERVED", "availability_time_utc": opening}
        )
        for offset in range((days[-1] - days[0]).days + 1)
    )
    fixture_id = feature_digest(
        {
            "fixture": "minute_fixture_v2" if varying_volume else "minute_fixture_v1",
            "volatile": volatile,
            "symbols": instruments,
        }
    )
    source = FeatureSource(
        dataset_id="phase3a_synthetic",
        dataset_version="v1",
        snapshot_digest=fixture_id,
        provider="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
        instrument_ids=tuple(instruments),
        start_time_utc=opening,
        end_time_utc=ending,
        input_policy_digest=fixture_id,
        implementation_digest=resolve_source_identity().combined_source_digest,
    )
    config = config or FeatureConfig(
        specs=tuple(
            FeatureSpec(kind=kind, timeframe=Timeframe.M1, periods=period)
            for kind, period in (
                (FeatureKind.PERCENT_RETURN, 1),
                (FeatureKind.PERCENT_RETURN, 5),
                (FeatureKind.SMA, 20),
                (FeatureKind.PERCENT_DEVIATION, 20),
            )
        )
    )
    advanced = any(spec.kind in ADVANCED_KINDS for spec in config.specs)
    if any(spec.kind == FeatureKind.OPENING_GAP for spec in config.specs):
        config = FeatureConfig.model_validate(
            {
                **config.model_dump(),
                "opening_gap_evidence": tuple(
                    OpeningGapEvidence(
                        instrument_id=instrument,
                        session_date=day,
                        known_at_utc=opening,
                        outcome="clear",
                        source_reference="synthetic fixture",
                    )
                    for instrument in instruments
                    for day in days
                ),
            }
        )
    engine = FeatureEngine(config=config, source=source, calendar=calendar)
    higher_dependencies = {
        spec.alignment.instrument_id
        for spec in config.specs
        if spec.alignment is not None and spec.alignment.timeframe == Timeframe.M5
    }
    count = minute_count = valid = emitted = regime_outputs = 0
    started = perf_counter()
    for day_index, day in enumerate(days):
        day_open, _ = calendar.session_bounds_utc(day)
        for minute in range(375):
            t = day_open + timedelta(minutes=minute)
            end = t + timedelta(minutes=1)
            observations = tuple(
                CandleObservation(
                    instrument,
                    Timeframe.M1,
                    t,
                    end,
                    end,
                    end,
                    AvailabilitySource.OBSERVED,
                    end,
                    "synthetic",
                    AdjustmentStatus.RAW,
                    price,
                    price + padding,
                    price - padding,
                    price,
                    1000 + (17 * minute + 13 * day_index + i) % 601 if varying_volume else 1000,
                    True,
                    (),
                    count + i,
                )
                for i, instrument in enumerate(instruments)
                for noise in ((minute % 7 - 3) * 50 if volatile else 0,)
                for padding in (100 if volatile else 0,)
                for price in (1_000_000 + 100 * i + 2 * minute + 7 * day_index + noise,)
            )
            minute_count += len(observations)
            if higher_dependencies and (minute + 1) % 5 == 0:
                observations += tuple(
                    replace(
                        bar, timeframe=Timeframe.M5, bar_open_time_utc=end - timedelta(minutes=5)
                    )
                    for bar in observations
                    if bar.instrument_id in higher_dependencies or None in higher_dependencies
                )
            batch = ObservationBatch(end, end, False, observations)
            if config.regimes:
                view = engine.advance_view(batch)
                regime_outputs += len(view.regimes)
                values = view.values
            else:
                values = engine.advance(batch)
            count += len(observations)
            emitted += len(values)
            valid += sum(value.value is not None for value in values)
    duration = perf_counter() - started
    if minute_count != 1_012_500 or emitted != minute_count * len(config.specs):
        raise ValueError("Unexpected synthetic benchmark coverage.")
    if engine.state_size > engine.state_capacity:
        raise ValueError("Synthetic benchmark exceeded retained state bounds.")
    if not advanced and (
        valid != len(instruments) * len(days) * sum(376 - spec.lookback for spec in config.specs)
        or engine.state_size != engine.state_capacity
    ):
        raise ValueError("Unexpected reference warm-up or retained state.")
    return {
        "candles": count,
        "minute_candles": minute_count,
        "five_minute_candles": count - minute_count,
        "instruments": len(instruments),
        "sessions": len(days),
        "specifications": len(config.specs),
        "emitted_values": emitted,
        "valid_values": valid,
        "seconds": duration,
        "candles_per_second": count / duration,
        "outputs_per_second": emitted / duration,
        "process_peak_rss_mib": _peak_rss_mib(),
        "retained_samples": engine.state_size,
        "retained_sample_capacity": engine.state_capacity,
        "recursive_smoothing_nodes": engine.recursive_nodes,
        **(
            {
                "regime_outputs": regime_outputs,
                "regime_reference_samples": engine.regime_reference_size,
                "regime_reference_capacity": engine.regime_reference_capacity,
            }
            if config.regimes
            else {}
        ),
    }


if __name__ == "__main__":
    print(json.dumps(benchmark(), indent=2))
