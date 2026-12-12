"""Compare all seven plugins on one fixed synthetic snapshot with persisted analytics."""

import argparse
import json
import platform
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

import numpy as np
import polars as pl
from scripts.benchmark_backtest_replay import _build_universe_and_calendar, _peak_rss_mib
from tests.integration.phase3d_fixture import scenarios

from quantedge.analytics import AnalyticsConfig, BenchmarkInput, evaluate
from quantedge.analytics.contracts import BenchmarkPoint, digest
from quantedge.analytics.report_store import ReportStore
from quantedge.backtesting import (
    BacktestConfig,
    BacktestRunStore,
    SimulationExecutionPolicy,
    run_backtest_replay,
)
from quantedge.backtesting.contracts import CorporateActionCoverage
from quantedge.backtesting.fingerprints import verify_run_fingerprints
from quantedge.backtesting.slippage import FixedBpsSlippageModel
from quantedge.features import (
    FeatureConfig,
    FeatureKind,
    FeatureSpec,
    RegimeScope,
    RegimeSpec,
    regime_id,
)
from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    AdjustmentStatus,
    ExchangeCalendar,
    InstrumentRegistry,
    InstrumentType,
    SettlementType,
    Timeframe,
)
from quantedge.portfolio import (
    AccountingPolicy,
    HoldingIntent,
    IntradayEodPolicy,
    PositionSizingPolicy,
    ProductType,
    SettlementCalendar,
    SettlementVerificationStatus,
    SizingMethod,
    build_synthetic_nse_equity_fee_schedule,
)
from quantedge.reference_data import CorporateActionLedger
from quantedge.storage import DatasetIdentity, HistoricalWarehouse, WarehouseConfig, WarehouseLayer
from quantedge.strategies import (
    BuyAndHoldBaseline,
    BuyAndHoldConfig,
    CashOnlyBaseline,
    CashOnlyConfig,
    EmaSwingConfig,
    EmaSwingTrendFollowing,
    RelativeStrengthConfig,
    RelativeStrengthMomentum,
)

KNOWN = datetime(2024, 12, 31, tzinfo=UTC)
INDEX = "NSE:IDX:CHECKPOINT"
DATASET = "phase3d3b_checkpoint"
MINUTES = 375
CAPITAL = Decimal("1000000")
PRICE_SCALE = 10_000
TICK = 500


def _timestamps(values):
    return pl.Series(values, dtype=pl.Int64).cast(pl.Datetime("us", "UTC"))


def _frame(names, timeframe, opens, closes, prices, volumes, ingested):
    size = len(names)
    return pl.DataFrame(
        {
            "instrument_id": names,
            "timeframe": [timeframe] * size,
            "bar_open_time": _timestamps(opens),
            "bar_close_time": _timestamps(closes),
            "event_time": _timestamps(closes),
            "availability_time": _timestamps(closes),
            "availability_source": ["OBSERVED"] * size,
            "ingestion_time": [ingested] * size,
            "timestamp_provenance": ["synthetic:3d3b_v1"] * size,
            **dict(zip(("open", "high", "low", "close"), prices, strict=True)),
            "volume": volumes,
            "source": ["synthetic"] * size,
            "adjustment_status": ["RAW"] * size,
            "schema_version": [CANDLE_SCHEMA_VERSION] * size,
            "is_complete": [True] * size,
            "quality_flags": [[]] * size,
        },
        schema=CANDLE_POLARS_SCHEMA,
    )


def _session_frames(names, opening, day_number, previous, profiles, ingested):
    # Programmed integer tick paths. Most symbols are flat before the entry window closes.
    # Three rotating symbols exercise the intraday patterns without saturating the ledger.
    count = len(names)
    q = np.arange(count, dtype=np.int64)
    wave = np.array([0, 1, 3, 5, 4, 2, -1, -3, -4, -2, 0, 2], dtype=np.int64)
    terminal = (110 + q * 2 + 2 * wave[(day_number + q % 4) % 12] + day_number // 6) * PRICE_SCALE
    terminal[-1] = (200 + int(wave[day_number % 12]) + day_number // 3) * PRICE_SCALE
    first = terminal if previous is None else previous
    close = np.repeat(first[:, None], MINUTES, axis=1)
    open_ = close.copy()
    for k, profile in enumerate(profiles):
        j = (day_number * 3 + k) % (count - 1)
        for minute, item in enumerate(profile):
            open_[j, minute] = first[j] + item.opening - 100 * PRICE_SCALE
            close[j, minute] = first[j] + item.close - 100 * PRICE_SCALE
        length = len(profile)
        open_[j, length:130] = close[j, length:130] = close[j, length - 1]
    last_early = close[:, 129]
    stride = np.arange(1, MINUTES - 129, dtype=np.int64)
    close[:, 130:] = (
        (last_early[:, None] + ((terminal - last_early)[:, None] * stride // (MINUTES - 130)))
        // TICK
    ) * TICK
    open_[:, 130:] = close[:, 129:-1]
    high = np.maximum(open_, close) + 2_000
    low = np.minimum(open_, close) - 2_000
    daily = (open_[:, 0], high.max(axis=1), low.min(axis=1), terminal)
    times = int(opening.timestamp()) * 1_000_000 + np.arange(MINUTES) * 60_000_000
    start = np.tile(times, count)
    minute = _frame(
        np.repeat(names, MINUTES),
        "1m",
        start,
        start + 60_000_000,
        [part.reshape(-1) for part in (open_, high, low, close)],
        [20_000] * ((count - 1) * MINUTES) + [None] * MINUTES,
        ingested,
    )
    sessions = _frame(
        names,
        "1d",
        [times[0]] * count,
        [times[-1] + 60_000_000] * count,
        daily,
        [20_000 * MINUTES] * (count - 1) + [None],
        ingested,
    )
    return minute, sessions, terminal


def _sealed_fixture(root, instrument_count, session_count):
    registry, base, equities, days = _build_universe_and_calendar(
        num_instruments=instrument_count - 1, num_days=session_count
    )
    equity = registry.get(equities[0])
    index = equity.model_copy(
        update={
            "instrument_id": INDEX,
            "symbol": "CHECKPOINT",
            "instrument_type": InstrumentType.INDEX,
            "settlement_type": SettlementType.NONE,
            "specifications": (
                equity.specifications[0].model_copy(
                    update={"is_tradable": False, "provider_symbols": {"synthetic": INDEX}}
                ),
            ),
        }
    )
    registry = InstrumentRegistry.from_instruments((*registry.list_instruments(), index))
    calendar = ExchangeCalendar.from_entries(
        base.get_entry(days[0] + timedelta(days=i)).model_copy(
            update={
                "availability_source": "OBSERVED",
                "availability_time_utc": KNOWN,
            }
        )
        for i in range((days[-1] - days[0]).days + 1)
    )
    settlement = SettlementCalendar.from_date_range(
        calendar_id="phase3d3b_synthetic_clearing",
        verification_status=SettlementVerificationStatus.SYNTHETIC_TEST,
        start_date=days[0],
        end_date=days[-1] + timedelta(days=7),
    )
    coverage = CorporateActionCoverage(
        source_id="phase3d3b_synthetic_no_actions",
        contains_synthetic=True,
        covered_from_date=days[0],
        covered_to_date=days[-1],
        covered_instrument_ids=tuple(equities),
    )
    warehouse = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=root,
            catalog_path=root / "catalog.sqlite",
            instrument_buckets=8,
        )
    )
    dataset = DatasetIdentity(
        dataset_id=DATASET,
        dataset_version="v1",
        layer=WarehouseLayer.SILVER,
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
    )
    names = [*equities, INDEX]
    profiles = [bars for _, bars in scenarios()]
    frames, points = [], []
    previous = None
    for i, day in enumerate(days):
        opening, closing = calendar.session_bounds_utc(day)
        minute, daily, previous = _session_frames(
            names,
            opening,
            i,
            previous,
            profiles,
            datetime(2025, 7, 1, tzinfo=UTC),
        )
        frames.extend((minute, daily))
        points.append(
            BenchmarkPoint(
                session=day,
                timestamp=closing,
                available_at=closing,
                level=Decimal(int(previous[-1])) / PRICE_SCALE,
            )
        )
        if (i + 1) % 4 == 0 or i + 1 == len(days):
            warehouse.write_silver_candles(pl.concat(frames), dataset=dataset)
            frames.clear()
    warehouse.seal_dataset(dataset_id=DATASET, dataset_version="v1")
    benchmark = BenchmarkInput(
        identifier=INDEX,
        source="synthetic:3d3b_v1",
        dataset_version="v1",
        convention="price_return",
        points=tuple(points),
        points_sha256=digest([point.model_dump(mode="json") for point in points]),
    )
    return warehouse, registry, calendar, settlement, coverage, tuple(equities), days, benchmark


def _plugins(equities):
    specs = tuple(
        FeatureSpec(timeframe=Timeframe.D1, kind=kind, periods=period)
        for kind, period in (
            (FeatureKind.EMA, 3),
            (FeatureKind.EMA, 7),
            (FeatureKind.ADX, 3),
            (FeatureKind.NORMALIZED_ATR, 3),
        )
    )
    fast, slow, adx, volatility = specs
    regime = RegimeSpec(
        instrument_id=INDEX,
        scope=RegimeScope.BENCHMARK,
        timeframe=Timeframe.D1,
        fast_ema_id=fast.feature_id,
        slow_ema_id=slow.feature_id,
        adx_id=adx.feature_id,
        volatility_id=volatility.feature_id,
        max_age_seconds=60,
        reference_window=5,
        trend_threshold=0.001,
    )
    universe = {"universe_known_at_utc": KNOWN, "universe_source": "phase3d3b fixed synthetic"}
    return (
        *((plugin, True, (), ()) for plugin, _ in scenarios()),
        (
            EmaSwingTrendFollowing(
                EmaSwingConfig(
                    instruments=equities,
                    benchmark_id=INDEX,
                    benchmark_regime_id=regime_id(regime),
                    fast_period=3,
                    slow_period=7,
                    atr_period=3,
                    trail_atr_multiplier=Decimal("2"),
                    max_holding_days=20,
                    **universe,
                )
            ),
            False,
            specs,
            (regime,),
        ),
        (
            RelativeStrengthMomentum(
                RelativeStrengthConfig(
                    instruments=equities,
                    benchmark_id=INDEX,
                    lookback=5,
                    top_k=4,
                    atr_period=3,
                    require_positive_absolute=True,
                    **universe,
                )
            ),
            False,
            (),
            (),
        ),
        (BuyAndHoldBaseline(BuyAndHoldConfig(instruments=equities, **universe)), False, (), ()),
        (CashOnlyBaseline(CashOnlyConfig(**universe)), False, (), ()),
    )


def _verify(root, run, analytics_config, benchmark):
    stored = BacktestRunStore(root).load_run(run.identity.run_id)
    if not verify_run_fingerprints(stored):
        raise RuntimeError("Persisted run lacks its integrity seal.")
    report = evaluate(root, stored.identity.run_id, analytics_config, benchmark)
    reports = ReportStore(root)
    if reports.load(reports.save(report)) != report:
        raise RuntimeError("Analytics persistence did not round-trip.")
    accounting = stored.accounting_report
    if accounting is None or stored.execution_report is None:
        raise RuntimeError("Missing accounting or execution report.")
    returns, costs = report.returns, report.costs
    if (
        report.diagnostics.reconciliation != "passed"
        or returns.gross_trading_pnl.value is None
        or costs.transaction_costs.value is None
        or returns.net_pnl.value != returns.gross_trading_pnl.value - costs.transaction_costs.value
        or accounting.final_equity_snapshot.total_equity != returns.final_equity.value
        or accounting.final_reserved_cash != 0
    ):
        raise RuntimeError("Integrated accounting reconciliation failed.")
    return report, accounting, stored.execution_report


def _result_row(run, report, accounting, execution, elapsed, evaluation):
    return {
        "strategy": run.manifest.strategy_id,
        "backtest_config": run.config.model_dump(mode="json"),
        "strategy_config_sha256": run.manifest.strategy_config_digest,
        "fingerprints": {
            "result": run.identity.result_fingerprint_sha256,
            "execution": run.execution_fingerprint_sha256,
            "accounting": run.accounting_fingerprint_sha256,
            "analytics": report.identity.logical_sha256,
        },
        "replay_seconds": elapsed,
        "analytics_and_integrity_seconds": evaluation,
        "replay": run.diagnostics.model_dump(mode="json"),
        "strategy_state": run.replay_state.strategy_state.model_dump(mode="json"),
        "retained_equity_snapshots": accounting.equity_preview_retained_count,
        "terminal_equity": accounting.final_equity_snapshot.model_dump(mode="json"),
        "gross_return_fraction": str(report.returns.gross_trading_pnl.value / CAPITAL),
        "analytics": report.model_dump(mode="json"),
        "execution": execution.diagnostics.model_dump(mode="json"),
        "protection": execution.protection.model_dump(mode="json")
        if execution.protection
        else None,
    }


def checkpoint(root, *, instruments=50, sessions=54, repeat=False):
    if instruments < 5 or sessions < 12:
        raise ValueError("Use at least five instruments and twelve sessions.")
    started = perf_counter()
    fixture = _sealed_fixture(root, instruments, sessions)
    wh, registry, calendar, settlement, coverage, equities, days, benchmark = fixture
    fixture_seconds = perf_counter() - started
    start = calendar.session_bounds_utc(days[0])[0]
    end = calendar.session_bounds_utc(days[-1])[1]
    outputs = []
    analytics = AnalyticsConfig(benchmark_id=INDEX, benchmark_convention="price_return")
    policy = SimulationExecutionPolicy(slippage_model=FixedBpsSlippageModel(bps=Decimal("2")))
    fees = (build_synthetic_nse_equity_fee_schedule(),)
    sizing = PositionSizingPolicy(
        method=SizingMethod.STOP_DISTANCE_RISK,
        stop_risk_amount_inr=Decimal("1000"),
        max_single_position_pct=Decimal(".15"),
        max_gross_exposure_pct=Decimal(".95"),
    )
    for plugin, intraday, dependencies, regimes in _plugins(equities):
        specs = tuple(
            {spec.feature_id: spec for spec in (*plugin.required_features, *dependencies)}.values()
        )
        accounting = AccountingPolicy(
            initial_capital=CAPITAL,
            max_retained_equity_snapshots=64,
            default_product_type=ProductType.INTRADAY if intraday else ProductType.DELIVERY,
            holding_intent=HoldingIntent.INTRADAY_SQUARE_OFF
            if intraday
            else HoldingIntent.POSITIONAL_DELIVERY,
            intraday_eod_policy=IntradayEodPolicy.FORCE_LIQUIDATE_AT_ELIGIBLE_BAR
            if intraday
            else IntradayEodPolicy.REJECT_OVERNIGHT_CARRY,
        )
        config = BacktestConfig(
            dataset_id=DATASET,
            dataset_version="v1",
            strategy_id=plugin.strategy_id,
            adjustment_status=AdjustmentStatus.RAW,
            instrument_ids=(*equities, INDEX),
            timeframes=(Timeframe.M1, Timeframe.D1),
            start_time_utc=start,
            end_time_utc=end,
            warmup_bars=10 * MINUTES,
            max_history_window=8,
            replay_batch_size=25_000,
            duckdb_memory_limit_mb=256,
            allow_synthetic_data=True,
            collect_signals=False,
            execution_policy=policy,
            accounting_policy=accounting,
            sizing_policy=sizing,
            fee_schedules=fees,
            features=FeatureConfig(
                specs=specs,
                regimes=regimes,
                session_policy="reset" if intraday else "carry_adjacent_sessions",
            )
            if specs
            else None,
        )

        def run_once(config=config, plugin=plugin):
            return run_backtest_replay(
                warehouse=wh,
                config=config,
                strategy=plugin,
                registry=registry,
                calendar=calendar,
                settlement_calendar=settlement,
                corporate_action_coverage=coverage,
                corporate_action_ledger=CorporateActionLedger(),
                persist_run=True,
            )

        now = perf_counter()
        run = run_once()
        elapsed = perf_counter() - now
        now = perf_counter()
        report, terminal, execution = _verify(root, run, analytics, benchmark)
        evaluation = perf_counter() - now
        if run.diagnostics.observations_dispatched != instruments * sessions * (MINUTES + 1):
            raise RuntimeError("Replay did not consume the full common synthetic snapshot.")
        if report.diagnostics.aligned_intervals != sessions - 1:
            raise RuntimeError(
                "Synthetic benchmark did not align on every close-to-close interval."
            )
        if intraday and terminal.final_equity_snapshot.gross_exposure != 0:
            raise RuntimeError("Intraday strategy ended with exposure.")
        row = _result_row(run, report, terminal, execution, elapsed, evaluation)
        if repeat:
            other = run_once()
            report2, terminal2, execution2 = _verify(root, other, analytics, benchmark)
            if (
                row["fingerprints"]
                != _result_row(other, report2, terminal2, execution2, 0, 0)["fingerprints"]
            ):
                raise RuntimeError("Repeated logical fingerprints differ.")
        outputs.append(row)
    return {
        "schema_version": "1.0",
        "dataset_snapshot_digest": run.manifest.dataset_ref.snapshot_digest,
        "benchmark_points_sha256": benchmark.points_sha256,
        "window_utc": [start.isoformat(), end.isoformat()],
        "instruments": instruments,
        "eligible_equities": instruments - 1,
        "sessions": sessions,
        "warmup_sessions": 10,
        "minute_candles_per_run": instruments * sessions * MINUTES,
        "daily_candles_per_run": instruments * sessions,
        "cumulative_observations": sum(row["replay"]["observations_dispatched"] for row in outputs),
        "fixture_seconds": fixture_seconds,
        "elapsed_seconds": perf_counter() - started,
        "process_peak_rss_mib": _peak_rss_mib(),
        "repeat_verified": repeat,
        "platform": platform.platform(),
        "python": platform.python_version(),
        "runs": outputs,
    }


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--instruments", type=int, default=50)
    cli.add_argument("--sessions", type=int, default=54)
    cli.add_argument(
        "--warehouse", type=Path, help="Keep the synthetic seal and reports in a new directory."
    )
    args = cli.parse_args()
    if args.warehouse is None:
        with TemporaryDirectory(prefix="qe-phase3d3b-") as directory:
            result = checkpoint(
                Path(directory), instruments=args.instruments, sessions=args.sessions
            )
    else:
        args.warehouse.mkdir(parents=True, exist_ok=False)
        result = checkpoint(args.warehouse, instruments=args.instruments, sessions=args.sessions)
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
