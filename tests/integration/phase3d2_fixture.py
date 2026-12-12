"""Small versioned delivery datasets for integration tests and the combined benchmark."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import polars as pl

from quantedge.backtesting import BacktestConfig, SimulationExecutionPolicy, run_backtest_replay
from quantedge.backtesting.contracts import CorporateActionCoverage
from quantedge.features import FeatureConfig
from quantedge.market_data import (
    CANDLE_POLARS_SCHEMA,
    CANDLE_SCHEMA_VERSION,
    AdjustmentStatus,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SettlementType,
    Timeframe,
    TradingDayEntry,
)
from quantedge.portfolio import (
    AccountingPolicy,
    PositionSizingPolicy,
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
BENCHMARK = "SYNTH_INDEX"


def strategies(names):
    options = dict(universe_known_at_utc=KNOWN, universe_source="synthetic fixed universe")
    return (
        EmaSwingTrendFollowing(
            EmaSwingConfig(
                instruments=names,
                fast_period=1,
                slow_period=2,
                atr_period=1,
                atr_stop_multiplier=Decimal("1.5"),
                **options,
            )
        ),
        RelativeStrengthMomentum(
            RelativeStrengthConfig(
                instruments=names,
                benchmark_id=BENCHMARK,
                lookback=2,
                top_k=min(len(names), 2),
                atr_period=1,
                atr_stop_multiplier=Decimal("2"),
                rebalance_weekdays=(0, 1, 2, 3, 4),
                **options,
            )
        ),
        BuyAndHoldBaseline(BuyAndHoldConfig(instruments=names, **options)),
        CashOnlyBaseline(CashOnlyConfig(**options)),
    )


@dataclass
class Fixture:
    warehouse: HistoricalWarehouse
    registry: InstrumentRegistry
    calendar: ExchangeCalendar
    settlement: SettlementCalendar
    coverage: CorporateActionCoverage
    dates: tuple[date, ...]
    start: datetime
    end: datetime
    names: tuple[str, ...]

    def config(self, strategy):
        return BacktestConfig(
            strategy_id=strategy.strategy_id,
            dataset_id="synthetic_delivery",
            dataset_version="v1",
            adjustment_status=AdjustmentStatus.RAW,
            start_time_utc=self.start,
            end_time_utc=self.end,
            instrument_ids=self.names,
            timeframes=(Timeframe.M1, Timeframe.D1),
            allow_synthetic_data=True,
            collect_signals=True,
            execution_policy=SimulationExecutionPolicy(),
            accounting_policy=AccountingPolicy(initial_capital=Decimal("20000")),
            sizing_policy=PositionSizingPolicy(
                method=SizingMethod.STOP_DISTANCE_RISK,
                stop_risk_amount_inr=Decimal("200"),
                max_single_position_pct=Decimal(".6"),
                max_gross_exposure_pct=Decimal(".98"),
            ),
            fee_schedules=(build_synthetic_nse_equity_fee_schedule(),),
            features=FeatureConfig(
                specs=strategy.required_features,
                session_policy="carry_adjacent_sessions",
            )
            if strategy.required_features
            else None,
        )

    def run(self, strategy, *, persist=False, config=None, **kwargs):
        params = {
            "settlement_calendar": self.settlement,
            "corporate_action_coverage": self.coverage,
            "corporate_action_ledger": CorporateActionLedger(),
            **kwargs,
        }
        return run_backtest_replay(
            warehouse=self.warehouse,
            config=config or self.config(strategy),
            strategy=strategy,
            registry=self.registry,
            calendar=self.calendar,
            persist_run=persist,
            **params,
        )


def market(
    root: Path,
    prices: dict[str, list[int]],
    *,
    delays=None,
    omit=None,
    opening_prices=None,
    volumes=None,
    minute_count=8,
    end_offset=0,
):
    delays, omit = delays or {}, omit or set()
    opening_prices, volumes = opening_prices or {}, volumes or {}
    size = len(next(iter(prices.values())))
    names = tuple(sorted(prices))
    registry = InstrumentRegistry.from_instruments(
        Instrument(
            instrument_id=name,
            instrument_type=InstrumentType.INDEX if name == BENCHMARK else InstrumentType.EQUITY,
            exchange=Exchange.NSE,
            segment=MarketSegment.CM,
            symbol=name,
            settlement_type=SettlementType.NONE if name == BENCHMARK else SettlementType.PHYSICAL,
            listing_date=KNOWN.date(),
            specifications=(
                InstrumentSpecification(
                    spec_effective_from=KNOWN.date(),
                    lot_size=1,
                    tick_size=Decimal(".05"),
                    is_tradable=name != BENCHMARK,
                    provider_symbols={"synthetic": name},
                ),
            ),
        )
        for name in names
    )
    start_day = date(2025, 1, 1)
    schedule = SessionSchedule(local_close=time(9, 15 + minute_count))
    entries = []
    sessions = []
    current = start_day
    while len(sessions) < size:
        open_day = current.weekday() < 5
        entries.append(
            TradingDayEntry(
                trading_date=current,
                is_trading_day=open_day,
                session=schedule if open_day else None,
                availability_source="OBSERVED",
                availability_time_utc=KNOWN,
            )
        )
        if open_day:
            sessions.append(current)
        current += timedelta(days=1)
    calendar = ExchangeCalendar.from_entries(entries)
    settlement = SettlementCalendar.from_date_range(
        calendar_id="synthetic_delivery_clearing",
        verification_status=SettlementVerificationStatus.SYNTHETIC_TEST,
        start_date=start_day,
        end_date=sessions[-1] + timedelta(days=7),
    )
    start = calendar.session_bounds_utc(sessions[0])[0]
    end = calendar.session_bounds_utc(sessions[-1])[1] + timedelta(seconds=end_offset)
    coverage = CorporateActionCoverage(
        source_id="synthetic_no_actions",
        is_verified=False,
        contains_synthetic=True,
        covered_from_date=start_day,
        covered_to_date=sessions[-1],
        covered_instrument_ids=names,
    )
    warehouse = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=root,
            catalog_path=root / "catalog.sqlite",
        )
    )
    dataset = DatasetIdentity(
        layer=WarehouseLayer.SILVER,
        dataset_id="synthetic_delivery",
        dataset_version="v1",
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
    )
    rows = []

    def write(name, tf, o_time, c_time, op, hi, lo, cl, volume, delay=0):
        rows.append(
            {
                "instrument_id": name,
                "timeframe": tf.value,
                "bar_open_time": o_time,
                "bar_close_time": c_time,
                "event_time": c_time,
                "availability_time": c_time + timedelta(seconds=delay),
                "availability_source": "OBSERVED",
                "ingestion_time": end + timedelta(days=1),
                "timestamp_provenance": "synthetic:phase3d2",
                "open": op,
                "high": hi,
                "low": lo,
                "close": cl,
                "volume": volume,
                "source": "synthetic",
                "adjustment_status": "RAW",
                "schema_version": CANDLE_SCHEMA_VERSION,
                "is_complete": True,
                "quality_flags": [],
            }
        )

    for name in names:
        for i, (day, close_value) in enumerate(zip(sessions, prices[name], strict=True)):
            opening, closing = calendar.session_bounds_utc(day)
            default_open = prices[name][max(i - 1, 0)]
            opening_px = opening_prices.get((name, i), default_open) * 10_000
            close_px = close_value * 10_000
            daily_vol = 0
            high, low = max(opening_px, close_px) + 2_000, min(opening_px, close_px) - 2_000
            for minute in range(minute_count):
                start_time = opening + timedelta(minutes=minute)
                if (name, i, minute) in omit:
                    continue
                op = opening_px if minute == 0 else close_px
                volume = None if name == BENCHMARK else volumes.get((name, i, minute), 10_000)
                daily_vol += volume or 0
                write(
                    name,
                    Timeframe.M1,
                    start_time,
                    start_time + timedelta(minutes=1),
                    op,
                    max(op, close_px) + 2_000,
                    min(op, close_px) - 2_000,
                    close_px,
                    volume,
                )
            if (name, i, "day") not in omit:
                write(
                    name,
                    Timeframe.D1,
                    opening,
                    closing,
                    opening_px,
                    high,
                    low,
                    close_px,
                    None if name == BENCHMARK else daily_vol,
                    delays.get((name, i), 0),
                )
    warehouse.write_silver_candles(pl.DataFrame(rows, schema=CANDLE_POLARS_SCHEMA), dataset=dataset)
    warehouse.seal_dataset(dataset_id=dataset.dataset_id, dataset_version=dataset.dataset_version)
    return Fixture(
        warehouse, registry, calendar, settlement, coverage, tuple(sessions), start, end, names
    )


def paths(count=2, days=12):
    a = (100, 99, 98, 105, 112, 114, 112, 111, 103, 98, 100, 107)
    b = (100, 101, 103, 102, 104, 106, 110, 116, 119, 118, 121, 125)
    return {
        **{
            f"EQ{i:02d}": [(a if i % 2 == 0 else b)[j % len(a)] + 2 * i for j in range(days)]
            for i in range(count)
        },
        BENCHMARK: [100 + (j % 12) // 3 for j in range(days)],
    }
