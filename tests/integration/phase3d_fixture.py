"""Synthetic intraday scenarios shared by integrated tests and the benchmark."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import polars as pl

from quantedge.backtesting import BacktestConfig, SimulationExecutionPolicy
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
    Timeframe,
    TradingDayEntry,
)
from quantedge.portfolio import (
    AccountingPolicy,
    HoldingIntent,
    IntradayEodPolicy,
    PositionSizingPolicy,
    ProductType,
    SizingMethod,
    build_synthetic_nse_equity_fee_schedule,
)
from quantedge.storage import DatasetIdentity, HistoricalWarehouse, WarehouseConfig, WarehouseLayer
from quantedge.strategies import (
    MeanReversionConfig,
    OpeningRangeBreakout,
    OpeningRangeConfig,
    StatisticalMeanReversion,
    VwapTrendConfig,
    VwapTrendFollowing,
)


@dataclass(frozen=True)
class Bar:
    opening: int  # scaled by 10,000
    high: int
    low: int
    close: int
    volume: int = 100_000
    delay: int = 0


def price(value: int | str) -> int:
    return int(Decimal(value) * 10_000)


def bar(close, *, opening=None, high=None, low=None, volume=100_000, delay=0):
    c = price(close)
    o = c if opening is None else price(opening)
    return Bar(
        o,
        max(c, o) + 2_000 if high is None else price(high),
        min(c, o) - 2_000 if low is None else price(low),
        c,
        volume,
        delay,
    )


def scenarios():
    return (
        (
            OpeningRangeBreakout(OpeningRangeConfig(range_minutes=3, stop_fraction=Decimal(".02"))),
            [bar(x) for x in (100, 100, 100, 101, 102, 102, 103, 97, 97)],
        ),
        (
            VwapTrendFollowing(
                VwapTrendConfig(
                    fast_ema=1,
                    slow_ema=2,
                    pullback_tolerance=Decimal(".03"),
                    stop_fraction=Decimal(".04"),
                )
            ),
            [bar(x) for x in (100, 106, 98, "100.5", 103, 105, 105, 105, 103, 102, 102)],
        ),
        (
            StatisticalMeanReversion(
                MeanReversionConfig(
                    period=3,
                    entry_z=Decimal("1.2"),
                    recovery_z=Decimal(".8"),
                    confirmation_bars=1,
                    stop_fraction=Decimal(".025"),
                )
            ),
            [bar(x) for x in (100, 100, 90, 91, 92, 92, 94, 94)],
        ),
    )


def fixture(root: Path, strategy, bars, *, instruments=1, sessions=1, pad=True, lot_size=1):
    known = datetime(2024, 12, 31, tzinfo=UTC)
    schedule = SessionSchedule(local_close=time(9, 50))
    names = [f"NSE:EQ:SYNTH_{i:03d}" for i in range(instruments)]
    registry = InstrumentRegistry.from_instruments(
        Instrument(
            instrument_id=name,
            instrument_type=InstrumentType.EQUITY,
            exchange=Exchange.NSE,
            segment=MarketSegment.CM,
            symbol=f"SYNTH_{i:03d}",
            listing_date=known.date(),
            specifications=(
                InstrumentSpecification(
                    spec_effective_from=known.date(),
                    lot_size=lot_size,
                    tick_size=Decimal("0.05"),
                    is_tradable=True,
                    provider_symbols={"synthetic": name},
                ),
            ),
        )
        for i, name in enumerate(names)
    )
    calendar_entries = []
    days = []
    day = date(2025, 1, 1)
    while len(days) < sessions:
        trading = day.weekday() < 5
        calendar_entries.append(
            TradingDayEntry(
                trading_date=day,
                is_trading_day=trading,
                session=schedule if trading else None,
                availability_time_utc=known,
                availability_source="OBSERVED",
            )
        )
        if trading:
            days.append(day)
        day += timedelta(days=1)
    calendar = ExchangeCalendar.from_entries(calendar_entries)
    opening = calendar.session_bounds_utc(days[0])[0]
    final = calendar.session_bounds_utc(days[-1])[1]
    warehouse = HistoricalWarehouse(
        WarehouseConfig(warehouse_root=root, catalog_path=root / "catalog.sqlite")
    )
    dataset = DatasetIdentity(
        layer=WarehouseLayer.SILVER,
        dataset_id="phase3d_synthetic",
        dataset_version="v1",
        source="synthetic",
        adjustment_status=AdjustmentStatus.RAW,
    )
    if pad:
        bars = [*bars, *([bars[-1]] * (35 - len(bars)))]
    rows = []
    for day in days:
        day_open = calendar.session_bounds_utc(day)[0]
        for name in names:
            for i, candle in enumerate(bars):
                if candle is None:
                    continue
                start = day_open + timedelta(minutes=i)
                end = start + timedelta(minutes=1)
                rows.append(
                    {
                        "instrument_id": name,
                        "timeframe": Timeframe.M1.value,
                        "bar_open_time": start,
                        "bar_close_time": end,
                        "event_time": end,
                        "availability_time": end + timedelta(seconds=candle.delay),
                        "availability_source": "OBSERVED",
                        "ingestion_time": final + timedelta(days=1),
                        "timestamp_provenance": "synthetic:phase3d",
                        "open": candle.opening,
                        "high": candle.high,
                        "low": candle.low,
                        "close": candle.close,
                        "volume": candle.volume,
                        "source": "synthetic",
                        "adjustment_status": "RAW",
                        "schema_version": CANDLE_SCHEMA_VERSION,
                        "is_complete": True,
                        "quality_flags": [],
                    }
                )
    warehouse.write_silver_candles(pl.DataFrame(rows, schema=CANDLE_POLARS_SCHEMA), dataset=dataset)
    warehouse.seal_dataset(dataset_id=dataset.dataset_id, dataset_version=dataset.dataset_version)
    config = BacktestConfig(
        strategy_id=strategy.strategy_id,
        dataset_id=dataset.dataset_id,
        dataset_version=dataset.dataset_version,
        adjustment_status=AdjustmentStatus.RAW,
        start_time_utc=opening,
        end_time_utc=final,
        instrument_ids=tuple(names),
        timeframes=(Timeframe.M1,),
        allow_synthetic_data=True,
        collect_signals=True,
        features=FeatureConfig(specs=strategy.required_features)
        if strategy.required_features
        else None,
        execution_policy=SimulationExecutionPolicy(),
        accounting_policy=AccountingPolicy(
            default_product_type=ProductType.INTRADAY,
            holding_intent=HoldingIntent.INTRADAY_SQUARE_OFF,
            intraday_eod_policy=IntradayEodPolicy.FORCE_LIQUIDATE_AT_ELIGIBLE_BAR,
            intraday_square_off_lead_minutes=5,
        ),
        sizing_policy=PositionSizingPolicy(
            method=SizingMethod.STOP_DISTANCE_RISK,
            stop_risk_amount_inr=Decimal("100"),
        ),
        fee_schedules=(build_synthetic_nse_equity_fee_schedule(),),
    )
    return warehouse, registry, calendar, config
