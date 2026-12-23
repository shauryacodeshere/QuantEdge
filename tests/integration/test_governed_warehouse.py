"""Synthetic warehouse sealing, governed execution and adversarial boundary coverage."""

from dataclasses import dataclass
from datetime import time, timedelta
from decimal import Decimal

import pytest

from quantedge.backtesting import (
    AvailabilityPolicy,
    BacktestConfig,
    BacktestDataError,
    BacktestGovernanceError,
    BacktestSimulationPolicy,
    CorporateActionCoverage,
    ExecutionTimingPolicy,
    ResearchRunMode,
    run_backtest_replay,
)
from quantedge.backtesting.execution_sim import GovernedIntradayPolicy, SimulationExecutionPolicy
from quantedge.backtesting.orders import OrderStatus
from quantedge.core import ExecutionMode
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    InstrumentRegistry,
    SessionSchedule,
    Timeframe,
    TradingDayEntry,
    candles_to_polars,
)
from quantedge.portfolio import (
    AccountingPolicy,
    IntradayEodPolicy,
    OrderSide,
    ProductType,
    SettlementCalendar,
    SettlementVerificationStatus,
    build_synthetic_nse_equity_fee_schedule,
)
from quantedge.reference_data import LocalFixtureBundle, ReferenceDataRepository, SourceProvenance
from quantedge.research.governed_warehouse import (
    GovernedStrategyBinding,
    GovernedWarehouseResult,
    run_governed_warehouse_replay,
)
from quantedge.risk import DecisionStatus, LossMonitor, LossStatus
from quantedge.storage import (
    DatasetIdentity,
    GovernanceStatus,
    HistoricalWarehouse,
    WarehouseConfig,
    WarehouseLayer,
)
from quantedge.strategies import BarCountProbeStrategy, SignalDirection
from tests.integration.test_phase2a_backtest_replay import _candle
from tests.unit.test_governed_replay import OPEN, PEER, SYMBOL, complete_policy
from tests.unit.test_pretrade_risk import instrument, sector, strategy_budget

MINUTE = timedelta(minutes=1)
CLOSE = OPEN + 14 * MINUTE
DAY = OPEN.date()
OWNERS = {"fixture": ProductType.DELIVERY, "other": ProductType.INTRADAY}


@dataclass
class Fixture:
    arguments: dict
    snapshot: object
    source: SourceProvenance

    def run(self, **updates):
        return run_governed_warehouse_replay(**(self.arguments | updates))


class OneShot(BarCountProbeStrategy):
    def on_market_observation(self, batch, context):
        signals = super().on_market_observation(batch, context)
        return tuple(
            signal
            for signal in signals
            if signal.legs[0].direction == SignalDirection.LONG
            and len(context.get_history(self._target_instrument_id, Timeframe.M1)) == 5
        )

    def on_warmup_observation(self, batch, context):
        super().on_warmup_observation(batch, context)
        assert context.is_warmup and not context.portfolio_snapshot.holdings.get(
            self._target_instrument_id
        )


def binding(owner, *, name=SYMBOL, quantity=5, proposer=None):
    return GovernedStrategyBinding(
        OneShot(
            strategy_id=owner,
            target_instrument_id=name,
            emit_every_n_bars=1,
            record_observations=False,
        ),
        request_quantity=quantity,
        stop_distance_ticks=100,
        proposer=proposer,
    )


def setup(
    path,
    *,
    owners=("fixture",),
    symbols=(SYMBOL,),
    requests=None,
    missing=(),
    delayed=None,
    zero=(),
    prices=None,
    seal=True,
    adjustment=AdjustmentStatus.RAW,
    warmup=4,
    lifecycle=(),
    sessions=1,
    incomplete=(),
    volumes=None,
    buckets=16,
    reverse_instruments=False,
    closing_grace=5,
    max_valuation_age=None,
):
    path.mkdir(parents=True, exist_ok=True)
    ref = ReferenceDataRepository(path / "reference.sqlite")
    source = SourceProvenance(
        source_id="synthetic_5d2d", source_name="Synthetic governed warehouse", is_synthetic=True
    )
    ref.import_bundle(
        LocalFixtureBundle(
            is_synthetic=True,
            provenance=source,
            calendar_entries=tuple(
                TradingDayEntry(
                    trading_date=DAY + timedelta(days=day),
                    is_trading_day=True,
                    session=SessionSchedule(local_open=time(9, 15), local_close=time(9, 29)),
                    source_id=source.source_id,
                    availability_source="OBSERVED",
                    availability_time_utc=OPEN - timedelta(days=1),
                )
                for day in range(sessions)
            ),
            lifecycle_events=lifecycle,
        )
    )
    snapshot = ref.create_snapshot(now_utc=OPEN)
    root = path / "warehouse"
    wh = HistoricalWarehouse(
        WarehouseConfig(
            warehouse_root=root, catalog_path=root / "catalog.sqlite", instrument_buckets=buckets
        )
    )
    registry = InstrumentRegistry.from_instruments(
        instrument(
            lifecycle_events=tuple(row for row in lifecycle if row.instrument_id == name)
        ).model_copy(update={"instrument_id": name, "symbol": name})
        for name in symbols
    )
    rows = []
    for n in range(14 * sessions):
        for name in symbols:
            if n in missing:
                continue
            opened = OPEN + timedelta(days=n // 14) + (n % 14) * MINUTE
            seconds = (delayed or {}).get((n, name), (delayed or {}).get(n, 0))
            available = opened + MINUTE + timedelta(seconds=seconds)
            quote = Decimal((100, 101, 100, 102, 100)[n % 5] if n < 5 else 100)
            op, lo, cl = tuple(map(Decimal, (prices or {}).get(n, (quote, quote, quote))))
            rows.append(
                _candle(
                    name,
                    opened,
                    avail_utc=available,
                    avail_src=AvailabilitySource.OBSERVED,
                    vol=0 if n in zero else (volumes or {}).get(n, 200),
                ).model_copy(
                    update={
                        "open": op,
                        "low": lo,
                        "high": max(op, cl),
                        "close": cl,
                        "adjustment_status": adjustment,
                        "is_complete": n not in incomplete,
                    }
                )
            )
    wh.write_silver_candles(
        candles_to_polars(
            sorted(rows, key=lambda row: row.instrument_id, reverse=True)
            if reverse_instruments
            else rows
        ),
        dataset=DatasetIdentity(
            dataset_id="synthetic_governed",
            dataset_version="v1",
            layer=WarehouseLayer.SILVER,
            source="synthetic",
            adjustment_status=adjustment,
            governance=GovernanceStatus(reference_snapshot_id=snapshot.snapshot_id),
        ),
    )
    if seal:
        wh.seal_dataset(dataset_id="synthetic_governed", dataset_version="v1")
    raw_policy = complete_policy()
    policy = raw_policy.model_validate(
        raw_policy.model_dump()
        | {
            "loss": raw_policy.loss.model_dump()
            | {
                "closing_grace_seconds": closing_grace,
                "max_valuation_age_seconds": max_valuation_age
                or raw_policy.loss.max_valuation_age_seconds,
            },
            "allocation": raw_policy.allocation.model_dump()
            | {
                "strategies": tuple(
                    strategy_budget(owner, product=OWNERS[owner]) for owner in owners
                ),
            },
        }
    )
    config = BacktestConfig(
        dataset_id="synthetic_governed",
        dataset_version="v1",
        strategy_id=owners[0],
        instrument_ids=symbols,
        timeframes=(Timeframe.M1,),
        adjustment_status=adjustment,
        start_time_utc=OPEN,
        end_time_utc=CLOSE + timedelta(days=sessions - 1, seconds=closing_grace),
        allow_synthetic_data=True,
        warmup_bars=warmup,
        simulation_policy=BacktestSimulationPolicy(
            availability_policy=AvailabilityPolicy.OBSERVED_ONLY,
            execution_timing=ExecutionTimingPolicy(execution_delay_seconds=0),
        ),
        execution_policy=SimulationExecutionPolicy(
            governed_intraday=GovernedIntradayPolicy(
                entry_cutoff_minutes=4, square_off_lead_minutes=3
            )
        ),
        accounting_policy=AccountingPolicy(
            initial_capital=10000,
            owner_selective_lots=True,
            owner_selective_products=True,
            intraday_eod_policy=IntradayEodPolicy.FORCE_LIQUIDATE_AT_ELIGIBLE_BAR,
            intraday_square_off_lead_minutes=3,
        ),
        fee_schedules=(build_synthetic_nse_equity_fee_schedule(),),
    )
    arguments = dict(
        warehouse=wh,
        config=config,
        risk_policy=policy,
        registry=registry,
        reference_repository=ref,
        corporate_action_coverage=CorporateActionCoverage(
            covered_instrument_ids=symbols,
            covered_from_date=DAY,
            covered_to_date=DAY + timedelta(days=sessions - 1),
            is_verified=True,
            source_id=snapshot.snapshot_id,
        ),
        settlement_calendar=SettlementCalendar(
            calendar_id="synthetic_5d2d",
            verification_status=SettlementVerificationStatus.SYNTHETIC_TEST,
            settlement_business_dates={DAY + timedelta(days=day) for day in range(sessions)},
        ),
        sectors=tuple(
            sector(
                name, reference_sha256=snapshot.content_fingerprint_sha256, available_at_utc=OPEN
            )
            for name in symbols
        ),
        strategies=tuple(
            binding(owner, quantity=(requests or {}).get(owner, 5)) for owner in owners
        ),
    )
    return Fixture(arguments, snapshot, source)


@pytest.mark.parametrize("owners", [("fixture",), ("other",), ("fixture", "other")])
def test_synthetic_warehouse_financials_and_determinism(tmp_path, owners):
    fixture = setup(tmp_path, owners=owners)
    result = fixture.run()
    again = fixture.run(strategies=tuple(reversed(fixture.arguments["strategies"])))
    assert result.result_sha256 == again.result_sha256
    assert result.status == "completed"
    assert result.execution_scope == "fully_governed_synthetic_warehouse"
    assert result.coverage.expected_minutes == result.coverage.observations_read == 14
    assert result.drawdown is not None and result.accounting.equity_history_total_count >= 14
    assert result.clock.warmup_steps == 4
    assert [d.status for d in result.replay.decisions] == [DecisionStatus.APPROVED] * len(owners)
    assert len(result.intents) == len(owners)
    assert all(
        row.recognized_at_utc > OPEN + 5 * MINUTE
        for row in result.replay.execution.entry_revalidation
    )
    rows = {row.strategy_id: row for row in result.accounting.owner_positions}
    if "fixture" in owners:
        assert rows["fixture"].quantity == rows["fixture"].reserved_sell_quantity == 5
    if "other" in owners:
        assert rows["other"].quantity == rows["other"].reserved_sell_quantity == 0
    equity = result.replay.final_equity
    assert equity.total_equity == equity.cash_balance + equity.positions_market_value
    assert equity.total_equity == 10000 + equity.net_realized_pnl + equity.net_unrealized_pnl
    assert sum(row.cumulative_fees for row in rows.values()) == equity.cumulative_transaction_costs
    assert GovernedWarehouseResult.model_validate_json(result.model_dump_json()) == result


def test_risk_reduction_rejection_and_invalidated_matching(tmp_path):
    fixture = setup(tmp_path / "reduced", requests={"fixture": 100})
    result = fixture.run()
    assert result.replay.decisions[0].status == DecisionStatus.REDUCED
    assert result.replay.execution.entry_revalidation[0].permitted_quantity < 100
    assert fixture.run(sectors=()).replay.decisions[0].status == DecisionStatus.REJECTED
    gap = setup(tmp_path / "gap", prices={5: ("105", "104", "105")}).run()
    assert len(gap.replay.execution.fills) == 0
    assert gap.replay.execution.final_orders[0].status == OrderStatus.CANCELLED
    assert not gap.replay.execution.entry_revalidation[0].reason.endswith("INVALIDATED")


def test_delayed_close_is_valuation_only_and_residual_is_not_completed(tmp_path):
    data = setup(tmp_path, owners=("other",), missing=(11,), zero=(12,), delayed={13: 1})
    result = data.run(loss_journal_path=tmp_path / "halt.sqlite")
    assert result.status == "unresolved_exposure"
    assert [f.side for f in result.replay.execution.fills] == [OrderSide.BUY]
    closing = result.replay.final_loss.last_good.closing
    assert closing.economic_at_utc == CLOSE
    assert closing.marks[0].available_at_utc == CLOSE + timedelta(seconds=1)
    assert result.accounting.owner_positions[0].quantity == 5
    terminal = result.replay.final_loss
    assert terminal.status == LossStatus.EMERGENCY_HALT
    restored = LossMonitor.restore(
        tmp_path / "halt.sqlite", data.arguments["risk_policy"], terminal.portfolio_id
    )
    assert restored.state() == terminal


def test_missing_delivery_close_incomplete_terminal_valuation(tmp_path):
    f = setup(tmp_path, missing=(13,))
    result = f.run()
    assert result.status == "incomplete_terminal_valuation"
    assert result.coverage.eligible_valuation_minutes == 13


@pytest.mark.parametrize(
    "issue", ["unsealed", "checksum", "adjusted", "reference", "mode", "profile"]
)
def test_inconsistent_warehouse_evidence_rejected_before_journal(tmp_path, issue):
    f = setup(
        tmp_path,
        seal=issue != "unsealed",
        adjustment=AdjustmentStatus.PROVIDER_ADJUSTED
        if issue == "adjusted"
        else AdjustmentStatus.RAW,
    )
    args = {}
    if issue == "checksum":
        file = next((tmp_path / "warehouse").rglob("*.parquet"))
        payload = file.read_bytes()
        file.write_bytes(payload[:-1] + bytes([payload[-1] ^ 1]))
    if issue == "reference":
        args["sectors"] = (sector(SYMBOL),)
    if issue == "mode":
        args["config"] = f.arguments["config"].model_copy(
            update={
                "run_mode": ResearchRunMode.AUTHORITATIVE_BACKTEST,
                "allow_synthetic_data": False,
            }
        )
    if issue == "profile":
        args["config"] = f.arguments["config"].model_copy(update={"execution_policy": None})
    journal = tmp_path / "never.sqlite"
    with pytest.raises((BacktestDataError, BacktestGovernanceError)):
        f.run(loss_journal_path=journal, **args)
    assert not journal.exists()


@pytest.mark.parametrize(
    "attack", ["foreign owner", "paper", "unknown signal", "wrong product", "pre-eligibility"]
)
def test_custom_proposer_cannot_escape_signal_and_risk_scope(tmp_path, attack):
    from quantedge.backtesting import FixedLotSyntheticIntentProposer

    class SpoofingProposer(FixedLotSyntheticIntentProposer):
        def propose_intents(self, **kwargs):
            intents = super().propose_intents(**kwargs)
            changes = {
                "foreign owner": {"strategy_id": "other"},
                "paper": {"execution_mode": ExecutionMode.PAPER},
                "unknown signal": {"signal_id": "fake_signal"},
                "wrong product": {"product_type": ProductType.INTRADAY},
                "pre-eligibility": {"earliest_executable_time_utc": OPEN},
            }
            return tuple(
                intent.model_copy(update={"product_type": ProductType.DELIVERY} | changes[attack])
                for intent in intents
            )

    data = setup(tmp_path)
    with pytest.raises(BacktestGovernanceError, match="scope"):
        data.run(strategies=(binding("fixture", proposer=SpoofingProposer(quantity_per_signal=5)),))
    with pytest.raises(BacktestGovernanceError, match="explicit synthetic warehouse"):
        run_backtest_replay(
            warehouse=data.arguments["warehouse"],
            config=data.arguments["config"],
            strategy=binding("fixture").strategy,
            registry=data.arguments["registry"],
        )


def test_stale_market_approval_is_rejected_before_delayed_bar_fill(tmp_path):
    fixture = setup(tmp_path, delayed={5: 1})
    base = fixture.arguments["risk_policy"]
    policy = base.model_copy(update={"max_market_age_seconds": 60})
    result = fixture.run(risk_policy=policy)
    assert result.replay.decisions[0].status == DecisionStatus.APPROVED
    (evidence,) = result.replay.execution.entry_revalidation
    assert evidence.permitted_quantity == 0
    assert evidence.reason == "GOVERNED_APPROVAL_INVALIDATED"
    assert evidence.recognized_at_utc == OPEN + 6 * MINUTE + timedelta(seconds=1)
    assert not result.replay.execution.fills
    assert result.replay.final_equity.reserved_cash == 0


def test_protection_installation_failure_preserves_fill_then_recovers(tmp_path):
    f = setup(tmp_path)

    def fail_stop(stage):
        if stage == "after_governed_protect_reservation":
            raise RuntimeError("injected synthetic protection installation failure")

    result = f.run(_commit_fault_hook=fail_stop)
    assert [fill.side for fill in result.replay.execution.fills] == [OrderSide.BUY, OrderSide.SELL]
    (failure,) = result.replay.execution.protection_failures
    assert failure.recovery_status == "filled" and failure.exposure_resolution == "closed"
    assert failure.recovery_attempted_at_utc > failure.failed_at_utc
    assert result.replay.final_loss.status == LossStatus.EMERGENCY_HALT
    assert result.accounting.owner_positions[0].quantity == 0


def test_scoped_warehouse_emergency_retains_other_owner(tmp_path):
    from quantedge.backtesting.orders import LiquidationScope
    from quantedge.research.governed_warehouse import GovernedWarehouseEmergency

    f = setup(tmp_path, owners=("fixture", "other"))
    command = GovernedWarehouseEmergency(
        at_utc=OPEN + 7 * MINUTE,
        operator_id="research-owner",
        detail="synthetic emergency",
        scope=(
            LiquidationScope(
                strategy_id="fixture",
                instrument_id=SYMBOL,
                product_type=ProductType.DELIVERY,
            ),
        ),
    )
    result = f.run(emergency_commands=(command,))
    assert not result.unapplied_emergency_cutoffs
    first, second = result.accounting.owner_positions
    assert first.quantity == second.quantity == 0
    assert result.replay.final_loss.status == LossStatus.EMERGENCY_HALT
    transitions = result.replay.execution.liquidation_events
    assert [(row.trigger, row.scope.strategy_id) for row in transitions] == [
        ("emergency", "fixture"),
        ("square_off", "other"),
    ]
    assert transitions[0].authority_sha256
    with pytest.raises(BacktestGovernanceError, match="unauthorized"):
        f.run(emergency_commands=(command.model_copy(update={"operator_id": "outside"}),))


def test_timed_warmup_program_does_not_propose_or_admit(tmp_path):
    data = setup(tmp_path)
    config = data.arguments["config"].model_copy(
        update={
            "warmup_bars": 0,
            "warmup_until_utc": OPEN + 6 * MINUTE,
        }
    )
    result = data.run(config=config)
    assert result.strategy_states[0].warmup_bars_seen == 5
    assert not result.intents and not result.replay.execution.final_orders


def test_governed_artifact_rejects_changed_accounting_or_scope(tmp_path):
    from pydantic import ValidationError

    result = setup(tmp_path).run()
    data = result.model_dump(mode="json")
    data["accounting"]["cash_ledger_sha256"] = "f" * 64
    with pytest.raises(ValidationError, match="consistency"):
        GovernedWarehouseResult.model_validate(data)
    data = result.model_dump(mode="json")
    data["execution_scope"] = "authoritative"
    with pytest.raises(ValidationError, match="fully_governed_synthetic_warehouse"):
        GovernedWarehouseResult.model_validate(data)


def test_archived_lifecycle_conflict_fails_closed(tmp_path):
    from quantedge.market_data import InstrumentLifecycleEvent

    event = InstrumentLifecycleEvent(
        event_id="synthetic_later_suspension",
        instrument_id=SYMBOL,
        event_type="TEMPORARY_SUSPENSION",
        effective_date=DAY,
        availability_source="OBSERVED",
        availability_time_utc=CLOSE,
        ingestion_time_utc=CLOSE,
        source_id="synthetic_5d2d",
    )
    data = setup(tmp_path, lifecycle=(event,))
    with pytest.raises(BacktestGovernanceError, match="Conflicting archived lifecycle"):
        data.run(registry=InstrumentRegistry.from_instruments((instrument(),)))


def test_custom_valid_buy_still_requires_independent_risk_admission(tmp_path):
    from quantedge.backtesting import FixedLotSyntheticIntentProposer
    from quantedge.portfolio import TimeInForce

    class OwnerBoundProposer(FixedLotSyntheticIntentProposer):
        def propose_intents(self, **kwargs):
            return tuple(
                intent.model_copy(update={"product_type": ProductType.DELIVERY})
                for intent in super().propose_intents(**kwargs)
            )

    data = setup(tmp_path)
    result = data.run(
        strategies=(
            binding(
                "fixture",
                proposer=OwnerBoundProposer(
                    quantity_per_signal=100,
                    time_in_force=TimeInForce.IOC,
                ),
            ),
        )
    )
    assert result.replay.decisions[0].status == DecisionStatus.REDUCED
    decision = result.replay.decisions[0]
    assert result.replay.execution.final_orders[0].requested_quantity == decision.quantity
    assert decision.quantity < result.intents[0].proposal.intent.legs[0].quantity


def test_two_instruments_use_only_aligned_observed_warehouse_returns(tmp_path):
    data = setup(tmp_path, symbols=(SYMBOL, PEER), owners=("fixture", "other"))
    result = data.run(strategies=(binding("fixture"), binding("other", name=PEER)))
    assert result.coverage.instruments == 2
    assert len(result.replay.execution.entry_revalidation) == 2
    first, second = result.replay.decisions
    assert first.status == second.status == DecisionStatus.APPROVED
    (correlation,) = second.sizing.concentration.correlations
    assert correlation.instrument_id == SYMBOL and correlation.observations == 4
    assert correlation.coefficient == pytest.approx(1)


def test_delayed_close_becomes_next_session_loss_baseline(tmp_path):
    fixture = setup(tmp_path, sessions=2, delayed={13: 1})
    result = fixture.run()
    assert result.status == "completed"
    assert result.coverage.sessions == 2
    baseline = result.replay.final_loss.day_baseline
    assert baseline.closing.economic_at_utc == CLOSE
    assert baseline.marked_at_utc == CLOSE + timedelta(seconds=1)
    assert result.replay.final_loss.week_baseline.marked_at_utc == OPEN


def test_incomplete_market_bar_cannot_match_approved_entry(tmp_path):
    data = setup(tmp_path, incomplete=(5,))
    result = data.run()
    assert result.replay.decisions[0].status == DecisionStatus.APPROVED
    assert not result.replay.execution.fills
    assert result.coverage.non_executable == 1
    assert result.replay.execution.final_orders[0].status == OrderStatus.CANCELLED


def test_strategy_exit_uses_existing_owner_stop_handoff(tmp_path):
    class WithExit(OneShot):
        def on_market_observation(self, batch, context):
            if context.current_time_utc == OPEN + 8 * MINUTE:
                return BarCountProbeStrategy.on_market_observation(self, batch, context)
            return super().on_market_observation(batch, context)

    data = setup(tmp_path)
    strategy = GovernedStrategyBinding(
        WithExit(
            strategy_id="fixture",
            target_instrument_id=SYMBOL,
            emit_every_n_bars=1,
            record_observations=False,
        ),
        request_quantity=5,
        stop_distance_ticks=100,
    )
    result = data.run(strategies=(strategy,))
    assert [fill.side for fill in result.replay.execution.fills] == [OrderSide.BUY, OrderSide.SELL]
    assert result.intents[-1].exit_outcome == "owner_exit_scheduled"
    assert result.accounting.owner_positions[0].quantity == 0
    assert result.replay.final_equity.unsettled_cash > 0
