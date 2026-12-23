"""Deterministic event-driven backtest replay engine (Phase 2A)."""

from __future__ import annotations

import hashlib
import json
import shutil
import subprocess
import time
import uuid
from collections.abc import Mapping
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Protocol, runtime_checkable

from quantedge.backtesting.clock import SimulationClock
from quantedge.backtesting.contracts import (
    BacktestConfig,
    BacktestReplayResult,
    BacktestRunIdentity,
    BacktestRunLifecycleState,
    CorporateActionCoverage,
    DatasetSnapshotRef,
    QualityReportRef,
    ReplayStateSnapshot,
    ReproducibilityManifest,
    ResearchRunMode,
    SessionClosingValuation,
    SimulationDiagnostics,
    SourceIdentityRecord,
    validate_authoritative_accounting_policy,
    validate_authoritative_execution_policy,
)
from quantedge.backtesting.delivery import DeliveryOrderManager, validate_delivery_replay
from quantedge.backtesting.exceptions import (
    BacktestConfigError,
    BacktestGovernanceError,
    BacktestLookaheadError,
)
from quantedge.backtesting.execution_sim import (
    OhlcExecutionSimulator,
    SimulationExecutionPolicy,
)
from quantedge.backtesting.fingerprints import (
    accounting_digest,
    canonical_bytes,
    execution_digest,
    result_digest,
)
from quantedge.backtesting.intraday import IntradayOrderManager, validate_intraday_replay
from quantedge.backtesting.orders import ExecutionReport, FillRecord
from quantedge.backtesting.replay import (
    ReplayCounters,
    TimeBoundedStrategyContext,
    iter_chronological_batches,
    strategy_configuration_registry,
    validate_replay_dataset_and_files,
)
from quantedge.backtesting.run_store import BacktestRunStore
from quantedge.backtesting.universe import resolve_universe
from quantedge.core import ExecutionMode
from quantedge.features.contracts import FeatureSource
from quantedge.features.engine import FeatureEngine
from quantedge.market_data import (
    IST,
    AdjustmentStatus,
    ExchangeCalendar,
    InstrumentNotFoundError,
    InstrumentRegistry,
    InstrumentType,
)
from quantedge.portfolio import (
    AccountingPolicy,
    AccountingReport,
    EffectiveFeeSchedule,
    FeeScheduleRegistry,
    IntradayEodPolicy,
    MarketValuationQuote,
    OrderIntent,
    OrderIntentLeg,
    OrderSide,
    OrderType,
    PortfolioAccountant,
    PositionSizingPolicy,
    ProductType,
    SettlementCalendar,
    SettlementVerificationStatus,
    TimeInForce,
    TransactionCostEngine,
    UnsupportedCorporateActionError,
)
from quantedge.quality import READINESS_POLICY_VERSION, QualityReportStore, ResearchPurpose
from quantedge.reference_data import (
    CorporateActionLedger,
    CorporateActionRecord,
    ReferenceDataRepository,
)
from quantedge.storage import HistoricalWarehouse
from quantedge.strategies import (
    ObservationBatch,
    PortfolioView,
    SignalDirection,
    Strategy,
    StrategyError,
    TradingSignal,
)
from quantedge.strategies.delivery import ActiveDeliveryConfig, DeliveryStrategy, EmaSwingConfig
from quantedge.strategies.intraday import IntradayStrategy, MeanReversionConfig


@runtime_checkable
class OrderIntentProposer(Protocol):
    """Minimal replay adapter translating signals/observations into `OrderIntent` proposals.

    Note: Phase 2B replay adapters are synthetic/fixed-lot test hooks ONLY — not Phase 2C
    portfolio capital allocation, position sizing, or independent risk gating.
    """

    def propose_intents(
        self,
        *,
        signals: tuple[TradingSignal, ...],
        batch: ObservationBatch,
        visible_fills: tuple[FillRecord, ...],
        positions: Mapping[str, int],
    ) -> tuple[OrderIntent, ...]:
        """Return causal `OrderIntent` objects whose `earliest_executable_time_utc >= tick`."""


class FixedLotSyntheticIntentProposer:
    """Deterministic synthetic intent adapter for Phase 2B replay & benchmark verification."""

    def __init__(
        self,
        *,
        quantity_per_signal: int = 100,
        order_type: OrderType = OrderType.MARKET,
        time_in_force: TimeInForce = TimeInForce.DAY,
        limit_offset: Decimal = Decimal("0.00"),
    ) -> None:
        if quantity_per_signal <= 0:
            raise BacktestConfigError("quantity_per_signal must be >= 1.")
        if order_type in (OrderType.STOP_MARKET, OrderType.STOP_LIMIT):
            raise BacktestConfigError(
                "FixedLotSyntheticIntentProposer supports MARKET and LIMIT synthetic replay only."
            )
        self._qty = quantity_per_signal
        self._order_type = order_type
        self._tif = time_in_force
        self._limit_offset = limit_offset
        self._intent_seq = 0

    def propose_intents(
        self,
        *,
        signals: tuple[TradingSignal, ...],
        batch: ObservationBatch,
        visible_fills: tuple[FillRecord, ...],
        positions: Mapping[str, int],
    ) -> tuple[OrderIntent, ...]:
        """Translate LONG/EXIT `TradingSignal` legs into deterministic fixed-lot `OrderIntent`s."""
        _ = visible_fills
        latest_close: dict[str, Decimal] = {}
        for obs in batch.observations:
            latest_close[obs.instrument_id] = obs.close_decimal()

        out: list[OrderIntent] = []
        for sig in signals:
            legs: list[OrderIntentLeg] = []
            for leg in sig.legs:
                if leg.direction == SignalDirection.LONG:
                    side = OrderSide.BUY
                    qty = self._qty * leg.ratio
                elif leg.direction == SignalDirection.EXIT:
                    held = positions.get(leg.instrument_id, 0)
                    if held <= 0:
                        continue
                    side = OrderSide.SELL
                    qty = held
                else:
                    continue
                lim_px: Decimal | None = None
                if self._order_type == OrderType.LIMIT:
                    ref_px = latest_close.get(leg.instrument_id, Decimal("1000.00"))
                    lim_px = (
                        ref_px - self._limit_offset
                        if side == OrderSide.BUY
                        else ref_px + self._limit_offset
                    )
                legs.append(
                    OrderIntentLeg(
                        instrument_id=leg.instrument_id,
                        side=side,
                        quantity=qty,
                        order_type=self._order_type,
                        limit_price=lim_px,
                        time_in_force=self._tif,
                    )
                )
            if not legs:
                continue
            self._intent_seq += 1
            intent_id = f"int_synth_{self._intent_seq:08d}"
            out.append(
                OrderIntent(
                    intent_id=intent_id,
                    idempotency_key=f"idem_{intent_id}",
                    signal_id=sig.signal_id,
                    strategy_id=sig.strategy_id,
                    execution_mode=ExecutionMode.BACKTEST,
                    event_time_utc=sig.event_time_utc,
                    processing_time_utc=sig.decision_time_utc,
                    earliest_executable_time_utc=sig.earliest_executable_time_utc,
                    legs=tuple(legs),
                    estimated_notional=Decimal("100000"),
                    estimated_margin_required=Decimal("0"),
                )
            )
        return tuple(out)


def _sha256_file_list(root: Path, rel_paths: list[Path]) -> str:
    hasher = hashlib.sha256()
    for rel in rel_paths:
        target = root / rel
        hasher.update(rel.as_posix().encode("utf-8"))
        hasher.update(b"\x00")
        hasher.update(target.read_bytes())
        hasher.update(b"\x00")
    return hasher.hexdigest()


def resolve_source_identity(
    repo_root: Path | None = None, *, package_dir: Path | None = None
) -> SourceIdentityRecord:
    """Compute honest code/lockfile digests & Git cleanliness excluding secrets and datasets."""
    root = (repo_root or Path.cwd()).resolve()

    src_dir = package_dir or root / "src" / "quantedge"
    source_files: list[Path] = []
    if src_dir.is_dir():
        source_files.extend(
            p.relative_to(root)
            for p in sorted(src_dir.rglob("*.py"))
            if "__pycache__" not in p.parts and not p.is_symlink()
        )
    configs_dir = root / "configs"
    if package_dir is None and configs_dir.is_dir():
        source_files.extend(
            p.relative_to(root)
            for p in sorted(configs_dir.glob("*.toml"))
            if p.is_file() and not p.is_symlink()
        )
    for rel_name in ("pyproject.toml",):
        p = root / rel_name
        if p.is_file() and not p.is_symlink():
            source_files.append(Path(rel_name))
    source_files = sorted(set(source_files), key=lambda item: item.as_posix())
    source_sha = _sha256_file_list(root, source_files)

    lock_path = root / "uv.lock"
    lock_sha = (
        hashlib.sha256(lock_path.read_bytes()).hexdigest()
        if lock_path.is_file() and not lock_path.is_symlink()
        else None
    )

    git_sha: str | None = None
    dirty_flag: bool | None = None
    dirty_count: int | None = None
    git_exe = shutil.which("git")
    if git_exe is not None and (root / ".git").exists():
        try:
            rev_proc = subprocess.run(  # noqa: S603
                [git_exe, "-C", str(root), "rev-parse", "HEAD"],
                capture_output=True,
                text=True,
                check=False,
                timeout=5,
            )
            if rev_proc.returncode == 0 and rev_proc.stdout.strip():
                git_sha = rev_proc.stdout.strip()[:40]
            st_proc = subprocess.run(  # noqa: S603
                [
                    git_exe,
                    "-C",
                    str(root),
                    "status",
                    "--porcelain",
                    "--",
                    "src",
                    "configs",
                    "pyproject.toml",
                    "uv.lock",
                ],
                capture_output=True,
                text=True,
                check=False,
                timeout=5,
            )
            if st_proc.returncode == 0:
                lines = [ln for ln in st_proc.stdout.splitlines() if ln.strip()]
                dirty_count = len(lines)
                dirty_flag = dirty_count > 0
        except (OSError, subprocess.SubprocessError):
            git_sha = None
            dirty_flag = None
            dirty_count = None

    combined = hashlib.sha256(
        json.dumps(
            {
                "git_commit_sha": git_sha,
                "working_tree_dirty": dirty_flag,
                "source_code_sha256": source_sha,
                "lockfile_sha256": lock_sha,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    ).hexdigest()
    return SourceIdentityRecord(
        git_commit_sha=git_sha,
        working_tree_dirty=dirty_flag,
        dirty_paths_count=dirty_count,
        source_code_sha256=source_sha,
        lockfile_sha256=lock_sha,
        combined_source_digest=combined,
    )


def _resolve_quality_report_ref(
    warehouse: HistoricalWarehouse,
    config: BacktestConfig,
    *,
    dataset_ref: DatasetSnapshotRef,
    require_execution_readiness: bool = False,
) -> tuple[QualityReportRef | None, str]:
    store = QualityReportStore(warehouse.config.warehouse_root)
    revisions = store.list_revisions(
        dataset_id=config.dataset_id, dataset_version=config.dataset_version
    )
    if not revisions:
        if config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST:
            raise BacktestGovernanceError(
                "AUTHORITATIVE_BACKTEST requires a persisted QualityReportStore reconciliation "
                "report linked to the exact sealed snapshot and reference snapshot."
            )
        if config.quality_report_revision is not None:
            raise BacktestConfigError(
                f"Requested quality_report_revision={config.quality_report_revision} not found."
            )
        return None, READINESS_POLICY_VERSION

    report, rev_entry = store.load_report(
        dataset_id=config.dataset_id,
        dataset_version=config.dataset_version,
        revision=config.quality_report_revision,
    )
    if config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST:
        if report.dataset_snapshot_digest != dataset_ref.snapshot_digest:
            raise BacktestGovernanceError(
                "AUTHORITATIVE_BACKTEST rejected stale QualityReport: dataset_snapshot_digest "
                "does not match sealed snapshot."
            )
        if (
            dataset_ref.reference_snapshot_id is None
            or report.reference_snapshot_id != dataset_ref.reference_snapshot_id
        ):
            raise BacktestGovernanceError(
                "AUTHORITATIVE_BACKTEST rejected QualityReport with missing or mismatched "
                "reference_snapshot_id."
            )
        by_purpose = {a.purpose: a for a in report.readiness_assessments}
        req = by_purpose.get(ResearchPurpose.REPRODUCIBLE_BACKTESTING)
        if req is None or not req.is_ready:
            blockers = list(req.blocking_reasons) if req is not None else ["Missing assessment"]
            raise BacktestGovernanceError(
                f"AUTHORITATIVE_BACKTEST blocked: REPRODUCIBLE_BACKTESTING not ready: {blockers}"
            )
        if require_execution_readiness:
            exec_req = by_purpose.get(ResearchPurpose.EXECUTION_PRICE_SIMULATION)
            if exec_req is None or not exec_req.is_ready:
                eblock = (
                    list(exec_req.blocking_reasons)
                    if exec_req is not None
                    else ["Missing EXECUTION_PRICE_SIMULATION assessment"]
                )
                raise BacktestGovernanceError(
                    "AUTHORITATIVE_BACKTEST portfolio accounting blocked: "
                    f"EXECUTION_PRICE_SIMULATION not ready: {eblock}"
                )

    ref = QualityReportRef(
        report_id=report.report_id,
        revision=rev_entry.revision,
        schema_version=report.schema_version,
        readiness_policy_version=report.readiness_policy_version,
        checksum_sha256=rev_entry.sha256_checksum,
    )
    return ref, report.readiness_policy_version


def _validate_emitted_signal(
    signal: TradingSignal,
    *,
    decision_time_utc: datetime,
    earliest_executable_time_utc: datetime,
    registry: InstrumentRegistry | None,
    tracked_instruments: tuple[str, ...],
) -> None:
    if signal.decision_time_utc != decision_time_utc:
        raise BacktestLookaheadError(
            f"Signal {signal.signal_id} decision_time_utc ({signal.decision_time_utc.isoformat()}) "
            f"does not match simulation tick ({decision_time_utc.isoformat()})."
        )
    if signal.earliest_executable_time_utc < earliest_executable_time_utc:
        raise BacktestLookaheadError(
            f"Signal {signal.signal_id} earliest_executable_time_utc precedes policy cutoff."
        )
    for leg in signal.legs:
        if leg.instrument_id not in tracked_instruments:
            raise BacktestConfigError(
                f"Signal leg targets {leg.instrument_id!r}, outside configured universe."
            )
        if registry is not None:
            try:
                inst = registry.get(leg.instrument_id)
            except InstrumentNotFoundError as exc:
                raise BacktestConfigError(
                    f"Signal references unknown instrument {leg.instrument_id!r}."
                ) from exc
            if inst.instrument_type == InstrumentType.INDEX or not any(
                spec.is_tradable for spec in inst.specifications
            ):
                raise BacktestConfigError(
                    f"Signal leg targets non-tradable instrument {leg.instrument_id!r}."
                )


class SizedSyntheticIntentProposer:
    """Synthetic replay adapter using `PortfolioAccountant` & `PositionSizingPolicy`."""

    def __init__(
        self,
        *,
        registry: InstrumentRegistry,
        order_type: OrderType = OrderType.MARKET,
        time_in_force: TimeInForce = TimeInForce.DAY,
        limit_offset: Decimal = Decimal("0.00"),
    ) -> None:
        self._registry = registry
        self._order_type = order_type
        self._tif = time_in_force
        self._limit_offset = limit_offset
        self._accountant: PortfolioAccountant | None = None
        self._seq = 0

    def bind_accountant(self, accountant: PortfolioAccountant) -> None:
        """Bind authoritative `PortfolioAccountant` initialized by `run_backtest_replay`."""
        self._accountant = accountant

    def propose_intents(
        self,
        *,
        signals: tuple[TradingSignal, ...],
        batch: ObservationBatch,
        visible_fills: tuple[FillRecord, ...],
        positions: Mapping[str, int],
    ) -> tuple[OrderIntent, ...]:
        """Size LONG/EXIT signals deterministically via `PortfolioAccountant`."""
        _ = (visible_fills, positions)
        if self._accountant is None:
            raise BacktestConfigError("SizedSyntheticIntentProposer requires PortfolioAccountant.")
        latest_close: dict[str, Decimal] = {}
        for obs in batch.observations:
            latest_close[obs.instrument_id] = obs.close_decimal()

        out: list[OrderIntent] = []
        for sig in signals:
            for leg in sig.legs:
                if leg.direction == SignalDirection.LONG:
                    side = OrderSide.BUY
                elif leg.direction == SignalDirection.EXIT:
                    side = OrderSide.SELL
                else:
                    continue
                ref_px = latest_close.get(leg.instrument_id)
                if ref_px is None or ref_px <= Decimal("0"):
                    continue
                lim_px: Decimal | None = None
                if self._order_type == OrderType.LIMIT:
                    lim_px = (
                        ref_px - self._limit_offset
                        if side == OrderSide.BUY
                        else ref_px + self._limit_offset
                    )
                self._seq += 1
                intent_id = f"int_sized_{self._seq:08d}"
                intent = self._accountant.propose_order_intent(
                    intent_id=intent_id,
                    signal_id=sig.signal_id,
                    strategy_id=sig.strategy_id,
                    instrument_id=leg.instrument_id,
                    side=side,
                    reference_price=ref_px,
                    event_time_utc=sig.event_time_utc,
                    processing_time_utc=sig.decision_time_utc,
                    earliest_executable_time_utc=sig.earliest_executable_time_utc,
                    registry=self._registry,
                    order_type=self._order_type,
                    limit_price=lim_px,
                    time_in_force=self._tif,
                )
                if intent is not None:
                    out.append(intent)
        return tuple(out)


def run_backtest_replay(
    *,
    warehouse: HistoricalWarehouse,
    config: BacktestConfig,
    strategy: Strategy,
    registry: InstrumentRegistry | None = None,
    calendar: ExchangeCalendar | None = None,
    execution_policy: SimulationExecutionPolicy | None = None,
    accounting_policy: AccountingPolicy | None = None,
    sizing_policy: PositionSizingPolicy | None = None,
    fee_schedules: tuple[EffectiveFeeSchedule, ...] = (),
    corporate_action_ledger: CorporateActionLedger | None = None,
    corporate_action_coverage: CorporateActionCoverage | None = None,
    settlement_calendar: SettlementCalendar | None = None,
    reference_repository: ReferenceDataRepository | None = None,
    order_proposer: OrderIntentProposer | None = None,
    initial_positions: Mapping[str, int] | None = None,
    initial_position_prices: Mapping[str, Decimal] | None = None,
    persist_run: bool = False,
    source_root: Path | None = None,
) -> BacktestReplayResult:
    """Execute deterministic, bounded-memory chronological replay (Phases 2A/2B/2C).

    - Enforces SEALED & HEALTHY snapshots, causal SimulationClock, and strict governance.
    - When `accounting_policy` (on config or argument) is supplied, executes the 8-step
      causal sequence: eligible observation -> open-order execution -> fill recognition ->
      cost calc -> atomic cash/position commit -> MTM valuation -> strategy callback ->
      new order proposal/admission.
    """
    started_at_utc = datetime.now(UTC)
    t_perf_start = time.perf_counter()

    if config.warmup_until_utc is not None and (
        calendar is None or not persist_run or initial_positions
    ):
        raise BacktestConfigError(
            "Timed warm-up requires a calendar, flat capital and persisted replay evidence."
        )
    if strategy.strategy_id != config.strategy_id:
        raise BacktestConfigError(
            f"Config strategy_id {config.strategy_id!r} != strategy.strategy_id "
            f"{strategy.strategy_id!r}."
        )
    missing_tfs = [tf for tf in strategy.required_timeframes if tf not in config.timeframes]
    if missing_tfs:
        raise BacktestConfigError(
            f"Strategy requires timeframes {[tf.value for tf in missing_tfs]} not in config."
        )

    try:
        strategy.validate_configuration(
            registry=strategy_configuration_registry(
                registry, instruments=config.instrument_ids, at=config.start_time_utc
            )
        )
    except StrategyError as exc:
        raise BacktestConfigError(f"Strategy configuration invalid: {exc}") from exc

    eff_exec_policy = execution_policy or config.execution_policy
    eff_acct_policy = accounting_policy or config.accounting_policy
    eff_sizing_policy = sizing_policy or config.sizing_policy
    eff_fee_schedules = fee_schedules or config.fee_schedules

    if eff_acct_policy is not None and eff_exec_policy is None:
        eff_exec_policy = SimulationExecutionPolicy()
    if eff_exec_policy is None and order_proposer is not None:
        eff_exec_policy = SimulationExecutionPolicy()

    baseline = strategy if isinstance(strategy, IntradayStrategy) else None
    if baseline is not None:
        validate_intraday_replay(
            baseline,
            config,
            eff_exec_policy,
            eff_acct_policy,
            eff_sizing_policy,
            external_proposer=order_proposer is not None,
            seeded=bool(initial_positions),
        )

    delivery_strategy = strategy if isinstance(strategy, DeliveryStrategy) else None
    if delivery_strategy is not None:
        validate_delivery_replay(
            delivery_strategy,
            config,
            eff_exec_policy,
            eff_acct_policy,
            eff_sizing_policy,
            settlement_calendar,
            corporate_action_ledger,
            corporate_action_coverage,
            external_proposer=order_proposer is not None,
            seeded=bool(initial_positions),
        )

    if (
        eff_exec_policy is not None
        and config.adjustment_status == AdjustmentStatus.PROVIDER_ADJUSTED
    ):
        raise BacktestGovernanceError(
            "Provider-adjusted history cannot drive execution or accounting."
        )

    if (
        execution_policy is not None
        and config.execution_policy is not None
        and execution_policy.policy_digest() != config.execution_policy.policy_digest()
    ):
        raise BacktestConfigError(
            "Explicit execution_policy argument conflicts with config.execution_policy."
        )
    if (
        accounting_policy is not None
        and config.accounting_policy is not None
        and accounting_policy.policy_digest() != config.accounting_policy.policy_digest()
    ):
        raise BacktestConfigError(
            "Explicit accounting_policy argument conflicts with config.accounting_policy."
        )

    if config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST:
        if eff_exec_policy is not None:
            reason = validate_authoritative_execution_policy(eff_exec_policy)
            if reason is not None:
                raise BacktestGovernanceError(reason)
        if eff_acct_policy is not None:
            acct_reason = validate_authoritative_accounting_policy(
                accounting_policy=eff_acct_policy,
                fee_schedules=eff_fee_schedules,
                adjustment_status=config.adjustment_status,
                start_time_utc=config.start_time_utc,
                end_time_utc=config.end_time_utc,
            )
            if acct_reason is not None:
                raise BacktestGovernanceError(acct_reason)
            if corporate_action_ledger is None or corporate_action_coverage is None:
                raise BacktestGovernanceError(
                    "AUTHORITATIVE_BACKTEST portfolio accounting requires explicit "
                    "corporate_action_ledger and verified corporate_action_coverage (empty "
                    "actions without verified coverage evidence are rejected)."
                )
            if (
                not corporate_action_coverage.is_verified
                or corporate_action_coverage.contains_synthetic
            ):
                raise BacktestGovernanceError(
                    "AUTHORITATIVE_BACKTEST corporate_action_coverage must be verified and "
                    "non-synthetic."
                )
            start_d = config.start_time_utc.astimezone(IST).date()
            end_d = config.end_time_utc.astimezone(IST).date()
            if (
                corporate_action_coverage.covered_from_date > start_d
                or corporate_action_coverage.covered_to_date < end_d
            ):
                raise BacktestGovernanceError(
                    "AUTHORITATIVE_BACKTEST corporate_action_coverage does not cover full "
                    f"replay range [{start_d.isoformat()}, {end_d.isoformat()}]."
                )
            uncovered_insts = sorted(
                set(config.instrument_ids) - set(corporate_action_coverage.covered_instrument_ids)
            )
            if uncovered_insts:
                raise BacktestGovernanceError(
                    "AUTHORITATIVE_BACKTEST corporate_action_coverage missing instruments: "
                    f"{uncovered_insts}."
                )
            if (
                settlement_calendar is None
                or settlement_calendar.verification_status != SettlementVerificationStatus.VERIFIED
            ):
                raise BacktestGovernanceError(
                    "AUTHORITATIVE_BACKTEST portfolio accounting requires a VERIFIED "
                    "SettlementCalendar."
                )
            cur_d = start_d
            while cur_d <= end_d:
                if not settlement_calendar.is_covered(cur_d):
                    raise BacktestGovernanceError(
                        "AUTHORITATIVE_BACKTEST settlement_calendar lacks coverage for "
                        f"{cur_d.isoformat()}."
                    )
                cur_d += timedelta(days=1)

    config.require_supported_execution(
        execution_requested=eff_exec_policy is not None or bool(initial_positions),
    )

    if (eff_exec_policy is not None and eff_exec_policy.governed_intraday is not None) or (
        eff_acct_policy is not None and eff_acct_policy.owner_selective_lots
    ):
        raise BacktestGovernanceError(
            "Governed policies require the explicit synthetic warehouse runner."
        )

    src_identity = resolve_source_identity(repo_root=source_root)
    if config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST and (
        src_identity.working_tree_dirty is not False or src_identity.git_commit_sha is None
    ):
        raise BacktestGovernanceError(
            "AUTHORITATIVE_BACKTEST requires a clean committed Git working tree with verified "
            f"source identity (git_commit_sha={src_identity.git_commit_sha!r}, "
            f"working_tree_dirty={src_identity.working_tree_dirty!r})."
        )

    accountant: PortfolioAccountant | None = None
    try:
        if eff_acct_policy is not None:
            if not eff_fee_schedules:
                raise BacktestConfigError(
                    "Portfolio accounting requires explicit effective-dated `fee_schedules`."
                )
            fee_reg = FeeScheduleRegistry(eff_fee_schedules)
            cost_engine = TransactionCostEngine(
                registry=fee_reg,
                require_verified=(config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST),
            )
            accountant = PortfolioAccountant(
                policy=eff_acct_policy,
                cost_engine=cost_engine,
                sizing_policy=eff_sizing_policy,
                opened_at_utc=config.warmup_until_utc or config.start_time_utc,
                settlement_calendar=settlement_calendar,
                require_verified_settlement_calendar=(
                    config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
                ),
            )
            if isinstance(order_proposer, SizedSyntheticIntentProposer):
                order_proposer.bind_accountant(accountant)
            if initial_positions is not None:
                for inst_id, qty in initial_positions.items():
                    if qty <= 0:
                        continue
                    avg_px = (
                        initial_position_prices.get(inst_id)
                        if initial_position_prices is not None
                        else None
                    )
                    if avg_px is None:
                        raise BacktestConfigError(
                            f"Initial holding {inst_id!r} requires explicit cost basis in "
                            "initial_position_prices."
                        )
                    accountant.seed_position(
                        instrument_id=inst_id,
                        quantity=qty,
                        average_price=avg_px,
                        at_utc=config.start_time_utc,
                    )

        simulator: OhlcExecutionSimulator | None = None
        if eff_exec_policy is not None:
            if registry is None or calendar is None:
                raise BacktestConfigError(
                    "OHLC execution simulation during replay requires explicit "
                    "InstrumentRegistry and ExchangeCalendar."
                )
            simulator = OhlcExecutionSimulator(
                policy=eff_exec_policy,
                accountant=accountant,
                allow_delivery_carry=delivery_strategy is not None,
                audit_protection=baseline is not None
                or (
                    delivery_strategy is not None
                    and isinstance(delivery_strategy.config, ActiveDeliveryConfig)
                ),
            )
            if accountant is None and initial_positions is not None:
                for inst_id, qty in initial_positions.items():
                    simulator.seed_position(inst_id, qty)

        intraday = None
        if baseline is not None:
            if simulator is None or accountant is None or registry is None or calendar is None:
                raise BacktestConfigError(
                    "Intraday replay requires simulator, accounting and reference data."
                )
            intraday = IntradayOrderManager(
                simulator,
                accountant,
                registry,
                calendar,
                baseline.config.entry_minutes_from_open,
                baseline.config.maximum_hold_minutes
                if isinstance(baseline.config, MeanReversionConfig)
                else None,
            )

        delivery = None
        if delivery_strategy is not None:
            if simulator is None or accountant is None or registry is None or calendar is None:
                raise BacktestConfigError("Delivery replay requires execution and reference data.")
            delivery_config = delivery_strategy.config
            delivery = DeliveryOrderManager(
                simulator,
                accountant,
                registry,
                calendar,
                delivery_config.max_holding_days
                if isinstance(delivery_config, EmaSwingConfig)
                else None,
                delivery_config.instruments,
            )

        actions_by_date: dict[date, list[CorporateActionRecord]] = {}
        if corporate_action_ledger is not None:
            for ca_rec in corporate_action_ledger.latest_records():
                actions_by_date.setdefault(ca_rec.ex_date, []).append(ca_rec)
        pending_dates = iter(
            sorted(d for d in actions_by_date if d >= config.start_time_utc.astimezone(IST).date())
        )
        next_action_date = next(pending_dates, None)

        def check_action_crossings(through: date) -> None:
            nonlocal next_action_date
            while (
                accountant is not None
                and next_action_date is not None
                and next_action_date <= through
            ):
                for action in actions_by_date[next_action_date]:
                    quantity = accountant.position_for(action.instrument_id)
                    if quantity > 0:
                        raise UnsupportedCorporateActionError(
                            f"Held position {action.instrument_id!r} (qty={quantity}) "
                            f"crossed unsupported {action.action_type.value} ex_date "
                            f"{action.ex_date.isoformat()} (action_id={action.action_id!r})."
                        )
                next_action_date = next(pending_dates, None)

        dataset_ref, eff_gov, file_paths = validate_replay_dataset_and_files(
            warehouse, config, calendar=calendar
        )
        quality_ref, readiness_ver = _resolve_quality_report_ref(
            warehouse,
            config,
            dataset_ref=dataset_ref,
            require_execution_readiness=(eff_acct_policy is not None),
        )

        universe = None
        if (
            baseline is not None
            or delivery_strategy is not None
            or config.universe_selection is not None
            or config.run_mode == ResearchRunMode.AUTHORITATIVE_BACKTEST
        ):
            investment_universe = (
                delivery_strategy.config.instruments
                if delivery_strategy
                else (
                    tuple(
                        name
                        for name in config.instrument_ids
                        if registry is None
                        or registry.get(name).instrument_type != InstrumentType.INDEX
                    )
                )
            )
            universe = resolve_universe(
                config,
                instruments=investment_universe,
                snapshot_id=dataset_ref.reference_snapshot_id,
                repository=reference_repository,
                synthetic=eff_gov.contains_synthetic_reference_data
                or config.run_mode == ResearchRunMode.SYNTHETIC_EXPLORATORY,
            )

        feature_engine: FeatureEngine | None = None
        if config.features is not None:
            if calendar is None:
                raise BacktestConfigError("Features require a point-in-time exchange calendar.")
            if any(spec.timeframe not in config.timeframes for spec in config.features.specs):
                raise BacktestConfigError(
                    "Feature timeframes must be included in replay timeframes."
                )
            if any(
                spec.alignment is not None and spec.alignment.timeframe not in config.timeframes
                for spec in config.features.specs
            ):
                raise BacktestConfigError("Feature dependency timeframes must be replayed.")
            if any(
                spec.adjustment_status != dataset_ref.adjustment_status
                for spec in config.features.specs
            ):
                raise BacktestConfigError("Feature adjustment basis must match the replay dataset.")
            feature_engine = FeatureEngine(
                config=config.features,
                calendar=calendar,
                source=FeatureSource(
                    dataset_id=dataset_ref.dataset_id,
                    dataset_version=dataset_ref.dataset_version,
                    snapshot_digest=dataset_ref.snapshot_digest,
                    provider=dataset_ref.source,
                    adjustment_status=dataset_ref.adjustment_status,
                    input_policy_digest=config.config_digest(),
                    implementation_digest=src_identity.combined_source_digest,
                    instrument_ids=config.instrument_ids,
                    start_time_utc=config.start_time_utc,
                    end_time_utc=config.end_time_utc,
                ),
            )

        strategy.initialize(
            tracked_instruments=config.instrument_ids, warmup_bars=config.warmup_bars
        )
        clock = SimulationClock(execution_timing=config.simulation_policy.execution_timing)
        context = TimeBoundedStrategyContext(
            strategy_id=strategy.strategy_id,
            tracked_instruments=config.instrument_ids,
            max_history_window=config.max_history_window,
            registry=registry,
        )
        counters = ReplayCounters()

        all_signals: list[TradingSignal] = []
        signal_digest_hasher = hashlib.sha256()
        signal_count = 0
        warmup_batches = 0
        active_batches = 0
        eod_sq_seq = 0
        last_bar_close_utc: datetime | None = None
        last_tick_utc: datetime | None = None
        last_ist_date: object = None
        latest_exec_prices: dict[str, Decimal] = {}

        bounds: list[tuple[datetime, datetime]] = []
        if persist_run and calendar is not None:
            day = config.start_time_utc.astimezone(IST).date()
            while day <= config.end_time_utc.astimezone(IST).date():
                coverage = calendar.describe_date(day)
                if (
                    coverage.is_verified
                    and coverage.is_trading_day
                    and coverage.entry
                    and coverage.entry.session
                ):
                    bounds.append(coverage.entry.session.bounds_utc(day))
                day += timedelta(days=1)
        cutoff = config.warmup_until_utc
        warmup_closes = {end: begin for begin, end in bounds if cutoff is not None and end < cutoff}
        warmup_marks: dict[datetime, set[str]] = {end: set() for end in warmup_closes}
        bounds = [(begin, end) for begin, end in bounds if cutoff is None or begin >= cutoff]
        bounds_by_close = {end: begin for begin, end in bounds}
        final_bars: dict[str, datetime] = {}
        closing_valuations: dict[datetime, SessionClosingValuation] = {}

        for raw_batch in iter_chronological_batches(
            file_paths=file_paths,
            config=config,
            calendar=calendar,
            counters=counters,
            point_in_time_sessions=intraday is not None or delivery is not None,
        ):
            timed_warmup = cutoff is not None and raw_batch.decision_time_utc < cutoff
            is_warmup = timed_warmup or warmup_batches < config.warmup_bars
            if timed_warmup:
                execution_timeframe = (
                    eff_exec_policy.execution_timeframe if eff_exec_policy else config.timeframes[0]
                )
                for obs in raw_batch.observations:
                    closing = obs.bar_close_time_utc
                    if (
                        closing in warmup_closes
                        and warmup_closes[closing] <= obs.bar_open_time_utc
                        and obs.timeframe == execution_timeframe
                        and obs.is_complete
                        and obs.availability_source.value == "OBSERVED"
                    ):
                        warmup_marks[closing].add(obs.instrument_id)
            dec_dt, exec_dt = clock.advance_to(
                raw_batch.decision_time_utc,
                is_warmup=is_warmup,
                event_count=len(raw_batch.observations),
            )
            batch = ObservationBatch(
                decision_time_utc=dec_dt,
                earliest_executable_time_utc=exec_dt,
                is_warmup=is_warmup,
                observations=raw_batch.observations,
            )

            if next_action_date is not None:
                check_action_crossings(dec_dt.astimezone(IST).date())

            session = intraday.prepare(dec_dt) if intraday is not None else None
            if delivery is not None:
                delivery.prepare(dec_dt, batch.observations)
            batch_fills: tuple[FillRecord, ...] = ()
            # Steps 2-5: Evaluate open orders, recognize fills, calc fees & apply atomic accounting.
            if (
                not timed_warmup
                and simulator is not None
                and calendar is not None
                and registry is not None
            ):
                batch_fills = simulator.process_observation_batch(
                    batch,
                    calendar=calendar,
                    registry=registry,
                    is_session_close=False,
                    observed_intraday_only=intraday is not None or delivery is not None,
                )

            if batch.observations:
                batch_max_close = max(obs.bar_close_time_utc for obs in batch.observations)
                if last_bar_close_utc is None or batch_max_close > last_bar_close_utc:
                    last_bar_close_utc = batch_max_close
                exec_tf = (
                    eff_exec_policy.execution_timeframe if eff_exec_policy else config.timeframes[0]
                )
                for obs in batch.observations:
                    if obs.timeframe == exec_tf:
                        latest_exec_prices[obs.instrument_id] = obs.close_decimal()
                last_ist_date = batch.observations[0].bar_open_time_utc.astimezone(IST).date()
            last_tick_utc = dec_dt

            # Step 6: Causal mark-to-market valuation using observations <= dec_dt.
            port_view: PortfolioView | None = None
            if accountant is not None:
                exec_tf = (
                    eff_exec_policy.execution_timeframe if eff_exec_policy else config.timeframes[0]
                )
                quotes = [
                    MarketValuationQuote(
                        instrument_id=obs.instrument_id,
                        price=obs.close_decimal(),
                        observed_at_utc=obs.effective_availability_time_utc,
                    )
                    for obs in batch.observations
                    if obs.timeframe == exec_tf
                    and (delivery is None or delivery.is_latest_mark(obs))
                ]
                if quotes:
                    accountant.update_market_quotes(quotes)
                eq_snap = accountant.value_portfolio(as_of_utc=dec_dt, record=not timed_warmup)
                if bounds_by_close:
                    # Use the exact batch that completed the portfolio's closing marks.
                    for obs in batch.observations:
                        if obs.timeframe == exec_tf:
                            nominal = obs.bar_close_time_utc
                            opening = bounds_by_close.get(nominal)
                            if (
                                opening is not None
                                and opening <= obs.bar_open_time_utc < nominal
                                and obs.availability_time_utc is not None
                                and obs.availability_source.value != "UNKNOWN"
                                and obs.is_complete
                            ):
                                final_bars[obs.instrument_id] = nominal
                            else:
                                final_bars.pop(obs.instrument_id, None)
                    if (
                        last_bar_close_utc in bounds_by_close
                        and last_bar_close_utc is not None
                        and last_bar_close_utc not in closing_valuations
                        and last_bar_close_utc.astimezone(IST).date()
                        == dec_dt.astimezone(IST).date()
                        and all(
                            bounds_by_close[last_bar_close_utc] <= o.bar_open_time_utc
                            and o.bar_close_time_utc <= last_bar_close_utc
                            for o in batch.observations
                        )
                        and any(
                            o.timeframe == exec_tf and o.bar_close_time_utc == last_bar_close_utc
                            for o in batch.observations
                        )
                        and all(
                            final_bars.get(i) == last_bar_close_utc for i in config.instrument_ids
                        )
                        and eq_snap.valuation_complete
                        and not eq_snap.stale_instrument_ids
                    ):
                        closing_valuations[last_bar_close_utc] = SessionClosingValuation(
                            session_close_utc=last_bar_close_utc,
                            valuation_time_utc=eq_snap.snapshot_time_utc,
                        )
                port_view = PortfolioView(
                    as_of_utc=eq_snap.snapshot_time_utc,
                    cash_balance=eq_snap.cash_balance,
                    reserved_cash=eq_snap.reserved_cash,
                    unsettled_cash=eq_snap.unsettled_cash,
                    available_cash=eq_snap.available_cash,
                    total_equity=eq_snap.total_equity,
                    holdings={
                        p.instrument_id: p.quantity
                        for p in accountant.position_ledger.open_positions()
                    },
                    reserved_sell_quantities={
                        p.instrument_id: p.reserved_sell_quantity
                        for p in accountant.position_ledger.all_positions()
                        if p.reserved_sell_quantity > 0
                    },
                )

            # Step 7: Strategy callback sees updated context + recognized portfolio view.
            context.begin_tick(
                decision_time_utc=dec_dt,
                earliest_executable_time_utc=exec_dt,
                is_warmup=is_warmup,
                observations=batch.observations,
                portfolio_snapshot=port_view,
                intraday_view=intraday.reconcile(batch_fills, dec_dt, exec_dt)
                if intraday is not None
                else None,
                delivery_view=delivery.reconcile(batch_fills, dec_dt, exec_dt)
                if delivery is not None
                else None,
                feature_view=feature_engine.advance_view(batch)
                if feature_engine is not None
                else None,
            )

            if is_warmup:
                warmup_batches += 1
                strategy.on_warmup_observation(batch, context)
            else:
                active_batches += 1
                emitted = strategy.on_market_observation(batch, context)
                batch_signals: list[TradingSignal] = []
                for sig in emitted:
                    _validate_emitted_signal(
                        sig,
                        decision_time_utc=dec_dt,
                        earliest_executable_time_utc=exec_dt,
                        registry=registry,
                        tracked_instruments=config.instrument_ids,
                    )
                    signal_count += 1
                    batch_signals.append(sig)
                    signal_digest_hasher.update(canonical_bytes(sig.model_dump(mode="json")))
                    if config.collect_signals:
                        all_signals.append(sig)
                # Step 8: New order proposal & pre-trade admission.
                if simulator is not None and order_proposer is not None and registry is not None:
                    visible_fills = simulator.visible_fills_as_of(dec_dt)
                    positions_snapshot = {
                        inst_id: simulator.position_for(inst_id)
                        for inst_id in config.instrument_ids
                    }
                    proposed_intents = order_proposer.propose_intents(
                        signals=tuple(batch_signals),
                        batch=batch,
                        visible_fills=visible_fills,
                        positions=positions_snapshot,
                    )
                    for intent in proposed_intents:
                        if intent.earliest_executable_time_utc < exec_dt:
                            raise BacktestLookaheadError(
                                f"OrderIntent {intent.intent_id!r} earliest_executable_time_utc "
                                f"precedes simulation tick eligibility ({exec_dt.isoformat()})."
                            )
                        simulator.submit_intent(
                            intent,
                            registry=registry,
                            as_of_utc=dec_dt,
                            reference_prices=latest_exec_prices,
                        )

                if intraday is not None:
                    intraday.submit(tuple(batch_signals), dec_dt, latest_exec_prices)

                if delivery is not None:
                    delivery.submit(tuple(batch_signals), dec_dt)

                # Step 8b: Causal INTRADAY forced square-off trigger strictly before session close.
                if (
                    accountant is not None
                    and simulator is not None
                    and calendar is not None
                    and registry is not None
                    and eff_acct_policy is not None
                    and eff_acct_policy.intraday_eod_policy
                    == IntradayEodPolicy.FORCE_LIQUIDATE_AT_ELIGIBLE_BAR
                ):
                    tick_date = dec_dt.astimezone(IST).date()
                    liquidation_bounds = None
                    if intraday is not None:
                        if session is not None:
                            liquidation_bounds = session.liquidation_cutoff, session.closing
                    else:
                        cov = calendar.describe_date(tick_date)
                        if (
                            cov.is_trading_day
                            and cov.entry is not None
                            and cov.entry.session is not None
                        ):
                            _, closing = cov.entry.session.bounds_utc(tick_date)
                            liquidation_bounds = (
                                closing
                                - timedelta(
                                    minutes=eff_acct_policy.intraday_square_off_lead_minutes
                                ),
                                closing,
                            )
                    if liquidation_bounds is not None:
                        cutoff_utc, outer_close_utc = liquidation_bounds
                        if cutoff_utc <= dec_dt < outer_close_utc:
                            for held_pos in accountant.position_ledger.open_positions():
                                if (
                                    held_pos.product_type != ProductType.INTRADAY
                                    or held_pos.quantity <= 0
                                ):
                                    continue
                                active_for_inst = simulator.active_orders_snapshot(
                                    held_pos.instrument_id
                                )
                                already_sq = any(
                                    ao.strategy_id == "__system_intraday_square_off__"
                                    and ao.side == OrderSide.SELL
                                    for ao in active_for_inst
                                )
                                if already_sq:
                                    continue
                                for ao in active_for_inst:
                                    if ao.side == OrderSide.SELL:
                                        simulator.cancel_order(
                                            ao.order_id,
                                            at_utc=dec_dt,
                                            visible_at_utc=dec_dt,
                                            reason="INTRADAY_EOD_SQUARE_OFF_SUPERSEDED",
                                        )
                                avail_sell = accountant.position_ledger.available_sell_for(
                                    held_pos.instrument_id
                                )
                                if avail_sell > 0:
                                    eod_sq_seq += 1
                                    sq_id = f"int_eodsq_{eod_sq_seq:08d}"
                                    ref_p = latest_exec_prices.get(
                                        held_pos.instrument_id, Decimal("1.00")
                                    )
                                    sq_intent = OrderIntent(
                                        intent_id=sq_id,
                                        idempotency_key=f"idem_{sq_id}",
                                        signal_id=f"sig_{sq_id}",
                                        strategy_id="__system_intraday_square_off__",
                                        execution_mode=ExecutionMode.BACKTEST,
                                        event_time_utc=dec_dt,
                                        processing_time_utc=dec_dt,
                                        earliest_executable_time_utc=max(exec_dt, dec_dt),
                                        product_type=ProductType.INTRADAY,
                                        legs=(
                                            OrderIntentLeg(
                                                instrument_id=held_pos.instrument_id,
                                                side=OrderSide.SELL,
                                                quantity=avail_sell,
                                                order_type=OrderType.MARKET,
                                                time_in_force=TimeInForce.DAY,
                                            ),
                                        ),
                                        estimated_notional=ref_p * Decimal(avail_sell),
                                        estimated_margin_required=Decimal("0.00"),
                                    )
                                    simulator.submit_intent(
                                        sq_intent,
                                        registry=registry,
                                        as_of_utc=dec_dt,
                                        reference_prices=latest_exec_prices,
                                    )

        if cutoff is not None and (
            not active_batches
            or not warmup_marks
            or any(set(config.instrument_ids) - names for names in warmup_marks.values())
        ):
            raise BacktestConfigError("Timed warm-up lacks complete session-close observations.")
        check_action_crossings(config.end_time_utc.astimezone(IST).date())
        if intraday is not None and last_tick_utc is not None:
            intraday.finalize(last_tick_utc)
        if delivery is not None and delivery_strategy is not None and last_tick_utc is not None:
            delivery.finalize(
                config.end_time_utc, last_tick_utc, delivery_strategy.config.close_max_age_seconds
            )
        if simulator is not None and last_bar_close_utc is not None:
            simulator.expire_day_orders(
                session_close_utc=last_bar_close_utc,
                visible_at_utc=last_tick_utc or last_bar_close_utc,
                reason="REPLAY_END_DAY_EXPIRY",
            )
        if accountant is not None and last_ist_date is not None:
            from datetime import date as _date_cls

            if isinstance(last_ist_date, _date_cls):
                accountant.reconcile_end_of_session(
                    trading_date=last_ist_date,
                    at_utc=last_tick_utc or last_bar_close_utc or config.end_time_utc,
                )

        final_strategy_state = strategy.finalize()
        clock_snap = clock.snapshot()
        diagnostics = SimulationDiagnostics(
            observations_read=counters.observations_read,
            observations_dispatched=counters.observations_dispatched,
            observations_filtered_post_close=counters.observations_filtered_post_close,
            observations_filtered_session=counters.observations_filtered_session,
            warmup_batches=warmup_batches,
            active_batches=active_batches,
            total_decision_ticks=clock_snap.steps_executed,
            signals_emitted=signal_count,
            gaps_detected_count=counters.gaps_detected_count,
            special_session_observations=counters.special_session_observations,
            unknown_availability_count=counters.unknown_availability_count,
            peak_history_buffer_items=context.peak_buffer_items,
            synthetic_disclaimer=(
                "SYNTHETIC/EXPLORATORY REPLAY ONLY: dataset contains unverified or synthetic data; "
                "not valid for live deployment or authoritative strategy claims."
                if eff_gov.contains_synthetic_reference_data
                else None
            ),
        )

        resolved_code_rev = config.code_revision
        if resolved_code_rev is None and src_identity.git_commit_sha is not None:
            resolved_code_rev = (
                f"{src_identity.git_commit_sha}+dirty"
                if src_identity.working_tree_dirty
                else src_identity.git_commit_sha
            )
        exec_report: ExecutionReport | None = None
        exec_policy_digest: str | None = None
        exec_fingerprint: str | None = None
        if simulator is not None and eff_exec_policy is not None:
            exec_report = simulator.build_report(
                observed_through_utc=last_tick_utc or config.end_time_utc
            )
            exec_policy_digest = eff_exec_policy.policy_digest()
            exec_fingerprint = execution_digest(exec_report, exec_policy_digest)

        acct_report: AccountingReport | None = None
        acct_policy_digest: str | None = None
        sizing_policy_digest: str | None = None
        acct_fingerprint: str | None = None
        evidence: dict[str, object] = {}
        fee_digests = tuple(s.schedule_digest() for s in eff_fee_schedules)
        if accountant is not None and eff_acct_policy is not None:
            acct_report = accountant.build_report(
                final_as_of_utc=last_tick_utc or last_bar_close_utc or config.end_time_utc
            )
            acct_policy_digest = eff_acct_policy.policy_digest()
            if eff_sizing_policy is not None:
                sizing_policy_digest = eff_sizing_policy.policy_digest()
            if settlement_calendar is not None:
                evidence["settlement_calendar"] = settlement_calendar.identity_payload()
            if corporate_action_coverage is not None:
                evidence["corporate_action_coverage"] = corporate_action_coverage.model_dump(
                    mode="json"
                )
            if corporate_action_ledger is not None:
                evidence["corporate_actions"] = [
                    record.model_dump(mode="json")
                    for record in corporate_action_ledger.latest_records()
                ]
            acct_fingerprint = accounting_digest(
                acct_report, acct_policy_digest, sizing_policy_digest, fee_digests, evidence
            )

        manifest = ReproducibilityManifest(
            schema_version="1.1.0" if exec_report is not None else "1.0.0",
            dataset_ref=dataset_ref,
            reference_snapshot_id=eff_gov.reference_snapshot_id,
            quality_report_ref=quality_ref,
            readiness_policy_version=readiness_ver,
            strategy_id=strategy.strategy_id,
            strategy_config_digest=strategy.config_digest,
            backtest_config_digest=config.config_digest(),
            simulation_policy=config.simulation_policy,
            execution_profile=None if exec_report is None else exec_report.execution_profile,
            execution_policy=eff_exec_policy,
            execution_policy_digest=exec_policy_digest,
            accounting_policy=eff_acct_policy,
            accounting_policy_digest=acct_policy_digest,
            sizing_policy=eff_sizing_policy,
            sizing_policy_digest=sizing_policy_digest,
            fee_schedule_digests=fee_digests,
            seed=config.seed,
            code_revision=resolved_code_rev,
            source_identity=src_identity,
            feature_manifest=feature_engine.manifest if feature_engine is not None else None,
            universe_provenance=universe,
        )

        replay_state = ReplayStateSnapshot(
            lifecycle_state=BacktestRunLifecycleState.COMPLETED,
            clock=clock_snap,
            strategy_state=final_strategy_state,
            signals_emitted_count=signal_count,
        )

        signals_sha256 = signal_digest_hasher.hexdigest()
        result_fingerprint = result_digest(
            manifest, replay_state, diagnostics, signals_sha256, exec_fingerprint, acct_fingerprint
        )

        finished_at_utc = datetime.now(UTC)
        wall_s = round(time.perf_counter() - t_perf_start, 6)
        run_id = f"bt_{result_fingerprint[:12]}_{uuid.uuid4().hex[:12]}"

        result = BacktestReplayResult(
            identity=BacktestRunIdentity(
                run_id=run_id,
                result_fingerprint_sha256=result_fingerprint,
                started_at_utc=started_at_utc,
                finished_at_utc=finished_at_utc,
                wall_clock_duration_s=wall_s,
            ),
            config=config,
            manifest=manifest,
            replay_state=replay_state,
            diagnostics=diagnostics,
            signals=tuple(all_signals),
            execution_report=exec_report,
            execution_fingerprint_sha256=exec_fingerprint,
            accounting_report=acct_report,
            accounting_fingerprint_sha256=acct_fingerprint,
        )

        if persist_run:
            result = result.model_copy(
                update={
                    "integrity_version": "1.0",
                    "accounting_evidence": evidence,
                    "signals_sha256": signals_sha256,
                    "closing_valuations": tuple(closing_valuations.values()),
                    "session_bounds": tuple(bounds) if calendar is not None else None,
                    "position_fill_entries": tuple(
                        e for e in accountant.position_ledger.entries if e.fill_id
                    )
                    if accountant is not None
                    else None,
                }
            )
            result = BacktestRunStore(warehouse.config.warehouse_root).save_run(
                result, accountant=accountant
            )

        return result
    finally:
        if accountant is not None:
            accountant.close()
