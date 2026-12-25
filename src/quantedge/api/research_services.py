"""Read-only composition for backtesting, analytics, research and model registry API."""

from __future__ import annotations

from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import TYPE_CHECKING

from pydantic import ValidationError

from quantedge.api.data_contracts import DataScope, Page
from quantedge.api.data_services import InspectionError, page
from quantedge.api.research_contracts import (
    AnalyticsConfigSummary,
    AnalyticsDiagnosticsView,
    AnalyticsReportListItem,
    AnalyticsReportView,
    AnalyticsSourceSummary,
    BacktestDiagnosticsView,
    BacktestRunDetail,
    BacktestRunListItem,
    BenchmarkComparisonView,
    ConstraintSummary,
    DrawdownSummaryView,
    EquityDrawdownPoint,
    EquityHistoryPage,
    ExperimentDetail,
    ExperimentListItem,
    FillSummary,
    FoldSelectionView,
    FoldSummary,
    FoldValidationMetrics,
    MetricView,
    ModelCandidateView,
    ModelDetailView,
    ModelEvaluationView,
    ModelLifecycleView,
    ModelListItem,
    ModelMetricView,
    ModelPartitionView,
    ModelVerificationView,
    ObjectiveSummary,
    OrderCountsSummary,
    ParameterFrequency,
    ParetoEntry,
    ParetoExcludedTrial,
    ParetoResult,
    ProtectionIntervalView,
    ProtectionSummaryView,
    ResultReferenceView,
    SourceProvenanceSummary,
    TradeSummaryPage,
    TransactionCostSummary,
    TrialSummary,
    WalkListItem,
    WalkStabilitySummary,
    WindowView,
)
from quantedge.core.config import AppSettings

if TYPE_CHECKING:
    from quantedge.analytics.contracts import DrawdownMetrics, MetricResult, PerformanceReport
    from quantedge.analytics.report_store import ReportReader
    from quantedge.backtesting.contracts import BacktestReplayResult, SourceIdentityRecord
    from quantedge.backtesting.run_store import BacktestRunReader
    from quantedge.research.contracts import ResultReference, TrialStatus
    from quantedge.research.ml_training.contracts import Evaluation
    from quantedge.research.model_registry.reader import ModelRegistryReader
    from quantedge.research.readers import ExperimentRegistryReader, WalkRegistryReader
    from quantedge.research.walk_forward import FoldStatus, Window


MAX_EQUITY_OFFSET = 1_000_000
MAX_PARETO_TRIALS = 500
MAX_WALK_FOLDS = 200


def _source_summary(src: SourceIdentityRecord | None) -> SourceProvenanceSummary | None:
    if src is None:
        return None
    return SourceProvenanceSummary(
        git_commit_sha=src.git_commit_sha,
        working_tree_dirty=src.working_tree_dirty,
        dirty_paths_count=src.dirty_paths_count,
        source_code_sha256=src.source_code_sha256,
        lockfile_sha256=src.lockfile_sha256,
        combined_source_digest=src.combined_source_digest,
    )


def _metric(m: MetricResult) -> MetricView:
    return MetricView(status=m.status, value=m.value, reason=m.reason)


def _opt_metric(m: MetricResult | None) -> MetricView | None:
    return None if m is None else _metric(m)


def _drawdown(d: DrawdownMetrics) -> DrawdownSummaryView:
    return DrawdownSummaryView(
        maximum_fraction=_metric(d.maximum_fraction),
        maximum_inr=_metric(d.maximum_inr),
        current_fraction=_metric(d.current_fraction),
        maximum_duration=_metric(d.maximum_duration),
        maximum_recovery_duration=_metric(d.maximum_recovery_duration),
        peak_to_trough_duration=_metric(d.peak_to_trough_duration),
        trough_to_recovery_duration=_metric(d.trough_to_recovery_duration),
        underwater_duration=_metric(d.underwater_duration),
        episodes=_metric(d.episodes),
        unrecovered=_metric(d.unrecovered),
        peak=d.peak,
        trough=d.trough,
        recovery=d.recovery,
    )


def _run_scope(result: BacktestReplayResult) -> DataScope:
    ref = result.manifest.dataset_ref
    if (
        result.config.run_mode.value == "authoritative_backtest"
        and not result.config.allow_synthetic_data
        and not ref.contains_synthetic_reference_data
        and not ref.source.startswith("synthetic")
    ):
        return "authoritative"
    if ref.source.startswith("synthetic") or ref.contains_synthetic_reference_data:
        return "synthetic"
    return "diagnostic"


def _report_scope(report: PerformanceReport) -> DataScope:
    if report.source.mode == "authoritative_backtest":
        return "diagnostic" if report.source.replay_integrity != "verified" else "authoritative"
    if "synthetic" in report.source.mode:
        return "synthetic"
    return "diagnostic"


def _ref_view(ref: ResultReference) -> ResultReferenceView:
    return ResultReferenceView(
        run_id=ref.run_id,
        report_id=ref.report_id,
        result_sha256=ref.result_sha256,
        execution_sha256=ref.execution_sha256,
        accounting_sha256=ref.accounting_sha256,
        analytics_sha256=ref.analytics_sha256,
        exploratory=ref.exploratory,
    )


def _window_view(w: Window) -> WindowView:
    return WindowView(
        sessions_count=len(w.sessions),
        first_session=w.sessions[0],
        last_session=w.sessions[-1],
        start=w.start,
        end=w.end,
    )


def _eval_view(ev: Evaluation | None) -> ModelEvaluationView | None:
    if ev is None:
        return None
    return ModelEvaluationView(
        rows=ev.rows,
        metrics={
            name: ModelMetricView(value=m.value, status=m.status, reason=m.reason)
            for name, m in sorted(ev.metrics.items())
        },
        classes=ev.classes,
        support=ev.support,
        confusion=ev.confusion,
    )


def _require_path(path: Path | None, code: str) -> Path:
    if path is None:
        raise InspectionError(503, code)
    return path


class ResearchInspection:
    """Strictly read-only service layer composing existing stores without execution."""

    def __init__(
        self,
        settings: AppSettings,
        *,
        experiment_registry: Path | None = None,
        model_registry: Path | None = None,
    ) -> None:
        self._root = settings.resolved_warehouse_root
        self.experiment_registry = experiment_registry
        self.model_registry = model_registry

    @property
    def runs(self) -> BacktestRunReader:
        from quantedge.backtesting.run_store import BacktestRunReader

        return BacktestRunReader(self._root)

    @property
    def reports(self) -> ReportReader:
        from quantedge.analytics.report_store import ReportReader

        return ReportReader(self._root)

    # --- Backtesting ---

    def list_runs(self, *, limit: int, offset: int) -> Page[BacktestRunListItem]:
        from quantedge.backtesting.exceptions import BacktestDataError

        ids = self.runs.list_run_ids(limit=limit + 1, offset=offset)
        items: list[BacktestRunListItem] = []
        for run_id in ids[:limit]:
            try:
                r = self.runs.load_run(run_id)
            except (BacktestDataError, ValidationError, ValueError, KeyError, OSError):
                items.append(BacktestRunListItem(run_id=run_id, integrity_status="corrupt"))
                continue
            acct = r.accounting_report
            items.append(
                BacktestRunListItem(
                    run_id=r.identity.run_id,
                    strategy_id=r.manifest.strategy_id,
                    run_mode=r.config.run_mode.value,
                    scope=_run_scope(r),
                    execution_scope=r.execution_scope,
                    dataset_id=r.manifest.dataset_ref.dataset_id,
                    dataset_version=r.manifest.dataset_ref.dataset_version,
                    dataset_snapshot_digest=r.manifest.dataset_ref.snapshot_digest,
                    result_fingerprint_sha256=r.identity.result_fingerprint_sha256,
                    started_at_utc=r.identity.started_at_utc,
                    finished_at_utc=r.identity.finished_at_utc,
                    wall_clock_duration_s=r.identity.wall_clock_duration_s,
                    has_execution_evidence=r.has_execution_evidence,
                    has_accounting_report=acct is not None,
                    has_persisted_equity_history=bool(
                        acct and acct.equity_history_complete_persisted
                    ),
                    integrity_status=(
                        "verified"
                        if r.integrity_version is not None and r.evidence_sha256
                        else "legacy_unverified"
                    ),
                )
            )
        return Page[BacktestRunListItem](
            limit=limit,
            offset=offset,
            next_offset=(offset + limit) if len(ids) > limit and offset + limit <= 10_000 else None,
            items=items,
        )

    def _load_run(self, run_id: str) -> BacktestReplayResult:
        try:
            return self.runs.load_run(run_id)
        except FileNotFoundError:
            raise InspectionError(404, "backtest_run_not_found") from None

    def run_detail(self, run_id: str) -> tuple[DataScope, BacktestRunDetail]:
        r = self._load_run(run_id)
        scope = _run_scope(r)
        acct = r.accounting_report
        qref = r.manifest.quality_report_ref
        dref = r.manifest.dataset_ref
        detail = BacktestRunDetail(
            run_id=r.identity.run_id,
            strategy_id=r.manifest.strategy_id,
            run_mode=r.config.run_mode.value,
            scope=scope,
            execution_scope=r.execution_scope,
            integrity_status=(
                "verified"
                if r.integrity_version is not None and r.evidence_sha256
                else "legacy_unverified"
            ),
            lifecycle_state=r.replay_state.lifecycle_state.value,
            started_at_utc=r.identity.started_at_utc,
            finished_at_utc=r.identity.finished_at_utc,
            wall_clock_duration_s=r.identity.wall_clock_duration_s,
            time_range_start_utc=r.config.start_time_utc,
            time_range_end_utc=r.config.end_time_utc,
            instrument_ids=r.config.instrument_ids,
            timeframes=tuple(tf.value for tf in r.config.timeframes),
            adjustment_status=r.config.adjustment_status.value,
            integrity_mode=r.config.integrity_mode.value,
            allow_synthetic_data=r.config.allow_synthetic_data,
            dataset_id=dref.dataset_id,
            dataset_version=dref.dataset_version,
            dataset_snapshot_digest=dref.snapshot_digest,
            dataset_source=dref.source,
            dataset_adjustment_status=dref.adjustment_status.value,
            reference_snapshot_id=r.manifest.reference_snapshot_id,
            contains_synthetic_reference_data=dref.contains_synthetic_reference_data,
            quality_report_id=None if qref is None else qref.report_id,
            quality_report_revision=None if qref is None else qref.revision,
            strategy_config_digest=r.manifest.strategy_config_digest,
            backtest_config_digest=r.manifest.backtest_config_digest,
            result_fingerprint_sha256=r.identity.result_fingerprint_sha256,
            execution_fingerprint_sha256=r.execution_fingerprint_sha256,
            accounting_fingerprint_sha256=r.accounting_fingerprint_sha256,
            signals_sha256=r.signals_sha256,
            evidence_sha256=r.evidence_sha256,
            signals_emitted_count=r.replay_state.signals_emitted_count,
            has_execution_evidence=r.has_execution_evidence,
            has_accounting_report=acct is not None,
            has_persisted_equity_history=bool(acct and acct.equity_history_complete_persisted),
            source_identity=_source_summary(r.manifest.source_identity),
            disclaimer=r.diagnostics.synthetic_disclaimer,
        )
        return scope, detail

    def equity_history(
        self, run_id: str, *, limit: int, offset: int
    ) -> tuple[DataScope, EquityHistoryPage]:
        r = self._load_run(run_id)
        scope = _run_scope(r)
        acct = r.accounting_report
        if (
            acct is None
            or acct.equity_history_ref is None
            or not acct.equity_history_complete_persisted
        ):
            raise InspectionError(404, "equity_history_unavailable")
        ref = acct.equity_history_ref
        snaps, peak, total_rows, content_verified = self.runs.read_equity_page(
            r, offset=offset, limit=limit, batch_size=4_096
        )
        items: list[EquityDrawdownPoint] = []
        for snap in snaps:
            eq = snap.total_equity
            if eq is not None and snap.valuation_complete:
                peak = eq if peak is None or eq > peak else peak
                dd_inr = peak - eq
                if peak > 0:
                    dd_frac: Decimal | None = dd_inr / peak
                    dd_status = "valid"
                    dd_reason: str | None = None
                else:
                    dd_frac = None
                    dd_status = "unavailable"
                    dd_reason = "non_positive_peak_equity"
            else:
                dd_inr = None
                dd_frac = None
                dd_status = "unavailable"
                dd_reason = "incomplete_valuation"
            items.append(
                EquityDrawdownPoint(
                    snapshot_time_utc=snap.snapshot_time_utc,
                    currency=snap.currency,
                    cash_balance=snap.cash_balance,
                    reserved_cash=snap.reserved_cash,
                    unsettled_cash=snap.unsettled_cash,
                    available_cash=snap.available_cash,
                    positions_market_value=snap.positions_market_value,
                    total_equity=eq,
                    running_peak_equity=peak,
                    drawdown_inr=dd_inr,
                    drawdown_fraction=dd_frac,
                    drawdown_status="valid" if dd_status == "valid" else "unavailable",
                    drawdown_reason=dd_reason,
                    gross_realized_pnl=snap.gross_realized_pnl,
                    net_realized_pnl=snap.net_realized_pnl,
                    gross_unrealized_pnl=snap.gross_unrealized_pnl,
                    net_unrealized_pnl=snap.net_unrealized_pnl,
                    cumulative_transaction_costs=snap.cumulative_transaction_costs,
                    gross_exposure=snap.gross_exposure,
                    exposure_pct=snap.exposure_pct,
                    open_positions_count=snap.open_positions_count,
                    valuation_complete=snap.valuation_complete,
                    stale_instrument_ids=snap.stale_instrument_ids,
                )
            )
        has_more = offset + len(items) < total_rows
        can_advance = has_more and offset + limit <= MAX_EQUITY_OFFSET
        return scope, EquityHistoryPage(
            run_id=r.identity.run_id,
            scope=scope,
            limit=limit,
            offset=offset,
            next_offset=(offset + limit) if can_advance else None,
            items=items,
            total_persisted_rows=total_rows,
            has_more=has_more,
            truncated=has_more and not can_advance,
            equity_history_sha256=acct.equity_history_sha256,
            equity_file_sha256=ref.sha256_checksum,
            file_sha256_verified=True,
            content_digest_verified=content_verified,
            integrity_check=(
                "full_file_and_content_sha256" if content_verified else "file_sha256_only"
            ),
        )

    def trade_summary(
        self, run_id: str, *, limit: int, offset: int
    ) -> tuple[DataScope, TradeSummaryPage]:
        r = self._load_run(run_id)
        scope = _run_scope(r)
        er = r.execution_report
        acct = r.accounting_report
        fills = (
            []
            if er is None
            else [
                FillSummary(
                    fill_id=f.fill_id,
                    order_id=f.order_id,
                    intent_id=f.intent_id,
                    instrument_id=f.instrument_id,
                    side=f.side.value,
                    quantity=f.quantity,
                    reference_price=f.reference_price,
                    execution_price=f.execution_price,
                    slippage_per_share=f.slippage_per_share,
                    gross_notional=f.gross_notional,
                    fill_time_utc=f.fill_time_utc,
                    recognized_at_utc=f.recognized_at_utc,
                    visible_to_strategy_at_utc=f.visible_to_strategy_at_utc,
                    is_partial=f.is_partial,
                    is_opening_gap_fill=f.is_opening_gap_fill,
                    is_outside_bar_range=f.is_outside_bar_range,
                )
                for f in er.fills[offset : offset + limit + 1]
            ]
        )
        orders = (
            None
            if er is None
            else OrderCountsSummary(
                orders_submitted=er.diagnostics.orders_submitted,
                orders_accepted=er.diagnostics.orders_accepted,
                orders_rejected=er.diagnostics.orders_rejected,
                orders_filled=er.diagnostics.orders_filled,
                orders_partially_filled=er.diagnostics.orders_partially_filled,
                orders_cancelled=er.diagnostics.orders_cancelled,
                orders_expired=er.diagnostics.orders_expired,
                total_fills=er.diagnostics.total_fills,
                total_shares_filled=er.diagnostics.total_shares_filled,
            )
        )
        costs = (
            None
            if acct is None
            else TransactionCostSummary(
                currency=acct.currency,
                initial_capital=acct.initial_capital,
                final_cash_balance=acct.final_cash_balance,
                final_reserved_cash=acct.final_reserved_cash,
                final_unsettled_cash=acct.final_unsettled_cash,
                final_available_cash=acct.final_available_cash,
                final_total_equity=acct.final_equity_snapshot.total_equity,
                cost_breakdowns_count=acct.cost_breakdowns_count,
                cumulative_brokerage=acct.cumulative_brokerage,
                cumulative_stt=acct.cumulative_stt,
                cumulative_exchange_charges=acct.cumulative_exchange_charges,
                cumulative_sebi_charges=acct.cumulative_sebi_charges,
                cumulative_gst=acct.cumulative_gst,
                cumulative_stamp_duty=acct.cumulative_stamp_duty,
                cumulative_dp_charges=acct.cumulative_dp_charges,
                cumulative_additional_charges=acct.cumulative_additional_charges,
                cumulative_transaction_costs=acct.cumulative_transaction_costs,
                cumulative_slippage_attribution=acct.cumulative_slippage_attribution,
            )
        )
        paged = page(fills, limit, offset)
        return scope, TradeSummaryPage(
            **paged.model_dump(),
            run_id=r.identity.run_id,
            scope=scope,
            has_execution_evidence=r.has_execution_evidence,
            orders=orders,
            costs=costs,
        )

    def diagnostics(self, run_id: str) -> tuple[DataScope, BacktestDiagnosticsView]:
        r = self._load_run(run_id)
        scope = _run_scope(r)
        er = r.execution_report
        ed = None if er is None else er.diagnostics
        prot = (
            None
            if er is None or er.protection is None
            else ProtectionSummaryView(
                entry_fills=er.protection.entry_fills,
                max_unprotected_quantity=er.protection.max_unprotected_quantity,
                max_recognition_delay_microseconds=er.protection.max_recognition_delay_microseconds,
                max_initial_exposure_microseconds=er.protection.max_initial_exposure_microseconds,
                initial_intervals_without_eligible_stop=er.protection.initial_intervals_without_eligible_stop,
                unprotected_candles=er.protection.unprotected_candles,
                confirmed_breach_candles=er.protection.confirmed_breach_candles,
                ambiguous_breach_candles=er.protection.ambiguous_breach_candles,
                max_confirmed_adverse_excursion_inr_per_share=er.protection.max_confirmed_adverse_excursion_inr_per_share,
                max_possible_adverse_excursion_inr_per_share=er.protection.max_possible_adverse_excursion_inr_per_share,
                recent_initial_intervals=tuple(
                    ProtectionIntervalView(
                        instrument_id=iv.instrument_id,
                        entry_fill_id=iv.entry_fill_id,
                        entry_quantity=iv.entry_quantity,
                        fill_time_utc=iv.fill_time_utc,
                        recognized_at_utc=iv.recognized_at_utc,
                        ended_at_utc=iv.ended_at_utc,
                        end_reason=iv.end_reason,
                        opportunity_available_at_utc=iv.opportunity_available_at_utc,
                        opportunity_processed_at_utc=iv.opportunity_processed_at_utc,
                    )
                    for iv in er.protection.recent_initial_intervals
                ),
            )
        )
        view = BacktestDiagnosticsView(
            run_id=r.identity.run_id,
            scope=scope,
            execution_scope=r.execution_scope,
            has_execution_evidence=r.has_execution_evidence,
            owner_selective_lots=None if er is None else er.owner_selective_lots,
            governed_intraday=None if er is None else er.governed_intraday,
            entry_controls_faulted=None if er is None else er.entry_controls_faulted,
            stop_activations=None if ed is None else ed.stop_activations,
            gap_stop_activations=None if ed is None else ed.gap_stop_activations,
            gap_limit_fills=None if ed is None else ed.gap_limit_fills,
            ambiguous_intrabar_events=None if ed is None else ed.ambiguous_intrabar_events,
            ambiguous_stop_limit_deferred=None if ed is None else ed.ambiguous_stop_limit_deferred,
            ambiguous_stop_vs_target_events=None
            if ed is None
            else ed.ambiguous_stop_vs_target_events,
            ambiguous_same_bar_roundtrip_events=None
            if ed is None
            else ed.ambiguous_same_bar_roundtrip_events,
            skipped_pre_eligibility_bars=None if ed is None else ed.skipped_pre_eligibility_bars,
            zero_volume_skips=None if ed is None else ed.zero_volume_skips,
            incomplete_or_missing_bar_skips=None
            if ed is None
            else ed.incomplete_or_missing_bar_skips,
            liquidity_constrained_partials=None
            if ed is None
            else ed.liquidity_constrained_partials,
            session_filtered_skips=None if ed is None else ed.session_filtered_skips,
            inventory_rejected_sells=None if ed is None else ed.inventory_rejected_sells,
            inventory_capped_fills=None if ed is None else ed.inventory_capped_fills,
            coordinated_exit_cancellations=None
            if ed is None
            else ed.coordinated_exit_cancellations,
            duplicate_bar_skips=None if ed is None else ed.duplicate_bar_skips,
            out_of_bar_range_fills=None if ed is None else ed.out_of_bar_range_fills,
            out_of_bar_range_rejections=None if ed is None else ed.out_of_bar_range_rejections,
            ambiguity_policy_used=None if ed is None else ed.ambiguity_policy_used,
            model_disclaimer=None if ed is None else ed.model_disclaimer,
            protection=prot,
            protection_failures_count=0 if er is None else len(er.protection_failures),
            liquidation_events_count=0 if er is None else len(er.liquidation_events),
            entry_revalidation_count=0 if er is None else len(er.entry_revalidation),
            observations_read=r.diagnostics.observations_read,
            observations_dispatched=r.diagnostics.observations_dispatched,
            observations_filtered_post_close=r.diagnostics.observations_filtered_post_close,
            observations_filtered_session=r.diagnostics.observations_filtered_session,
            gaps_detected_count=r.diagnostics.gaps_detected_count,
            unknown_availability_count=r.diagnostics.unknown_availability_count,
        )
        return scope, view

    # --- Analytics ---

    def list_reports(self, *, limit: int, offset: int) -> Page[AnalyticsReportListItem]:
        ids = self.reports.list_report_ids(limit=limit + 1, offset=offset)
        items: list[AnalyticsReportListItem] = []
        for report_id in ids[:limit]:
            try:
                rep = self.reports.load(report_id)
            except (ValueError, KeyError, OSError):
                items.append(AnalyticsReportListItem(report_id=report_id, integrity="corrupt"))
            else:
                items.append(
                    AnalyticsReportListItem(
                        report_id=report_id,
                        integrity="valid",
                        schema_version=rep.schema_version,
                        run_id=rep.source.run_id,
                        strategy_id=rep.source.strategy_id,
                        scope=_report_scope(rep),
                        mode=rep.source.mode,
                        replay_integrity=rep.source.replay_integrity,
                        total_return=_metric(rep.returns.total_return),
                        sharpe=_metric(rep.risk.sharpe),
                        maximum_drawdown=_metric(rep.drawdown.maximum_fraction),
                    )
                )
        return Page[AnalyticsReportListItem](
            limit=limit,
            offset=offset,
            next_offset=(offset + limit) if len(ids) > limit and offset + limit <= 10_000 else None,
            items=items,
        )

    def _load_report(self, report_id: str) -> PerformanceReport:
        try:
            return self.reports.load(report_id)
        except FileNotFoundError:
            raise InspectionError(404, "analytics_report_not_found") from None

    def report_detail(self, report_id: str) -> tuple[DataScope, AnalyticsReportView]:
        rep = self._load_report(report_id)
        scope = _report_scope(rep)
        view = AnalyticsReportView(
            report_id=report_id,
            schema_version=rep.schema_version,
            scope=scope,
            start=rep.start,
            end=rep.end,
            source=AnalyticsSourceSummary(
                run_id=rep.source.run_id,
                result_sha256=rep.source.result_sha256,
                dataset_id=rep.source.dataset_id,
                dataset_version=rep.source.dataset_version,
                dataset_sha256=rep.source.dataset_sha256,
                strategy_id=rep.source.strategy_id,
                mode=rep.source.mode,
                execution_scope=rep.source.execution_scope,
                replay_integrity=rep.source.replay_integrity,
                accounting_sha256=rep.source.accounting_sha256,
                execution_sha256=rep.source.execution_sha256,
                equity_sha256=rep.source.equity_sha256,
                evidence_sha256=rep.source.evidence_sha256,
                benchmark_metadata=rep.source.benchmark,
            ),
            config_sha256=rep.identity.config_sha256,
            logical_sha256=rep.identity.logical_sha256,
            config=AnalyticsConfigSummary(
                methodology=rep.config.methodology,
                frequency=rep.config.frequency,
                annualization_factor=rep.config.factor,
                benchmark_annualization_factor=rep.config.benchmark_factor,
                annual_risk_free=rep.config.annual_risk_free,
                annual_target=rep.config.annual_target,
                min_observations=rep.config.min_observations,
                min_reliable_observations=rep.config.min_reliable_observations,
                min_cagr_days=rep.config.min_cagr_days,
                valuation_policy=rep.config.valuation_policy,
                benchmark_id=rep.config.benchmark_id,
                benchmark_convention=rep.config.benchmark_convention,
            ),
            returns={k: _metric(getattr(rep.returns, k)) for k in type(rep.returns).model_fields},
            risk={k: _metric(getattr(rep.risk, k)) for k in type(rep.risk).model_fields},
            drawdown=_drawdown(rep.drawdown),
            session_drawdown=_drawdown(rep.session_drawdown),
            trades={k: _opt_metric(getattr(rep.trades, k)) for k in type(rep.trades).model_fields},
            costs={k: _metric(getattr(rep.costs, k)) for k in type(rep.costs).model_fields},
            exposure={
                k: _metric(getattr(rep.exposure, k)) for k in type(rep.exposure).model_fields
            },
            diagnostics=AnalyticsDiagnosticsView(
                rows=rep.diagnostics.rows,
                sessions=rep.diagnostics.sessions,
                duplicate_times=rep.diagnostics.duplicate_times,
                stale_rows=rep.diagnostics.stale_rows,
                incomplete_sessions=rep.diagnostics.incomplete_sessions,
                benchmark_missing_intervals=rep.diagnostics.benchmark_missing_intervals,
                aligned_intervals=rep.diagnostics.aligned_intervals,
                periodic_return_count=rep.diagnostics.periodic_return_count,
                performance_return_count=rep.diagnostics.performance_return_count,
                risk_frequency=rep.diagnostics.risk_frequency,
                risk_annualization_factor=rep.diagnostics.risk_annualization_factor,
                benchmark_frequency=rep.diagnostics.benchmark_frequency,
                benchmark_annualization_factor=rep.diagnostics.benchmark_annualization_factor,
                reconciliation=rep.diagnostics.reconciliation,
                warnings=rep.diagnostics.warnings,
            ),
        )
        return scope, view

    def report_benchmark(self, report_id: str) -> tuple[DataScope, BenchmarkComparisonView]:
        rep = self._load_report(report_id)
        scope = _report_scope(rep)
        return scope, BenchmarkComparisonView(
            report_id=report_id,
            scope=scope,
            benchmark_metadata=rep.source.benchmark,
            benchmark_frequency=rep.diagnostics.benchmark_frequency,
            benchmark_annualization_factor=rep.diagnostics.benchmark_annualization_factor,
            aligned_intervals=rep.diagnostics.aligned_intervals,
            benchmark_missing_intervals=rep.diagnostics.benchmark_missing_intervals,
            metrics={
                k: _metric(getattr(rep.benchmark, k)) for k in type(rep.benchmark).model_fields
            },
            warnings=rep.diagnostics.warnings,
        )

    # --- Research (lazy imports keep api.app free of research modules at import time) ---

    def _exp_reader(self) -> ExperimentRegistryReader:
        from quantedge.research.readers import ExperimentRegistryReader

        return ExperimentRegistryReader(
            _require_path(self.experiment_registry, "experiment_registry_missing")
        )

    def _walk_reader(self) -> WalkRegistryReader:
        from quantedge.research.readers import WalkRegistryReader

        return WalkRegistryReader(
            _require_path(self.experiment_registry, "experiment_registry_missing")
        )

    def _model_reader(self) -> ModelRegistryReader:
        from quantedge.research.model_registry.reader import ModelRegistryReader

        return ModelRegistryReader(_require_path(self.model_registry, "model_registry_missing"))

    def list_experiments(self, *, limit: int, offset: int) -> Page[ExperimentListItem]:
        rows = self._exp_reader().list_experiments(limit=limit + 1, offset=offset)
        items = [
            ExperimentListItem(
                experiment_id=row.experiment_id,
                name=row.spec.name,
                algorithm=row.spec.algorithm,
                dataset_id=row.spec.replay.dataset_id,
                dataset_version=row.spec.replay.dataset_version,
                dataset_sha256=row.spec.dataset_sha256,
                run_mode=row.spec.replay.run_mode.value,
                scope="synthetic" if row.spec.replay.allow_synthetic_data else "diagnostic",
                objectives=tuple(
                    ObjectiveSummary(metric=o.metric.value, direction=o.direction)
                    for o in row.spec.objectives
                ),
                constraints=tuple(
                    ConstraintSummary(
                        metric=c.metric.value, operator=c.operator, threshold=c.threshold
                    )
                    for c in row.spec.constraints
                ),
                max_trials=row.spec.budget.max_trials,
                trial_counts_by_status=row.counts_by_status,
                created_at_utc=row.created_at_utc,
            )
            for row in rows
        ]
        return page(items, limit, offset)

    def experiment_detail(self, experiment_id: str) -> tuple[DataScope, ExperimentDetail]:
        row = self._exp_reader().get_experiment(experiment_id)
        if row is None:
            raise InspectionError(404, "experiment_not_found")
        scope: DataScope = "synthetic" if row.spec.replay.allow_synthetic_data else "diagnostic"
        return scope, ExperimentDetail(
            experiment_id=row.experiment_id,
            name=row.spec.name,
            algorithm=row.spec.algorithm,
            dataset_id=row.spec.replay.dataset_id,
            dataset_version=row.spec.replay.dataset_version,
            dataset_sha256=row.spec.dataset_sha256,
            run_mode=row.spec.replay.run_mode.value,
            scope=scope,
            objectives=tuple(
                ObjectiveSummary(metric=o.metric.value, direction=o.direction)
                for o in row.spec.objectives
            ),
            constraints=tuple(
                ConstraintSummary(metric=c.metric.value, operator=c.operator, threshold=c.threshold)
                for c in row.spec.constraints
            ),
            max_trials=row.spec.budget.max_trials,
            trial_counts_by_status=row.counts_by_status,
            created_at_utc=row.created_at_utc,
            reference_snapshot_id=row.spec.reference_snapshot_id,
            reference_sha256=row.spec.reference_sha256,
            benchmark_sha256=row.spec.benchmark_sha256,
            base_parameters_sha256=row.spec.base_parameters_sha256,
            replay_inputs_sha256=row.spec.replay_inputs_sha256,
            search_axes=tuple(
                {"name": a.name, "kind": a.kind, "values": [str(v) for v in a.values]}
                for a in row.spec.space.axes
            ),
            less_than_rules=tuple((rule.left, rule.right) for rule in row.spec.space.less_than),
            source_identity=_source_summary(row.spec.implementation) or SourceProvenanceSummary(),
        )

    def list_trials(
        self,
        experiment_id: str,
        *,
        status: TrialStatus | None,
        limit: int,
        offset: int,
    ) -> Page[TrialSummary]:
        try:
            rows = self._exp_reader().list_trials(
                experiment_id, status=status, limit=limit + 1, offset=offset
            )
        except KeyError:
            raise InspectionError(404, "experiment_not_found") from None
        items = [
            TrialSummary(
                trial_id=t.trial_id,
                experiment_id=t.experiment_id,
                status=t.status.value,
                attempts=t.attempts,
                reason=t.reason,
                parameters=t.config.parameters,
                replay_run_id=t.replay_run_id,
                result=None if t.result is None else _ref_view(t.result),
                created_at_utc=t.created_at_utc,
                finished_at_utc=t.finished_at_utc,
            )
            for t in rows
        ]
        return page(items, limit, offset)

    def pareto(
        self, experiment_id: str, *, limit: int, offset: int
    ) -> tuple[DataScope, ParetoResult]:
        from quantedge.research.objectives import metric_evidence, non_dominated_sort, score

        reader = self._exp_reader()
        exp = reader.get_experiment(experiment_id)
        if exp is None:
            raise InspectionError(404, "experiment_not_found")
        scope: DataScope = "synthetic" if exp.spec.replay.allow_synthetic_data else "diagnostic"
        trials = reader.list_trials(experiment_id, limit=MAX_PARETO_TRIALS + 1)
        if len(trials) > MAX_PARETO_TRIALS:
            raise InspectionError(422, "experiment_exceeds_pareto_budget")
        scored_points: list[tuple[str, tuple[Decimal, ...]]] = []
        eligible: dict[str, tuple[TrialSummary, dict[str, Decimal]]] = {}
        excluded: list[ParetoExcludedTrial] = []
        for t in trials:
            if t.status.value != "completed" or t.result is None:
                excluded.append(
                    ParetoExcludedTrial(
                        trial_id=t.trial_id, status=t.status.value, reason=t.reason or "incomplete"
                    )
                )
                continue
            try:
                rep = self.reports.load(t.result.report_id)
            except (FileNotFoundError, ValueError, OSError):
                excluded.append(
                    ParetoExcludedTrial(
                        trial_id=t.trial_id, status=t.status.value, reason="report_unavailable"
                    )
                )
                continue
            if rep.identity.logical_sha256 != t.result.analytics_sha256:
                excluded.append(
                    ParetoExcludedTrial(
                        trial_id=t.trial_id, status=t.status.value, reason="report_digest_mismatch"
                    )
                )
                continue
            point = score(exp.spec, rep)
            if point is None:
                excluded.append(
                    ParetoExcludedTrial(
                        trial_id=t.trial_id,
                        status=t.status.value,
                        reason="infeasible_or_missing_objective",
                    )
                )
                continue
            ev = metric_evidence(rep)
            obj_values = {
                obj.metric.value: ev[obj.metric].value
                for obj in exp.spec.objectives
                if ev[obj.metric].value is not None
            }
            scored_points.append((t.trial_id, point))
            eligible[t.trial_id] = (
                TrialSummary(
                    trial_id=t.trial_id,
                    experiment_id=t.experiment_id,
                    status=t.status.value,
                    attempts=t.attempts,
                    reason=t.reason,
                    parameters=t.config.parameters,
                    replay_run_id=t.replay_run_id,
                    result=_ref_view(t.result),
                    created_at_utc=t.created_at_utc,
                    finished_at_utc=t.finished_at_utc,
                ),
                {k: v for k, v in obj_values.items() if v is not None},
            )
        fronts = non_dominated_sort(scored_points)
        ranked: list[ParetoEntry] = []
        for rank, front_ids in enumerate(fronts):
            for tid in front_ids:
                summary, obj_map = eligible[tid]
                if summary.result is None:
                    continue
                ranked.append(
                    ParetoEntry(
                        trial_id=tid,
                        front_rank=rank,
                        report_id=summary.result.report_id,
                        run_id=summary.result.run_id,
                        parameters=summary.parameters,
                        objectives=obj_map,
                    )
                )
        return scope, ParetoResult(
            experiment_id=experiment_id,
            scope=scope,
            objectives=tuple(
                ObjectiveSummary(metric=o.metric.value, direction=o.direction)
                for o in exp.spec.objectives
            ),
            constraints=tuple(
                ConstraintSummary(metric=c.metric.value, operator=c.operator, threshold=c.threshold)
                for c in exp.spec.constraints
            ),
            eligible_count=len(eligible),
            excluded_count=len(excluded),
            excluded_trials=tuple(excluded[:100]),
            page=page(ranked[offset : offset + limit + 1], limit, offset),
        )

    def list_walks(self, *, limit: int, offset: int) -> Page[WalkListItem]:
        rows = self._walk_reader().list_walks(limit=limit + 1, offset=offset)
        items = [
            WalkListItem(
                walk_id=row.walk_id,
                name=row.spec.experiment.name,
                mode=row.spec.windows.mode,
                scope="synthetic"
                if row.spec.experiment.replay.allow_synthetic_data
                else "diagnostic",
                train_sessions=row.spec.windows.train_sessions,
                test_sessions=row.spec.windows.test_sessions,
                step_sessions=row.spec.windows.step_sessions,
                gap_sessions=row.spec.windows.gap_sessions,
                warmup_sessions=row.spec.windows.warmup_sessions,
                max_folds=row.spec.windows.max_folds,
                embargo=row.spec.windows.embargo,
                fold_counts_by_status=row.counts_by_status,
                created_at_utc=row.created_at_utc,
            )
            for row in rows
        ]
        return page(items, limit, offset)

    def list_folds(
        self,
        walk_id: str,
        *,
        status: FoldStatus | None,
        limit: int,
        offset: int,
    ) -> tuple[DataScope, Page[FoldSummary]]:
        from quantedge.research.readers import parse_selection_parameters

        reader = self._walk_reader()
        walk = reader.get_walk(walk_id)
        if walk is None:
            raise InspectionError(404, "walk_forward_not_found")
        scope: DataScope = (
            "synthetic" if walk.spec.experiment.replay.allow_synthetic_data else "diagnostic"
        )
        try:
            rows = reader.list_folds(walk_id, status=status, limit=limit + 1, offset=offset)
        except KeyError:
            raise InspectionError(404, "walk_forward_not_found") from None
        items = [
            FoldSummary(
                fold_id=f.fold_id,
                walk_id=f.walk_id,
                index=f.index,
                status=f.status.value,
                reason=f.reason,
                attempts=f.attempts,
                candidate_count=f.candidate_count,
                available_test_sessions=f.plan.available_test_sessions,
                train=_window_view(f.plan.train),
                gap=None if f.plan.gap is None else _window_view(f.plan.gap),
                warmup=None if f.plan.warmup is None else _window_view(f.plan.warmup),
                test=None if f.plan.test is None else _window_view(f.plan.test),
                training_id=f.training_id,
                selection=(
                    None
                    if f.selection is None
                    else FoldSelectionView(
                        training_experiment_id=f.selection.training_experiment_id,
                        training_trial_id=f.selection.training_trial_id,
                        training_result=_ref_view(f.selection.training_result),
                        parameters=parse_selection_parameters(f.selection),
                        parameters_sha256=f.selection.parameters_sha256,
                    )
                ),
                selection_sha256=f.selection_sha256,
                test_result=None if f.test_result is None else _ref_view(f.test_result),
                finished_at_utc=f.finished_at_utc,
            )
            for f in rows
        ]
        return scope, page(items, limit, offset)

    def walk_stability(self, walk_id: str) -> tuple[DataScope, WalkStabilitySummary]:
        from quantedge.research.readers import parse_selection_parameters

        reader = self._walk_reader()
        walk = reader.get_walk(walk_id)
        if walk is None:
            raise InspectionError(404, "walk_forward_not_found")
        scope: DataScope = (
            "synthetic" if walk.spec.experiment.replay.allow_synthetic_data else "diagnostic"
        )
        folds = reader.list_folds(walk_id, limit=MAX_WALK_FOLDS + 1)
        if len(folds) > MAX_WALK_FOLDS:
            raise InspectionError(422, "walk_exceeds_stability_budget")
        counts: Counter[str] = Counter()
        param_counts: Counter[tuple[str, str]] = Counter()
        selected_folds = 0
        validations: list[FoldValidationMetrics] = []
        missing_reports = 0
        for f in folds:
            counts[f.status.value] += 1
            if f.selection is not None:
                selected_folds += 1
                params = parse_selection_parameters(f.selection)
                for key, val in sorted(params.items()):
                    param_counts[(key, str(val))] += 1
            rep_id: str | None = None
            tot_ret: MetricView | None = None
            sharpe: MetricView | None = None
            max_dd: MetricView | None = None
            closed: MetricView | None = None
            if f.test_result is not None:
                rep_id = f.test_result.report_id
                try:
                    rep = self.reports.load(rep_id)
                except (FileNotFoundError, ValueError, OSError):
                    missing_reports += 1
                else:
                    if rep.identity.logical_sha256 == f.test_result.analytics_sha256:
                        tot_ret = _metric(rep.returns.total_return)
                        sharpe = _metric(rep.risk.sharpe)
                        max_dd = _metric(rep.drawdown.maximum_fraction)
                        closed = _metric(rep.trades.completed)
                    else:
                        missing_reports += 1
            validations.append(
                FoldValidationMetrics(
                    fold_index=f.index,
                    fold_id=f.fold_id,
                    status=f.status.value,
                    report_id=rep_id,
                    total_return=tot_ret,
                    sharpe=sharpe,
                    maximum_drawdown=max_dd,
                    completed_trades=closed,
                )
            )
        freqs = tuple(
            ParameterFrequency(
                parameter=param,
                value=val,
                selected_folds=cnt,
                fraction_of_selected_folds=(
                    Decimal(cnt) / Decimal(selected_folds) if selected_folds else Decimal(0)
                ),
            )
            for (param, val), cnt in sorted(param_counts.items())
        )
        limitations = ["synthetic_exploratory_only"]
        if selected_folds < 2:
            limitations.append("insufficient_folds_for_stability")
        if missing_reports:
            limitations.append("some_fold_reports_unavailable_or_unverified")
        return scope, WalkStabilitySummary(
            walk_id=walk_id,
            scope=scope,
            total_folds=len(folds),
            selected_folds=selected_folds,
            counts_by_status=dict(sorted(counts.items())),
            parameter_frequencies=freqs,
            fold_validations=tuple(validations),
            limitations=tuple(limitations),
        )

    # --- Machine Learning ---

    def list_models(self, *, status: str | None, limit: int, offset: int) -> Page[ModelListItem]:
        rows = self._model_reader().list_models(status=status, limit=limit + 1, offset=offset)
        items = [
            ModelListItem(
                model_id=rec.model_id,
                classification=rec.classification,
                lifecycle_status=history[-1].status,
                task=rec.training.spec.task,
                label_name=rec.training.spec.label_name,
                selected_candidate=rec.training.selected,
                selection_metric=rec.training.spec.selection_metric,
                dataset_id=rec.training.spec.dataset_id,
                feature_schema_sha256=rec.training.feature_schema_sha256,
                model_sha256=rec.trust.model_sha256,
                simulated_available_at=rec.trust.simulated_available_at,
                actual_created_at=rec.trust.actual_created_at,
            )
            for rec, history in rows
        ]
        return page(items, limit, offset)

    def model_detail(self, model_id: str) -> ModelDetailView:
        try:
            rec, history = self._model_reader().inspect(model_id)
        except KeyError:
            raise InspectionError(404, "model_not_found") from None
        tr = rec.training
        return ModelDetailView(
            model_id=rec.model_id,
            classification=rec.classification,
            lifecycle_status=history[-1].status,
            lifecycle_history=tuple(
                ModelLifecycleView(status=ev.status, at=ev.at, reason=ev.reason) for ev in history
            ),
            training_artifact=rec.training_artifact,
            task=tr.spec.task,
            selection_metric=tr.spec.selection_metric,
            tie_break=tr.spec.tie_break,
            selected_candidate=tr.selected,
            selected_sha256=tr.selected_sha256,
            label_name=tr.target.name,
            label_kind=tr.target.kind.value,
            horizon_sessions=tr.target.horizon_sessions,
            feature_schema_sha256=tr.feature_schema_sha256,
            feature_columns=tr.spec.preprocessing.columns,
            preprocessing_policy=tr.spec.preprocessing.model_dump(mode="json"),
            preprocessing_summary=tr.preprocessing,
            candidates=tuple(
                ModelCandidateView(
                    name=c.name,
                    status=c.status,
                    reason=c.reason,
                    validation=_eval_view(c.validation),
                    fitted_sha256=c.fitted_sha256,
                )
                for c in tr.candidates
            ),
            test_evaluation=_eval_view(tr.test),
            test_exclusion=tr.test_exclusion,
            partitions=tuple(
                ModelPartitionView(
                    partition=p.partition.value,
                    start=p.window.start,
                    end=p.window.end,
                    features_sha256=p.features_sha256,
                    labels_sha256=p.labels_sha256,
                    eligible_rows=p.eligible_rows,
                    missing_rejected=p.missing_rejected,
                )
                for p in tr.partitions
            ),
            dataset_id=rec.training.spec.dataset_id,
            dataset_schema_version=rec.dataset.schema_version,
            dataset_columns=tuple(col.model_dump(mode="json") for col in rec.dataset.columns),
            trust_locally_generated=rec.trust.locally_generated,
            model_sha256=rec.trust.model_sha256,
            simulated_available_at=rec.trust.simulated_available_at,
            actual_created_at=rec.trust.actual_created_at,
            python_version=rec.python_version,
            platform=rec.platform,
            package_versions=dict(sorted(tr.versions.items())),
            source_identity=_source_summary(tr.source) or SourceProvenanceSummary(),
        )

    def model_verification(self, model_id: str) -> ModelVerificationView:
        try:
            report = self._model_reader().verify_metadata(model_id)
        except KeyError:
            raise InspectionError(404, "model_not_found") from None
        return ModelVerificationView(
            model_id=report.model_id,
            verified=report.verified,
            status=report.status,
            checksum_valid=report.checksum_valid,
            provenance_valid=report.provenance_valid,
            runtime_compatible=report.runtime_compatible,
            issues=report.issues,
        )
