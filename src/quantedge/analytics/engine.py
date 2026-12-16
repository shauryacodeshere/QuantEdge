"""Read-only evaluation of a completed replay and its verified full equity stream."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, datetime
from decimal import Context, Decimal, localcontext
from importlib.metadata import version
from pathlib import Path
from platform import python_version

from quantedge import __version__
from quantedge.analytics.contracts import (
    AnalyticsConfig,
    AnalyticsDiagnostics,
    AnalyticsImplementation,
    AnalyticsInputManifest,
    AnalyticsRunIdentity,
    BenchmarkInput,
    ExposureMetrics,
    MetricResult,
    PerformanceReport,
    Point,
    ReturnMetrics,
    absent,
    digest,
    valid,
)
from quantedge.analytics.metrics import ZERO, Drawdowns, aggregate, cagr, relative, risk
from quantedge.analytics.trades import trade_summary
from quantedge.backtesting.contracts import BacktestReplayResult
from quantedge.backtesting.engine import resolve_source_identity
from quantedge.backtesting.fingerprints import verify_run_fingerprints
from quantedge.backtesting.run_store import BacktestRunStore
from quantedge.market_data import IST
from quantedge.portfolio import PortfolioEquitySnapshot


def implementation_identity(config: AnalyticsConfig) -> AnalyticsImplementation:
    package_dir = Path(__file__).resolve().parents[1]
    return AnalyticsImplementation(
        source=resolve_source_identity(package_dir.parents[1], package_dir=package_dir),
        package_version=__version__,
        python_version=python_version(),
        dependencies={name: version(name) for name in ("pydantic", "pyarrow")},
        methodology=config.methodology,
    )


def logical_digest(report: PerformanceReport) -> str:
    data = report.model_dump(
        mode="json", exclude={"identity"}, exclude_unset=report.schema_version != "1.2"
    )
    del data["source"]["run_id"]
    return digest(data)


def evaluate(
    root: Path, run_id: str, config: AnalyticsConfig, benchmark: BenchmarkInput | None = None
) -> PerformanceReport:
    if not (root / "gold" / "backtest_runs").is_dir():
        raise ValueError("No persisted backtest directory at the selected warehouse.")
    store = BacktestRunStore(root)
    run = store.load_run(run_id)
    if run.identity.run_id != run_id:
        raise ValueError("Source run ID mismatch.")
    return _evaluate_verified_history(
        run, store.iter_verified_equity_history(run), config, benchmark
    )


def _evaluate_verified_history(
    run: BacktestReplayResult,
    history: Iterable[PortfolioEquitySnapshot],
    cfg: AnalyticsConfig,
    benchmark: BenchmarkInput | None = None,
) -> PerformanceReport:
    with localcontext(Context(prec=28)):
        return _summarize(run, history, cfg, benchmark)


def _summarize(
    run: BacktestReplayResult,
    history: Iterable[PortfolioEquitySnapshot],
    cfg: AnalyticsConfig,
    benchmark: BenchmarkInput | None,
) -> PerformanceReport:
    acct = run.accounting_report
    ds = run.manifest.dataset_ref
    if (
        acct is None
        or not acct.equity_history_complete_persisted
        or acct.equity_history_ref is None
        or not run.accounting_fingerprint_sha256
        or run.replay_state.lifecycle_state.value != "COMPLETED"
    ):
        raise ValueError("A completed persisted accounting run with full history is required.")
    ref = acct.equity_history_ref
    if (
        not ref.is_complete_history
        or ref.content_sha256 != acct.equity_history_sha256
        or ref.row_count != acct.equity_history_total_count
        or ds.dataset_id != run.config.dataset_id
        or ds.dataset_version != run.config.dataset_version
        or run.manifest.strategy_id != run.config.strategy_id
        or run.manifest.backtest_config_digest != run.config.config_digest()
    ):
        raise ValueError("Inconsistent run, accounting or dataset identity.")
    if ref.relative_path != f"{run.identity.run_id}.equity.parquet":
        raise ValueError("Equity artifact is bound to a different run.")
    verified = verify_run_fingerprints(run)
    iterator = iter(history)
    first = next(iterator, None)
    if first is None or first.total_equity != acct.initial_capital or acct.initial_capital <= 0:
        raise ValueError("Unsupported opening capital or seeded portfolio.")
    start = first.snapshot_time_utc
    bounds = run.session_bounds or ()
    nominal_times = {end for _, end in bounds}
    nominal_by_valuation: dict[datetime, datetime] = {}
    attributed = set()
    next_open: dict[datetime, datetime] = {}
    previous_close = None
    for opening, closing in bounds:
        if opening >= closing or (previous_close and opening <= previous_close):
            raise ValueError("Invalid session bounds.")
        if previous_close is not None:
            next_open[previous_close] = opening
        previous_close = closing
    for evidence in run.closing_valuations or ():
        closing, t = evidence.session_close_utc, evidence.valuation_time_utc
        if (
            closing not in nominal_times
            or closing in attributed
            or t in nominal_by_valuation
            or t.utcoffset() is None
            or closing.utcoffset() is None
            or t < closing
            or t.astimezone(IST).date() != closing.astimezone(IST).date()
            or (closing in next_open and next_open[closing] <= t)
        ):
            raise ValueError("Invalid closing valuation attribution.")
        nominal_by_valuation[t] = closing
        attributed.add(closing)
    period_ends: dict[date, tuple[datetime, Decimal]] = {}

    closes: dict[datetime, Decimal] = {}
    observed_days: set[date] = set()
    values: list[Decimal] = []
    dd = Drawdowns(start, acct.initial_capital, cfg.duration == "observed_session_steps")
    session_dd = Drawdowns(start, acct.initial_capital, cfg.duration == "observed_session_steps")
    sums: dict[str, Decimal] = {}
    maxima: dict[str, Decimal] = {}
    prior: dict[str, Decimal] = {}
    missing_fields: set[str] = set()
    seconds = ZERO
    previous = first
    duplicates = stale = 0
    from itertools import chain

    rows = 0
    for snap in chain((first,), iterator):
        t = snap.snapshot_time_utc
        equity = snap.total_equity
        if (
            snap.portfolio_id != acct.portfolio_id
            or snap.currency != "INR"
            or t < previous.snapshot_time_utc
        ):
            raise ValueError("Portfolio, currency or chronology mismatch.")
        if not snap.valuation_complete or snap.unvalued_instrument_ids or equity is None:
            raise ValueError("Incomplete equity valuation.")
        if snap.stale_instrument_ids:
            stale += 1
            if cfg.valuation_policy == "strict":
                raise ValueError("Stale equity valuation.")
        if (
            snap.positions_market_value is None
            or equity != snap.cash_balance + snap.positions_market_value
        ):
            raise ValueError("Equity and accounting components disagree.")
        if (
            snap.net_unrealized_pnl is None
            or equity != acct.initial_capital + snap.net_realized_pnl + snap.net_unrealized_pnl
        ):
            raise ValueError("Unsupported external capital flows or unreconciled P&L.")
        if (
            equity < 0
            or snap.cash_balance != snap.available_cash + snap.reserved_cash + snap.unsettled_cash
        ):
            raise ValueError("Unsupported negative equity or inconsistent cash allocation.")
        if rows:
            delta = Decimal(str((t - previous.snapshot_time_utc).total_seconds()))
            if delta == 0:
                duplicates += 1
                if equity != previous.total_equity:
                    raise ValueError("Conflicting valuations at one timestamp.")
            else:
                seconds += delta
                for k, prior_value in prior.items():
                    sums[k] = sums.get(k, ZERO) + prior_value * delta
                if cfg.frequency == "observation":
                    if not previous.total_equity:
                        raise ValueError("Cannot form subsequent return from zero wealth.")
                    values.append(equity / previous.total_equity - 1)
        observed_days.add(t.astimezone(IST).date())
        dd.update(t, equity)
        nominal = nominal_by_valuation.get(t)
        if nominal is not None:
            closes[nominal] = equity
        period_ends[t.astimezone(IST).date()] = (nominal or t, equity)
        fields = {
            "invested": snap.positions_market_value,
            "gross": snap.gross_exposure,
            "net": snap.positions_market_value,
            "cash_allocation": snap.cash_balance / equity if equity else None,
            "available_cash": snap.available_cash,
            "reserved_cash": snap.reserved_cash,
            "unsettled_cash": snap.unsettled_cash,
            "utilization": snap.positions_market_value / equity if equity else None,
            "invested_time": Decimal(snap.positions_market_value > 0),
            "positions": Decimal(snap.open_positions_count),
            "equity": equity,
        }
        prior = {}
        for k, v in fields.items():
            if v is None:
                missing_fields.add(k)
            else:
                prior[k] = v
                maxima[k] = max(maxima.get(k, v), v)
        previous = snap
        rows += 1
    if (
        rows != ref.row_count
        or start != ref.first_snapshot_utc
        or previous.snapshot_time_utc != ref.last_snapshot_utc
        or previous != acct.final_equity_snapshot
        or previous.cumulative_transaction_costs != acct.cumulative_transaction_costs
        or previous.cash_balance != acct.final_cash_balance
    ):
        raise ValueError("History endpoints, count, cash or costs disagree with accounting.")
    if set(closes) != attributed:
        raise ValueError("Attributed closing valuation missing from verified history.")
    daily = []
    standard = []
    last_close: tuple[datetime, Decimal] | None = None
    partial = set(observed_days)
    for opening, closing in bounds:
        if closing not in closes:
            partial.add(closing.astimezone(IST).date())
            last_close = None
            continue
        price = closes[closing]
        base = last_close or ((start, acct.initial_capital) if opening <= start < closing else None)
        if base and base[1] > 0 and base[0] < closing:
            point = Point(
                start=base[0],
                end=closing,
                value=price / base[1] - 1,
                kind="close_to_close"
                if last_close
                else ("open_to_close" if start == opening else "initial_partial"),
            )
            daily.append(point)
            if last_close:
                standard.append(point)
        if start <= opening:
            partial.discard(closing.astimezone(IST).date())
        session_dd.update(closing, price)
        last_close = closing, price
    # Descriptive period returns telescope across actual marks, including both edge stubs.
    performance_days = []
    prior_time, prior_equity = start, acct.initial_capital
    for t, price in period_ends.values():
        if t > prior_time and prior_equity > 0:
            performance_days.append(Point(start=prior_time, end=t, value=price / prior_equity - 1))
        prior_time, prior_equity = t, price
    monthly, yearly = aggregate(performance_days, True), aggregate(performance_days, False)
    if cfg.frequency == "session":
        values = [point.value for point in standard]
    from calendar import monthrange

    for frequency, points in (("month", monthly), ("year", yearly)):
        for index, point in enumerate(points):
            d = point.end.astimezone(IST).date()
            first_month, last_month = (d.month, d.month) if frequency == "month" else (1, 12)
            lower = date(d.year, first_month, 1)
            upper = date(d.year, last_month, monthrange(d.year, last_month)[1])
            complete = (
                start.astimezone(IST).date() <= lower
                and previous.snapshot_time_utc.astimezone(IST).date() >= upper
                and point.start in closes
                and point.end in closes
                and not any(lower <= bad <= upper for bad in partial)
            )
            points[index] = point.model_copy(
                update={"kind": "period" if complete else "partial_period"}
            )
            if cfg.frequency == frequency and complete:
                values.append(point.value)
    end = previous.snapshot_time_utc
    final = previous.total_equity
    if (
        final is None
        or previous.net_unrealized_pnl is None
        or previous.gross_unrealized_pnl is None
    ):
        raise ValueError("Missing terminal P&L.")
    growth = final / acct.initial_capital
    annual = cagr(growth, float(seconds), cfg.min_cagr_days)
    if (
        previous.gross_realized_pnl
        + previous.gross_unrealized_pnl
        - previous.cumulative_transaction_costs
        != final - acct.initial_capital
    ):
        raise ValueError("Gross and net P&L disagree with cumulative charges.")
    returns = ReturnMetrics(
        initial_capital=valid(acct.initial_capital),
        final_equity=valid(final),
        net_pnl=valid(final - acct.initial_capital),
        total_return=valid(growth - 1),
        compounded_return=valid(growth - 1),
        gross_trading_pnl=valid(previous.gross_realized_pnl + previous.gross_unrealized_pnl),
        net_trading_pnl=valid(previous.net_realized_pnl + previous.net_unrealized_pnl),
        net_realized=valid(previous.net_realized_pnl),
        net_unrealized=valid(previous.net_unrealized_pnl),
        cagr=annual,
    )
    trades, costs, buy, sell = trade_summary(run, acct)

    def average(key: str) -> MetricResult:
        if key in missing_fields:
            return absent("missing", "missing_exposure_field")
        return valid(sums[key] / seconds) if seconds else absent("undefined", "zero_duration")

    def maximum(key: str) -> MetricResult:
        return (
            absent("missing", "missing_exposure_field")
            if key in missing_fields
            else valid(maxima[key])
        )

    avg_equity = average("equity").value
    turnover = absent("missing", "missing_notional_or_weighted_equity")
    if buy.value is not None and sell.value is not None and avg_equity:
        turnover = valid((buy.value + sell.value) / avg_equity)
    exposure = ExposureMetrics(
        average_invested=average("invested"),
        maximum_invested=maximum("invested"),
        average_gross=average("gross"),
        maximum_gross=maximum("gross"),
        average_net=average("net"),
        maximum_net=maximum("net"),
        average_cash_allocation=average("cash_allocation"),
        average_available_cash=average("available_cash"),
        average_reserved_cash=average("reserved_cash"),
        average_unsettled_cash=average("unsettled_cash"),
        capital_utilization=average("utilization"),
        invested_time_fraction=average("invested_time"),
        average_positions=average("positions"),
        maximum_positions=maximum("positions"),
        concentration=absent("unsupported", "no_instrument_valuation_series"),
        buy_notional=buy,
        sell_notional=sell,
        turnover=turnover,
    )
    rel, missing, aligned = relative(standard, benchmark, cfg)
    benchmark_times = {point.timestamp for point in benchmark.points} if benchmark else set()
    matched = [
        point
        for point in standard
        if point.start in benchmark_times and point.end in benchmark_times
    ]
    warnings = []
    if (
        rel.cagr.value is not None
        and matched
        and (matched[-1].end - matched[0].start).total_seconds() < 365.2425 * 86400
    ):
        warnings.append("benchmark_cagr_extrapolated_under_one_year")

    if "AUTHORITATIVE" not in run.config.run_mode.value or run.has_execution_evidence:
        warnings.append("non_authoritative_research")
    if run.has_execution_evidence:
        warnings.append("warehouse_execution_not_risk_attested")
    if ds.contains_synthetic_reference_data or ds.source == "synthetic":
        warnings.append("synthetic_input")
    if any(s.verification.status.value != "VERIFIED" for s in run.config.fee_schedules):
        warnings.append("synthetic_or_unverified_fees")
    policy = run.manifest.accounting_policy
    if policy and policy.settlement_policy.verification_status.value != "VERIFIED":
        warnings.append("unverified_settlement")
    for condition, warning in (
        (run.closing_valuations is None, "legacy_closing_attribution_unavailable"),
        (
            annual.value is not None and seconds < Decimal("365.2425") * 86400,
            "cagr_extrapolated_under_one_year",
        ),
        (len(values) < cfg.min_reliable_observations, "limited_risk_sample"),
        (
            benchmark is not None and aligned < cfg.min_reliable_observations,
            "limited_benchmark_sample",
        ),
        (annual.value is None, "short_or_invalid_annualization"),
        (len(values) < cfg.min_observations, "insufficient_returns"),
        (stale, "stale_valuations_accepted"),
        (partial, "partial_or_unverified_sessions"),
        (missing, "benchmark_coverage_gaps"),
        (trades.completed.value is None, "episode_evidence_unavailable"),
        (trades.open_episodes.value, "open_terminal_positions"),
    ):
        if condition:
            warnings.append(warning)
    source = AnalyticsInputManifest(
        implementation=implementation_identity(cfg),
        replay_integrity="verified" if verified else "legacy_unverified",
        run_id=run.identity.run_id,
        result_sha256=run.identity.result_fingerprint_sha256,
        dataset_id=ds.dataset_id,
        dataset_version=ds.dataset_version,
        dataset_sha256=ds.snapshot_digest,
        strategy_id=run.config.strategy_id,
        mode=run.config.run_mode.value,
        execution_scope=run.execution_scope,
        accounting_sha256=run.accounting_fingerprint_sha256,
        execution_sha256=run.execution_fingerprint_sha256,
        equity_sha256=ref.content_sha256,
        cash_ledger_sha256=acct.cash_ledger_sha256,
        position_ledger_sha256=acct.position_ledger_sha256,
        fees_sha256=acct.costs_sha256,
        equity_file_sha256=ref.sha256_checksum,
        evidence_sha256=digest(
            run.model_dump(
                mode="json",
                include={
                    "position_fill_entries",
                    "session_bounds",
                    "closing_valuations",
                    "accounting_report",
                    "execution_report",
                },
                exclude={"accounting_report": {"equity_history_ref"}},
            )
        ),
        benchmark=benchmark.model_dump(mode="json", exclude={"points"}) if benchmark else None,
    )
    identity = AnalyticsRunIdentity(
        config_sha256=digest(cfg.model_dump(mode="json")), logical_sha256=""
    )
    diagnostics = AnalyticsDiagnostics(
        rows=rows,
        sessions=len(observed_days),
        duplicate_times=duplicates,
        stale_rows=stale,
        incomplete_sessions=tuple(sorted(partial)),
        benchmark_missing_intervals=missing,
        missing_benchmark_endpoints=tuple(
            sorted({t for p in standard for t in (p.start, p.end)} - benchmark_times)
        )
        if benchmark
        else (),
        periodic_return_count=len(values),
        performance_return_count=len(daily),
        risk_frequency=cfg.frequency,
        risk_annualization_factor=cfg.factor,
        benchmark_frequency="session",
        benchmark_annualization_factor=cfg.benchmark_factor,
        aligned_intervals=aligned,
        reconciliation="passed",
        warnings=tuple(warnings),
    )
    session_result = session_dd.report()
    if not closes:
        session_result = session_result.model_copy(
            update={
                k: absent("missing", "no_verified_session_closes")
                for k in type(session_result).model_fields
                if isinstance(getattr(session_result, k), MetricResult)
            }
        )
    report = PerformanceReport(
        source=source,
        identity=identity,
        config=cfg,
        start=start,
        end=end,
        returns=returns,
        risk=risk(values, standard, cfg, annual, dd.worst),
        drawdown=dd.report(),
        session_drawdown=session_result,
        trades=trades,
        costs=costs,
        exposure=exposure,
        benchmark=rel,
        diagnostics=diagnostics,
        sessions=tuple(daily),
        monthly=tuple(monthly),
        yearly=tuple(yearly),
    )
    return report.model_copy(
        update={"identity": identity.model_copy(update={"logical_sha256": logical_digest(report)})}
    )
