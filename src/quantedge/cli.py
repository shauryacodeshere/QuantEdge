"""QuantEdge CLI entry point (runtime safety checks and FYERS auth workflow)."""

from __future__ import annotations

import argparse
import getpass
import json
import platform
import sys
import urllib.parse
from collections.abc import Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from quantedge import __version__
from quantedge.backtesting import (
    AmbiguousIntrabarPolicy,
    BacktestConfig,
    BacktestError,
    BacktestRunStore,
    FixedBpsSlippageModel,
    LiquidityPolicy,
    OhlcExecutionSimulator,
    ResearchRunMode,
    SimulationExecutionPolicy,
    run_backtest_replay,
    validate_replay_dataset_and_files,
)
from quantedge.core import (
    AppSettings,
    ConfigurationError,
    ExecutionMode,
    UnsafeExecutionModeError,
    configure_logging,
    load_settings,
)
from quantedge.core.logging import LogSanitizer
from quantedge.ingestion import (
    AuthenticationState,
    AuthStatus,
    DuplicateJobError,
    FileTokenStore,
    FyersAuthService,
    HttpxTransport,
    IngestionError,
    IngestionOpsDatabase,
    IngestionPlanner,
    IngestionPlanSpec,
    JobStatus,
    PersistentSQLiteRateLimiter,
    ProviderCapabilities,
    RegistrySymbolResolver,
    SQLiteJobStore,
    rate_limit_policy_for_plan,
)
from quantedge.ingestion.fyers_adapter import fyers_advertised_history
from quantedge.ingestion.pilot import (
    evaluate_pilot_preflight,
    fyers_approval_mapping_checklist,
    load_pilot_spec,
)
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SessionType,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    decimal_to_scaled_int64,
)
from quantedge.portfolio import (
    AccountingPolicy,
    FeeScheduleRegistry,
    HoldingIntent,
    IntradayEodPolicy,
    MarketValuationQuote,
    OrderIntent,
    OrderIntentLeg,
    OrderSide,
    OrderType,
    PortfolioAccountant,
    PortfolioError,
    PositionSizingPolicy,
    ProductType,
    SizingMethod,
    TimeInForce,
    TransactionCostEngine,
    build_synthetic_nse_equity_fee_schedule,
)
from quantedge.quality import (
    QualityError,
    QualityReportStore,
    compute_universe_expected_coverage,
    reconcile_dataset_coverage,
)
from quantedge.quality.pilot_rehearsal import (
    build_synthetic_pilot_calendar,
    map_fyers_checklist_to_governance,
    rehearse_controlled_pilot,
)
from quantedge.reference_data import (
    CorporateActionType,
    LocalFixtureBundle,
    ReferenceDataError,
    ReferenceDataRepository,
    build_synthetic_reference_fixture_bundle,
    default_source_acquisition_checklist,
    prioritized_acquisition_roadmap,
)
from quantedge.storage import (
    CompactionPolicyConfig,
    HistoricalWarehouse,
    IntegrityCheckMode,
    PublicationState,
    StorageError,
    WarehouseConfig,
    compact_sealed_dataset,
    plan_dataset_compaction,
    verify_logical_equivalence,
)
from quantedge.strategies import (
    BarCountProbeStrategy,
    CandleObservation,
    ObservationBatch,
    StrategyError,
)


def _add_config_args(subparser: argparse.ArgumentParser) -> None:
    subparser.add_argument(
        "--config",
        type=Path,
        default=None,
        help="Optional path to a TOML configuration file.",
    )
    subparser.add_argument(
        "--env-file",
        type=Path,
        default=Path(".env"),
        help="Optional path to a .env file (defaults to .env if present).",
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="quantedge",
        description="QuantEdge quantitative research and algorithmic trading CLI.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("version", help="Show QuantEdge and Python runtime versions.")

    health_parser = subparsers.add_parser(
        "health-check",
        help=(
            "Validate local configuration and runtime safety without contacting any broker "
            "or checking market connectivity."
        ),
    )
    _add_config_args(health_parser)

    inspect_health_parser = subparsers.add_parser(
        "health-inspect", help="Evaluate a local synthetic operational health fixture."
    )
    inspect_health_parser.add_argument("--evidence", type=Path, required=True)

    record_alerts_parser = subparsers.add_parser(
        "alerts-record", help="Record a local synthetic health evaluation in an alert store."
    )
    record_alerts_parser.add_argument("--store", type=Path, required=True)
    record_alerts_parser.add_argument("--evidence", type=Path, required=True)
    inspect_alerts_parser = subparsers.add_parser(
        "alerts-inspect", help="Inspect active incidents or alert history in a local store."
    )
    inspect_alerts_parser.add_argument("--store", type=Path, required=True)
    inspect_alerts_parser.add_argument("--history", action="store_true")
    inspect_alerts_parser.add_argument("--limit", type=int, default=100)

    operations_parser = subparsers.add_parser(
        "operational-status", help="Inspect the latest projected synthetic execution readiness."
    )
    operations_parser.add_argument("--store", type=Path, required=True)

    api_parser = subparsers.add_parser("api-serve", help="Serve the loopback-only research API.")
    api_parser.add_argument("--host", default="127.0.0.1")
    api_parser.add_argument("--port", type=int, default=8000)
    api_parser.add_argument("--alert-store", type=Path, default=None)
    api_parser.add_argument("--experiment-registry", type=Path, default=None)
    api_parser.add_argument("--model-registry", type=Path, default=None)
    _add_config_args(api_parser)

    auth_url_parser = subparsers.add_parser(
        "fyers-auth-url",
        help="Generate the manual FYERS v3 browser login URL and CSRF state.",
    )
    _add_config_args(auth_url_parser)

    exchange_parser = subparsers.add_parser(
        "fyers-exchange-auth",
        help=(
            "Exchange a manual FYERS authorization redirect URL (entered via hidden input) "
            "for a daily token."
        ),
    )
    _add_config_args(exchange_parser)

    auth_status_parser = subparsers.add_parser(
        "fyers-auth-status",
        help="Check local FYERS token status without making network calls or exposing secrets.",
    )
    _add_config_args(auth_status_parser)

    plan_parser = subparsers.add_parser(
        "ingestion-plan",
        help="Preview or persist a deterministic offline historical ingestion plan.",
    )
    _add_config_args(plan_parser)
    plan_parser.add_argument("--dataset-id", default="synthetic_nse_m1")
    plan_parser.add_argument("--dataset-version", default="v1")
    plan_parser.add_argument("--provider", default="fyers")
    plan_parser.add_argument("--timeframe", default="1m", choices=("1m", "1d"))
    plan_parser.add_argument("--start-utc", required=True)
    plan_parser.add_argument("--end-utc", required=True)
    plan_parser.add_argument("--instruments", default="")
    plan_parser.add_argument("--registry-file", type=Path, default=None)
    plan_parser.add_argument("--synthetic-fixture", action="store_true")
    plan_parser.add_argument("--max-window-days", type=int, default=None)
    plan_parser.add_argument("--persist", action="store_true")

    status_parser = subparsers.add_parser(
        "ingestion-status",
        help="Show persisted offline ingestion plans and job status summaries.",
    )
    _add_config_args(status_parser)
    status_parser.add_argument("--plan-id", default=None)
    status_parser.add_argument("--status", default=None)
    status_parser.add_argument("--limit", type=int, default=50)

    quota_parser = subparsers.add_parser(
        "ingestion-quota",
        help="Inspect persistent provider API rate-limit quota windows offline.",
    )
    _add_config_args(quota_parser)
    quota_parser.add_argument("--provider", default="fyers")

    recover_parser = subparsers.add_parser(
        "ingestion-recover",
        help=(
            "Recover expired worker leases and interrupted staging batches "
            "deterministically offline."
        ),
    )
    _add_config_args(recover_parser)

    exec_parser = subparsers.add_parser(
        "ingestion-execute",
        help="Real provider historical download entry point (blocked in Phase 1C.2).",
    )
    _add_config_args(exec_parser)

    ref_sess = subparsers.add_parser(
        "ref-sessions",
        help="Inspect verified exchange sessions, closures, and missing coverage dates offline.",
    )
    _add_config_args(ref_sess)
    ref_sess.add_argument("--date", default=None)
    ref_sess.add_argument("--start-date", default=None)
    ref_sess.add_argument("--end-date", default=None)

    ref_act = subparsers.add_parser(
        "ref-actions",
        help="Query point-in-time corporate action ledger offline.",
    )
    _add_config_args(ref_act)
    ref_act.add_argument("--instrument-id", default=None)
    ref_act.add_argument("--action-type", default=None)
    ref_act.add_argument("--start-ex-date", default=None)
    ref_act.add_argument("--end-ex-date", default=None)
    ref_act.add_argument("--as-of-utc", default=None)

    ref_const = subparsers.add_parser(
        "ref-constituents",
        help="Query historical point-in-time index constituents offline.",
    )
    _add_config_args(ref_const)
    ref_const.add_argument("--index-id", default="NSE:IDX:NIFTY50")
    ref_const.add_argument("--date", required=True)
    ref_const.add_argument("--as-of-utc", default=None)
    ref_const.add_argument("--allow-incomplete", action="store_true")

    ref_cov = subparsers.add_parser(
        "ref-coverage",
        help="Inspect reference-data coverage completeness and authoritative readiness offline.",
    )
    _add_config_args(ref_cov)
    ref_cov.add_argument("--index-id", default="NSE:IDX:NIFTY50")
    ref_cov.add_argument("--start-date", default=None)
    ref_cov.add_argument("--end-date", default=None)

    ref_imp = subparsers.add_parser(
        "ref-import-fixture",
        help="Import explicitly authorized local synthetic reference fixture JSON offline.",
    )
    _add_config_args(ref_imp)
    ref_imp.add_argument("--synthetic-fixture", action="store_true")
    ref_imp.add_argument("--fixture-file", type=Path, default=None)

    ref_gov = subparsers.add_parser(
        "ref-governance",
        help="Inspect external data governance approvals and source acquisition checklist offline.",
    )
    _add_config_args(ref_gov)

    q_exp = subparsers.add_parser(
        "quality-expected-coverage",
        help="Inspect expected candle coverage from calendar and instrument lifecycle offline.",
    )
    _add_config_args(q_exp)
    q_exp.add_argument("--timeframe", default="1m")
    q_exp.add_argument("--start-date", required=True)
    q_exp.add_argument("--end-date", required=True)
    q_exp.add_argument("--as-of-utc", default=None)
    q_exp.add_argument("--instruments", default="")
    q_exp.add_argument("--registry-file", type=Path, default=None)
    q_exp.add_argument("--synthetic-fixture", action="store_true")

    q_rec = subparsers.add_parser(
        "quality-reconcile",
        help="Reconcile Silver warehouse, quarantine, jobs, and reference coverage offline.",
    )
    _add_config_args(q_rec)
    q_rec.add_argument("--dataset-id", required=True)
    q_rec.add_argument("--dataset-version", required=True)
    q_rec.add_argument("--timeframe", default="1m")
    q_rec.add_argument("--start-date", required=True)
    q_rec.add_argument("--end-date", required=True)
    q_rec.add_argument("--as-of-utc", default=None)
    q_rec.add_argument("--instruments", default="")
    q_rec.add_argument("--registry-file", type=Path, default=None)
    q_rec.add_argument("--synthetic-fixture", action="store_true")
    q_rec.add_argument("--integrity-mode", default="fast_stat", choices=("fast_stat", "checksum"))
    q_rec.add_argument("--persist", action="store_true")

    q_miss = subparsers.add_parser(
        "quality-missing",
        help="Inspect missing-interval diagnostics from a persisted quality report offline.",
    )
    _add_config_args(q_miss)
    q_miss.add_argument("--dataset-id", required=True)
    q_miss.add_argument("--dataset-version", required=True)
    q_miss.add_argument("--revision", type=int, default=None)
    q_miss.add_argument("--limit", type=int, default=50)

    q_rep = subparsers.add_parser(
        "quality-report",
        help="Inspect or verify integrity of persisted dataset quality reports offline.",
    )
    _add_config_args(q_rep)
    q_rep.add_argument("--dataset-id", required=True)
    q_rep.add_argument("--dataset-version", required=True)
    q_rep.add_argument("--revision", type=int, default=None)
    q_rep.add_argument("--list", action="store_true")

    q_ready = subparsers.add_parser(
        "quality-readiness",
        help="Inspect downstream research readiness gates from a persisted report offline.",
    )
    _add_config_args(q_ready)
    q_ready.add_argument("--dataset-id", required=True)
    q_ready.add_argument("--dataset-version", required=True)
    q_ready.add_argument("--revision", type=int, default=None)

    c_plan = subparsers.add_parser(
        "warehouse-compact-plan",
        help="Inspect bounded-memory Parquet compaction plan and file reduction estimates.",
    )
    _add_config_args(c_plan)
    c_plan.add_argument("--dataset-id", required=True)
    c_plan.add_argument("--source-version", required=True)
    c_plan.add_argument("--destination-version", required=True)
    c_plan.add_argument("--target-file-size-mb", type=int, default=32)
    c_plan.add_argument("--min-files", type=int, default=2)
    c_plan.add_argument("--max-batch-mb", type=int, default=128)
    c_plan.add_argument("--max-memory-mb", type=int, default=512)

    c_run = subparsers.add_parser(
        "warehouse-compact-run",
        help="Compact a healthy sealed Silver dataset into a new sealed version offline.",
    )
    _add_config_args(c_run)
    c_run.add_argument("--dataset-id", required=True)
    c_run.add_argument("--source-version", required=True)
    c_run.add_argument("--destination-version", required=True)
    c_run.add_argument("--target-file-size-mb", type=int, default=32)
    c_run.add_argument("--min-files", type=int, default=2)
    c_run.add_argument("--max-batch-mb", type=int, default=128)
    c_run.add_argument("--max-memory-mb", type=int, default=512)
    c_run.add_argument("--dry-run", action="store_true")

    c_status = subparsers.add_parser(
        "warehouse-compact-status",
        help="Inspect sealed snapshot, parent lineage, and file layout after compaction.",
    )
    _add_config_args(c_status)
    c_status.add_argument("--dataset-id", required=True)
    c_status.add_argument("--dataset-version", required=True)

    c_verify = subparsers.add_parser(
        "warehouse-compact-verify",
        help="Verify source/destination logical candle equivalence across Parquet layouts.",
    )
    _add_config_args(c_verify)
    c_verify.add_argument("--dataset-id", required=True)
    c_verify.add_argument("--source-version", required=True)
    c_verify.add_argument("--target-version", required=True)
    c_verify.add_argument("--max-memory-mb", type=int, default=512)

    p_plan = subparsers.add_parser(
        "pilot-plan",
        help="Inspect controlled 20-day FYERS Standard pilot spec and preflight gates offline.",
    )
    _add_config_args(p_plan)
    p_plan.add_argument(
        "--pilot-config", type=Path, default=Path("configs/pilot_fyers_standard.toml")
    )
    p_plan.add_argument("--synthetic-calendar", action="store_true")

    p_rehearse = subparsers.add_parser(
        "pilot-rehearse",
        help="Run isolated offline mocked 20-session pilot rehearsal including compaction.",
    )
    p_rehearse.add_argument(
        "--pilot-config", type=Path, default=Path("configs/pilot_fyers_standard.toml")
    )
    p_rehearse.add_argument("--workspace-dir", type=Path, required=True)

    subparsers.add_parser(
        "pilot-governance-checklist",
        help="Print FYERS written findings and separate operational readiness gates.",
    )

    bt_val = subparsers.add_parser(
        "backtest-validate-config",
        help="Validate Phase 2A BacktestConfig and optional warehouse snapshot readiness offline.",
    )
    _add_config_args(bt_val)
    bt_val.add_argument("--dataset-id", required=True)
    bt_val.add_argument("--dataset-version", required=True)
    bt_val.add_argument("--instruments", required=True)
    bt_val.add_argument("--timeframes", default="1m")
    bt_val.add_argument("--start-utc", required=True)
    bt_val.add_argument("--end-utc", required=True)
    bt_val.add_argument(
        "--run-mode",
        default=ResearchRunMode.SYNTHETIC_EXPLORATORY.value,
        choices=[m.value for m in ResearchRunMode],
    )
    bt_val.add_argument("--allow-synthetic", action="store_true")
    bt_val.add_argument("--warmup-bars", type=int, default=0)
    bt_val.add_argument("--strategy-id", default="test_bar_count_probe_v1")
    bt_val.add_argument("--check-warehouse", action="store_true")

    bt_rep = subparsers.add_parser(
        "backtest-replay-synthetic",
        help="Execute deterministic synthetic historical market replay offline.",
    )
    _add_config_args(bt_rep)
    bt_rep.add_argument("--dataset-id", required=True)
    bt_rep.add_argument("--dataset-version", required=True)
    bt_rep.add_argument("--instruments", required=True)
    bt_rep.add_argument("--target-instrument", default=None)
    bt_rep.add_argument("--timeframes", default="1m")
    bt_rep.add_argument("--start-utc", required=True)
    bt_rep.add_argument("--end-utc", required=True)
    bt_rep.add_argument("--warmup-bars", type=int, default=0)
    bt_rep.add_argument("--emit-every", type=int, default=5)
    bt_rep.add_argument("--registry-file", type=Path, default=None)
    bt_rep.add_argument("--synthetic-fixture", action="store_true")
    bt_rep.add_argument("--allow-unverified-calendar", action="store_true")
    bt_rep.add_argument("--persist", action="store_true")

    bt_insp = subparsers.add_parser(
        "backtest-inspect-run",
        help="Inspect persisted Phase 2A backtest reproducibility manifest & identity offline.",
    )
    _add_config_args(bt_insp)
    bt_insp.add_argument("--run-id", default=None)
    bt_insp.add_argument("--list", action="store_true")

    bt_diag = subparsers.add_parser(
        "backtest-diagnostics",
        help="Inspect replay simulation diagnostics, clock & signal summary offline.",
    )
    _add_config_args(bt_diag)
    bt_diag.add_argument("--run-id", required=True)

    bt_sim = subparsers.add_parser(
        "backtest-simulate-orders",
        help="Run a synthetic offline Phase 2B order-lifecycle and OHLC fill simulation.",
    )
    _add_config_args(bt_sim)
    bt_sim.add_argument("--slippage-bps", default="5")
    bt_sim.add_argument("--max-participation", default="0.10")
    bt_sim.add_argument(
        "--ambiguity-policy",
        default=AmbiguousIntrabarPolicy.CONSERVATIVE_ADVERSE_FIRST.value,
        choices=[p.value for p in AmbiguousIntrabarPolicy],
    )

    port_sim = subparsers.add_parser(
        "portfolio-simulate",
        help="Run a synthetic offline Phase 2C portfolio, cash, fee, and MTM valuation demo.",
    )
    _add_config_args(port_sim)
    port_sim.add_argument("--initial-capital", default="500000.00")
    port_sim.add_argument(
        "--product",
        default=ProductType.DELIVERY.value,
        choices=[ProductType.DELIVERY.value, ProductType.INTRADAY.value],
    )
    port_sim.add_argument(
        "--sizing-method",
        default=SizingMethod.FIXED_NOTIONAL.value,
        choices=[m.value for m in SizingMethod],
    )
    port_sim.add_argument("--slippage-bps", default="5")

    for sub_name, sub_help in (
        ("portfolio-cash-ledger", "Inspect synthetic or stored run cash ledger entries offline."),
        (
            "portfolio-positions",
            "Inspect synthetic or stored run position balances & basis offline.",
        ),
        ("portfolio-costs", "Inspect itemized transaction cost breakdown offline."),
        ("portfolio-equity", "Inspect mark-to-market equity snapshots & exposure offline."),
        ("portfolio-reconcile", "Verify cash, position, fee, and equity reconciliation offline."),
    ):
        p_cmd = subparsers.add_parser(sub_name, help=sub_help)
        _add_config_args(p_cmd)
        p_cmd.add_argument("--run-id", default=None)
        p_cmd.add_argument("--initial-capital", default="500000.00")
        p_cmd.add_argument(
            "--product",
            default=ProductType.DELIVERY.value,
            choices=[ProductType.DELIVERY.value, ProductType.INTRADAY.value],
        )
    from quantedge.analytics.cli import register

    for suffix in ("validate-config", "evaluate-run", "inspect-report", "diagnostics"):
        register(subparsers.add_parser("analytics-" + suffix))
    from quantedge.research.cli import register as register_experiment

    for action in ("plan", "run", "status", "resume", "results"):
        command = "experiment-" + action
        register_experiment(
            subparsers.add_parser(command, help=f"{action.title()} a synthetic experiment."), action
        )
    from quantedge.research.walk_cli import register as register_walk

    for action in ("plan", "run", "status", "resume", "results"):
        register_walk(
            subparsers.add_parser(
                f"walk-forward-{action}", help=f"{action.title()} synthetic folds."
            ),
            action,
        )
    from quantedge.research.ml_dataset.cli import register as register_ml_dataset

    for action in ("plan", "build", "inspect", "report", "verify"):
        register_ml_dataset(
            subparsers.add_parser(
                f"ml-dataset-{action}", help=f"{action.title()} synthetic ML datasets."
            ),
            action,
        )
    from quantedge.research.ml_training.cli import register as register_ml_training

    for action in ("plan", "run", "inspect", "verify"):
        register_ml_training(
            subparsers.add_parser(
                f"ml-training-{action}", help=f"{action.title()} synthetic training."
            ),
            action,
        )
    from quantedge.research.model_registry.cli import register as register_model

    for action in (
        "register",
        "list",
        "inspect",
        "verify",
        "retire",
        "reject",
        "predict",
        "prediction-inspect",
        "prediction-verify",
    ):
        register_model(
            subparsers.add_parser(f"ml-model-{action}", help=f"{action.title()} research models."),
            action,
        )
    from quantedge.quality.provider_cli import register as register_provider

    for command in (
        "provider-capabilities",
        "provider-pilot-readiness",
        "provider-sample-inspect",
        "provider-sample-compare",
        "provider-sample-reconcile",
        "gdf-sample-inspect",
        "gdf-sample-plan",
        "gdf-sample-compare",
    ):
        register_provider(
            subparsers.add_parser(command, help="Inspect local provider evidence."), command
        )
    return parser


def _load_safe_settings(
    *, config_file: Path | None, env_file: Path | None
) -> tuple[AppSettings | None, int]:
    try:
        return load_settings(config_file=config_file, env_file=env_file), 0
    except UnsafeExecutionModeError as exc:
        print(
            json.dumps(
                {
                    "status": "unhealthy",
                    "error_type": "UnsafeExecutionModeError",
                    "message": str(exc),
                    "broker_connectivity_checked": False,
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        return None, 2
    except ConfigurationError as exc:
        print(
            json.dumps(
                {
                    "status": "unhealthy",
                    "error_type": "ConfigurationError",
                    "message": str(exc),
                    "broker_connectivity_checked": False,
                },
                indent=2,
            ),
            file=sys.stderr,
        )
        return None, 1


def _build_fyers_auth_service(settings: AppSettings, transport: HttpxTransport) -> FyersAuthService:
    return FyersAuthService(
        app_id=settings.fyers_app_id,
        secret_key=settings.fyers_secret_key,
        redirect_uri=settings.fyers_redirect_uri,
        plan=settings.fyers_plan,
        token_store=FileTokenStore(settings.fyers_token_file),
        transport=transport,
        api_base_url=settings.fyers_api_base_url,
        timeout_s=settings.fyers_request_timeout_s,
    )


def _run_version() -> int:
    payload = {
        "name": "quantedge",
        "version": __version__,
        "python_version": platform.python_version(),
        "phase": "phase-8a5b-verified-local-research-dashboard",
    }
    print(json.dumps(payload, indent=2))
    return 0


def _run_health_check(*, config_file: Path | None, env_file: Path | None) -> int:
    settings, err_code = _load_safe_settings(config_file=config_file, env_file=env_file)
    if settings is None:
        return err_code

    logger = configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        execution_mode=settings.execution_mode.value,
        secrets=settings.get_secret_values(),
    )

    checks: dict[str, Any] = {
        "config_valid": True,
        "execution_mode_safe": settings.execution_mode != ExecutionMode.LIVE,
        "data_dir_exists": settings.data_dir.exists(),
        "reports_dir_exists": settings.reports_dir.exists(),
        "broker_connectivity_checked": False,
        "market_data_verified": False,
    }

    logger.info(
        "Completed local health-check without external broker connectivity.",
        extra={"checks": checks},
    )

    output = {
        "status": "ok",
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "version": __version__,
        "python_version": platform.python_version(),
        "settings": settings.safe_summary(),
        "checks": checks,
        "note": (
            "Health-check validates local configuration and execution-mode safety only. "
            "No broker API or market data feed was contacted."
        ),
    }
    print(json.dumps(output, indent=2))
    return 0


def _run_fyers_auth_url(*, config_file: Path | None, env_file: Path | None) -> int:
    settings, err_code = _load_safe_settings(config_file=config_file, env_file=env_file)
    if settings is None:
        return err_code

    secret_values = settings.get_secret_values()
    configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        execution_mode=settings.execution_mode.value,
        secrets=secret_values,
    )
    sanitizer = LogSanitizer(secret_values)

    transport = HttpxTransport()
    try:
        auth = _build_fyers_auth_service(settings, transport)
        session = auth.start_authorization()
    except IngestionError as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    finally:
        transport.close()

    print(
        json.dumps(
            {
                "status": "ok",
                "authorization_url": session.authorization_url,
                "redirect_uri": session.redirect_uri,
                "expires_at_utc": session.expires_at_utc.isoformat(),
                "instructions": (
                    "Open authorization_url in your browser, complete FYERS 2FA login, copy the "
                    "full redirected URL, and run `uv run quantedge fyers-exchange-auth`. "
                    "You will be prompted via hidden input to paste the redirect URL."
                ),
            },
            indent=2,
        )
    )
    return 0


def _extract_redirect_secrets(redirect_url: str) -> tuple[str, ...]:
    """Extract raw URL and sensitive query parameter values for log sanitization."""
    secrets_list: list[str] = [redirect_url]
    parsed = urllib.parse.urlparse(redirect_url)
    params = urllib.parse.parse_qs(parsed.query)
    for key in ("auth_code", "code", "state", "access_token", "client_id"):
        for val in params.get(key, ()):
            stripped = val.strip()
            if stripped:
                secrets_list.append(stripped)
    return tuple(secrets_list)


def _run_fyers_exchange_auth(*, config_file: Path | None, env_file: Path | None) -> int:
    settings, err_code = _load_safe_settings(config_file=config_file, env_file=env_file)
    if settings is None:
        return err_code

    base_secrets = settings.get_secret_values()
    configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        execution_mode=settings.execution_mode.value,
        secrets=base_secrets,
    )

    try:
        raw_redirect = getpass.getpass("Paste full FYERS redirect URL (input hidden): ").strip()
    except (EOFError, KeyboardInterrupt):
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": "InvalidArguments",
                    "message": "Authorization exchange cancelled or no redirect URL provided.",
                }
            ),
            file=sys.stderr,
        )
        return 1

    if not raw_redirect:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": "InvalidArguments",
                    "message": "Redirect URL must not be empty.",
                }
            ),
            file=sys.stderr,
        )
        return 1

    all_secrets = (*base_secrets, *_extract_redirect_secrets(raw_redirect))
    configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        execution_mode=settings.execution_mode.value,
        secrets=all_secrets,
    )
    sanitizer = LogSanitizer(all_secrets)

    transport = HttpxTransport()
    try:
        auth = _build_fyers_auth_service(settings, transport)
        code_secret = auth.extract_auth_code_from_redirect(raw_redirect)
        all_secrets = (*all_secrets, code_secret.get_secret_value())
        configure_logging(
            level=settings.log_level,
            log_format=settings.log_format,
            execution_mode=settings.execution_mode.value,
            secrets=all_secrets,
        )
        sanitizer = LogSanitizer(all_secrets)
        state = auth.exchange_auth_code(code_secret)
    except IngestionError as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    finally:
        transport.close()

    print(
        json.dumps(
            {
                "status": "ok",
                "auth_state": state.model_dump(mode="json"),
                "token_file": str(settings.fyers_token_file),
            },
            indent=2,
        )
    )
    return 0


def _run_fyers_auth_status(*, config_file: Path | None, env_file: Path | None) -> int:
    settings, err_code = _load_safe_settings(config_file=config_file, env_file=env_file)
    if settings is None:
        return err_code

    configure_logging(
        level=settings.log_level,
        log_format=settings.log_format,
        execution_mode=settings.execution_mode.value,
        secrets=settings.get_secret_values(),
    )

    transport = HttpxTransport()
    try:
        auth = _build_fyers_auth_service(settings, transport)
        state = auth.auth_state()
    finally:
        transport.close()

    print(
        json.dumps(
            {
                "status": "ok",
                "auth_state": state.model_dump(mode="json"),
                "token_file": str(settings.fyers_token_file),
            },
            indent=2,
        )
    )
    return 0


def _build_synthetic_registry() -> tuple[InstrumentRegistry, tuple[str, ...]]:
    from datetime import date
    from decimal import Decimal

    reg = InstrumentRegistry(
        [
            Instrument(
                instrument_id="NSE:EQ:SYNTH_A",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="SYNTH_A",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:SYNTH_A-EQ"},
                    ),
                ),
            ),
            Instrument(
                instrument_id="NSE:IDX:SYNTH_IDX",
                instrument_type=InstrumentType.INDEX,
                exchange=Exchange.NSE,
                segment=MarketSegment.INDEX,
                symbol="SYNTH_IDX",
                settlement_type=SettlementType.NONE,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=False,
                        provider_symbols={"fyers": "NSE:SYNTH_IDX-INDEX"},
                    ),
                ),
            ),
        ]
    )
    return reg, ("NSE:EQ:SYNTH_A", "NSE:IDX:SYNTH_IDX")


def _load_cli_registry(
    *,
    registry_file: Path | None,
    use_synthetic: bool,
) -> tuple[InstrumentRegistry, tuple[str, ...]]:
    if use_synthetic:
        return _build_synthetic_registry()
    if registry_file is None:
        raise ConfigurationError(
            "Provide either --registry-file <.json> or --synthetic-fixture for offline planning."
        )
    if registry_file.suffix.lower() != ".json" or not registry_file.is_file():
        raise ConfigurationError("registry-file must point to an existing .json registry file.")
    reg = InstrumentRegistry.from_canonical_json(registry_file.read_text(encoding="utf-8"))
    ids = tuple(inst.instrument_id for inst in reg.list_instruments())
    return reg, ids


def _open_ops_db(settings: AppSettings) -> IngestionOpsDatabase:
    return IngestionOpsDatabase(
        settings.resolved_ingestion_ops_db_path,
        expected_schema_version=settings.ingestion_ops_schema_version,
        wal_mode=settings.warehouse_sqlite_wal_mode,
        busy_timeout_ms=settings.warehouse_sqlite_busy_timeout_ms,
    )


def _run_ingestion_plan(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        reg, default_ids = _load_cli_registry(
            registry_file=args.registry_file,
            use_synthetic=bool(args.synthetic_fixture),
        )
        inst_ids = (
            tuple(x.strip() for x in str(args.instruments).split(",") if x.strip())
            if str(args.instruments).strip()
            else default_ids
        )
        start_utc = datetime.fromisoformat(str(args.start_utc))
        end_utc = datetime.fromisoformat(str(args.end_utc))
        caps = ProviderCapabilities(
            provider_name=str(args.provider).strip().lower(),
            supported_timeframes=frozenset({Timeframe.M1, Timeframe.D1}),
            supported_instrument_types=frozenset({InstrumentType.EQUITY, InstrumentType.INDEX}),
            max_intraday_days_per_request=settings.fyers_intraday_max_days,
            max_daily_days_per_request=settings.fyers_daily_max_days,
            advertised_history=fyers_advertised_history(settings.fyers_plan)
            if str(args.provider).strip().lower() == "fyers"
            else (),
        )
        spec = IngestionPlanSpec(
            dataset_id=str(args.dataset_id),
            dataset_version=str(args.dataset_version),
            provider=str(args.provider),
            instrument_ids=inst_ids,
            timeframe=Timeframe.parse(str(args.timeframe)),
            start_time_utc=start_utc,
            end_time_utc=end_utc,
            max_window_days=args.max_window_days,
            max_attempts_per_job=settings.ingestion_default_max_attempts,
        )
        plan = IngestionPlanner().build_plan(
            spec=spec,
            capabilities=caps,
            registry=reg,
            symbol_resolver=RegistrySymbolResolver(reg, provider_name=spec.provider),
        )
        persisted = False
        if args.persist:
            ops_db = _open_ops_db(settings)
            store = SQLiteJobStore(ops_db)
            store.persist_plan(plan)
            persisted = True
    except (ConfigurationError, IngestionError, DuplicateJobError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1

    print(
        json.dumps(
            {
                "status": "ok",
                "persisted": persisted,
                "plan_id": plan.plan_id,
                "dataset_id": plan.spec.dataset_id,
                "dataset_version": plan.spec.dataset_version,
                "provider": plan.spec.provider,
                "timeframe": plan.spec.timeframe.value,
                "effective_end_time_utc": plan.effective_end_time_utc.isoformat(),
                "resolved_window_days": plan.resolved_window_days,
                "job_count": len(plan.jobs),
                "coverage_verified": plan.coverage_verified,
                "jobs": [
                    {
                        "job_id": j.job_id,
                        "instrument_id": j.instrument_id,
                        "provider_symbol": j.provider_symbol,
                        "start_time_utc": j.start_time_utc.isoformat(),
                        "end_time_utc": j.end_time_utc.isoformat(),
                    }
                    for j in plan.jobs[:25]
                ],
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_ingestion_status(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        ops_db = _open_ops_db(settings)
        store = SQLiteJobStore(ops_db)
        status_filter = JobStatus(str(args.status).upper()) if args.status is not None else None
        limit = max(1, min(int(args.limit), 500))
        plans = (
            [store.get_plan_summary(str(args.plan_id))]
            if args.plan_id is not None
            else store.list_plans()
        )
        jobs = store.list_jobs(plan_id=args.plan_id, status=status_filter)[:limit]
    except (IngestionError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1

    print(
        json.dumps(
            {
                "status": "ok",
                "plans": [p.model_dump(mode="json") for p in plans],
                "jobs_shown": len(jobs),
                "jobs": [
                    {
                        "job_id": j.job_id,
                        "plan_id": j.plan_id,
                        "instrument_id": j.instrument_id,
                        "timeframe": j.timeframe.value,
                        "status": j.status.value,
                        "attempt_count": j.attempt_count,
                        "max_attempts": j.max_attempts,
                        "returned_rows": j.returned_rows,
                        "published_rows": j.published_rows,
                        "bronze_artifact_id": j.bronze_artifact_id,
                        "warehouse_batch_id": j.warehouse_batch_id,
                        "failure_category": (
                            j.failure_category.value if j.failure_category else None
                        ),
                    }
                    for j in jobs
                ],
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_ingestion_quota(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    ops_db = _open_ops_db(settings)
    policy = rate_limit_policy_for_plan(
        settings.fyers_plan,
        rps_override=settings.fyers_rate_limit_rps,
        rpm_override=settings.fyers_rate_limit_rpm,
        rpd_override=settings.fyers_rate_limit_rpd,
    )
    limiter = PersistentSQLiteRateLimiter(
        db=ops_db,
        policy=policy,
        provider=str(args.provider),
    )
    quota = limiter.quota_status()
    print(
        json.dumps(
            {
                "status": "ok",
                "quota": quota.model_dump(mode="json"),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_ingestion_recover(*, config_file: Path | None, env_file: Path | None) -> int:
    settings, err_code = _load_safe_settings(config_file=config_file, env_file=env_file)
    if settings is None:
        return err_code
    ops_db = _open_ops_db(settings)
    store = SQLiteJobStore(ops_db)
    wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
    recovered_jobs = store.recover_abandoned_jobs()
    wh_recovery = wh.recover_interrupted_writes()
    print(
        json.dumps(
            {
                "status": "ok",
                "recovered_abandoned_jobs": [
                    {"job_id": j.job_id, "status": j.status.value} for j in recovered_jobs
                ],
                "warehouse_recovery": wh_recovery.model_dump(mode="json"),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_ingestion_execute_blocked(*, config_file: Path | None, env_file: Path | None) -> int:
    settings, err_code = _load_safe_settings(config_file=config_file, env_file=env_file)
    if settings is None:
        return err_code
    print(
        json.dumps(
            {
                "status": "blocked",
                "error_type": "IngestionGovernanceError",
                "message": (
                    "Real provider historical ingestion is disabled in Phase 1C.2 pending "
                    "governance, calendar, and corporate-action approval."
                ),
                "real_execution_allowed": settings.ingestion_allow_real_provider_execution,
                "network_contacted": False,
            },
            indent=2,
        ),
        file=sys.stderr,
    )
    return 2


def _open_reference_repo(settings: AppSettings) -> ReferenceDataRepository:
    return ReferenceDataRepository(
        settings.resolved_reference_db_path,
        expected_schema_version=settings.reference_db_schema_version,
        wal_mode=settings.warehouse_sqlite_wal_mode,
        busy_timeout_ms=settings.warehouse_sqlite_busy_timeout_ms,
    )


def _run_ref_import_fixture(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        if args.synthetic_fixture and args.fixture_file is None:
            bundle = build_synthetic_reference_fixture_bundle()
        elif args.fixture_file is not None:
            fixture_path = Path(args.fixture_file)
            if not fixture_path.exists():
                raise ValueError(f"Fixture file does not exist: {fixture_path}")
            raw_text = fixture_path.read_text(encoding="utf-8")
            bundle = LocalFixtureBundle.model_validate_json(raw_text)
            if not bundle.is_synthetic:
                raise ReferenceDataError(
                    "CLI fixture import is restricted to synthetic fixtures (`is_synthetic=true`) "
                    "while external source governance remains unapproved."
                )
        else:
            raise ValueError("Provide --synthetic-fixture or --fixture-file <PATH>.")
        repo = _open_reference_repo(settings)
        import_res = repo.import_bundle(bundle)
        snap = repo.create_snapshot()
    except (ReferenceDataError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1

    print(
        json.dumps(
            {
                "status": "ok",
                "import_result": import_res,
                "snapshot_id": snap.snapshot_id,
                "authoritative_research_ready": snap.authoritative_research_ready,
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_ref_sessions(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        repo = _open_reference_repo(settings)
        cal = repo.load_calendar()
        if args.date is not None:
            cov = cal.describe_date(date.fromisoformat(str(args.date)))
            payload: dict[str, Any] = {
                "status": "ok",
                "date_status": cov.model_dump(mode="json"),
                "revisions": [
                    r.model_dump(mode="json") for r in cal.revisions_for(cov.trading_date)
                ],
                "network_contacted": False,
            }
        elif args.start_date is not None and args.end_date is not None:
            start_d = date.fromisoformat(str(args.start_date))
            end_d = date.fromisoformat(str(args.end_date))
            full_ok, missing = cal.has_full_coverage(start_d, end_d)
            payload = {
                "status": "ok",
                "start_date": start_d.isoformat(),
                "end_date": end_d.isoformat(),
                "full_coverage": full_ok,
                "missing_dates": [d.isoformat() for d in missing],
                "network_contacted": False,
            }
        else:
            dates = cal.verified_trading_dates()
            payload = {
                "status": "ok",
                "verified_trading_dates": [d.isoformat() for d in dates],
                "network_contacted": False,
            }
    except (ReferenceDataError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(json.dumps(payload, indent=2))
    return 0


def _run_ref_actions(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        repo = _open_reference_repo(settings)
        ledger = repo.load_corporate_action_ledger()
        act_type = (
            CorporateActionType(str(args.action_type).upper())
            if args.action_type is not None
            else None
        )
        start_ex = date.fromisoformat(str(args.start_ex_date)) if args.start_ex_date else None
        end_ex = date.fromisoformat(str(args.end_ex_date)) if args.end_ex_date else None
        as_of_dt = (
            datetime.fromisoformat(str(args.as_of_utc)).astimezone(UTC) if args.as_of_utc else None
        )
        actions = ledger.query_actions(
            instrument_id=args.instrument_id,
            action_type=act_type,
            start_ex_date=start_ex,
            end_ex_date=end_ex,
            known_as_of_utc=as_of_dt,
        )
    except (ReferenceDataError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "count": len(actions),
                "actions": [a.model_dump(mode="json") for a in actions],
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_ref_constituents(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        repo = _open_reference_repo(settings)
        reg = repo.load_constituent_registry()
        target_d = date.fromisoformat(str(args.date))
        require_cov = not bool(args.allow_incomplete)
        if args.as_of_utc is not None:
            as_of_dt = datetime.fromisoformat(str(args.as_of_utc)).astimezone(UTC)
            members = reg.constituents_known_as_of(
                str(args.index_id),
                effective_date=target_d,
                known_as_of_utc=as_of_dt,
                require_verified_coverage=require_cov,
            )
        else:
            members = reg.constituents_effective_on(
                str(args.index_id),
                target_d,
                require_verified_coverage=require_cov,
            )
    except (ReferenceDataError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "index_id": str(args.index_id),
                "effective_date": target_d.isoformat(),
                "as_of_utc": args.as_of_utc,
                "count": len(members),
                "instrument_ids": list(members),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_ref_coverage(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        repo = _open_reference_repo(settings)
        start_d = date.fromisoformat(str(args.start_date)) if args.start_date else None
        end_d = date.fromisoformat(str(args.end_date)) if args.end_date else None
        cov = repo.describe_coverage(
            index_id=str(args.index_id),
            start_date=start_d,
            end_date=end_d,
        )
        snap = repo.create_snapshot()
    except (ReferenceDataError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "snapshot_id": snap.snapshot_id,
                "coverage": cov,
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_ref_governance(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    repo = _open_reference_repo(settings)
    policies = repo.load_governance_policies()
    checklist = default_source_acquisition_checklist()
    print(
        json.dumps(
            {
                "status": "ok",
                "governance_policies": [p.model_dump(mode="json") for p in policies],
                "acquisition_checklist": [c.model_dump(mode="json") for c in checklist],
                "prioritized_roadmap": prioritized_acquisition_roadmap(),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_quality_expected_coverage(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        reg, default_ids = _load_cli_registry(
            registry_file=args.registry_file,
            use_synthetic=bool(args.synthetic_fixture),
        )
        inst_ids = (
            tuple(x.strip() for x in str(args.instruments).split(",") if x.strip())
            if str(args.instruments).strip()
            else default_ids
        )
        repo = _open_reference_repo(settings)
        cal = repo.load_calendar()
        snap = repo.create_snapshot()
        as_of_dt = (
            datetime.fromisoformat(str(args.as_of_utc)).astimezone(UTC) if args.as_of_utc else None
        )
        expected = compute_universe_expected_coverage(
            registry=reg,
            instrument_ids=inst_ids,
            calendar=cal,
            timeframe=Timeframe.parse(str(args.timeframe)),
            start_date=date.fromisoformat(str(args.start_date)),
            end_date=date.fromisoformat(str(args.end_date)),
            as_of_utc=as_of_dt,
            reference_snapshot_id=snap.snapshot_id,
        )
    except (ConfigurationError, ReferenceDataError, QualityError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "reference_snapshot_id": snap.snapshot_id,
                "instruments": {
                    k: v.model_dump(mode="json", exclude={"expectations"})
                    for k, v in expected.items()
                },
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_quality_reconcile(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        reg, default_ids = _load_cli_registry(
            registry_file=args.registry_file,
            use_synthetic=bool(args.synthetic_fixture),
        )
        inst_ids = (
            tuple(x.strip() for x in str(args.instruments).split(",") if x.strip())
            if str(args.instruments).strip()
            else default_ids
        )
        repo = _open_reference_repo(settings)
        cal = repo.load_calendar()
        ref_snap = repo.create_snapshot()
        gov = repo.load_governance_policies()
        wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
        ops_db = _open_ops_db(settings)
        job_store = SQLiteJobStore(ops_db)
        as_of_dt = (
            datetime.fromisoformat(str(args.as_of_utc)).astimezone(UTC) if args.as_of_utc else None
        )
        report = reconcile_dataset_coverage(
            warehouse=wh,
            registry=reg,
            calendar=cal,
            dataset_id=str(args.dataset_id),
            dataset_version=str(args.dataset_version),
            instrument_ids=inst_ids,
            timeframe=Timeframe.parse(str(args.timeframe)),
            start_date=date.fromisoformat(str(args.start_date)),
            end_date=date.fromisoformat(str(args.end_date)),
            as_of_utc=as_of_dt,
            job_store=job_store,
            reference_snapshot=ref_snap,
            governance_policies=gov,
            integrity_mode=IntegrityCheckMode(str(args.integrity_mode)),
            contains_synthetic_data=ref_snap.contains_synthetic_fixtures,
        )
        rev_entry = None
        if args.persist:
            store = QualityReportStore(settings.resolved_warehouse_root)
            rev_entry = store.save_report(report)
    except (
        ConfigurationError,
        QualityError,
        ReferenceDataError,
        StorageError,
        ValueError,
    ) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "report_id": report.report_id,
                "persisted_revision": rev_entry.model_dump(mode="json") if rev_entry else None,
                "dataset_metrics": report.dataset_metrics.model_dump(mode="json"),
                "readiness": [
                    {"purpose": r.purpose.value, "is_ready": r.is_ready}
                    for r in report.readiness_assessments
                ],
                "missing_diagnostics_count": len(report.missing_diagnostics),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_quality_load_helper(
    args: argparse.Namespace,
) -> tuple[Any | None, int, LogSanitizer | None]:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return None, err_code, None
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        store = QualityReportStore(settings.resolved_warehouse_root)
        if getattr(args, "list", False):
            revs = store.list_revisions(
                dataset_id=str(args.dataset_id),
                dataset_version=str(args.dataset_version),
            )
            return ("revisions", revs), 0, sanitizer
        report, rev_entry = store.load_report(
            dataset_id=str(args.dataset_id),
            dataset_version=str(args.dataset_version),
            revision=args.revision,
        )
        return ("report", (report, rev_entry)), 0, sanitizer
    except (QualityError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return None, 1, sanitizer


def _run_quality_missing(args: argparse.Namespace) -> int:
    res, code, _ = _run_quality_load_helper(args)
    if res is None:
        return code
    _, (report, rev_entry) = res
    limit = max(1, min(int(args.limit), 500))
    items = report.missing_diagnostics[:limit]
    print(
        json.dumps(
            {
                "status": "ok",
                "report_id": report.report_id,
                "revision": rev_entry.revision,
                "total_missing_diagnostics": len(report.missing_diagnostics),
                "shown": len(items),
                "missing_diagnostics": [d.model_dump(mode="json") for d in items],
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_quality_report(args: argparse.Namespace) -> int:
    res, code, _ = _run_quality_load_helper(args)
    if res is None:
        return code
    kind, payload = res
    if kind == "revisions":
        print(
            json.dumps(
                {
                    "status": "ok",
                    "revisions": [r.model_dump(mode="json") for r in payload],
                    "network_contacted": False,
                },
                indent=2,
            )
        )
        return 0
    report, rev_entry = payload
    print(
        json.dumps(
            {
                "status": "ok",
                "revision_entry": rev_entry.model_dump(mode="json"),
                "report": report.model_dump(mode="json"),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_quality_readiness(args: argparse.Namespace) -> int:
    res, code, _ = _run_quality_load_helper(args)
    if res is None:
        return code
    _, (report, rev_entry) = res
    print(
        json.dumps(
            {
                "status": "ok",
                "report_id": report.report_id,
                "revision": rev_entry.revision,
                "dataset_id": report.dataset_id,
                "dataset_version": report.dataset_version,
                "reference_snapshot_id": report.reference_snapshot_id,
                "assessments": [a.model_dump(mode="json") for a in report.readiness_assessments],
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _compaction_policy_from_args(args: argparse.Namespace) -> CompactionPolicyConfig:
    return CompactionPolicyConfig(
        target_file_size_bytes=int(args.target_file_size_mb) * 1024 * 1024,
        min_eligible_file_count=int(args.min_files),
        max_input_batch_bytes=int(args.max_batch_mb) * 1024 * 1024,
        max_memory_budget_bytes=int(args.max_memory_mb) * 1024 * 1024,
        dry_run=bool(getattr(args, "dry_run", False)),
    )


def _run_compact_plan(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
        policy = _compaction_policy_from_args(args).model_copy(update={"dry_run": True})
        plan = plan_dataset_compaction(
            wh,
            dataset_id=str(args.dataset_id),
            source_version=str(args.source_version),
            destination_version=str(args.destination_version),
            policy=policy,
        )
    except (ConfigurationError, StorageError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "plan": plan.model_dump(mode="json"),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_compact_run(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
        policy = _compaction_policy_from_args(args)
        result = compact_sealed_dataset(
            wh,
            dataset_id=str(args.dataset_id),
            source_version=str(args.source_version),
            destination_version=str(args.destination_version),
            policy=policy,
        )
    except (ConfigurationError, StorageError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "result": result.model_dump(mode="json"),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_compact_status(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
        snap = wh.catalog.get_dataset_snapshot(str(args.dataset_id), str(args.dataset_version))
        if snap is None:
            raise StorageError(
                f"Dataset {args.dataset_id!r} version {args.dataset_version!r} not found."
            )
        gov = wh.catalog.get_dataset_governance(str(args.dataset_id), str(args.dataset_version))
        manifests = wh.catalog.list_manifests(
            dataset_id=str(args.dataset_id),
            dataset_version=str(args.dataset_version),
            publication_states=(PublicationState.COMMITTED,),
        )
    except (ConfigurationError, StorageError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "snapshot": snap.model_dump(mode="json"),
                "governance": gov.model_dump(mode="json") if gov else None,
                "committed_file_count": len(manifests),
                "total_bytes_on_disk": sum(m.file_size_bytes for m in manifests),
                "total_rows": sum(m.row_count for m in manifests),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_compact_verify(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
        report = verify_logical_equivalence(
            wh,
            dataset_id=str(args.dataset_id),
            source_version=str(args.source_version),
            target_version=str(args.target_version),
            memory_budget_bytes=int(args.max_memory_mb) * 1024 * 1024,
        )
    except (ConfigurationError, StorageError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "equivalence": report.model_dump(mode="json"),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0 if report.equivalent else 2


def _run_pilot_plan(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        spec = load_pilot_spec(args.pilot_config)
        reg = spec.build_instrument_registry()
        caps = ProviderCapabilities(
            provider_name=spec.provider,
            supported_timeframes=frozenset({Timeframe.M1, Timeframe.D1}),
            supported_instrument_types=frozenset({InstrumentType.EQUITY, InstrumentType.INDEX}),
            max_intraday_days_per_request=settings.fyers_intraday_max_days,
            max_daily_days_per_request=settings.fyers_daily_max_days,
            advertised_history=fyers_advertised_history(settings.fyers_plan),
        )
        start_d: date | None
        end_d: date | None
        if args.synthetic_calendar:
            cal, start_d, end_d = build_synthetic_pilot_calendar(
                start_date=date(2025, 10, 1),
                trading_sessions_target=spec.trading_sessions_target,
            )
            ref_id = "synthetic-preview"
            is_mocked = True
            auth_st = AuthenticationState(
                provider="fyers",
                status=AuthStatus.AUTHENTICATED,
                redirect_uri_configured=True,
                token_file_configured=True,
                detail="Synthetic preview auth state",
            )
        else:
            repo = _open_reference_repo(settings)
            cal = repo.load_calendar()
            ref_id = repo.create_snapshot().snapshot_id
            start_d = spec.start_date_ist
            end_d = spec.end_date_ist
            is_mocked = False
            token_rec = FileTokenStore(settings.fyers_token_file).load()
            now_dt = datetime.now(UTC)
            eff_st = (
                AuthStatus.UNAUTHENTICATED
                if token_rec is None
                else (
                    AuthStatus.EXPIRED
                    if token_rec.expires_at_utc <= now_dt
                    else AuthStatus.AUTHENTICATED
                )
            )
            auth_st = AuthenticationState(
                provider="fyers",
                status=eff_st,
                redirect_uri_configured=bool(settings.fyers_redirect_uri),
                token_file_configured=settings.fyers_token_file.is_file(),
            )

        preflight = evaluate_pilot_preflight(
            spec,
            settings=settings,
            calendar=cal,
            registry=reg,
            capabilities=caps,
            auth_state=auth_st,
            reference_snapshot_id=ref_id,
            start_date_ist=start_d,
            end_date_ist=end_d,
            is_mocked_rehearsal=is_mocked,
        )
    except (ConfigurationError, IngestionError, ReferenceDataError, OSError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "pilot_spec": spec.model_dump(mode="json"),
                "preflight": {
                    **preflight.model_dump(mode="json", exclude={"planned_plans"}),
                    "plan_ids": [p.plan_id for p in preflight.planned_plans],
                },
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_pilot_rehearse(args: argparse.Namespace) -> int:
    try:
        res = rehearse_controlled_pilot(
            args.workspace_dir,
            pilot_config_path=args.pilot_config,
        )
    except (
        ConfigurationError,
        IngestionError,
        QualityError,
        ReferenceDataError,
        StorageError,
        OSError,
        ValueError,
    ) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "pilot_name": res.pilot_name,
                "is_mocked_rehearsal": res.is_mocked_rehearsal,
                "real_preflight_blocked": res.real_preflight_blocked,
                "real_preflight_blocking_reasons": list(res.real_preflight_blocking_reasons),
                "planned_jobs_total": res.planned_jobs_total,
                "http_attempts_used": res.http_attempts_used,
                "quarantined_rows_total": res.quarantined_rows_total,
                "returned_rows_total": res.returned_rows_total,
                "quarantine_rate_pct": round(res.quarantine_rate_pct, 4),
                "abort_triggered": res.abort_triggered,
                "raw_version": res.raw_snapshot.dataset_version,
                "compacted_version": res.compacted_snapshot.dataset_version,
                "compacted_parent_version": res.compacted_snapshot.parent_version,
                "logical_equivalent": (
                    res.compaction_result.equivalence_report.equivalent
                    if res.compaction_result.equivalence_report
                    else False
                ),
                "raw_m1_report_id": res.raw_m1_report.report_id,
                "compacted_m1_report_id": res.compacted_m1_report.report_id,
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_pilot_governance_checklist() -> int:
    checklist = fyers_approval_mapping_checklist()
    storage_gov, source_gov = map_fyers_checklist_to_governance(checklist)
    print(
        json.dumps(
            {
                "status": "ok",
                "checklist": [item.model_dump(mode="json") for item in checklist],
                "default_storage_governance": storage_gov.model_dump(mode="json"),
                "default_source_governance": {
                    "source_id": source_gov.source_id,
                    "verification_status": source_gov.verification_status.value,
                    "historical_retrieval_approved": source_gov.historical_retrieval_approved,
                    "local_storage_approved": source_gov.local_storage_approved,
                    "derived_research_approved": source_gov.derived_research_approved,
                },
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _parse_bt_config(args: argparse.Namespace, *, allow_synthetic_flag: bool) -> BacktestConfig:
    from quantedge.backtesting import BacktestSimulationPolicy, SessionFilterPolicy

    insts = tuple(x.strip() for x in str(args.instruments).split(",") if x.strip())
    tfs = tuple(Timeframe.parse(x.strip()) for x in str(args.timeframes).split(",") if x.strip())
    unver_cal = bool(getattr(args, "allow_unverified_calendar", False))
    policy = BacktestSimulationPolicy(
        session_filter_policy=(
            SessionFilterPolicy.ALLOW_UNVERIFIED_CALENDAR
            if unver_cal
            else SessionFilterPolicy.VERIFIED_REGULAR_ONLY
        ),
        require_verified_calendar=not unver_cal,
    )
    return BacktestConfig(
        strategy_id=str(getattr(args, "strategy_id", "test_bar_count_probe_v1")),
        dataset_id=str(args.dataset_id),
        dataset_version=str(args.dataset_version),
        instrument_ids=insts,
        timeframes=tfs,
        start_time_utc=datetime.fromisoformat(str(args.start_utc)),
        end_time_utc=datetime.fromisoformat(str(args.end_utc)),
        run_mode=ResearchRunMode(
            getattr(args, "run_mode", ResearchRunMode.SYNTHETIC_EXPLORATORY.value)
        ),
        allow_synthetic_data=allow_synthetic_flag,
        warmup_bars=int(args.warmup_bars),
        simulation_policy=policy,
    )


def _run_backtest_validate_config(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        cfg = _parse_bt_config(args, allow_synthetic_flag=bool(args.allow_synthetic))
        snap_ref_data = None
        if args.check_warehouse:
            wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
            repo = _open_reference_repo(settings)
            cal = repo.load_calendar()
            snap_ref, _, matched_files = validate_replay_dataset_and_files(
                wh, cfg, calendar=cal if cfg.simulation_policy.require_verified_calendar else None
            )
            snap_ref_data = {
                "snapshot": snap_ref.model_dump(mode="json"),
                "matched_file_count": len(matched_files),
            }
    except (ConfigurationError, BacktestError, ReferenceDataError, StorageError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "config_valid": True,
                "validation_scope": "signal_only",
                "config_digest": cfg.config_digest(),
                "config": cfg.model_dump(mode="json"),
                "warehouse_check": snap_ref_data,
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_backtest_replay_synthetic(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        cfg = _parse_bt_config(args, allow_synthetic_flag=True)
        wh = HistoricalWarehouse(WarehouseConfig.from_app_settings(settings))
        reg: InstrumentRegistry | None = None
        if args.registry_file is not None or args.synthetic_fixture:
            reg, _ = _load_cli_registry(
                registry_file=args.registry_file,
                use_synthetic=bool(args.synthetic_fixture),
            )
        cal = None
        if not args.allow_unverified_calendar:
            repo = _open_reference_repo(settings)
            cal = repo.load_calendar()
        target_inst = (
            str(args.target_instrument).strip()
            if args.target_instrument is not None
            else cfg.instrument_ids[0]
        )
        strat = BarCountProbeStrategy(
            strategy_id=cfg.strategy_id,
            target_instrument_id=target_inst,
            timeframe=cfg.timeframes[0],
            emit_every_n_bars=int(args.emit_every),
            record_observations=False,
        )
        res = run_backtest_replay(
            warehouse=wh,
            config=cfg,
            strategy=strat,
            registry=reg,
            calendar=cal,
            persist_run=bool(args.persist),
        )
    except (
        ConfigurationError,
        BacktestError,
        ReferenceDataError,
        StorageError,
        StrategyError,
        ValueError,
    ) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "run_id": res.identity.run_id,
                "result_fingerprint_sha256": res.identity.result_fingerprint_sha256,
                "persisted": bool(args.persist),
                "run_mode": res.config.run_mode.value,
                "execution_scope": res.execution_scope,
                "diagnostics": res.diagnostics.model_dump(mode="json"),
                "signals_emitted": len(res.signals),
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_backtest_inspect_run(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        store = BacktestRunStore(settings.resolved_warehouse_root)
        if args.list:
            payload: dict[str, Any] = {
                "status": "ok",
                "run_ids": list(store.list_run_ids()),
                "network_contacted": False,
            }
        elif args.run_id:
            res = store.load_run(str(args.run_id))
            payload = {
                "status": "ok",
                "identity": res.identity.model_dump(mode="json"),
                "run_mode": res.config.run_mode.value,
                "execution_scope": res.execution_scope,
                "manifest": res.manifest.model_dump(mode="json"),
                "replay_state": res.replay_state.model_dump(mode="json"),
                "network_contacted": False,
            }
        else:
            raise BacktestError("Specify either --run-id <id> or --list.")
    except (ConfigurationError, BacktestError, StorageError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(json.dumps(payload, indent=2))
    return 0


def _run_backtest_diagnostics(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        store = BacktestRunStore(settings.resolved_warehouse_root)
        res = store.load_run(str(args.run_id))
    except (ConfigurationError, BacktestError, StorageError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "run_id": res.identity.run_id,
                "result_fingerprint_sha256": res.identity.result_fingerprint_sha256,
                "execution_scope": res.execution_scope,
                "clock": res.replay_state.clock.model_dump(mode="json"),
                "diagnostics": res.diagnostics.model_dump(mode="json"),
                "sample_signals": [s.model_dump(mode="json") for s in res.signals[:10]],
                "network_contacted": False,
            },
            indent=2,
        )
    )
    return 0


def _run_backtest_simulate_orders(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        bps = Decimal(str(args.slippage_bps))
        max_part = Decimal(str(args.max_participation))
        policy = SimulationExecutionPolicy(
            ambiguity_policy=AmbiguousIntrabarPolicy(str(args.ambiguity_policy)),
            liquidity_policy=LiquidityPolicy(max_volume_participation=max_part),
            slippage_model=FixedBpsSlippageModel(bps=bps),
        )
        trading_day = date(2025, 1, 2)
        inst = Instrument(
            instrument_id="NSE_EQ_RELIANCE",
            instrument_type=InstrumentType.EQUITY,
            exchange=Exchange.NSE,
            segment=MarketSegment.CM,
            symbol="RELIANCE",
            listing_date=date(2000, 1, 1),
            specifications=(
                InstrumentSpecification(
                    spec_effective_from=date(2000, 1, 1),
                    lot_size=1,
                    tick_size=Decimal("0.05"),
                    is_tradable=True,
                ),
            ),
        )
        reg = InstrumentRegistry.from_instruments([inst])
        cal = ExchangeCalendar.from_entries(
            [
                TradingDayEntry(
                    trading_date=trading_day,
                    is_trading_day=True,
                    session=SessionSchedule(session_type=SessionType.REGULAR),
                    availability_source="OBSERVED",
                    availability_time_utc=datetime(2025, 1, 2, 3, 45, tzinfo=UTC),
                )
            ]
        )
        sim = OhlcExecutionSimulator(policy=policy)
        # Signal observed at 09:16:00.250 IST (03:46:00.250 UTC); 09:16 bar opens at 03:46:00.000
        # so causal simulation must wait until 09:17 IST (03:47:00 UTC).
        intent = OrderIntent(
            intent_id="intent_cli_demo_001",
            idempotency_key="idem_cli_demo_001",
            signal_id="sig_cli_demo_001",
            strategy_id="phase2b_synthetic_cli",
            execution_mode=ExecutionMode.BACKTEST,
            event_time_utc=datetime(2025, 1, 2, 3, 46, 0, tzinfo=UTC),
            processing_time_utc=datetime(2025, 1, 2, 3, 46, 0, 250000, tzinfo=UTC),
            earliest_executable_time_utc=datetime(2025, 1, 2, 3, 46, 0, 250000, tzinfo=UTC),
            legs=(
                OrderIntentLeg(
                    instrument_id="NSE_EQ_RELIANCE",
                    side=OrderSide.BUY,
                    quantity=100,
                    order_type=OrderType.MARKET,
                    time_in_force=TimeInForce.DAY,
                ),
            ),
            estimated_notional=Decimal("100000"),
            estimated_margin_required=Decimal("0"),
        )
        sim.submit_intent(intent, registry=reg)
        bar1 = CandleObservation(
            instrument_id="NSE_EQ_RELIANCE",
            timeframe=Timeframe.M1,
            bar_open_time_utc=datetime(2025, 1, 2, 3, 46, 0, tzinfo=UTC),
            bar_close_time_utc=datetime(2025, 1, 2, 3, 47, 0, tzinfo=UTC),
            event_time_utc=datetime(2025, 1, 2, 3, 47, 0, tzinfo=UTC),
            availability_time_utc=datetime(2025, 1, 2, 3, 47, 0, tzinfo=UTC),
            availability_source=AvailabilitySource.OBSERVED,
            effective_availability_time_utc=datetime(2025, 1, 2, 3, 47, 0, tzinfo=UTC),
            source="synthetic_cli",
            adjustment_status=AdjustmentStatus.RAW,
            open_scaled=decimal_to_scaled_int64(Decimal("1250.00")),
            high_scaled=decimal_to_scaled_int64(Decimal("1252.00")),
            low_scaled=decimal_to_scaled_int64(Decimal("1249.50")),
            close_scaled=decimal_to_scaled_int64(Decimal("1251.00")),
            volume=500,
            is_complete=True,
            quality_flags=(),
            sequence_number=1,
        )
        bar2 = CandleObservation(
            instrument_id="NSE_EQ_RELIANCE",
            timeframe=Timeframe.M1,
            bar_open_time_utc=datetime(2025, 1, 2, 3, 47, 0, tzinfo=UTC),
            bar_close_time_utc=datetime(2025, 1, 2, 3, 48, 0, tzinfo=UTC),
            event_time_utc=datetime(2025, 1, 2, 3, 48, 0, tzinfo=UTC),
            availability_time_utc=datetime(2025, 1, 2, 3, 48, 0, tzinfo=UTC),
            availability_source=AvailabilitySource.OBSERVED,
            effective_availability_time_utc=datetime(2025, 1, 2, 3, 48, 0, tzinfo=UTC),
            source="synthetic_cli",
            adjustment_status=AdjustmentStatus.RAW,
            open_scaled=decimal_to_scaled_int64(Decimal("1251.00")),
            high_scaled=decimal_to_scaled_int64(Decimal("1253.00")),
            low_scaled=decimal_to_scaled_int64(Decimal("1250.50")),
            close_scaled=decimal_to_scaled_int64(Decimal("1252.00")),
            volume=1500,
            is_complete=True,
            quality_flags=(),
            sequence_number=2,
        )
        for bar in (bar1, bar2):
            batch = ObservationBatch(
                decision_time_utc=bar.effective_availability_time_utc,
                earliest_executable_time_utc=bar.effective_availability_time_utc,
                is_warmup=False,
                observations=(bar,),
            )
            sim.process_observation_batch(batch, calendar=cal, registry=reg)
        report = sim.build_report()
    except (ConfigurationError, BacktestError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(
        json.dumps(
            {
                "status": "ok",
                "synthetic_only": True,
                "network_contacted": False,
                "execution_report": report.model_dump(mode="json"),
            },
            indent=2,
        )
    )
    return 0


def _run_synthetic_portfolio_scenario(
    *,
    initial_capital: Decimal,
    product_type: ProductType,
    sizing_method: SizingMethod,
    slippage_bps: Decimal,
) -> tuple[PortfolioAccountant, Any, Any]:
    """Execute deterministic synthetic 3-bar buy/mark/partial-sell portfolio scenario."""
    trading_day = date(2025, 1, 2)
    t_open = datetime(2025, 1, 2, 3, 45, 0, tzinfo=UTC)
    inst = Instrument(
        instrument_id="NSE_EQ_RELIANCE",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="RELIANCE",
        listing_date=date(2000, 1, 1),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2000, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
            ),
        ),
    )
    reg = InstrumentRegistry.from_instruments([inst])
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=trading_day,
                is_trading_day=True,
                session=SessionSchedule(session_type=SessionType.REGULAR),
                availability_source="OBSERVED",
                availability_time_utc=t_open,
            )
        ]
    )
    sched = build_synthetic_nse_equity_fee_schedule()
    cost_engine = TransactionCostEngine(registry=FeeScheduleRegistry((sched,)))
    holding = (
        HoldingIntent.INTRADAY_SQUARE_OFF
        if product_type == ProductType.INTRADAY
        else HoldingIntent.POSITIONAL_DELIVERY
    )
    eod_pol = (
        IntradayEodPolicy.CONVERT_TO_DELIVERY_AND_RECONCILE
        if product_type == ProductType.INTRADAY
        else IntradayEodPolicy.REJECT_OVERNIGHT_CARRY
    )
    acct_pol = AccountingPolicy(
        initial_capital=initial_capital,
        default_product_type=product_type,
        holding_intent=holding,
        intraday_eod_policy=eod_pol,
    )
    size_pol = PositionSizingPolicy(method=sizing_method, fixed_quantity=50)
    accountant = PortfolioAccountant(
        policy=acct_pol,
        cost_engine=cost_engine,
        sizing_policy=size_pol,
        opened_at_utc=t_open,
    )
    sim = OhlcExecutionSimulator(
        policy=SimulationExecutionPolicy(
            slippage_model=FixedBpsSlippageModel(bps=slippage_bps),
            liquidity_policy=LiquidityPolicy(max_volume_participation=Decimal("0.20")),
        ),
        accountant=accountant,
    )

    t1 = datetime(2025, 1, 2, 3, 46, 0, tzinfo=UTC)
    buy_intent = accountant.propose_order_intent(
        intent_id="int_port_cli_buy",
        signal_id="sig_port_cli_buy",
        strategy_id="cli_portfolio_demo",
        instrument_id="NSE_EQ_RELIANCE",
        side=OrderSide.BUY,
        reference_price=Decimal("1250.00"),
        event_time_utc=t1,
        processing_time_utc=t1,
        earliest_executable_time_utc=t1,
        registry=reg,
    )
    if buy_intent is not None:
        sim.submit_intent(
            buy_intent,
            registry=reg,
            reference_prices={"NSE_EQ_RELIANCE": Decimal("1250.00")},
        )
    bar1 = CandleObservation(
        instrument_id="NSE_EQ_RELIANCE",
        timeframe=Timeframe.M1,
        bar_open_time_utc=datetime(2025, 1, 2, 3, 47, 0, tzinfo=UTC),
        bar_close_time_utc=datetime(2025, 1, 2, 3, 48, 0, tzinfo=UTC),
        event_time_utc=datetime(2025, 1, 2, 3, 48, 0, tzinfo=UTC),
        availability_time_utc=datetime(2025, 1, 2, 3, 48, 0, tzinfo=UTC),
        availability_source=AvailabilitySource.OBSERVED,
        effective_availability_time_utc=datetime(2025, 1, 2, 3, 48, 0, tzinfo=UTC),
        source="synthetic_cli",
        adjustment_status=AdjustmentStatus.RAW,
        open_scaled=decimal_to_scaled_int64(Decimal("1250.00")),
        high_scaled=decimal_to_scaled_int64(Decimal("1255.00")),
        low_scaled=decimal_to_scaled_int64(Decimal("1249.00")),
        close_scaled=decimal_to_scaled_int64(Decimal("1254.00")),
        volume=10_000,
        is_complete=True,
        quality_flags=(),
        sequence_number=1,
    )
    sim.process_observation_batch(
        ObservationBatch(
            bar1.effective_availability_time_utc,
            bar1.effective_availability_time_utc,
            False,
            (bar1,),
        ),
        calendar=cal,
        registry=reg,
    )
    accountant.update_market_quotes(
        [
            MarketValuationQuote(
                instrument_id="NSE_EQ_RELIANCE",
                price=bar1.close_decimal(),
                observed_at_utc=bar1.effective_availability_time_utc,
            )
        ]
    )
    accountant.value_portfolio(as_of_utc=bar1.effective_availability_time_utc)

    held = accountant.position_for("NSE_EQ_RELIANCE")
    if held >= 2:
        t2 = bar1.effective_availability_time_utc
        sell_intent = OrderIntent(
            intent_id="int_port_cli_sell",
            idempotency_key="idem_port_cli_sell",
            signal_id="sig_port_cli_sell",
            strategy_id="cli_portfolio_demo",
            execution_mode=ExecutionMode.BACKTEST,
            event_time_utc=t2,
            processing_time_utc=t2,
            earliest_executable_time_utc=t2,
            product_type=product_type,
            legs=(
                OrderIntentLeg(
                    instrument_id="NSE_EQ_RELIANCE",
                    side=OrderSide.SELL,
                    quantity=held // 2,
                    order_type=OrderType.MARKET,
                    time_in_force=TimeInForce.DAY,
                ),
            ),
            estimated_notional=round_decimal(Decimal(held // 2) * Decimal("1254.00")),
            estimated_margin_required=Decimal("0.00"),
        )
        sim.submit_intent(sell_intent, registry=reg)

    bar2 = CandleObservation(
        instrument_id="NSE_EQ_RELIANCE",
        timeframe=Timeframe.M1,
        bar_open_time_utc=datetime(2025, 1, 2, 3, 49, 0, tzinfo=UTC),
        bar_close_time_utc=datetime(2025, 1, 2, 3, 50, 0, tzinfo=UTC),
        event_time_utc=datetime(2025, 1, 2, 3, 50, 0, tzinfo=UTC),
        availability_time_utc=datetime(2025, 1, 2, 3, 50, 0, tzinfo=UTC),
        availability_source=AvailabilitySource.OBSERVED,
        effective_availability_time_utc=datetime(2025, 1, 2, 3, 50, 0, tzinfo=UTC),
        source="synthetic_cli",
        adjustment_status=AdjustmentStatus.RAW,
        open_scaled=decimal_to_scaled_int64(Decimal("1260.00")),
        high_scaled=decimal_to_scaled_int64(Decimal("1262.00")),
        low_scaled=decimal_to_scaled_int64(Decimal("1258.00")),
        close_scaled=decimal_to_scaled_int64(Decimal("1261.00")),
        volume=10_000,
        is_complete=True,
        quality_flags=(),
        sequence_number=2,
    )
    sim.process_observation_batch(
        ObservationBatch(
            bar2.effective_availability_time_utc,
            bar2.effective_availability_time_utc,
            False,
            (bar2,),
        ),
        calendar=cal,
        registry=reg,
        is_session_close=True,
    )
    accountant.update_market_quotes(
        [
            MarketValuationQuote(
                instrument_id="NSE_EQ_RELIANCE",
                price=bar2.close_decimal(),
                observed_at_utc=bar2.effective_availability_time_utc,
            )
        ]
    )
    acct_rep = accountant.build_report(final_as_of_utc=bar2.effective_availability_time_utc)
    exec_rep = sim.build_report()
    return accountant, acct_rep, exec_rep


def round_decimal(val: Decimal) -> Decimal:
    return val.quantize(Decimal("0.01"))


def _run_portfolio_cli_command(args: argparse.Namespace) -> int:
    settings, err_code = _load_safe_settings(config_file=args.config, env_file=args.env_file)
    if settings is None:
        return err_code
    sanitizer = LogSanitizer(settings.get_secret_values())
    try:
        cmd = str(args.command)
        run_id = getattr(args, "run_id", None)
        if run_id is not None:
            store = BacktestRunStore(settings.resolved_warehouse_root)
            loaded = store.load_run(str(run_id))
            if loaded.accounting_report is None:
                raise PortfolioError(f"Stored run {run_id!r} has no Phase 2C accounting_report.")
            acct_rep = loaded.accounting_report
            payload: dict[str, Any] = {"status": "ok", "source_run_id": run_id}
            if cmd == "portfolio-cash-ledger":
                payload["cash_summary"] = {
                    "initial_capital": str(acct_rep.initial_capital),
                    "final_cash_balance": str(acct_rep.final_cash_balance),
                    "final_reserved_cash": str(acct_rep.final_reserved_cash),
                    "final_unsettled_cash": str(acct_rep.final_unsettled_cash),
                    "final_available_cash": str(acct_rep.final_available_cash),
                    "cash_ledger_entries_count": acct_rep.cash_ledger_entries_count,
                    "cash_ledger_sha256": acct_rep.cash_ledger_sha256,
                }
            elif cmd == "portfolio-positions":
                payload["positions"] = [p.model_dump(mode="json") for p in acct_rep.final_positions]
            elif cmd == "portfolio-costs":
                payload["costs_summary"] = {
                    "cumulative_brokerage": str(acct_rep.cumulative_brokerage),
                    "cumulative_stt": str(acct_rep.cumulative_stt),
                    "cumulative_exchange_charges": str(acct_rep.cumulative_exchange_charges),
                    "cumulative_sebi_charges": str(acct_rep.cumulative_sebi_charges),
                    "cumulative_gst": str(acct_rep.cumulative_gst),
                    "cumulative_stamp_duty": str(acct_rep.cumulative_stamp_duty),
                    "cumulative_dp_charges": str(acct_rep.cumulative_dp_charges),
                    "cumulative_additional_charges": str(acct_rep.cumulative_additional_charges),
                    "cumulative_transaction_costs": str(acct_rep.cumulative_transaction_costs),
                    "cumulative_slippage_attribution": str(
                        acct_rep.cumulative_slippage_attribution
                    ),
                    "costs_sha256": acct_rep.costs_sha256,
                }
            elif cmd == "portfolio-equity":
                payload["final_equity_snapshot"] = acct_rep.final_equity_snapshot.model_dump(
                    mode="json"
                )
                payload["equity_history_sha256"] = acct_rep.equity_history_sha256
                payload["equity_history_total_count"] = acct_rep.equity_history_total_count
                payload["equity_preview_retained_count"] = acct_rep.equity_preview_retained_count
                payload["equity_preview_truncated"] = acct_rep.equity_preview_truncated
                payload["equity_history_complete_persisted"] = (
                    acct_rep.equity_history_complete_persisted
                )
                payload["equity_history_ref"] = (
                    acct_rep.equity_history_ref.model_dump(mode="json")
                    if acct_rep.equity_history_ref is not None
                    else None
                )
            else:
                payload["reconciliation"] = {
                    "reconciliation_checks_passed": (
                        acct_rep.diagnostics.reconciliation_checks_passed
                    ),
                    "diagnostics": acct_rep.diagnostics.model_dump(mode="json"),
                    "accounting_fingerprint_sha256": loaded.accounting_fingerprint_sha256,
                }
            payload["network_contacted"] = False
            print(json.dumps(payload, indent=2))
            return 0

        cap = Decimal(str(getattr(args, "initial_capital", "500000.00")))
        prod = ProductType(str(getattr(args, "product", ProductType.DELIVERY.value)))
        sz_method = SizingMethod(
            str(getattr(args, "sizing_method", SizingMethod.FIXED_NOTIONAL.value))
        )
        slip_bps = Decimal(str(getattr(args, "slippage_bps", "5")))
        acct, acct_rep, exec_rep = _run_synthetic_portfolio_scenario(
            initial_capital=cap,
            product_type=prod,
            sizing_method=sz_method,
            slippage_bps=slip_bps,
        )
        try:
            out: dict[str, Any] = {
                "status": "ok",
                "synthetic_only": True,
                "network_contacted": False,
            }
            if cmd == "portfolio-simulate":
                out["execution_report"] = exec_rep.model_dump(mode="json")
                out["accounting_report"] = acct_rep.model_dump(mode="json")
            elif cmd == "portfolio-cash-ledger":
                out["cash_ledger_entries"] = [
                    e.model_dump(mode="json") for e in acct.cash_ledger.entries
                ]
            elif cmd == "portfolio-positions":
                out["positions"] = [p.model_dump(mode="json") for p in acct_rep.final_positions]
                out["position_ledger_entries"] = [
                    e.model_dump(mode="json") for e in acct.position_ledger.entries
                ]
            elif cmd == "portfolio-costs":
                out["cost_breakdowns"] = [c.model_dump(mode="json") for c in acct.cost_breakdowns]
                out["cumulative_transaction_costs"] = str(acct_rep.cumulative_transaction_costs)
            elif cmd == "portfolio-equity":
                out["equity_history_total_count"] = acct_rep.equity_history_total_count
                out["equity_preview_retained_count"] = acct_rep.equity_preview_retained_count
                out["equity_preview_truncated"] = acct_rep.equity_preview_truncated
                out["equity_history_sha256"] = acct_rep.equity_history_sha256
                out["equity_snapshots"] = [s.model_dump(mode="json") for s in acct.equity_snapshots]
            elif cmd == "portfolio-reconcile":
                acct.verify_reconciliation()
                out["reconciled"] = True
                out["checks_passed"] = acct.build_report(
                    final_as_of_utc=acct_rep.final_equity_snapshot.snapshot_time_utc
                ).diagnostics.reconciliation_checks_passed
                out["cash_ledger_sha256"] = acct_rep.cash_ledger_sha256
                out["position_ledger_sha256"] = acct_rep.position_ledger_sha256
            print(json.dumps(out, indent=2))
            return 0
        finally:
            acct.close()
    except (ConfigurationError, BacktestError, PortfolioError, StorageError, ValueError) as exc:
        print(
            json.dumps(
                {
                    "status": "error",
                    "error_type": type(exc).__name__,
                    "message": sanitizer.sanitize_text(str(exc)),
                }
            ),
            file=sys.stderr,
        )
        return 1


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point."""
    parser = _build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command in (
        "provider-capabilities",
        "provider-pilot-readiness",
        "provider-sample-inspect",
        "provider-sample-compare",
        "provider-sample-reconcile",
        "gdf-sample-inspect",
        "gdf-sample-plan",
        "gdf-sample-compare",
    ):
        from quantedge.quality.provider_cli import dispatch as dispatch_provider

        return dispatch_provider(args)
    if args.command.startswith("ml-model-"):
        from quantedge.research.model_registry.cli import dispatch as dispatch_model

        return dispatch_model(args)
    if args.command.startswith("ml-training-"):
        from quantedge.research.ml_training.cli import dispatch as dispatch_ml_training

        return dispatch_ml_training(args)
    if args.command.startswith("ml-dataset-"):
        from quantedge.research.ml_dataset.cli import dispatch as dispatch_ml_dataset

        return dispatch_ml_dataset(args)
    if args.command.startswith("walk-forward-"):
        from quantedge.research.walk_cli import dispatch as dispatch_walk

        return dispatch_walk(args)
    if args.command.startswith("experiment-"):
        from quantedge.research.cli import dispatch as dispatch_experiment

        return dispatch_experiment(args)
    if args.command.startswith("analytics-"):
        from quantedge.analytics.cli import dispatch

        return dispatch(args)
    if args.command == "version":
        return _run_version()
    if args.command == "api-serve":
        from quantedge.api.server import serve

        return serve(
            host=args.host,
            port=args.port,
            alert_store=args.alert_store,
            experiment_registry=args.experiment_registry,
            model_registry=args.model_registry,
            config_file=args.config,
            env_file=args.env_file,
        )
    if args.command == "operational-status":
        from quantedge.monitoring.cli import inspect_operations

        return inspect_operations(args.store)
    if args.command == "alerts-record":
        from quantedge.monitoring.cli import record_alerts

        return record_alerts(args.store, args.evidence)
    if args.command == "alerts-inspect":
        from quantedge.monitoring.cli import inspect_alerts

        return inspect_alerts(args.store, history=args.history, limit=args.limit)
    if args.command == "health-inspect":
        from quantedge.monitoring.cli import inspect_health

        return inspect_health(args.evidence)
    if args.command == "health-check":
        return _run_health_check(config_file=args.config, env_file=args.env_file)
    if args.command == "fyers-auth-url":
        return _run_fyers_auth_url(config_file=args.config, env_file=args.env_file)
    if args.command == "fyers-exchange-auth":
        return _run_fyers_exchange_auth(config_file=args.config, env_file=args.env_file)
    if args.command == "fyers-auth-status":
        return _run_fyers_auth_status(config_file=args.config, env_file=args.env_file)
    if args.command == "ingestion-plan":
        return _run_ingestion_plan(args)
    if args.command == "ingestion-status":
        return _run_ingestion_status(args)
    if args.command == "ingestion-quota":
        return _run_ingestion_quota(args)
    if args.command == "ingestion-recover":
        return _run_ingestion_recover(config_file=args.config, env_file=args.env_file)
    if args.command == "ingestion-execute":
        return _run_ingestion_execute_blocked(config_file=args.config, env_file=args.env_file)
    if args.command == "ref-import-fixture":
        return _run_ref_import_fixture(args)
    if args.command == "ref-sessions":
        return _run_ref_sessions(args)
    if args.command == "ref-actions":
        return _run_ref_actions(args)
    if args.command == "ref-constituents":
        return _run_ref_constituents(args)
    if args.command == "ref-coverage":
        return _run_ref_coverage(args)
    if args.command == "ref-governance":
        return _run_ref_governance(args)
    if args.command == "quality-expected-coverage":
        return _run_quality_expected_coverage(args)
    if args.command == "quality-reconcile":
        return _run_quality_reconcile(args)
    if args.command == "quality-missing":
        return _run_quality_missing(args)
    if args.command == "quality-report":
        return _run_quality_report(args)
    if args.command == "quality-readiness":
        return _run_quality_readiness(args)
    if args.command == "warehouse-compact-plan":
        return _run_compact_plan(args)
    if args.command == "warehouse-compact-run":
        return _run_compact_run(args)
    if args.command == "warehouse-compact-status":
        return _run_compact_status(args)
    if args.command == "warehouse-compact-verify":
        return _run_compact_verify(args)
    if args.command == "pilot-plan":
        return _run_pilot_plan(args)
    if args.command == "pilot-rehearse":
        return _run_pilot_rehearse(args)
    if args.command == "pilot-governance-checklist":
        return _run_pilot_governance_checklist()
    if args.command == "backtest-validate-config":
        return _run_backtest_validate_config(args)
    if args.command == "backtest-replay-synthetic":
        return _run_backtest_replay_synthetic(args)
    if args.command == "backtest-inspect-run":
        return _run_backtest_inspect_run(args)
    if args.command == "backtest-diagnostics":
        return _run_backtest_diagnostics(args)
    if args.command == "backtest-simulate-orders":
        return _run_backtest_simulate_orders(args)
    if args.command in {
        "portfolio-simulate",
        "portfolio-cash-ledger",
        "portfolio-positions",
        "portfolio-costs",
        "portfolio-equity",
        "portfolio-reconcile",
    }:
        return _run_portfolio_cli_command(args)
    parser.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
