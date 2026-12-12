"""Composable, non-contradictory research-readiness gate evaluator (Phase 1C.4)."""

from __future__ import annotations

from quantedge.market_data.candles import AdjustmentStatus
from quantedge.quality.contracts import (
    DatasetQualityMetrics,
    ReadinessGateCheck,
    ResearchPurpose,
    ResearchReadinessAssessment,
)
from quantedge.reference_data.contracts import (
    ReferenceSnapshot,
    SourceGovernanceRecord,
    VerificationStatus,
)
from quantedge.storage.contracts import (
    DatasetHealthState,
    DatasetLifecycleState,
    DatasetSnapshot,
    GovernanceStatus,
)


def _check_governance_approved(
    governance_policies: tuple[SourceGovernanceRecord, ...],
) -> tuple[bool, str]:
    if not governance_policies:
        return False, "No external source governance policies supplied."
    unverified = [
        p.source_id
        for p in governance_policies
        if p.verification_status != VerificationStatus.VERIFIED
        or not p.is_permission_granted("derived_research_approved")
    ]
    if unverified:
        return False, f"Unapproved derived_research governance sources: {', '.join(unverified)}"
    return True, "All external sources have verified derived research permission."


def _evaluate_exploratory_gates(
    *,
    dataset_snapshot: DatasetSnapshot | None,
    reference_snapshot: ReferenceSnapshot | None,
    metrics: DatasetQualityMetrics,
) -> list[ReadinessGateCheck]:
    is_healthy = (
        dataset_snapshot is not None and dataset_snapshot.health_state == DatasetHealthState.HEALTHY
    )
    has_rows = metrics.valid_observed_candles > 0
    has_ref_snap = reference_snapshot is not None
    return [
        ReadinessGateCheck(
            gate_name="dataset_health",
            passed=is_healthy,
            detail=(
                "Dataset catalog health_state is HEALTHY."
                if is_healthy
                else "Dataset is missing or marked CORRUPTED."
            ),
        ),
        ReadinessGateCheck(
            gate_name="non_empty_valid_candles",
            passed=has_rows,
            detail=f"Valid observed candles: {metrics.valid_observed_candles}.",
        ),
        ReadinessGateCheck(
            gate_name="reference_snapshot_attached",
            passed=has_ref_snap,
            detail=(
                f"ReferenceSnapshot: {reference_snapshot.snapshot_id}."
                if reference_snapshot is not None
                else "Missing ReferenceSnapshot provenance."
            ),
        ),
    ]


def _evaluate_shared_reproducibility_gates(
    *,
    dataset_snapshot: DatasetSnapshot | None,
    reference_snapshot: ReferenceSnapshot | None,
    metrics: DatasetQualityMetrics,
    governance_status: GovernanceStatus | None,
    governance_policies: tuple[SourceGovernanceRecord, ...],
    contains_synthetic_data: bool,
) -> list[ReadinessGateCheck]:
    """Shared reproducibility & licensing gates independent of adjustment-series mode."""
    checks = _evaluate_exploratory_gates(
        dataset_snapshot=dataset_snapshot,
        reference_snapshot=reference_snapshot,
        metrics=metrics,
    )
    is_sealed = (
        dataset_snapshot is not None
        and dataset_snapshot.lifecycle_state == DatasetLifecycleState.SEALED
        and dataset_snapshot.snapshot_digest is not None
    )
    non_synthetic = (
        not contains_synthetic_data
        and reference_snapshot is not None
        and not reference_snapshot.contains_synthetic_fixtures
        and (
            governance_status is not None
            and not governance_status.contains_synthetic_reference_data
        )
    )
    no_conflicts = metrics.conflicting_records == 0 and metrics.invalid_ohlcv_records == 0
    licensing_ok = bool(
        governance_status is not None
        and governance_status.fyers_licensing_verified
        and governance_status.reference_snapshot_id is not None
    )
    src_gov_ok, src_gov_detail = _check_governance_approved(governance_policies)

    checks.extend(
        [
            ReadinessGateCheck(
                gate_name="dataset_sealed",
                passed=is_sealed,
                detail=(
                    "Dataset is SEALED with immutable snapshot_digest."
                    if is_sealed
                    else "Dataset is not SEALED with immutable snapshot_digest."
                ),
            ),
            ReadinessGateCheck(
                gate_name="non_synthetic_authoritative",
                passed=non_synthetic,
                detail=(
                    "Dataset & reference snapshot contain zero synthetic fixtures."
                    if non_synthetic
                    else "Contains synthetic fixture or non-authoritative data."
                ),
            ),
            ReadinessGateCheck(
                gate_name="zero_conflicts_and_invalid_ohlcv",
                passed=no_conflicts,
                detail=(
                    f"conflicting={metrics.conflicting_records}, "
                    f"invalid_ohlcv={metrics.invalid_ohlcv_records}"
                ),
            ),
            ReadinessGateCheck(
                gate_name="dataset_licensing_verified",
                passed=licensing_ok,
                detail=(
                    "Dataset licensing & reference_snapshot_id verified."
                    if licensing_ok
                    else "Dataset licensing or reference_snapshot_id unverified."
                ),
            ),
            ReadinessGateCheck(
                gate_name="external_source_permissions",
                passed=src_gov_ok,
                detail=src_gov_detail,
            ),
        ]
    )
    return checks


def _evaluate_shared_pit_integrity_gates(
    *,
    metrics: DatasetQualityMetrics,
    governance_status: GovernanceStatus | None,
) -> list[ReadinessGateCheck]:
    """Shared point-in-time calendar, availability, constituent & coverage gates."""
    cal_verified = bool(
        governance_status is not None and governance_status.official_nse_calendar_verified
    )
    const_verified = bool(
        governance_status is not None and governance_status.historical_constituents_verified
    )
    ref_cov_ok = metrics.reference_coverage_complete
    known_avail = metrics.unknown_availability_records == 0
    known_denominator = metrics.expected_candles is not None and metrics.missing_intervals == 0
    no_oos = metrics.out_of_session_records == 0

    return [
        ReadinessGateCheck(
            gate_name="official_calendar_verified",
            passed=cal_verified,
            detail=f"official_nse_calendar_verified={cal_verified}",
        ),
        ReadinessGateCheck(
            gate_name="historical_constituents_verified",
            passed=const_verified,
            detail=f"historical_constituents_verified={const_verified}",
        ),
        ReadinessGateCheck(
            gate_name="reference_coverage_complete",
            passed=ref_cov_ok,
            detail=f"reference_coverage_complete={ref_cov_ok}",
        ),
        ReadinessGateCheck(
            gate_name="known_availability_timestamps",
            passed=known_avail,
            detail=f"unknown_availability_records={metrics.unknown_availability_records}",
        ),
        ReadinessGateCheck(
            gate_name="complete_expected_coverage",
            passed=known_denominator,
            detail=(
                f"expected_candles={metrics.expected_candles}, "
                f"missing_intervals={metrics.missing_intervals}"
            ),
        ),
        ReadinessGateCheck(
            gate_name="zero_out_of_session_contamination",
            passed=no_oos,
            detail=f"out_of_session_records={metrics.out_of_session_records}",
        ),
    ]


def evaluate_readiness_for_purpose(
    *,
    purpose: ResearchPurpose,
    dataset_snapshot: DatasetSnapshot | None,
    reference_snapshot: ReferenceSnapshot | None,
    metrics: DatasetQualityMetrics,
    adjustment_statuses: frozenset[AdjustmentStatus],
    governance_status: GovernanceStatus | None = None,
    governance_policies: tuple[SourceGovernanceRecord, ...] = (),
    contains_synthetic_data: bool = True,
) -> ResearchReadinessAssessment:
    """Evaluate strict, non-contradictory readiness gates for a specific `ResearchPurpose`."""
    if purpose == ResearchPurpose.EXPLORATORY_ANALYSIS:
        checks = _evaluate_exploratory_gates(
            dataset_snapshot=dataset_snapshot,
            reference_snapshot=reference_snapshot,
            metrics=metrics,
        )
        blockers = tuple(f"{c.gate_name}: {c.detail}" for c in checks if not c.passed)
        return ResearchReadinessAssessment(
            purpose=purpose,
            is_ready=len(blockers) == 0,
            blocking_reasons=blockers,
            gate_checks=tuple(checks),
        )

    checks = _evaluate_shared_reproducibility_gates(
        dataset_snapshot=dataset_snapshot,
        reference_snapshot=reference_snapshot,
        metrics=metrics,
        governance_status=governance_status,
        governance_policies=governance_policies,
        contains_synthetic_data=contains_synthetic_data,
    )

    if purpose == ResearchPurpose.REPRODUCIBLE_BACKTESTING:
        no_unverified_adj = (
            bool(adjustment_statuses)
            and not {AdjustmentStatus.UNVERIFIED, AdjustmentStatus.PROVIDER_ADJUSTED}.intersection(
                adjustment_statuses
            )
            and metrics.unverified_adjustment_records == 0
        )
        checks.append(
            ReadinessGateCheck(
                gate_name="verified_adjustment_convention",
                passed=no_unverified_adj,
                detail=(
                    f"adjustment_statuses={sorted(s.value for s in adjustment_statuses)}, "
                    f"unverified_count={metrics.unverified_adjustment_records}"
                ),
            )
        )
        blockers = tuple(f"{c.gate_name}: {c.detail}" for c in checks if not c.passed)
        return ResearchReadinessAssessment(
            purpose=purpose,
            is_ready=len(blockers) == 0,
            blocking_reasons=blockers,
            gate_checks=tuple(checks),
        )

    # All formal PIT / Execution / Total-Return workflows share PIT integrity gates,
    # while requiring mutually appropriate adjustment conventions.
    checks.extend(
        _evaluate_shared_pit_integrity_gates(
            metrics=metrics,
            governance_status=governance_status,
        )
    )

    if purpose == ResearchPurpose.POINT_IN_TIME_STRATEGY_RESEARCH:
        adj_ok = AdjustmentStatus.UNVERIFIED not in adjustment_statuses and (
            adjustment_statuses == frozenset({AdjustmentStatus.SPLIT_ADJUSTED})
            or adjustment_statuses == frozenset({AdjustmentStatus.TOTAL_RETURN})
        )
        checks.append(
            ReadinessGateCheck(
                gate_name="verified_split_adjusted_research_series",
                passed=adj_ok,
                detail=f"adjustment_statuses={sorted(s.value for s in adjustment_statuses)}",
            )
        )
    elif purpose == ResearchPurpose.EXECUTION_PRICE_SIMULATION:
        raw_gov_ok = bool(
            governance_status is not None and governance_status.raw_execution_prices_available
        )
        raw_ok = adjustment_statuses == frozenset({AdjustmentStatus.RAW}) and raw_gov_ok
        checks.append(
            ReadinessGateCheck(
                gate_name="raw_execution_prices_available",
                passed=raw_ok,
                detail=(
                    f"adjustment_statuses={sorted(s.value for s in adjustment_statuses)}, "
                    f"raw_execution_prices_available={raw_gov_ok}"
                ),
            )
        )
    elif purpose == ResearchPurpose.TOTAL_RETURN_RESEARCH:
        div_ok = bool(
            governance_status is not None and governance_status.cash_dividend_adjustment_verified
        )
        tr_ok = adjustment_statuses == frozenset({AdjustmentStatus.TOTAL_RETURN}) and div_ok
        checks.append(
            ReadinessGateCheck(
                gate_name="verified_total_return_dividends",
                passed=tr_ok,
                detail=(
                    f"adjustment_statuses={sorted(s.value for s in adjustment_statuses)}, "
                    f"dividend_verified={div_ok}"
                ),
            )
        )

    blockers = tuple(f"{c.gate_name}: {c.detail}" for c in checks if not c.passed)
    return ResearchReadinessAssessment(
        purpose=purpose,
        is_ready=len(blockers) == 0,
        blocking_reasons=blockers,
        gate_checks=tuple(checks),
    )


def evaluate_all_readiness_purposes(
    *,
    dataset_snapshot: DatasetSnapshot | None,
    reference_snapshot: ReferenceSnapshot | None,
    metrics: DatasetQualityMetrics,
    adjustment_statuses: frozenset[AdjustmentStatus],
    governance_status: GovernanceStatus | None = None,
    governance_policies: tuple[SourceGovernanceRecord, ...] = (),
    contains_synthetic_data: bool = True,
) -> tuple[ResearchReadinessAssessment, ...]:
    """Evaluate readiness across all canonical downstream research purposes."""
    return tuple(
        evaluate_readiness_for_purpose(
            purpose=purpose,
            dataset_snapshot=dataset_snapshot,
            reference_snapshot=reference_snapshot,
            metrics=metrics,
            adjustment_statuses=adjustment_statuses,
            governance_status=governance_status,
            governance_policies=governance_policies,
            contains_synthetic_data=contains_synthetic_data,
        )
        for purpose in ResearchPurpose
    )
