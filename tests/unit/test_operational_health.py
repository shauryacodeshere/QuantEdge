"""Synthetic point-in-time health and CLI acceptance tests."""

import json
from datetime import time, timedelta

import pytest
from pydantic import ValidationError

from quantedge.backtesting.broker_reconciliation import ReconciliationReport, ReconciliationStatus
from quantedge.cli import main
from quantedge.market_data import ExchangeCalendar, SessionSchedule, SessionType, TradingDayEntry
from quantedge.monitoring.health import (
    HealthCheck,
    HealthInspection,
    HealthPolicy,
    HealthReason,
    HealthState,
    ProbeObservation,
    ProbeStatus,
    ReconciliationObservation,
    RiskObservation,
    SessionState,
    evaluate_health,
)
from quantedge.risk.contracts import LossStatus, Reason
from tests.unit.test_portfolio_loss_controls import CLOSE, OPEN, calendar_entries, monitor, observe

AT = OPEN + timedelta(minutes=5)


def check(result, kind):
    return next(row for row in result.checks if row.check == kind)


def fixture(root, at=AT):
    entries = calendar_entries()
    calendar = ExchangeCalendar.from_entries(entries)
    control = monitor(root, calendar)
    state = observe(control, calendar, at)
    report = ReconciliationReport(
        snapshot_id="synthetic-snapshot",
        snapshot_sha256="a" * 64,
        snapshot_sequence=1,
        snapshot_at_utc=at,
        checked_at_utc=at,
        local_at_utc=at,
        status=ReconciliationStatus.VERIFIED,
        matched_orders=0,
        matched_fills=0,
        duplicate_notifications=0,
        missed_fill_ids=(),
        findings=(),
    )
    return HealthInspection(
        as_of_utc=at,
        calendar=entries,
        observations=(
            *(
                ProbeObservation(
                    kind=kind,
                    source_id=f"fixture-{kind}",
                    observed_at_utc=at,
                    event_at_utc=at,
                    verified=True,
                    sequence=1,
                    status=ProbeStatus.READY,
                )
                for kind in (
                    "data_freshness",
                    "broker_connectivity",
                    "execution_heartbeat",
                    "persistence",
                )
            ),
            ReconciliationObservation(
                source_id="synthetic-broker", observed_at_utc=at, verified=True, report=report
            ),
            RiskObservation(
                source_id="synthetic-loss", observed_at_utc=at, verified=True, state=state
            ),
        ),
    )


def replace(request, kind, **changes):
    return request.model_copy(
        update={
            "observations": tuple(
                row.model_copy(update=changes) if row.kind == kind else row
                for row in request.observations
            )
        }
    )


def test_healthy_repeatable_and_order_independent(tmp_path):
    request = fixture(tmp_path)
    first = evaluate_health(request)
    assert first.state == HealthState.HEALTHY
    assert first.session == SessionState.OPEN
    assert not first.recommend_block_new_exposure
    copy = request.model_copy(update={"observations": tuple(reversed(request.observations))})
    assert evaluate_health(copy) == first
    assert evaluate_health(copy).fingerprint_sha256 == first.fingerprint_sha256


@pytest.mark.parametrize(
    "kind", [HealthCheck.DATA, HealthCheck.BROKER, HealthCheck.HEARTBEAT, HealthCheck.PERSISTENCE]
)
def test_stuck_source_clock_ignores_recent_receipt_and_recovers(tmp_path, kind):
    request = fixture(tmp_path)
    at = AT - request.policy.max_age(kind)
    exact = replace(request, kind, event_at_utc=at)
    assert check(evaluate_health(exact), kind).state == HealthState.HEALTHY
    stale = replace(request, kind, event_at_utc=at - timedelta(microseconds=1))
    report = evaluate_health(stale)
    assert check(report, kind).reason == HealthReason.STALE_EVIDENCE
    assert report.recommend_block_new_exposure
    original = next(row for row in request.observations if row.kind == kind)
    recovered = stale.model_copy(
        update={
            "observations": (
                *stale.observations,
                original.model_copy(update={"sequence": 2}),
            )
        }
    )
    assert evaluate_health(recovered).state == HealthState.HEALTHY


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ({"verified": False}, HealthReason.UNVERIFIED_EVIDENCE),
        ({"status": ProbeStatus.UNKNOWN}, HealthReason.UNVERIFIED_EVIDENCE),
        ({"observed_at_utc": AT + timedelta(seconds=1)}, HealthReason.FUTURE_EVIDENCE),
        ({"observed_at_utc": AT - timedelta(seconds=1)}, HealthReason.CONTRADICTORY_EVIDENCE),
    ],
)
def test_unverified_or_invalid_broker_cannot_be_healthy(tmp_path, change, reason):
    report = evaluate_health(replace(fixture(tmp_path), HealthCheck.BROKER, **change))
    assert check(report, HealthCheck.BROKER).reason == reason
    assert check(report, HealthCheck.BROKER).state != HealthState.HEALTHY
    assert report.recommend_block_new_exposure
    assert report.protective_exit_policy == "independent_authorization_required"


def test_frozen_sequence_cannot_be_refreshed_by_relabeling_source_time(tmp_path):
    request = fixture(tmp_path)
    pulse = next(row for row in request.observations if row.kind == HealthCheck.HEARTBEAT)
    previous = pulse.model_copy(update={"event_at_utc": AT - timedelta(minutes=3)})
    with_conflict = request.model_copy(update={"observations": (*request.observations, previous)})
    report = evaluate_health(with_conflict)
    assert check(report, HealthCheck.HEARTBEAT).reason == HealthReason.CONTRADICTORY_EVIDENCE
    assert report.state == HealthState.CRITICAL


def test_stale_reconciliation_uses_snapshot_clock_and_recovers(tmp_path):
    request = fixture(tmp_path)
    row = next(row for row in request.observations if isinstance(row, ReconciliationObservation))
    old_time = AT - timedelta(minutes=3)
    stale = row.report.model_copy(update={"snapshot_at_utc": old_time, "local_at_utc": old_time})
    assert (
        check(
            evaluate_health(replace(request, HealthCheck.RECONCILIATION, report=stale)),
            HealthCheck.RECONCILIATION,
        ).reason
        == HealthReason.STALE_EVIDENCE
    )
    for status, reason in (
        (ReconciliationStatus.TIMING_DIFFERENCE, HealthReason.RECONCILIATION_PENDING),
        (ReconciliationStatus.UNRESOLVED, HealthReason.RECONCILIATION_UNRESOLVED),
    ):
        pending = row.report.model_copy(update={"status": status})
        report = evaluate_health(replace(request, HealthCheck.RECONCILIATION, report=pending))
        assert check(report, HealthCheck.RECONCILIATION).reason == reason
        assert report.recommend_block_new_exposure
    assert evaluate_health(request).state == HealthState.HEALTHY


def test_risk_emergency_halt_remains_critical_even_when_old(tmp_path):
    request = fixture(tmp_path)
    row = next(row for row in request.observations if isinstance(row, RiskObservation))
    halt = row.state.model_copy(
        update={
            "status": LossStatus.EMERGENCY_HALT,
            "emergency": Reason.LOSS_MANUAL_HALT,
            "reason": Reason.LOSS_MANUAL_HALT,
        }
    )
    request = replace(request, HealthCheck.RISK, state=halt)
    before = evaluate_health(request)
    after = evaluate_health(request.model_copy(update={"as_of_utc": AT + timedelta(minutes=4)}))
    assert check(before, HealthCheck.RISK).reason == HealthReason.RISK_EMERGENCY_HALT
    assert check(after, HealthCheck.RISK).state == HealthState.CRITICAL
    assert after.recommend_block_new_exposure
    assert after.protective_exit_policy == "independent_authorization_required"


def test_verified_closure_waives_feed_only(tmp_path):
    request = fixture(tmp_path)
    closed = request.model_copy(
        update={
            "as_of_utc": CLOSE,
            "observations": tuple(
                row for row in request.observations if row.kind != "data_freshness"
            ),
        }
    )
    report = evaluate_health(closed)
    assert report.session == SessionState.CLOSED
    assert check(report, HealthCheck.DATA).reason == HealthReason.NOT_EXPECTED_WHILE_CLOSED
    assert check(report, HealthCheck.BROKER).reason == HealthReason.STALE_EVIDENCE
    assert report.recommend_block_new_exposure
    unknown = evaluate_health(closed.model_copy(update={"calendar": ()}))
    assert unknown.session == SessionState.UNKNOWN
    assert check(unknown, HealthCheck.DATA).reason == HealthReason.MISSING_EVIDENCE


def test_future_calendar_revision_and_special_opening(tmp_path):
    request = fixture(tmp_path)
    day = request.calendar[0]
    future = day.model_copy(
        update={
            "revision": 2,
            "availability_time_utc": AT + timedelta(minutes=1),
            "is_trading_day": False,
            "session": None,
        }
    )
    assert evaluate_health(request.model_copy(update={"calendar": (day, future)})) == (
        evaluate_health(request)
    )
    special = TradingDayEntry(
        trading_date=day.trading_date,
        availability_source="OBSERVED",
        availability_time_utc=OPEN - timedelta(days=1),
        is_trading_day=True,
        session=SessionSchedule(
            local_open=time(9, 20),
            local_close=time(9, 25),
            session_type=SessionType.SPECIAL,
        ),
    )
    special_request = replace(
        request.model_copy(update={"calendar": (special,)}),
        HealthCheck.DATA,
        event_at_utc=AT - timedelta(seconds=1),
    )
    report = evaluate_health(special_request)
    assert report.session == SessionState.OPEN
    assert check(report, HealthCheck.DATA).reason == HealthReason.AWAITING_SESSION_DATA


def test_cli_is_read_only_and_reports_invalid_fixture_without_echo(tmp_path, capsys):
    path = tmp_path / "inspection.json"
    request = fixture(tmp_path)
    path.write_text(request.model_dump_json(), encoding="utf-8")
    assert main(["health-inspect", "--evidence", str(path)]) == 0
    output = json.loads(capsys.readouterr().out)
    assert output["state"] == "healthy"
    assert output["fingerprint_sha256"] == evaluate_health(request).fingerprint_sha256
    path.write_text('{"scope":"bad_value"}', encoding="utf-8")
    assert main(["health-inspect", "--evidence", str(path)]) == 2
    assert "bad_value" not in capsys.readouterr().err


def test_health_threshold_policy_requires_positive_integer():
    with pytest.raises(ValidationError):
        HealthPolicy(execution_heartbeat=0)


def test_same_cutoff_conflicting_reconciliation_reports_fail_closed(tmp_path):
    request = fixture(tmp_path)
    row = next(row for row in request.observations if isinstance(row, ReconciliationObservation))
    conflict = row.model_copy(
        update={"report": row.report.model_copy(update={"status": ReconciliationStatus.UNRESOLVED})}
    )
    changed = request.model_copy(update={"observations": (*request.observations, conflict)})
    result = evaluate_health(changed)
    assert check(result, HealthCheck.RECONCILIATION).reason == HealthReason.CONTRADICTORY_EVIDENCE
    assert result.state == HealthState.CRITICAL


def test_emergency_and_reset_follow_committed_loss_sequence(tmp_path):
    request = fixture(tmp_path)
    calendar = ExchangeCalendar.from_entries(request.calendar)
    from quantedge.risk.loss import LossMonitor
    from tests.unit.test_portfolio_loss_controls import PORTFOLIO, loss_policy

    loss = LossMonitor.restore(tmp_path / "loss.sqlite", loss_policy(), PORTFOLIO)
    halt = loss.emergency_halt(at=AT, operator_id="research-owner", detail="synthetic outage")
    stopped = replace(request, HealthCheck.RISK, state=halt)
    assert evaluate_health(stopped).state == HealthState.CRITICAL
    observe(loss, calendar, AT)
    reset = loss.reset(at=AT, operator_id="research-owner", detail="verified", pending_buy_ids=())
    newest = next(row for row in stopped.observations if isinstance(row, RiskObservation))
    resumed = stopped.model_copy(
        update={
            "observations": (*stopped.observations, newest.model_copy(update={"state": reset})),
        }
    )
    assert evaluate_health(resumed).state == HealthState.HEALTHY


def test_conflicting_current_calendar_revision_cannot_waive_feed(tmp_path):
    request = fixture(tmp_path)
    day = request.calendar[0]
    conflict = day.model_copy(update={"note": "contradictory revision"})
    report = evaluate_health(request.model_copy(update={"calendar": (day, conflict)}))
    assert report.session == SessionState.UNKNOWN
    assert report.session_reason == HealthReason.CONTRADICTORY_EVIDENCE
    assert report.recommend_block_new_exposure
