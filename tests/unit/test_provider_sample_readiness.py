"""Offline provider sample, discrepancy and readiness regressions."""

import csv
import hashlib
import json
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from quantedge.cli import main
from quantedge.market_data import AdjustmentStatus, SessionSchedule, Timeframe, TradingDayEntry
from quantedge.quality.provider_readiness import PilotSpec, assess_pilot, matrix
from quantedge.quality.provider_samples import (
    ActionEvidence,
    Columns,
    SampleSpec,
    Symbol,
    Tolerances,
    compare,
    inspect_sample,
)
from quantedge.reference_data.contracts import CorporateActionRecord

DAY = date(2025, 1, 2)
RECORDED = datetime(2025, 2, 15, tzinfo=UTC)
KNOWN = datetime(2025, 1, 1, tzinfo=UTC)


def entry(day=DAY, *, active=True):
    return TradingDayEntry(
        trading_date=day,
        is_trading_day=active,
        session=SessionSchedule(local_open=time(9, 15), local_close=time(9, 18))
        if active
        else None,
        source_document="synthetic calendar fixture",
        source_id="synthetic_fixture",
        availability_time_utc=KNOWN,
        availability_source="OBSERVED",
    )


def spec(fmt="json", **overrides):
    return SampleSpec.model_validate(
        {
            "provider": "synthetic",
            "provenance": "owner-supplied diagnostic fixture",
            "inspection_authorized": True,
            "recorded_at": RECORDED,
            "format": fmt,
            "columns": Columns(
                instrument="code",
                timestamp="when",
                open="o",
                high="h",
                low="l",
                close="c",
                volume="v",
                complete="complete",
            ),
            "instruments": (Symbol(source="REL", instrument_id="NSE:EQ:RELIANCE"),),
            "timezone": "Asia/Kolkata",
            "timestamp_format": "iso8601",
            "timestamp_semantics": "bar_open",
            "timeframe": Timeframe.M1,
            "price_unit": "raw_inr",
            "volume_unit": "shares",
            "volume_basis": "synthetic-unadjusted-share-count",
            "price_basis": "synthetic-full-raw-inr",
            "adjustment": AdjustmentStatus.RAW,
            "completeness": "column",
            "start_date": DAY,
            "end_date": DAY,
            "calendar": (entry(),),
        }
        | overrides
    )


def row(when="2025-01-02T09:15:00", price="100", **overrides):
    return {
        "code": "REL",
        "when": when,
        "o": price,
        "h": price,
        "l": price,
        "c": price,
        "v": "100",
        "complete": "true",
    } | overrides


def write_sample(root, fmt, rows, name="sample"):
    path = root / f"{name}.{fmt}"
    if fmt == "csv":
        with path.open("w", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    elif fmt == "json":
        path.write_text(json.dumps(rows))
    else:
        pq.write_table(pa.Table.from_pylist(rows), path)
    return path


@pytest.mark.parametrize("fmt", ("csv", "json", "parquet"))
def test_formats_checksum_alignment_and_distinct_defects(tmp_path, fmt):
    rows = [
        row(v="0"),
        row(v="0"),
        row(price="101", v="0"),
        row("2025-01-02T09:16:00", h="99"),
        row("2025-01-02T09:17:00", v="-1", complete="false"),
        row("2025-01-02T09:16:30"),
        row("2025-01-02T10:00:00"),
        row("2025-01-02T09:17:00", price="100.00001"),
    ]
    path = write_sample(tmp_path, fmt, rows)
    original = path.read_bytes()
    result = inspect_sample(path, spec(fmt)).report
    assert path.read_bytes() == original
    assert result["sha256"] == hashlib.sha256(original).hexdigest()
    assert result["expected_buckets"] == 3 and result["missing_usable_buckets"] == 3
    assert result["missing_observed_buckets"] == 0
    assert result["defects"]["conflicting_observation"] == 1
    assert result["defects"]["invalid_ohlc"] == result["defects"]["invalid_volume"] == 1
    assert result["defects"]["invalid_price_precision_or_range"] == 1
    assert result["defects"]["misaligned_timestamp"] == result["defects"]["out_of_session"] == 1
    assert result["diagnostics"]["zero_volume"] == 3
    assert result == inspect_sample(path, spec(fmt)).report
    assert not result["authoritative_warehouse_publication"]


def test_cross_provider_and_unverified_calendar(tmp_path):
    a = write_sample(tmp_path, "csv", [row(), row("2025-01-02T09:16:00")])
    b = write_sample(
        tmp_path,
        "json",
        [
            row("2025-01-02T09:16:00", "101", v="0.15"),
            row("2025-01-02T09:18:00", v="0.1"),
        ],
    )
    left = inspect_sample(a, spec("csv"))
    rhs = spec(timestamp_semantics="bar_close", provider="other", volume_unit="thousand_shares")
    right = inspect_sample(b, rhs)
    result = compare(left, right, Tolerances())
    assert (result["matched"], result["left_only"], result["right_only"]) == (1, 1, 1)
    assert result["maximum_price_differences"]["close_abs"] == Decimal(1)
    assert result["maximum_price_differences"]["close_relative"] == Decimal("0.01")
    assert result["largest_volume_differences"][0]["volume_right_minus_left"] == 50
    for adjustment in ("SPLIT_ADJUSTED", "UNVERIFIED"):
        unsafe = inspect_sample(
            b, rhs.model_copy(update={"adjustment": AdjustmentStatus(adjustment)})
        )
        with pytest.raises(ValueError, match="incompatible"):
            compare(left, unsafe, Tolerances())
    unknown = inspect_sample(a, spec("csv", calendar=(), adjustment="UNVERIFIED")).report
    assert unknown["defects"] == {}
    assert unknown["unresolved"]["calendar_evidence_missing"] == 2
    assert unknown["unresolved"]["price_adjustment_unverified"] == 1


def test_daily_corporate_actions_and_missing_observations(tmp_path):
    end = DAY + timedelta(days=1)
    event = CorporateActionRecord(
        action_id="split",
        instrument_id="NSE:EQ:RELIANCE",
        action_type="SPLIT",
        ex_date=end,
        effective_date=end,
        ratio_numerator=2,
        ratio_denominator=1,
        availability_time_utc=KNOWN,
        ingestion_time_utc=KNOWN,
        availability_source="OBSERVED",
        source_id="fixture",
        source_document="synthetic split evidence",
    )
    sample = write_sample(
        tmp_path,
        "json",
        [
            row(DAY.isoformat(), "100"),
            row(end.isoformat(), "50", v="200"),
        ],
    )
    config = spec(
        timeframe="1d",
        timestamp_semantics="session_date",
        end_date=end,
        calendar=(entry(), entry(end)),
        actions=(ActionEvidence(event=event, verification="VERIFIED"),),
    )
    report = inspect_sample(sample, config).report
    action = report["corporate_actions"][0]
    assert action["expected_backward_factor"] == "1/2"
    assert action["observed_price_ratio"] == Decimal("0.5")
    assert action["observed_volume_ratio"] == Decimal(2)
    assert action["verdict"] == "consistent_within_tolerance"
    assert report["largest_discontinuities"][0]["near_declared_action"]
    changed = event.model_copy(update={"availability_time_utc": RECORDED + timedelta(days=1)})
    result = inspect_sample(
        sample,
        config.model_copy(
            update={"actions": (ActionEvidence(event=changed, verification="VERIFIED"),)}
        ),
    ).report
    assert result["corporate_actions"][0]["expected_backward_factor"] is None
    missing = inspect_sample(
        write_sample(tmp_path, "csv", [row(complete="false")]), spec("csv")
    ).report
    assert missing["defects"]["incomplete_candle"] == 1
    assert missing["missing_observed_buckets"] == 2


def test_pilot_and_provider_governance_and_offline_cli(tmp_path, capsys):
    matrix_path = Path("configs/provider-evaluation.toml")
    report = matrix(matrix_path)
    assert len(report["providers"]) == 7
    assert (
        report["providers"]["fyers-prime"]["claims"]["post_expiry_retention"]["status"]
        == "provider_confirmed"
    )
    assert (
        report["providers"]["fyers-standard"]["claims"]["post_expiry_retention"]["status"]
        == "unknown"
    )
    assert report["providers"]["fyers-standard"]["claims"]["cross_broker"]["status"] == "denied"
    assert report["providers"]["upstox"]["enquiry"] == "pending"
    assert report["providers"]["dhan"]["claims"]["raw_prices"]["status"] == "unknown"

    days = tuple(entry(DAY + timedelta(days=i), active=i < 20) for i in range(22))
    pilot = PilotSpec(
        provider="fyers-standard",
        assessed_at=RECORDED,
        calendar=days,
        start_date=DAY,
        end_date=days[-1].trading_date,
    )
    result = assess_pilot(pilot)
    assert result["calendar_window_valid"]
    assert result["expected_bucket_count"] == 480
    assert "provider_raw_prices_denied" in result["authoritative_pilot_blockers"]
    assert not result["warehouse_publication_authorized"]
    assert not assess_pilot(PilotSpec(provider="upstox", assessed_at=RECORDED))["verified_sessions"]

    cfg = tmp_path / "spec.json"
    cfg.write_text(spec().model_dump_json())
    pilot_file = tmp_path / "pilot.json"
    pilot_file.write_text(pilot.model_dump_json())
    a = write_sample(tmp_path, "json", [row()])
    args = ["--spec", str(cfg), "--sample", str(a)]
    assert main(["provider-sample-inspect", *args]) == 0
    assert json.loads(capsys.readouterr().out)["rows"] == 1
    assert (
        main(
            [
                "provider-sample-compare",
                "--left-spec",
                str(cfg),
                "--right-spec",
                str(cfg),
                "--left-sample",
                str(a),
                "--right-sample",
                str(a),
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["matched"] == 1
    assert main(["provider-pilot-readiness", "--spec", str(pilot_file)]) == 0
    assert not json.loads(capsys.readouterr().out)["operational_ingestion_authorized"]
    assert main(["provider-capabilities", "--provider", "upstox"]) == 0
    assert json.loads(capsys.readouterr().out)["providers"]["upstox"]["enquiry"] == "pending"


@pytest.mark.parametrize("fmt", ("csv", "json", "parquet"))
def test_row_budget_and_explicit_schema(tmp_path, fmt):
    path = write_sample(tmp_path, fmt, [row(), row()])
    with pytest.raises(ValueError, match="row"):
        inspect_sample(path, spec(fmt, max_rows=1))
    overrides = spec(fmt).columns.model_copy(update={"open": "absent"})
    with pytest.raises(ValueError, match="mapped column"):
        inspect_sample(path, spec(fmt, columns=overrides))


def _independent_case(
    root,
    left_rows,
    right_rows,
    *,
    left_overrides=None,
    right_overrides=None,
    calendar=None,
    tolerances=None,
):
    from quantedge.quality.historical_reconciliation import ComparisonSource, ReconciliationSpec
    from quantedge.reference_data import SourceProvenance

    a_spec = spec(provider="synthetic_a", **(left_overrides or {}))
    b_spec = spec(provider="synthetic_b", **(right_overrides or {}))
    a_path = write_sample(root, "json", left_rows, "left")
    b_path = write_sample(root, "json", right_rows, "right")
    left, right = inspect_sample(a_path, a_spec), inspect_sample(b_path, b_spec)

    def source(name, path):
        checksum = hashlib.sha256(path.read_bytes()).hexdigest()
        return ComparisonSource(
            upstream_origin=name,
            content_sha256=checksum,
            provenance=SourceProvenance(
                source_id=name,
                source_name=name,
                source_document="synthetic verified fixture",
                source_checksum_sha256=checksum,
                is_synthetic=True,
            ),
            verification="VERIFIED",
        )

    config = ReconciliationSpec(
        recorded_at=RECORDED,
        left=source("exchange_a", a_path),
        right=source("exchange_b", b_path),
        calendar=(entry(),) if calendar is None else calendar,
        tolerances=tolerances or Tolerances(),
    )
    return left, right, config


def test_independent_reconciliation_daily_equality_can_hide_stop_and_target(tmp_path):
    from quantedge.quality.historical_reconciliation import reconcile

    wide = row("2025-01-02T09:16:00", h="110", l="90")
    end = row("2025-01-02T09:17:00")
    left, right, config = _independent_case(
        tmp_path,
        [row(h="106", l="94", v="101"), wide, end],
        [row(h="104", l="96"), wide, end],
        tolerances=Tolerances(price_abs=Decimal(1), price_relative=Decimal(0), volume_abs=1),
    )
    report = reconcile(left, right, config)
    assert report == reconcile(left, right, config)
    assert report["minute"]["matched"] == 3
    assert report["minute"]["tolerance_exceedances"]["high"] == 1
    assert report["minute"]["tolerance_exceedances"]["low"] == 1
    assert report["minute"]["tolerance_exceedances"]["volume"] == 0
    worst = report["minute"]["largest_price_differences"][0]
    assert worst["high_values"]["left"] >= 105 > worst["high_values"]["right"]
    assert worst["low_values"]["left"] <= 95 < worst["low_values"]["right"]
    assert report["daily"]["matched"] == 1
    assert report["daily"]["largest_price_differences"] == []
    assert not any(report["daily"]["tolerance_exceedances"].values())
    assert report["left_evidence"]["structurally_clean_sample"]
    assert report["left_evidence"]["verification"] == "VERIFIED"
    assert not report["independent_dataset_verification_granted"]


def test_independent_reconciliation_missing_and_unresolved_sessions(tmp_path):
    from quantedge.quality.historical_reconciliation import reconcile

    left, right, config = _independent_case(
        tmp_path, [row(v="101")], [row(), row("2025-01-02T09:16:00")]
    )
    result = reconcile(left, right, config)
    assert result["minute"]["missing_intervals"]["counts"] == {
        "missing_left": 1,
        "missing_right": 0,
        "missing_both": 1,
    }
    assert result["minute"]["tolerance_exceedances"]["volume"] == 1
    assert result["daily"]["matched"] == 0
    assert result["daily"]["missing_intervals"]["counts"]["missing_both"] == 1

    unresolved = reconcile(left, right, config.model_copy(update={"calendar": ()}))
    assert unresolved["minute"]["matched"] == 0
    assert unresolved["unresolved_session_boundaries"]["unverified_dates"] == [DAY.isoformat()]
    assert unresolved["unresolved_session_boundaries"]["left"]["excluded_boundary_count"] == 1


def test_independent_reconciliation_minute_to_daily_cli(tmp_path, capsys):
    left, right, config = _independent_case(
        tmp_path,
        [row(), row("2025-01-02T09:16:00"), row("2025-01-02T09:17:00")],
        [row(DAY.isoformat(), v="300")],
        right_overrides={"timeframe": Timeframe.D1, "timestamp_semantics": "session_date"},
    )
    args = ["provider-sample-reconcile"]
    for side, sample in (("left", left), ("right", right)):
        spec_file = tmp_path / f"{side}-spec.json"
        spec_file.write_text(sample.spec.model_dump_json())
        args.extend(
            [f"--{side}-spec", str(spec_file), f"--{side}-sample", str(tmp_path / f"{side}.json")]
        )
    config_file = tmp_path / "reconciliation.json"
    config_file.write_text(config.model_dump_json())
    args.extend(["--reconciliation-spec", str(config_file)])
    assert main(args) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["minute"] is None and report["minute_evidence"] == "not_evaluated"
    assert report["daily"]["matched"] == 1
    assert report["daily"]["largest_volume_differences"] == []


def test_independent_reconciliation_action_and_source_validation(tmp_path):
    from quantedge.quality.historical_reconciliation import reconcile

    event = CorporateActionRecord(
        action_id="bonus",
        instrument_id="NSE:EQ:RELIANCE",
        action_type="BONUS",
        ex_date=DAY,
        effective_date=DAY,
        availability_source="OBSERVED",
        availability_time_utc=KNOWN,
        ingestion_time_utc=KNOWN,
        source_id="synthetic",
        source_document="synthetic notice",
        ratio_numerator=1,
        ratio_denominator=1,
    )
    left, right, config = _independent_case(
        tmp_path,
        [row()],
        [row()],
        left_overrides={"actions": (ActionEvidence(event=event, verification="VERIFIED"),)},
        right_overrides={
            "actions": (
                ActionEvidence(
                    event=event.model_copy(update={"ratio_numerator": 2}), verification="VERIFIED"
                ),
            )
        },
    )
    report = reconcile(left, right, config)
    assert report["corporate_actions"]["discrepancies"][0]["reason"] == "different_action_terms"
    assert report["corporate_actions"]["inventory_completeness"] == "unestablished"
    same = config.right.model_copy(update={"upstream_origin": config.left.upstream_origin})
    with pytest.raises(ValueError, match="Independent upstream origins"):
        reconcile(left, right, config.model_copy(update={"right": same}))
    incorrect = config.right.model_copy(update={"content_sha256": "f" * 64})
    with pytest.raises(ValueError, match="does not match"):
        reconcile(left, right, config.model_copy(update={"right": incorrect}))
