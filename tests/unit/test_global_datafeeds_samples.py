"""Synthetic local Global Datafeeds adapter and CLI regressions."""

import hashlib
import json
import stat
import zipfile
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal

import pytest
from pydantic import ValidationError

from quantedge.cli import main
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    DataQualityFlag,
    Exchange,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    TradingDayEntry,
)
from quantedge.market_data.global_datafeeds import PROVIDER, GlobalDatafeedsSampleSpec
from quantedge.quality.global_datafeeds_samples import (
    compare_global_datafeeds,
    inspect_global_datafeeds,
    normalization_plan,
)

DAY = date(2017, 9, 6)
RECORDED = datetime(2017, 10, 1, tzinfo=UTC)
KNOWN = datetime(2017, 9, 1, tzinfo=UTC)
HEADER = "<Ticker>,<Date>,<Time>,<Open>,<High>,<Low>,<Close>,<Volume>,<Open Interest>"
COMBINED = "Symbol,DateTime,Open,High,Low,Close,Vol"


def registry(symbols=("RELIANCE",)):
    return InstrumentRegistry.from_instruments(
        Instrument(
            instrument_id=f"NSE:EQ:{name}",
            instrument_type=InstrumentType.EQUITY,
            exchange=Exchange.NSE,
            segment=MarketSegment.CM,
            symbol=name,
            specifications=(
                InstrumentSpecification(
                    spec_effective_from=KNOWN.date(),
                    lot_size=1,
                    tick_size=Decimal("0.05"),
                    is_tradable=True,
                    provider_symbols={PROVIDER: name},
                ),
            ),
        )
        for name in symbols
    )


def spec(price="vendor_unadjusted", *, end=DAY, minutes=2, **updates):
    calendar = tuple(
        TradingDayEntry(
            trading_date=DAY + timedelta(days=offset),
            is_trading_day=True,
            session=SessionSchedule(local_open=time(9, 15), local_close=time(9, 15 + minutes)),
            source_id="synthetic_gdf_test",
            source_document="synthetic://gdf-minute-fixture",
            availability_time_utc=KNOWN,
            availability_source="OBSERVED",
        )
        for offset in range((end - DAY).days + 1)
    )
    return GlobalDatafeedsSampleSpec.model_validate(
        {
            "inspection_authorized": True,
            "provenance": "synthetic authorized fixture",
            "price_basis": price,
            "adjustment_evidence": "synthetic paired basis declared in fixture",
            "volume_basis": "shares",
            "timezone": "Asia/Kolkata",
            "date_format": "%d-%m-%Y",
            "timestamp_semantics": "last_second",
            "session_policy": "verified_regular",
            "calendar": calendar,
            "start_date": DAY,
            "end_date": end,
            "recorded_at": RECORDED,
            "completeness": "declared_complete",
        }
        | updates
    )


def row(
    when="09:15:59",
    values=(400, 440, 360, 420),
    *,
    volume=25,
    day=DAY,
    combined=False,
    symbol=" reliance ",
):
    date_label = day.strftime("%d-%m-%Y")
    fields = [symbol, f"{date_label} {when}"] if combined else [symbol, date_label, when]
    fields += [*map(str, values), str(volume)]
    if not combined:
        fields.append("0")
    return ",".join(fields)


def content(rows, *, header=HEADER):
    return header + "\n" + "\n".join(rows) + "\n"


def write(path, rows, *, header=HEADER):
    path.write_text(content(rows, header=header), encoding="utf-8")
    return path


def test_csv_and_zip_normalize_both_observed_timestamp_layouts(tmp_path):
    rows = [row(), row("09:16:59")]
    csv = write(tmp_path / "VERIFIED_RAW.csv", rows)
    archive = tmp_path / "vendor-adjusted.zip"
    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as zipped:
        zipped.writestr("two.csv", content([row("09:16:59", combined=True)], header=COMBINED))
        zipped.writestr("nested/one.csv", content([row(combined=True)], header=COMBINED))
    instruments = registry()
    with (
        inspect_global_datafeeds(csv, spec(), instruments) as plain,
        inspect_global_datafeeds(archive, spec(), instruments) as zipped,
    ):
        candles = next(plain.candle_batches())
        assert candles == next(zipped.candle_batches())
        assert plain.report["source_sha256"] == hashlib.sha256(csv.read_bytes()).hexdigest()
        assert plain.report["source_sha256"] != zipped.report["source_sha256"]
        assert plain.report["normalized_sha256"] == zipped.report["normalized_sha256"]
        first = candles[0]
        assert first.instrument_id == "NSE:EQ:RELIANCE"
        assert first.bar_open_time == datetime(2017, 9, 6, 3, 45, tzinfo=UTC)
        assert first.bar_close_time == datetime(2017, 9, 6, 3, 46, tzinfo=UTC)
        assert first.open == 400 and first.volume == 25
        assert first.adjustment_status == AdjustmentStatus.UNVERIFIED
        assert first.availability_source == AvailabilitySource.UNKNOWN
        assert first.availability_time is None
        assert normalization_plan(plain)["dataset_partition"].endswith(".vendor_unadjusted")
    with inspect_global_datafeeds(csv, spec("vendor_adjusted"), instruments) as adjusted:
        first = next(adjusted.candle_batches())[0]
        assert first.adjustment_status == AdjustmentStatus.PROVIDER_ADJUSTED
        assert first.schema_version == "1.1.0"
        assert normalization_plan(adjusted)["dataset_partition"].endswith(".vendor_adjusted")


def test_bounded_comparison_quantifies_bonus_step_and_mismatches(tmp_path):
    other = DAY + timedelta(days=1)
    raw = write(
        tmp_path / "raw.csv",
        [
            row(),
            row("09:16:59"),
            row(day=other, values=(200, 220, 180, 210)),
            row("09:16:59", day=other, values=(200, 220, 180, 210)),
        ],
    )
    adjusted = write(
        tmp_path / "prices.csv",
        [
            row(values=(100, 110, 90, 105)),
            row(day=other, values=(100, 110, 90, 105)),
            row("09:16:59", day=other, values=(100, 111, 90, 105), volume=31),
            row("09:17:59", day=other, values=(100, 110, 90, 105)),
        ],
    )
    instruments = registry()
    with (
        inspect_global_datafeeds(raw, spec(end=other), instruments) as left,
        inspect_global_datafeeds(
            adjusted, spec("vendor_adjusted", end=other), instruments
        ) as right,
    ):
        report = compare_global_datafeeds(left, right)
        assert report == compare_global_datafeeds(left, right)
        assert report["counts"] == {
            "adjusted_only": 1,
            "factor_changes": 1,
            "inconsistent_ratios": 1,
            "matched": 3,
            "price_changed": 3,
            "price_unchanged": 0,
            "symbols_with_price_changes": 1,
            "unadjusted_only": 1,
            "volume_changed": 1,
            "volume_unchanged": 2,
        }
        transition = report["examples"]["factor_changes"][0]
        assert (transition["previous_close_factor"], transition["close_factor"]) == ("4", "2")
        assert report["examples"]["volume_changed"][0]["adjusted_volume"] == 31
        assert right.report["coverage"]["missing_regular_minutes"] == 1
        with pytest.raises(ValueError, match="compatible"):
            compare_global_datafeeds(right, left)


def test_duplicate_keys_across_members_are_removed_and_invalid_rows_are_counted(tmp_path):
    path = tmp_path / "sample.zip"
    with zipfile.ZipFile(path, "w") as zipped:
        zipped.writestr("one.csv", content([row(), row("09:16:59", values=(400, 1, 360, 420))]))
        zipped.writestr(
            "two.csv",
            content(
                [
                    row(values=(404, 440, 360, 420)),
                    "MANGLed,row",
                    '"broken,quote',
                    row("09:16:59", volume=10.5),
                    row("09:16:00"),
                    row("09:17:59", symbol="UNKNOWN"),
                ]
            ),
        )
    with inspect_global_datafeeds(path, spec(), registry()) as sample:
        defects = sample.report["defects"]
        assert defects["duplicate_keys"] == 2
        assert defects["conflicting_keys"] == 1
        assert defects["invalid_ohlcv"] == 2
        assert defects["malformed_row"] == 2
        assert defects["invalid_or_ambiguous_timestamp"] == defects["unmapped_equity"] == 1
        assert sample.report["unique_normalized_candidates"] == 0
        assert sample.report["coverage"]["missing_regular_minutes"] == 2


@pytest.mark.parametrize(
    "when,semantics",
    [
        ("09:15:59", "bar_open"),
        ("09:15:59", "bar_close"),
        ("09:15:25", "last_second"),
    ],
)
def test_clock_label_convention_must_match(tmp_path, when, semantics):
    path = write(tmp_path / "tape.csv", [row(when)])
    with inspect_global_datafeeds(path, spec(timestamp_semantics=semantics), registry()) as sample:
        assert sample.report["defects"]["invalid_or_ambiguous_timestamp"] == 1


def test_timezone_fold_is_rejected_and_unclassified_sessions_are_visible(tmp_path):
    day = date(2017, 11, 5)
    config = spec(
        timezone="America/New_York",
        session_policy="unclassified",
        calendar=(),
        start_date=day,
        end_date=day,
        recorded_at=datetime(2017, 12, 1, tzinfo=UTC),
    )
    tape = write(tmp_path / "tape.csv", [row("01:30:59", day=day), row("04:30:59", day=day)])
    with inspect_global_datafeeds(tape, config, registry()) as sample:
        assert sample.report["defects"]["invalid_or_ambiguous_timestamp"] == 1
        assert sample.report["session_counts"] == {"unverified_session": 1}
        assert sample.report["coverage"]["missing_regular_minutes"] is None
        first = next(sample.candle_batches())[0]
        assert DataQualityFlag.UNVERIFIED_CALENDAR_DATE in first.quality_flags


@pytest.mark.parametrize("name", ["../escaped.csv", "/root.csv", "bad\\windows.csv", "nested.zip"])
def test_zip_rejects_unsafe_paths_and_nested_archives(tmp_path, name):
    path = tmp_path / "unsafe.zip"
    with zipfile.ZipFile(path, "w") as zipped:
        zipped.writestr(name, content([row()]))
    with pytest.raises(ValueError, match="ZIP"), inspect_global_datafeeds(path, spec(), registry()):
        pass
    assert not (tmp_path / "escaped.csv").exists()


def test_zip_rejects_symlinks_and_conflicting_member_names(tmp_path):
    path = tmp_path / "symlink.zip"
    info = zipfile.ZipInfo("alias.csv")
    info.create_system = 3
    info.external_attr = (stat.S_IFLNK | 0o777) << 16
    with zipfile.ZipFile(path, "w") as zipped:
        zipped.writestr(info, "other.csv")
    with (
        pytest.raises(ValueError, match="Unsafe"),
        inspect_global_datafeeds(path, spec(), registry()),
    ):
        pass
    path = tmp_path / "duplicate.zip"
    with zipfile.ZipFile(path, "w") as zipped:
        for name in ("One.csv", "one.csv"):
            zipped.writestr(name, content([row()]))
    with (
        pytest.raises(ValueError, match="Unsafe"),
        inspect_global_datafeeds(path, spec(), registry()),
    ):
        pass


def test_bad_header_and_missing_provenance_fail_closed(tmp_path):
    tape = write(tmp_path / "tape.csv", [row()], header="Ticker,Date,Date,Price")
    with (
        pytest.raises(ValueError, match="header"),
        inspect_global_datafeeds(tape, spec(), registry()),
    ):
        pass
    with pytest.raises(ValidationError, match="provenance"):
        spec(adjustment_evidence=" ")


def test_cli_inspect_plan_and_compare_without_warehouse(tmp_path, capsys):
    registry_path = tmp_path / "registry.json"
    registry_path.write_text(registry().to_canonical_json())
    raw_spec, adjusted_spec = tmp_path / "raw.json", tmp_path / "adjusted.json"
    raw_spec.write_text(spec().model_dump_json())
    adjusted_spec.write_text(spec("vendor_adjusted").model_dump_json())
    raw = write(tmp_path / "raw.csv", [row()])
    adjusted = write(tmp_path / "adjusted.csv", [row(values=(100, 110, 90, 105))])
    args = ["--registry", str(registry_path)]
    for command in ("gdf-sample-inspect", "gdf-sample-plan"):
        assert main([command, *args, "--sample", str(raw), "--spec", str(raw_spec)]) == 0
        report = json.loads(capsys.readouterr().out)
        assert report["authoritative_warehouse_publication"] is False
        assert report["unique_normalized_candidates"] == 1
    assert (
        main(
            [
                "gdf-sample-compare",
                *args,
                "--unadjusted-spec",
                str(raw_spec),
                "--unadjusted-sample",
                str(raw),
                "--adjusted-spec",
                str(adjusted_spec),
                "--adjusted-sample",
                str(adjusted),
            ]
        )
        == 0
    )
    assert json.loads(capsys.readouterr().out)["counts"]["matched"] == 1
    assert not list(tmp_path.rglob("*.sqlite")) and not list(tmp_path.rglob("*.parquet"))


def test_zip_expansion_limit_is_enforced_before_reading_member(tmp_path, monkeypatch):
    from quantedge.market_data import global_datafeeds

    monkeypatch.setattr(global_datafeeds, "MAX_EXPANDED_BYTES", 32)
    path = tmp_path / "too-large.zip"
    with zipfile.ZipFile(path, "w", compression=zipfile.ZIP_DEFLATED) as zipped:
        zipped.writestr("valid.csv", content([row()]))
    with (
        pytest.raises(ValueError, match="expansion"),
        inspect_global_datafeeds(path, spec(), registry()),
    ):
        pass


def test_post_close_evidence_is_flagged_and_left_out_of_regular_coverage(tmp_path):
    tape = write(tmp_path / "tape.csv", [row(), row("09:17:59")])
    with inspect_global_datafeeds(tape, spec(), registry()) as sample:
        assert sample.report["coverage"]["missing_regular_minutes"] == 1
        assert sample.report["canonical_quarantined_rows"] == 1
        assert sample.report["session_counts"]["unresolved_post_close"] == 1
        candle = next(sample.candle_batches())[-1]
        assert DataQualityFlag.UNRESOLVED_CLOSING_AUCTION in candle.quality_flags


@pytest.mark.parametrize(("clock", "when"), [("bar_open", "09:15:00"), ("bar_close", "09:16:00")])
def test_explicit_open_and_exclusive_close_conventions(tmp_path, clock, when):
    tape = write(tmp_path / "tape.csv", [row(when)])
    with inspect_global_datafeeds(tape, spec(timestamp_semantics=clock), registry()) as sample:
        assert next(sample.candle_batches())[0].bar_open_time.hour == 3
        assert next(sample.candle_batches())[0].bar_open_time.minute == 45
