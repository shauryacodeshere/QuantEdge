"""Unit tests for canonical instrument contracts and point-in-time InstrumentRegistry."""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal

import pytest
from pydantic import ValidationError

from quantedge.market_data import (
    AmbiguousInstrumentMappingError,
    DerivativeMetadata,
    Exchange,
    ExerciseStyle,
    Instrument,
    InstrumentNotFoundError,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketDataValidationError,
    MarketSegment,
    OptionType,
    SettlementType,
)


def _equity_fixture(
    *,
    instrument_id: str = "NSE:EQ:SYNTH_ALPHA",
    symbol: str = "SYNTH_ALPHA",
    listing_date: date | None = date(2020, 1, 1),
    delisting_date: date | None = None,
    provider_symbol: str = "NSE:SYNTH_ALPHA-EQ",
) -> Instrument:
    return Instrument(
        instrument_id=instrument_id,
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol=symbol,
        listing_date=listing_date,
        delisting_date=delisting_date,
        settlement_type=SettlementType.PHYSICAL,
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2020, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"fyers": provider_symbol},
            ),
        ),
    )


@pytest.mark.unit
def test_equity_and_non_tradable_index_validation() -> None:
    eq = _equity_fixture()
    assert eq.specifications[0].is_tradable is True

    idx = Instrument(
        instrument_id="NSE:IDX:SYNTH_50",
        instrument_type=InstrumentType.INDEX,
        exchange=Exchange.NSE,
        segment=MarketSegment.INDEX,
        symbol="SYNTH_50",
        settlement_type=SettlementType.NONE,
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2015, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=False,
                provider_symbols={"fyers": "NSE:SYNTH50-INDEX"},
            ),
        ),
    )
    assert idx.specifications[0].is_tradable is False

    # Index marked tradable must be rejected.
    with pytest.raises(ValidationError, match="is_tradable=False"):
        Instrument(
            instrument_id="NSE:IDX:BAD",
            instrument_type=InstrumentType.INDEX,
            exchange=Exchange.NSE,
            segment=MarketSegment.INDEX,
            symbol="BAD_IDX",
            settlement_type=SettlementType.NONE,
            specifications=(
                InstrumentSpecification(
                    spec_effective_from=date(2020, 1, 1),
                    lot_size=1,
                    tick_size=Decimal("0.05"),
                    is_tradable=True,
                ),
            ),
        )


@pytest.mark.unit
def test_derivative_extension_contracts_validate_invariants() -> None:
    fut = Instrument(
        instrument_id="NSE:FUT:SYNTH50:2026-03-26",
        instrument_type=InstrumentType.FUTURE,
        exchange=Exchange.NSE,
        segment=MarketSegment.FO,
        symbol="SYNTH50FUT",
        underlying_id="NSE:IDX:SYNTH_50",
        expiry_date=date(2026, 3, 26),
        settlement_type=SettlementType.CASH,
        derivative_metadata=DerivativeMetadata(series_type="MONTHLY"),
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2026, 1, 1),
                spec_effective_to=date(2026, 3, 26),
                lot_size=50,
                tick_size=Decimal("0.05"),
                is_tradable=True,
            ),
        ),
    )
    assert fut.expiry_date == date(2026, 3, 26)

    opt = Instrument(
        instrument_id="NSE:OPT:SYNTH50:2026-03-26:22000:CE",
        instrument_type=InstrumentType.OPTION,
        exchange=Exchange.NSE,
        segment=MarketSegment.FO,
        symbol="SYNTH50CE",
        underlying_id="NSE:IDX:SYNTH_50",
        expiry_date=date(2026, 3, 26),
        strike_price=Decimal("22000.00"),
        option_type=OptionType.CALL,
        exercise_style=ExerciseStyle.EUROPEAN,
        settlement_type=SettlementType.CASH,
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2026, 1, 1),
                spec_effective_to=date(2026, 3, 26),
                lot_size=50,
                tick_size=Decimal("0.05"),
                is_tradable=True,
            ),
        ),
    )
    assert opt.option_type == OptionType.CALL

    with pytest.raises(ValidationError, match="OPTION instruments require"):
        Instrument(
            instrument_id="NSE:OPT:INVALID",
            instrument_type=InstrumentType.OPTION,
            exchange=Exchange.NSE,
            segment=MarketSegment.FO,
            symbol="BADOPT",
            underlying_id="NSE:IDX:SYNTH_50",
            expiry_date=date(2026, 3, 26),
            settlement_type=SettlementType.CASH,
            specifications=(
                InstrumentSpecification(
                    spec_effective_from=date(2026, 1, 1),
                    lot_size=50,
                    tick_size=Decimal("0.05"),
                    is_tradable=True,
                ),
            ),
        )


@pytest.mark.unit
def test_registry_point_in_time_symbol_provider_and_versioned_specs() -> None:
    # Old company delisted in 2022, symbol reused by new company in 2023.
    old_eq = _equity_fixture(
        instrument_id="NSE:EQ:SYNTH_OLD",
        symbol="SYNTH_REUSED",
        listing_date=date(2018, 1, 1),
        delisting_date=date(2022, 12, 31),
        provider_symbol="NSE:SYNTH_OLD-EQ",
    )
    new_eq = Instrument(
        instrument_id="NSE:EQ:SYNTH_NEW",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="SYNTH_REUSED",
        listing_date=date(2023, 1, 15),
        settlement_type=SettlementType.PHYSICAL,
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2023, 1, 15),
                spec_effective_to=date(2023, 12, 31),
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"fyers": "NSE:SYNTH_NEW_V1-EQ"},
            ),
            InstrumentSpecification(
                spec_effective_from=date(2024, 1, 1),
                lot_size=1,
                tick_size=Decimal("0.01"),
                is_tradable=True,
                provider_symbols={"fyers": "NSE:SYNTH_NEW_V2-EQ"},
            ),
        ),
    )

    registry = InstrumentRegistry.from_instruments([new_eq, old_eq])
    assert registry.get("NSE:EQ:SYNTH_OLD").instrument_id == "NSE:EQ:SYNTH_OLD"

    # Point-in-time resolution
    assert registry.resolve_by_symbol("SYNTH_REUSED", as_of=date(2021, 6, 1)).instrument_id == (
        "NSE:EQ:SYNTH_OLD"
    )
    assert registry.resolve_by_symbol("SYNTH_REUSED", as_of=date(2024, 6, 1)).instrument_id == (
        "NSE:EQ:SYNTH_NEW"
    )
    assert (
        registry.resolve_by_provider_symbol(
            "fyers", "NSE:SYNTH_NEW_V1-EQ", as_of=date(2023, 6, 1)
        ).instrument_id
        == "NSE:EQ:SYNTH_NEW"
    )
    assert registry.get_specification("NSE:EQ:SYNTH_NEW", as_of=date(2024, 6, 1)).tick_size == (
        Decimal("0.01")
    )

    # Gap between delisting and re-listing resolves to InstrumentNotFoundError
    with pytest.raises(InstrumentNotFoundError):
        registry.resolve_by_symbol("SYNTH_REUSED", as_of=date(2023, 1, 5))

    with pytest.raises(InstrumentNotFoundError):
        registry.get("NSE:EQ:UNKNOWN")


@pytest.mark.unit
def test_registry_detects_ambiguous_mappings_and_serializes_deterministically() -> None:
    eq_a = _equity_fixture(
        instrument_id="NSE:EQ:A",
        symbol="DUP_SYM",
        provider_symbol="NSE:SHARED-EQ",
    )
    eq_b = _equity_fixture(
        instrument_id="NSE:EQ:B",
        symbol="DUP_SYM",
        provider_symbol="NSE:OTHER-EQ",
    )
    with pytest.raises(AmbiguousInstrumentMappingError):
        InstrumentRegistry.from_instruments([eq_a, eq_b])

    eq_c = _equity_fixture(
        instrument_id="NSE:EQ:C",
        symbol="SYM_C",
        provider_symbol="NSE:SHARED-EQ",
    )
    with pytest.raises(AmbiguousInstrumentMappingError):
        InstrumentRegistry.from_instruments([eq_a, eq_c])

    reg1 = InstrumentRegistry.from_instruments(
        [
            eq_a,
            _equity_fixture(instrument_id="NSE:EQ:Z", symbol="SYM_Z", provider_symbol="NSE:Z-EQ"),
        ]
    )
    reg2 = InstrumentRegistry.from_instruments(
        [
            _equity_fixture(instrument_id="NSE:EQ:Z", symbol="SYM_Z", provider_symbol="NSE:Z-EQ"),
            eq_a,
        ]
    )
    assert reg1.to_canonical_json() == reg2.to_canonical_json()
    restored = InstrumentRegistry.from_canonical_json(reg1.to_canonical_json())
    assert len(restored) == 2
    assert restored.get("NSE:EQ:A") == eq_a


@pytest.mark.unit
def test_historical_ticker_change_reuse_immutability_and_schema_version() -> None:
    # Stable identity across a ticker change, plus reuse of old ticker after effective end.
    raw_provider_dict = {"fyers": "NSE:RENAMED-EQ"}
    renamed_eq = Instrument(
        instrument_id="NSE:EQ:SYNTH_STABLE_ID",
        instrument_type=InstrumentType.EQUITY,
        exchange=Exchange.NSE,
        segment=MarketSegment.CM,
        symbol="NEW_SYM",
        listing_date=date(2020, 1, 1),
        settlement_type=SettlementType.PHYSICAL,
        specifications=(
            InstrumentSpecification(
                spec_effective_from=date(2020, 1, 1),
                spec_effective_to=date(2022, 12, 31),
                symbol="OLD_SYM",
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols=raw_provider_dict,
            ),
            InstrumentSpecification(
                spec_effective_from=date(2023, 1, 1),
                symbol="NEW_SYM",
                lot_size=1,
                tick_size=Decimal("0.05"),
                is_tradable=True,
                provider_symbols={"fyers": "NSE:NEW_SYM-EQ"},
            ),
        ),
    )

    # Mutating original input dict must not affect the frozen spec mapping.
    raw_provider_dict["fyers"] = "NSE:MUTATED-EQ"
    assert renamed_eq.specifications[0].provider_symbols["fyers"] == "NSE:RENAMED-EQ"
    with pytest.raises(TypeError):
        renamed_eq.specifications[0].provider_symbols["fyers"] = "NSE:HACKED"  # type: ignore[index]

    reuser_eq = _equity_fixture(
        instrument_id="NSE:EQ:SYNTH_REUSER",
        symbol="OLD_SYM",
        listing_date=date(2023, 6, 1),
        provider_symbol="NSE:REUSER-EQ",
    )

    registry = InstrumentRegistry.from_instruments([renamed_eq, reuser_eq])
    assert (
        registry.resolve_by_symbol("OLD_SYM", as_of=date(2021, 5, 1)).instrument_id
        == "NSE:EQ:SYNTH_STABLE_ID"
    )
    assert (
        registry.resolve_by_symbol("NEW_SYM", as_of=date(2024, 5, 1)).instrument_id
        == "NSE:EQ:SYNTH_STABLE_ID"
    )
    assert (
        registry.resolve_by_symbol("OLD_SYM", as_of=date(2024, 5, 1)).instrument_id
        == "NSE:EQ:SYNTH_REUSER"
    )

    # Overlapping ticker reuse on 2022-06-01 must be rejected.
    overlapping_eq = _equity_fixture(
        instrument_id="NSE:EQ:OVERLAP",
        symbol="OLD_SYM",
        listing_date=date(2022, 1, 1),
        provider_symbol="NSE:OVERLAP-EQ",
    )
    with pytest.raises(AmbiguousInstrumentMappingError):
        InstrumentRegistry.from_instruments([renamed_eq, overlapping_eq])

    # Unsupported registry schema version rejected on deserialization.
    bad_payload = json.loads(registry.to_canonical_json())
    bad_payload["schema_version"] = "9.9.9"
    with pytest.raises(MarketDataValidationError, match="Unsupported InstrumentRegistry"):
        InstrumentRegistry.from_canonical_json(json.dumps(bad_payload))
