"""Provider-independent point-in-time instrument registry.

Design note:
- Universe membership (e.g., Nifty 50 / Nifty 500 historical constituents) is strictly
  separate from `Instrument` identity and must never be inferred from current lists.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import date

from pydantic import ValidationError

from quantedge.market_data.exceptions import (
    AmbiguousInstrumentMappingError,
    InstrumentNotFoundError,
    MarketDataValidationError,
)
from quantedge.market_data.instruments import (
    Exchange,
    Instrument,
    InstrumentLifecycleEvent,
    InstrumentLifecycleEventType,
    InstrumentSpecification,
    InstrumentTradingStatus,
    InstrumentType,
)

SUPPORTED_REGISTRY_SCHEMA_VERSIONS = frozenset({"1.0.0", "1.1.0"})


def _ranges_overlap(
    start_a: date | None,
    end_a: date | None,
    start_b: date | None,
    end_b: date | None,
) -> bool:
    """Return True if two optional inclusive date intervals overlap."""
    effective_start_a = start_a or date.min
    effective_end_a = end_a or date.max
    effective_start_b = start_b or date.min
    effective_end_b = end_b or date.max
    return effective_start_a <= effective_end_b and effective_start_b <= effective_end_a


class InstrumentRegistry:
    """Deterministic, point-in-time registry of canonical instruments."""

    def __init__(self, instruments: Iterable[Instrument] = ()) -> None:
        self._by_id: dict[str, Instrument] = {}
        self._provider_candidates: dict[tuple[str, str], list[Instrument]] = {}
        for inst in sorted(instruments, key=lambda item: item.instrument_id):
            self._register(inst)

    def _register(self, instrument: Instrument) -> None:
        if instrument.instrument_id in self._by_id:
            raise AmbiguousInstrumentMappingError(
                f"Duplicate instrument_id registered: {instrument.instrument_id}"
            )

        new_symbol_windows = instrument.effective_symbol_windows()

        for existing in self._by_id.values():
            # Check time-versioned symbol overlap within same exchange and instrument_type.
            if (
                existing.exchange == instrument.exchange
                and existing.instrument_type == instrument.instrument_type
            ):
                for sym_a, start_a, end_a in existing.effective_symbol_windows():
                    for sym_b, start_b, end_b in new_symbol_windows:
                        if sym_a == sym_b and _ranges_overlap(start_a, end_a, start_b, end_b):
                            raise AmbiguousInstrumentMappingError(
                                f"Overlapping active symbol mapping for "
                                f"{instrument.exchange.value}:"
                                f"{instrument.instrument_type.value}:{sym_b}."
                            )

            # Check overlapping provider-symbol mappings across specifications.
            for spec_a in existing.specifications:
                for spec_b in instrument.specifications:
                    if not _ranges_overlap(
                        spec_a.spec_effective_from,
                        spec_a.spec_effective_to,
                        spec_b.spec_effective_from,
                        spec_b.spec_effective_to,
                    ):
                        continue
                    for provider, prov_symbol in spec_b.provider_symbols.items():
                        if spec_a.provider_symbols.get(provider) == prov_symbol:
                            raise AmbiguousInstrumentMappingError(
                                f"Conflicting provider mapping ({provider}:{prov_symbol}) "
                                f"between {existing.instrument_id} and {instrument.instrument_id}."
                            )

        self._by_id[instrument.instrument_id] = instrument
        aliases = {
            (provider, symbol)
            for spec in instrument.specifications
            for provider, symbol in spec.provider_symbols.items()
        }
        for alias in aliases:
            self._provider_candidates.setdefault(alias, []).append(instrument)

    @classmethod
    def from_instruments(cls, instruments: Iterable[Instrument]) -> InstrumentRegistry:
        """Construct an immutable-view registry from canonical Instrument objects."""
        return cls(instruments=instruments)

    def __len__(self) -> int:
        return len(self._by_id)

    def __contains__(self, instrument_id: str) -> bool:
        return instrument_id in self._by_id

    def get(self, instrument_id: str) -> Instrument:
        """Return Instrument by stable ID or raise InstrumentNotFoundError."""
        inst = self._by_id.get(instrument_id)
        if inst is None:
            raise InstrumentNotFoundError(f"Unknown instrument_id: {instrument_id}")
        return inst

    def find(self, instrument_id: str) -> Instrument | None:
        """Return Instrument by stable ID or None if absent."""
        return self._by_id.get(instrument_id)

    def list_instruments(
        self, *, instrument_type: InstrumentType | None = None
    ) -> tuple[Instrument, ...]:
        """Return registered instruments deterministically sorted by instrument_id."""
        items: Iterable[Instrument] = self._by_id.values()
        if instrument_type is not None:
            items = [inst for inst in items if inst.instrument_type == instrument_type]
        return tuple(sorted(items, key=lambda inst: inst.instrument_id))

    def get_specification(self, instrument_id: str, *, as_of: date) -> InstrumentSpecification:
        """Resolve versioned instrument specification active on `as_of`."""
        return self.get(instrument_id).specification_on(as_of)

    def resolve_by_symbol(
        self,
        symbol: str,
        *,
        as_of: date,
        exchange: Exchange = Exchange.NSE,
        instrument_type: InstrumentType | None = None,
    ) -> Instrument:
        """Resolve active instrument by time-versioned exchange symbol on `as_of`."""
        target_symbol = symbol.strip()
        matches: list[Instrument] = []
        for inst in self._by_id.values():
            if inst.exchange != exchange:
                continue
            if instrument_type is not None and inst.instrument_type != instrument_type:
                continue
            try:
                if inst.symbol_on(as_of) == target_symbol:
                    matches.append(inst)
            except InstrumentNotFoundError:
                continue

        if not matches:
            raise InstrumentNotFoundError(
                f"No active instrument for symbol={target_symbol!r} on {as_of.isoformat()}."
            )
        if len(matches) > 1:
            ids = ", ".join(m.instrument_id for m in matches)
            raise AmbiguousInstrumentMappingError(
                f"Ambiguous symbol {target_symbol!r} on {as_of.isoformat()}: {ids}"
            )
        return matches[0]

    def resolve_by_provider_symbol(
        self,
        provider: str,
        provider_symbol: str,
        *,
        as_of: date,
    ) -> Instrument:
        """Resolve active instrument by provider symbol mapping on `as_of`."""
        normalized_provider = provider.strip().lower()
        normalized_symbol = provider_symbol.strip()
        matches: list[Instrument] = []
        for inst in self._provider_candidates.get((normalized_provider, normalized_symbol), []):
            if not inst.is_active_on(as_of):
                continue
            try:
                spec = inst.specification_on(as_of)
            except InstrumentNotFoundError:
                continue
            if spec.provider_symbols.get(normalized_provider) == normalized_symbol:
                matches.append(inst)

        if not matches:
            raise InstrumentNotFoundError(
                f"No active instrument for {normalized_provider}:{normalized_symbol} "
                f"on {as_of.isoformat()}."
            )
        if len(matches) > 1:
            ids = ", ".join(m.instrument_id for m in matches)
            raise AmbiguousInstrumentMappingError(
                f"Ambiguous provider mapping {normalized_provider}:{normalized_symbol} "
                f"on {as_of.isoformat()}: {ids}"
            )
        return matches[0]

    def lifecycle_events_for(self, instrument_id: str) -> tuple[InstrumentLifecycleEvent, ...]:
        """Return ordered lifecycle events for `instrument_id`."""
        return self.get(instrument_id).lifecycle_events

    def trading_status_on(self, instrument_id: str, as_of: date) -> InstrumentTradingStatus:
        """Return point-in-time listing/suspension/delisting status for `instrument_id`."""
        return self.get(instrument_id).trading_status_on(as_of)

    def resolve_successor_chain(self, instrument_id: str) -> tuple[str, ...]:
        """Return ordered merger successor ID lineage without ever merging price series."""
        visited: list[str] = [self.get(instrument_id).instrument_id]
        seen: set[str] = {visited[0]}
        cur_id = visited[0]
        while True:
            cur_inst = self.find(cur_id)
            if cur_inst is None:
                break
            next_id: str | None = None
            for ev in cur_inst.lifecycle_events:
                if (
                    ev.event_type == InstrumentLifecycleEventType.MERGER_SUCCESSOR
                    and ev.successor_instrument_id is not None
                ):
                    next_id = ev.successor_instrument_id
            if next_id is None or next_id in seen:
                break
            seen.add(next_id)
            visited.append(next_id)
            cur_id = next_id
        return tuple(visited)

    def to_canonical_json(self) -> str:
        """Deterministically serialize the registry sorted by instrument_id."""
        has_lifecycle = any(inst.lifecycle_events for inst in self._by_id.values())
        payload = {
            "schema_version": "1.1.0" if has_lifecycle else "1.0.0",
            "instruments": [
                inst.model_dump(mode="json")
                for inst in sorted(self._by_id.values(), key=lambda item: item.instrument_id)
            ],
        }
        return json.dumps(payload, sort_keys=True, indent=2)

    @classmethod
    def from_canonical_json(cls, payload: str) -> InstrumentRegistry:
        """Deserialize and validate a registry deterministically from canonical JSON."""
        try:
            raw = json.loads(payload)
        except json.JSONDecodeError as exc:
            raise MarketDataValidationError(f"Invalid registry JSON payload: {exc}") from None

        if not isinstance(raw, dict):
            raise MarketDataValidationError("Registry JSON payload must decode to an object.")

        schema_version = raw.get("schema_version")
        if schema_version not in SUPPORTED_REGISTRY_SCHEMA_VERSIONS:
            raise MarketDataValidationError(
                f"Unsupported InstrumentRegistry schema_version: {schema_version!r}"
            )

        raw_instruments = raw.get("instruments")
        if not isinstance(raw_instruments, list):
            raise MarketDataValidationError("Registry JSON 'instruments' field must be a list.")

        try:
            instruments = [Instrument.model_validate(item) for item in raw_instruments]
        except ValidationError as exc:
            raise MarketDataValidationError(
                f"Invalid instrument definition in registry JSON: {exc}"
            ) from None
        return cls(instruments=instruments)
