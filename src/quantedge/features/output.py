"""Stable long-form feature records for Polars and optional Parquet export."""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType

import polars as pl

from quantedge.features.contracts import FeatureValue
from quantedge.features.regime_contracts import RegimeObservation, RegimeScope
from quantedge.market_data import Timeframe

FEATURE_SCHEMA = pl.Schema(
    {
        "manifest_id": pl.String(),
        "feature_id": pl.String(),
        "instrument_id": pl.String(),
        "timeframe": pl.String(),
        "adjustment_status": pl.String(),
        "decision_time_utc": pl.Datetime("us", "UTC"),
        "bar_close_time_utc": pl.Datetime("us", "UTC"),
        "effective_availability_time_utc": pl.Datetime("us", "UTC"),
        "availability_source": pl.String(),
        "includes_estimated_inputs": pl.Boolean(),
        "value": pl.Float64(),
        "status": pl.String(),
        "reason": pl.String(),
    }
)


def feature_frame(values: Iterable[FeatureValue]) -> pl.DataFrame:
    """Export a caller-sized chunk. Persist the matching manifest alongside any frames."""
    return pl.DataFrame(
        (tuple(getattr(value, column) for column in FEATURE_SCHEMA) for value in values),
        schema=FEATURE_SCHEMA,
        orient="row",
    )


@dataclass(frozen=True, slots=True)
class FeatureView:
    """Features emitted at this decision only. A missing lookup means no emission."""

    decision_time_utc: datetime
    _values: Mapping[tuple[str, Timeframe, str], FeatureValue]
    regimes: tuple[RegimeObservation, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "_values", MappingProxyType(dict(self._values)))
        if any(item.decision_time_utc != self.decision_time_utc for item in self.regimes):
            raise ValueError("Feature view received a regime for a different decision.")

    @classmethod
    def from_values(
        cls,
        decision_time_utc: datetime,
        values: Iterable[FeatureValue],
        regimes: tuple[RegimeObservation, ...] = (),
    ) -> "FeatureView":
        latest: dict[tuple[str, Timeframe, str], FeatureValue] = {}
        for value in values:
            if value.decision_time_utc != decision_time_utc:
                raise ValueError("Feature view received a value for a different decision.")
            latest[(value.instrument_id, value.timeframe, value.feature_id)] = value
        return cls(decision_time_utc, latest, regimes)

    @property
    def values(self) -> tuple[FeatureValue, ...]:
        """Latest numeric feature readings at this decision."""
        return tuple(self._values.values())

    def get(self, instrument_id: str, timeframe: Timeframe, feature_id: str) -> FeatureValue | None:
        return self._values.get((instrument_id, timeframe, feature_id))

    def get_regime(
        self,
        instrument_id: str,
        timeframe: Timeframe,
        regime_id: str,
        *,
        scope: RegimeScope = RegimeScope.INSTRUMENT,
    ) -> RegimeObservation | None:
        return next(
            (
                item
                for item in self.regimes
                if (item.instrument_id, item.timeframe, item.regime_id, item.scope)
                == (instrument_id, timeframe, regime_id, scope)
            ),
            None,
        )
