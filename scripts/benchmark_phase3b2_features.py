"""Measure the 3B.2 indicator and alignment set over synthetic OHLCV candles."""

import json

from scripts.benchmark_phase3a_features import benchmark

from quantedge.features import AlignmentSpec, FeatureConfig, FeatureSpec
from quantedge.features.contracts import ADVANCED_KINDS, DEPENDENT_KINDS, FeatureKind
from quantedge.market_data import Timeframe


def main() -> None:
    dependency = AlignmentSpec(
        timeframe=Timeframe.M1,
        instrument_id="NSE:EQ:SYNTH_001",
        max_age_seconds=60,
        max_points=2,
    )
    higher_timeframe = AlignmentSpec(
        timeframe=Timeframe.M5,
        instrument_id="NSE:EQ:SYNTH_001",
        max_age_seconds=240,
        max_points=2,
    )
    specs = tuple(
        FeatureSpec(
            kind=kind,
            timeframe=Timeframe.M1,
            alignment=(
                higher_timeframe
                if kind == FeatureKind.ALIGNED_VALUE
                else dependency
                if kind in DEPENDENT_KINDS
                else None
            ),
        )
        for kind in sorted(ADVANCED_KINDS)
    )
    print(
        json.dumps(
            benchmark(FeatureConfig(specs=specs), volatile=True, varying_volume=True), indent=2
        )
    )


if __name__ == "__main__":
    main()
