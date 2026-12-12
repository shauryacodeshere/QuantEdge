"""Measure the full 3B.1 reference indicator set over synthetic OHLC candles."""

import json

from scripts.benchmark_phase3a_features import benchmark

from quantedge.features import FeatureConfig, FeatureKind, FeatureSpec
from quantedge.features.contracts import ADVANCED_KINDS
from quantedge.market_data import Timeframe


def main() -> None:
    specs = tuple(
        FeatureSpec(
            kind=kind,
            timeframe=Timeframe.M1,
            **(
                {"periods": 20}
                if kind
                in {
                    FeatureKind.SMA,
                    FeatureKind.EMA,
                }
                else {}
            ),
        )
        for kind in FeatureKind
        if kind not in ADVANCED_KINDS and kind != FeatureKind.NORMALIZED_ATR
    )
    print(json.dumps(benchmark(FeatureConfig(specs=specs), volatile=True), indent=2))


if __name__ == "__main__":
    main()
