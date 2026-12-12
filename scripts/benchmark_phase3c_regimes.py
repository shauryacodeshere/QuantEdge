"""Time regime classification separately within one synthetic OHLCV workload."""

import json
import platform
from time import perf_counter
from unittest.mock import patch

from scripts.benchmark_phase3a_features import benchmark

from quantedge.features import (
    FeatureConfig,
    FeatureEngine,
    FeatureKind,
    FeatureSpec,
    RegimeScope,
    RegimeSpec,
)
from quantedge.features.regimes import RegimeState
from quantedge.market_data import Timeframe


def main() -> None:
    fast, slow, adx, atr = (
        FeatureSpec(kind=kind, timeframe=Timeframe.M1, periods=period)
        for kind, period in (
            (FeatureKind.EMA, 12),
            (FeatureKind.EMA, 26),
            (FeatureKind.ADX, 14),
            (FeatureKind.NORMALIZED_ATR, 14),
        )
    )
    regime = RegimeSpec(
        timeframe=Timeframe.M1,
        fast_ema_id=fast.feature_id,
        slow_ema_id=slow.feature_id,
        adx_id=adx.feature_id,
        volatility_id=atr.feature_id,
        max_age_seconds=60,
        reference_window=100,
        confirmation=2,
    )
    market = RegimeSpec.model_validate(
        {
            **regime.model_dump(),
            "scope": RegimeScope.BENCHMARK,
            "instrument_id": "NSE:EQ:SYNTH_001",
        }
    )
    config = FeatureConfig(specs=(fast, slow, adx, atr), regimes=(regime, market))
    advance_regimes = RegimeState.advance
    advance_features = FeatureEngine._advance_group
    regime_seconds = feature_seconds = 0.0

    def timed_regimes(self, *args):
        nonlocal regime_seconds
        started = perf_counter()
        values = advance_regimes(self, *args)
        regime_seconds += perf_counter() - started
        return values

    def timed_features(self, *args):
        nonlocal feature_seconds
        started = perf_counter()
        values = advance_features(self, *args)
        feature_seconds += perf_counter() - started
        return values

    with (
        patch.object(RegimeState, "advance", timed_regimes),
        patch.object(FeatureEngine, "_advance_group", timed_features),
    ):
        report = benchmark(config, volatile=True, varying_volume=True)
    report["regime_kernel_seconds"] = regime_seconds
    report["feature_stage_seconds"] = feature_seconds
    report["python"] = platform.python_version()
    report["machine"] = platform.machine()
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
