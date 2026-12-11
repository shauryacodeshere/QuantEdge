"""Independent financial examples for offline analytics."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from random import Random

import pytest

from quantedge.analytics.contracts import (
    AnalyticsConfig,
    BenchmarkInput,
    BenchmarkPoint,
    Point,
    digest,
    valid,
)
from quantedge.analytics.metrics import Drawdowns, aggregate, cagr, relative, risk
from quantedge.market_data import IST

D = Decimal
T = datetime(2025, 1, 1, 10, tzinfo=UTC)


def test_sample_volatility_and_all_sample_downside() -> None:
    # Mean 1%, sample variance .0008, downside population second moment .00005.
    cfg = AnalyticsConfig(annualization_factor=D(4))
    result = risk([D("-.01"), D(".03")], [], cfg, valid(1), D("-.25"))
    assert float(result.volatility.value) == pytest.approx(0.05656854249)
    assert float(result.sharpe.value) == pytest.approx(0.7071067812)
    assert float(result.sortino.value) == pytest.approx(2.828427125)
    assert result.calmar.value == 4
    cfg = AnalyticsConfig(
        annualization_factor=D(2), annual_risk_free=D(".21"), annual_target=D(".21")
    )
    adjusted = risk([D("0"), D(".1")], [], cfg, valid(0), D(0))
    assert float(adjusted.sharpe.value) == pytest.approx(-1)
    assert float(adjusted.sortino.value) == pytest.approx(-1)
    assert risk([D(0)], [], cfg, valid(0), D(0)).sharpe.status == "insufficient"


@pytest.mark.parametrize(
    ("returns", "sharpe", "sortino"),
    [
        ([0, 0], "undefined", "undefined"),
        ([1, 1], "unbounded", "unbounded"),
        ([-1, -1], "unbounded", "valid"),
    ],
)
def test_degenerate_ratios(returns, sharpe, sortino):
    result = risk(list(map(D, returns)), [], AnalyticsConfig(), valid(0), D(0))
    assert result.sharpe.status == sharpe and result.sortino.status == sortino


def test_annualization_and_compounding():
    day = timedelta(days=1)
    series = [
        Point(start=T, end=T + day, value=D(".1")),
        Point(start=T + day, end=T + 2 * day, value=D("-.1")),
    ]
    assert aggregate(series, True)[0].value == D("-.01")
    assert aggregate(series, False)[0].value == D("-.01")
    assert cagr(D("1.21"), 2 * 365.2425 * 86400, 30).value == D(".1")
    assert cagr(D(0), 366 * 86400, 30).value == -1
    assert cagr(D(1), 0, 30).status == "undefined"
    assert cagr(D(2), 60, 30).status == "insufficient"
    assert cagr(D(-1), 60, 30).status == "undefined"
    with pytest.raises(ValueError):
        AnalyticsConfig(annual_risk_free=-1)
    with pytest.raises(ValueError):
        AnalyticsConfig(frequency="observation")


def test_drawdown_money_and_percentage_and_unrecovered_ties():
    curve = Drawdowns(T, D(100), True)
    for i, v in enumerate([100, 100, 50, 50, 100, 300, 210]):
        curve.update(T + timedelta(days=i), D(v))
    r = curve.report()
    assert r.maximum_fraction.value == D("-.5")
    assert r.maximum_inr.value == 90
    assert r.peak == T + timedelta(days=1) and r.trough == T + timedelta(days=2)
    assert r.recovery == T + timedelta(days=4)
    assert r.monetary_peak == T + timedelta(days=5)
    assert r.current_fraction.value == D("-.3")
    assert r.maximum_duration.value == 3 and r.maximum_recovery_duration.value == 2
    assert r.underwater_duration.value == 4 and r.episodes.value == 2 and r.unrecovered.value == 1


def test_randomized_path_against_brute_force_peaks():
    rng = Random(241)  # noqa: S311 - reproducible synthetic financial paths
    for _ in range(20):
        seq = [100] + [rng.randint(1, 200) for _ in range(30)]
        curve = Drawdowns(T, D(100), False)
        for i, v in enumerate(seq):
            curve.update(T + timedelta(minutes=i), D(v))
        expected = min(D(v) / max(seq[: i + 1]) - 1 for i, v in enumerate(seq))
        assert abs(curve.report().maximum_fraction.value - expected) < D("1e-25")


def test_exact_benchmark_intervals_regression_and_alignment():
    dates = [T + timedelta(days=i) for i in range(4)]
    points = tuple(
        BenchmarkPoint(timestamp=t, session=t.astimezone(IST).date(), available_at=t, level=D(v))
        for t, v in zip(dates, [100, 110, 99, 99], strict=True)
    )

    def index(rows):
        return BenchmarkInput(
            identifier="IDX",
            source="synthetic",
            dataset_version="1",
            convention="price_return",
            points=rows,
            points_sha256=digest([r.model_dump(mode="json") for r in rows]),
        )

    x = [D(".1"), D("-.1"), D(0)]

    def returns(vals):
        return [Point(start=dates[i], end=dates[i + 1], value=v) for i, v in enumerate(vals)]

    cfg = AnalyticsConfig(annualization_factor=D(4))
    exact, _, _ = relative(returns(x), index(points), cfg)
    assert exact.tracking_error.value == 0 and exact.information_ratio.status == "undefined"
    r, missing, n = relative(returns([2 * v + D(".01") for v in x]), index(points), cfg)
    assert (missing, n) == (0, 3) and r.beta.value == 2
    assert r.alpha_periodic.value == D(".01") and r.alpha_annual.value == D(".04")
    assert r.r_squared.value == 1 and r.correlation.value == 1
    sparse, missing, n = relative(returns(x), index(points[:1] + points[2:]), cfg)
    assert (missing, n) == (2, 1) and sparse.beta.status == "insufficient"
    constant = tuple(p.model_copy(update={"level": D(100)}) for p in points)
    assert relative(returns(x), index(constant), cfg)[0].beta.status == "undefined"
    assert relative([], None, cfg)[0].beta.status == "missing"
    with pytest.raises(ValueError, match="convention"):
        relative([], index(points), AnalyticsConfig(benchmark_convention="total_return"))
    with pytest.raises(ValueError, match="identity"):
        relative([], index(points), AnalyticsConfig(benchmark_id="different"))


@pytest.mark.parametrize("frequency", ["month", "year", "observation"])
def test_phase2e2a_independent_benchmark_factor(frequency):
    dates = [T + timedelta(days=d) for d in range(3)]
    pts = tuple(
        BenchmarkPoint(timestamp=t, available_at=t, session=t.astimezone(IST).date(), level=D(v))
        for t, v in zip(dates, [100, 110, 99], strict=True)
    )
    index = BenchmarkInput(
        identifier="fixture",
        dataset_version="1",
        source="synthetic",
        convention="price_return",
        points=pts,
        points_sha256=digest([p.model_dump(mode="json") for p in pts]),
    )
    returns = [
        Point(start=dates[i], end=dates[i + 1], value=v) for i, v in enumerate([D(".2"), D("-.2")])
    ]
    cfg = AnalyticsConfig(
        frequency=frequency, annualization_factor=D(9), benchmark_session_annualization_factor=D(4)
    )
    assert cfg.factor == 9 and cfg.benchmark_factor == 4
    # Active returns +10%, -10%; sample variance .02. Annualized by sqrt(4).
    assert float(relative(returns, index, cfg)[0].tracking_error.value) == pytest.approx(
        0.2828427125
    )
    assert AnalyticsConfig(frequency=frequency, annualization_factor=9).benchmark_factor == 252
    with pytest.raises(ValueError):
        AnalyticsConfig(benchmark_session_annualization_factor=0)
    with pytest.raises(ValueError):
        AnalyticsConfig(frequency="observation", benchmark_session_annualization_factor=100)
