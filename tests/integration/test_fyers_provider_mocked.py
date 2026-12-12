"""Mocked integration tests for FYERS REST client, historical adapter, and coverage probe."""

from __future__ import annotations

import io
import json
from collections.abc import Mapping
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import SecretStr

from quantedge.core.config import FyersPlan, LogFormat, LogLevel
from quantedge.core.logging import configure_logging
from quantedge.ingestion import (
    CoverageProbeSpec,
    FileTokenStore,
    FyersAuthService,
    FyersHistoricalDataProvider,
    FyersRestClient,
    FyersTokenRecord,
    HistoricalCandleRequest,
    HttpResponse,
    InvalidHistoryRequestError,
    InvalidSymbolError,
    MultiWindowRateLimiter,
    ProviderAuthenticationError,
    ProviderNetworkError,
    ProviderPermissionError,
    ProviderRateLimitError,
    ProviderResponseError,
    ResponseStatus,
    rate_limit_policy_for_plan,
    run_coverage_probe,
)
from quantedge.market_data import (
    AdjustmentStatus,
    AvailabilitySource,
    DataQualityFlag,
    Exchange,
    ExchangeCalendar,
    Instrument,
    InstrumentRegistry,
    InstrumentSpecification,
    InstrumentType,
    MarketSegment,
    SessionSchedule,
    SettlementType,
    Timeframe,
    TradingDayEntry,
    scaled_int64_to_decimal,
)


class _ScriptedTransport:
    def __init__(self, outcomes: list[HttpResponse | Exception]) -> None:
        self._outcomes = list(outcomes)
        self.calls: list[dict[str, Any]] = []

    def request(
        self,
        method: str,
        url: str,
        *,
        headers: Mapping[str, str] | None = None,
        params: Mapping[str, str | int] | None = None,
        json_body: Mapping[str, Any] | None = None,
        timeout_s: float = 15.0,
    ) -> HttpResponse:
        self.calls.append(
            {
                "method": method,
                "url": url,
                "headers": dict(headers or {}),
                "params": dict(params or {}),
                "timeout_s": timeout_s,
            }
        )
        item = self._outcomes.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def _build_registry() -> InstrumentRegistry:
    return InstrumentRegistry.from_instruments(
        [
            Instrument(
                instrument_id="NSE:EQ:RELIANCE",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="RELIANCE",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:RELIANCE-EQ"},
                    ),
                ),
            ),
            Instrument(
                instrument_id="NSE:IDX:NIFTY50",
                instrument_type=InstrumentType.INDEX,
                exchange=Exchange.NSE,
                segment=MarketSegment.INDEX,
                symbol="NIFTY50",
                settlement_type=SettlementType.NONE,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=False,
                        provider_symbols={"fyers": "NSE:NIFTY50-INDEX"},
                    ),
                ),
            ),
        ]
    )


def _setup_provider(
    tmp_path: Path,
    outcomes: list[HttpResponse | Exception],
    *,
    plan: FyersPlan = FyersPlan.STANDARD,
    calendar: ExchangeCalendar | None = None,
    registry: InstrumentRegistry | None = None,
    max_retries: int = 2,
    expired_token: bool = False,
) -> tuple[FyersHistoricalDataProvider, _ScriptedTransport, list[float]]:
    now = datetime(2026, 3, 10, 4, 0, tzinfo=UTC)
    token_path = tmp_path / "secrets" / "fyers_token.json"
    store = FileTokenStore(token_path)
    store.save(
        FyersTokenRecord(
            access_token=SecretStr("DUMMY_VALID_TOKEN_SECRET"),
            created_at_utc=now,
            expires_at_utc=(
                datetime(2026, 3, 10, 3, 0, tzinfo=UTC)
                if expired_token
                else datetime(2026, 3, 11, 1, 0, tzinfo=UTC)
            ),
            plan=plan,
            app_id_fingerprint="551034c70aa4",  # overridden below via matching auth service
        )
    )
    transport = _ScriptedTransport(outcomes)
    app_id = SecretStr("DUMMYAPP1-100")
    auth = FyersAuthService(
        app_id=app_id,
        secret_key=SecretStr("DUMMY_SECRET_KEY"),
        redirect_uri="https://trade.fyers.in/api-login/redirect-uri/index.html",
        plan=plan,
        token_store=store,
        transport=transport,
        now_fn=lambda: now,
    )
    # Persist using matching fingerprint helper from FyersAuthService
    from quantedge.ingestion.fyers_auth import _fingerprint

    store.save(
        FyersTokenRecord(
            access_token=SecretStr("DUMMY_VALID_TOKEN_SECRET"),
            created_at_utc=now,
            expires_at_utc=(
                datetime(2026, 3, 10, 3, 0, tzinfo=UTC)
                if expired_token
                else datetime(2026, 3, 11, 1, 0, tzinfo=UTC)
            ),
            plan=plan,
            app_id_fingerprint=_fingerprint(app_id),
        )
    )

    sim_clock = [1000.0]
    sleeps: list[float] = []

    def _sleep(dt: float) -> None:
        sleeps.append(dt)
        sim_clock[0] += dt

    limiter = MultiWindowRateLimiter(
        rate_limit_policy_for_plan(plan),
        monotonic_fn=lambda: sim_clock[0],
        sleep_fn=_sleep,
    )
    client = FyersRestClient(
        auth_service=auth,
        transport=transport,
        rate_limiter=limiter,
        timeout_s=10.0,
        max_retries=max_retries,
        backoff_base_s=0.5,
        jitter_fn=lambda _: 0.0,
        sleep_fn=_sleep,
        now_fn=lambda: now,
    )
    provider = FyersHistoricalDataProvider(
        client=client,
        auth_service=auth,
        registry=registry or _build_registry(),
        plan=plan,
        calendar=calendar,
    )
    return provider, transport, sleeps


@pytest.mark.integration
def test_fyers_equity_1m_and_index_1d_normalization_and_precision(tmp_path: Path) -> None:
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2024, 1, 2),
                is_trading_day=True,
                session=SessionSchedule(),
            )
        ]
    )
    # 2024-01-02 09:15 IST == 2024-01-02 03:45 UTC (epoch 1704167100)
    epoch_1 = int(datetime(2024, 1, 2, 3, 45, tzinfo=UTC).timestamp())
    epoch_2 = int(datetime(2024, 1, 2, 3, 46, tzinfo=UTC).timestamp())
    day_epoch = int(datetime(2024, 1, 2, 0, 0, tzinfo=UTC).timestamp())

    outcomes: list[HttpResponse | Exception] = [
        HttpResponse(
            status_code=200,
            headers={},
            body_text=json.dumps(
                {
                    "s": "ok",
                    "candles": [
                        [epoch_1, 2500.1234, 2505.5, 2499.05, 2504.75, 12500],
                        [epoch_2, 2504.75, 2506.0, 2503.0, 2505.25, 9800],
                    ],
                }
            ),
        ),
        HttpResponse(
            status_code=200,
            headers={},
            body_text=json.dumps(
                {
                    "s": "ok",
                    # Index candle with dummy 0 volume from provider -> normalized to None!
                    "candles": [[day_epoch, 21750.25, 21810.0, 21690.5, 21795.8, 0]],
                }
            ),
        ),
    ]
    provider, transport, _ = _setup_provider(tmp_path, outcomes, calendar=cal)

    eq_resp = provider.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:RELIANCE",
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2024, 1, 2, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2024, 1, 2, 4, 0, tzinfo=UTC),
        )
    )
    assert eq_resp.status == ResponseStatus.OK
    assert eq_resp.validation_report.is_clean is True
    assert eq_resp.candles.height == 2
    assert scaled_int64_to_decimal(eq_resp.candles["open"][0]) == Decimal("2500.1234")
    assert eq_resp.candles["bar_open_time"][0] == datetime(2024, 1, 2, 3, 45, tzinfo=UTC)
    assert eq_resp.candles["bar_close_time"][0] == datetime(2024, 1, 2, 3, 46, tzinfo=UTC)
    assert eq_resp.candles["event_time"][0] == eq_resp.candles["bar_close_time"][0]
    assert eq_resp.candles["availability_source"][0] == AvailabilitySource.ESTIMATED_RULE.value
    # Ingestion time must NOT be treated as historical availability time
    assert eq_resp.candles["availability_time"][0] < eq_resp.candles["ingestion_time"][0]
    assert eq_resp.candles["adjustment_status"][0] == AdjustmentStatus.PROVIDER_ADJUSTED.value
    assert "adjustment_status=PROVIDER_ADJUSTED" in eq_resp.provenance.notes
    assert eq_resp.provenance.provider_symbol == "NSE:RELIANCE-EQ"
    assert transport.calls[0]["params"]["resolution"] == "1"

    idx_resp = provider.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:IDX:NIFTY50",
            timeframe=Timeframe.D1,
            start_time_utc=datetime(2024, 1, 1, 0, 0, tzinfo=UTC),
            end_time_utc=datetime(2024, 1, 5, 0, 0, tzinfo=UTC),
        )
    )
    assert idx_resp.status == ResponseStatus.OK
    assert idx_resp.validation_report.is_clean is True
    assert idx_resp.candles["bar_open_time"][0] == datetime(2024, 1, 2, 3, 45, tzinfo=UTC)
    assert idx_resp.candles["bar_close_time"][0] == datetime(2024, 1, 2, 10, 0, tzinfo=UTC)
    assert (
        idx_resp.candles["timestamp_provenance"][0] == "fyers:1d:midnight_utc_to_calendar_session"
    )
    assert idx_resp.candles["volume"][0] is None
    assert DataQualityFlag.NULL_VOLUME.value in idx_resp.candles["quality_flags"][0]
    assert transport.calls[1]["params"]["resolution"] == "1D"


@pytest.mark.integration
def test_fyers_errors_retries_backoff_and_secret_redaction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    log_stream = io.StringIO()
    monkeypatch.setattr("sys.stderr", log_stream)
    configure_logging(
        level=LogLevel.INFO,
        log_format=LogFormat.JSON,
        secrets=("DUMMY_VALID_TOKEN_SECRET", "DUMMY_SECRET_KEY", "DUMMYAPP1-100"),
        logger_name="quantedge.ingestion.fyers",
    )

    req = HistoricalCandleRequest(
        instrument_id="NSE:EQ:RELIANCE",
        timeframe=Timeframe.M1,
        start_time_utc=datetime(2024, 1, 2, 3, 45, tzinfo=UTC),
        end_time_utc=datetime(2024, 1, 2, 4, 0, tzinfo=UTC),
    )

    # 1. Transient timeout + HTTP 429 Retry-After -> succeeds on 3rd attempt
    epoch_1 = int(datetime(2024, 1, 2, 3, 45, tzinfo=UTC).timestamp())
    provider_retry, transport_retry, sleeps = _setup_provider(
        tmp_path / "r1",
        [
            ProviderNetworkError("timed out"),
            HttpResponse(
                status_code=429,
                headers={"retry-after": "2"},
                body_text='{"s": "error", "code": -99, "message": "rate limit"}',
            ),
            HttpResponse(
                status_code=200,
                headers={},
                body_text=json.dumps(
                    {"s": "ok", "candles": [[epoch_1, 100.0, 101.0, 99.0, 100.5, 500]]}
                ),
            ),
        ],
    )
    resp_ok = provider_retry.fetch_historical_candles(req)
    assert resp_ok.status == ResponseStatus.OK
    assert len(transport_retry.calls) == 3
    assert sleeps[0] == 0.5  # attempt 0 backoff
    assert sleeps[1] == 2.0  # Retry-After >= attempt 1 backoff (1.0)

    # Ensure logs never contain token/app credentials
    logged = log_stream.getvalue()
    assert "DUMMY_VALID_TOKEN_SECRET" not in logged
    assert "DUMMY_SECRET_KEY" not in logged

    # 2. Expired token fails before network call
    provider_exp, transport_exp, _ = _setup_provider(tmp_path / "exp", [], expired_token=True)
    with pytest.raises(ProviderAuthenticationError, match="EXPIRED"):
        provider_exp.fetch_historical_candles(req)
    assert len(transport_exp.calls) == 0

    # 3. Authentication failure (-16) does not retry
    p_auth, t_auth, _ = _setup_provider(
        tmp_path / "auth",
        [HttpResponse(status_code=401, headers={}, body_text='{"s": "error", "code": -16}')],
    )
    with pytest.raises(ProviderAuthenticationError):
        p_auth.fetch_historical_candles(req)
    assert len(t_auth.calls) == 1

    # 4. Plan/permission failure (403) does not retry
    p_perm, t_perm, _ = _setup_provider(
        tmp_path / "perm",
        [
            HttpResponse(
                status_code=403,
                headers={},
                body_text='{"s": "error", "message": "plan permission required"}',
            )
        ],
    )
    with pytest.raises(ProviderPermissionError):
        p_perm.fetch_historical_candles(req)
    assert len(t_perm.calls) == 1

    # 5. Malformed payload
    p_bad, _, _ = _setup_provider(
        tmp_path / "bad",
        [HttpResponse(status_code=200, headers={}, body_text="{not-json")],
    )
    with pytest.raises(ProviderResponseError):
        p_bad.fetch_historical_candles(req)

    # 6. Rate-limit exhaustion after retries
    p_rl, _, _ = _setup_provider(
        tmp_path / "rl",
        [
            HttpResponse(status_code=429, headers={}, body_text="{}"),
            HttpResponse(status_code=429, headers={}, body_text="{}"),
        ],
        max_retries=1,
    )
    with pytest.raises(ProviderRateLimitError):
        p_rl.fetch_historical_candles(req)


@pytest.mark.integration
def test_fyers_no_data_conflicting_duplicates_range_limits_and_prime_switch(tmp_path: Path) -> None:
    epoch_1 = int(datetime(2024, 1, 2, 3, 45, tzinfo=UTC).timestamp())

    # no_data distinguishes cleanly from error
    p_nodata, _, _ = _setup_provider(
        tmp_path / "nd",
        [HttpResponse(status_code=200, headers={}, body_text='{"s": "no_data", "candles": []}')],
    )
    nd_resp = p_nodata.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:RELIANCE",
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2024, 1, 2, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2024, 1, 2, 4, 0, tzinfo=UTC),
        )
    )
    assert nd_resp.status == ResponseStatus.NO_DATA
    assert nd_resp.candles.height == 0

    # Conflicting duplicate timestamps from provider are preserved & flagged.
    p_dup, _, _ = _setup_provider(
        tmp_path / "dup",
        [
            HttpResponse(
                status_code=200,
                headers={},
                body_text=json.dumps(
                    {
                        "s": "ok",
                        "candles": [
                            [epoch_1, 100.0, 101.0, 99.0, 100.5, 500],
                            [epoch_1, 100.0, 101.0, 99.0, 100.9, 500],
                        ],
                    }
                ),
            )
        ],
    )
    dup_resp = p_dup.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:RELIANCE",
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2024, 1, 2, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2024, 1, 2, 4, 0, tzinfo=UTC),
        )
    )
    assert dup_resp.candles.height == 2
    assert dup_resp.validation_report.is_valid is False
    assert dup_resp.validation_report.issue_counts["DUPLICATE_CONFLICT"] == 2

    # Oversized 1m request (>100 days) & unknown symbol rejected
    with pytest.raises(InvalidHistoryRequestError, match="limit of 100 days"):
        p_nodata.fetch_historical_candles(
            HistoricalCandleRequest(
                instrument_id="NSE:EQ:RELIANCE",
                timeframe=Timeframe.M1,
                start_time_utc=datetime(2024, 1, 1, 0, 0, tzinfo=UTC),
                end_time_utc=datetime(2024, 5, 1, 0, 0, tzinfo=UTC),
            )
        )

    with pytest.raises(InvalidSymbolError):
        p_nodata._resolver.resolve_provider_symbol("NSE:EQ:MISSING", as_of=date(2024, 1, 2))

    # Switching Standard -> Prime via config updates provenance & limiter without code changes
    ok_payload = json.dumps({"s": "ok", "candles": [[epoch_1, 100.0, 101.0, 99.0, 100.5, 500]]})
    no_data_payload = '{"s": "no_data", "candles": []}'
    p_prime, _, _ = _setup_provider(
        tmp_path / "prime",
        [
            HttpResponse(status_code=200, headers={}, body_text=ok_payload),
            HttpResponse(status_code=200, headers={}, body_text=ok_payload),
            HttpResponse(status_code=200, headers={}, body_text=ok_payload),
            HttpResponse(status_code=200, headers={}, body_text=no_data_payload),
            HttpResponse(status_code=200, headers={}, body_text=ok_payload),
        ],
        plan=FyersPlan.PRIME,
    )
    prime_resp = p_prime.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:RELIANCE",
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2024, 1, 2, 3, 45, tzinfo=UTC),
            end_time_utc=datetime(2024, 1, 2, 4, 0, tzinfo=UTC),
        )
    )
    assert prime_resp.provenance.plan == "prime"

    # Coverage probe dry-run over mocked provider respects max_requests bound
    probe_report = run_coverage_probe(
        provider=p_prime,
        spec=CoverageProbeSpec(
            instrument_ids=("NSE:EQ:RELIANCE", "NSE:IDX:NIFTY50"),
            max_requests=4,
        ),
        reference_time_utc=datetime(2024, 1, 3, 4, 0, tzinfo=UTC),
    )
    assert probe_report.requests_executed == 4
    assert len(probe_report.results) == 4


@pytest.mark.integration
def test_fyers_provider_rejects_requests_crossing_symbol_change_and_allows_lot_change(
    tmp_path: Path,
) -> None:
    registry = InstrumentRegistry.from_instruments(
        [
            Instrument(
                instrument_id="NSE:EQ:RENAMED",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="NEWTICK",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        spec_effective_to=date(2023, 12, 31),
                        symbol="OLDTICK",
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:OLDTICK-EQ"},
                    ),
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        spec_effective_to=None,
                        symbol="NEWTICK",
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:NEWTICK-EQ"},
                    ),
                ),
            ),
            Instrument(
                instrument_id="NSE:EQ:LOTCHANGE",
                instrument_type=InstrumentType.EQUITY,
                exchange=Exchange.NSE,
                segment=MarketSegment.CM,
                symbol="LOTCHANGE",
                settlement_type=SettlementType.PHYSICAL,
                specifications=(
                    InstrumentSpecification(
                        spec_effective_from=date(2020, 1, 1),
                        spec_effective_to=date(2023, 12, 31),
                        lot_size=1,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:LOTCHANGE-EQ"},
                    ),
                    InstrumentSpecification(
                        spec_effective_from=date(2024, 1, 1),
                        spec_effective_to=None,
                        lot_size=2,
                        tick_size=Decimal("0.05"),
                        is_tradable=True,
                        provider_symbols={"fyers": "NSE:LOTCHANGE-EQ"},
                    ),
                ),
            ),
        ]
    )
    provider, transport, _ = _setup_provider(
        tmp_path,
        [
            HttpResponse(status_code=200, headers={}, body_text='{"s": "no_data", "candles": []}'),
            HttpResponse(status_code=200, headers={}, body_text='{"s": "no_data", "candles": []}'),
            HttpResponse(status_code=200, headers={}, body_text='{"s": "no_data", "candles": []}'),
        ],
        registry=registry,
    )

    # Request spanning ticker change rejected before any HTTP call
    with pytest.raises(InvalidSymbolError, match="Split the request"):
        provider.fetch_historical_candles(
            HistoricalCandleRequest(
                instrument_id="NSE:EQ:RENAMED",
                timeframe=Timeframe.D1,
                start_time_utc=datetime(2023, 12, 20, 0, 0, tzinfo=UTC),
                end_time_utc=datetime(2024, 1, 10, 0, 0, tzinfo=UTC),
            )
        )
    assert len(transport.calls) == 0

    # Split requests before and after boundary resolve their historical provider symbols
    pre_resp = provider.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:RENAMED",
            timeframe=Timeframe.D1,
            start_time_utc=datetime(2023, 12, 20, 0, 0, tzinfo=UTC),
            end_time_utc=datetime(2023, 12, 31, 0, 0, tzinfo=UTC),
        )
    )
    post_resp = provider.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:RENAMED",
            timeframe=Timeframe.D1,
            start_time_utc=datetime(2024, 1, 1, 0, 0, tzinfo=UTC),
            end_time_utc=datetime(2024, 1, 10, 0, 0, tzinfo=UTC),
        )
    )
    assert pre_resp.provenance.provider_symbol == "NSE:OLDTICK-EQ"
    assert post_resp.provenance.provider_symbol == "NSE:NEWTICK-EQ"

    # Spec change keeping identical FYERS symbol succeeds cleanly across boundary
    lot_resp = provider.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:LOTCHANGE",
            timeframe=Timeframe.D1,
            start_time_utc=datetime(2023, 12, 20, 0, 0, tzinfo=UTC),
            end_time_utc=datetime(2024, 1, 10, 0, 0, tzinfo=UTC),
        )
    )
    assert lot_resp.provenance.provider_symbol == "NSE:LOTCHANGE-EQ"


@pytest.mark.integration
def test_fyers_empirical_phase1b2_regressions(tmp_path: Path) -> None:
    """Regression coverage for empirically observed FYERS API v3 responses (Phase 1B.2)."""
    cal = ExchangeCalendar.from_entries(
        [
            TradingDayEntry(
                trading_date=date(2024, 10, 15),
                is_trading_day=True,
                session=SessionSchedule(),
            ),
            TradingDayEntry(
                trading_date=date(2026, 12, 8),
                is_trading_day=True,
                session=SessionSchedule(),
            ),
        ]
    )
    # Sanitized representative FYERS fixtures matching empirical Dec 2026 15:29-15:39 post-close
    # bars, 2024-10-15 pre-bonus adjusted 1d precision, and HTTP 422 code -50 (>365d 1m limit).
    epoch_1529 = int(datetime(2026, 12, 8, 9, 59, tzinfo=UTC).timestamp())  # 15:29 IST
    epoch_1530 = int(datetime(2026, 12, 8, 10, 0, tzinfo=UTC).timestamp())  # 15:30 IST
    epoch_1531 = int(datetime(2026, 12, 8, 10, 1, tzinfo=UTC).timestamp())  # 15:31 IST
    day_2024_10_15 = int(datetime(2024, 10, 15, 0, 0, tzinfo=UTC).timestamp())

    provider, transport, _ = _setup_provider(
        tmp_path,
        [
            HttpResponse(
                status_code=200,
                headers={},
                body_text=json.dumps(
                    {
                        "s": "ok",
                        "candles": [
                            [epoch_1529, 1321.5, 1323.6, 1321.2, 1322.1, 41868],
                            [epoch_1530, 1322.1, 1322.1, 1322.1, 1322.1, 1096],
                            [epoch_1531, 1322.1, 1322.1, 1322.1, 1322.1, 0],
                        ],
                    }
                ),
            ),
            HttpResponse(
                status_code=200,
                headers={},
                body_text=json.dumps(
                    {
                        "s": "ok",
                        "candles": [[day_2024_10_15, 1358.53, 1371.7, 1340.7, 1344.03, 33762794]],
                    }
                ),
            ),
            HttpResponse(
                status_code=422,
                headers={},
                body_text=json.dumps({"s": "error", "code": -50, "message": "Invalid input"}),
            ),
        ],
        calendar=cal,
    )

    # 1. Post-close 15:30+ IST bars stay in raw output and are quarantined by calendar
    post_close_resp = provider.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:RELIANCE",
            timeframe=Timeframe.M1,
            start_time_utc=datetime(2026, 12, 8, 9, 59, tzinfo=UTC),
            end_time_utc=datetime(2026, 12, 8, 10, 2, tzinfo=UTC),
        )
    )
    assert post_close_resp.candles.height == 3
    assert post_close_resp.validation_report.is_valid is True
    assert post_close_resp.validation_report.is_clean is False
    assert post_close_resp.validation_report.issue_counts == {
        "OUTSIDE_SESSION_BOUNDS": 2,
        "UNRESOLVED_CLOSING_AUCTION": 2,
    }

    # 2. Sub-tick bonus-adjusted 1d decimal values (1358.53) map cleanly to session bounds
    bonus_resp = provider.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id="NSE:EQ:RELIANCE",
            timeframe=Timeframe.D1,
            start_time_utc=datetime(2024, 10, 15, 0, 0, tzinfo=UTC),
            end_time_utc=datetime(2024, 10, 16, 0, 0, tzinfo=UTC),
        )
    )
    assert bonus_resp.validation_report.is_clean is True
    assert scaled_int64_to_decimal(bonus_resp.candles["open"][0]) == Decimal("1358.53")
    assert bonus_resp.candles["bar_open_time"][0] == datetime(2024, 10, 15, 3, 45, tzinfo=UTC)
    assert bonus_resp.candles["bar_close_time"][0] == datetime(2024, 10, 15, 10, 0, tzinfo=UTC)
    assert bonus_resp.candles["adjustment_status"][0] == AdjustmentStatus.PROVIDER_ADJUSTED.value

    # 3. HTTP 422 code -50 (>365d Standard 1m cutoff) raises InvalidHistoryRequestError cleanly
    with pytest.raises(InvalidHistoryRequestError, match="http=422, code=-50"):
        provider.fetch_historical_candles(
            HistoricalCandleRequest(
                instrument_id="NSE:EQ:RELIANCE",
                timeframe=Timeframe.M1,
                start_time_utc=datetime(2025, 12, 8, 3, 45, tzinfo=UTC),
                end_time_utc=datetime(2025, 12, 10, 10, 0, tzinfo=UTC),
            )
        )
    assert len(transport.calls) == 3  # no retries on 422


def test_phase1c5b1_advertised_history_separates_product_and_instrument_depth():
    from quantedge.ingestion.fyers_adapter import fyers_advertised_history

    standard = fyers_advertised_history(FyersPlan.STANDARD)
    assert {item.timeframe: item.rolling_years for item in standard} == {
        Timeframe.M1: 1,
        Timeframe.D1: 5,
    }
    assert all(item.exchange is None and item.earliest_date is None for item in standard)
    assert {
        (item.exchange, item.timeframe): item.earliest_date
        for item in fyers_advertised_history(FyersPlan.PRIME)
    } == {
        (Exchange.NSE, Timeframe.M1): date(2017, 12, 4),
        (Exchange.NSE, Timeframe.D1): date(1998, 1, 1),
        (Exchange.BSE, Timeframe.M1): date(2019, 5, 28),
        (Exchange.BSE, Timeframe.D1): date(2019, 5, 28),
    }


@pytest.mark.parametrize("eligible", [False, True])
def test_phase1c5b1_cas_requires_dated_and_instrument_evidence(tmp_path, eligible):
    from datetime import time

    from quantedge.market_data import ExchangeSessionSegment, filter_regular_session_candles

    instrument_id = "NSE:EQ:RELIANCE"
    opening = datetime(2026, 12, 8, 10, 9, tzinfo=UTC)
    end = datetime(2026, 12, 8, 10, 10, tzinfo=UTC)
    entry = TradingDayEntry(
        trading_date=opening.date(),
        is_trading_day=True,
        session=SessionSchedule(),
        source_document="synthetic dated CAS eligibility bulletin",
        availability_source="OBSERVED",
        availability_time_utc=datetime(2026, 12, 8, tzinfo=UTC),
        closing_auction=ExchangeSessionSegment(open_ist=time(15, 30), close_ist=time(15, 40)),
        closing_auction_eligible_instruments=(instrument_id,) if eligible else (),
    )
    calendar = ExchangeCalendar.from_entries([entry])
    provider, _, _ = _setup_provider(
        tmp_path,
        [
            HttpResponse(
                status_code=200,
                headers={},
                body_text=json.dumps(
                    {
                        "s": "ok",
                        "candles": [[int(opening.timestamp()), 100, 100, 100, 100, 10]],
                    }
                ),
            ),
        ],
        calendar=calendar,
    )
    response = provider.fetch_historical_candles(
        HistoricalCandleRequest(
            instrument_id=instrument_id,
            timeframe=Timeframe.M1,
            start_time_utc=opening,
            end_time_utc=end,
        )
    )
    flags = response.candles["quality_flags"].to_list()[0]
    assert ("CLOSING_AUCTION_SESSION" in flags) == eligible
    assert ("UNRESOLVED_CLOSING_AUCTION" in flags) == (not eligible)
    assert response.validation_report.quarantined_rows == 1
    assert filter_regular_session_candles(response.candles, calendar=calendar).is_empty()


def test_phase1c5b1_fyers_paper_gate_precedes_provider_access(tmp_path):
    from quantedge.core.config import AppSettings, ExecutionMode
    from quantedge.ingestion.jobs import IngestionGovernanceError
    from quantedge.ingestion.orchestrator import IngestionOrchestrator

    provider, _, _ = _setup_provider(tmp_path, [])
    with pytest.raises(IngestionGovernanceError, match="paper or virtual trading"):
        IngestionOrchestrator(
            settings=AppSettings(execution_mode=ExecutionMode.PAPER),
            job_store=None,
            warehouse=None,
            provider=provider,
            provider_is_mocked=True,
        )
