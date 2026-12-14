"""Offline evidence matrix and an inert provider-independent pilot plan."""

import tomllib
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Literal

from pydantic import AwareDatetime, Field, model_validator

from quantedge.core.config import FyersPlan
from quantedge.ingestion.fyers_adapter import fyers_advertised_history
from quantedge.ingestion.rate_limiter import rate_limit_policy_for_plan
from quantedge.market_data import Timeframe, TradingDayEntry
from quantedge.quality.provider_samples import Contract, observed_calendar, read_local
from quantedge.reference_data.governance import (
    FYERS_FOLLOWUP_REFERENCE,
    FYERS_WRITTEN_DATE,
    FYERS_WRITTEN_REFERENCE,
    fyers_confirmed_governance,
)

PROVIDERS = (
    "fyers-standard",
    "fyers-prime",
    "upstox",
    "dhan",
    "global-datafeeds",
    "truedata",
    "nse-direct",
)
TOPICS = (
    "historical_coverage",
    "timeframes",
    "raw_prices",
    "adjusted_prices",
    "volume_adjustment",
    "historical_ticks",
    "historical_bid_ask",
    "instrument_master",
    "historical_constituents",
    "corporate_actions",
    "exchange_calendars",
    "api_limits",
    "bulk_download_limits",
    "pricing",
    "subscription",
    "local_retention",
    "post_expiry_retention",
    "research",
    "ml",
    "private_vps",
    "paper_trading",
    "forward_testing",
    "cross_broker",
    "derived_models",
)


class Claim(Contract):
    status: Literal["verified", "provider_confirmed", "advertised", "unknown", "denied"]
    detail: str | None = None
    reference: str | None = None
    evidence_date: date | None = None

    @model_validator(mode="after")
    def _evidence(self) -> "Claim":
        if self.status != "unknown" and (
            not self.reference
            or not self.reference.strip()
            or not self.detail
            or not self.detail.strip()
        ):
            raise ValueError("Non-unknown claims require scope and evidence.")
        return self


class Matrix(Contract):
    schema_version: Literal["1.0"]
    default_claim_status: Literal["unknown"]
    providers: tuple[str, ...]
    evidence_sources: dict[str, Literal["documented_fyers_correspondence_and_repository"]]
    enquiries: dict[str, Literal["pending"]]
    claims: dict[str, dict[str, Claim]] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _providers(self) -> "Matrix":
        if self.providers != PROVIDERS or set(self.evidence_sources) != set(PROVIDERS[:2]):
            raise ValueError("Invalid assessment provider matrix.")
        if set(self.enquiries) != {"upstox", "nse-direct"}:
            raise ValueError("Pending enquiry evidence does not match the matrix.")
        if set(self.claims) - set(PROVIDERS[2:]) or any(
            set(items) - set(TOPICS) for items in self.claims.values()
        ):
            raise ValueError("Invalid provider evidence entry or attempted FYERS override.")
        return self


def matrix(path: Path, provider: str | None = None) -> dict[str, object]:
    config = Matrix.model_validate(tomllib.loads(read_local(path, limit=65536).decode()))
    if provider is not None and provider not in config.providers:
        raise ValueError("Unknown provider or plan.")
    return {
        "schema_version": config.schema_version,
        "providers": {
            key: {
                "enquiry": config.enquiries.get(key),
                "claims": {
                    name: claim.model_dump(mode="json")
                    for name, claim in (_claims(key) | config.claims.get(key, {})).items()
                },
            }
            for key in config.providers
            if provider in (None, key)
        },
    }


def _claims(provider: str) -> dict[str, Claim]:
    claims = dict.fromkeys(TOPICS, Claim(status="unknown"))
    if provider not in PROVIDERS[:2]:
        return claims
    plan = FyersPlan(provider.removeprefix("fyers-"))
    source = {row.topic: row for row in fyers_confirmed_governance().provider_findings}
    mapping = {
        "raw_prices": "RAW_PRICE_AVAILABILITY",
        "adjusted_prices": "EQUITY_PRICE_ADJUSTMENT",
        "volume_adjustment": "HISTORICAL_VOLUME_ADJUSTMENT",
        "local_retention": "LOCAL_HISTORICAL_STORAGE",
        "research": "PERSONAL_BACKTESTING_AND_ML",
        "ml": "PERSONAL_BACKTESTING_AND_ML",
        "private_vps": "PRIVATE_CLOUD_STORAGE",
        "paper_trading": "PAPER_OR_VIRTUAL_TRADING",
        "forward_testing": "REALTIME_PAPER_RESTRICTION_SCOPE",
        "cross_broker": "CROSS_BROKER_SIGNALS",
        "derived_models": "CROSS_BROKER_DERIVED_MODELS",
    }
    if plan == FyersPlan.PRIME:
        mapping["post_expiry_retention"] = "RETENTION_POST_SUBSCRIPTION_EXPIRY"
    followup = {
        "post_expiry_retention",
        "forward_testing",
        "cross_broker",
        "derived_models",
        "research",
        "ml",
        "private_vps",
    }
    for topic, key in mapping.items():
        finding = source[key]
        status: Literal["provider_confirmed", "denied", "unknown"] = (
            "provider_confirmed"
            if finding.status.value == "CONFIRMED"
            else "denied"
            if finding.status.value == "DENIED"
            else "unknown"
        )
        claims[topic] = Claim(
            status=status,
            detail=finding.summary,
            reference=FYERS_FOLLOWUP_REFERENCE if topic in followup else FYERS_WRITTEN_REFERENCE,
            evidence_date=None if topic in followup else FYERS_WRITTEN_DATE,
        )
    rows = fyers_advertised_history(plan)
    claims["historical_coverage"] = Claim(
        status="advertised",
        detail="; ".join(
            f"{row.exchange.value if row.exchange else 'exchange unspecified'} "
            f"{row.timeframe.value} "
            + (
                f"{row.rolling_years} rolling years"
                if row.rolling_years
                else f"from {row.earliest_date}"
            )
            for row in rows
        )
        + ". Instrument-level completeness unverified.",
        reference=FYERS_WRITTEN_REFERENCE,
        evidence_date=FYERS_WRITTEN_DATE,
    )
    claims["timeframes"] = Claim(
        status="verified",
        detail="Existing local adapter maps 1m and 1d request resolutions.",
        reference="src/quantedge/ingestion/fyers_adapter.py",
    )
    policy = rate_limit_policy_for_plan(plan)
    claims["api_limits"] = Claim(
        status="advertised",
        detail=f"Repository-recorded ceilings {policy.provider_max_rps:g}/second, "
        f"{policy.provider_max_rpm}/minute, {policy.provider_max_rpd}/day. Reconfirm for pilot.",
        reference="docs/DESIGN_DECISIONS.md ADR-015",
    )
    claims["subscription"] = Claim(
        status="provider_confirmed",
        detail="Plan-specific Standard and Prime coverage and limits.",
        reference=FYERS_WRITTEN_REFERENCE,
        evidence_date=FYERS_WRITTEN_DATE,
    )
    return claims


PILOT_SYMBOLS = ("RELIANCE", "TCS", "HDFCBANK", "SBIN", "INFY", "NIFTY50")
PILOT_CHECKS = (
    "sample_permission",
    "sample_validation",
    "authentication",
    "symbol_mapping",
    "provider_coverage",
    "corporate_actions",
    "ingestion_budget",
    "publication_permission",
    "raw_execution_prices",
    "point_in_time_reference",
    "availability_evidence",
    "fees_and_settlement",
)


class RequestBudget(Contract):
    planned_requests: int = Field(ge=1)
    max_attempts: int = Field(ge=1)
    requests_per_second: Decimal = Field(gt=0)
    requests_per_minute: int = Field(ge=1)
    requests_per_day: int = Field(ge=1)


class PilotSpec(Contract):
    schema_version: Literal["1.0"] = "1.0"
    provider: str
    assessed_at: AwareDatetime
    start_date: date | None = None
    end_date: date | None = None
    calendar: tuple[TradingDayEntry, ...] = Field(default=(), max_length=90)
    budget: RequestBudget | None = None
    evidence: dict[str, Claim] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _bounds(self) -> "PilotSpec":
        if self.provider not in PROVIDERS or set(self.evidence) - set(PILOT_CHECKS):
            raise ValueError("Unsupported pilot provider or checkpoint.")
        if (self.start_date is None) != (self.end_date is None):
            raise ValueError("Supply both pilot date bounds or neither.")
        if (
            self.start_date
            and self.end_date
            and not timedelta(0) <= (self.end_date - self.start_date) <= timedelta(days=62)
        ):
            raise ValueError("Invalid pilot date span.")
        return self


def assess_pilot(spec: PilotSpec) -> dict[str, object]:
    claims = _claims(spec.provider)
    evidence = {name: spec.evidence.get(name, Claim(status="unknown")) for name in PILOT_CHECKS}
    calendar = observed_calendar(spec.calendar, spec.assessed_at)
    sessions: list[date] = []
    expected: int | None = None
    verified_dates = False
    if spec.start_date is not None and spec.end_date is not None:
        coverage, _ = calendar.has_full_coverage(spec.start_date, spec.end_date)
        sessions = [
            day
            for day in calendar.verified_trading_dates()
            if spec.start_date <= day <= spec.end_date
        ]
        verified_dates = coverage and len(sessions) == 20
        if verified_dates:
            expected = len(PILOT_SYMBOLS) * sum(
                len(calendar.expected_buckets(day, tf))
                for day in sessions
                for tf in (Timeframe.M1, Timeframe.D1)
            )
    diagnostic_blockers = [
        key
        for key in ("sample_permission", "sample_validation")
        if evidence[key].status
        not in (("verified", "provider_confirmed") if key == "sample_permission" else ("verified",))
    ]
    blockers = [key for key, claim in evidence.items() if claim.status != "verified"]
    if not verified_dates:
        blockers.append("20_verified_sessions")
    budget = spec.budget
    if budget is None or budget.planned_requests > min(
        budget.max_attempts, budget.requests_per_day
    ):
        blockers.append("bounded_request_plan")
    if budget is not None and spec.provider in PROVIDERS[:2]:
        policy = rate_limit_policy_for_plan(FyersPlan(spec.provider.removeprefix("fyers-")))
        if (
            budget.requests_per_second > Decimal(str(policy.requests_per_second))
            or budget.requests_per_minute > policy.requests_per_minute
            or budget.requests_per_day > policy.requests_per_day
        ):
            blockers.append("request_budget_exceeds_local_fyers_policy")
    if claims["raw_prices"].status == "denied":
        blockers.append("provider_raw_prices_denied")
    if claims["local_retention"].status == "denied":
        blockers.append("provider_local_retention_denied")
        diagnostic_blockers.append("provider_local_retention_denied")
    return {
        "schema_version": "1.0",
        "provider": spec.provider,
        "instrument_plan": [
            {"symbol": symbol, "kind": "index" if symbol == "NIFTY50" else "equity"}
            for symbol in PILOT_SYMBOLS
        ],
        "timeframes": ["1m", "1d"],
        "required_sessions": 20,
        "verified_sessions": [day.isoformat() for day in sessions],
        "calendar_window_valid": verified_dates,
        "request_budget": budget.model_dump(mode="json") if budget is not None else None,
        "expected_bucket_count": expected,
        "checklist": {name: item.model_dump(mode="json") for name, item in evidence.items()},
        "diagnostic_sample_ready": not diagnostic_blockers,
        "diagnostic_blockers": diagnostic_blockers,
        "authoritative_pilot_preconditions_documented": not blockers,
        "authoritative_pilot_blockers": blockers,
        "operational_ingestion_authorized": False,
        "warehouse_publication_authorized": False,
        "authoritative_backtest_authorized": False,
    }
