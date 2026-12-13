"""Data governance policies, unapproved defaults, and external source checklist."""

from __future__ import annotations

from datetime import date

from quantedge.reference_data.contracts import (
    ProviderFindingStatus,
    ProviderGovernanceFinding,
    SourceAcquisitionChecklistItem,
    SourceGovernanceRecord,
    VerificationStatus,
)

FYERS_WRITTEN_REFERENCE = "FYERS support, Rupesh Kumar Jha, 2026-12-11 (owner supplied)"
FYERS_FOLLOWUP_REFERENCE = "FYERS written follow-up (owner supplied, response date unspecified)"
FYERS_WRITTEN_DATE = date(2026, 12, 11)


def fyers_confirmed_governance() -> SourceGovernanceRecord:
    """Scoped findings from the owner-supplied written response."""
    rows = (
        ("LOCAL_HISTORICAL_STORAGE", "CONFIRMED", "Individual storage for personal research."),
        (
            "PERSONAL_BACKTESTING_AND_ML",
            "CONFIRMED",
            "Personal offline backtesting and historical statistical/ML research, "
            "subject to API terms.",
        ),
        (
            "SEPARATE_ACTIVATION_REQUIRED",
            "DENIED",
            "Permitted personal uses require no separate activation.",
        ),
        ("PAPER_OR_VIRTUAL_TRADING", "DENIED", "Paper and virtual trading usage is prohibited."),
        (
            "RAW_PRICE_AVAILABILITY",
            "DENIED",
            "API does not provide original unadjusted historical equity prices.",
        ),
        (
            "EQUITY_PRICE_ADJUSTMENT",
            "CONFIRMED",
            "Historical prices reflect splits, bonus issues and cash dividends.",
        ),
        ("HISTORICAL_VOLUME_ADJUSTMENT", "CONFIRMED", "Historical equity volumes are adjusted."),
        (
            "POST_CLOSE_CANDLE_INTERPRETATION",
            "CONFIRMED",
            "15:30-15:39 IST one-minute bars represent CAS for eligible stocks.",
        ),
        ("PRIVATE_CLOUD_STORAGE", "UNRESOLVED", "Private VPS storage remains unresolved."),
        (
            "RETENTION_POST_SUBSCRIPTION_EXPIRY",
            "CONFIRMED",
            "Prime history may be retained after expiry for personal offline research and "
            "backtesting, subject to API terms.",
        ),
        (
            "CORPORATE_ACTION_ADJUSTMENT_METHOD",
            "UNRESOLVED",
            "Exact adjustment factors and methodology remain unresolved.",
        ),
        (
            "RETROSPECTIVE_REVISIONS",
            "CONFIRMED",
            "Historical equity prices and volumes may be retrospectively revised.",
        ),
        (
            "REALTIME_PAPER_RESTRICTION_SCOPE",
            "DENIED",
            "Private real-time simulated execution and forward-testing fall under the paper ban.",
        ),
        (
            "CROSS_BROKER_SIGNALS",
            "DENIED",
            "Using FYERS data to facilitate trading through another broker is prohibited.",
        ),
        (
            "CROSS_BROKER_DERIVED_MODELS",
            "UNRESOLVED",
            "Cross-broker usage of derived models has not been confirmed.",
        ),
    )
    return SourceGovernanceRecord(
        schema_version="1.1.0",
        source_id="fyers_historical_api",
        source_name="FYERS API v3 Historical Market Data",
        verification_status=VerificationStatus.PARTIALLY_VERIFIED,
        local_storage_approved=True,
        derived_research_approved=True,
        written_response_date=FYERS_WRITTEN_DATE,
        permission_evidence=(FYERS_WRITTEN_REFERENCE, FYERS_FOLLOWUP_REFERENCE),
        provider_findings=tuple(
            ProviderGovernanceFinding(
                topic=topic, status=ProviderFindingStatus(status), summary=summary
            )
            for topic, status, summary in rows
        ),
        applicable_restrictions=(
            "Individual personal research only.",
            "Paper and virtual trading prohibited, including private real-time forward-testing.",
            "Use of FYERS data to facilitate trading through another broker prohibited.",
        ),
    )


def default_external_source_governance() -> tuple[SourceGovernanceRecord, ...]:
    """Return baseline governance records for external data sources.

    The FYERS entry includes scoped written findings. Other sources keep unapproved defaults.
    """
    return (
        fyers_confirmed_governance(),
        SourceGovernanceRecord(
            source_id="nse_official_calendars",
            source_name="NSE Official Trading Calendars & Circulars",
            verification_status=VerificationStatus.UNVERIFIED,
            applicable_restrictions=(
                "Requires official archive covering holidays, Muhurat, and special sessions.",
            ),
            notes="Must distinguish verified closures from unverified historical gaps.",
        ),
        SourceGovernanceRecord(
            source_id="nse_corporate_actions",
            source_name="NSE Official Corporate Action Announcements",
            verification_status=VerificationStatus.UNVERIFIED,
            applicable_restrictions=(
                "Exact announcement timestamps required for point-in-time adjustment safety.",
            ),
        ),
        SourceGovernanceRecord(
            source_id="nse_indices_constituents",
            source_name="NSE Indices Historical Constituent Rebalance Circulars",
            verification_status=VerificationStatus.UNVERIFIED,
            applicable_restrictions=(
                "Survivorship-free backtesting blocked until Nifty 50/500 history is imported.",
            ),
        ),
        SourceGovernanceRecord(
            source_id="nse_instrument_lifecycle",
            source_name="NSE Instrument Master, Symbol Changes, Suspensions & Delistings",
            verification_status=VerificationStatus.UNVERIFIED,
            applicable_restrictions=(
                "Raw execution prices and delisted history require authoritative archive.",
            ),
        ),
    )


def default_source_acquisition_checklist() -> tuple[SourceAcquisitionChecklistItem, ...]:
    """Return acquisition and verification actions required prior to Phase 1C.4."""
    return (
        SourceAcquisitionChecklistItem(
            item_id="CHK-CAL-01",
            source_id="nse_official_calendars",
            category="Trading Calendars",
            title="Official NSE holiday, Muhurat, and special Saturday/shortened circulars",
            required_information=(
                "Complete holiday dates and closure notices across target backtest years.",
                "Muhurat trading and special weekend/emergency session open/close times in IST.",
                "Intraday halt or exceptional market closure notices.",
            ),
            official_source_verification_needed=True,
            written_vendor_clarification_needed=False,
            status=VerificationStatus.UNVERIFIED,
            blockers=(
                "Only local synthetic calendar fixtures exist; real NSE archives not imported.",
            ),
        ),
        SourceAcquisitionChecklistItem(
            item_id="CHK-CA-01",
            source_id="nse_corporate_actions",
            category="Corporate Actions",
            title="Official NSE corporate action ledger (splits, bonuses, dividends, rights)",
            required_information=(
                "Announcement date/time, ex-date, record date, and exact share/cash ratios.",
                "Authoritative demerger cost-apportionment / merger swap ratios.",
            ),
            official_source_verification_needed=True,
            written_vendor_clarification_needed=False,
            status=VerificationStatus.UNVERIFIED,
            blockers=(
                "Only synthetic fixtures loaded; unverified against full historical NSE universe.",
            ),
        ),
        SourceAcquisitionChecklistItem(
            item_id="CHK-CONST-01",
            source_id="nse_indices_constituents",
            category="Historical Constituents",
            title=(
                "NSE Indices historical Nifty 50 and Nifty 500 constituent rebalance announcements"
            ),
            required_information=(
                "Historical addition/exclusion effective dates and announcement timestamps.",
                "Full constituent replacement audit without current-list survivorship backfill.",
            ),
            official_source_verification_needed=True,
            written_vendor_clarification_needed=False,
            status=VerificationStatus.UNVERIFIED,
            blockers=(
                "Authoritative historical Nifty 50/500 constituent ledger unavailable locally.",
            ),
        ),
        SourceAcquisitionChecklistItem(
            item_id="CHK-LIFE-01",
            source_id="nse_instrument_lifecycle",
            category="Instrument Lifecycle",
            title="Historical NSE symbol changes, temporary suspensions, mergers, and delistings",
            required_information=(
                "Exact ticker-change effective dates and ISIN continuity records.",
                "Suspension and resumption dates vs permanent delisting dates.",
                "Confirmed availability of unadjusted historical execution prices (`RAW`).",
            ),
            official_source_verification_needed=True,
            written_vendor_clarification_needed=False,
            status=VerificationStatus.UNVERIFIED,
            blockers=(
                "Delisted equity raw historical coverage and suspension logs remain unacquired.",
            ),
        ),
        SourceAcquisitionChecklistItem(
            item_id="CHK-FYERS-01",
            source_id="fyers_historical_api",
            category="Provider Licensing & Adjustment Semantics",
            title=(
                "FYERS API terms, local retention, cloud archival, and adjustment clarification"
            ),
            required_information=(
                "Whether cross-broker use of derived models is permitted.",
                "Standard retention terms and exact Prime API conditions.",
                "Whether cloud VPS storage for single-owner automated trading is permitted.",
                "Exact adjustment methodology, revision timing and historical CAS eligibility.",
            ),
            official_source_verification_needed=True,
            written_vendor_clarification_needed=True,
            status=VerificationStatus.UNVERIFIED,
            blockers=(
                "Follow-up FYERS clarification pending for unresolved uses.",
                "Raw equity history unavailable through FYERS.",
            ),
        ),
    )


def prioritized_acquisition_roadmap() -> dict[str, tuple[dict[str, str], ...]]:
    """Prioritize external data acquisition between bounded recent pilot vs long-term research."""
    return {
        "bounded_recent_pilot": (
            {
                "priority": "P0",
                "item_id": "CHK-FYERS-01",
                "requirement": (
                    "Resolve VPS and derived-model scope. Acquire dated "
                    "CAS eligibility and independent raw-price evidence."
                ),
            },
            {
                "priority": "P1",
                "item_id": "CHK-CAL-01",
                "requirement": (
                    "Verified recent-year NSE holiday, Muhurat, and special-session calendar feed."
                ),
            },
            {
                "priority": "P2",
                "item_id": "CHK-CA-01",
                "requirement": (
                    "Recent-year NSE corporate action ledger covering selected pilot equities."
                ),
            },
        ),
        "long_term_survivorship_free_research": (
            {
                "priority": "P0",
                "item_id": "CHK-CONST-01",
                "requirement": (
                    "Multi-year authoritative NSE Indices Nifty 50 / Nifty 500 historical "
                    "additions/removals with public announcement timestamps."
                ),
            },
            {
                "priority": "P0",
                "item_id": "CHK-LIFE-01",
                "requirement": (
                    "Multi-year historical instrument master, symbol changes, temporary "
                    "suspensions, delistings, mergers, and raw unadjusted execution prices (`RAW`)."
                ),
            },
            {
                "priority": "P1",
                "item_id": "CHK-CAL-01",
                "requirement": (
                    "Complete historical NSE holiday/special-session archive matching entire "
                    "backtest horizon."
                ),
            },
            {
                "priority": "P1",
                "item_id": "CHK-CA-01",
                "requirement": (
                    "Complete point-in-time split, bonus, dividend, rights, and demerger ledger."
                ),
            },
        ),
    }
