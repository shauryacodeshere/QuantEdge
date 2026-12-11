"""Data governance policies, unapproved defaults, and external source checklist."""

from __future__ import annotations

from quantedge.reference_data.contracts import (
    SourceAcquisitionChecklistItem,
    SourceGovernanceRecord,
    VerificationStatus,
)


def default_external_source_governance() -> tuple[SourceGovernanceRecord, ...]:
    """Return baseline unapproved governance records for all external data sources.

    All permissions default to `False` until explicit documentary or written approval exists.
    """
    return (
        SourceGovernanceRecord(
            source_id="fyers_historical_api",
            source_name="FYERS API v3 Historical Market Data",
            verification_status=VerificationStatus.UNVERIFIED,
            applicable_restrictions=(
                "Historical download & local retention beyond active subscription unverified.",
                "Redistribution and cloud caching require written vendor clarification.",
                "Historical cash-dividend adjustment status remains UNVERIFIED.",
            ),
            notes=(
                "Phase 1B.2 confirmed split/bonus adjustment for 2 sampled equities; "
                "all licensing/retention permissions remain unapproved defaults."
            ),
        ),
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
                "Written clarification on storing historical FYERS OHLCV locally for research.",
                "Retention obligations if Standard/Prime subscription lapses or terminates.",
                "Whether cloud VPS storage for single-owner automated trading is permitted.",
                "Confirmation of dividend adjustment, 15:30-15:39 IST origin, and raw prices.",
            ),
            official_source_verification_needed=True,
            written_vendor_clarification_needed=True,
            status=VerificationStatus.UNVERIFIED,
            blockers=(
                "Written clarification from FYERS support/legal pending.",
                "Cash-dividend adjustment behavior remains empirically UNVERIFIED.",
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
                    "Written FYERS confirmation of local personal storage, post-close 15:30-15:39 "
                    "origin, and raw vs dividend adjustment rules."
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
