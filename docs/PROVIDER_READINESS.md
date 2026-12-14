# Phase 1C.5D provider sample readiness

Real-market validation, post-cost profitability research and capital preservation take priority over additional synthetic strategies and ML features. The provider matrix starts from repository evidence. Unknown permissions leave the corresponding use blocked. All sample inspection in this phase is local and diagnostic.

## Readiness audit

| Priority | Finding | Pilot dependency |
| --- | --- | --- |
| Critical | The provider protocol, stable instrument registry, canonical candle schema, validation and quality reconciliation, catalog, and replay readiness checks are reusable. The existing operational CLI and authenticated downloader are wired to FYERS. | A new source needs a provider-specific reader or adapter and a governed path into the existing warehouse. Validate entitlement and identities before connecting it. |
| Critical | FYERS uses daily interactive authentication, provider symbols, plan-specific quotas and request windows. Its minute convention and daily date encoding are adapter-specific. Current sample tooling has no authentication path. | An authorized provider sample and documented endpoint or file schema must establish timestamp convention, requested timeframe and missing-bar meaning. |
| Critical | FYERS confirms adjusted equity prices and volumes. Raw equity history is unavailable through the historical API. Exact factors, revision schedules and volume methodology remain open. | Obtain a licensed raw execution-price source and versioned exchange corporate actions. Treat matched adjusted series as diagnostics only. |
| Critical | Existing point-in-time reference gates need verified calendars, lifecycle, symbol/ISIN history, corporate-action records with availability, and dated constituent evidence. | Verify instrument and calendar coverage for the exact proposed window. An observed calendar grid alone cannot distinguish an omitted bar from a legitimate no-trade or suspended interval. |
| Critical | The operational gates still require permissions, provider authentication, validated budgets, completeness and checksum evidence. Authoritative replay additionally needs raw execution prices, observed availability, approved reference evidence, fees and settlement. | Diagnostic success does not authorize ingestion, archival, publication or authoritative backtesting. |
| Important | FYERS post-close bars can represent the closing auction for eligible instruments. Its historical availability can be estimated. Other provider volume may be shares, units, adjusted counts or unavailable for indices. | Declare interval and unit semantics, preserve unknown label availability, and verify auction eligibility against the calendar. |
| Important | Published plan history is not instrument-level completeness. Trading halts and membership changes can create false missing-bar or survivorship conclusions. | Validate depth, revisions and missing observations on all six requested instruments at the proposed dates. |
| Optional | Tick, bid/ask and richer liquidity evidence are valuable for later execution research. | The bounded candle pilot does not require them. They remain relevant to fill realism and protection latency. |

## Provider matrix and onboarding effort

Engineering estimates assume the provider supplies written permission, an accessible sample and usable specifications. They exclude vendor response time, procurement, calendar/reference acquisition, and the separately approved actual pilot. Unknown capability and scope are open questions.

| Source | Established evidence | First integration work and estimated effort |
| --- | --- | --- |
| FYERS Standard | Existing adapter and plan/scoped company correspondence. Historical API denies raw equity history and paper, private real-time forward-testing and direct cross-broker trading uses. | **1–2 engineering days** for diagnostic sample validation and a gated preflight, assuming approved samples and calendar evidence. An independent raw execution source remains mandatory. |
| FYERS Prime | Additional advertised coverage and scoped post-expiry personal retention under API terms. Exact adjustment methods, VPS and cross-broker derived models remain unresolved. | **1–3 days** to validate plan entitlement, historical depth, revisions, budget and supported pilot instruments using the existing adapter. |
| Upstox | Enquiry pending. | **3–6 days** assuming an approved documented candle export or HTTP API, stable instrument mapping, date and timezone conventions, raw history semantics and explicit retention terms. |
| Dhan | No scoped evidence recorded. | **3–6 days** under the same API/export and mapping assumptions. Verify timestamp, volume, raw/adjusted basis and range limits first. |
| Global Datafeeds | Owner-reported vendor response covers historical coverage, bulk delivery, licensing and an explicit paper-trading prohibition. See below. | **4–8 days** assuming licensed historical files or a supported API. Confirm symbol history, decimal precision, download/bulk quotas and dataset rights. |
| TrueData | No scoped evidence recorded. | **4–8 days** assuming usable licensed export/API documentation and a sample with agreed adjustments and units. |
| Direct NSE | Enquiry pending. | **3–8 days** for one approved documented file product. Verify delivery format, field semantics, product scope, calendar coverage and permissions. Separate products or incomplete historical reference coverage add work. |

## Offline commands

Run from the checkout. All inputs are local. Save stdout under the ignored `reports/` directory if a retained report is needed.

```sh
uv run --offline --locked quantedge provider-capabilities --matrix configs/provider-evaluation.toml
uv run --offline --locked quantedge provider-sample-inspect --spec sample.json --sample sample.csv
uv run --offline --locked quantedge provider-sample-compare --left-spec left.json --left-sample left.csv --right-spec right.json --right-sample right.parquet --tolerances tolerances.json
uv run --offline --locked quantedge provider-pilot-readiness --spec pilot.json
```

Example sample specification. Replace fixture identifiers and approval provenance with the actual local evidence. Supply `calendar` entries using the existing `TradingDayEntry` representation with a source document, observed availability timestamp and session or closure. With no evidence, interval alignment is unresolved.

```json
{
  "schema_version": "1.0",
  "provider": "synthetic",
  "provenance": "owner-authorized fixture",
  "inspection_authorized": true,
  "recorded_at": "2025-02-15T00:00:00Z",
  "format": "csv",
  "columns": {"instrument":"symbol","timestamp":"time","open":"o","high":"h","low":"l","close":"c","volume":"v","complete":"complete"},
  "instruments": [{"source":"REL","instrument_id":"NSE:EQ:RELIANCE"}],
  "timezone": "Asia/Kolkata",
  "timestamp_format": "iso8601",
  "timestamp_semantics": "bar_open",
  "timeframe": "1m",
  "price_unit": "raw_inr",
  "volume_unit": "shares",
  "volume_basis": "fixture-traded-shares",
  "adjustment": "RAW",
  "price_basis": "fixture-unadjusted-inr",
  "completeness": "column",
  "start_date": "2025-01-02",
  "end_date": "2025-01-02",
  "max_rows": 1000,
  "calendar": []
}
```

JSON samples use an array of row objects. CSV has one header row. Parquet uses mapped top-level fields. Intraday ISO timestamps may be naive in the declared timezone or carry a matching explicit offset. Epoch seconds and milliseconds are UTC Unix instants. Daily date labels map to observed exchange-session bounds. Missing completeness is an explicit unknown policy. Volumes in thousands of shares normalize to whole shares. Canonical prices must fit the existing INR 1e-4 fixed-point encoding. Source line values remain unchanged.

Comparison requires the same timeframe, compatible explicit non-unknown adjustment/price basis and compatible volume basis when both samples carry volume. Price tolerance exceeds only when both absolute and left-relative tolerances are exceeded. Volume differences are signed right minus left. Example tolerances are `{"price_abs":"0.01","price_relative":"0.001","volume_abs":0,"top":10}`. A left close of 100 and right close of 101 differ by ₹1 and 1% of the left close. Counts and timestamp gaps refer to canonical usable observations within the common declared instrument/date scope. Independent provider agreement does not establish correctness.

Corporate-action evidence is an optional `actions` array of `{"event": <CorporateActionRecord>, "verification": "VERIFIED"}`. Pre/post observations come from within seven calendar days, with comparison anchored to the ex-date. A documented, observed 2-for-1 split with closes 100 and 50 is consistent with a 1/2 raw price ratio within tolerance. A volume move from 100 to 200 is reported as 2× without inferring the methodology. Verified split/bonus evidence provides rational backward factors. Cash dividends retain the declared cash amount and require external reference-price/methodology evidence for a factor. The diagnostic does not apply factors.

A pilot JSON starts with `{"provider":"upstox","assessed_at":"2026-12-13T00:00:00Z"}`. Optional `start_date`, `end_date`, `calendar`, `evidence` and `budget` add dated evidence. An evidence item specifies `status`, `detail`, `reference` and optional `evidence_date`. The `budget` object uses `planned_requests`, `max_attempts`, `requests_per_second`, `requests_per_minute` and `requests_per_day`. The plan uses RELIANCE, TCS, HDFCBANK, SBIN, INFY and Nifty50, one-minute and daily candles and 20 verified sessions. The inspector never chooses actual pilot dates. An index remains an analytical reference and is non-tradable. Existing gates and separate owner authorization govern acquisition and warehouse publication.

Evaluate data quality, coverage and permitted use ahead of subscription cost. Track historical research, ML, paper and forward testing, VPS processing, retention including post-expiry, derived models and independent-broker execution as separate permissions. Provider selection and procurement remain open.

### Global Datafeeds owner-reported response

The following claims come from the vendor response relayed by the owner. Independent verification and formal licensing approval remain pending.

- Historical market data is advertised from 2010. The vendor reports adjusted and unadjusted OHLCV, with adjustments covering splits and bonuses and excluding dividends. It also reports historical tick-level best bid and ask from 2010.
- The instrument master is available as an add-on. The vendor reports one-time bulk CSV delivery with indefinite historical data retention.
- Personal research and automated trading are subject to licensing. Permission for local open-source ML training remains ambiguous.
- The vendor explicitly prohibits paper and virtual trading and stated a restriction involving other providers. The exact scope across providers requires written clarification.
- News and Corporate Announcements APIs are available according to the vendor. Pricing, exact resolution coverage, historical constituents, corporate-action datasets, VPS processing and independent-broker permissions remain unresolved.
