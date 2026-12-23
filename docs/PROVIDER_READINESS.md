# Phase 1C.5D–1C.5E provider readiness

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

## Phase 1C.5E provider comparison

The Global Datafeeds column reflects written vendor claims relayed by the owner, except where explicitly labeled as a local sample finding. The latest correspondence adds detail to the Phase 1C.5D record. The matrix records capability and usage claims separately from licensing approval and operational readiness.

| Topic | Global Datafeeds | FYERS |
| --- | --- | --- |
| Historical coverage | Equity data from 2010. Confirm coverage by instrument, exchange, resolution and package. | Standard advertises one year of minute history and five years of daily history. Prime advertises NSE minute history from December 2017 and daily history from January 1998, with BSE minute and daily history from May 2019. Instrument-level completeness is open. |
| Raw execution prices | Adjusted and unadjusted OHLCV offered. Historical tick best bid and ask offered. Tradable-equity evidence is pending. | Original unadjusted equity history is unavailable through the historical API according to FYERS. |
| Adjustment methodology | Split and bonus adjustments with dividends excluded. Factors, rounding, revision policy and volume methods need verification. | Provider-adjusted prices and volumes cover splits, bonuses and cash dividends and may be revised. Exact factors and methodology remain open. |
| Reference data | Instrument master add-on. Historical constituents, corporate actions, delisted companies and symbol changes reported. Verify completeness, effective dates and publication times. | Independently verified point-in-time calendars, constituents, lifecycle and corporate actions remain acquisition dependencies. |
| Retention | One-time bulk CSV and permanent local retention reported. Confirm contract scope, including any difference from subscription retention. | Personal historical storage under terms. Prime post-expiry retention confirmed in correspondence for personal offline research and backtesting under API terms. |
| Offline research, ML and models | Private offline ML training and retention of trained models reported. Confirm research, model use, retention, redistribution and publication terms. | Personal offline research, backtesting and statistical/ML research under applicable terms. Cross-broker use of derived models remains unresolved. |
| Private VPS | Private VPS usage reported. Confirm permitted storage and processing, operational access and geography in writing. | Unconfirmed. |
| Independent broker execution | Reported as subject to licensing. Formal permission and scope pending. | Using FYERS data to facilitate trading through another broker is explicitly prohibited. Derived-model use remains unresolved. |
| Paper and forward testing | Vendor reports paper and virtual trading prohibition and a restriction involving other providers. Exact cross-provider and forward-testing scope remain open. | Paper and virtual trading including private real-time simulated execution and forward testing are prohibited. |
| Announcements and news | Corporate announcements reported from 2019 onward. Vendor reports no historical general-news archive. | Comparable announcement and news coverage remains unverified. |
| Pricing | Owner-relayed Nifty50 spot-index minute quote below. Equity and bundle pricing pending. | Plan-specific pricing has no comparable scope or quote in this evaluation. |
| Independently verified evidence | Local inspection reproduced the two spot-index samples described below. Equity depth, raw prices, usable equity bid/ask, reference records and license permissions remain unverified. | Existing adapter maps minute and daily requests. Scoped historical probe evidence is recorded in the repository. Neither adapter support nor sample observations establish licensing or complete coverage. |

### Local spot-index sample inspection

Both owner-supplied archives were found locally and inspected read-only. The two local copies of the tick archive are byte-identical. No sample payload entered the warehouse.

| Original archive | SHA-256 |
| --- | --- |
| `SAMPLE_NIFTY 50 (SPOT)_1Min.zip` | `6edba8912e4552250704ccdd9ddea237e7fedb4c1b34615d0d1fae302b4a0ad7` |
| `NIFTY 50 Spot Index.zip` | `9380f155634ba53b77c4721e79ac5be06b126fcdb8c13084e6db7a689214dbc7` |

- **Minute, August 10–14, 2026.** Five CSV members with ticker, date, time, OHLC, volume and open interest. Reproduced 2,069 rows, of which 1,875 fit an assumed 09:15–15:30 IST regular-session grid and 194 fall outside it. Each day had 375 regular slots. All labels end in `:59`. There were zero inverted or nonpositive OHLC rows, repeated timestamps, or exact duplicate rows. Volume and open interest are zero throughout. Of 155 post-market rows, 150 repeat the preceding post-market OHLC within the same day. This pattern needs vendor interpretation before any auction or executable classification.
- **Candle contract check.** A temporary CSV mapped the last-second label one second forward to the candidate bar-close endpoint, with decimal input, explicit unavailable volume and unverified price basis. The existing inspector found all 1,875 expected slots and no canonical quality issues under an assumed regular grid and declared completeness for that diagnostic only. It classified 119 rows as out of session and left 75 with unresolved post-close eligibility. A second run without the assumed calendar and completeness admitted zero intervals and flagged all 2,069 rows for missing calendar evidence. Actual timestamp semantics, timezone, completeness and first observed availability still need confirmation.
- **Tick, August 17–21, 2026.** Five CSV members with ticker, date, time, LTP, buy/sell price and quantity, last traded quantity and open interest. The candle inspector supports OHLC samples up to 50,000 rows, so a read-only CSV scan by daily archive member supplied the tick diagnostics. Reproduced 510,107 rows across 127,303 distinct second timestamps. There were 89,137 exact repeated rows after their first occurrence and 382,804 rows beyond the first observation per second. The file timestamps never move backwards within a day. That does not resolve within-second sequence. The assumed session classified 450,899 rows inside and 59,208 outside regular hours. All bid/ask prices and quantities, last traded quantities and open interest are zero. A positive LTP field in each record is evidence of an index observation.

### Compatibility and outstanding evidence

- **Canonical candles and sessions.** Preserve original source labels and provenance. Confirm whether the last-second label denotes the end of the minute, then map it to canonical half-open intervals at the verified timezone and fixed decimal precision. Establish actual availability separately from event labels and record ingestion time. Resolve exchange holidays, special sessions and auction eligibility. Quarantine unresolved post-close records rather than discarding them or treating repeated snapshots as execution evidence.
- **Tradable equity and raw prices.** Map vendor symbols to stable exchange instruments with dated symbol and ISIN/lifecycle links. The spot index is a non-tradable analytical reference. Its volume, open-interest and bid/ask placeholders provide no evidence for constituent liquidity, fills, or spreads. Seal raw and adjusted series separately after verifying their price and volume semantics. Verify splits, bonuses, other actions, delistings and historical membership using original publication and revision times to control survivorship and look-ahead.
- **Tick research and ML.** Require tradable equity quote/trade samples, quantity units, quote-vs-trade indicators, clock precision, sequence guarantees, duplicate rules, side conventions and observable receipt times. Keep unresolved ordering out of fill simulation and protection-latency estimates. Index price features can serve as analytical context subject to causal availability. Mask unavailable volume and quote-derived features. Preserve revision lineage and audit retrospective adjustment leakage.
- **Corporate announcements.** Require licensed historical samples with source IDs, issuer mapping, announcement and observed publication timestamps, ingestion times, original document identifiers, corrections and revisions. Use the existing planned point-in-time event path with deduplication and separate content, model and redistribution rights. The reported historical product is corporate announcements.

### Quotation and acquisition dependencies

The owner relayed **₹6,000 per year plus 18% GST** for **Nifty50 spot-index minute data only**. The arithmetic assumes the same quoted annual rate and GST with no discount.

| Years | Before GST | GST | Total |
| ---: | ---: | ---: | ---: |
| 5 | ₹30,000 | ₹5,400 | ₹35,400 |
| 10 | ₹60,000 | ₹10,800 | ₹70,800 |
| 16 | ₹96,000 | ₹17,280 | ₹113,280 |

Outstanding requests cover paired raw and adjusted individual-equity files, equity tick bid/ask samples, point-in-time constituent and corporate-action records, delisted and renamed instruments, and announcement samples. Obtain separate 5-, 10- and 16-year equity package quotes, bulk discounts and bundled index pricing. Review formal terms for archival and retention, VPS, ML and model rights, publication, independent broker execution and paper/forward use. The spot quotation provides no basis for an equity or Nifty500 estimate. Provider selection and acquisition approval remain open.

### Phase 1C.5F feasibility boundary

Phase 1C.5F.1 documents the candidate inverse methods, evidence requirements, licensing questions and acceptance gates. A bounded Phase 1C.5F.2 pilot is justified once matched licensed raw equity controls and verified point-in-time corporate actions are available. Unresolved rounding ambiguity, unknown provider methodology and historical availability remain blockers for execution use. The spot-index samples supply index diagnostics. [FYERS reconstruction feasibility](FYERS_RECONSTRUCTION_FEASIBILITY.md)

## Phase 1C.5G local equity normalization

The owner independently reported 938,892 minute candles in each of the paired adjusted and declared-unadjusted Global Datafeeds samples from 6–8 September 2017. The samples contained 1,856 equity symbols and identical keys, with zero duplicate keys, missing fields or invalid OHLC. Adjusted prices differed in 186,674 candles across 294 symbols. Volume was identical across the pair. RELIANCE showed unadjusted-to-adjusted factors of 4 before the 2017 bonus and 2 afterward. These are owner-reported sample observations. Exchange authenticity, exact timestamp meaning, original availability, adjustment and volume methodology, and formal licensing remain open.

The offline adapter accepts local UTF-8 CSV and ZIP files containing CSV members. It supports ticker or symbol with split Date and Time columns or a combined DateTime or Timestamp column, OHLC and integral share volume. Open interest is accepted as a source column and omitted from cash-equity candle output. Source symbols must match explicit effective-dated `global_datafeeds` aliases in a canonical instrument registry. The scope is NSE cash-equity minute bars. Historical symbol publication times still require point-in-time reference evidence.

### Offline commands

`sample-spec.json` must name the input price basis and evidence, record local diagnostic authorization, and specify the timezone, date format, timestamp convention, date range, inspection cutoff, share units and completeness. Choose `unclassified` with no calendar or `verified_regular` with observed calendar entries available by the inspection cutoff. Available clock conventions are `bar_open`, exclusive `bar_close` and `last_second`. Use `last_second` only when the supplied evidence supports that interpretation.

```sh
quantedge gdf-sample-inspect --sample sample.zip --spec sample-spec.json --registry instruments.json
quantedge gdf-sample-plan --sample sample.zip --spec sample-spec.json --registry instruments.json
quantedge gdf-sample-compare --unadjusted-sample unadjusted.zip --unadjusted-spec unadjusted.json --adjusted-sample adjusted.zip --adjusted-spec adjusted.json --registry instruments.json
```

A declared last-second label of `09:15:59` IST becomes the half-open interval `[09:15:00, 09:16:00)` IST with an event timestamp of `09:16:00`. Original availability remains `UNKNOWN`. A ₹400 vendor-declared unadjusted open and ₹100 adjusted open produce a ratio of 4. A later ₹200 and ₹100 pair produces 2. Equal 25-share volumes count as unchanged, independent of the price factor. Ratios use exact encoded values by default. An explicit `--ratio-tolerance` can account for known rounding. Factor transitions and inconsistent OHLC ratios are diagnostics.

The normalization plan scopes separate declared-unadjusted and provider-adjusted candidate streams. The former remains `UNVERIFIED` and the latter uses `PROVIDER_ADJUSTED`. Missing, duplicate and unresolved post-close evidence is reported. Verified-grid gaps may reflect no-trade periods, halts or sample omissions. The tools use temporary local scratch space and keep the original files read-only. They leave provider acquisition, corporate-action adjustment, warehouse publication, archival and operational approvals gated.

### Independent equity reconciliation

Use the offline `provider-sample-reconcile` command with two compatible local `SampleSpec` inputs and a `ReconciliationSpec` JSON file.

```sh
uv run --offline --no-sync quantedge provider-sample-reconcile \
  --left-spec left-spec.json --left-sample left.csv \
  --right-spec right-spec.json --right-sample right.csv \
  --reconciliation-spec reconciliation.json
```

The reconciliation spec supplies a timezone-aware `recorded_at`, observed calendar revisions, a source attestation for each side, and optional `Tolerances`. Each source attestation pins `upstream_origin`, `content_sha256`, `provenance` and `verification`. Use independently acquired observations and disclose upstream resellers. The workflow checks distinct provider and origin labels and sample byte hashes. The owner remains responsible for substantiating independence and licensing. Identical source bytes are reported.

Input inspection retains the current file, row and date limits. Global Datafeeds bulk CSV/ZIP normalization and paired adjustment comparison retain their Phase 1C.5G interfaces. The independent comparison uses the existing bounded sample format and requires compatible explicit price and volume bases. It cannot infer conventions from vendor names or file labels.
