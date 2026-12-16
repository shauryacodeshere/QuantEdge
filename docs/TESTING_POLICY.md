# QuantEdge — Testing Policy

- **Document Version:** 1.0.0
- **Test Runner:** `pytest` (strict markers, isolated unit tests, deterministic fixtures)

---

## 1. Testing Tiers

### 1.1 Unit Tests (`tests/unit/`)
- Fast, deterministic, zero network/broker/filesystem-side-effect tests.
- Cover configuration validation, execution mode safety guards, secret redaction, pure financial math (`Decimal` rounding, lot/tick alignment), feature transformations, signal logic, and individual risk rules.
- Every bug fix must include a regression unit test.

### 1.2 Contract & Schema Tests (`tests/unit/` or `tests/integration/`)
- Validate every canonical contract in `docs/DATA_CONTRACTS.md` (equities, indices, futures, options):
  - Reject naive/non-UTC timestamps, `high < low`, negative volumes, `float` leakage where `Decimal` or scaled `Int64` is required, `INDEX` marked tradable, `OPTION` missing strike/expiry/option_type, or invalid `lot_size`.
  - Verify point-in-time `InstrumentRegistry` resolution (including historical ticker changes, `InstrumentLifecycleEvent` states distinguishing `TEMPORARILY_SUSPENDED` vs `DELISTED`/`MERGED_TERMINATED`, and merger lineage separation), immutable `provider_symbols`, ambiguous mapping rejection, deterministic JSON round-trip, `ExchangeCalendar` multi-segment session boundaries/revisions/special sessions (`KNOWN_CLOSED_*` vs `MISSING_CALENDAR_COVERAGE`), session-aware `1m` aggregation (including `SHORTENED_SESSION_INTERVAL` vs `INCOMPLETE_BAR`, mixed-source tagging, and `:derived_1d` separation), explicit `PriceInputUnit` encoding, clean storage gates, Parquet/DuckDB round-trips, warehouse config/path-traversal rejection, SQLite catalog constraints/locks, Bronze/Gold spec guards, `reference_data` point-in-time corporate action factors, anti-double-adjustment/`UNVERIFIED` blocks, survivorship-free constituent queries, revisioned conflict rejection, unapproved governance defaults, offline `ref-*` CLI commands, and Phase 1C.4 `quality` contracts (expected-coverage clipping/undefined-calendar handling, point-in-time revision isolation, temporary suspension splitting, strict 5-tier research-readiness gating, SHA-256 report tamper detection, and offline `quality-*` CLI commands).
  - Keep performance/encoding/warehouse/ingestion/reconciliation/replay/accounting benchmarks (`scripts/benchmark_price_encoding.py`, `scripts/benchmark_validation_aggregation.py`, `scripts/benchmark_warehouse.py`, `scripts/benchmark_ingestion.py`, `scripts/benchmark_quality_reconciliation.py`, `scripts/benchmark_compaction.py`, `scripts/benchmark_backtest_replay.py`, `scripts/benchmark_phase2b_execution.py`, `scripts/benchmark_phase2c_accounting.py` / `scripts/benchmark_phase2b_vs_phase2c.py`) separate from the default `pytest` suite.

### 1.3 Integration Tests (`tests/integration/`)
- Verify cross-module workflows using local synthetic/fixture Parquet datasets, DuckDB queries, and deterministic mocked provider transports (zero real network calls or credentials in default CI):
  - `ingestion` normalization (`FyersHistoricalDataProvider` + `FyersRestClient` over `HttpTransport` mock) -> `market_data` validation (`validate_candles`) -> `storage` Parquet/DuckDB POC.
  - `ingestion` + `storage` resumable orchestration: deterministic chunk planning, unfinished-candle exclusion, symbol-boundary & lifecycle termination splitting, `require_verified_calendar` gating, FYERS unverified daily-fallback blocking vs post-close `POST_CLOSE_SESSION` tagging, duplicate active job rejection, allowed/forbidden `JobStatus` state transitions, monotonic `lease_token` fencing & stale-worker rejection inside `catalog.writer_lock()` via `pre_publish_fence` before Silver move/commit, pre-dispatch durable attempt budgets across repeated crashes, one-attempt HTTP enforcement, multiprocess concurrent job claims & quota reservations (zero double-claims / zero oversubscription), expired worker lease recovery, clock-rollback protection, auth blocking & manual resume, Bronze credential & binary-float rejection, revision archival & `CANONICAL_SANITIZED_DECIMAL_JSON` fidelity, `1.1.0 -> 1.2.0` catalog & `1.0.0 -> 1.1.0` ops migrations, quality-preserving (`PARTIAL_OR_QUALITY_BLOCKED`) crash reconciliation without re-fetching, mid multi-partition publication recovery, structural `HttpxTransport` governance/live blocks, and offline CLI subcommands.
  - `storage` historical warehouse (`HistoricalWarehouse`): Silver batch-atomic staging/commit publication, `BUILDING` vs `SEALED` dataset lifecycle, bucket-config drift rejection, availability/provenance conflict rejection, quarantine preservation, idempotent vs conflicting writes, version isolation, integrity-aware DuckDB pruned & streaming queries (`CHECKSUM` / `FAST_STAT`), ambiguous facet rejection, SHA-256 corruption/missing-file detection, and mid-batch fault-injected crash recovery (`after_staging_write`, `after_partition_manifest:0`, `after_partial_publish:0`, `after_file_publish`).
  - Auth failures (`-15`, `-16`, `-17`, expired tokens, `0644` permissions), single-use expiring OAuth CSRF `state`, hidden interactive CLI auth exchange (`getpass`) with no argv/log/traceback/header leakage, plan/permission errors (`403`), rate limits (`429` + `Retry-After`), network timeouts, `no_data`, malformed JSON, conflicting duplicates, `AdjustmentStatus.UNVERIFIED` tagging, historical provider-symbol boundary rejection, and Standard/Prime config switches.
  - `quality` reconciliation & governance: bounded-memory DuckDB exact-interval reconciliation across Silver/Quarantine Parquet manifests (catching equal-count missing/unexpected timestamp mismatches, duplicate non-inflation, and exact quarantine timestamp attribution), `SQLiteJobStore` `NO_DATA`/failure diagnostics with frozen `ingestion_evidence`, zero double-counting across mutually exclusive `IntervalClassification` buckets, 5-purpose readiness positive/negative satisfiability, `QualityReportStore` SHA-256 revision persistence, and offline `quality-*` CLI workflows.
  - `storage` compaction & Phase 1C.5A pilot preparation: bounded-memory Silver Parquet compaction planning (`CARRY_FORWARD` + `MERGE_GROUP`), strict budget/conflict/corruption rejection, DuckDB order-independent + `EXCEPT ALL` logical equivalence checking, source immutability & parent lineage preservation, interrupted compaction crash recovery & idempotent resume, 8-item `False`-by-default FYERS written governance mapping, offline `warehouse-compact-*`/`pilot-*` CLI commands, and synthetic mocked 20-day pilot rehearsal (with real execution/archival and `LIVE` remaining locked).
  - `strategies` + `portfolio` proposals + `backtesting` (Phase 2A): monotonic `SimulationClock` causality & same-bar-open execution rejection, fail-closed `UNKNOWN` & `OBSERVED_ONLY` availability enforcement, time-bounded `TimeBoundedStrategyContext` history caps, multi-timeframe causality (`1m` + `5m`), simultaneous observation batching across chunk splits, warmup isolation, missing gap preservation without fabrication, regular/special/post-close session filtering, sealed & checksummed dataset gates, synthetic vs `AUTHORITATIVE_BACKTEST` enforcement, deterministic `result_fingerprint_sha256` across independent runs, and offline `backtest-*` CLI workflows.
  - `backtesting` order lifecycle & OHLC execution simulation (Phase 2B & Audit): fail-closed `OrderStateMachine` transitions (`CREATED`..terminal), duplicate `fill_id` & overfill blocking, causal fill timestamp & `recognized_at_utc`/`visible_to_strategy_at_utc` invariants, unsupported multi-leg `ExecutionAtomicity`/mode/index/suspended/tick/lot/short-sell rejections, standalone sell inventory reservations + partial/cancel/expire release + fill-time long caps across competing sells, single-instrument protective exit pair coordination across partial & multi-bar fills (zero double liquidation), delayed candle availability & strategy callbacks before recognition, no retroactive activation via `as_of_utc`, duplicate/auxiliary-timeframe bar isolation, explicit `OutOfRangeFillPricePolicy`, exact `Decimal` adverse tick-aligned slippage with limit bounds, `BarLiquidityAllocator` shared multi-order bar volume pools, subsecond `09:16:00.250 -> 09:16:00.000` bar-open fill blocking, strict cross vs opt-in touch limits, opening gaps, ambiguous intrabar policies (`CONSERVATIVE_ADVERSE_FIRST`, `SKIP_AMBIGUOUS`, `OPTIMISTIC_TARGET_FIRST_DIAGNOSTIC`), `DAY`/`IOC` semantics, end-to-end replay integration (`execution_policy_digest`, `execution_fingerprint_sha256`, `AUTHORITATIVE_BACKTEST` rejection of optimistic policies), and offline `backtest-simulate-orders` CLI checks.
  - `portfolio` accounting, transaction costs & replay integration (Phase 2C): `CashLedger` buy reservations, overdraft blocking, T+1/80%/immediate sale-proceeds availability & rollover; `PositionLedger` long-only weighted-average cost basis, immutable `AcquisitionLot`s, pro-rata acquisition fee allocation with zero-residual full liquidation; `TransactionCostEngine` effective-date routing, overlap/unverified schedule failure, incremental partial-fill brokerage caps, once-per-instrument-day DP charges, GST excluding STT/stamp duty, and zero double-counting of execution slippage; atomic fill commits & deterministic multi-ledger rollback on `REJECT_FILL` cash overruns vs `REDUCE_QUANTITY_TO_AVAILABLE` scaling; MTM valuation rejecting future quotes and flagging/failing stale/missing prices; causal intraday liquidation, overnight rejection and unsupported delivery conversion; `SizedSyntheticIntentProposer` & `PositionSizingPolicy`; 120-step deterministic invariant fuzzing (`reserve/fill/cancel/sell/advance_day`); replay-integrated causal `PortfolioView` visibility, corporate-action `ex_date` blocking for open holdings, `AUTHORITATIVE_BACKTEST` `RAW`+`VERIFIED`+non-`IMMEDIATE` gates, reproducible `accounting_fingerprint_sha256`, and offline `portfolio-*` CLI commands.
  - `features` -> `strategies` -> `portfolio` -> `risk` -> `backtesting` pipeline (Phase 2+).
  - Multi-leg `OrderIntent` routing through `risk` to `execution` paper simulator (Phase 6/7+).

### 1.4 Look-Ahead & Leakage Regression Tests
- Dedicated tests proving zero future leakage:
  - **Truncated-History Invariance:** Running feature calculation and strategy signal generation on `[t_0, t_k]` must produce **byte-for-byte identical** features and signals at `t_k` as running on `[t_0, t_N]` ($N > k$).
  - Multi-timeframe joins (e.g., `1d` onto `1m`) must never expose same-day `1d` close values prior to daily bar `availability_time`.

### 1.5 Deterministic Event Replay Tests
- Given an identical event stream, config hash, and seed, `backtesting` and `paper` replay must produce identical `OrderIntent`, `RiskDecision`, `Fill`, and `PortfolioSnapshot` sequences.
- Must cover corporate actions (splits/bonuses), derivatives expiry/rollover, and partial fills.

### 1.6 Failure-Recovery & Fail-Closed Tests
- Simulate adverse operational conditions and verify safe behavior:
  - Stale or out-of-order market data -> `risk` rejects opening orders (`STALE_DATA`).
  - Duplicate `idempotency_key` -> `execution` prevents duplicate submission.
  - Process crash mid-order -> restart reconciliation restores order/position state before allowing trading.
  - Kill switch activation -> blocks all new risk-increasing orders immediately and persists state.
  - Broker mismatch during reconciliation -> transitions to fail-closed halt.

---

## 2. Quality Gates per Task

Before any task or pull request is accepted:
1. `uv run pytest` passes with zero skipped critical assertions.
2. `uv run ruff check .` passes with zero warnings/errors.
3. `uv run ruff format --check .` passes.
4. `uv run mypy src` passes in strict mode.
5. In Phase 0+, CLI `quantedge version` and `quantedge health-check` execute cleanly without contacting external brokers.

Phase 2D verification covers independent sample-risk arithmetic, randomized drawdown paths, exact-interval benchmark regression, degenerate ratios, position episodes, fee attribution, irregular exposure weighting, unsupported flows, stale marks, missing history, corrupt reports and artifacts, policy-sensitive identity, CLI round trips and byte-for-byte source preservation. Run `uv run pytest -k phase2d` for focused diagnostics. The separate `scripts/benchmark_phase2d_analytics.py` benchmarks saved artifacts and a one-million-row Parquet scan. Replay creation is outside the timed evaluation.

### Phase 3D.3A execution and universe regressions

Use deterministic synthetic fixtures to verify recognition latency, protected quantities, post-entry close evidence and ambiguous entry-candle extrema. Assert that opening exits precede inferred intrabar exits and that a partially filled triggered stop keeps its remaining inventory protected while cancelling the competing target. Test overnight gaps, causal trailing changes, session liquidation and reservation release before replay completion. Repeated persisted runs must reproduce their protection diagnostics and fingerprints.

Use revisioned reference fixtures to distinguish membership and coverage available at a historical cutoff from later changes. Assert that future constituent changes preserve an earlier selection, and that missing coverage, stale cutoffs, mismatched snapshot identities and incomplete or inconsistent investment universes fail closed. Keep deterministic tie-breaking and complete-universe rebalance tests in the normal suite.

Phase 3E.1 fixtures verify typed candidate rejection, seeded search uniqueness, cross-axis rules, sequential lock exclusion, interrupted-attempt recovery, persisted replay and analytics verification, corrupted artifact rejection and idempotent completed-trial resume. Use a small synthetic fixture to preserve the distinction between infrastructure checks and strategy selection.

Experiment regressions cover exact budget/exhaustion outcomes, bounded traversal of huge products, failure and infeasibility persistence, unavailable objective evidence, deterministic Pareto layers and CLI recovery across a durable replay ID.

Phase 3F.1 regressions verify trading-session window planning, incomplete and overlapping window handling, outcome-interval purging, warm-up and evaluation isolation, frozen-selection recovery, future test-data perturbation, artifact corruption refusal, terminal order cancellation, and verified combined path arithmetic. A missing close excludes the failed fold and withholds the combined path. CLI fixtures remain synthetic and bounded.

Phase 4A.1A tests use exact Decimal label cases, observed and delayed feature and outcome fixtures, synthetic lifecycle events, chronological purging, future-price perturbations, bounded Parquet batches, deterministic repeated builds and artifact corruption. CLI reports omit holdout targets and distributions. The training accessor verifies its training artifact without opening other target partitions.

Phase 4A.1B tests check fitted train-only imputation, scaling and encoding, target-specific eligibility, missing and unseen classes, metric arithmetic and probability ordering, validation/test perturbations, holdout isolation, selected-artifact freeze ordering, deterministic repeats and corruption rejection. Timings use a small sealed synthetic fixture.

Phase 4A.1C checks idempotent registration, conflicting evidence, corrupt and symlinked artifacts, exact dependency matching, unsupported pickle globals, terminal lifecycle states, point-in-time cutoffs, frozen pipeline inference, class ordering, single/batch parity, bounded requests and checksum repeatability. Integration fixtures delete label and holdout artifacts before predicting to verify isolation.

Phase 1C.5D fixtures exercise CSV, JSON and Parquet normalization, explicit mapping, unknown evidence, conflicts, gaps, diagnostic corporate actions, bounded compatible cross-source comparison and an inert pilot plan. Existing governance tests remain the authority for operational gates.

Phase 5A.1 regressions exercise causal and stale evidence, lots and ticks, planned stops, cash and inventory, working order conflicts, inventory-backed exits and decision fingerprints. The opt-in path must leave existing accounting admission authoritative, including a test where the accountant rejects an otherwise approved proposal under its concentration cap.

Phase 5A.2 regressions cover whole-lot reduction, fixed fees, unsettled cash, held and pending concentration, combined risk, missing or future stop evidence, deterministic fingerprints and logarithmically bounded quotation. The simulator fixture confirms that sized admission reserves the quoted cash, a real simulated partial fill separates held and pending exposure, and cancellation releases the pending reserve. An ordinary buy with an unknown plan blocks a new sized buy while eligible protective exits keep their original path.

Phase 5B.1 regressions reconcile sector and correlated notionals against held and pending shares, preserve the strictest quantity limit, reject invalid and insufficient evidence, and preserve inventory-backed exits. Tests also perturb later classification revisions and returns, reorder equivalent evidence, and verify that the simulator reserves cash for the sized quantity.

Phase 5B.2 covers strategy and product-group limits, fee-aware settled cash floors, reconciled ownership for shared-instrument acquisition lots and partially filled orders, mandatory portfolio caps, and deterministic admission order and fingerprints. Regressions preserve inventory-backed exits with missing allocation evidence and reconcile cash after batch admission.

Phase 5C.1 regressions cover exact threshold boundaries, emergency and period latches, causal session rollover, future and stale evidence, net P&L reconciliation, persistent recovery, reset authorization and deterministic fingerprints. The opt-in simulator fixture separately verifies denial of new buys, explicit cancellation and reservation release, and survival of an inventory-backed stop. The multi-session fixture uses charged sales and carried holdings through the actual accountant.

Phase 5C.2 tests cover mandatory entry routing, concurrent reservation attempts, injected admission, fill, cancellation and journal failures, stale evidence, correlated intent competition, partial recognition, owner replacement, observed halt cancellation and restart of the loss journal. Synthetic crash scenarios reconcile cash, inventory, charges, protection timing and repeat-run fingerprints. Existing loss and allocation regressions cover exact daily, weekly and drawdown boundaries and exhausted strategy and cash budgets.
