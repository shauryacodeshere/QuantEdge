# Phase 5C.2 execution-path audit

The audit traced creation through simulator admission, reservation, bar matching, recognition and terminal transitions before adding the governed replay path. The historical replay engine calls ordinary submission for generic proposals and system intraday square-off. Managed intraday and delivery strategies also submit directly. The coordinated pair path calls internal admission for each exit. The matcher alone changes orders to triggered or filled and consumes venue liquidity and accounting reservations. The managers and simulator use cancel and replace, IOC expiry, DAY expiry and coordinated sibling cancellation. No independent replace-in-place API exists.

| Path | v0.7.0 audit finding | Governed enforcement target |
| --- | --- | --- |
| Ordinary and direct submission | Both can create buys without the opt-in evaluator | Reject direct buys at internal admission. Admit entries only through the bound complete policy |
| Managed strategy entries and replacements | Managers can submit buys or recreate exits outside independent review | Isolate existing managers in legacy replay. Governed callers supply explicit entry stop evidence |
| Standalone strategy and protective sells | Account-level FIFO can consume another strategy's acquisition lots | Require a verified sole instrument owner. Maintain one reserved stop for recognized entries |
| Coordinated stop and target | Separate legs share one account inventory reservation | Keep historical pair replay isolated. Governed protection uses one stop and owner-checked exits |
| Intraday square-off | System submits account-level sells through ordinary submission | Isolate the current intraday scheduler in legacy replay until integrated with governed ownership |
| Pending entries and partial fills | Ordinary matching can retain DAY exposure across changed conditions | Use one eligible IOC opportunity and cancel on invalidated evidence. Protect filled quantity |
| Cancellation, expiry and replacement | Reservation changes happen separately from risk evaluation | Serialize simulator mutations and use the existing ledger release. Treat cancellation faults as fail-closed |
| Competing and concurrent intents | Synchronous opt-in calls lack a shared admission lock | Re-evaluate within one local lock and reserve before releasing it |
| Loss observations and restart | Caller must explicitly observe and cancel buys | Orchestrate causal valuation and loss evaluation in the governed replay. Retain the local loss journal |

A governed result is a separate synthetic replay artifact. Existing warehouse and managed replay results retain their original reproducibility contracts and carry no mandatory risk attestation.

## Implemented boundaries

| Path | Governed simulator behavior |
| --- | --- |
| Direct or ordinary entry | Internal admission requires a same-cutoff decision from the bound complete policy. Delivery IOC entries require an explicit protective stop and a flat, unencumbered instrument |
| Managed strategy and intraday square-off | The current warehouse managers and account-level square-off scheduler are legacy paths. They lack the governed contracts for stop handoff and owner-scoped intraday liquidation |
| Protective stop | Each recognized entry fill creates a GTC stop for exactly its filled shares. That stop can participate only in a subsequent eligible bar |
| Owner exit or replacement | An owner can atomically replace a single untriggered stop with a full-position carried market exit or a tighter stop. Inventory remains reserved. Direct cancellation of a governed sell is denied |
| Coordinated exits | Governed admission supports one reserved protective exit. Historical coordinated stop and target simulation belongs to the legacy profile |
| Pending buy | The first eligible opportunity must retain its loss checkpoint, economic state, fresh evidence and reservation. Execution must fit the approved entry range and its own cash reservation. The simulator cancels invalidated and unfilled quantities and preserves recognized fills |
| Competing intents | One simulator lock covers evaluation through order acceptance and reservation. Batch priority continues to use the configured order, strategy and intent tie-breaks |
| Loss action and persistence | Replay evaluates fills eligible from prior evidence, installs protection, marks accounting equity, journals loss, cancels outstanding buys on halt, then evaluates proposals. Cancellation failure leaves the order and reserve intact and blocks subsequent buys in that simulator |
| Restart | The loss journal recovers the loss state. Governed admission needs an accounting valuation matching its last good checkpoint. Order and inventory recovery remains a separate prerequisite |

Account-level emergency action separates the entry halt and buy cancellations from liquidation. Existing stops remain eligible. An operator seeking liquidation of a verified single-owner position uses an explicit owner-scoped market replacement. Mixed or unknown ownership requires reconciliation and a future owner-selecting ledger and liquidation route. The simulator never assigns FIFO ownership from an exit label.

The governed replay accepts synthetic observation batches, an instrument evidence map and explicit point-in-time sector and return evidence. It binds the input stream, policy, decisions, loss checkpoints and execution report in its own result. The standard warehouse replay retains its existing governance and reproducibility rules. Its artifacts do not attest to Phase 5C.2 enforcement.

## Phase 5D.1A boundary remediation

| Path | Enforcement |
| --- | --- |
| Authoritative warehouse replay | Signal-only requests retain the existing dataset, licensing, calendar, source and reference gates. Execution or accounting requests, initial holdings and custom order proposers are rejected before order execution or result persistence. |
| Warehouse persistence and inspection | Saving an authoritative execution artifact is blocked. Existing artifacts retain their original research-mode provenance and lack any inferred risk attestation. CLI inspection shows the current execution scope separately. |
| Experiment and walk-forward runners | Reject authoritative execution before opening trial or fold execution. A historical execution result cannot be reused as an authoritative experiment. |
| Legacy exploratory execution | Explicit `legacy_exploratory` reports cover ordinary, managed and coordinated legacy simulation. Existing warehouse licensing restrictions still apply. |
| Partial-risk execution | `partial_risk` identifies a simulator using opt-in checks or an attached loss monitor. An attachment makes the loss gate mandatory for every buy, including raw submission, pre-trade batches and existing DAY orders. The profile covers the configured subset of risk controls. |
| Fully governed execution | `fully_governed` identifies the bound local synthetic profile from Phase 5C.2. Warehouse persistence accepts legacy execution artifacts only. |
| Pending monitored buy | Before matching, a known halt or unavailable, stale or inconsistent checkpoint blocks the buy. The simulator attempts lifecycle cancellation at the observation cutoff. A failure restores the order and reserve, exposes the fault in the execution report and blocks further buys on that simulator. Eligible inventory-backed sells continue through their normal checks. |
| Protection claimed by risk-aware admission | A claim must cover the held quantity and match a current, eligible stop-market sell, its trigger and acceptance time, the accounting quote and the actual inventory reservation for its order or coordination group. Missing, forged, broken or unsupported protection blocks new buys. Pure risk evaluation still accepts hypothetical evidence. |

Phase 5D.1A remediated F1 and F5 at these boundaries. At that checkpoint, F2, F3, F4, F6, F7, F8 and F9 remained open. Governed warehouse execution remains a release blocker for authoritative execution. Shared-instrument ownership, broker and distributed execution, durable order and position recovery, and finer intrabar evidence retain their prior limitations.

## Phase 5D.1B co-batched matching

| Path | Enforcement |
| --- | --- |
| Co-batched governed buys | The first fill used to change the account and invalidate the next buy through both the loss-checkpoint comparison and exact account-state equality. Matching now advances its expected book only through simulator-controlled fills and lifecycle changes. A different opening book, unexpected mutation, mismatched per-order reserve or changed durable checkpoint fails closed. |
| Revalidation before each buy match | Rebuild sizing, instrument, sector, correlation and allocation evidence from recognized holdings, eligible stops and working remainders. Exclude the candidate from pending exposure and add its own reserve back once in the evaluation view. Keep that reserve in the real ledger and enforce it again at settlement. Cancel or reduce when the new result calls for it. |
| Equal-time opportunity | Order by modeled fill timestamp within the exchange date, then risk-reducing exits, then simulator admission sequence. Same-cutoff batch admission uses configured strategy priority, strategy ID and intent ID. The final instrument tie-break applies when there is no matching opportunity. These are deterministic simulator conventions for unresolved market sequencing. |
| Fill recognition and halt | Risk evaluates the updated book using marks already available before matching and the current durable loss state. A valid projected breach latches without using the provisional mark as a session-close anchor. A halt between siblings blocks remaining buys and preserves recognized fills. Revaluation from newly observed candles follows matching. |
| Legacy and monitor-only boundaries | Phase 5D.1A authoritative and monitored admission protections remain in effect. The co-batch revalidation path applies to governed synthetic delivery IOC orders. |

F2 is remediated for the governed simulator subset. F3, F4, F6, F7, F8 and F9 remain open. The repeated crash scenario is targeted F2 evidence. Full benchmark remediation under F7 remains outstanding.

## Phase 5D.1C protection failure and recovery

| Path | Enforcement |
| --- | --- |
| Internal fill failure | Roll back the fill transaction, order transition, ledger entries, fees and consumed bar liquidity. Keep the previous reservation consistent. |
| Committed fill and failed stop | Keep the fill and accounting consequences. Roll back internal stop-installation mutations only. Preserve a genuine rejected stop and the rejection reason. Block further buys, journal the emergency halt and cancel BUY remainders through their existing lifecycle. A failed cancellation retains its order and reserve, is reported, and will require explicit retry. |
| Lifecycle evidence | Use instrument status known at the modeled fill time. Use recognition-time status when accepting the new stop. A suspension or delisting learned between those times can block the stop while the fill remains committed. Later suspended bars cannot match orders or update that instrument's governed marks. |
| Existing protection and replacements | Preserve working stops and their reservations. The failed-exposure record distinguishes backed stop quantities from uncovered shares. Atomic stop replacement restores the existing order and inventory reserve on failure. |
| Local recovery | Observe a later verified, tradable candle with at least one lot of simulated liquidity before trying one owner-scoped market SELL for uncovered, unreserved whole lots. Matching starts on a subsequent eligible full bar and consumes the usual liquidity and reservations. Partial fills keep the same order and unmatched quantity. A recovery transaction fault blocks that order from further matching. |
| Unresolved exposure | Keep and report the position if recovery remains pending, unavailable or failed. A restored stop or completed exit never resets the emergency halt. A failed journal transition leaves the local entry latch set and reports whether a durable halt receipt was obtained. Order and inventory recovery across process restarts remain outside this simulator. |

F3 is remediated for the governed local delivery simulator. F4, F6, F7, F8 and F9 remain open. F1 and F5 boundary restrictions and F2 co-batched revalidation remain in force.

## Phase 5D.1D strategy ownership and benchmark evidence

| Path | Enforcement |
| --- | --- |
| Governed acquisition | A new delivery IOC requires a flat instrument with all prior working orders and reservations resolved. An accepted same-batch BUY reserves the instrument for its strategy. Partial fills retain the same owner as the unfilled reservation. This flat-entry rule also blocks same-owner scale-ins. |
| Governed exit and matching | Reconcile surviving acquisition lots to recognized BUY order identities and product type. Every working exit must match the verified owner and its inventory reservation. Missing, conflicting or unreserved evidence prevents admission or matching. Backed same-owner stops and F3 recovery use the same checks. |
| Ownership release | A different strategy can enter once holdings, open orders and reserves are resolved. A halted or otherwise inadmissible account still rejects entry under its underlying risk rules. |
| Legacy and partial-risk execution | The historical position ledger continues to track FIFO lot consumption and weighted-average realized P&L. The exploratory and opt-in profiles do not attest to single-owner execution. |
| Benchmark evidence | The named sparse, intermediate, delayed and failure-recovery scenarios bind tested fixtures to their replay fingerprints. Reports distinguish earliest causal eligibility, first observed opportunity and actual fill. [Benchmark results](GOVERNED_EXECUTION_BENCHMARK.md) |

The F4 ownership restriction contains the defect within governed local delivery execution. Phase 5D.2B retains full owner-selective accounting. The named benchmark corrects the F7 evidence discrepancy. F6, F8 and F9 remain open. Authoritative warehouse execution, governed intraday, real-data, paper and live execution restrictions retain their existing scope.

## v0.8.0 independent audit and release boundary

Phase 5D.1E returned **CONDITIONAL GO** for local synthetic risk and governed delivery research. The independent audit reported 453 passing offline tests, 142 focused unit tests, 30 focused integration tests and successful reproduction of all four named benchmark scenarios. It found zero Critical or High release blockers within the scoped governed simulator.

| Finding | Independent disposition |
| --- | --- |
| F1 | Fixed. Authoritative execution is blocked at replay, persistence and result reuse boundaries. |
| F2 | Fixed. Simultaneous BUYs revalidate against their reconciled reservations and updated accounting. |
| F3 | Fixed. Committed fills survive failed protection, with a persistent halt and inventory-backed recovery where eligible. |
| F4 | Safely contained. Governed delivery verifies one owner per instrument. Owner-selective lot accounting remains Phase 5D.2B. |
| F5 | Safely contained. An attached loss monitor blocks BUY admission and pending BUY matching on a known halt. |
| F6 | Open. Delayed closing observations and session handling. |
| F7 | Fixed. Named benchmark inputs distinguish modeled eligibility, observed opportunity and actual fill. |
| F8 | Open. Persistent recovery and integration limitations. The halt journal persists loss state. Order and position recovery, governed warehouse and intraday integration, and broker reconciliation remain open. |
| F9 | Open. Protection activation latency and intrabar uncertainty. |

**Non-IOC reservation surplus** is a separate deferred limitation. Cash can remain tied up in working non-IOC reservations pending lifecycle release. This limitation has its own disposition outside F6, F8 and F9.

### Partial-risk execution

`PARTIAL_RISK` identifies opt-in checks or an attached loss monitor outside the complete governed policy. Raw entries can still reach ordinary admission subject to the applicable simulator and monitor checks. DAY entries can fill on a gap up without the governed per-share entry cap, subject to the existing cash and fill rules. Loss valuation cadence and closing observations depend on the caller. An attached monitor enforces the recorded halt, and conservative handling of missing or stale evidence still applies.

Only the bound governed synthetic simulator emits `FULLY_GOVERNED`. The execution profile is bound to the report fingerprint. Warehouse persistence rejects partial-risk and fully governed execution profiles. Authoritative signal-only replay retains its eligibility checks, and authoritative execution remains blocked. Research mode is the release scope. Real ingestion, archival, paper trading and live execution remain gated.

## Phase 5D.2A dispositions

| Finding | Disposition |
| --- | --- |
| F6 | Fixed in the opt-in local governed path. Closing evidence has a distinct economic time, observed availability and processing cutoff. Staggered closes are journaled within grace. Missing, conflicting or expired evidence blocks new exposure. Completed closes are immutable and cannot retroactively authorize fills. Historical profiles retain their original semantics. |
| F8 | Open. Pending close evidence and halt state survive a loss-journal restart. Durable order, inventory and broker state recovery and wider execution integration remain separate. |
| F9 | Partially addressed. Actual processing and stop activation are enforced and measured separately from the first observed eligible full bar and modeled liquidation. Minute-bar sequencing and unobserved intrabar risk remain unresolved. |

The Phase 5D.2A benchmark preserves the v0.8.0 fixtures and reports six new deterministic scenarios. Owner-selective lots, governed intraday and warehouse execution, and broker integration retain their existing scope. Authoritative execution, real ingestion and archival, paper trading and live execution remain gated. [Phase 5D.2A benchmark](GOVERNED_EXECUTION_BENCHMARK_5D2A.md)

## Phase 5D.2B dispositions

| Finding | Disposition |
| --- | --- |
| F4 | Fixed within opt-in local causal governed delivery. Orders, lots, reservations, fills and charges bind to the owner. Legacy exploratory and single-owner accounting retain their original basis and digests. |
| F8 | Open. Emergency halts persist in the loss journal. Durable order, owner inventory and broker reconciliation and integration remain separate. |
| F9 | Partially addressed by Phase 5D.2A. Owner-specific stops preserve recognition, activation and full-bar eligibility rules. Minute-bar ordering remains uncertain. |

Multi-strategy holdings can coexist in one instrument. The same owner must be flat with its prior BUY resolved before opening another position in that instrument. Independent stops cannot consume the peer's reservation. Governed SELL cancellation requires atomic owner replacement. Emergency recovery is tied to the failed entry's owner. A portfolio halt blocks new risk and can cancel pending BUYs. Whole-account automatic liquidation across owners remains gated pending coordination and reconciliation. [Phase 5D.2B benchmark](GOVERNED_EXECUTION_BENCHMARK_5D2B.md)

## Phase 5D.2C dispositions

| Path | Local synthetic enforcement |
| --- | --- |
| Intraday BUY | Explicit product and approved intraday strategy allocation. IOC, full pretrade and remaining-reservation checks, exclusive calendar-relative cutoff at decision and recognition. |
| Intraday protection | Owner-backed DAY stop with modeled activation latency and full-bar eligibility. A strategy cannot scale into existing inventory in the same instrument. |
| Session square-off | Cancel increasing intraday orders, then schedule owner-specific DAY market exits. Reuse existing marketable exit reservations. Restore the prior stop and reservations on a failed local handoff. |
| Scoped emergency | Journal explicit operator authority and scope. Keep the portfolio halt latched, cancel pending entries, preserve unaffected SELLs and submit owner-specific market exits for unreserved remainder. Delivery exits can remain GTC. |
| Session failure | Incomplete, delayed, absent or illiquid bars may leave residual intraday inventory. At close record the unresolved quantity and block new exposure. Encountering a subsequent session stops replay before intraday carry or settlement. |
| External execution | Authoritative warehouse execution, real ingestion and archival, paper and live execution remain gated. |

F4 and F6 retain their scoped fixes. F8 remains open for durable order and position recovery, warehouse integration and broker reconciliation. F9 remains partial because minute bars leave protection gaps and intrabar uncertainty. The new scope preserves F1–F7 protections and the separately deferred non-IOC reservation-surplus issue. [Phase 5D.2C benchmark](GOVERNED_EXECUTION_BENCHMARK_5D2C.md)

## Phase 5D.2D warehouse dispositions

| Path | Enforcement and resulting scope |
| --- | --- |
| Signal-only warehouse | Existing dataset, licensing, reference and causal-context checks. Reports retain the signal-only scope. |
| Legacy exploratory warehouse | Existing ordinary, managed, paired-exit and legacy square-off routes retain legacy execution evidence. The store rejects a governed profile in this format. |
| Partial-risk local simulation | Existing opt-in checks and attached loss-monitor restrictions remain in force. This profile cannot certify warehouse execution. |
| Governed synthetic warehouse BUY | Explicit Python runner, verified synthetic seal, observed RAW M1 market evidence, independent admission and pre-match revalidation. Custom intent adapters must match the current strategy signal and its owner, product, side, instrument and cutoff. Direct BUY submission stays closed. |
| Governed synthetic warehouse SELL | Owner-checked stop replacement, existing governed protection, intraday square-off and explicit operator-authorized emergency coordination. Unresolved exposure retains inventory and its failure status. |
| Experiments and walk-forward | Existing synthetic legacy research remains available within its scope. Requests using governed accounting or execution configuration fail before execution through these legacy runners. |
| Authoritative execution | F1 remains enforced. The authoritative execution request fails before order admission or result persistence. |

F1–F7 retain their scoped remediations. F8 remains open for durable orders and inventory, broker acknowledgments and reconciliation, and remaining research-runner and production integration. F9 remains partial because minute bars leave protection latency and intrabar ordering unresolved.

## Phase 5D.4 audit remediation

| Finding | Verified boundary |
| --- | --- |
| M1 | Physical checksums and manifest identity remain mandatory. Independent equivalent seals reproduce logical dataset, replay, execution, accounting and research result fingerprints. |
| M2 | Governed valuation, risk marks, return histories and coverage use the bound grace and maximum valuation age. Delayed final candles remain valuation-only after the regular close. |
| M3 | Legacy and governed strategy callbacks use a decision-scoped projection. Observed announcements can reveal future effective dates. Unobserved lifecycle fields, later specifications and provider aliases are gated. |
| L1 | Governed warehouse `execution_delay_seconds == 0` remains enforced. Actual availability and full-bar eligibility still control execution. |
| L2 | The synthetic per-instrument-day DP fee remains attributed to the first qualifying seller. A different sale order can shift strategy-level net P&L while aggregate charges and accounting reconcile. |

F1–F9 retain their original meanings and prior scoped safeguards. F8 remains open for durable execution recovery and broker reconciliation. F9 remains partial for protection latency and minute-bar sequencing. [Phase 5D.4 benchmark](GOVERNED_WAREHOUSE_BENCHMARK_5D4.md)

## Phase 5D.5 targeted verification

| Finding | Current evidence |
| --- | --- |
| M1 | Eight pairs of independently sealed warehouses reproduced their logical dataset, replay, execution, accounting and semantic result fingerprints within the current source identity. Physical receipts remained distinct. An attached quality report reproduced logical quality across layouts and remained bound to its exact physical seal. A report from the other seal was rejected. |
| M2 | Closing observations at zero, one and exactly five seconds preserved eligible coverage and closing valuation under the five-second policy. Six seconds exceeded grace, and four seconds exceeded a three-second valuation-age cap. Staggered marks preserved their individual availability and finalized at the processing cutoff. Delayed closing observations supplied no post-close fills. |
| M3 | Legacy and governed strategy callbacks withheld unannounced delisting metadata. Known delisting dates became visible at announcement and changed status on the effective date. Future suspension and resumption data left earlier decisions unchanged and became visible at their observed cutoffs. |

F8 remains open. The loss journal can restore a halt and pending close evidence. Durable reconstruction of working orders, reservations, owner inventory and in-flight fills, broker acknowledgments and reconciliation, and governed integration with managed strategies, experiments and walk-forward runners remain outside this checkpoint.

F9 remains partial. The simulator records protection activation and the first eligible full-bar opportunity. Minute OHLC leaves the order of high, low, fill and stop touch unresolved within a candle. A modeled opportunity provides no guarantee of liquidity or an exit fill. Gaps and delays can leave held shares exposed before protection can match.

L1 retains the zero extra warehouse entry-clock delay constraint. L2 retains first-qualifying-seller attribution of the synthetic instrument-day DP fee. Non-IOC reservation surplus remains separately deferred. The scoped checkpoint is synthetic research only. Authoritative execution, real ingestion and archival, paper trading and live execution remain gated.

## Phase 5D.6A durable local journal

| Path | Disposition |
| --- | --- |
| Opt-in synthetic execution journal | Rebuilds governed orders, reservations, fills, charges, owner inventory and committed halts from verified local receipts. Recovery is independent of the disposable loss database. |
| Repeated notification and local command retry | Exact matches reuse the durable receipt. Changed or contradictory evidence invalidates the session handle. A notification cannot create an economic fill. |
| Uncertain submission | Records the unresolved identity, latches an emergency halt and invokes the existing entry cleanup. Broker dispatch, resend and automatic resolution are absent. |
| Historical replay and warehouse routes | Existing artifact schemas and gates remain in force. Warehouse and research runners have no journal integration in this phase. |

F8 advances for the opt-in local synthetic path. Broker-side identifiers, acknowledgment reconciliation, external fill import, durable integration into other runners and operator recovery procedures remain open. F9 protection activation and intrabar limitations retain their existing scope.

## Phase 5D.6B synthetic broker reconciliation

| Path | Disposition |
| --- | --- |
| Broker-bound new exposure | Requires a complete verified same-cutoff report before the existing independent pretrade checks. A submission marker is idempotent and carries no dispatch authority. Incomplete or stale evidence and unresolved timing differences keep the gate closed. |
| Recovery of missed fills | Replays retained synthetic observations through matching and accounting in one local transaction. An exact full-account reconciliation is required to commit. Unexpected trades or positions are never imported or liquidated. |
| Protection and halt | Existing backed stops can continue through eligible observations. Reconciliation cannot reset an emergency halt. Ordinary observations in broker-bound journals suppress BUY matching. |
| Actual broker, paper and live | No adapter, external fill import, broker cancellation, resend or account repair path is enabled. F8 remains open for those boundaries and broader runner integration. |

F9 activation, bar ordering and liquidity limitations remain unchanged.

## Phase 5D.6C governed warehouse recovery

Opt-in synthetic governed warehouse recovery restores the committed decision prefix under a single process lease. Cash, inventory, fees, working reservations, protective orders and loss halts are rebuilt through the existing financial path. A resumed run requires a complete matching synthetic broker snapshot before processing any uncommitted decision or cleanup. A discrepancy suspends continuation and leaves the prior state intact. Initial entry, ongoing independent risk revalidation and inventory-backed protective semantics retain their existing constraints.

F8 advances for sealed synthetic warehouse execution with built-in intent routing. Broker connectivity and repair, shared research-runner adoption, and long-journal checkpointing remain open. F9 intrabar and protection latency limitations remain unchanged. Paper and live execution remain gated.

## Phase 5D.6D verified checkpoint recovery

| Path | Enforcement |
| --- | --- |
| Local governed journal | The checkpoint restores recognized exposure, orders, actual reservations, charges, unsettled cash, protection and the latched loss state. The original chain is validated and committed suffix receipts are reproduced. |
| Checkpointed broker-bound local recovery | A new verified report gates admission. Missed fills require a fresh report and use the existing idempotent recovery path. Explicit full-history recovery retains this gate. Exact duplicates can reuse receipts and do not authorize new exposure. |
| Checkpointed governed warehouse | The process lease, full causal strategy and feature reconstruction and matching broker snapshot remain required. A conflicting checkpoint stops continuation. |
| Invalid checkpoint or interrupted creation | The default recovery fails closed for incompatible or inconsistent evidence. The transaction preserves prior committed events. Explicit full-history recovery verifies the original chain and recomputes every receipt. |

F8 remains open for actual broker integration, venue correction semantics, operator workflows and adoption across other research runners. F9 protection latency and intrabar uncertainty remain open. Authoritative execution, real ingestion and archival, paper trading and live execution remain gated.

## Phase 5D.8 recovery audit remediation

| Finding | Disposition |
| --- | --- |
| M1 | A halt and scoped liquidation at the same cutoff have distinct identities. Canonical scope ordering and legacy receipt lookup preserve idempotency. |
| M2 | Sequence, observation time and as-of time remain monotonic after recovery. Source as-of time controls freshness and a cached snapshot cannot renew the resume gate. |
| M3 | Inconsistent status and fill counts are unresolved. Unknown fills cannot authorize a trial. Exact simulator-generated protection can recover with a linked entry and full post-trial reconciliation. |
| LM1 | Fast recovery validates historical receipt deltas and regenerates fee accruals. Full replay can verify every saved checkpoint. Same-day delivery DP charges reconcile across uninterrupted and recovered runs. |
| L1 | WAL, full synchronization, single-link files, inode checks and transaction or lease ownership checks apply. Storage remains local and relies on trusted filesystem custody. |
| L3 | The defining module is now bound. External imports and runtime closure values remain an explicit provenance limitation. |
| L4 | Completed warehouse journals reject resume snapshots. |

F8 remains open for real broker integration and broader runner adoption. F9 remains open for protection latency and intrabar uncertainty. Authoritative execution, real ingestion and archival, paper trading and live execution retain their existing restrictions.

## Phase 6A.4 and v0.11.0 synthetic monitoring checkpoint

The independent audit returned GO for synthetic Phase 6A.1–6A.3B with 719 offline tests and 39 focused tests passing and zero Critical, High or Medium findings. The Low hardlink finding was addressed during release preparation.

| Boundary | Release disposition |
| --- | --- |
| Pending and new BUYs | Operational readiness and independent risk checks apply in the opt-in durable synthetic warehouse. A contradictory heartbeat requires a newer verified pulse before it can support readiness again. |
| Protective exits | Existing inventory and authorization checks apply. Alert acknowledgment and delivery carry no authority over orders or loss halts. |
| Alert custody | The alert database and its SQLite sidecars require single-link regular files. A rejected secondary write leaves the primary journal and execution enforcement independent. |
| Projection recovery | Ordered replay preserves the contiguous cursor. An unverifiable legacy cursor requires a fresh alert store and verified compatible journal replay. |
| External operation | Real broker connectivity, external notifications, authoritative execution, paper trading and live trading remain disabled. Real ingestion and archival remain gated. |
