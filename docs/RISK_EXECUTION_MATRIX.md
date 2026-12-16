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
