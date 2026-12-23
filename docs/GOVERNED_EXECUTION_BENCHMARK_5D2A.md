# Governed synthetic execution benchmark 5D.2A.1

Run `uv run --offline --no-sync python -m scripts.benchmark_phase5d2a` from the checkout. The command repeats each scenario twice, reconciles accounting and checks that each pair reproduces the full scenario evidence and its replay, execution and accounting fingerprints. The separately versioned scenarios use five seconds of closing grace and the existing strict full-bar rule. [Historical v0.8.0 evidence](GOVERNED_EXECUTION_BENCHMARK.md)

All dates below are March 3–4, 2025, in UTC. The primary BUY models five shares at ₹100 at 04:15:00 on March 3. Its IOC remainder cancels. The peer buys ten shares at ₹100. The primary stop sells five shares at ₹40 on March 4 at 03:45:00, and the fill is recognized at 03:46:00. The peer stop remains working for ten shares. Both BUY approvals use independent risk budgets. A final next-session BUY proposal for five shares with a ₹45 stop tests admission and the end-of-replay cancellation path.

| Scenario | Batches | Final mark available and processed, Mar 3 | Entry recognized, stop submitted and earliest eligible | First observed eligible bar open / availability | Terminal loss state and proposed BUY |
| --- | ---: | --- | --- | --- | --- |
| On-time close | 5 | 10:00:00 | 04:16:00 | 04:16:00 / 04:17:00 | Drawdown review, approved then cancelled at replay end |
| Delayed close | 5 | 10:00:01 | 04:16:00 | 04:16:00 / 04:17:00 | Drawdown review, approved then cancelled at replay end |
| Expired close | 5 | 10:00:06, outside grace | 04:16:00 | 04:16:00 / 04:17:00 | Missing close followed by session-gap halt, rejected |
| Dense, zero processing delay | 254 | 10:00:00 | 04:16:00 | 04:16:00 / 04:17:00 | Drawdown review, approved then cancelled at replay end |
| Dense, +1 s processing delay | 254 | 10:00:00 | 04:16:01 | 04:17:00 / 04:18:00 | Drawdown review, approved then cancelled at replay end |
| Sparse protection | 4 | 10:00:00 | 04:16:00 | 09:59:00 / 10:00:00 | Drawdown review, approved then cancelled at replay end |

The closing candle's economic timestamp is 10:00:00 in all scenarios. In the valid delayed case the journal finalizes at 10:00:01 and carries that economic close into the next session. With six seconds of lag it keeps the prior baseline unresolved. The overnight SELL still executes in the expired case. In the dense positive case the BUY observation is available at 04:16:00 and is processed a second later. The opportunity bar is processed at its availability time. The bar starting at 04:16:00 was already underway when the stop was submitted, so the first full bar starts at 04:17:00.

| Scenario | Entry to earliest eligibility | Entry to first observed eligible bar | Confirmed / possible uncovered adverse excursion per share |
| --- | ---: | ---: | ---: |
| On-time, delayed, expired and dense zero | 60 s | 60 s | ₹0 / ₹9 |
| Dense positive | 61 s | 120 s | ₹1 / ₹9 |
| Sparse | 60 s | 20,640 s | ₹0 / ₹9 |

The observed uncovered interval ends at the first eligible full bar. Sparse gaps leave the intervening price path unknown. Modeled liquidation happens 23 h 30 min after entry in every scenario. The possible ₹9 excursion comes from the entry-candle low, whose sequence relative to entry remains ambiguous. An eligible opportunity can pass without a trigger or a fill.

All scenarios reconcile ₹8,679.63 cash plus ₹1,200.00 in remaining holdings to ₹9,879.63 equity. Available cash is ₹8,497.41 and ₹182.22 is unsettled. The terminal cash reserve is zero. The remaining ten shares back the peer stop. Net realized P&L is −₹318.98, net unrealized P&L is ₹198.61, and total charges are ₹20.37.

Whole-process peak RSS was 124.8 MiB across all twelve runs. Runtime includes fixture and journal setup, replay and accounting verification.

| Scenario | Runtime in ms, two runs | Replay SHA-256 |
| --- | --- | --- |
| On-time close | 27.51 / 19.59 | `c4e3e9ca5743e5814f6e47dd0d31314b10feb10e4ce02da4a38f2502ae270505` |
| Delayed close | 20.09 / 18.94 | `e522a36c865a1ca75bb252240123c1afe6fddffe058e9ca313d075ade7c9efdf` |
| Expired close | 16.34 / 16.37 | `5445e887aaddf5f554d73dbf4356de854ec9f9ff16ec69af64324de1b741e60d` |
| Dense zero | 308.51 / 300.49 | `d7e3302783d14d9b5f5ae957d030fb71cd38562b950c44613ea2ecc52244ecd5` |
| Dense positive | 293.66 / 292.89 | `544b19d171400b9e5c4fb5c27f3a16485102c3616964de86239d82dfd60a7218` |
| Sparse | 31.89 / 16.41 | `5bdb958f4915d4264ad0f1bdc77779a485a40f2a7918117c491b1f90e76ce8b5` |

| Scenario | Execution SHA-256 | Accounting SHA-256 |
| --- | --- | --- |
| On-time, delayed and dense zero | `8cdc51016c373f0ac0dce1fbebaca3c8778ec05e2c86e040fdb41b37dbaf6061` | `2f9b87c324f2a4a93b3da4f0759b9b0d5f157e19b361796666b8d1bc555b70e7` |
| Expired close | `6255301c28204ccc837714447496edbbacfa962027cd5652a017c39c2ec0df1b` | `cab2962ac5b9f5f01ac64e6c462b9240f9dc40537e2b43c318c5a71e3244aab1` |
| Dense positive | `08d596aaa2ec140b407f98f9e56c9d42cd32a9adc4ab773b99b56487a6db9f8f` | `33dedd253cad64ef014efbf92a4556e377b8c3a1cb3c7b09efd5b02aceb88ebf` |
| Sparse | `ad505e7f4f383c5b72a09cefff6e63dd13f6c72b062342e71f0fe9be93988045` | `2f9b87c324f2a4a93b3da4f0759b9b0d5f157e19b361796666b8d1bc555b70e7` |
