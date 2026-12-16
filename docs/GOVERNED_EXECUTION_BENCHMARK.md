# Governed synthetic execution benchmark

Run all four named scenarios twice from the repository root.

```sh
uv run --offline --no-sync python -m scripts.benchmark_phase5d1d
```

The command prints both runs' replay, execution and accounting fingerprints, policy and observation fingerprints, per-entry timelines, accounting, order outcomes, runtime and whole-process peak RSS. Benchmark journals are temporary. Regression tests exercise the same fixtures and bind the documented replay fingerprints to the expected timing.

## Scenarios and timing

| Scenario | Batches / candles | Entry recognition | Stop attempt / earliest stop eligibility | First observed liquid opportunity, bar open / availability | Actual exit, modeled fill / recognition |
| --- | ---: | --- | --- | --- | --- |
| A · `sparse` | 4 / 8 | Mar 3 04:16 | 04:16 / 04:16 | Mar 3 09:59 / 10:00, stop eligible | Mar 4 03:45 / 03:46, stop |
| B · `intermediate_zero_delay` | 254 / 508 | Mar 3 04:16 | 04:16 / 04:16 | Mar 3 04:16 / 04:17, stop eligible | Mar 4 03:45 / 03:46, stop |
| C · `intermediate_60s_delay` | 254 / 508 | Mar 3 04:17 | 04:17 / 04:17 | Mar 3 04:17 / 04:19, stop eligible | Mar 4 03:45 / 03:46, stop |
| D · `protection_failure_recovery` | 6 / 6 | Mar 3 04:16 | 04:16 / stop installation failed | Mar 3 04:18 / 04:19, recovery eligible on this bar | Mar 3 04:18 / 04:19, market recovery |

All times are UTC in 2025. Each first entry models a fill at 04:15 on March 3. In A–C, the peer also enters at 04:15 and follows the same stop timing. Its stop remains working at the end. D submits its recovery sell at 04:17, the order's earliest causal eligibility time. The ensuing zero-volume bar cannot match it. The next bar supplies the first modeled opportunity and the actual exit.

A supplies the entry observation, entry-fill candle, closing candle and next opening candle for two instruments. B adds 250 intermediate minute batches with availability at candle close. C uses B's market candles, makes the entry-fill and intermediate candles available 60 seconds after close, and permits a 120-second market evidence age for the delayed entry. The original decision observation, closing candle and next opening observation retain their availability times. D injects a failure after creating the stop reservation and verifies its rollback. All runs start with ₹10,000 and use the synthetic fee schedule, five-share lots and 10% candle volume participation.

| Scenario | Modeled entry to eligibility or liquidation | Modeled entry to first observed eligible bar open | Modeled entry to that bar's observed availability | Confirmed / possible adverse excursion per share |
| --- | ---: | ---: | ---: | ---: |
| A | 60 s | 20,640 s | 20,700 s | ₹0 / ₹9 |
| B | 60 s | 60 s | 120 s | ₹0 / ₹9 |
| C | 120 s | 120 s | 240 s | ₹1 / ₹9 |
| D | 180 s, liquidated without a stop | 180 s, recovery bar | 240 s | ₹7 / ₹9 |

The opportunity columns require a completed fixture candle with sufficient volume for one lot. An eligible stop still needs a trigger and adequate liquidity to fill. Sparse observations leave the intervening market path unknown. The excursion figures are the protection diagnostic's maxima over observed, uncovered intervals. An untimestamped entry-candle low can contribute to possible excursion. The overnight gap at ₹40 is reflected in the actual execution and accounting. D's failure-to-recovery-recognition interval is also 180 seconds.

## Order and accounting reconciliation

| Scenario | Entry and exit outcomes | Net realized | Net unrealized | Charges | Terminal equity | Peak sampled exposure / planned risk | Loss state |
| --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| A, B, C | Approved 15, reduced peer 20 to 10, rejected one unconfigured intent. First BUY filled 5 and cancelled 10 IOC shares. Peer BUY filled 10. Two stops accepted. First stop sold 5 at ₹40 and peer stop stayed working for 10. | −₹318.98 | ₹198.61 | ₹20.37 | ₹9,879.63 | ₹2,506.25 / ₹250.00 | Normal → drawdown review |
| D | Approved 15. BUY filled 5 and cancelled 10 IOC shares. Stop installation rolled back. One owner-attributed recovery SELL filled 5 at ₹93, leaving zero shares. | −₹54.09 | ₹0.00 | ₹19.09 | ₹9,945.91 | ₹1,503.75 / ₹78.75 | Normal → emergency halt, still active after exit |

A–C reconcile ₹10,000 − ₹300 gross realized + ₹200 gross unrealized − ₹20.37 charges to ₹9,879.63. Terminal cash is ₹8,679.63 plus ₹1,200 in marked holdings. Of the cash, ₹182.22 is unsettled and ₹8,497.41 is available. D reconciles ₹10,000 − ₹35 gross realized − ₹19.09 charges to ₹9,945.91, all in cash. Of that, ₹447.11 is unsettled and ₹9,498.80 is available. All four runs finish with zero reserved BUY cash. Peak planned risk includes the sampled pending-entry budget and can be exceeded by actual losses.

## Repeated measurements

Whole-process peak RSS was **133.2 MiB** across the eight runs, including Python and the benchmark fixtures.

| Scenario | Runtime, both runs | Replay SHA-256, both runs |
| --- | --- | --- |
| A | 19.52 / 12.68 ms | `49bb4431fd0ecd6de418a3ce6e62cb5dba93168770306b39f113d3cebde541f0` |
| B | 251.13 / 248.70 ms | `d8b86f44035c51eaf1663e63a8a7f0dc8ba8bb8f982ebf49766f0d4d83d83291` |
| C | 247.30 / 242.99 ms | `e9c9943d1a8a3fbc3de3d7e02749f8fca84d3075424b4821b19d72f1e4d1c461` |
| D | 11.29 / 11.09 ms | `4d74db7804435afa4862fa6851ff70d6af3bba7f582e64094d86eaec92f8adfc` |

| Scenario | Execution SHA-256 | Accounting SHA-256 |
| --- | --- | --- |
| A | `3503e83dce288118c5b37b1124fb9efa29e528baf6141e8aef2b724cc1b4ec2a` | `cab2962ac5b9f5f01ac64e6c462b9240f9dc40537e2b43c318c5a71e3244aab1` |
| B | `a7c0ad071117f89bd486be87bb6e5b3b1804036caad93b263effccd27032a2e9` | `cab2962ac5b9f5f01ac64e6c462b9240f9dc40537e2b43c318c5a71e3244aab1` |
| C | `2171746c8117cd0fce9d2ee3889bf5edb74206acf22dcea642d1f6851c5fc9e0` | `baaaba14be8a56cd026d01260c3b233a37d85bec5aff5510df292844120567e6` |
| D | `d549f79382db0d25276eb48a91e1f98f52fc709ebfeb75373c65e282fe3faf4e` | `8d0bdd15483282d3af44a485a9dfdb9eef3854d3f6ba73eeec4979c84cf07fa8` |

## Superseded evidence

The earlier stress helper defaulted to zero intermediate batches in tests. The one-minute observation and published 254-batch fingerprints were measured with 250 intermediate batches. The default sparse run reproduced a 344-minute interval to the first observed eligible stop bar even though the stop was causally eligible after one minute. The earlier Phase 5C.2 stress measurements also predate the F2 peer-fill correction. This document supersedes those results for current comparisons and retains historical evidence at its recorded scope. The named scenarios provide synthetic engineering validation. F6, F8 and F9 remain open.
