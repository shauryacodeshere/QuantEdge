# Governed synthetic execution benchmark 5D.2B.1

Run `uv run --offline --no-sync python -m scripts.benchmark_phase5d2b` from the checkout. The command runs each scenario twice and compares all evidence, including decisions, fill and order identities, owner-level accounting, and replay, execution and accounting fingerprints. Historical benchmarks remain available. [v0.8.0](GOVERNED_EXECUTION_BENCHMARK.md) · [Phase 5D.2A](GOVERNED_EXECUTION_BENCHMARK_5D2A.md)

Both cases start with ₹10,000 cash, five-share lots and the synthetic fee schedule. Strategy A buys five shares at ₹100 with a ₹95 stop. Strategy B buys ten shares in the same instrument at ₹120 with a ₹115 stop. The simulator denies an unbacked SELL attributed to a third strategy.

| Point | Partial then full exit | Protection failure and recovery |
| --- | --- | --- |
| After both entries | A owns five shares with ₹500 basis and five reserved shares. B owns ten with ₹1,200 basis and ten reserved shares. Planned risk at the ₹120 mark is ₹125 for A and ₹50 for B. | A's five-share stop remains backed. B's stop installation fails and the ten-share fill remains in the book. Planned risk for B is unavailable. The portfolio emergency halt blocks new exposure. |
| Following candle | B's ₹115 stop fills five shares. B retains five shares with ₹600 basis and five shares reserved under its triggered stop. Gross realized loss is ₹25. Pending liquidation leaves B's new-entry stop evidence unavailable. A's lot and reservation remain intact. | A later eligible observation permits an inventory-backed recovery order for B's ten shares. A retains its own reservation. |
| Terminal | B's remaining stop quantity fills at ₹119 and releases the reservation. B is flat with ₹30 gross realized loss. A retains its five-share lot and stop. | B's recovery fills ten at ₹119 and releases the reservation. B is flat with ₹10 gross realized loss. A retains five shares and its stop. The emergency halt stays latched. |

| Terminal accounting in INR | Partial then full exit | Protection failure and recovery |
| --- | ---: | ---: |
| A's quantity / reserved shares | 5 / 5 | 5 / 5 |
| A's remaining basis / acquisition fees | ₹500.00 / ₹1.20 | ₹500.00 / ₹1.20 |
| A's net realized / unrealized P&L | ₹0.00 / ₹93.80 | ₹0.00 / ₹93.80 |
| B's quantity / reserved shares | 0 / 0 | 0 / 0 |
| B's remaining basis / acquisition fees | ₹0.00 / ₹0.00 | ₹0.00 / ₹0.00 |
| B's net realized / unrealized P&L | −₹51.63 / ₹0.00 | −₹30.64 / ₹0.00 |
| A / B charges | ₹1.20 / ₹21.63 | ₹1.20 / ₹20.64 |
| Total cash / held market value | ₹9,447.17 / ₹595.00 | ₹9,468.16 / ₹595.00 |
| Unsettled proceeds / available cash | ₹1,149.84 / ₹8,297.33 | ₹1,170.83 / ₹8,297.33 |
| Terminal equity | **₹10,042.17** | **₹10,063.16** |
| Peak sampled exposure / conservative aggregate risk | ₹1,803.00 / ₹375.00 | ₹1,803.00 / ₹178.00 |

Terminal cash reserves are zero. Both cases end at a ₹119 mark with ₹120 planned risk for A and zero remaining risk for B. Aggregate admission uses the lowest verified stop for the shared instrument as a conservative bound. Owner allocation uses actual verified stop levels. The benchmark reports unavailable stop risk separately. Charges follow the original fill-level schedule, including instrument-level charges, with each charge assigned once to the originating owner.

| Scenario | Runtime, two runs | Replay SHA-256 | Execution SHA-256 | Accounting SHA-256 |
| --- | --- | --- | --- | --- |
| Partial then full exit | 23.83 / 15.01 ms | `31897960c37f4dc9179c72834a444041568d073f585dfb5badb0e5c47bae885b` | `4e4d7b94b42d6e53b8300ec69f08c3f95c8612e7bf45fef0c9d2f91c2116fe3c` | `4993b473f24936922e47a88d2c1d0d8fae9993c32931c6c3d4c686ca5d146c6d` |
| Protection failure | 16.28 / 15.78 ms | `24547a96802dbd52bd9976e90e1ce9eda2e1dc25902b7c5fc6475171f45ad4cb` | `e5e6da638b467ac98b3e8bf949ee71d3bade11e7d3936f0688717e8d46e4463c` | `fb895ff04124ae404efa0d9feb67bbb0358f1e49de3662cc2047e907bbf48890` |

Whole-process peak RSS was 133.6 MiB. The command retains observed lot, order, fill and owner P&L evidence for each checkpoint.
