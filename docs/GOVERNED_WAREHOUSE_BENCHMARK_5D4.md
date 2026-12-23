# Governed warehouse audit remediation benchmark 5D.4.1

Run `uv run --offline --no-sync python -m scripts.benchmark_phase5d4`. Each of eight scenarios builds and verifies two independent synthetic warehouses. The fixture contains one or two cash equities, one or two 14-minute sessions, five-share lots and INR 10,000 in initial capital. Both builds use equivalent market, policy and reference inputs. The two-equity cases use one versus 16 configured instrument buckets and alternate instrument-group insertion order while preserving chronological order within each series.

### Reproduction and migration

- M1 originally produced different replay, risk-context and outer result fingerprints on two equivalent two-equity seals. Both runs had the same execution and accounting fingerprints. The new independent-build pairs reproduce the logical dataset and all four research and financial fingerprints. The physical snapshot, manifest or full artifact fingerprints distinguish each seal.
- M2 originally certified the one-second-late closing mark in the loss journal while warehouse coverage reported 13 of 14 eligible minutes. On-time, one-second-late and exactly five-second-late final candles now report 14 of 14. A six-second delay and a four-second delay under a three-second valuation-age cap are excluded. With staggered held marks arriving at one and five seconds, the first mark retains its arrival timestamp and the closing valuation is certified at five seconds. The five-second case matches direct local replay on fills, owner inventory, reserves and terminal equity. Delayed observations supply no post-close fills.
- M3 originally exposed an April 2 delisting date on March 3 with an empty lifecycle list. The new strategy projection exposes neither field before observed availability on March 23. The announced date is visible at that instant. The delisted status takes effect on April 2. A strategy conditioned on the unannounced date generated zero intents and zero fills.
- All four v0.8.0, six 5D.2A, two 5D.2B and six 5D.2C scenarios reproduced their three published fingerprints. All nine evaluated 5D.2D cases retained their published execution and accounting fingerprints, and the spoofed proposer remained blocked. The 5D.2D replay hashes migrate because correlation context now uses the logical dataset identity. The outer warehouse result moves to version 1.1.0 and uses the new semantic hash. Earlier evidence remains readable under its original digest contract.

### Financial reconciliation

| Scenario | Eligible minutes | Fills | Cash | Held value | Charges | Equity |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| independent_seals | 28/28 | 3 | 9,498.40 | 500.00 | 1.60 | 9,998.40 |
| on_time | 14/14 | 1 | 9,498.80 | 500.00 | 1.20 | 9,998.80 |
| delayed_one_second | 14/14 | 1 | 9,498.80 | 500.00 | 1.20 | 9,998.80 |
| grace_boundary | 14/14 | 1 | 9,498.80 | 500.00 | 1.20 | 9,998.80 |
| expired_close | 27/28 | 1 | 9,498.80 | 500.00 | 1.20 | 9,998.80 |
| valuation_age_bound | 13/14 | 0 | 10,000.00 | 0.00 | 0.00 | 10,000.00 |
| staggered_held_close | 28/28 | 2 | 8,997.60 | 1,000.00 | 2.40 | 9,997.60 |
| future_metadata | 14/14 | 0 | 10,000.00 | 0.00 | 0.00 | 10,000.00 |

All amounts are INR. The mixed-product case retains five backed delivery shares and independently squares off the peer intraday inventory. Realized and unrealized net P&L are −0.40 and −1.20 respectively. The expired and valuation-age cases report incomplete terminal valuation. A carried mark can still form the arithmetic equity total in those reports.

The process reached 154.8 MiB peak RSS. Runtime includes setup, sealing, replay and reconciliation. The five-second boundary case includes its local parity check.

| Scenario | Runtime ms, two independent runs | Logical dataset SHA-256 | Semantic result SHA-256 |
| --- | ---: | --- | --- |
| independent_seals | 622.6 / 203.0 | `d8099ab6d2cecb821f2bdccca6eb45078842a04f6843f07e44ed51452e2a1977` | `37057acf41859e9e5098f9fadacb8de5067dc015a0562d7cd5898d27ff660cba` |
| on_time | 210.9 / 527.0 | `ed2e3f77ce03a60cffd9c121ab3a0f4540c829db46c14f97955918bf3fb8eec9` | `9994b134e09cf7734dba62d9119f702f62c1d3d01f286d1d8fcc002dddd7ad82` |
| delayed_one_second | 133.0 / 170.7 | `3628e7a77d314742f856acf0417b2681a2f05b5800f5732bb99299021ab311a0` | `ab58e66f4dca471a8b75bf4b592f483e774fcc2d02d5012cebb8b2206d42eea8` |
| grace_boundary | 401.5 / 166.5 | `3e5c06d494cc86d74f64f04ece2cbbd21bfdbb996bdccae0471ce5be91286b06` | `87ec700fabd0bcc19db4ec72804d35f9de40ec9e05c71d1e91e7afc5b872a496` |
| expired_close | 721.4 / 653.5 | `4a0f87c8e7c112e0dfdae2c83e05b6df442c59bf952143ae887ee847251ac3b0` | `deaf9156eb10c6a22253cb7ab52c8e20578114cc1714a8138e372c45f113258d` |
| valuation_age_bound | 155.3 / 144.8 | `51994b02cb2167164235eeb72582bffc788c6aa003753a284d0464c33546ad23` | `8a3508bed520a0a1ad9d41c113c71f46bb68f61c48e3449d99805c33a554b1b4` |
| staggered_held_close | 151.7 / 277.9 | `067f7520ac90762030f4a3c2e3e0d85e0f46b15aa749e98e07e4d993ca19f0f8` | `c7fd1c28cf4f04aa41a87c4d0fda154e6397fc47a608e6a86bac2ed132fcf2be` |
| future_metadata | 248.4 / 130.0 | `3c5ab74122433fe4b89b73f908a25645ee56a53eaf32dd7429a18c3cc389ea55` | `992e5fdb78b3cc6828477166f5d77d0f420c61fe05f1c3308e11965481ba3523` |

The JSON evidence includes the full replay, execution and accounting digests, timestamped mark receipts, owner-level financials and the two physical provenance digests for each pair. [Historical warehouse benchmark](GOVERNED_WAREHOUSE_BENCHMARK_5D2D.md)
