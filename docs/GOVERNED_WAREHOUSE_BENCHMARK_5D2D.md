# Governed synthetic warehouse benchmark 5D.2D.1

Run `uv run --offline --no-sync python -m scripts.benchmark_phase5d2d` from the checkout. The benchmark creates synthetic warehouse and reference fixtures in temporary directories, seals them, and repeats each case with fresh accounting and a fresh loss journal. Each executed case compares the complete result and its replay, execution, accounting and outer result fingerprints. The spoofed-owner command must be rejected on both attempts.

The fixture uses one equity, 14 expected minute candles in one shortened session, INR 10,000 starting capital, five-share lots, 10% bar participation and the synthetic fee and settlement schedules. The missing-liquidity case contains 13 observations. A separate two-instrument regression covers observed, aligned return history and co-batched market matching. Resealing independently can change warehouse manifest identities. The full JSON output records the actual snapshot, reference and manifest digests for each pair of runs.

- The delivery path leaves its five-share position backed by a GTC stop. The equivalent direct local replay matched the warehouse fills, owner basis, reserves, charges and final equity.
- Intraday square-off fills the five-share position under a DAY exit. The mixed case preserves the other owner's backed delivery lot in the same instrument.
- A request for 100 shares is reduced to 25 by independent admission and stays capped at 25 after revalidation. Bar participation fills 20. The five-share IOC remainder cancels.
- Missing sector evidence rejects the proposal without submitting an order. An otherwise approved stale entry has zero allowed shares at revalidation after a one-second observation delay exceeds its 60-second market age limit.
- Missing and zero-volume square-off bars leave five intraday shares. The delayed closing mark supports valuation within grace. It cannot supply a post-close fill. The replay reports unresolved exposure and an emergency halt.
- The authorized scoped emergency exits the delivery owner. The intraday owner keeps its stop until scheduled square-off. The injected stop-installation fault retains the committed delivery BUY and later submits and fills a recovery SELL. Both cases retain the halt and INR 481.10 of unsettled delivery proceeds.
- The spoofed adapter attempts to use a foreign owner identity. The warehouse boundary rejects it before independent admission or matching.

| Case | Candles | Fills | Cash | Held value | Net realized | Net unrealized | Charges | Equity |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| delivery | 14 | 1 | 9,498.80 | 500.00 | 0.00 | -1.20 | 1.20 | 9,998.80 |
| intraday | 14 | 2 | 9,999.60 | 0.00 | -0.40 | 0.00 | 0.40 | 9,999.60 |
| mixed_owners | 14 | 3 | 9,498.40 | 500.00 | -0.40 | -1.20 | 1.60 | 9,998.40 |
| reduced_request | 14 | 1 | 7,997.21 | 2,000.00 | 0.00 | -2.79 | 2.79 | 9,997.21 |
| missing_sector | 14 | 0 | 10,000.00 | 0.00 | 0.00 | 0.00 | 0.00 | 10,000.00 |
| stale_revalidation | 14 | 0 | 10,000.00 | 0.00 | 0.00 | 0.00 | 0.00 | 10,000.00 |
| unresolved_close | 13 | 1 | 9,499.80 | 500.00 | 0.00 | -0.20 | 0.20 | 9,999.80 |
| scoped_emergency | 14 | 4 | 9,979.50 | 0.00 | -20.50 | 0.00 | 20.50 | 9,979.50 |
| protection_recovery | 14 | 2 | 9,979.90 | 0.00 | -20.10 | 0.00 | 20.10 | 9,979.90 |

Monetary amounts are INR. Each simulated fill uses the observed INR 100 opening price. Gross realized P&L is zero in these fixtures, so the negative realized and unrealized amounts reflect transaction charges. Cash plus held market value reconciles to equity in every evaluated case. Residual intraday shares retain their basis and have no working sell reservation after session end.

Peak whole-process RSS was 174.7 MiB across the benchmark and the local parity run. Reported replay time includes checksum and reference verification, simulation, report assembly and reconciliation. Fixture creation and sealing are timed separately in the JSON.

| Case | Replay time in ms, two runs | Replay SHA-256 | Execution SHA-256 | Accounting SHA-256 |
| --- | ---: | --- | --- | --- |
| delivery | 95.7 / 90.8 | `d9f3e93a09d09fc2e144fa755a76332bcd093b677fe59632a8c0691ec0251195` | `4f52c544c7aa89d1a3902977066216de6fbb8f5429472cf11e984616369cc647` | `f487ff5cef4f12057e025bc68ae712c903ba45d875e9fac9daf6d7c54c3b10d9` |
| intraday | 81.7 / 90.5 | `d2bf6449f86014ce99cf4a4ba1543f8549fe67f61e91fd9fae25c1b19b12760b` | `97dd146f8888936ff7c7241fc2bb3a97e5f4adaad05bc39871bef2cf0c502a2b` | `1434deba41775029025e35e05500c86627a1e88bdeac846c32b5cc13447c1e42` |
| mixed_owners | 85.1 / 94.9 | `441c553b259608d31cfb89bf4d31a36108745afd787f8f75e8ff2039cbe403f1` | `4754e55811e911a094c544744fddc80cafe0e512c0c989c5c90022a6c92ada1a` | `d7b71966d2d43e433a240ed141016f7e3898112cd94079b49cdad8bfdc81425b` |
| reduced_request | 81.6 / 92.7 | `6794fea73e0a9bca5889bb5c8e61c904733615a47a9dbad571a6b846cdeeeef2` | `1c952551ba9bbae74ffc12b17ca847e53a812158c93e0da45c642c313ea8dc0c` | `ee5387bdc084d058fa75a2172d4cfe770b4cd84fb1472a603baa0ec23a9d9ddd` |
| missing_sector | 78.9 / 104.0 | `f8f51b5625e5d2f56f5ffe754e18ef3369617844bb71306744ee731e8d673505` | `c84c8d31332df617e878d2f37cb741776d65ff15b900e87e578683286b4e2047` | `f0ca16b688846acbcf045537d37cda4dc2ee957671a9c5aa14a53803fd2cdd27` |
| stale_revalidation | 79.3 / 87.5 | `88beea504b867149cccee88093df54df38b42c3c571b14e732ec83e753093fa5` | `8ffb1798fc6f540ac6266e85f15e8e3b9da06faa01345927ecff8ca61f28faab` | `b0507b4c1887cbdecf0af009f665769247e67da030705525b7ad12e73aebe651` |
| unresolved_close | 82.4 / 92.3 | `cbd4b4aad579427a53cbf6255ac9bbe15a337e0ced5d5bd4f15f6c65d8d6cf7f` | `38ed3852ecfaf06ced84748e42c2f5497c3c8e088bc389a15a029e89d6e17eb8` | `09a42f609c988e48016c85ed5e69bbedd133692653e91d5cecddf03a5979b602` |
| scoped_emergency | 86.5 / 94.8 | `5f7c3bcc1c421b9d7bdb7ef3d9511efdda6da719c55c69ff5d6b7d70e6b905aa` | `e9968e76b20ed8ca8474cbe3089fdcaea93c151840396b66629898365505c1f6` | `3301b6196a7e4d1f7044ed0e4b25f2f1d8f3453e7d61dbc7f163bb7bd349f5ae` |
| protection_recovery | 82.7 / 91.1 | `41f318e6808092bbaef56f4680f0bed77c189e781d5e536a485d97781020f4d9` | `c00e2335845d8b68d0a16a6314b826088a84e47e9e764c8c287f76ba63621978` | `fb3b45fafd4939b817f5ae96313d016b726d87a60f85bb74ce1ec2db1e2a1976` |
| proposer_bypass | 56.6 / 62.8 | Admission blocked | — | — |

All three published fingerprints also matched for the four v0.8.0, six Phase 5D.2A, two Phase 5D.2B and six Phase 5D.2C historical cases. [v0.8.0](GOVERNED_EXECUTION_BENCHMARK.md) · [5D.2A](GOVERNED_EXECUTION_BENCHMARK_5D2A.md) · [5D.2B](GOVERNED_EXECUTION_BENCHMARK_5D2B.md) · [5D.2C](GOVERNED_EXECUTION_BENCHMARK_5D2C.md)
