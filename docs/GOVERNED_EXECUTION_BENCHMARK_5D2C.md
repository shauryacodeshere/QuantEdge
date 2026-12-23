# Governed synthetic execution benchmark 5D.2C.1

Run `uv run --offline --no-sync python -m scripts.benchmark_phase5d2c` from the checkout. Each scenario runs twice and compares full evidence, including orders, fills, supervision events, reserves, owner accounting and three fingerprints. Use `reports/` for generated output. These workloads use one synthetic equity, five-share lots, 10% bar participation and ₹10,000 starting capital. Scheduled close is 10:00 UTC. Intraday orders enter before the exclusive 09:56 cutoff, with square-off starting at 09:57 when that cutoff is processed.

- The successful multi-owner case replaces two five-share stops at 09:57. The first full eligible bar opens at 09:57, and both five-share fills are recognized at 09:58. Each owner's replacement reserves exactly its five shares.
- The partial case replaces one ten-share stop. Volume permits five shares at 09:58 and another five at 09:59. Immediately after the first recognized fill, the owner has five shares, ₹500 acquisition basis and a matching five-share sell reservation.
- The unresolved-liquidity case repeats the partial fill, observes no 09:59 candle and sees zero volume at 10:00. Close cancels the remaining sell, keeps the five shares and ₹500 basis, and latches the emergency halt.
- Account emergency at 04:16 is authorized by the research operator. It replaces the stops for two intraday owners and one delivery owner, all in the same instrument. All three sells are recognized at 04:17. Delivery proceeds follow the existing synthetic restriction. The halt stays latched after the account is flat.
- Mixed-product square-off removes two intraday owners' holdings while the delivery owner retains five shares, ₹500 basis and its independent five-share stop.
- The failure case injects an exception after replacement reservation. The stop and its five-share reserve survive the rollback. The stop is never breached on this tape. It is cancelled at the session boundary, leaving the committed five-share holding and a latched halt.

For recognized market liquidations, the output reports share-seconds from stop handoff to fill recognition, with residual shares counted to the final cutoff. The simple case has 300 share-seconds per owner. The partial and unresolved cases have 900 and 1,200 respectively. The failing handoff retains the original stop until close, so no successful handoff interval is recorded. Separate initial protection evidence reports the modeled entry, recognition and first observed eligible stop opportunity. OHLC ordering within the entry candle remains ambiguous.

| Scenario | Fills | Terminal intraday / delivery shares | Cash | Market value | Net realized | Net unrealized | Charges | Equity | Loss state |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Multi-owner square-off | 4 | 0 / 0 | 9,999.20 | 0.00 | −0.80 | 0.00 | 0.80 | 9,999.20 | Normal |
| Partial then complete | 3 | 0 / 0 | 9,999.21 | 0.00 | −0.79 | 0.00 | 0.79 | 9,999.21 | Normal |
| Unresolved liquidity | 2 | 5 / 0 | 9,499.41 | 510.00 | −0.39 | 9.80 | 0.59 | 10,009.41 | Emergency halt |
| Account emergency | 6 | 0 / 0 | 9,979.10 | 0.00 | −20.90 | 0.00 | 20.90 | 9,979.10 | Emergency halt |
| Mixed-product square-off | 5 | 0 / 5 | 9,498.00 | 510.00 | −0.80 | 8.80 | 2.00 | 10,008.00 | Normal |
| Handoff failure | 1 | 5 / 0 | 9,499.80 | 510.00 | 0.00 | 9.80 | 0.20 | 10,009.80 | Emergency halt |

The monetary columns are in INR. Gross realized P&L is zero in all cases because the simulated market fills use the ₹100 bar opening price. The ₹102 closing mark values retained shares. Cash plus open market value and initial equity plus net realized and unrealized P&L each reconcile to terminal equity. Delivery sale proceeds of ₹481.10 remain unsettled in the emergency scenario. The benchmark makes no claim about market realism or broker-specific execution rules.

Whole-process peak RSS was 137.0 MiB across 12 runs. Runtime includes fixture and journal setup, replay and reconciliation.

| Scenario | Runtime in ms, two runs | Replay SHA-256 | Execution SHA-256 | Accounting SHA-256 |
| --- | ---: | --- | --- | --- |
| multi_owner_square_off | 25.9 / 20.3 | `e9708c4cfd526f3034dd2a5cc39c4b33a3593d776fcda4633a73a0e5b80a5a83` | `49cdabe8bc2cd69a83c999023cc1ccbe79586e87bdb4d4c8a8db1f434a43e3be` | `bfde634154566f00d063bb461fbb31f2ed42a7d8f92569b4cf41b2a64baac223` |
| partial_then_complete | 17.4 / 17.1 | `76e37830d04dbc93a108e27b1036d6576653cd9cb39a5740dfa6ec1c9d1d77c0` | `03969bb1556b200658ac95d31a509d5ccc823987ef6ad87d36a7cc051862b454` | `26adce07bf59803925187f9dd1db97c8419e1c5514d258b707e8bda1f730af80` |
| unresolved_liquidity | 20.6 / 17.9 | `ab315574cd70c9d2fffe39dbef174bb03e80455fe22287e91a7833b04ae3f6ce` | `444cefea26e7ced23158c0d06dfe6b99b59ee762eb401060c7f8152cf5d9088c` | `5eb06def2de9fa64a2d353430cbc81b83f41fbc0ef7314a77a7f1f400ccde8dd` |
| account_emergency | 20.8 / 20.7 | `9b650b9d5aa9d8477c62a9608387f927565eeb7fb5603989efef81bf225fc404` | `0dc8e639492c1a07c81c5b2b3be2205c7abbcf68009e87af034b1c56b0f8220f` | `a1eaf62e81c926df32923fa0fa3c50e669b26b5962f0a72382b7b4a6a3d88ee1` |
| mixed_product_square_off | 22.8 / 24.7 | `98d2873112c6262bd0c37d578fa02449c911924a5a5af8d885f03a4f295695d8` | `20abc09793ec8519819a08406974580172e136e6cd7f7b30f4077fdf858dca48` | `104b3c7444acbeafc0682164ae060be20b9578656176678508aaa81d05399be4` |
| handoff_failure | 19.3 / 21.5 | `cbada8a3720aa1d67e1b681b2f8ea9b7a4337565400ab1e0954c50fa95b7eab9` | `271b1538b8e4e821c1b2eab2e2901f0004930a743e505f0d24ad10cf4502f005` | `5bfdc7a9440d2c66eef2421a798c4f166943c663c0e4f5327dc52f2084db1cab` |

All three published fingerprints also reproduced for the four v0.8.0, six Phase 5D.2A and two Phase 5D.2B scenarios. [v0.8.0](GOVERNED_EXECUTION_BENCHMARK.md) · [5D.2A](GOVERNED_EXECUTION_BENCHMARK_5D2A.md) · [5D.2B](GOVERNED_EXECUTION_BENCHMARK_5D2B.md)
