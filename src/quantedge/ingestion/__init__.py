"""External market data provider adapters and raw data acquisition workflows.

Responsibilities (Phase 1+):
- Implement provider-specific adapters (e.g., FYERS) behind ingestion port interfaces.
- Fetch raw historical and reference feeds while enforcing rate limits and provenance metadata.

Dependency boundaries:
- Depends on `core` and `market_data` domain contracts/ports.
- Must NOT depend on `strategies`, `portfolio`, `risk`, or `execution`.
"""
