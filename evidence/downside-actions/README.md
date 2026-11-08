# Computed evidence locations

The complete model report, policy ledger aggregates and paginated artifact manifest are archived in S3; their locations and frozen report versions are in [data-locations.json](data-locations.json). The readable results are in [the experiment report](../../docs/downside-actions.md).

Small verification, selection, runtime, quote-audit and cleanup records are committed here. Large computed JSON files remain in S3. Report-rendering scripts consume the downloaded aggregate JSON, not raw stock-level data. The source notebooks and input guards read their declared S3 inputs directly.
