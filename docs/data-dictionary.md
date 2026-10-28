# Initial data dictionary
Confirm the expected schema against the issued CSV.

| Field | Intended type | Check |
|---|---|---|
| date | date | YYYY-MM-DD session date |
| open/high/low/close | double | Positive finite source prices |
| volume | long | Nonnegative integral volume; zero flagged for review |
| Name | string | Source series identifier |

OHLC consistency: low <= open <= high and low <= close <= high.

## Measured inventory — pending execution
Record source/version, acquisition time (UTC), SHA-256, source bytes, HDFS path, raw parsed rows, unique series, min/max dates, invalid rows, exact-repeat excess, conflicting keys, software versions, Git commit and execution command. No measurements have been collected by this starter.

## Outputs
audit_records retains every parsed row, original strings, input filename, typed fields, error reasons and warnings. is_valid covers only initial value checks; it does not mean model-ready.

duplicate_keys reports repeated parsed symbol/date keys. distinct_records counts raw seven-field variants, conservatively treating alternate encodings as different. exact_duplicate_groups reports exact parsed-field repeats.

by_symbol and by_year show observed coverage, not a complete missing-session audit. Missing values and null markers follow Spark CSV parsing. Blank-line/token-count/quoting issues require a separate raw-line audit before final corpus reconciliation. summary contains measurements and runtime identity, not model performance.

No source rows are deleted or duplicate conflicts silently resolved.
