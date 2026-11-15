# Corporate-action sensitivity (frozen model, no refit)

Reproduction of recorded metrics: S0_risk_only_2016 OK, history_frequency_2016 OK, S0_risk_only_2017 OK, history_frequency_2017 OK

| Year | Rule | Model | Rows | Events | Weekly AP | Precision | Recall | Brier | AP vs history_frequency |
|---|---|---|---:|---:|---:|---:|---:|---:|---:|
| 2016 | recorded | S0_risk_only | 24212 | 7283 | 0.4094 | 44.94% | 15.12% | 0.2083 | +0.0342 |
| 2016 | existing_40pct | S0_risk_only | 24207 | 7281 | 0.4092 | 44.95% | 15.09% | 0.2083 | +0.0340 |
| 2016 | reviewed_events | S0_risk_only | 24204 | 7279 | 0.4097 | 45.01% | 15.13% | 0.2082 | +0.0346 |
| 2016 | both | S0_risk_only | 24199 | 7277 | 0.4096 | 45.02% | 15.10% | 0.2082 | +0.0344 |
| 2016 | recorded | history_frequency | 24212 | 7283 | 0.3752 | 40.48% | 13.61% | 0.2532 |  |
| 2016 | existing_40pct | history_frequency | 24207 | 7281 | 0.3752 | 40.48% | 13.61% | 0.2532 |  |
| 2016 | reviewed_events | history_frequency | 24204 | 7279 | 0.3752 | 40.48% | 13.61% | 0.2531 |  |
| 2016 | both | history_frequency | 24199 | 7277 | 0.3752 | 40.48% | 13.62% | 0.2531 |  |
| 2017 | recorded | S0_risk_only | 24019 | 5015 | 0.3130 | 36.77% | 17.77% | 0.1643 | -0.0257 |
| 2017 | existing_40pct | S0_risk_only | 24014 | 5010 | 0.3125 | 36.75% | 17.76% | 0.1642 | -0.0261 |
| 2017 | reviewed_events | S0_risk_only | 23989 | 5008 | 0.3139 | 36.98% | 17.73% | 0.1642 | -0.0251 |
| 2017 | both | S0_risk_only | 23989 | 5008 | 0.3139 | 36.98% | 17.73% | 0.1642 | -0.0251 |
| 2017 | recorded | history_frequency | 24019 | 5015 | 0.3388 | 41.97% | 20.28% | 0.1760 |  |
| 2017 | existing_40pct | history_frequency | 24014 | 5010 | 0.3386 | 41.97% | 20.30% | 0.1759 |  |
| 2017 | reviewed_events | history_frequency | 23989 | 5008 | 0.3390 | 42.06% | 20.27% | 0.1758 |  |
| 2017 | both | history_frequency | 23989 | 5008 | 0.3390 | 42.06% | 20.27% | 0.1758 |  |

## Rows excluded by reviewed event

| Year | Ticker | Event date | Category | Outcome-window rows | Feature-window rows | Rows excluded |
|---|---|---|---|---:|---:|---:|
| 2016 | YUM | 2016-11-01 | SPIN_OFF | 4 | 4 | 8 |
| 2016 | XRX | 2017-01-03 | SPIN_OFF | 4 | 0 | 4 |
| 2017 | XRX | 2017-01-03 | SPIN_OFF | 0 | 4 | 4 |
| 2017 | FLR | 2017-09-14 | BAD_BAR | 4 | 4 | 8 |
| 2017 | MRO | 2017-09-14 | BAD_BAR | 4 | 4 | 8 |
| 2017 | NWL | 2017-09-14 | BAD_BAR | 4 | 4 | 8 |
| 2017 | MRO | 2017-09-15 | BAD_BAR | 4 | 4 | 8 |
| 2017 | NWL | 2017-09-15 | BAD_BAR | 4 | 4 | 8 |
