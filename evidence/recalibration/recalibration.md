# Rolling intercept recalibration (frozen model, ranking unchanged)

Window 364 days of matured outcomes, at least 13 weeks; intercept-only shift. Exploratory: 2017 was read before.

| Year | Weeks recalibrated | Realised rate | Mean original | Mean recalibrated | Brier original | Brier recalibrated | Brier rolling constant | Brier training constant |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 2016 | 32 of 44 | 30.1% | 30.5% | 30.6% | 0.1974 | 0.1981 | 0.2302 | 0.1961 |
| 2017 | 48 of 48 | 20.9% | 27.1% | 22.7% | 0.1643 | 0.1611 | 0.1667 | 0.1713 |

| Year | Recalibrated minus | Brier difference | 95% block interval |
|---|---|---:|---|
| 2016 | original | +0.0008 | [+0.0001, +0.0016] |
| 2016 | rolling constant | -0.0320 | [-0.0820, +0.0006] |
| 2016 | training constant | +0.0021 | [-0.0028, +0.0075] |
| 2017 | original | -0.0032 | [-0.0055, -0.0011] |
| 2017 | rolling constant | -0.0057 | [-0.0075, -0.0038] |
| 2017 | training constant | -0.0102 | [-0.0121, -0.0078] |

| Year | Quarter | Rows | Realised | Mean original | Mean recalibrated |
|---|---:|---:|---:|---:|---:|
| 2016 | Q1 | 6392 | 34.0% | 33.6% | 33.6% |
| 2016 | Q2 | 6402 | 31.8% | 28.8% | 28.8% |
| 2016 | Q3 | 6936 | 27.3% | 29.2% | 29.1% |
| 2016 | Q4 | 4482 | 26.2% | 30.4% | 31.2% |
| 2017 | Q1 | 6479 | 19.8% | 27.1% | 23.9% |
| 2017 | Q2 | 6501 | 20.4% | 26.4% | 22.9% |
| 2017 | Q3 | 6514 | 22.2% | 27.5% | 22.8% |
| 2017 | Q4 | 4525 | 21.2% | 27.5% | 20.7% |

Checks: recorded Brier and AP reproduced; weekly AP unchanged by recalibration (max change 2016 0.0e+00, 2017 0.0e+00).
