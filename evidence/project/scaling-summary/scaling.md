# Scaling of the reference configuration with GDELT input size

| archives | runs | Streaming median (s) | other processing median (s) | total processing median (s) |
|---:|---:|---:|---:|---:|
| 42 | 3 | 104 | 793 | 890 |
| 183 | 3 | 349 | 794 | 1143 |
| 365 | 3 | 642 | 787 | 1429 |
| 731 | 3 | 1272 | 810 | 2086 |

| measure | fixed (s) | per archive (s) | slope s.e. | R^2 | runs |
|---|---:|---:|---:|---:|---:|
| streaming_seconds | 29.9 | 1.717 | 0.024 | 0.9980 | 12 |
| other_processing_seconds | 788.5 | 0.021 | 0.008 | 0.4223 | 12 |
| processing_seconds | 818.5 | 1.738 | 0.029 | 0.9972 | 12 |

Deviation of the intermediate medians from the straight line through the dev and full medians:

- streaming_seconds: 183 archives +1.7%; 365 archives -1.4%
- other_processing_seconds: 183 archives -0.3%; 365 archives -1.8%
- processing_seconds: 183 archives +0.7%; 365 archives -1.5%

Cluster check (final-full-ref-2 against the t4 full median): Streaming +8.1%, total processing +4.6%.

Runs: sc-half-ref-1, sc-half-ref-2, sc-half-ref-3, sc-quarter-ref-1, sc-quarter-ref-2, sc-quarter-ref-3, t4-dev-ref-1, t4-dev-ref-2, t4-dev-ref-3, t4-full-ref-1, t4-full-ref-2, t4-full-ref-3
