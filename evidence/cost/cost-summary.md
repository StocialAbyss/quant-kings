# Cost and speed by cluster configuration (full profile)

Prices retrieved 2026-11-15T14:49:02 for Asia Pacific (Sydney). Per-run cost covers processing only; a marking run adds start-up and staging.

| Series | Within brief spec | $/hour | Runs done | Median processing (s) | vs reference | $ per run | vs reference | $ marking run | Interrupted nodes |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Reference: 1+2 m5.xlarge On-Demand, 4 maps | yes | $0.928 | 3/3 | 2086 | +0.0% | $0.538 | +0.0% | $0.777 | 0 |
| Reference cluster, 8 Streaming maps (existing alternative) | yes | $0.928 | 3/3 | 1889 | -9.5% | $0.487 | -9.5% | $0.726 | 0 |
| Spot core: 1 On-Demand + 1 Spot core m5.xlarge, 4 maps (estimate) | yes | $0.763 | 3/3 | 2086 | +0.0% | $0.442 | -17.8% | $0.638 | 0 |
| Graviton: 1+2 m7g.xlarge On-Demand, 4 maps | no (what-if) | $0.799 | 3/3 | 1458 | -30.1% | $0.324 | -39.9% | $0.477 | 0 |
| Scale-out: 1+3 m5.xlarge On-Demand, 6 maps, 3 executors | no (what-if) | $1.247 | 3/3 | 1749 | -16.2% | $0.606 | +12.6% | $0.896 | 0 |
| Graviton + 8 maps: 1+2 m7g.xlarge On-Demand | no (what-if) | $0.799 | 3/3 | 1351 | -35.2% | $0.300 | -44.3% | $0.445 | 0 |

- spot_estimate: Not measured: the account's AWS Organizations service control policy denies Spot RunInstances (clusters j-03078022UCIB69AEHB7E and j-0370680YAZDN4ZKMK4I, 15 Nov 2026; evidence/cost/spot-denied-cloudtrail.txt). Estimate = the measured reference runs re-priced with one core node at the actual Spot price in the same AZ over the same hours; assumes no interruption.

| Series | Node | Market | EC2 $/h | EMR $/h | Basis |
|---|---|---|---:|---:|---|
| reference | MASTER m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| reference | CORE m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| reference | CORE m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| reference_8maps | MASTER m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| reference_8maps | CORE m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| reference_8maps | CORE m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| spot_estimate | MASTER m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| spot_estimate | CORE m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| spot_estimate | CORE m5.xlarge | SPOT | 0.0743 | 0.0480 | ESTIMATE: Spot price in ap-southeast-2a over the hours of the measured runs |
| graviton | CORE m7g.xlarge | ON_DEMAND | 0.2040 | 0.0408 | On-Demand list price |
| graviton | CORE m7g.xlarge | ON_DEMAND | 0.2040 | 0.0408 | On-Demand list price |
| graviton | MASTER m7g.xlarge | ON_DEMAND | 0.2040 | 0.0408 | On-Demand list price |
| scaleout | CORE m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| scaleout | CORE m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| scaleout | CORE m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| scaleout | MASTER m5.xlarge | ON_DEMAND | 0.2400 | 0.0480 | On-Demand list price |
| graviton_8maps | CORE m7g.xlarge | ON_DEMAND | 0.2040 | 0.0408 | On-Demand list price |
| graviton_8maps | CORE m7g.xlarge | ON_DEMAND | 0.2040 | 0.0408 | On-Demand list price |
| graviton_8maps | MASTER m7g.xlarge | ON_DEMAND | 0.2040 | 0.0408 | On-Demand list price |
