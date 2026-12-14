# Money in quarantine, by first failing rule (total_amount of the quarantined rows)

Revenue in gold for the same months (sum of revenue_usd, daily table): $1,137,207,673.73

| rule | rows | sum of total_amount | share of gold revenue |
|---|---:|---:|---:|
| PICKUP_OUT_OF_PERIOD | 420 | $13,304.84 | +0.001% |
| DROPOFF_BEFORE_PICKUP | 1,575 | $46,194.79 | +0.004% |
| DURATION_TOO_LONG | 230 | $11,216.82 | +0.001% |
| NEGATIVE_AMOUNT | 733,861 | -$16,688,768.96 | -1.468% |
| FARE_OUTLIER | 36 | $810,185.71 | +0.071% |
| DISTANCE_INVALID | 1,079 | $68,902.85 | +0.006% |
| ZERO_DISTANCE_WITH_FARE | 714,692 | $24,398,878.57 | +2.146% |
| PASSENGER_OUTLIER | 18 | $1,492.31 | +0.000% |
| DUPLICATE | 2 | $45.06 | +0.000% |

ZERO_DISTANCE_WITH_FARE rows carry $24,398,879 that never reaches gold (2.15% of gold revenue). Whether those fares were collected on cancelled trips or are a missing distance is a question for the owner of the rule.

NEGATIVE_AMOUNT rows carry negative totals. If each one reverses a trip that is kept in silver, gold revenue is overstated by about $16,688,769 (1.47% of gold revenue). The data cannot say whether the matching positive trips are in the file, so treat this as an upper bound on that effect, to be confirmed by the owner of the quarantine rules.
