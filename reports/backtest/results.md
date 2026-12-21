# Does the watchlist find sites that stay bad?

Fit on **2022–2023**, checked against **2024–2026**. 274 sites clear 20 scored crashes in both windows.

## Headline

Early excess predicts late excess at a Spearman correlation of **0.2482** (permutation null -0.0001 ± 0.0619, p = 0.0005).

Sorting by raw injury rate instead, with no model, predicts the same target at **0.2556**.

## Every ordering, against both targets

| Predictor | Target | Spearman |
|---|---|---|
| model excess | late excess | 0.248 |
| model excess, pooled | late excess | 0.246 |
| model excess, lower 95% | late excess | 0.234 |
| observed injury rate | late excess | 0.256 |
| observed injury rate, pooled | late excess | 0.254 |
| crash count | late excess | -0.008 |
| model excess | late injury rate | 0.238 |
| model excess, pooled | late injury rate | 0.232 |
| model excess, lower 95% | late injury rate | 0.208 |
| observed injury rate | late injury rate | 0.451 |
| observed injury rate, pooled | late injury rate | 0.447 |
| crash count | late injury rate | -0.092 |

## By decile of the early ranking

| Decile | Sites | Early excess | Late excess | Late injury rate |
|---|---|---|---|---|
| 1 | 28 | -16.2 pts | -3.3 pts | 44.0% |
| 2 | 27 | -9.8 pts | +0.7 pts | 48.9% |
| 3 | 27 | -6.2 pts | +2.4 pts | 52.2% |
| 4 | 28 | -3.2 pts | +1.8 pts | 47.9% |
| 5 | 27 | -0.8 pts | +2.6 pts | 54.0% |
| 6 | 27 | +1.7 pts | +3.1 pts | 52.2% |
| 7 | 28 | +4.8 pts | +3.2 pts | 51.7% |
| 8 | 27 | +8.1 pts | +2.2 pts | 52.4% |
| 9 | 27 | +11.7 pts | +5.1 pts | 53.8% |
| 10 | 28 | +18.5 pts | +6.4 pts | 56.8% |

## Does the model adjustment change the ranking at all?

Early excess and raw injury rate order the sites at a Spearman of **0.7866**, so the two predictors above are related but not the same list. Predicted rates run 20.3% to 64.6% across sites (sd 0.079, against 0.131 for observed rates), so the adjustment is substantial rather than cosmetic.

## Sensitivity

Neither the split year nor the crash threshold was tuned. 2024 is the headline because it was chosen before the first run, not because of how it came out.

| Split | Min crashes | Sites | Model excess | Injury rate | Model, pooled | Rate, pooled | p |
|---|---|---|---|---|---|---|---|
| 2023 | 15 | 139 | 0.191 | 0.217 | 0.177 | 0.193 | 0.00599 |
| 2023 | 20 | 58 | 0.142 | 0.138 | 0.140 | 0.120 | 0.15369 |
| 2023 | 25 | 27 | _too few to rank_ | | | | |
| 2024 | 15 | 532 | 0.266 | 0.282 | 0.266 | 0.281 | 0.002 |
| 2024 | 20 | 274 | 0.248 | 0.256 | 0.246 | 0.254 | 0.002 |
| 2024 | 25 | 150 | 0.295 | 0.301 | 0.280 | 0.286 | 0.00399 |
| 2025 | 15 | 526 | 0.267 | 0.264 | 0.257 | 0.254 | 0.002 |
| 2025 | 20 | 265 | 0.313 | 0.253 | 0.301 | 0.246 | 0.002 |
| 2025 | 25 | 136 | 0.312 | 0.272 | 0.302 | 0.254 | 0.002 |

## Partial pooling

Sites in the early window truly differ by about 6.0 points of excess (between-site sd), against a median sampling sd of 8.4 points for one site's own estimate. So a typical site keeps 34% of its deviation from the mean, ranging from 25% to 67%.

- Pooled early excess predicts late excess at **0.2459** (p = 0.0005), against **0.2536** for raw injury rates pooled the same way.
- Across 8 split-and-threshold combinations, pooling improves the model's ordering in 0 and the pooled model beats the pooled naive ordering in 4.
- The top 50 by pooled excess: 70% still above expectation against a 58% base rate.
- Their pooled early excess was +6.1 points and their late excess +5.2, retaining 86%. A calibrated pooled estimate would retain about all of it; well under that means it was not pulled hard enough.

## Noise floor

Everything above rescored under 5 model seeds. Only the early-stopping holdout changes between them, so any difference smaller than this spread is not a difference.

| Predictor | Mean | sd | Range |
|---|---|---|---|
| model excess | 0.251 | 0.002 | 0.248 to 0.254 |
| model excess, pooled | 0.248 | 0.002 | 0.246 to 0.251 |
| model excess, lower 95% | 0.238 | 0.004 | 0.234 to 0.243 |
| observed injury rate | 0.255 | 0.003 | 0.252 to 0.259 |
| observed injury rate, pooled | 0.253 | 0.003 | 0.249 to 0.257 |
| crash count | -0.008 | 0.000 | -0.009 to -0.008 |

| Comparison | Mean difference | sd | Wins |
|---|---|---|---|
| pooling, model | -0.0032 | 0.0010 | 0 of 5 |
| model vs naive, pooled | -0.0049 | 0.0048 | 1 of 5 |
| model vs naive, raw | -0.0042 | 0.0044 | 1 of 5 |

## What a visit to the top of the list would have found

- Of the top 50 by the early ranking, **72%** were still above expectation in the later window, against a base rate of 58% (1.25x lift).
- Their mean late excess was +5.0 points, against +1.8 for the rest.

## Regression to the mean

The top 50 sites averaged +14.9 points of excess in the early window and +5.0 in the later one, retaining 34%. Some shrinkage is arithmetic rather than failure: ranking on a noisy estimate selects sites whose noise ran high. The permutation null above is what separates the two.
