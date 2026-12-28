# Does the watchlist find sites that stay bad?

Fit on **2022–2023**, checked against **2024–2026**. 275 sites clear 20 scored crashes in both windows.

## Headline

Early excess predicts late excess at a Spearman correlation of **0.2465** (permutation null -0.0028 ± 0.0586, p = 0.0005).

Sorting by raw injury rate instead, with no model, predicts the same target at **0.2537**.

## Every ordering, against both targets

| Predictor | Target | Spearman |
|---|---|---|
| model excess | late excess | 0.246 |
| model excess, pooled | late excess | 0.244 |
| model excess, lower 95% | late excess | 0.232 |
| observed injury rate | late excess | 0.254 |
| observed injury rate, pooled | late excess | 0.251 |
| crash count | late excess | -0.013 |
| model excess | late injury rate | 0.234 |
| model excess, pooled | late injury rate | 0.229 |
| model excess, lower 95% | late injury rate | 0.204 |
| observed injury rate | late injury rate | 0.448 |
| observed injury rate, pooled | late injury rate | 0.443 |
| crash count | late injury rate | -0.093 |

## By decile of the early ranking

| Decile | Sites | Early excess | Late excess | Late injury rate |
|---|---|---|---|---|
| 1 | 28 | -16.2 pts | -3.4 pts | 44.1% |
| 2 | 27 | -9.8 pts | +0.7 pts | 48.9% |
| 3 | 28 | -6.2 pts | +2.6 pts | 52.2% |
| 4 | 27 | -3.2 pts | +1.5 pts | 47.7% |
| 5 | 28 | -0.7 pts | +2.5 pts | 53.5% |
| 6 | 27 | +1.7 pts | +3.0 pts | 52.3% |
| 7 | 27 | +4.7 pts | +2.9 pts | 51.5% |
| 8 | 28 | +8.0 pts | +2.7 pts | 52.8% |
| 9 | 27 | +11.7 pts | +5.1 pts | 53.8% |
| 10 | 28 | +18.5 pts | +6.2 pts | 56.7% |

## Does the model adjustment change the ranking at all?

Early excess and raw injury rate order the sites at a Spearman of **0.7866**, so the two predictors above are related but not the same list. Predicted rates run 20.3% to 64.6% across sites (sd 0.079, against 0.131 for observed rates), so the adjustment is substantial rather than cosmetic.

## Sensitivity

Neither the split year nor the crash threshold was tuned. 2024 is the headline because it was chosen before the first run, not because of how it came out.

| Split | Min crashes | Sites | Model excess | Injury rate | Model, pooled | Rate, pooled | p |
|---|---|---|---|---|---|---|---|
| 2023 | 15 | 139 | 0.187 | 0.213 | 0.173 | 0.189 | 0.00798 |
| 2023 | 20 | 58 | 0.127 | 0.130 | 0.128 | 0.112 | 0.16367 |
| 2023 | 25 | 27 | _too few to rank_ | | | | |
| 2024 | 15 | 533 | 0.271 | 0.285 | 0.270 | 0.283 | 0.002 |
| 2024 | 20 | 275 | 0.246 | 0.254 | 0.244 | 0.251 | 0.002 |
| 2024 | 25 | 151 | 0.294 | 0.302 | 0.279 | 0.287 | 0.002 |
| 2025 | 15 | 535 | 0.283 | 0.273 | 0.271 | 0.262 | 0.002 |
| 2025 | 20 | 269 | 0.320 | 0.255 | 0.307 | 0.247 | 0.002 |
| 2025 | 25 | 142 | 0.336 | 0.261 | 0.323 | 0.243 | 0.002 |

## Partial pooling

Sites in the early window truly differ by about 6.0 points of excess (between-site sd), against a median sampling sd of 8.4 points for one site's own estimate. So a typical site keeps 34% of its deviation from the mean, ranging from 25% to 67%.

- Pooled early excess predicts late excess at **0.2442** (p = 0.0005), against **0.2512** for raw injury rates pooled the same way.
- Across 8 split-and-threshold combinations, pooling improves the model's ordering in 1 and the pooled model beats the pooled naive ordering in 4.
- The top 50 by pooled excess: 68% still above expectation against a 57% base rate.
- Their pooled early excess was +6.1 points and their late excess +5.2, retaining 85%. A calibrated pooled estimate would retain about all of it; well under that means it was not pulled hard enough.

## Noise floor

Everything above rescored under 5 model seeds. Only the early-stopping holdout changes between them, so any difference smaller than this spread is not a difference.

| Predictor | Mean | sd | Range |
|---|---|---|---|
| model excess | 0.249 | 0.004 | 0.246 to 0.253 |
| model excess, pooled | 0.246 | 0.004 | 0.242 to 0.251 |
| model excess, lower 95% | 0.236 | 0.005 | 0.232 to 0.243 |
| observed injury rate | 0.254 | 0.002 | 0.252 to 0.256 |
| observed injury rate, pooled | 0.251 | 0.002 | 0.248 to 0.253 |
| crash count | -0.013 | 0.001 | -0.014 to -0.012 |

| Comparison | Mean difference | sd | Wins |
|---|---|---|---|
| pooling, model | -0.0033 | 0.0012 | 0 of 5 |
| model vs naive, pooled | -0.0050 | 0.0051 | 1 of 5 |
| model vs naive, raw | -0.0048 | 0.0045 | 1 of 5 |

## What a visit to the top of the list would have found

- Of the top 50 by the early ranking, **70%** were still above expectation in the later window, against a base rate of 57% (1.23x lift).
- Their mean late excess was +5.0 points, against +1.8 for the rest.

## Regression to the mean

The top 50 sites averaged +14.9 points of excess in the early window and +5.0 in the later one, retaining 33%. Some shrinkage is arithmetic rather than failure: ranking on a noisy estimate selects sites whose noise ran high. The permutation null above is what separates the two.
