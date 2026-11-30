# Does the watchlist find sites that stay bad?

Fit on **2022–2023**, checked against **2024–2026**. 274 sites clear 20 scored crashes in both windows.

## Headline

Early excess predicts late excess at a Spearman correlation of **0.2489** (permutation null -0.0015 ± 0.0607, p = 0.0005).

Sorting by raw injury rate instead, with no model, predicts the same target at **0.2598**.

## Every ordering, against both targets

| Predictor | Target | Spearman |
|---|---|---|
| model excess | late excess | 0.249 |
| model excess, pooled | late excess | 0.244 |
| model excess, lower 95% | late excess | 0.241 |
| observed injury rate | late excess | 0.260 |
| observed injury rate, pooled | late excess | 0.257 |
| crash count | late excess | 0.001 |
| model excess | late injury rate | 0.237 |
| model excess, pooled | late injury rate | 0.228 |
| model excess, lower 95% | late injury rate | 0.211 |
| observed injury rate | late injury rate | 0.454 |
| observed injury rate, pooled | late injury rate | 0.449 |
| crash count | late injury rate | -0.087 |

## By decile of the early ranking

| Decile | Sites | Early excess | Late excess | Late injury rate |
|---|---|---|---|---|
| 1 | 28 | -16.2 pts | -3.3 pts | 44.4% |
| 2 | 27 | -9.8 pts | +0.5 pts | 48.5% |
| 3 | 27 | -6.2 pts | +2.4 pts | 52.1% |
| 4 | 28 | -3.3 pts | +1.6 pts | 47.8% |
| 5 | 27 | -0.8 pts | +3.1 pts | 53.0% |
| 6 | 27 | +1.7 pts | +3.7 pts | 54.3% |
| 7 | 28 | +4.9 pts | +1.6 pts | 50.1% |
| 8 | 27 | +8.1 pts | +2.3 pts | 51.4% |
| 9 | 27 | +11.8 pts | +5.5 pts | 54.7% |
| 10 | 28 | +18.6 pts | +6.5 pts | 56.9% |

## Does the model adjustment change the ranking at all?

Early excess and raw injury rate order the sites at a Spearman of **0.7888**, so the two predictors above are related but not the same list. Predicted rates run 20.0% to 64.3% across sites (sd 0.079, against 0.131 for observed rates), so the adjustment is substantial rather than cosmetic.

## Sensitivity

Neither the split year nor the crash threshold was tuned. 2024 is the headline because it was chosen before the first run, not because of how it came out.

| Split | Min crashes | Sites | Model excess | Injury rate | Model, pooled | Rate, pooled | p |
|---|---|---|---|---|---|---|---|
| 2023 | 15 | 139 | 0.174 | 0.208 | 0.164 | 0.184 | 0.01397 |
| 2023 | 20 | 58 | 0.137 | 0.148 | 0.135 | 0.130 | 0.1497 |
| 2023 | 25 | 27 | _too few to rank_ | | | | |
| 2024 | 15 | 527 | 0.266 | 0.285 | 0.266 | 0.284 | 0.002 |
| 2024 | 20 | 274 | 0.249 | 0.260 | 0.244 | 0.257 | 0.002 |
| 2024 | 25 | 150 | 0.287 | 0.299 | 0.272 | 0.283 | 0.002 |
| 2025 | 15 | 499 | 0.259 | 0.257 | 0.247 | 0.247 | 0.002 |
| 2025 | 20 | 255 | 0.303 | 0.235 | 0.291 | 0.229 | 0.002 |
| 2025 | 25 | 128 | 0.310 | 0.290 | 0.296 | 0.271 | 0.002 |

## Partial pooling

Sites in the early window truly differ by about 6.0 points of excess (between-site sd), against a median sampling sd of 8.4 points for one site's own estimate. So a typical site keeps 34% of its deviation from the mean, ranging from 25% to 67%.

- Pooled early excess predicts late excess at **0.2445** (p = 0.0005), against **0.2565** for raw injury rates pooled the same way.
- Across 8 split-and-threshold combinations, pooling improves the model's ordering in 0 and the pooled model beats the pooled naive ordering in 3.
- The top 50 by pooled excess: 72% still above expectation against a 58% base rate.
- Their pooled early excess was +6.1 points and their late excess +5.6, retaining 91%. A calibrated pooled estimate would retain about all of it; well under that means it was not pulled hard enough.

## Noise floor

Everything above rescored under 5 model seeds. Only the early-stopping holdout changes between them, so any difference smaller than this spread is not a difference.

| Predictor | Mean | sd | Range |
|---|---|---|---|
| model excess | 0.253 | 0.006 | 0.245 to 0.260 |
| model excess, pooled | 0.250 | 0.006 | 0.242 to 0.257 |
| model excess, lower 95% | 0.244 | 0.004 | 0.237 to 0.248 |
| observed injury rate | 0.260 | 0.006 | 0.250 to 0.267 |
| observed injury rate, pooled | 0.256 | 0.006 | 0.247 to 0.263 |
| crash count | 0.001 | 0.003 | -0.002 to 0.005 |

| Comparison | Mean difference | sd | Wins |
|---|---|---|---|
| pooling, model | -0.0032 | 0.0008 | 0 of 5 |
| model vs naive, pooled | -0.0067 | 0.0047 | 0 of 5 |
| model vs naive, raw | -0.0067 | 0.0045 | 0 of 5 |

## What a visit to the top of the list would have found

- Of the top 50 by the early ranking, **74%** were still above expectation in the later window, against a base rate of 58% (1.27x lift).
- Their mean late excess was +5.2 points, against +1.8 for the rest.

## Regression to the mean

The top 50 sites averaged +15.0 points of excess in the early window and +5.2 in the later one, retaining 34%. Some shrinkage is arithmetic rather than failure: ranking on a noisy estimate selects sites whose noise ran high. The permutation null above is what separates the two.
