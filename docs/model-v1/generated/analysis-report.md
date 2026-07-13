# Model v1 Analysis

**Result:** `failed`. The scorer is disabled because at least one required gate failed.

Selected specification: `supply_benchmark`.

## Gate dashboard

| gate_id | gate | status | evidence |
| --- | --- | --- | --- |
| G00 | objective_contract | passed | cold-start relative site utility |
| G01 | portable_feature_contract | not_evaluable | benchmark selected; no portable features to score |
| G02 | trailing_choice_set | passed | 8,137 matched transactions |
| G03 | rolling_validation_contract | passed | 47 post-2020 launches |
| G04 | core_selection | passed | core_nonspatial |
| G05 | extension_selection | passed | no extension retained |
| G06 | robustness_and_estimator_checks | not_evaluable | portable rank stability is undefined for the benchmark |
| G07 | nested_internal_validation | failed | mean delta=0.0000; 90% upper=0.0000 |
| G08 | publication | failed | failed research artifact |

## Final coefficients

| parameter_name | feature | coefficient | robust_se | robust_t | robust_p |
| --- | --- | --- | --- | --- | --- |
| b_log_active_sales_12m | log_active_sales_12m | 0.72098 | 0.0062747 | 114.9 | 0 |
| b_log_built_area_ha | log_built_area_ha | -0.32687 | 0.016233 | -20.137 | 0 |



## Reference-neighborhood utility

![Utility distribution](../../../artifacts/model_v1/figures/utility-distribution.svg)

![Utility map](../../../artifacts/model_v1/figures/utility-map.svg)

Coefficients and scores are conditional associations in the observed social-housing
choice environment. They are not causal household preferences.
