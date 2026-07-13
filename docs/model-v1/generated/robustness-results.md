# Model v1 Robustness Results

Median rank correlation against the 365-day specification:
`nan`.

## Rank correlations

| specification | trailing_365d | trailing_180d | trailing_730d | trailing_365d_no_built | exclude_top_5 |
| --- | --- | --- | --- | --- | --- |
| trailing_365d |  |  |  |  |  |
| trailing_180d |  |  |  |  |  |
| trailing_730d |  |  |  |  |  |
| trailing_365d_no_built |  |  |  |  |  |
| exclude_top_5 |  |  |  |  |  |

![Robustness correlations](../../../artifacts/model_v1/figures/robustness-correlations.svg)

## Fast estimator and Biogeme agreement

| quantity | fast_value | biogeme_value | absolute_difference | within_tolerance |
| --- | --- | --- | --- | --- |
| log_active_sales_12m | 0.72098 | 0.72098 | 1.5983e-08 | True |
| log_built_area_ha | -0.32687 | -0.32687 | 4.2548e-08 | True |
| final_log_likelihood | -19388 | -19388 | 7.276e-12 | True |

## Derivative check

| spec_id | check_completed | max_abs_gradient_error | max_abs_hessian_error | error |
| --- | --- | --- | --- | --- |
| supply_benchmark | True | 3.7673e-06 | 0.00024506 |  |
