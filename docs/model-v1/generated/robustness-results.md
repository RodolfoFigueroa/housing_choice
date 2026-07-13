# Model v1 Robustness Results

Median rank correlation against the 365-day specification:
`0.964`.

## Rank correlations

| specification | trailing_365d | trailing_180d | trailing_730d | trailing_365d_no_built | exclude_top_5 |
| --- | --- | --- | --- | --- | --- |
| trailing_365d | 1 | 0.9708 | 0.97354 | 0.92951 | 0.95693 |
| trailing_180d | 0.9708 | 1 | 0.9036 | 0.95001 | 0.9612 |
| trailing_730d | 0.97354 | 0.9036 | 1 | 0.87483 | 0.90109 |
| trailing_365d_no_built | 0.92951 | 0.95001 | 0.87483 | 1 | 0.87392 |
| exclude_top_5 | 0.95693 | 0.9612 | 0.90109 | 0.87392 | 1 |

![Robustness correlations](../../../artifacts/model_v1/figures/robustness-correlations.svg)

## Fast estimator and Biogeme agreement

| quantity | fast_value | biogeme_value | absolute_difference | within_tolerance |
| --- | --- | --- | --- | --- |
| accessibility_services_scaled | 0.026159 | 0.026159 | 1.7942e-07 | True |
| travel_time_city_center_scaled | 0.74803 | 0.74803 | 8.4647e-07 | True |
| travel_time_nearest_crossing_scaled | -0.067114 | -0.067114 | 3.317e-07 | True |
| access_is_restricted | -0.50827 | -0.50827 | 1.0088e-06 | True |
| log_active_sales_12m | 0.49423 | 0.49423 | 2.3896e-07 | True |
| log_built_area_ha | -0.57081 | -0.57081 | 6.8034e-07 | True |
| final_log_likelihood | -18616 | -18616 | 3.9181e-09 | True |

## Derivative check

| spec_id | check_completed | max_abs_analytical_gradient | max_abs_gradient_error | max_abs_hessian_error | error |
| --- | --- | --- | --- | --- | --- |
| core_nonspatial | True | 0.00079006 | 0.00041923 | 0.00031938 |  |
