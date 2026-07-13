# Model v1 Analysis

**Result:** `usable`. The scorer is enabled.

Selected specification: `core_nonspatial`.

The final model contains 4 deployable
neighborhood covariates. Its final entrant intercept, recalibrated after Biogeme
estimation, is `0.7445`.

## Gate dashboard

| gate_id | gate | status | evidence |
| --- | --- | --- | --- |
| G00 | objective_contract | passed | cold-start relative site utility |
| G01 | portable_feature_contract | passed | 4 selected portable features |
| G02 | trailing_choice_set | passed | 8,135 retained purchase occasions |
| G03 | complete_entry_episode_contract | passed | 42 complete 365-day episodes |
| G04 | core_selection | passed | core_nonspatial |
| G05 | extension_selection | passed | no extension retained |
| G06 | robustness_and_estimator_checks | passed | median rank correlation=0.964; stationarity=0.00079; gradient diff=0.00042; Hessian diff=0.00032 |
| G07 | nested_internal_validation | passed | mean delta=-0.0509; 90% upper=-0.0327; episodes=18 |
| G08 | publication | passed | usable scorer |

## Final coefficients

| parameter_name | feature | coefficient | robust_se | robust_t | robust_p |
| --- | --- | --- | --- | --- | --- |
| b_accessibility_services_scaled | accessibility_services_scaled | 0.026159 | 0.011686 | 2.2385 | 0.025186 |
| b_travel_time_city_center_scaled | travel_time_city_center_scaled | 0.74803 | 0.04021 | 18.603 | 0 |
| b_travel_time_nearest_crossing_scaled | travel_time_nearest_crossing_scaled | -0.067114 | 0.045542 | -1.4737 | 0.14057 |
| b_access_is_restricted | access_is_restricted | -0.50827 | 0.04005 | -12.691 | 0 |
| b_log_active_sales_12m | log_active_sales_12m | 0.49423 | 0.0099094 | 49.875 | 0 |
| b_log_built_area_ha | log_built_area_ha | -0.57081 | 0.021356 | -26.729 | 0 |

![Portable coefficients](../../../artifacts/model_v1/figures/portable-coefficients.svg)

## Portable-covariate interpretation

| feature | raw_source | scale_denominator | coefficient | ci_lower | ci_upper | direction | interval_result |
| --- | --- | --- | --- | --- | --- | --- | --- |
| accessibility_services_scaled | accessibility_services | 0.05 | 0.026159 | 0.0069375 | 0.04538 | positive conditional association | 90% interval excludes zero |
| travel_time_city_center_scaled | travel_time_city_center | 200 | 0.74803 | 0.68189 | 0.81417 | positive conditional association | 90% interval excludes zero |
| travel_time_nearest_crossing_scaled | min(travel_time_crossing_west, travel_time_crossing_east) | 200 | -0.067114 | -0.14202 | 0.007796 | negative conditional association | 90% interval overlaps zero |
| access_is_restricted | access | 1 | -0.50827 | -0.57415 | -0.4424 | negative conditional association | 90% interval excludes zero |

The selected core beats the calibrated no-covariate entrant benchmark in nested
internal validation. No extension survives the one-standard-error preference for a
parsimonious model. Mean predicted entry share equals mean observed entry share by
construction because each specification calibrates a common entrant intercept; model
evidence comes from lower episode-level loss, not that calibration identity.

## Reference-neighborhood utility

![Utility distribution](../../../artifacts/model_v1/figures/utility-distribution.svg)

![Utility map](../../../artifacts/model_v1/figures/utility-map.svg)

Coefficients and scores are conditional associations in the observed social-housing
choice environment. They are not causal household preferences. The standardized entry
probability compares a candidate with the frozen observed-neighborhood reference
universe under equal static exposure; it is not a sales or market-share forecast.
