# Model v1 Model Card

## Status

`usable` — The scorer is enabled.

## Intended use

Compare potential neighborhood developments using covariate-driven relative utility.
The scorer also reports a calibrated candidate-vs-reference probability against the
frozen observed-neighborhood universe under equal static exposure. These outputs rank
sites and support scenario comparison; they do not forecast sales, market share,
absorption, price, or household-specific demand.

## Specification

- Selected model: `core_nonspatial`
- Portable features: `accessibility_services_scaled, travel_time_city_center_scaled, travel_time_nearest_crossing_scaled, access_is_restricted`
- Nuisance features: `log_active_sales_12m, log_built_area_ha`
- Final entrant intercept: `0.74450`
- Availability: strict trailing 365-day observed activity
- Entry evaluation: candidate versus available incumbents for a fixed
  365-day follow-up
- Validation: nested rolling entry-episode validation with no untouched external cohort

## Gates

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

## Limitations

- Most static covariates are measured in 2025, even for earlier purchases.
- Transactions do not provide household attributes, prices by alternative, listings,
  inventory, or planned unit counts.
- First observed purchase dates are proxies for entry dates; construction and formal
  sales-launch dates are unavailable.
- Candidate sites that were never developed are not observed.
- Right-censored entries are excluded, and only 18
  episodes are available in the nested outer validation.
- The multinomial logit retains the IIA assumption.
- Results are associational and may reflect developer and agency placement decisions.
- Reported confidence intervals include coefficient covariance but not uncertainty in
  the calibrated entrant intercept or the data-generating process.
