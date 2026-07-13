# Model v1 Model Card

## Status

`failed` — The scorer is disabled because at least one required gate failed.

## Intended use

Compare the portable site utility of potential neighborhood developments under
standardized supply assumptions. The output is relative utility, not a forecast of
sales, market share, absorption, price, or household-specific demand.

## Specification

- Selected model: `supply_benchmark`
- Portable features: `none`
- Nuisance features: `log_active_sales_12m, log_built_area_ha`
- Availability: strict trailing 365-day observed activity
- Validation: nested rolling launch validation with no untouched final cohort

## Gates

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

## Limitations

- Most static covariates are measured in 2025, even for earlier purchases.
- Transactions do not provide household attributes, prices by alternative, listings,
  inventory, or planned unit counts.
- Observed launches provide no negative examples of candidate sites that were never
  developed.
- The multinomial logit retains the IIA assumption.
- Results are associational and may reflect developer and agency placement decisions.
