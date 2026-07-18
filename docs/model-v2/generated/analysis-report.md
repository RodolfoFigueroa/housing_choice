# Model v2 analysis report

Status: **usable**<br>
Selected specification: `job__total_20`<br>
Ridge penalty: `0.01`

The selected constrained model has mean 2023-2024 episode loss
`0.152463` and model-minus-benchmark loss
`-0.055437` over `18` complete entry
episodes. This cohort selected the family and is not an untouched external validation
sample.

## Result

The production utility is the sum of an interpretable attribute component and an
unconstrained quadratic spatial adjustment. Active sales and built area are absent from
utility. Coefficients are associational and subject to preregistered nonnegative
behavioral bounds.

## Warnings

- **employment_block_at_boundary:** all selected employment coefficients are zero
- **unconstrained_sign_conflict:** desirability_services, desirability_city_center, desirability_nearest_crossing, access_is_restricted, desirability_jobs_all_20
- **bootstrap_boundary_instability:** desirability_services, desirability_city_center, desirability_nearest_crossing, desirability_jobs_all_20

## Figures

- [Regularization tuning](../../../artifacts/model_v2/figures/lambda-selection.svg)
- [Candidate comparison](../../../artifacts/model_v2/figures/model-comparison.svg)
- [Coefficients](../../../artifacts/model_v2/figures/coefficients.svg)
- [Utility decomposition](../../../artifacts/model_v2/figures/utility-decomposition.svg)
- [Utility map](../../../artifacts/model_v2/figures/utility-map.svg)
- [Partial effects](../../../artifacts/model_v2/figures/partial-effects.svg)
