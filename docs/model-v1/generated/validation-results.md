# Model v1 Validation Results

Each validation episode starts at a neighborhood's first observed purchase and covers
the next 365 days. Every market purchase in that period is
scored as candidate versus all then-available incumbents. A single entrant intercept is
calibrated on the inner episodes for both the covariate model and the no-covariate
benchmark; coefficients and the intercept are then frozen for each outer year.

Episodes, rather than transactions, receive equal weight. Nested outer predictions use
only earlier entry years. This is internal temporal validation; there is no untouched
external cohort.

## Final candidate comparison

| spec_id | episodes | market_transactions | candidate_transactions | mean_loss | loss_sd | loss_se | mean_delta_loss | mean_observed_share | mean_predicted_share | entry_intercept | complexity | base_core_id | extension_feature | selected_core | selected_model |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| core_nonspatial__plus__jobs_group_industrial_20_2025_scaled | 42 | 61798 | 3367 | 0.15377 | 0.24039 | 0.037094 | -0.056617 | 0.052534 | 0.052534 | 0.83053 | 5 | core_nonspatial | jobs_group_industrial_20_2025_scaled | True | False |
| core_nonspatial__plus__log_logistics_cluster_gravity_inv_sq | 42 | 61798 | 3367 | 0.15414 | 0.24154 | 0.037271 | -0.056244 | 0.052534 | 0.052534 | 0.8872 | 5 | core_nonspatial | log_logistics_cluster_gravity_inv_sq | True | False |
| core_nonspatial__plus__log_mfg_cluster_gravity_inv_sq | 42 | 61798 | 3367 | 0.1543 | 0.24064 | 0.037131 | -0.056085 | 0.052534 | 0.052534 | 0.84213 | 5 | core_nonspatial | log_mfg_cluster_gravity_inv_sq | True | False |
| core_nonspatial__plus__jobs_group_all_20_2025_scaled | 42 | 61798 | 3367 | 0.15554 | 0.24332 | 0.037545 | -0.054844 | 0.052534 | 0.052534 | 0.81713 | 5 | core_nonspatial | jobs_group_all_20_2025_scaled | True | False |
| core_nonspatial__plus__jobs_group_commerce_20_2025_scaled | 42 | 61798 | 3367 | 0.1556 | 0.24325 | 0.037534 | -0.054787 | 0.052534 | 0.052534 | 0.80051 | 5 | core_nonspatial | jobs_group_commerce_20_2025_scaled | True | False |
| core_nonspatial__plus__jobs_group_industrial_10_2025_scaled | 42 | 61798 | 3367 | 0.15708 | 0.24542 | 0.037869 | -0.053309 | 0.052534 | 0.052534 | 0.82961 | 5 | core_nonspatial | jobs_group_industrial_10_2025_scaled | True | False |
| core_nonspatial__plus__logistics_distance_nearest_cluster_km_scaled | 42 | 61798 | 3367 | 0.15744 | 0.24652 | 0.038039 | -0.052948 | 0.052534 | 0.052534 | 0.86603 | 5 | core_nonspatial | logistics_distance_nearest_cluster_km_scaled | True | False |
| core_nonspatial__plus__jobs_group_services_20_2025_scaled | 42 | 61798 | 3367 | 0.1583 | 0.24795 | 0.03826 | -0.052086 | 0.052534 | 0.052534 | 0.81826 | 5 | core_nonspatial | jobs_group_services_20_2025_scaled | True | False |
| core_nonspatial__plus__log_logistics_jobs_within_2km | 42 | 61798 | 3367 | 0.15954 | 0.24519 | 0.037834 | -0.050844 | 0.052534 | 0.052534 | 0.84416 | 5 | core_nonspatial | log_logistics_jobs_within_2km | True | False |
| core_nonspatial__plus__mfg_distance_nearest_cluster_km_scaled | 42 | 61798 | 3367 | 0.1611 | 0.25709 | 0.039669 | -0.049281 | 0.052534 | 0.052534 | 0.85448 | 5 | core_nonspatial | mfg_distance_nearest_cluster_km_scaled | True | False |
| core_nonspatial | 42 | 61798 | 3367 | 0.16122 | 0.24561 | 0.037898 | -0.04916 | 0.052534 | 0.052534 | 0.76824 | 4 | core_nonspatial |  | True | True |
| core_nonspatial__plus__jobs_group_all_10_2025_scaled | 42 | 61798 | 3367 | 0.16243 | 0.24865 | 0.038368 | -0.047952 | 0.052534 | 0.052534 | 0.81535 | 5 | core_nonspatial | jobs_group_all_10_2025_scaled | True | False |
| core_nonspatial__plus__jobs_group_commerce_10_2025_scaled | 42 | 61798 | 3367 | 0.16401 | 0.2483 | 0.038314 | -0.046371 | 0.052534 | 0.052534 | 0.78905 | 5 | core_nonspatial | jobs_group_commerce_10_2025_scaled | True | False |
| calibrated_entry_benchmark | 42 | 61798 | 3367 | 0.21039 | 0.30595 | 0.047209 | 0 | 0.052534 | 0.052534 | 0.54776 | 0 | calibrated_entry_benchmark |  | False | False |

![Model comparison](../../../artifacts/model_v1/figures/model-comparison.svg)

## Nested selections

| outer_year | inner_years | selected_core_id | selected_spec_id | extension_feature | entry_intercept | benchmark_entry_intercept | outer_episodes |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 2023 | [2021, 2022] | core_nonspatial | core_nonspatial |  | 0.85093 | 0.80874 | 12 |
| 2024 | [2021, 2022, 2023] | core_nonspatial | core_nonspatial |  | 0.75854 | 0.68754 | 6 |

## Nested predictions

Mean loss difference versus benchmark: `-0.0509`.
The one-sided 90% bootstrap upper bound is
`-0.0327`.

Negative differences favor the covariate model. The benchmark uses the same available
incumbent sets and calibrates only a common entrant intercept; it has no neighborhood
covariates.

![Nested validation](../../../artifacts/model_v1/figures/nested-validation.svg)
