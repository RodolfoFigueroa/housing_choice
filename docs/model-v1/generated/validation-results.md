# Model v1 Validation Results

The final specification is selected with rolling launch cohorts. Nested outer
predictions use only earlier years; there is no untouched final cohort.

## Final candidate comparison

| spec_id | developments | mean_loss | loss_sd | mean_delta_loss | mean_percentile | top_quartile_rate | loss_se | complexity | base_core_id | extension_feature | selected_core | selected_model |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| supply_benchmark | 47 | 3.5365 | 0.29074 | 0 | 0.5 | 0 | 0.042409 | 0 | supply_benchmark |  | False | True |
| core_nonspatial | 47 | 4.2021 | 1.2677 | 0.66565 | 0.49594 | 0.21277 | 0.18492 | 4 | core_nonspatial |  | True | False |
| core_nonspatial__plus__jobs_group_services_10_2025_scaled | 47 | 4.2416 | 1.3573 | 0.7051 | 0.5146 | 0.21277 | 0.19798 | 5 | core_nonspatial | jobs_group_services_10_2025_scaled | True | False |
| core_nonspatial__plus__jobs_group_commerce_10_2025_scaled | 47 | 4.4001 | 1.4934 | 0.86363 | 0.4884 | 0.23404 | 0.21783 | 5 | core_nonspatial | jobs_group_commerce_10_2025_scaled | True | False |
| core_nonspatial__plus__log_logistics_jobs_within_2km | 47 | 4.4589 | 1.4626 | 0.92245 | 0.45205 | 0.21277 | 0.21334 | 5 | core_nonspatial | log_logistics_jobs_within_2km | True | False |
| core_nonspatial__plus__mfg_distance_nearest_cluster_km_scaled | 47 | 4.461 | 1.3774 | 0.92455 | 0.48031 | 0.23404 | 0.20091 | 5 | core_nonspatial | mfg_distance_nearest_cluster_km_scaled | True | False |
| core_nonspatial__plus__jobs_group_all_10_2025_scaled | 47 | 4.5086 | 1.5563 | 0.9721 | 0.47384 | 0.23404 | 0.22701 | 5 | core_nonspatial | jobs_group_all_10_2025_scaled | True | False |
| core_nonspatial__plus__jobs_group_commerce_20_2025_scaled | 47 | 4.5161 | 1.5304 | 0.97958 | 0.47736 | 0.19149 | 0.22323 | 5 | core_nonspatial | jobs_group_commerce_20_2025_scaled | True | False |
| core_nonspatial__plus__jobs_group_services_20_2025_scaled | 47 | 4.5327 | 1.544 | 0.99622 | 0.47205 | 0.19149 | 0.22521 | 5 | core_nonspatial | jobs_group_services_20_2025_scaled | True | False |
| core_nonspatial__plus__log_mfg_cluster_gravity_inv_sq | 47 | 4.533 | 1.3867 | 0.99648 | 0.46092 | 0.19149 | 0.20226 | 5 | core_nonspatial | log_mfg_cluster_gravity_inv_sq | True | False |
| core_nonspatial__plus__logistics_distance_nearest_cluster_km_scaled | 47 | 4.5384 | 1.4381 | 1.002 | 0.46225 | 0.19149 | 0.20977 | 5 | core_nonspatial | logistics_distance_nearest_cluster_km_scaled | True | False |
| core_nonspatial__plus__jobs_group_all_20_2025_scaled | 47 | 4.551 | 1.5486 | 1.0145 | 0.47152 | 0.23404 | 0.22589 | 5 | core_nonspatial | jobs_group_all_20_2025_scaled | True | False |
| core_nonspatial__plus__jobs_group_industrial_20_2025_scaled | 47 | 4.5971 | 1.5715 | 1.0607 | 0.46318 | 0.23404 | 0.22922 | 5 | core_nonspatial | jobs_group_industrial_20_2025_scaled | True | False |
| core_nonspatial__plus__jobs_group_industrial_10_2025_scaled | 47 | 4.6538 | 1.6392 | 1.1173 | 0.45349 | 0.21277 | 0.2391 | 5 | core_nonspatial | jobs_group_industrial_10_2025_scaled | True | False |
| core_nonspatial__plus__log_logistics_cluster_gravity_inv_sq | 47 | 4.7791 | 1.6976 | 1.2426 | 0.42622 | 0.19149 | 0.24762 | 5 | core_nonspatial | log_logistics_cluster_gravity_inv_sq | True | False |

![Model comparison](../../../artifacts/model_v1/figures/model-comparison.svg)

## Nested selections

| outer_year | inner_years | selected_core_id | selected_spec_id | extension_feature | outer_developments |
| --- | --- | --- | --- | --- | --- |
| 2023 | [2021, 2022] | core_nonspatial | supply_benchmark |  | 12 |
| 2024 | [2021, 2022, 2023] | core_nonspatial | supply_benchmark |  | 8 |
| 2025 | [2021, 2022, 2023, 2024] | core_nonspatial | supply_benchmark |  | 3 |

## Nested predictions

Mean loss difference versus benchmark: `0.0000`.
The one-sided 90% bootstrap upper bound is
`0.0000`.

![Nested validation](../../../artifacts/model_v1/figures/nested-validation.svg)
