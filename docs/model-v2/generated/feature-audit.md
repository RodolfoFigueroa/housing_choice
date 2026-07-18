# Model v2 frozen feature audit

| source_column | model_column | family | role | transform | scale_denominator | eligible | reason | prepared_source_column | v2_role | v2_model_columns | v2_reason |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| name_detail | None | identifier | exclude | not a model covariate | nan | False | identifier or geometry | None | excluded |  | identifier or geometry |
| name | None | identifier | exclude | not a model covariate | nan | False | identifier or geometry | None | excluded |  | identifier or geometry |
| access | access_is_restricted | access | control | LIBRE=0, RESTRINGIDO=1 | 1.0 | True | binary access control | access_is_restricted | eligible_candidate | access_is_restricted | included in a preregistered v2 family |
| jobs_all_10_2025 | jobs_all_10_2025_scaled | job_accessibility | job_screen | divide by 20000 jobs | 20000.0 | True | candidate job accessibility | jobs_all_10_2025_scaled | eligible_candidate | desirability_jobs_all_10 | included in a preregistered v2 family |
| jobs_all_20_2025 | jobs_all_20_2025_scaled | job_accessibility | job_screen | divide by 50000 jobs | 50000.0 | True | candidate job accessibility | jobs_all_20_2025_scaled | eligible_candidate | desirability_jobs_all_20 | included in a preregistered v2 family |
| jobs_manufacture_10_2025 | jobs_manufacture_10_2025_scaled | job_accessibility | job_screen | divide by 5000 jobs | 5000.0 | True | candidate job accessibility | jobs_manufacture_10_2025_scaled | eligible_candidate | desirability_jobs_manufacture_10 | included in a preregistered v2 family |
| jobs_manufacture_20_2025 | jobs_manufacture_20_2025_scaled | job_accessibility | job_screen | divide by 10000 jobs | 10000.0 | True | candidate job accessibility | jobs_manufacture_20_2025_scaled | eligible_candidate | desirability_jobs_manufacture_20 | included in a preregistered v2 family |
| jobs_construction_10_2025 | jobs_construction_10_2025_scaled | job_accessibility | job_screen | divide by 500 jobs | 500.0 | True | candidate job accessibility | jobs_construction_10_2025_scaled | eligible_candidate | desirability_jobs_construction_10 | included in a preregistered v2 family |
| jobs_construction_20_2025 | jobs_construction_20_2025_scaled | job_accessibility | job_screen | divide by 1000 jobs | 1000.0 | True | candidate job accessibility | jobs_construction_20_2025_scaled | eligible_candidate | desirability_jobs_construction_20 | included in a preregistered v2 family |
| jobs_logistics_10_2025 | jobs_logistics_10_2025_scaled | job_accessibility | job_screen | divide by 1000 jobs | 1000.0 | True | candidate job accessibility | jobs_logistics_10_2025_scaled | eligible_candidate | desirability_jobs_logistics_10 | included in a preregistered v2 family |
| jobs_logistics_20_2025 | jobs_logistics_20_2025_scaled | job_accessibility | job_screen | divide by 2000 jobs | 2000.0 | True | candidate job accessibility | jobs_logistics_20_2025_scaled | eligible_candidate | desirability_jobs_logistics_20 | included in a preregistered v2 family |
| jobs_commerce_10_2025 | jobs_commerce_10_2025_scaled | job_accessibility | job_screen | divide by 5000 jobs | 5000.0 | True | candidate job accessibility | jobs_commerce_10_2025_scaled | eligible_candidate | desirability_jobs_commerce_10 | included in a preregistered v2 family |
| jobs_commerce_20_2025 | jobs_commerce_20_2025_scaled | job_accessibility | job_screen | divide by 10000 jobs | 10000.0 | True | candidate job accessibility | jobs_commerce_20_2025_scaled | eligible_candidate | desirability_jobs_commerce_20 | included in a preregistered v2 family |
| jobs_business_services_10_2025 | jobs_business_services_10_2025_scaled | job_accessibility | job_screen | divide by 2000 jobs | 2000.0 | True | candidate job accessibility | jobs_business_services_10_2025_scaled | eligible_candidate | desirability_jobs_business_services_10 | included in a preregistered v2 family |
| jobs_business_services_20_2025 | jobs_business_services_20_2025_scaled | job_accessibility | job_screen | divide by 5000 jobs | 5000.0 | True | candidate job accessibility | jobs_business_services_20_2025_scaled | eligible_candidate | desirability_jobs_business_services_20 | included in a preregistered v2 family |
| jobs_care_education_health_10_2025 | jobs_care_education_health_10_2025_scaled | job_accessibility | job_screen | divide by 5000 jobs | 5000.0 | True | candidate job accessibility | jobs_care_education_health_10_2025_scaled | eligible_candidate | desirability_jobs_care_education_health_10 | included in a preregistered v2 family |
| jobs_care_education_health_20_2025 | jobs_care_education_health_20_2025_scaled | job_accessibility | job_screen | divide by 5000 jobs | 5000.0 | True | candidate job accessibility | jobs_care_education_health_20_2025_scaled | eligible_candidate | desirability_jobs_care_education_health_20 | included in a preregistered v2 family |
| jobs_local_services_10_2025 | jobs_local_services_10_2025_scaled | job_accessibility | job_screen | divide by 5000 jobs | 5000.0 | True | candidate job accessibility | jobs_local_services_10_2025_scaled | eligible_candidate | desirability_jobs_local_services_10 | included in a preregistered v2 family |
| jobs_local_services_20_2025 | jobs_local_services_20_2025_scaled | job_accessibility | job_screen | divide by 10000 jobs | 10000.0 | True | candidate job accessibility | jobs_local_services_20_2025_scaled | eligible_candidate | desirability_jobs_local_services_20 | included in a preregistered v2 family |
| jobs_public_admin_10_2025 | jobs_public_admin_10_2025_scaled | job_accessibility | exclude | zero variance | nan | False | zero variance | jobs_public_admin_10_2025_scaled | excluded |  | zero variance |
| jobs_public_admin_20_2025 | jobs_public_admin_20_2025_scaled | job_accessibility | exclude | zero variance | nan | False | zero variance | jobs_public_admin_20_2025_scaled | excluded |  | zero variance |
| travel_time_city_center | travel_time_city_center_scaled | travel_time | control | divide by 200 seconds | 200.0 | True | centrality control | travel_time_city_center_scaled | eligible_candidate | desirability_city_center | included in a preregistered v2 family |
| travel_time_crossing_west | None | travel_time | helper | combined into nearest crossing time | nan | False | raw crossing helper | None | excluded |  | raw crossing helper |
| travel_time_crossing_east | None | travel_time | helper | combined into nearest crossing time | nan | False | raw crossing helper | None | excluded |  | raw crossing helper |
| accessibility_services | accessibility_services_scaled | service_accessibility | control | divide by 0.05 | 0.05 | True | service accessibility control | accessibility_services_scaled | eligible_candidate | desirability_services | included in a preregistered v2 family |
| built_area_2020 | log_built_area_ha | built_area_history | transaction_varying | log1p(area_m2 / 10000) by purchase year | nan | True | dynamic supply proxy | log_built_area_ha | excluded |  | dynamic supply proxy |
| built_area_2021 | log_built_area_ha | built_area_history | transaction_varying | log1p(area_m2 / 10000) by purchase year | nan | True | dynamic supply proxy | log_built_area_ha | excluded |  | dynamic supply proxy |
| built_area_2022 | log_built_area_ha | built_area_history | transaction_varying | log1p(area_m2 / 10000) by purchase year | nan | True | dynamic supply proxy | log_built_area_ha | excluded |  | dynamic supply proxy |
| built_area_2023 | log_built_area_ha | built_area_history | transaction_varying | log1p(area_m2 / 10000) by purchase year | nan | True | dynamic supply proxy | log_built_area_ha | excluded |  | dynamic supply proxy |
| built_area_2024 | log_built_area_ha | built_area_history | transaction_varying | log1p(area_m2 / 10000) by purchase year | nan | True | dynamic supply proxy | log_built_area_ha | excluded |  | dynamic supply proxy |
| built_area_2025 | log_built_area_ha | built_area_history | transaction_varying | log1p(area_m2 / 10000) by purchase year | nan | True | dynamic supply proxy | log_built_area_ha | excluded |  | dynamic supply proxy |
| nearest_mfg_cluster_id | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_mfg_cluster_rank | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_mfg_cluster_jobs | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_mfg_cluster_businesses | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_mfg_cluster_jobs_per_km2 | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_mfg_cluster_area_km2 | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| distance_to_mfg_cluster_boundary_m | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| distance_to_mfg_cluster_centroid_m | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_distance_nearest_cluster_km | mfg_distance_nearest_cluster_km_scaled | manufacturing_cluster | mfg_screen | divide by 0.5 km | 0.5 | True | selected interpretable cluster exposure | mfg_distance_nearest_cluster_km_scaled | eligible_candidate | desirability_mfg_cluster_proximity | included in a preregistered v2 family |
| mfg_distance_nearest_cluster_centroid_km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| intersects_mfg_cluster | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| within_500m_of_mfg_cluster | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| within_1km_of_mfg_cluster | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| within_2km_of_mfg_cluster | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_cluster_gravity_inv_sq | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_cluster_gravity_exp_2km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| log_mfg_cluster_gravity_inv_sq | log_mfg_cluster_gravity_inv_sq | manufacturing_cluster | mfg_screen | already log scaled | 1.0 | True | selected interpretable cluster exposure | log_mfg_cluster_gravity_inv_sq | eligible_candidate | desirability_mfg_cluster_gravity | included in a preregistered v2 family |
| log_mfg_cluster_gravity_exp_2km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_clusters_within_500m | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_jobs_within_500m | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| log_mfg_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| mfg_largest_cluster_jobs_within_500m | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_clusters_within_1km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_jobs_within_1km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| log_mfg_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| mfg_largest_cluster_jobs_within_1km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_clusters_within_2km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_jobs_within_2km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| log_mfg_jobs_within_2km | log_mfg_jobs_within_2km | manufacturing_cluster | mfg_screen | already log scaled | 1.0 | True | selected interpretable cluster exposure | log_mfg_jobs_within_2km | eligible_candidate | desirability_mfg_jobs_within_2km | included in a preregistered v2 family |
| mfg_largest_cluster_jobs_within_2km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_clusters_within_5km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| mfg_jobs_within_5km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| log_mfg_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| mfg_largest_cluster_jobs_within_5km | None | manufacturing_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_construction_cluster_id | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_construction_cluster_rank | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_construction_cluster_jobs | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_construction_cluster_businesses | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_construction_cluster_jobs_per_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_construction_cluster_area_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_construction_cluster_boundary_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_construction_cluster_centroid_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_distance_nearest_cluster_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_distance_nearest_cluster_centroid_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| intersects_construction_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_500m_of_construction_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_1km_of_construction_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_2km_of_construction_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_construction_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_construction_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_clusters_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_construction_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_largest_cluster_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_clusters_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_construction_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_largest_cluster_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_clusters_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_construction_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_largest_cluster_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_clusters_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_construction_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| construction_largest_cluster_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_logistics_cluster_id | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_logistics_cluster_rank | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_logistics_cluster_jobs | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_logistics_cluster_businesses | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_logistics_cluster_jobs_per_km2 | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_logistics_cluster_area_km2 | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| distance_to_logistics_cluster_boundary_m | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| distance_to_logistics_cluster_centroid_m | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_distance_nearest_cluster_km | logistics_distance_nearest_cluster_km_scaled | logistics_cluster | logistics_screen | divide by 1 km | 1.0 | True | selected interpretable cluster exposure | logistics_distance_nearest_cluster_km_scaled | eligible_candidate | desirability_logistics_cluster_proximity | included in a preregistered v2 family |
| logistics_distance_nearest_cluster_centroid_km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| intersects_logistics_cluster | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| within_500m_of_logistics_cluster | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| within_1km_of_logistics_cluster | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| within_2km_of_logistics_cluster | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_cluster_gravity_inv_sq | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_cluster_gravity_exp_2km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| log_logistics_cluster_gravity_inv_sq | log_logistics_cluster_gravity_inv_sq | logistics_cluster | logistics_screen | already log scaled | 1.0 | True | selected interpretable cluster exposure | log_logistics_cluster_gravity_inv_sq | eligible_candidate | desirability_logistics_cluster_gravity | included in a preregistered v2 family |
| log_logistics_cluster_gravity_exp_2km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_clusters_within_500m | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_jobs_within_500m | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| log_logistics_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| logistics_largest_cluster_jobs_within_500m | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_clusters_within_1km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_jobs_within_1km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| log_logistics_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| logistics_largest_cluster_jobs_within_1km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_clusters_within_2km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_jobs_within_2km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| log_logistics_jobs_within_2km | log_logistics_jobs_within_2km | logistics_cluster | logistics_screen | already log scaled | 1.0 | True | selected interpretable cluster exposure | log_logistics_jobs_within_2km | eligible_candidate | desirability_logistics_jobs_within_2km | included in a preregistered v2 family |
| logistics_largest_cluster_jobs_within_2km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_clusters_within_5km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| logistics_jobs_within_5km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| log_logistics_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| logistics_largest_cluster_jobs_within_5km | None | logistics_cluster | available_not_screened | not used in v1 model specs | nan | False | kept out to avoid over-specified cluster models | None | excluded |  | kept out to avoid over-specified cluster models |
| nearest_commerce_cluster_id | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_commerce_cluster_rank | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_commerce_cluster_jobs | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_commerce_cluster_businesses | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_commerce_cluster_jobs_per_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_commerce_cluster_area_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_commerce_cluster_boundary_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_commerce_cluster_centroid_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_distance_nearest_cluster_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_distance_nearest_cluster_centroid_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| intersects_commerce_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_500m_of_commerce_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_1km_of_commerce_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_2km_of_commerce_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_commerce_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_commerce_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_clusters_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_commerce_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_largest_cluster_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_clusters_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_commerce_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_largest_cluster_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_clusters_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_commerce_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_largest_cluster_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_clusters_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_commerce_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| commerce_largest_cluster_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_business_services_cluster_id | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_business_services_cluster_rank | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_business_services_cluster_jobs | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_business_services_cluster_businesses | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_business_services_cluster_jobs_per_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_business_services_cluster_area_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_business_services_cluster_boundary_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_business_services_cluster_centroid_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_distance_nearest_cluster_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_distance_nearest_cluster_centroid_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| intersects_business_services_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_500m_of_business_services_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_1km_of_business_services_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_2km_of_business_services_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_business_services_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_business_services_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_clusters_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_business_services_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_largest_cluster_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_clusters_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_business_services_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_largest_cluster_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_clusters_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_business_services_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_largest_cluster_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_clusters_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_business_services_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| business_services_largest_cluster_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_care_education_health_cluster_id | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_care_education_health_cluster_rank | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_care_education_health_cluster_jobs | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_care_education_health_cluster_businesses | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_care_education_health_cluster_jobs_per_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_care_education_health_cluster_area_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_care_education_health_cluster_boundary_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_care_education_health_cluster_centroid_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_distance_nearest_cluster_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_distance_nearest_cluster_centroid_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| intersects_care_education_health_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_500m_of_care_education_health_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_1km_of_care_education_health_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_2km_of_care_education_health_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_care_education_health_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_care_education_health_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_clusters_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_care_education_health_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_largest_cluster_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_clusters_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_care_education_health_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_largest_cluster_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_clusters_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_care_education_health_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_largest_cluster_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_clusters_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_care_education_health_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| care_education_health_largest_cluster_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_local_services_cluster_id | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_local_services_cluster_rank | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_local_services_cluster_jobs | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_local_services_cluster_businesses | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_local_services_cluster_jobs_per_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_local_services_cluster_area_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_local_services_cluster_boundary_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_local_services_cluster_centroid_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_distance_nearest_cluster_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_distance_nearest_cluster_centroid_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| intersects_local_services_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_500m_of_local_services_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_1km_of_local_services_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_2km_of_local_services_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_local_services_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_local_services_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_clusters_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_local_services_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_largest_cluster_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_clusters_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_local_services_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_largest_cluster_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_clusters_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_local_services_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_largest_cluster_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_clusters_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_local_services_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| local_services_largest_cluster_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_public_admin_cluster_id | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_public_admin_cluster_rank | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_public_admin_cluster_jobs | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_public_admin_cluster_businesses | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_public_admin_cluster_jobs_per_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| nearest_public_admin_cluster_area_km2 | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_public_admin_cluster_boundary_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| distance_to_public_admin_cluster_centroid_m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_distance_nearest_cluster_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_distance_nearest_cluster_centroid_km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| intersects_public_admin_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_500m_of_public_admin_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_1km_of_public_admin_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| within_2km_of_public_admin_cluster | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_public_admin_cluster_gravity_inv_sq | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_public_admin_cluster_gravity_exp_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_clusters_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_public_admin_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_largest_cluster_jobs_within_500m | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_clusters_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_public_admin_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_largest_cluster_jobs_within_1km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_clusters_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_public_admin_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_largest_cluster_jobs_within_2km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_clusters_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| log_public_admin_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| public_admin_largest_cluster_jobs_within_5km | None | other | exclude | not classified for modelling | nan | False | unclassified | None | excluded |  | unclassified |
| geometry | None | identifier | exclude | not a model covariate | nan | False | identifier or geometry | None | excluded |  | identifier or geometry |
| min(travel_time_crossing_west, travel_time_crossing_east) | travel_time_nearest_crossing_scaled | travel_time | control | divide by 200 seconds | 200.0 | True | nearest border crossing control | travel_time_nearest_crossing_scaled | eligible_candidate | desirability_nearest_crossing | included in a preregistered v2 family |
| jobs_all_10_2025_scaled | jobs_group_all_10_2025_scaled | job_accessibility | exclude | mean of prepared sector columns | nan | False | derived grouped index | jobs_group_all_10_2025_scaled | excluded |  | raw sector measures are estimated jointly instead |
| jobs_manufacture_10_2025_scaled, jobs_logistics_10_2025_scaled, jobs_construction_10_2025_scaled | jobs_group_industrial_10_2025_scaled | job_accessibility | exclude | mean of prepared sector columns | nan | False | derived grouped index | jobs_group_industrial_10_2025_scaled | excluded |  | raw sector measures are estimated jointly instead |
| jobs_business_services_10_2025_scaled, jobs_care_education_health_10_2025_scaled, jobs_local_services_10_2025_scaled | jobs_group_services_10_2025_scaled | job_accessibility | exclude | mean of prepared sector columns | nan | False | derived grouped index | jobs_group_services_10_2025_scaled | excluded |  | raw sector measures are estimated jointly instead |
| jobs_commerce_10_2025_scaled | jobs_group_commerce_10_2025_scaled | job_accessibility | exclude | mean of prepared sector columns | nan | False | derived grouped index | jobs_group_commerce_10_2025_scaled | excluded |  | raw sector measures are estimated jointly instead |
| jobs_all_20_2025_scaled | jobs_group_all_20_2025_scaled | job_accessibility | exclude | mean of prepared sector columns | nan | False | derived grouped index | jobs_group_all_20_2025_scaled | excluded |  | raw sector measures are estimated jointly instead |
| jobs_manufacture_20_2025_scaled, jobs_logistics_20_2025_scaled, jobs_construction_20_2025_scaled | jobs_group_industrial_20_2025_scaled | job_accessibility | exclude | mean of prepared sector columns | nan | False | derived grouped index | jobs_group_industrial_20_2025_scaled | excluded |  | raw sector measures are estimated jointly instead |
| jobs_business_services_20_2025_scaled, jobs_care_education_health_20_2025_scaled, jobs_local_services_20_2025_scaled | jobs_group_services_20_2025_scaled | job_accessibility | exclude | mean of prepared sector columns | nan | False | derived grouped index | jobs_group_services_20_2025_scaled | excluded |  | raw sector measures are estimated jointly instead |
| jobs_commerce_20_2025_scaled | jobs_group_commerce_20_2025_scaled | job_accessibility | exclude | mean of prepared sector columns | nan | False | derived grouped index | jobs_group_commerce_20_2025_scaled | excluded |  | raw sector measures are estimated jointly instead |
| geometry centroid | spatial_centroid_east | spatial_adjustment | control | centered polynomial spatial basis, then standardized | nan | True | common spatial adjustment | centroid_east_km | eligible_candidate | spatial_centroid_east | included in every v2 specification |
| geometry centroid | spatial_centroid_north | spatial_adjustment | control | centered polynomial spatial basis, then standardized | nan | True | common spatial adjustment | centroid_north_km | eligible_candidate | spatial_centroid_north | included in every v2 specification |
| geometry centroid | spatial_centroid_east_sq | spatial_adjustment | control | centered polynomial spatial basis, then standardized | nan | True | common spatial adjustment | centroid_east_km_sq | eligible_candidate | spatial_centroid_east_sq | included in every v2 specification |
| geometry centroid | spatial_centroid_north_sq | spatial_adjustment | control | centered polynomial spatial basis, then standardized | nan | True | common spatial adjustment | centroid_north_km_sq | eligible_candidate | spatial_centroid_north_sq | included in every v2 specification |
| geometry centroid | spatial_centroid_east_x_north | spatial_adjustment | control | centered polynomial spatial basis, then standardized | nan | True | common spatial adjustment | centroid_east_x_north_km2 | eligible_candidate | spatial_centroid_east_x_north | included in every v2 specification |
