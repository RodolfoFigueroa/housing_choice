# Model v1 Data Audit

This report is generated from the frozen modeling inputs.

## Inputs

| artifact | path | rows | columns | sha256 |
| --- | --- | --- | --- | --- |
| neighborhood_features | /home/lain/Documents/housing_choice/data/generated/col_final.gpkg | 95 | 304 | 99095528c7ba1e3d74f0b86ef4d715640ccbb40fff3ab0f1c0fc7787a1a9b5ea |
| transactions | /home/lain/Documents/housing_choice/data/generated/transactions_final.parquet | 8137 | 6 | e82537760ce8165de5e285ea8852f7b4e5fbe7d27561673281575fd69bb883d3 |

## Launch cohorts

| launch_year | developments | first_year_transactions |
| --- | --- | --- |
| 2020 | 48 | 1564 |
| 2021 | 17 | 747 |
| 2022 | 7 | 1317 |
| 2023 | 12 | 971 |
| 2024 | 8 | 447 |
| 2025 | 3 | 157 |

![Launch cohorts](../../../artifacts/model_v1/figures/launch-cohorts.svg)

## Trailing choice-set checks

| check | passed | value |
| --- | --- | --- |
| window_direction_is_trailing | True | trailing |
| same_day_sales_excluded | True | False |
| chosen_alternative_available | True | all chosen alternatives available |
| at_least_two_alternatives | True | 2 |
| active_sales_nonnegative | True | 0 |

![Choice-set size](../../../artifacts/model_v1/figures/choice-set-size.svg)
