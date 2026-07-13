# Model v1 Data Audit

This report is generated from the frozen modeling inputs.

## Inputs

| artifact | path | rows | columns | sha256 |
| --- | --- | --- | --- | --- |
| neighborhood_features | /home/lain/Documents/housing_choice/data/generated/col_final.gpkg | 95 | 304 | 99095528c7ba1e3d74f0b86ef4d715640ccbb40fff3ab0f1c0fc7787a1a9b5ea |
| transactions | /home/lain/Documents/housing_choice/data/generated/transactions_final.parquet | 8137 | 6 | e82537760ce8165de5e285ea8852f7b4e5fbe7d27561673281575fd69bb883d3 |

## First-observed entry episodes

An entry date is the neighborhood's first observed purchase, not a known construction
or sales-launch date. Only episodes with the full fixed follow-up are evaluated.
`episode_choice_rows` sums rows across episodes; a market purchase can appear in more
than one overlapping entry episode.

| validation_year | first_observed_entries | complete_episodes | episode_choice_rows | candidate_choice_rows | median_observed_candidate_share | right_censored_episodes |
| --- | --- | --- | --- | --- | --- | --- |
| 2021 | 17 | 17 | 24629 | 747 | 0.00072202 | 0 |
| 2022 | 7 | 7 | 10929 | 1317 | 0.00064558 | 0 |
| 2023 | 12 | 12 | 18365 | 971 | 0.0006678 | 0 |
| 2024 | 8 | 6 | 7875 | 332 | 0.00096129 | 2 |

![Entry episodes](../../../artifacts/model_v1/figures/entry-episodes.svg)

## Trailing choice-set checks

| check | passed | value |
| --- | --- | --- |
| window_direction_is_trailing | True | trailing |
| same_day_sales_excluded | True | False |
| chosen_alternative_available | True | all chosen alternatives available |
| at_least_two_alternatives | True | 2 |
| active_sales_nonnegative | True | 0 |

![Choice-set size](../../../artifacts/model_v1/figures/choice-set-size.svg)
