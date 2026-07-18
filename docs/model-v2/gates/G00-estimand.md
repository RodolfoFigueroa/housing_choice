# G00 — Forecasting estimand

## Contract

The model estimates relative static utility for a potential neighborhood site using
attributes that can be supplied before construction. Utility is decomposed into an
interpretable component and an unconstrained quadratic spatial adjustment. Active
sales, historical purchase intensity, built area, alternative fixed effects, and time
interactions are excluded from utility.

The result is an associational revealed-utility index. It is not a causal effect, price,
sales, absorption, or household-specific demand model.

## Pass rule

The deployed feature list contains only the registered static interpretable and spatial
features, and the scoring artifact reports both components separately.
