# D007 — Calibrate Entry Separately from Neighborhood Utility

**Status:** Accepted

Portable MNL coefficients describe differences among neighborhood profiles, but a new
candidate also needs a baseline entry term when it is inserted into an incumbent choice
set. Model v1 calibrates one common entrant intercept by minimizing episode-weighted
candidate-versus-rest binary log loss. The model and no-covariate benchmark receive
separate intercepts, and nested evaluation estimates them using inner episodes only.

After the final Biogeme model is fitted, its deployment intercept is recalibrated with
the final portable coefficients. Candidate scoring can then report both covariate-driven
utility versus a median profile and a standardized entry probability versus the frozen
observed-neighborhood universe under equal static exposure.

The intercept is a pragmatic calibration constant, not a structural outside-option
parameter. It cannot recover missing inventory, units, prices, marketing, or household
demand. Its estimation uncertainty is not included in coefficient-based score
intervals, and the standardized probability must not be interpreted as a sales or
market-share forecast.
