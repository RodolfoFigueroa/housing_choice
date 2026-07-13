# G05 — Constrained Extension Selection

## Requirement

After selecting the spatial core, test only preregistered grouped job-accessibility and
manufacturing/logistics cluster features. Add at most one extension. An extension is
eligible only when its coefficient sign is stable in the required rolling folds.

The selected core and eligible one-feature extensions are compared with the same
episode-weighted loss and one-standard-error rule. A no-covariate model with a
calibrated entrant intercept remains a validation benchmark, not a selectable final
model.

## Pass rule

The selected model is the core alone or the core plus one registered stable extension.
It therefore always contains the preregistered neighborhood covariates. “No extension
retained” is an acceptable result, but the model must still outperform the benchmark
at G07 before publication.
