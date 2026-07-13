# G08 — Publication and Scoring Guardrail

## Requirement

Every run writes hashes, configuration, package versions, fold evidence, final
parameters, robust covariance, support bounds, reports, and deterministic figures.

## Pass rule

G00–G07 all pass. Then `model.json` is marked `usable` and the raw-candidate scorer may
load it. Otherwise the artifact is marked `failed`; all diagnostics remain available,
but normal scoring raises an error instead of silently operationalizing an unsupported
model.

The scorer reports covariate-driven relative utility and odds against the median
profile, percentile, a calibrated probability against the frozen observed-neighborhood
universe under equal static exposure, coefficient uncertainty, feature contributions,
nearest comparables, and support warnings. The calibrated probability is not labeled
or interpreted as a sales forecast.
