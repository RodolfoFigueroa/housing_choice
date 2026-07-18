# Model v2 model card

## Intended use

Rank and compare potential neighborhood-development sites using static attributes that
can be supplied before construction. Primary outputs are relative utility and relative
odds against the median observed-neighborhood profile.

## Not intended for

Sales, absorption, price, causal willingness-to-pay, household-specific choices, or
unqualified extrapolation outside observed feature and spatial support.

## Release status

`usable`. The scorer accepts only `usable` artifacts. Warning-only diagnostics do
not block release; failure of any hard gate does.

## Selected family

- Job representation: `total_20`
- Cluster representation: `None`
- Employment features: `desirability_jobs_all_20`
- Spatial adjustment: centered quadratic coordinates, reported separately

## Uncertainty

Intervals use `500` choice-occasion bootstrap
refits. They exclude entrant-intercept, future supply, feature-scenario, and external
data-generating uncertainty.
