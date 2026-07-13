# G03 — Validation-Design Contract

## Requirement

Validation must resemble first-use scoring of a not-yet-built development. For entry
year `y`, models train only on purchases before January 1 of `y`. An entry episode starts
at a neighborhood's first observed purchase and follows the market for 365 days. Only
episodes with a complete observed horizon are evaluated.

For every purchase occasion during the episode, the candidate is inserted into the
choice set and compared with incumbents active under the strict trailing window. The
outcome is candidate versus rest. Only portable neighborhood utility enters this
cold-start comparison. A common entrant intercept is calibrated on training episodes.
Binary log loss is first averaged within episode and then across episodes, so a
high-volume neighborhood cannot dominate evaluation. A purchase can appear in more
than one overlapping candidate episode; it is a separate candidate-versus-rest
prediction in each episode.

## Pass rule

Every configured rolling year (2021–2024) has complete entry episodes and recorded
training choice-set diagnostics; at least 30 complete episodes are available overall.
Evaluation reports episode-weighted binary log loss relative to a benchmark with no
neighborhood covariates and its own calibrated entrant intercept.
