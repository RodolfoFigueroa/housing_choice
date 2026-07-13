# G03 — Validation-Design Contract

## Requirement

Validation must resemble first-use scoring of a not-yet-built development. For launch
year `y`, models train only on purchases before January 1 of `y`. Each development whose
first observed purchase occurs in `y` receives equal weight, regardless of its later
transaction count.

At launch, the proposed development is compared with incumbents active during the
strict trailing window. Only portable utility enters this cold-start comparison.

## Pass rule

Every configured rolling year (2021–2025) has launch predictions and recorded training
choice-set diagnostics. Evaluation reports negative log probability, loss relative to
an equal-utility benchmark, portable-utility percentile, and top-quartile rate.
