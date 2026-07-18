# G03 — Constrained regularized estimation

## Contract

The production estimator minimizes mean conditional-logit negative log likelihood plus
an L2 penalty. Interpretable coefficients are constrained to be nonnegative after
desirability recoding; spatial coefficients are unconstrained. Zero is a valid estimate,
and no positive lower bound is used to manufacture an effect.

Ridge strength is tuned on past-only 2021–2022 entry predictions. Candidate families
are compared on frozen 2023–2024 entry episodes. The lowest loss wins; candidates within
0.001 are tied and the one with fewer declared interpretable coefficients is preferred.

## Pass rule

The chosen constrained fit converges, its projected gradient satisfies numerical
tolerance, and no interpretable coefficient violates its bound.
