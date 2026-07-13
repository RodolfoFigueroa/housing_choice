# G06 — Robustness and Estimator Agreement

## Requirement

The final specification must converge under the reference estimator, pass analytic
derivative checks, and agree with the fast screening estimator within configured
tolerances. Observed-neighborhood portable-utility ranks must remain stable under:

- 180-, 365-, and 730-day availability windows;
- removal of the built-area nuisance term;
- exclusion of the five neighborhoods with the most purchases.

## Pass rule

Biogeme converges, derivative tolerances pass, fast and Biogeme coefficients and
log-likelihood agree, and median Spearman rank correlation with the primary fit is at
least the configured threshold. If portable utility has no variation, the rank check
is not evaluable and the gate fails conservatively.

The configured stationarity, finite-difference gradient-error, and finite-difference
Hessian-error tolerances are each `1e-3`. The gradient comparison uses Biogeme's
forward finite difference at approximately the square root of machine epsilon; at a
log-likelihood magnitude near 20,000, a tighter absolute threshold is dominated by
subtraction roundoff. Estimator agreement and Hessian agreement provide independent
checks against accepting an incorrect derivative implementation.
