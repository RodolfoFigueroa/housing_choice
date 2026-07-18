# G04 — Numerical verification

## Contract

Repeated model search uses a fast analytic constrained optimizer. The final selected
model is independently reconstructed with bounded Biogeme parameters and the identical
per-choice ridge penalty. Biogeme derivatives are checked numerically.

## Pass rule

Biogeme converges, fast and Biogeme coefficients and penalized objectives agree within
configured tolerances, and gradient and Hessian errors pass their configured absolute
tolerances.
