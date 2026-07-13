# G07 — Nested Internal Validation

## Requirement

Outer years 2023–2025 emulate repeated future launches. For each outer year, model
selection uses only earlier rolling folds; the chosen specification is then evaluated
on that outer year's developments. This prevents the same launch cohort from choosing
and evaluating its model.

## Pass rule

All conditions must hold:

- the selected specification is not the supply-only benchmark;
- mean outer-fold loss is lower than the equal-utility benchmark;
- the one-sided 90% development bootstrap upper bound for the loss difference is below
  zero;
- the selected spatial form is stable in at least two outer selections.

There is no untouched final cohort, so passing means “internally validated,” not
externally validated.
