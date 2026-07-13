# G07 — Nested Internal Validation

## Requirement

Outer years 2023–2024 emulate repeated future entries with complete 365-day follow-up.
For each outer year, model selection and both entrant-intercept calibrations use only
earlier entry years. The chosen specification and benchmark are then evaluated on the
outer year's episodes. This prevents the same episodes from choosing and evaluating
the model or calibrating its intercept.

## Pass rule

All conditions must hold:

- at least 15 outer episodes cover every configured outer year;
- mean outer-fold loss is lower than the calibrated no-covariate benchmark;
- the one-sided 90% episode bootstrap upper bound for the loss difference is below
  zero;
- the selected spatial form is stable in at least two outer selections.

There is no untouched final cohort, so passing means “internally validated,” not
externally validated.
