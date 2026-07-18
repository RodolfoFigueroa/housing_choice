# G05 — Publication and use

## Contract

A deployable model must contain at least one interpretable coefficient above numerical
boundary tolerance. If all interpretable coefficients are zero, the run is retained as
`diagnostic_only` and the scorer refuses normal use. The pipeline does not replace that
result with a more attractive runner-up.

An employment block whose coefficients are all zero triggers a prominent warning but
does not by itself block release. The same applies to holdout underperformance,
unconstrained sign conflicts, bootstrap instability, and availability-window rank
sensitivity.

## Pass rule

All earlier hard gates pass, at least one interpretable coefficient is nonzero, the
artifact is schema-valid, and candidate scores decompose exactly into interpretable and
spatial contributions. Candidates outside observed feature or spatial support are
scored with warnings and marked `decision_eligible=False`.
