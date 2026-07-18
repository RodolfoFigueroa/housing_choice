# G02 — Choice set without look-ahead

## Contract

For a purchase at time `t`, incumbent availability uses only strictly earlier purchases
within `[t - window, t)`. Same-day purchases are excluded because their within-day order
is unknown. The observed choice is forced available, and occasions with fewer than two
available alternatives are removed.

Outcome history is used only to construct historical availability. It does not enter
the prospective utility function.

## Pass rule

The generated audit confirms trailing direction, exclusion of same-day and future
sales, availability of every chosen alternative, and at least two alternatives per
retained occasion.
