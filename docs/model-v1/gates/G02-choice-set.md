# G02 — Trailing Choice-Set Contract

## Requirement

For a purchase on date `t`, an incumbent is active only if it has an observed purchase
in `[t - w, t)`. Same-day and future purchases are excluded because the data contain no
within-day ordering. The observed choice is forced available. Rows with fewer than two
available alternatives are dropped.

The primary window is 365 days; 180- and 730-day windows are sensitivity checks.

## Pass rule

The audit must confirm a trailing window, excluded same-day sales, nonnegative active
sale counts, chosen-alternative availability, and at least two alternatives for every
retained row.

This corrects look-ahead leakage in the earlier centered-window analysis without
changing that legacy helper for existing notebooks.
