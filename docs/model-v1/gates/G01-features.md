# G01 — Portable Feature Contract

## Requirement

Every feature selected for candidate scoring must be derivable for a raw proposed
site using the frozen feature catalog. Historical active sales and built area may
enter estimation only as nuisance controls and must not enter portable utility.

## Evidence

- The run emits a feature-policy table with `portable_candidate`, `nuisance_only`,
  and `not_screened` roles.
- Scaling denominators, job-group definitions, centroid origin, feature support, and
  spatial support are embedded in `model.json`.

## Pass rule

All selected portable features have the `portable_candidate` role. Missing, nonfinite,
out-of-range, or spatially unsupported candidate inputs are reported explicitly;
unsupported candidates are not decision-eligible.
