# G04 — Spatial-Core Selection

## Requirement

Compare three preregistered cores using calibrated rolling entry-episode loss:

1. nonspatial controls;
2. nonspatial controls plus centered east/north coordinates;
3. the linear core plus squared coordinates and their interaction.

Select with the one-standard-error rule: retain the least complex core whose loss is
within one standard error of the best core. Coordinates are measured relative to a
frozen median observed-neighborhood centroid.

## Pass rule

Exactly one of the three registered cores is selected by the fixed rule, with all
comparison rows retained as evidence.
