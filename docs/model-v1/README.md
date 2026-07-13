# Model v1

Model v1 is the first unified, deployment-oriented discrete-choice analysis. Its
target is deliberately narrower than “recover household preferences”: it estimates
the relative portable utility of a proposed neighborhood site in the observed
social-housing purchase environment.

The implementation has three layers:

1. `config/model_v1.toml` freezes the sample, candidate features, validation years,
   tolerances, and output locations.
2. `notebooks/model_v1.py` is the human-readable executable analysis.
3. `housing_choice.modeling.v1_*` contains reusable preparation, estimation,
   validation, reporting, and guarded scoring code.

Every run evaluates gates G00–G08 automatically. A failed gate is a result, not an
execution error: evidence is still written, but `model.json` is marked `failed` and
the normal scoring API refuses to use it. Passing every gate marks the artifact
`usable`.

## Reading order

- [Gate index](gates/README.md) defines what must be true before the scorer is
  released.
- [Decision index](decisions/README.md) records modeling choices and consequences.
- `generated/data-audit.md` records input hashes and choice-set checks.
- `generated/validation-results.md` records rolling and nested validation.
- `generated/robustness-results.md` records sensitivity and estimator checks.
- `generated/analysis-report.md` is the concise empirical result.
- `generated/model-card.md` is the deployment contract and limitation summary.

The files under `generated/` are replaced by a successful notebook run. The gate
and decision documents are stable contracts and should change only through an
explicit methodological decision.

## Run

Start from the repository root with `DATA_PATH` configured:

```bash
uv run --env-file .env marimo edit notebooks/model_v1.py
```

The notebook writes evidence to `artifacts/model_v1/` and generated reports to
`docs/model-v1/generated/`. It does not regenerate or modify upstream data.

## Estimand and output

The portable utility index for site `j` is

\[
U_j^{portable}=x_j'\beta.
\]

Transaction estimation also uses observed active sales and year-specific built area
as nuisance terms. They improve the historical choice model but are excluded from
candidate-site utility because they are unknown before construction.

Candidate scoring is always relative to frozen references. The API reports
covariate-driven utility and odds versus a median profile, observed-neighborhood
percentile, a calibrated probability against the full observed-neighborhood reference
universe under equal static exposure, uncertainty, feature contributions, nearest
observed comparables, and support warnings. It does not report expected unit sales,
market share, absorption, price, welfare, or a causal effect.
