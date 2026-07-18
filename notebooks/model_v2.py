import marimo

__generated_with = "0.23.14"
app = marimo.App(width="medium")


@app.cell
def _():
    import os  # noqa: PLC0415
    from pathlib import Path  # noqa: PLC0415

    import marimo as mo  # noqa: PLC0415
    import pandas as pd  # noqa: PLC0415

    from housing_choice.modeling import (  # noqa: PLC0415
        load_model_v2_config,
        run_model_v2,
        score_candidate_developments_v2,
    )

    project_root = Path.cwd()
    data_path = Path(os.environ["DATA_PATH"])
    model_v2_config = load_model_v2_config(project_root=project_root)
    return (
        data_path,
        mo,
        model_v2_config,
        pd,
        project_root,
        run_model_v2,
        score_candidate_developments_v2,
    )


@app.cell(hide_code=True)
def title(mo):
    mo.md("""
    # Model v2 — constrained utility for prospective neighborhood sites

    This notebook is the executable analysis, verification record, and model card for a
    forecastable neighborhood-level discrete-choice model. It searches registered job and
    industrial-cluster feature families, separates interpretable utility from latent spatial
    structure, and publishes a scorer only when the hard numerical and behavioral contracts
    pass.
    """)
    return


@app.cell(hide_code=True)
def estimand(mo):
    mo.md(r"""
    ## 1. Decision question and estimand

    > Given static attributes that can be supplied for a not-yet-built neighborhood, how
    > attractive is that site relative to neighborhoods observed in the historical social-
    > housing purchase environment?

    For purchase occasion \(i\) and neighborhood \(j\), model v2 estimates

    \[
    V_{ij}=\underbrace{x_j'\beta}_{\text{interpretable site utility}}
    +\underbrace{s_j'\gamma}_{\text{spatial adjustment}}+\varepsilon_{ij},
    \qquad \beta\ge 0.
    \]

    The sign bound is applied only after every registered attribute is recoded so that a
    higher value means a more desirable condition. Spatial terms remain unconstrained and
    are always displayed separately. Active sales, built area, alternative fixed effects,
    and temporal interactions are absent from utility.

    This is an associational revealed-utility model, not a causal willingness-to-pay, price,
    sales, absorption, or household-specific demand model.
    """)
    return


@app.cell
def run(data_path, model_v2_config, project_root, run_model_v2):
    # Single authoritative execution step. This reads the frozen inputs, tunes
    # regularization on 2021-2022 past-only predictions, selects a registered family on the
    # fixed 2023-2024 cohort, refits through 2025, bootstraps coefficients, verifies the fit
    # with bounded Biogeme, evaluates gates, and writes versioned evidence.
    model_v2_run = run_model_v2(
        model_v2_config,
        data_path=data_path,
        project_root=project_root,
        write_outputs=True,
    )
    model_v2_run
    return (model_v2_run,)


@app.cell
def outcome(mo, model_v2_run):
    _triggered_warning_names = (
        model_v2_run.warning_status.loc[
            model_v2_run.warning_status["triggered"], "warning"
        ]
        .astype(str)
        .tolist()
    )
    _outcome_kind = "success" if model_v2_run.status == "usable" else "danger"
    mo.callout(
        mo.md(
            f"""### Run outcome: `{model_v2_run.status}`

    Selected specification: `{model_v2_run.selection.selected_spec_id}`<br>
    Ridge penalty: `{model_v2_run.selection.selected_lambda:g}`<br>
    Triggered warnings: `{", ".join(_triggered_warning_names) or "none"}`

    Warning-only evidence is retained without concealing it. A hard-gate failure changes the
    artifact to `diagnostic_only`, and the public scorer then refuses normal use.
    """
        ),
        kind=_outcome_kind,
    )
    return


@app.cell(hide_code=True)
def run_contract_heading(mo):
    mo.md("""
    ## 2. Frozen run contract and inputs

    The TOML configuration registers the candidate universe, desirability directions,
    spatial form, ridge grid, temporal cutoffs, deterministic tie rules, bootstrap counts,
    numerical tolerances, and output paths. The manifest hashes inputs, configuration, and
    v2 source modules so every result is reproducible.
    """)
    return


@app.cell
def run_contract(mo, model_v2_config, model_v2_run, pd):
    _run_contract_v2 = pd.DataFrame(
        [
            ("Model ID", model_v2_config.model_id),
            (
                "Purchase sample",
                f"{model_v2_config.modeling_year_min}-{model_v2_config.modeling_year_max}",
            ),
            (
                "Choice availability",
                f"strict trailing {model_v2_config.window_days} days",
            ),
            (
                "Regularization tuning",
                ", ".join(map(str, model_v2_config.tuning_years)),
            ),
            (
                "Family-selection holdout",
                ", ".join(map(str, model_v2_config.selection_years)),
            ),
            ("Candidate specifications", len(model_v2_run.specs)),
            ("Coefficient bootstraps", model_v2_config.coefficient_bootstrap_resamples),
            ("Episode bootstraps", model_v2_config.episode_bootstrap_resamples),
        ],
        columns=["contract", "value"],
    )
    mo.hstack(
        [
            mo.ui.table(_run_contract_v2),
            mo.ui.table(model_v2_run.input_summary),
        ]
    )
    return


@app.cell
def entry_episodes(mo, model_v2_run):
    mo.vstack(
        [
            mo.md("### First-observed entry episodes"),
            mo.ui.table(model_v2_run.entry_summary),
            mo.md(
                "Entry is proxied by a neighborhood's first observed purchase. Only a full "
                "365-day follow-up is evaluated; the 2023-2024 rows form the family-selection "
                "cohort, not an untouched external validation sample."
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def feature_heading(mo):
    mo.md("""
    ## 3. Feature universe, direction contract, and candidate families

    Every eligible model contains four core concepts: urban-service accessibility,
    city-center accessibility, nearest-crossing accessibility, and restricted/security
    access. Travel times and cluster distances are multiplied by -1 before standardization,
    so a nonnegative coefficient always has the documented favorable interpretation.

    The search evaluates total jobs at 10 or 20 minutes, all seven sectors jointly at each
    horizon, and three paired manufacturing/logistics cluster summaries. It contains four
    job-only, three cluster-only, and twelve combined specifications. Core-only and
    no-covariate models are diagnostics and cannot win.
    """)
    return


@app.cell
def feature_tables(mo, model_v2_run):
    _eligible_transforms_v2 = model_v2_run.data.transform_catalog.loc[
        model_v2_run.data.transform_catalog["component"].eq("interpretable")
    ]
    _exclusion_summary_v2 = model_v2_run.data.feature_audit.groupby(
        "v2_role", as_index=False
    ).agg(rows=("source_column", "size"))
    mo.vstack(
        [
            mo.hstack(
                [
                    mo.ui.table(_eligible_transforms_v2),
                    mo.ui.table(_exclusion_summary_v2),
                ]
            ),
            mo.accordion(
                {
                    "Complete frozen feature inclusion/exclusion audit": mo.ui.table(
                        model_v2_run.data.feature_audit
                    )
                }
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def choice_set_heading(mo):
    mo.md("""
    ## 4. Choice-set construction without look-ahead

    At purchase date `t`, an incumbent is active only when it has a strictly earlier
    purchase in `[t - window, t)`. Same-day events are excluded because the source has no
    within-day ordering; future outcomes are never consulted. The observed choice is forced
    available and rows with fewer than two alternatives are dropped.

    Purchase history therefore defines historical availability but does not become a
    prospective utility covariate.
    """)
    return


@app.cell
def choice_set_audit(mo, model_v2_run):
    mo.ui.table(model_v2_run.choice_set_audit)
    return


@app.cell(hide_code=True)
def selection_heading(mo):
    mo.md(r"""
    ## 5. Regularization and registered family selection

    For each specification and penalty \(\lambda\), the fast estimator minimizes

    \[
    -\overline{\log P}+\frac{\lambda}{2}
    (\lVert\beta\rVert^2+\lVert\gamma\rVert^2).
    \]

    Ridge strength is chosen from `{0, 0.01, 0.1, 1, 10}` using past-only 2021-2022 entry
    predictions. Within 0.001 loss, the larger penalty is selected. The fixed 2023-2024
    cohort then compares all 19 families. Within 0.001 of the best loss, fewer declared
    interpretable coefficients wins; a stable specification ID breaks any remaining tie.
    """)
    return


@app.cell
def lambda_results(mo, model_v2_run):
    _selected_lambdas_v2 = model_v2_run.tuning.comparison.loc[
        model_v2_run.tuning.comparison["selected_lambda"]
    ].sort_values("mean_loss")
    mo.vstack(
        [
            mo.image(str(model_v2_run.figure_paths["lambda_selection"])),
            mo.ui.table(_selected_lambdas_v2),
        ]
    )
    return


@app.cell
def holdout_results(mo, model_v2_run):
    _selected_holdout_v2 = model_v2_run.selection.comparison.loc[
        model_v2_run.selection.comparison["selected_model"]
    ]
    mo.vstack(
        [
            mo.image(str(model_v2_run.figure_paths["model_comparison"])),
            mo.ui.table(model_v2_run.selection.comparison),
            mo.callout(
                mo.md(
                    f"""### Selected family

    `{model_v2_run.selection.selected_spec_id}` is the deterministic winner. Its mean
    model-minus-benchmark episode loss is
    `{float(_selected_holdout_v2["mean_delta_loss"].iloc[0]):.4f}` over
    `{int(_selected_holdout_v2["episodes"].iloc[0])}` complete episodes.
    """
                )
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def coefficients_heading(mo):
    mo.md("""
    ## 6. Final coefficients and behavioral interpretation

    The selected structure and penalty are refit through 2025. Circles show constrained
    production estimates with choice-occasion bootstrap intervals; crosses show the same
    model without sign bounds. A constrained zero means the historical data provide no
    incremental utility in the registered favorable direction after the other features and
    spatial adjustment—not that a positive effect was manufactured.

    Because continuous interpretable features are standardized, their coefficients are
    utility changes for a one-standard-deviation favorable shift. Restricted access remains
    a 0-to-1 change.
    """)
    return


@app.cell
def coefficient_results(mo, model_v2_run):
    mo.vstack(
        [
            mo.image(str(model_v2_run.figure_paths["coefficients"])),
            mo.ui.table(model_v2_run.coefficient_table),
        ]
    )
    return


@app.cell(hide_code=True)
def spatial_heading(mo):
    mo.md("""
    ## 7. Interpretable utility versus spatial adjustment

    The spatial polynomial absorbs broad latent geography that cannot be represented by the
    frozen covariates. It is forecastable because a proposed site's geometry is known, but
    it is not given an amenity or behavioral interpretation. Candidate results therefore
    report interpretable, spatial, and total utility separately.

    Partial-effect plots change one registered attribute while holding coordinates and all
    other attributes fixed. Cross-site correlations must not be mistaken for those partial
    effects.
    """)
    return


@app.cell
def spatial_results(mo, model_v2_run):
    mo.vstack(
        [
            mo.hstack(
                [
                    mo.image(str(model_v2_run.figure_paths["utility_decomposition"])),
                    mo.image(str(model_v2_run.figure_paths["utility_map"])),
                ]
            ),
            mo.image(str(model_v2_run.figure_paths["partial_effects"])),
        ]
    )
    return


@app.cell(hide_code=True)
def verification_heading(mo):
    mo.md("""
    ## 8. Numerical verification, uncertainty, and sensitivity

    The repeated search uses an analytic constrained optimizer. The final model is rebuilt
    independently in Biogeme with identical coefficient bounds and per-choice ridge penalty.
    Coefficient and objective agreement, numerical derivatives, and projected-gradient
    stationarity are hard gates.

    Bootstrap intervals resample purchase occasions and refit the fixed selected model.
    Availability-window sensitivity refits the winner only at 180, 365, and 730 days; it
    does not rerun selection.
    """)
    return


@app.cell
def verification_results(mo, model_v2_run):
    mo.vstack(
        [
            mo.hstack(
                [
                    mo.ui.table(model_v2_run.estimator_comparison),
                    mo.ui.table(model_v2_run.derivative_check),
                ]
            ),
            mo.image(str(model_v2_run.figure_paths["robustness"])),
            mo.ui.table(
                model_v2_run.robustness.rank_correlations.reset_index(names="fit")
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def gates_heading(mo):
    mo.md("""
    ## 9. Release gates and warning-only evidence

    Hard gates cover the estimand, frozen feature/search contract, no-look-ahead choice set,
    constrained convergence, independent numerical verification, and nondegenerate
    interpretable utility. A failure produces a `diagnostic_only` artifact.

    Holdout underperformance, a zero employment block, unconstrained sign conflicts,
    bootstrap boundary frequency, and availability-window rank sensitivity are warnings.
    They remain prominent but do not silently replace the selected model or force a desired
    coefficient.
    """)
    return


@app.cell
def gate_results(mo, model_v2_run):
    mo.hstack(
        [
            mo.ui.table(model_v2_run.gate_status),
            mo.ui.table(model_v2_run.warning_status),
        ]
    )
    return


@app.cell(hide_code=True)
def scoring_heading(mo):
    mo.md("""
    ## 10. Candidate-scoring contract

    The scorer accepts a unique `candidate_id`, declared-CRS geometry or
    longitude/latitude, access coding, and the raw attributes needed by the selected family.
    It applies the artifact's frozen source transformations, direction multipliers, and
    standardization statistics.

    Primary outputs are interpretable, spatial, and total relative utility against the
    median observed profile. Relative odds, bootstrap utility intervals, comparable
    neighborhoods, and a reference percentile are also returned. The standardized entry
    probability compares one inserted candidate with the equal-exposure observed reference
    universe; it is not expected market share. Unsupported values are scored but marked
    `decision_eligible=False`.

    ```python
    from housing_choice.modeling import load_model_v2, score_candidate_developments_v2

    model = load_model_v2("artifacts/model_v2/model.json")
    result = score_candidate_developments_v2(candidate_sites, model)
    ```
    """)
    return


@app.cell
def scoring_example(
    mo,
    model_v2_config,
    model_v2_run,
    score_candidate_developments_v2,
):
    # A known observed neighborhood is passed back through the raw-candidate API.
    # This verifies that the standalone scorer reproduces the notebook transformation path.
    _example_candidate_v2 = model_v2_run.data.base.neighborhood_raw.iloc[[0]].copy()
    _example_candidate_v2["candidate_id"] = "observed-profile-roundtrip"
    model_v2_example_score = score_candidate_developments_v2(
        _example_candidate_v2,
        model_v2_config.artifact_directory / "model.json",
    )
    mo.vstack(
        [
            mo.ui.table(model_v2_example_score.scores),
            mo.accordion(
                {
                    "Feature and family contributions": mo.ui.table(
                        model_v2_example_score.contributions
                    ),
                    "Nearest interpretable comparables": mo.ui.table(
                        model_v2_example_score.comparables
                    ),
                }
            ),
        ]
    )
    return


@app.cell
def outputs(mo, model_v2_config, pd):
    _artifact_rows_v2 = pd.DataFrame(
        [
            ("Model artifact", model_v2_config.artifact_directory / "model.json"),
            ("Manifest", model_v2_config.artifact_directory / "manifest.json"),
            ("Gate evidence", model_v2_config.artifact_directory / "gate-status.json"),
            (
                "Analysis report",
                model_v2_config.documentation_directory / "analysis-report.md",
            ),
            ("Model card", model_v2_config.documentation_directory / "model-card.md"),
            (
                "Scoring reference",
                model_v2_config.documentation_directory / "scoring-reference.md",
            ),
        ],
        columns=["output", "path"],
    )
    mo.vstack([mo.md("### Durable outputs"), mo.ui.table(_artifact_rows_v2)])
    return


@app.cell(hide_code=True)
def limitations(mo):
    mo.md("""
    ## 11. Conclusions and limitations

    The run's selected family, coefficient table, warnings, and gate status above are the
    complete model conclusion; they are also written to the generated report and artifact.
    Interpretation must retain these limits:

    - **Association, not causation.** Developer placement, land markets, policy, and omitted
      amenities can affect the estimates.
    - **Static 2025 covariates.** Earlier purchases are paired with the currently frozen
      feature snapshot because no historical covariate panel is available.
    - **Entry proxy.** First observed purchase is not a known construction or launch date.
    - **No household heterogeneity or price.** Utility is an aggregate site index for this
      purchase sample, not an individual household choice or willingness-to-pay model.
    - **Spatial interpolation.** The polynomial is a controlled description of latent
      geography; sites beyond the observed convex hull are not decision-eligible.
    - **Scenario responsibility.** A future site score is conditional on the accessibility,
      security, employment, and geometry values supplied by the analyst.
    """)
    return


if __name__ == "__main__":
    app.run()
