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
        load_model_v1_config,
        run_model_v1,
    )

    # All paths are resolved once so the notebook and generated manifest agree.
    project_root = Path.cwd()
    data_path = Path(os.environ["DATA_PATH"])
    model_v1_config = load_model_v1_config(project_root=project_root)
    return data_path, mo, model_v1_config, pd, project_root, run_model_v1


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    # Model v1 — deployment-oriented neighborhood utility

    A unified, gated discrete-choice analysis for evaluating the **portable site utility**
    of potential social-housing neighborhood developments in Mexicali.

    This notebook is the executable analysis and audit trail. It selects one covariate
    specification, checks it against a calibrated no-covariate entrant benchmark, refits it
    with Biogeme, and enables scoring only if every required gate passes.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. Decision question and interpretation

    > Given only attributes observable for a not-yet-built site, how attractive is that
    > site relative to neighborhoods observed in the historical social-housing purchase
    > environment?

    The primary output is a covariate-driven relative utility index. A secondary,
    standardized probability inserts the candidate into the frozen observed-neighborhood
    reference universe under equal static exposure. Neither output is expected sales,
    market share, absorption, price, or welfare.

    The model does **not** recover a causal household preference function. The data contain
    neighborhood-level attributes and completed purchases, but no household attributes,
    prices by alternative, listings, inventories, planned unit counts, formal opening
    dates, or unbuilt-site counterfactuals.
    """)
    return


@app.cell
def _(data_path, model_v1_config, project_root, run_model_v1):
    # This is the single authoritative execution step. It reads frozen inputs,
    # runs rolling and nested validation, refits the selected model with Biogeme,
    # evaluates gates G00-G08, and writes auditable reports and artifacts.
    model_v1_run = run_model_v1(
        model_v1_config,
        data_path=data_path,
        project_root=project_root,
        write_outputs=True,
    )
    model_v1_run
    return (model_v1_run,)


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    _status_kind = "success" if model_v1_run.status == "usable" else "danger"
    _failed_gates = model_v1_run.gate_status.loc[
        model_v1_run.gate_status["status"].ne("passed"), "gate_id"
    ].tolist()
    mo.callout(
        mo.md(
            f"""### Run outcome: `{model_v1_run.status}`

    Selected specification: `{model_v1_run.model_artifact["selected_spec_id"]}`<br>
    Failed gates: `{", ".join(_failed_gates) or "none"}`

    A failed run remains a reproducible research result, but its scorer is disabled.
    """
        ),
        kind=_status_kind,
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## 2. Frozen run contract and input audit

    Configuration is external to the notebook. The TOML file freezes sample years, feature
    candidates, availability windows, entry follow-up, validation cohorts, selection rules,
    numerical tolerances, the random seed, and output paths. The manifest hashes both input
    artifacts and modeling sources so a result can be tied to the code and data that
    produced it.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_config, pd):
    _run_contract = pd.DataFrame(
        [
            ("Model ID", model_v1_config.model_id),
            (
                "Input years",
                f"{model_v1_config.modeling_year_min}-{model_v1_config.modeling_year_max}",
            ),
            (
                "Primary availability",
                f"strict trailing {model_v1_config.window_days} days",
            ),
            ("Entry follow-up", f"{model_v1_config.entry_followup_days} days"),
            ("Rolling validation", ", ".join(map(str, model_v1_config.rolling_years))),
            ("Nested outer years", ", ".join(map(str, model_v1_config.outer_years))),
            ("Minimum complete episodes", model_v1_config.minimum_complete_episodes),
            ("Minimum outer episodes", model_v1_config.minimum_outer_episodes),
            ("Training CRS", model_v1_config.training_crs),
            ("Random seed", model_v1_config.seed),
        ],
        columns=["Contract item", "Frozen value"],
    )
    mo.ui.table(_run_contract)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    mo.ui.table(model_v1_run.input_summary)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    mo.vstack(
        [
            mo.md("### First-observed neighborhood entry episodes"),
            mo.ui.table(model_v1_run.entry_summary),
            mo.image(str(model_v1_run.figure_paths["entry_episodes"])),
            mo.md(
                "An entry starts at a neighborhood's first observed purchase; this is a "
                "proxy, not a known construction or formal sales-launch date. Only episodes "
                "with the full fixed follow-up enter validation."
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. Utility decomposition

    For purchase occasion (i) and neighborhood (j), estimation uses

    \[
    V_{ij}=x_j'\beta + \gamma\log(1+\text{active sales}_{ij})
    +\delta\log(1+\text{built area}_{j,y(i)}).
    \]

    The first term is **portable site utility**. Active sales and year-specific built area
    are nuisance controls: they help explain the historical choice environment but cannot
    be known for an unbuilt project. Candidate scoring therefore uses

    \[
    U_j^{portable}=x_j'\beta, \qquad
    \Delta U_j=(x_j-x_{reference})'\beta.
    \]

    This avoids inventing future inventory or sales while keeping their observed historical
    proxies out of the portable score.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    _feature_counts = (
        model_v1_run.feature_policy.groupby("v1_role", as_index=False)
        .agg(features=("model_column", "nunique"))
        .sort_values("v1_role")
    )
    mo.hstack(
        [
            mo.vstack([mo.md("### Feature roles"), mo.ui.table(_feature_counts)]),
            mo.vstack(
                [
                    mo.md("### Portable candidates retained in the search"),
                    mo.ui.table(
                        model_v1_run.feature_policy.loc[
                            model_v1_run.feature_policy["v1_role"].eq(
                                "portable_candidate"
                            ),
                            ["model_column", "family", "transform"],
                        ]
                    ),
                ]
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## 4. Availability without look-ahead

    Model v1 defines an incumbent as active only when it has a strictly earlier purchase in
    `[t - window, t)`. Same-day purchases are excluded because the source has no within-day
    ordering; future purchases are never used. The observed choice is forced available
    because its purchase proves availability and because deployment similarly inserts a
    proposed alternative into the comparison set.

    This remains an outcome-history proxy—not true inventory—and is tested with 180-, 365-,
    and 730-day windows.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    mo.hstack(
        [
            mo.ui.table(model_v1_run.choice_set_audit),
            mo.image(str(model_v1_run.figure_paths["choice_sets"])),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## 5. Preregistered model search

    The search is constrained to remain explainable with a small entry-episode sample:

    1. Compare nonspatial, linear-spatial, and quadratic-spatial covariate cores.
    2. Select the least complex core within one standard error of the lowest rolling loss.
    3. On that core only, consider one registered grouped job or industrial-cluster
       extension at a time.
    4. Retain extensions only when their coefficient sign is stable across required folds.
    5. Apply the one-standard-error rule again to the core and eligible extensions.

    At most one extension can enter the final model. The calibrated entrant benchmark is a
    validation hurdle, not a selectable final specification, so the selected model always
    contains the preregistered neighborhood covariates. Failure to beat the benchmark still
    blocks publication.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    _spec_family_summary = model_v1_run.model_specs.groupby(
        "family", as_index=False
    ).agg(
        specifications=("spec_id", "size"),
        max_portable_parameters=("portable_parameters", "max"),
    )
    mo.hstack(
        [
            mo.ui.table(_spec_family_summary),
            mo.ui.table(
                model_v1_run.model_specs.loc[
                    model_v1_run.model_specs["spec_id"].isin(
                        model_v1_run.final_selection.comparison["spec_id"]
                    )
                ]
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 6. Rolling entry-episode validation and selection

    For entry year (y), coefficients are estimated using purchases strictly before January
    1 of (y). Each candidate is then inserted into every retained market choice set during
    the 365 days after its first observed purchase. Outcomes are candidate versus rest.

    A common entrant intercept is calibrated on the training episodes for both the
    covariate model and the benchmark. Binary log loss is averaged within each episode and
    then across episodes, so transaction-rich neighborhoods do not dominate selection.
    `mean_delta_loss` subtracts benchmark loss; negative values favor the covariate model.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    mo.vstack(
        [
            mo.ui.table(model_v1_run.final_selection.comparison),
            mo.image(str(model_v1_run.figure_paths["model_comparison"])),
            mo.md(
                f"The fixed rule selected **{model_v1_run.final_selection.selected_spec_id}** "
                f"after first choosing the **{model_v1_run.final_selection.selected_core_id}** "
                f"core. Its validation intercept is "
                f"`{model_v1_run.final_selection.entry_intercept:.4f}`."
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## 7. Nested internal validation

    Model selection, entrant calibration, and evaluation must not use the same episodes.
    For each outer year 2023-2024, model selection and both entrant-intercept calibrations
    use only earlier entry years. The frozen covariate model and calibrated no-covariate
    benchmark are then evaluated on the outer year's complete episodes. Paired
    episode-level loss differences receive a one-sided 90% bootstrap upper bound.

    Because no later untouched cohort exists, even a passing result is **internally
    validated**, not externally validated.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_config, model_v1_run):
    _nested = model_v1_run.nested_validation
    _nested_interpretation = (
        "beats the calibrated entrant benchmark under the preregistered uncertainty rule"
        if _nested.bootstrap_upper_bound < 0
        else "does not beat the calibrated entrant benchmark with the required uncertainty margin"
    )
    mo.vstack(
        [
            mo.ui.table(_nested.selections),
            mo.image(str(model_v1_run.figure_paths["nested_validation"])),
            mo.callout(
                mo.md(
                    f"Across **{len(_nested.predictions)} outer episodes**, mean paired loss "
                    f"difference is `{_nested.mean_delta_loss:.4f}`; the one-sided "
                    f"{model_v1_config.confidence_level:.0%} upper bound is "
                    f"`{_nested.bootstrap_upper_bound:.4f}`. The nested result "
                    f"**{_nested_interpretation}**."
                ),
                kind="success" if _nested.bootstrap_upper_bound < 0 else "warn",
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## 8. Final Biogeme estimation

    The fast analytic MNL estimator is used for the repeated, preregistered screen. The
    selected specification is then refit on all eligible transactions with Biogeme. After
    that fit, the deployment entrant intercept is recalibrated with the final Biogeme
    portable coefficients, so the released scorer and final estimator use one coherent
    parameter set.

    Robust standard errors describe estimator uncertainty conditional on this specification
    and dataset; they do not include selection or entrant-intercept uncertainty and do not
    make coefficients causal.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_config, model_v1_run):
    _portable_coefficient_results = (
        model_v1_run.coefficient_table.loc[
            model_v1_run.coefficient_table["feature"].isin(
                model_v1_run.model_artifact["portable_features"]
            )
        ]
        .merge(
            model_v1_run.feature_policy.loc[
                model_v1_run.feature_policy["model_column"].isin(
                    model_v1_run.model_artifact["portable_features"]
                ),
                ["source_column", "model_column", "scale_denominator"],
            ],
            left_on="feature",
            right_on="model_column",
            how="left",
        )
        .assign(
            direction=lambda frame: frame["coefficient"].map(
                lambda value: "positive" if value > 0 else "negative"
            ),
            interval_result=lambda frame: frame["robust_p"].map(
                lambda value: (
                    f"{model_v1_config.confidence_level:.0%} interval excludes zero"
                    if value < 1 - model_v1_config.confidence_level
                    else f"{model_v1_config.confidence_level:.0%} interval overlaps zero"
                )
            ),
        )
        .loc[
            :,
            [
                "feature",
                "source_column",
                "scale_denominator",
                "coefficient",
                "robust_se",
                "robust_p",
                "direction",
                "interval_result",
            ],
        ]
    )
    mo.vstack(
        [
            mo.md(
                f"Final deployment entrant intercept: "
                f"`{model_v1_run.deployment_entry_intercept:.5f}`"
            ),
            mo.md("### All final parameters"),
            mo.ui.table(model_v1_run.coefficient_table),
            mo.md("### Deployable covariate interpretation"),
            mo.ui.table(_portable_coefficient_results),
            mo.image(str(model_v1_run.figure_paths["coefficients"])),
            mo.md(
                "Signs are conditional associations, not causal effects. Active-sales and "
                "built-area coefficients are historical nuisance controls and are not "
                "required for a proposed site."
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    mo.vstack(
        [
            mo.md("### Covariate utility in the observed reference universe"),
            mo.hstack(
                [
                    mo.image(str(model_v1_run.figure_paths["utility_distribution"])),
                    mo.image(str(model_v1_run.figure_paths["utility_map"])),
                ]
            ),
            mo.md(
                "These displays show interpolation support, ranking, and spatial patterning; "
                "they are not maps of causal willingness to pay."
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## 9. Robustness and numerical verification

    Deployment depends more on stable ranking than on a single coefficient's p-value. The
    primary observed-neighborhood scores are compared with alternative availability
    windows, a fit without built area, and a fit excluding the five highest-volume
    neighborhoods. The gate also requires Biogeme convergence, derivative checks, and
    agreement between the fast and reference estimators.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    mo.hstack(
        [
            mo.ui.table(
                model_v1_run.robustness.rank_correlations.reset_index(names="fit")
            ),
            mo.image(str(model_v1_run.figure_paths["robustness"])),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    mo.hstack(
        [
            mo.vstack(
                [
                    mo.md("### Fast estimator vs Biogeme"),
                    mo.ui.table(model_v1_run.estimator_comparison),
                ]
            ),
            mo.vstack(
                [
                    mo.md("### Analytic derivative check"),
                    mo.ui.table(model_v1_run.derivative_check),
                ]
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## 10. Gate dashboard

    The gates are automatic and fail closed. They are not subjective checklist boxes: each
    status is computed from run evidence. G08 publishes a usable scorer only when G00-G07
    all pass. Otherwise evidence is retained while normal candidate scoring is blocked.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    _gate_dashboard = model_v1_run.gate_status.copy()
    _gate_dashboard["symbol"] = _gate_dashboard["status"].map(
        {"passed": "PASS", "failed": "FAIL", "not_evaluable": "N/E"}
    )
    mo.ui.table(_gate_dashboard.loc[:, ["gate_id", "symbol", "gate", "evidence"]])
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    _result_message = (
        "The model passed every gate. The versioned artifact is enabled for guarded "
        "candidate-site scoring within its observed feature and spatial support."
        if model_v1_run.status == "usable"
        else "The analysis completed, but at least one required gate failed. This is a "
        "coherent negative result: the artifact is preserved for research and the "
        "candidate scorer refuses normal use."
    )
    mo.callout(
        mo.md(f"""### Decision

    {_result_message}"""),
        kind="success" if model_v1_run.status == "usable" else "danger",
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## 11. Candidate-scoring contract

    A usable artifact accepts raw proposed-site rows with a unique `candidate_id`,
    longitude/latitude (or a declared-CRS geometry), and raw columns required by the
    selected features. Frozen transformations from `model.json` are applied; no training
    statistic is recomputed from candidates.

    ```python
    from housing_choice.modeling import load_model_v1, score_candidate_developments

    model = load_model_v1("artifacts/model_v1/model.json")
    result = score_candidate_developments(candidate_frame, model)

    result.scores
    result.contributions
    result.comparables
    ```

    `scores` includes covariate utility and odds versus the median profile, reference
    percentile, a calibrated probability against the frozen observed-neighborhood universe
    under equal static exposure, coefficient intervals, and support flags. The standardized
    probability is useful for consistent scenario comparison but is **not** a sales or
    market-share forecast.

    A candidate outside any observed feature range or the spatial convex hull is reported
    but marked `decision_eligible = False`. A failed artifact raises
    `ModelV1ScoringError` before transformation or scoring.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_config, pd):
    _artifact_rows = pd.DataFrame(
        [
            ("Model", model_v1_config.artifact_directory / "model.json"),
            ("Gate evidence", model_v1_config.artifact_directory / "gate-status.json"),
            ("Manifest", model_v1_config.artifact_directory / "manifest.json"),
            (
                "Analysis report",
                model_v1_config.documentation_directory / "analysis-report.md",
            ),
            (
                "Validation report",
                model_v1_config.documentation_directory / "validation-results.md",
            ),
            (
                "Robustness report",
                model_v1_config.documentation_directory / "robustness-results.md",
            ),
            ("Model card", model_v1_config.documentation_directory / "model-card.md"),
        ],
        columns=["Output", "Path"],
    )
    mo.ui.table(_artifact_rows)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## 12. Limitations and verification priorities

    - **Association, not causation.** Coefficients can reflect developer, agency,
      land-market, and infrastructure placement decisions.
    - **First observation is only an entry proxy.** Construction and formal sales-launch
      dates are unavailable.
    - **Outcome-history availability.** Recent purchases proxy active supply; true listings
      and inventory are unavailable.
    - **Temporal mismatch.** Most static features are measured in 2025 and attached to
      earlier purchases.
    - **No rejected sites.** Validation cannot learn from feasible developments that were
      considered and never built.
    - **Limited complete episodes.** Right-censored entries are excluded, and the nested
      uncertainty calculation remains based on a small number of outer episodes.
    - **Aggregate alternatives.** Household heterogeneity and price sensitivity cannot be
      estimated.
    - **IIA.** The multinomial logit assumes proportional substitution.
    - **Partial uncertainty.** Score intervals include coefficient covariance, not
      entrant-intercept calibration, specification-selection, or data-generating
      uncertainty.
    - **Internal validation only.** The next new data vintage should be scored prospectively
      before any refit or feature change.

    Within current constraints, the defensible claim is narrow: model v1 can be used to
    rank in-support proposed neighborhoods and compare their standardized relative utility
    only if the covariate model beats the calibrated entrant benchmark under nested
    entry-episode validation and every numerical gate passes.
    """)
    return


if __name__ == "__main__":
    app.run()
