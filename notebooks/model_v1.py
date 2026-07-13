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

    This notebook is the executable analysis and audit trail. It selects one specification,
    checks it against a supply-only benchmark, refits it with Biogeme, and enables scoring
    only if every required gate passes.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. Decision question and interpretation

    > Given only attributes observable for a not-yet-built site, how attractive is that
    > site relative to neighborhoods observed in the historical social-housing purchase
    > environment?

    The model does **not** recover a causal household preference function. The data contain
    neighborhood-level attributes and completed purchases, but no household attributes,
    prices by alternative, listings, inventories, planned unit counts, or unbuilt-site
    counterfactuals. The output is a conditional, relative utility index—not expected sales,
    market share, absorption, price, or welfare.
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
    candidates, availability windows, validation cohorts, selection rules, numerical
    tolerances, the random seed, and output paths. The manifest hashes both input artifacts
    and modeling sources so a result can be tied to the code and data that produced it.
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
            ("Rolling validation", ", ".join(map(str, model_v1_config.rolling_years))),
            ("Nested outer years", ", ".join(map(str, model_v1_config.outer_years))),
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
            mo.md("### Observed development launch cohorts"),
            mo.ui.table(model_v1_run.launch_summary),
            mo.image(str(model_v1_run.figure_paths["launch_cohorts"])),
            mo.md(
                "Each development receives one validation observation at its first observed "
                "purchase, preventing high-volume developments from dominating model selection."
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

    The search is constrained to remain explainable with a small launch sample:

    1. Compare nonspatial, linear-spatial, and quadratic-spatial cores.
    2. Select the least complex core within one standard error of the lowest rolling loss.
    3. On that core only, consider one registered grouped job or industrial-cluster
       extension at a time.
    4. Retain extensions only when their coefficient sign is stable across required folds.
    5. Apply the one-standard-error rule again against the core and supply-only benchmark.

    At most one extension can enter the final model. A core without an extension—or failure
    to beat the benchmark—is an admissible and interpretable result.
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
    ## 6. Rolling launch validation and selection

    For validation year (y), estimation uses purchases strictly before January 1 of
    (y). Each development first observed in (y) is scored against then-active incumbents
    using only portable utility. Primary loss is negative log probability; `delta_loss`
    subtracts the equal-utility choice-set loss, so negative values beat the benchmark.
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
                f"after first choosing the **{model_v1_run.final_selection.selected_core_id}** core."
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md("""
    ## 7. Nested internal validation

    Model selection and evaluation must not use the same launch cohort. For each outer year
    2023-2025, selection uses only earlier rolling folds; the resulting specification is
    then evaluated on that outer year's developments. Development-level loss differences
    are bootstrapped with a one-sided 90% upper bound.

    Because no later untouched cohort exists, even a passing result is **internally
    validated**, not externally validated.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_config, model_v1_run):
    _nested = model_v1_run.nested_validation
    _nested_interpretation = (
        "beats the equal-utility benchmark under the preregistered uncertainty rule"
        if _nested.bootstrap_upper_bound < 0
        else "does not beat the equal-utility benchmark with the required uncertainty margin"
    )
    mo.vstack(
        [
            mo.ui.table(_nested.selections),
            mo.image(str(model_v1_run.figure_paths["nested_validation"])),
            mo.callout(
                mo.md(
                    f"Mean outer loss difference: `{_nested.mean_delta_loss:.4f}`; "
                    f"one-sided {model_v1_config.confidence_level:.0%} upper bound: "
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
    selected specification is then refit on all eligible transactions with Biogeme. Robust
    standard errors describe estimator uncertainty conditional on this specification and
    dataset; they do not undo model-selection uncertainty or make coefficients causal.
    """)
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    mo.vstack(
        [
            mo.ui.table(model_v1_run.coefficient_table),
            (
                mo.image(str(model_v1_run.figure_paths["coefficients"]))
                if "coefficients" in model_v1_run.figure_paths
                else mo.md("No portable coefficients exist for the selected benchmark.")
            ),
        ]
    )
    return


@app.cell(hide_code=True)
def _(mo, model_v1_run):
    mo.vstack(
        [
            mo.md("### Portable utility in the observed reference universe"),
            mo.hstack(
                [
                    mo.image(str(model_v1_run.figure_paths["utility_distribution"])),
                    mo.image(str(model_v1_run.figure_paths["utility_map"])),
                ]
            ),
            mo.md(
                "These displays reveal interpolation support and spatial patterning; they are "
                "not maps of causal willingness to pay."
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

    result.scores         # utility/odds, percentile, interval, support flags
    result.contributions  # feature differences from the reference profile
    result.comparables    # nearest observed neighborhoods in feature space
    ```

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
    - **Outcome-history availability.** Recent purchases proxy active supply; true listings
      and inventory are unavailable.
    - **Temporal mismatch.** Most static features are measured in 2025 and attached to
      earlier purchases.
    - **No rejected sites.** Validation cannot learn from feasible developments that were
      considered and never built.
    - **Aggregate alternatives.** Household heterogeneity and price sensitivity cannot be
      estimated.
    - **IIA.** The multinomial logit assumes proportional substitution.
    - **Internal validation only.** The next new data vintage should be scored prospectively
      before any refit or feature change.

    Within current constraints, the useful claim is narrow: model v1 either demonstrates
    stable internal evidence that portable attributes rank observed launches better than an
    equal-utility benchmark, or records why evidence is not strong enough for deployment.
    """)
    return


if __name__ == "__main__":
    app.run()
