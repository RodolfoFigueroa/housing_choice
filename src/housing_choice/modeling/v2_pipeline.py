from __future__ import annotations

import hashlib
import importlib.metadata
import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import matplotlib as mpl
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from housing_choice.modeling.estimation import run_derivative_check
from housing_choice.modeling.v1_analysis import (
    TrainingMatrices,
    build_entry_episodes,
    build_training_matrices,
    calibrate_entry_intercept,
)
from housing_choice.modeling.v2_analysis import (
    BootstrapResult,
    ConstrainedMNLFit,
    HoldoutSelectionResult,
    LambdaTuningResult,
    ModelV2Spec,
    PreparedModelV2Data,
    RobustnessResult,
    bootstrap_final_coefficients,
    build_model_v2_specs,
    fit_constrained_ridge_mnl,
    model_spec_frame,
    prepare_model_v2_data,
    run_holdout_selection,
    run_lambda_tuning,
    run_robustness_analysis,
    score_entry_episodes,
)
from housing_choice.modeling.v2_config import ModelV2Config, load_model_v2_config
from housing_choice.modeling.v2_reference import fit_biogeme_model_v2

if TYPE_CHECKING:
    from collections.abc import Mapping

    from housing_choice.modeling.v1_config import ModelV1Config


@dataclass(frozen=True)
class ModelV2Run:
    config: ModelV2Config
    data: PreparedModelV2Data
    specs: Mapping[str, ModelV2Spec]
    model_specs: pd.DataFrame
    input_summary: pd.DataFrame
    entry_summary: pd.DataFrame
    choice_set_audit: pd.DataFrame
    tuning: LambdaTuningResult
    selection: HoldoutSelectionResult
    final_fit: ConstrainedMNLFit
    unconstrained_fit: ConstrainedMNLFit
    deployment_entry_intercept: float
    bootstrap: BootstrapResult
    robustness: RobustnessResult
    biogeme_artifact: Mapping[str, object]
    derivative_check: pd.DataFrame
    coefficient_table: pd.DataFrame
    estimator_comparison: pd.DataFrame
    gate_status: pd.DataFrame
    warning_status: pd.DataFrame
    model_artifact: Mapping[str, Any]
    manifest: Mapping[str, Any]
    figure_paths: Mapping[str, Path]

    @property
    def status(self) -> str:
        return str(self.model_artifact["status"])


def run_model_v2(
    config: ModelV2Config | str | Path = "config/model_v2.toml",
    *,
    data_path: str | Path,
    project_root: str | Path | None = None,
    write_outputs: bool = True,
) -> ModelV2Run:
    root = Path(project_root) if project_root is not None else Path.cwd()
    resolved_config = (
        config
        if isinstance(config, ModelV2Config)
        else load_model_v2_config(config, project_root=root)
    )
    data = prepare_model_v2_data(data_path, resolved_config)
    specs = build_model_v2_specs(data, resolved_config)
    specs_frame = model_spec_frame(specs)
    input_summary = _input_summary(data)
    config_for_v1 = cast("ModelV1Config", resolved_config)
    full_matrices = build_training_matrices(data.base, config_for_v1)
    episodes, episode_audit = build_entry_episodes(
        data.base,
        config_for_v1,
        full_matrices,
    )
    entry_summary = _entry_summary(episode_audit)
    choice_set_audit = _choice_set_audit(full_matrices)

    tuning = run_lambda_tuning(data, resolved_config, specs)
    selection = run_holdout_selection(data, resolved_config, specs, tuning)
    selected_spec = specs[selection.selected_spec_id]
    final_fit = fit_constrained_ridge_mnl(
        selected_spec,
        data,
        full_matrices,
        resolved_config,
        selection.selected_lambda,
    )
    unconstrained_fit = fit_constrained_ridge_mnl(
        selected_spec,
        data,
        full_matrices,
        resolved_config,
        selection.selected_lambda,
        constrained=False,
        initial_coefficients=final_fit.coefficients,
    )
    deployment_records = score_entry_episodes(
        selected_spec,
        final_fit.coefficient_map,
        data,
        episodes,
        validation_years=resolved_config.rolling_years,
    )
    deployment_entry_intercept = calibrate_entry_intercept(
        deployment_records,
        config_for_v1,
    )
    bootstrap = bootstrap_final_coefficients(
        final_fit,
        selected_spec,
        data,
        full_matrices,
        resolved_config,
    )
    robustness = run_robustness_analysis(
        data,
        resolved_config,
        selected_spec,
        selection.selected_lambda,
    )
    biogeme_artifact = fit_biogeme_model_v2(
        selected_spec,
        data,
        full_matrices,
        resolved_config,
        selection.selected_lambda,
    )
    derivative_check = run_derivative_check(biogeme_artifact)
    coefficient_table = _coefficient_table(
        data,
        selected_spec,
        final_fit,
        unconstrained_fit,
        bootstrap,
        resolved_config,
    )
    estimator_comparison = _estimator_comparison(
        final_fit,
        biogeme_artifact,
    )
    gate_status = _gate_status(
        resolved_config,
        data,
        specs,
        choice_set_audit,
        final_fit,
        biogeme_artifact,
        derivative_check,
        estimator_comparison,
    )
    warning_status = _warning_status(
        resolved_config,
        selected_spec,
        selection,
        final_fit,
        unconstrained_fit,
        bootstrap,
        robustness,
    )
    manifest = _run_manifest(root, data, resolved_config)
    model_artifact = _model_artifact(
        data=data,
        config=resolved_config,
        spec=selected_spec,
        selection=selection,
        final_fit=final_fit,
        unconstrained_fit=unconstrained_fit,
        deployment_entry_intercept=deployment_entry_intercept,
        bootstrap=bootstrap,
        gate_status=gate_status,
        warning_status=warning_status,
        manifest=manifest,
    )
    figure_paths: dict[str, Path] = {}
    run = ModelV2Run(
        config=resolved_config,
        data=data,
        specs=specs,
        model_specs=specs_frame,
        input_summary=input_summary,
        entry_summary=entry_summary,
        choice_set_audit=choice_set_audit,
        tuning=tuning,
        selection=selection,
        final_fit=final_fit,
        unconstrained_fit=unconstrained_fit,
        deployment_entry_intercept=deployment_entry_intercept,
        bootstrap=bootstrap,
        robustness=robustness,
        biogeme_artifact=biogeme_artifact,
        derivative_check=derivative_check,
        coefficient_table=coefficient_table,
        estimator_comparison=estimator_comparison,
        gate_status=gate_status,
        warning_status=warning_status,
        model_artifact=model_artifact,
        manifest=manifest,
        figure_paths=figure_paths,
    )
    if write_outputs:
        figure_paths.update(write_model_v2_outputs(run))
    return run


def write_model_v2_outputs(run: ModelV2Run) -> dict[str, Path]:
    artifact_dir = run.config.artifact_directory
    docs_dir = run.config.documentation_directory
    figure_dir = run.config.figure_directory
    artifact_dir.mkdir(parents=True, exist_ok=True)
    docs_dir.mkdir(parents=True, exist_ok=True)
    figure_dir.mkdir(parents=True, exist_ok=True)

    _write_json(artifact_dir / "manifest.json", run.manifest)
    _write_json(artifact_dir / "model.json", run.model_artifact)
    _write_json(
        artifact_dir / "gate-status.json",
        run.gate_status.to_dict(orient="records"),
    )
    _write_json(
        artifact_dir / "warning-status.json",
        run.warning_status.to_dict(orient="records"),
    )
    frames = {
        "model-specifications.csv": run.model_specs,
        "feature-audit.csv": run.data.feature_audit,
        "transform-catalog.csv": run.data.transform_catalog,
        "lambda-comparison.csv": run.tuning.comparison,
        "tuning-fits.csv": run.tuning.fit_summary,
        "tuning-coefficients.csv": run.tuning.coefficients,
        "holdout-comparison.csv": run.selection.comparison,
        "holdout-episode-metrics.csv": run.selection.episode_metrics,
        "holdout-bootstrap.csv": run.selection.bootstrap_summary,
        "coefficients.csv": run.coefficient_table,
        "coefficient-bootstrap-summary.csv": run.bootstrap.coefficient_summary,
        "coefficient-bootstrap-draws.csv": run.bootstrap.coefficient_draws,
        "robustness-reference-scores.csv": run.robustness.reference_scores,
        "robustness-rank-correlations.csv": (
            run.robustness.rank_correlations.reset_index(names="fit")
        ),
        "estimator-comparison.csv": run.estimator_comparison,
        "derivative-check.csv": run.derivative_check,
    }
    for filename, frame in frames.items():
        _write_csv(artifact_dir / filename, frame)
    figure_paths = _write_figures(run)
    _write_generated_docs(run, figure_paths)
    return figure_paths


def _input_summary(data: PreparedModelV2Data) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "artifact": "neighborhood_features",
                "path": str(data.base.neighborhood_features_path),
                "rows": len(data.base.neighborhood_raw),
                "columns": len(data.base.neighborhood_raw.columns),
                "sha256": _sha256(data.base.neighborhood_features_path),
            },
            {
                "artifact": "transactions",
                "path": str(data.base.transactions_path),
                "rows": len(data.base.transactions_raw),
                "columns": len(data.base.transactions_raw.columns),
                "sha256": _sha256(data.base.transactions_path),
            },
        ],
    )


def _entry_summary(episode_audit: pd.DataFrame) -> pd.DataFrame:
    return (
        episode_audit.groupby("validation_year", as_index=False)
        .agg(
            first_observed_entries=("neighborhood", "size"),
            complete_episodes=("complete_followup", "sum"),
            episode_choice_rows=("market_transactions", "sum"),
            candidate_choice_rows=("candidate_transactions", "sum"),
        )
        .sort_values("validation_year")
    )


def _choice_set_audit(matrices: TrainingMatrices) -> pd.DataFrame:
    checks = [
        {
            "check": "window_direction_is_trailing",
            "passed": matrices.choice_set.summary.loc[0, "window_direction"]
            == "trailing",
            "value": matrices.choice_set.summary.loc[0, "window_direction"],
        },
        {
            "check": "same_day_sales_excluded",
            "passed": not bool(
                matrices.choice_set.summary.loc[0, "same_day_sales_included"]
            ),
            "value": matrices.choice_set.summary.loc[0, "same_day_sales_included"],
        },
        {
            "check": "chosen_alternative_available",
            "passed": bool(
                matrices.availability[
                    np.arange(len(matrices.choices)),
                    matrices.choices,
                ].all()
            ),
            "value": "all retained choices available",
        },
        {
            "check": "at_least_two_alternatives",
            "passed": bool((matrices.availability.sum(axis=1) >= 2).all()),
            "value": int(matrices.availability.sum(axis=1).min()),
        },
    ]
    return pd.DataFrame(checks)


def _coefficient_table(  # noqa: PLR0913
    data: PreparedModelV2Data,
    spec: ModelV2Spec,
    fit: ConstrainedMNLFit,
    unconstrained_fit: ConstrainedMNLFit,
    bootstrap: BootstrapResult,
    config: ModelV2Config,
) -> pd.DataFrame:
    transform = data.transform_catalog.set_index("model_column")
    frame = pd.DataFrame(
        {
            "feature": spec.all_features,
            "coefficient": fit.coefficients,
            "unconstrained_coefficient": unconstrained_fit.coefficients,
            "component": [
                "interpretable" if value in spec.interpretable_features else "spatial"
                for value in spec.all_features
            ],
            "at_boundary": [
                bool(
                    value in spec.interpretable_features
                    and coefficient <= config.coefficient_boundary_tolerance
                )
                for value, coefficient in zip(
                    spec.all_features,
                    fit.coefficients,
                    strict=True,
                )
            ],
        },
    )
    frame["family"] = frame["feature"].map(transform["family"])
    frame["description"] = frame["feature"].map(transform["description"])
    return frame.merge(
        bootstrap.coefficient_summary,
        on="feature",
        how="left",
        validate="one_to_one",
    )


def _estimator_comparison(
    fit: ConstrainedMNLFit,
    artifact: Mapping[str, object],
) -> pd.DataFrame:
    parameters = cast("pd.DataFrame", artifact["estimated_parameters"])
    biogeme = parameters.set_index("feature")["Value"].astype(float)
    biogeme_penalized_objective = cast("float", artifact["penalized_objective"])
    rows = [
        {
            "feature": feature,
            "fast_coefficient": coefficient,
            "biogeme_coefficient": float(biogeme[feature]),
            "absolute_difference": abs(coefficient - float(biogeme[feature])),
        }
        for feature, coefficient in fit.coefficient_map.items()
    ]
    rows.append(
        {
            "feature": "__penalized_objective__",
            "fast_coefficient": fit.penalized_objective,
            "biogeme_coefficient": biogeme_penalized_objective,
            "absolute_difference": abs(
                fit.penalized_objective - biogeme_penalized_objective
            ),
        },
    )
    return pd.DataFrame(rows)


def _gate_status(  # noqa: PLR0913
    config: ModelV2Config,
    data: PreparedModelV2Data,
    specs: Mapping[str, ModelV2Spec],
    choice_set_audit: pd.DataFrame,
    fit: ConstrainedMNLFit,
    biogeme_artifact: Mapping[str, object],
    derivative_check: pd.DataFrame,
    estimator_comparison: pd.DataFrame,
) -> pd.DataFrame:
    interpretable = fit.coefficients[: len(fit.interpretable_features)]
    biogeme_summary = cast("Mapping[str, object]", biogeme_artifact["summary_row"])
    derivative_row = derivative_check.iloc[0]
    rows = [
        (
            "G00",
            "forecasting_estimand",
            True,
            (
                "static interpretable utility plus a separately reported "
                "spatial adjustment"
            ),
        ),
        (
            "G01",
            "feature_contract",
            len(specs) == 19
            and len(data.transforms) == 31
            and all(spec.employment_features for spec in specs.values()),
            f"{len(specs)} eligible specs; {len(data.transforms)} frozen transforms",
        ),
        (
            "G02",
            "choice_set_no_lookahead",
            bool(choice_set_audit["passed"].all()),
            "; ".join(
                f"{row.check}={row.passed}"
                for row in choice_set_audit.itertuples(index=False)
            ),
        ),
        (
            "G03",
            "constrained_estimation",
            fit.converged
            and bool((interpretable >= -config.coefficient_boundary_tolerance).all()),
            (
                f"converged={fit.converged}; max projected gradient="
                f"{fit.maximum_projected_gradient:.3g}"
            ),
        ),
        (
            "G04",
            "reference_estimator_and_derivatives",
            bool(biogeme_summary["algorithm_has_converged"])
            and float(estimator_comparison["absolute_difference"].max())
            <= max(
                config.coefficient_absolute_tolerance,
                config.log_likelihood_absolute_tolerance,
            )
            and bool(derivative_row["check_completed"])
            and float(derivative_row["max_abs_gradient_error"])
            <= config.derivative_gradient_absolute_tolerance
            and float(derivative_row["max_abs_hessian_error"])
            <= config.derivative_hessian_absolute_tolerance,
            (
                f"max estimator difference="
                f"{estimator_comparison['absolute_difference'].max():.3g}; "
                f"gradient error={derivative_row['max_abs_gradient_error']:.3g}; "
                f"hessian error={derivative_row['max_abs_hessian_error']:.3g}"
            ),
        ),
        (
            "G05",
            "nondegenerate_interpretable_utility",
            bool((interpretable > config.coefficient_boundary_tolerance).any()),
            (
                f"{int((interpretable > config.coefficient_boundary_tolerance).sum())} "
                "interpretable coefficients above boundary tolerance"
            ),
        ),
    ]
    return pd.DataFrame(
        [
            {
                "gate_id": gate_id,
                "gate": gate,
                "severity": "hard",
                "status": "passed" if passed else "failed",
                "evidence": evidence,
            }
            for gate_id, gate, passed, evidence in rows
        ],
    )


def _warning_status(  # noqa: PLR0913
    config: ModelV2Config,
    spec: ModelV2Spec,
    selection: HoldoutSelectionResult,
    fit: ConstrainedMNLFit,
    unconstrained_fit: ConstrainedMNLFit,
    bootstrap: BootstrapResult,
    robustness: RobustnessResult,
) -> pd.DataFrame:
    coefficient_map = fit.coefficient_map
    employment_at_zero = all(
        coefficient_map[feature] <= config.coefficient_boundary_tolerance
        for feature in spec.employment_features
    )
    sign_conflicts = [
        feature
        for feature in spec.interpretable_features
        if unconstrained_fit.coefficient_map[feature] < 0
    ]
    high_boundary = (
        bootstrap.coefficient_summary.loc[
            bootstrap.coefficient_summary["feature"].isin(spec.interpretable_features)
            & bootstrap.coefficient_summary["boundary_frequency"].ge(0.5),
            "feature",
        ]
        .astype(str)
        .tolist()
    )
    rows = [
        (
            "W01",
            "holdout_benchmark",
            float(
                selection.comparison.loc[
                    selection.comparison["selected_model"], "mean_delta_loss"
                ].iloc[0]
            )
            >= 0,
            (
                "mean model-minus-benchmark loss="
                f"{selection.bootstrap_summary.loc[0, 'mean_delta_loss']:.4f}"
            ),
        ),
        (
            "W02",
            "employment_block_at_boundary",
            employment_at_zero,
            (
                "all selected employment coefficients are zero"
                if employment_at_zero
                else "at least one selected employment coefficient is positive"
            ),
        ),
        (
            "W03",
            "unconstrained_sign_conflict",
            bool(sign_conflicts),
            ", ".join(sign_conflicts) or "none",
        ),
        (
            "W04",
            "bootstrap_boundary_instability",
            bool(high_boundary),
            ", ".join(high_boundary) or "none",
        ),
        (
            "W05",
            "availability_window_rank_sensitivity",
            robustness.median_rank_correlation < config.minimum_rank_correlation,
            f"median Spearman correlation={robustness.median_rank_correlation:.3f}",
        ),
    ]
    return pd.DataFrame(
        [
            {
                "warning_id": warning_id,
                "warning": warning,
                "triggered": triggered,
                "evidence": evidence,
            }
            for warning_id, warning, triggered, evidence in rows
        ],
    )


def _model_artifact(  # noqa: PLR0913
    *,
    data: PreparedModelV2Data,
    config: ModelV2Config,
    spec: ModelV2Spec,
    selection: HoldoutSelectionResult,
    final_fit: ConstrainedMNLFit,
    unconstrained_fit: ConstrainedMNLFit,
    deployment_entry_intercept: float,
    bootstrap: BootstrapResult,
    gate_status: pd.DataFrame,
    warning_status: pd.DataFrame,
    manifest: Mapping[str, Any],
) -> dict[str, Any]:
    all_features = spec.all_features
    reference_profile = {
        feature: float(data.neighborhood_features[feature].median())
        for feature in all_features
    }
    feature_support = {
        feature: {
            "min": float(data.neighborhood_features[feature].min()),
            "max": float(data.neighborhood_features[feature].max()),
            "mean": float(data.neighborhood_features[feature].mean()),
            "std": float(data.neighborhood_features[feature].std(ddof=0)),
        }
        for feature in all_features
    }
    reference_neighborhoods = data.neighborhood_features.loc[
        :,
        ["name_detail", *all_features],
    ].rename(columns={"name_detail": "neighborhood"})
    centroids = data.neighborhood_features.geometry.centroid
    status = "usable" if gate_status["status"].eq("passed").all() else "diagnostic_only"
    warnings = (
        warning_status.loc[
            warning_status["triggered"],
            "warning",
        ]
        .astype(str)
        .tolist()
    )
    draw_matrix = (
        bootstrap.coefficient_draws.pivot_table(
            index="resample",
            columns="feature",
            values="coefficient",
        )
        .loc[:, list(all_features)]
        .to_numpy(dtype=float)
    )
    transform_rows = data.transform_catalog.loc[
        data.transform_catalog["model_column"].isin(all_features)
    ]
    return {
        "schema_version": 2,
        "model_id": config.model_id,
        "status": status,
        "validation_label": (
            "2023-2024 model-selection holdout; no untouched external validation"
        ),
        "estimand": (
            "relative static site utility conditional on the historical choice set; "
            "associational, not causal"
        ),
        "selected_spec_id": spec.spec_id,
        "job_representation": spec.job_representation,
        "cluster_representation": spec.cluster_representation,
        "ridge_penalty": final_fit.ridge_penalty,
        "interpretable_features": list(spec.interpretable_features),
        "spatial_features": list(spec.spatial_features),
        "employment_features": list(spec.employment_features),
        "all_features": list(all_features),
        "coefficients": final_fit.coefficient_map,
        "unconstrained_coefficients": unconstrained_fit.coefficient_map,
        "boundary_flags": {
            feature: bool(
                feature in spec.interpretable_features
                and final_fit.coefficient_map[feature]
                <= config.coefficient_boundary_tolerance
            )
            for feature in all_features
        },
        "coefficient_bootstrap": {
            "resamples": config.coefficient_bootstrap_resamples,
            "successful_resamples": bootstrap.successful_resamples,
            "feature_order": list(all_features),
            "covariance": bootstrap.covariance.tolist(),
            "coefficient_draws": draw_matrix.tolist(),
            "summary": bootstrap.coefficient_summary.to_dict(orient="records"),
        },
        "entry_intercept": deployment_entry_intercept,
        "validation_entry_intercept": selection.entry_intercept,
        "entry_followup_days": config.entry_followup_days,
        "confidence_level": config.confidence_level,
        "uncertainty_scope": (
            "coefficient bootstrap only; entrant-intercept, feature-scenario, "
            "future supply, and data-generating uncertainty are excluded"
        ),
        "training_crs": config.training_crs,
        "centroid_origin": {
            "x": data.base.centroid_origin_x,
            "y": data.base.centroid_origin_y,
        },
        "base_feature_catalog": _records_without_nan(data.base.feature_catalog),
        "transforms": _records_without_nan(transform_rows),
        "reference_profile": reference_profile,
        "feature_support": feature_support,
        "reference_neighborhoods": reference_neighborhoods.to_dict(orient="records"),
        "spatial_support_wkt": centroids.union_all().convex_hull.wkt,
        "holdout": {
            "episodes": len(selection.selected_episode_metrics),
            "mean_loss": float(
                selection.selected_episode_metrics["binary_loss"].mean()
            ),
            "mean_delta_loss": float(
                selection.selected_episode_metrics["delta_loss"].mean()
            ),
            "bootstrap": selection.bootstrap_summary.to_dict(orient="records")[0],
        },
        "warnings": warnings,
        "gate_status": gate_status.to_dict(orient="records"),
        "warning_status": warning_status.to_dict(orient="records"),
        "manifest_sha256": _canonical_sha256(manifest),
    }


def _run_manifest(
    root: Path,
    data: PreparedModelV2Data,
    config: ModelV2Config,
) -> dict[str, Any]:
    source_paths = sorted(
        (root / "src" / "housing_choice" / "modeling").glob("v2_*.py")
    )
    return {
        "schema_version": 2,
        "model_id": config.model_id,
        "data": {
            "neighborhood_features": _file_record(data.base.neighborhood_features_path),
            "transactions": _file_record(data.base.transactions_path),
        },
        "configuration": _file_record(root / "config" / "model_v2.toml"),
        "sources": [_file_record(path) for path in source_paths],
        "environment": {
            package: importlib.metadata.version(package)
            for package in (
                "biogeme",
                "geopandas",
                "marimo",
                "matplotlib",
                "numpy",
                "pandas",
                "scipy",
            )
        },
    }


def _write_figures(run: ModelV2Run) -> dict[str, Path]:
    mpl.rcParams.update(
        {
            "axes.spines.top": False,
            "axes.spines.right": False,
            "figure.dpi": 120,
            "svg.hashsalt": run.config.model_id,
        },
    )
    paths = {
        "lambda_selection": run.config.figure_directory / "lambda-selection.svg",
        "model_comparison": run.config.figure_directory / "model-comparison.svg",
        "coefficients": run.config.figure_directory / "coefficients.svg",
        "utility_decomposition": run.config.figure_directory
        / "utility-decomposition.svg",
        "utility_map": run.config.figure_directory / "utility-map.svg",
        "partial_effects": run.config.figure_directory / "partial-effects.svg",
        "robustness": run.config.figure_directory / "robustness.svg",
    }
    _figure_lambda_selection(run, paths["lambda_selection"])
    _figure_model_comparison(run, paths["model_comparison"])
    _figure_coefficients(run, paths["coefficients"])
    _figure_utility_decomposition(run, paths["utility_decomposition"])
    _figure_utility_map(run, paths["utility_map"])
    _figure_partial_effects(run, paths["partial_effects"])
    _figure_robustness(run, paths["robustness"])
    return paths


def _figure_lambda_selection(run: ModelV2Run, path: Path) -> None:
    summary = run.tuning.comparison.groupby("ridge_penalty", as_index=False).agg(
        median_loss=("mean_loss", "median"),
        minimum_loss=("mean_loss", "min"),
        maximum_loss=("mean_loss", "max"),
    )
    figure, axis = plt.subplots(figsize=(7.5, 4.5))
    axis.plot(
        summary["ridge_penalty"], summary["median_loss"], marker="o", label="median"
    )
    axis.fill_between(
        summary["ridge_penalty"],
        summary["minimum_loss"],
        summary["maximum_loss"],
        alpha=0.2,
        label="candidate range",
    )
    axis.set_xscale("symlog", linthresh=0.005)
    axis.set_xlabel("Ridge penalty")
    axis.set_ylabel("2021-2022 mean episode loss")
    axis.set_title("Pre-holdout regularization tuning")
    axis.legend(frameon=False)
    figure.tight_layout()
    figure.savefig(path)
    plt.close(figure)


def _figure_model_comparison(run: ModelV2Run, path: Path) -> None:
    frame = run.selection.comparison
    figure, axis = plt.subplots(figsize=(8, 5))
    colors = np.where(frame["selected_model"], "#D55E00", "#0072B2")
    axis.scatter(
        frame["interpretable_parameters"],
        frame["mean_loss"],
        c=colors,
        alpha=0.85,
    )
    selected = frame.loc[frame["selected_model"]].iloc[0]
    axis.annotate(
        str(selected["spec_id"]),
        (selected["interpretable_parameters"], selected["mean_loss"]),
        xytext=(8, 8),
        textcoords="offset points",
    )
    axis.axhline(
        float(frame["mean_loss"].min()) + run.config.loss_tie_tolerance,
        color="#6B7280",
        linestyle="--",
        label="best + tie tolerance",
    )
    axis.set_xlabel("Declared interpretable coefficients")
    axis.set_ylabel("2023-2024 mean episode loss")
    axis.set_title("Candidate-family selection")
    axis.legend(frameon=False)
    figure.tight_layout()
    figure.savefig(path)
    plt.close(figure)


def _figure_coefficients(run: ModelV2Run, path: Path) -> None:
    frame = run.coefficient_table.sort_values("component")
    y = np.arange(len(frame))
    figure, axis = plt.subplots(figsize=(8, max(5, 0.45 * len(frame))))
    axis.errorbar(
        frame["coefficient"],
        y,
        xerr=np.clip(
            np.vstack(
                [
                    frame["coefficient"] - frame["ci_lower"],
                    frame["ci_upper"] - frame["coefficient"],
                ],
            ),
            0,
            None,
        ),
        fmt="o",
        label="constrained (90% bootstrap interval)",
    )
    axis.scatter(
        frame["unconstrained_coefficient"],
        y,
        marker="x",
        color="#D55E00",
        label="unconstrained diagnostic",
    )
    axis.axvline(0, color="#6B7280", linewidth=1)
    axis.set_yticks(y, frame["feature"])
    axis.set_xlabel("Utility coefficient")
    axis.set_title("Final constrained and unconstrained estimates")
    axis.legend(frameon=False)
    figure.tight_layout()
    figure.savefig(path)
    plt.close(figure)


def _reference_utility_frame(run: ModelV2Run) -> pd.DataFrame:
    spec = run.specs[run.selection.selected_spec_id]
    features = run.data.neighborhood_features
    interpretable_x = features.loc[:, list(spec.interpretable_features)].to_numpy(
        dtype=float
    )
    spatial_x = features.loc[:, list(spec.spatial_features)].to_numpy(dtype=float)
    interpretable_beta = run.final_fit.coefficients[: len(spec.interpretable_features)]
    spatial_beta = run.final_fit.coefficients[len(spec.interpretable_features) :]
    return pd.DataFrame(
        {
            "neighborhood": features["name_detail"].to_numpy(),
            "interpretable_utility": interpretable_x @ interpretable_beta,
            "spatial_adjustment": spatial_x @ spatial_beta,
            "total_utility": (
                interpretable_x @ interpretable_beta + spatial_x @ spatial_beta
            ),
        },
        index=features.index,
    )


def _figure_utility_decomposition(run: ModelV2Run, path: Path) -> None:
    frame = _reference_utility_frame(run)
    figure, axis = plt.subplots(figsize=(7, 5))
    points = axis.scatter(
        frame["interpretable_utility"],
        frame["spatial_adjustment"],
        c=frame["total_utility"],
        cmap="viridis",
    )
    axis.set_xlabel("Interpretable utility")
    axis.set_ylabel("Spatial adjustment")
    axis.set_title("Observed-neighborhood utility decomposition")
    figure.colorbar(points, ax=axis, label="Total utility")
    figure.tight_layout()
    figure.savefig(path)
    plt.close(figure)


def _figure_utility_map(run: ModelV2Run, path: Path) -> None:
    utility = _reference_utility_frame(run)
    mapped = run.data.neighborhood_features.join(utility[["total_utility"]])
    figure, axis = plt.subplots(figsize=(7, 7))
    mapped.plot(
        column="total_utility",
        cmap="viridis",
        legend=True,
        edgecolor="white",  # ty: ignore[invalid-argument-type]
        linewidth=0.4,
        ax=axis,
    )
    axis.set_axis_off()
    axis.set_title("Total fitted utility in the observed spatial support")
    figure.tight_layout()
    figure.savefig(path)
    plt.close(figure)


def _figure_partial_effects(run: ModelV2Run, path: Path) -> None:
    spec = run.specs[run.selection.selected_spec_id]
    frame = run.data.neighborhood_features
    columns = 2
    rows = int(np.ceil(len(spec.interpretable_features) / columns))
    figure, axes = plt.subplots(rows, columns, figsize=(10, 3.2 * rows))
    for axis, feature in zip(
        np.asarray(axes).flat, spec.interpretable_features, strict=False
    ):
        values = np.linspace(
            float(frame[feature].min()), float(frame[feature].max()), 100
        )
        beta = run.final_fit.coefficient_map[feature]
        reference = float(frame[feature].median())
        axis.plot(values, (values - reference) * beta)
        axis.axhline(0, color="#6B7280", linewidth=0.8)
        axis.set_title(feature)
        axis.set_xlabel("Transformed feature value")
        axis.set_ylabel("Partial relative utility")
    for axis in np.asarray(axes).flat[len(spec.interpretable_features) :]:
        axis.set_visible(False)
    figure.suptitle("Partial effects with all other attributes held fixed", y=1.01)
    figure.tight_layout()
    figure.savefig(path, bbox_inches="tight")
    plt.close(figure)


def _figure_robustness(run: ModelV2Run, path: Path) -> None:
    correlations = run.robustness.rank_correlations
    figure, axis = plt.subplots(figsize=(6, 5))
    image = axis.imshow(
        correlations.to_numpy(dtype=float), vmin=0, vmax=1, cmap="Blues"
    )
    axis.set_xticks(
        np.arange(len(correlations)), correlations.columns, rotation=30, ha="right"
    )
    axis.set_yticks(np.arange(len(correlations)), correlations.index)
    for row in range(len(correlations)):
        for column in range(len(correlations)):
            axis.text(
                column,
                row,
                f"{correlations.iloc[row, column]:.2f}",
                ha="center",
                va="center",
            )
    axis.set_title("Utility-rank sensitivity to availability window")
    figure.colorbar(image, ax=axis, label="Spearman correlation")
    figure.tight_layout()
    figure.savefig(path)
    plt.close(figure)


def _write_generated_docs(
    run: ModelV2Run,
    figure_paths: Mapping[str, Path],
) -> None:
    docs_dir = run.config.documentation_directory
    selected = run.selection.comparison.loc[
        run.selection.comparison["selected_model"]
    ].iloc[0]
    triggered = run.warning_status.loc[run.warning_status["triggered"]]
    warning_lines = (
        "\n".join(
            f"- **{row.warning}:** {row.evidence}"
            for row in triggered.itertuples(index=False)
        )
        or "- No warning-only diagnostics were triggered."
    )
    figure_links = {
        name: Path(os.path.relpath(path, docs_dir)).as_posix()
        for name, path in figure_paths.items()
    }
    analysis = f"""# Model v2 analysis report

Status: **{run.status}**<br>
Selected specification: `{run.selection.selected_spec_id}`<br>
Ridge penalty: `{run.selection.selected_lambda:g}`

The selected constrained model has mean 2023-2024 episode loss
`{selected["mean_loss"]:.6f}` and model-minus-benchmark loss
`{selected["mean_delta_loss"]:.6f}` over `{int(selected["episodes"])}` complete entry
episodes. This cohort selected the family and is not an untouched external validation
sample.

## Result

The production utility is the sum of an interpretable attribute component and an
unconstrained quadratic spatial adjustment. Active sales and built area are absent from
utility. Coefficients are associational and subject to preregistered nonnegative
behavioral bounds.

## Warnings

{warning_lines}

## Figures

- [Regularization tuning]({figure_links["lambda_selection"]})
- [Candidate comparison]({figure_links["model_comparison"]})
- [Coefficients]({figure_links["coefficients"]})
- [Utility decomposition]({figure_links["utility_decomposition"]})
- [Utility map]({figure_links["utility_map"]})
- [Partial effects]({figure_links["partial_effects"]})
"""
    model_card = f"""# Model v2 model card

## Intended use

Rank and compare potential neighborhood-development sites using static attributes that
can be supplied before construction. Primary outputs are relative utility and relative
odds against the median observed-neighborhood profile.

## Not intended for

Sales, absorption, price, causal willingness-to-pay, household-specific choices, or
unqualified extrapolation outside observed feature and spatial support.

## Release status

`{run.status}`. The scorer accepts only `usable` artifacts. Warning-only diagnostics do
not block release; failure of any hard gate does.

## Selected family

- Job representation: `{run.model_artifact["job_representation"]}`
- Cluster representation: `{run.model_artifact["cluster_representation"]}`
- Employment features: `{", ".join(run.model_artifact["employment_features"])}`
- Spatial adjustment: centered quadratic coordinates, reported separately

## Uncertainty

Intervals use `{run.config.coefficient_bootstrap_resamples}` choice-occasion bootstrap
refits. They exclude entrant-intercept, future supply, feature-scenario, and external
data-generating uncertainty.
"""
    validation = "# Model v2 selection and validation\n\n" + _markdown_table(
        run.selection.comparison
    )
    feature_audit = "# Model v2 frozen feature audit\n\n" + _markdown_table(
        run.data.feature_audit
    )
    scoring_reference = """# Model v2 scoring reference

Use `load_model_v2` and `score_candidate_developments_v2`. Candidate rows need a unique
`candidate_id`, declared-CRS geometry or longitude/latitude, access coding, and the raw
columns needed by the selected feature representation. Frozen training transformations
are applied automatically. Scores outside the observed attribute range or spatial hull
are returned with `decision_eligible=False`.

`standardized_entry_probability` compares one candidate with the frozen observed
reference universe. It is a scenario-normalized diagnostic, not expected market share.
"""
    for filename, contents in {
        "analysis-report.md": analysis,
        "model-card.md": model_card,
        "validation-results.md": validation,
        "feature-audit.md": feature_audit,
        "scoring-reference.md": scoring_reference,
    }.items():
        (docs_dir / filename).write_text(contents, encoding="utf-8")


def _markdown_table(frame: pd.DataFrame) -> str:
    display = frame.copy()
    for column in display.columns:
        display[column] = display[column].map(
            lambda value: str(value).replace("|", "\\|")
        )
    header = "| " + " | ".join(display.columns) + " |"
    separator = "| " + " | ".join("---" for _ in display.columns) + " |"
    rows = [
        "| " + " | ".join(map(str, row)) + " |"
        for row in display.itertuples(index=False, name=None)
    ]
    return "\n".join([header, separator, *rows]) + "\n"


def _records_without_nan(frame: pd.DataFrame) -> list[dict[str, object]]:
    return [
        {str(key): (None if pd.isna(value) else value) for key, value in row.items()}
        for row in frame.to_dict(orient="records")
    ]


def _write_json(path: Path, payload: object) -> None:
    path.write_text(
        json.dumps(payload, indent=2, sort_keys=True, default=_json_default),
        encoding="utf-8",
    )


def _write_csv(path: Path, frame: pd.DataFrame) -> None:
    frame.to_csv(path, index=False)


def _json_default(value: object) -> object:
    if isinstance(value, Path):
        return str(value)
    if isinstance(value, (np.integer, np.floating)):
        return value.item()
    if isinstance(value, np.bool_):
        return bool(value)
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    msg = f"cannot serialize {type(value).__name__}"
    raise TypeError(msg)


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as file_handle:
        for chunk in iter(lambda: file_handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _file_record(path: Path) -> dict[str, object]:
    return {
        "path": str(path),
        "bytes": path.stat().st_size,
        "sha256": _sha256(path),
    }


def _canonical_sha256(payload: Mapping[str, Any]) -> str:
    serialized = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        default=_json_default,
    ).encode()
    return hashlib.sha256(serialized).hexdigest()
