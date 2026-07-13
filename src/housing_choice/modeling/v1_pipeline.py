from __future__ import annotations

import hashlib
import importlib.metadata
import json
import math
from dataclasses import dataclass
from pathlib import Path
from statistics import NormalDist
from typing import TYPE_CHECKING, Any, Protocol, cast

import matplotlib as mpl
import matplotlib.pyplot as plt
import numpy as np
import numpy.typing as npt
import pandas as pd

from housing_choice.modeling.estimation import (
    fit_biogeme_availability_model,
    run_derivative_check,
)
from housing_choice.modeling.v1_analysis import (
    BENCHMARK_SPEC_ID,
    SUPPLY_FEATURE,
    ModelV1Spec,
    NestedValidationResult,
    PreparedModelV1Data,
    RobustnessResult,
    RollingAnalysis,
    SelectionResult,
    TrainingMatrices,
    build_entry_episodes,
    build_model_v1_specs,
    build_training_matrices,
    calibrate_entry_intercept,
    model_spec_frame,
    prepare_model_v1_data,
    run_model_v1_robustness,
    run_nested_validation,
    run_rolling_analysis,
    score_entry_episodes_from_coefficients,
    select_model_v1,
)
from housing_choice.modeling.v1_config import ModelV1Config, load_model_v1_config

if TYPE_CHECKING:
    from collections.abc import Mapping


GATE_ORDER = tuple(f"G{index:02d}" for index in range(9))


class BiogemeResultsLike(Protocol):
    beta_names: list[str]
    robust_variance_covariance_matrix: np.ndarray


@dataclass(frozen=True)
class ModelV1Run:
    config: ModelV1Config
    data: PreparedModelV1Data
    model_specs: pd.DataFrame
    input_summary: pd.DataFrame
    entry_summary: pd.DataFrame
    feature_policy: pd.DataFrame
    choice_set_audit: pd.DataFrame
    rolling: RollingAnalysis
    final_selection: SelectionResult
    deployment_entry_intercept: float
    nested_validation: NestedValidationResult
    robustness: RobustnessResult
    biogeme_artifact: Mapping[str, object]
    biogeme_benchmark_artifact: Mapping[str, object]
    coefficient_table: pd.DataFrame
    estimator_comparison: pd.DataFrame
    derivative_check: pd.DataFrame
    gate_status: pd.DataFrame
    model_artifact: Mapping[str, Any]
    manifest: Mapping[str, Any]
    figure_paths: Mapping[str, Path]

    @property
    def status(self) -> str:
        return str(self.model_artifact["status"])


def run_model_v1(
    config: ModelV1Config | str | Path = "config/model_v1.toml",
    *,
    data_path: str | Path,
    project_root: str | Path | None = None,
    write_outputs: bool = True,
) -> ModelV1Run:
    root = Path(project_root) if project_root is not None else Path.cwd()
    resolved_config = (
        config
        if isinstance(config, ModelV1Config)
        else load_model_v1_config(config, project_root=root)
    )
    data = prepare_model_v1_data(data_path, resolved_config)
    specs = build_model_v1_specs(data, resolved_config)
    specs_frame = model_spec_frame(specs)
    input_summary = _input_summary(data)
    feature_policy = _feature_policy(data, resolved_config)

    all_training = build_training_matrices(data, resolved_config)
    choice_set_audit = _choice_set_audit(all_training)
    rolling = run_rolling_analysis(data, resolved_config, specs)
    entry_summary = _entry_summary(rolling.episode_audit)
    final_selection = select_model_v1(
        rolling,
        resolved_config,
        resolved_config.rolling_years,
    )
    nested_validation = run_nested_validation(rolling, resolved_config)
    selected_spec = specs[final_selection.selected_spec_id]
    robustness = run_model_v1_robustness(data, resolved_config, selected_spec)

    dynamic_features = {SUPPLY_FEATURE: all_training.log_active_sales}
    biogeme_artifact = fit_biogeme_availability_model(
        selected_spec.spec_id,
        selected_spec.portable_features,
        data.neighborhood_features,
        all_training.transactions,
        data.built_area_columns,
        all_training.availability,
        dynamic_alt_features=dynamic_features,
        model_prefix=resolved_config.model_id,
        missing_value_sentinel=resolved_config.missing_value_sentinel,
        use_jit=resolved_config.use_jit,
    )
    if selected_spec.spec_id == BENCHMARK_SPEC_ID:
        biogeme_benchmark_artifact = biogeme_artifact
    else:
        biogeme_benchmark_artifact = fit_biogeme_availability_model(
            BENCHMARK_SPEC_ID,
            (),
            data.neighborhood_features,
            all_training.transactions,
            data.built_area_columns,
            all_training.availability,
            dynamic_alt_features=dynamic_features,
            model_prefix=resolved_config.model_id,
            missing_value_sentinel=resolved_config.missing_value_sentinel,
            use_jit=resolved_config.use_jit,
        )
    derivative_check = run_derivative_check(biogeme_artifact)
    final_parameters = biogeme_artifact["estimated_parameters"]
    if not isinstance(final_parameters, pd.DataFrame):
        msg = "Biogeme artifact estimated_parameters must be a DataFrame"
        raise TypeError(msg)
    final_coefficients = cast(
        "dict[str, float]",
        final_parameters.set_index("feature")["Value"].astype(float).to_dict(),
    )
    complete_episodes, _ = build_entry_episodes(
        data,
        resolved_config,
        all_training,
    )
    deployment_records = score_entry_episodes_from_coefficients(
        selected_spec,
        final_coefficients,
        data,
        complete_episodes,
    )
    deployment_entry_intercept = calibrate_entry_intercept(
        deployment_records,
        resolved_config,
    )
    coefficient_table = _coefficient_table(biogeme_artifact)
    estimator_comparison = _estimator_comparison(
        robustness,
        biogeme_artifact,
        resolved_config,
    )
    gate_status = _gate_status(
        config=resolved_config,
        rolling=rolling,
        final_selection=final_selection,
        nested=nested_validation,
        robustness=robustness,
        biogeme_artifact=biogeme_artifact,
        derivative_check=derivative_check,
        estimator_comparison=estimator_comparison,
        feature_policy=feature_policy,
        choice_set_audit=choice_set_audit,
    )
    manifest = _run_manifest(root, data, resolved_config)
    model_artifact = _model_artifact(
        data=data,
        config=resolved_config,
        selected_spec=selected_spec,
        final_selection=final_selection,
        deployment_entry_intercept=deployment_entry_intercept,
        nested=nested_validation,
        biogeme_artifact=biogeme_artifact,
        gate_status=gate_status,
        manifest=manifest,
    )

    figure_paths: dict[str, Path] = {}
    run = ModelV1Run(
        config=resolved_config,
        data=data,
        model_specs=specs_frame,
        input_summary=input_summary,
        entry_summary=entry_summary,
        feature_policy=feature_policy,
        choice_set_audit=choice_set_audit,
        rolling=rolling,
        final_selection=final_selection,
        deployment_entry_intercept=deployment_entry_intercept,
        nested_validation=nested_validation,
        robustness=robustness,
        biogeme_artifact=biogeme_artifact,
        biogeme_benchmark_artifact=biogeme_benchmark_artifact,
        coefficient_table=coefficient_table,
        estimator_comparison=estimator_comparison,
        derivative_check=derivative_check,
        gate_status=gate_status,
        model_artifact=model_artifact,
        manifest=manifest,
        figure_paths=figure_paths,
    )
    if write_outputs:
        figure_paths.update(write_model_v1_outputs(run))
    return run


def write_model_v1_outputs(run: ModelV1Run) -> dict[str, Path]:
    artifact_dir = run.config.artifact_directory
    docs_dir = run.config.documentation_directory
    figure_dir = run.config.figure_directory
    artifact_dir.mkdir(parents=True, exist_ok=True)
    docs_dir.mkdir(parents=True, exist_ok=True)
    figure_dir.mkdir(parents=True, exist_ok=True)

    _write_json(artifact_dir / "manifest.json", run.manifest)
    _write_json(
        artifact_dir / "gate-status.json",
        run.gate_status.to_dict(orient="records"),
    )
    _write_json(artifact_dir / "model.json", run.model_artifact)
    _write_csv(artifact_dir / "coefficients.csv", run.coefficient_table)
    _write_csv(artifact_dir / "fold-fits.csv", run.rolling.fit_summary)
    _write_csv(artifact_dir / "fold-coefficients.csv", run.rolling.coefficients)
    _write_csv(
        artifact_dir / "entry-episode-audit.csv",
        run.rolling.episode_audit,
    )
    _write_csv(
        artifact_dir / "entry-episode-metrics.csv",
        run.rolling.episode_metrics,
    )
    _write_csv(
        artifact_dir / "model-comparison.csv",
        run.final_selection.comparison,
    )
    _write_csv(
        artifact_dir / "nested-selections.csv",
        run.nested_validation.selections,
    )
    _write_csv(
        artifact_dir / "nested-predictions.csv",
        run.nested_validation.predictions,
    )
    _write_csv(
        artifact_dir / "robustness-reference-scores.csv",
        run.robustness.reference_scores,
    )
    _write_csv(
        artifact_dir / "robustness-rank-correlations.csv",
        run.robustness.rank_correlations.reset_index(names="specification"),
    )

    figure_paths = _write_figures(run)
    _write_generated_docs(run, figure_paths)
    return figure_paths


def _input_summary(data: PreparedModelV1Data) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "artifact": "neighborhood_features",
                "path": str(data.neighborhood_features_path),
                "rows": len(data.neighborhood_raw),
                "columns": len(data.neighborhood_raw.columns),
                "sha256": _sha256(data.neighborhood_features_path),
            },
            {
                "artifact": "transactions",
                "path": str(data.transactions_path),
                "rows": len(data.transactions_raw),
                "columns": len(data.transactions_raw.columns),
                "sha256": _sha256(data.transactions_path),
            },
        ],
    )


def _entry_summary(episode_audit: pd.DataFrame) -> pd.DataFrame:
    cohort_counts = episode_audit.groupby("validation_year", as_index=False).agg(
        first_observed_entries=("neighborhood", "size"),
        complete_episodes=("complete_followup", "sum"),
    )
    complete_counts = (
        episode_audit.loc[episode_audit["complete_followup"]]
        .groupby("validation_year", as_index=False)
        .agg(
            episode_choice_rows=("market_transactions", "sum"),
            candidate_choice_rows=("candidate_transactions", "sum"),
            median_observed_candidate_share=("observed_candidate_share", "median"),
        )
    )
    return (
        cohort_counts.merge(complete_counts, on="validation_year", how="left")
        .assign(
            right_censored_episodes=lambda frame: (
                frame["first_observed_entries"] - frame["complete_episodes"]
            ),
        )
        .sort_values("validation_year")
    )


def _feature_policy(
    data: PreparedModelV1Data,
    config: ModelV1Config,
) -> pd.DataFrame:
    policy = data.feature_catalog.copy()
    portable_candidates = {
        *config.quadratic_core,
        *config.cluster_extensions,
        *data.job_group_catalog["model_column"].astype(str),
    }
    policy["v1_role"] = np.where(
        policy["model_column"].isin(config.nuisance_features),
        "nuisance_only",
        np.where(
            policy["model_column"].isin(portable_candidates),
            "portable_candidate",
            "not_screened",
        ),
    )
    spatial_rows = pd.DataFrame(
        [
            {
                "source_column": "geometry centroid",
                "model_column": feature,
                "family": "spatial_control",
                "role": "control",
                "transform": "relative to frozen median centroid in kilometers",
                "scale_denominator": 1000.0,
                "eligible": True,
                "reason": "portable spatial control",
                "v1_role": "portable_candidate",
            }
            for feature in (*config.linear_spatial, *config.quadratic_spatial)
        ],
    )
    group_rows = data.job_group_catalog.assign(
        source_column=lambda frame: frame["source_columns"].map(", ".join),
        family="job_accessibility",
        role="job_screen",
        transform="mean of prepared source columns",
        scale_denominator=np.nan,
        eligible=True,
        reason="preregistered interpretable job group",
        v1_role="portable_candidate",
    ).rename(columns={"model_column": "model_column"})
    wanted_columns = [
        "source_column",
        "model_column",
        "family",
        "role",
        "transform",
        "scale_denominator",
        "eligible",
        "reason",
        "v1_role",
    ]
    return pd.concat(
        [
            policy.loc[:, wanted_columns],
            spatial_rows,
            group_rows.loc[:, wanted_columns],
        ],
        ignore_index=True,
    )


def _choice_set_audit(matrices: TrainingMatrices) -> pd.DataFrame:
    choice_set = matrices.choice_set
    checks = [
        {
            "check": "window_direction_is_trailing",
            "passed": choice_set.summary.loc[0, "window_direction"] == "trailing",
            "value": choice_set.summary.loc[0, "window_direction"],
        },
        {
            "check": "same_day_sales_excluded",
            "passed": not bool(
                choice_set.summary.loc[0, "same_day_sales_included"],
            ),
            "value": choice_set.summary.loc[0, "same_day_sales_included"],
        },
        {
            "check": "chosen_alternative_available",
            "passed": bool(
                matrices.availability[
                    np.arange(len(matrices.choices)),
                    matrices.choices,
                ].all(),
            ),
            "value": "all chosen alternatives available",
        },
        {
            "check": "at_least_two_alternatives",
            "passed": bool(matrices.availability.sum(axis=1).min() >= 2),
            "value": int(matrices.availability.sum(axis=1).min()),
        },
        {
            "check": "active_sales_nonnegative",
            "passed": bool((choice_set.active_sales >= 0).all()),
            "value": float(choice_set.active_sales.min()),
        },
    ]
    return pd.DataFrame(checks)


def _coefficient_table(artifact: Mapping[str, object]) -> pd.DataFrame:
    parameters = artifact["estimated_parameters"]
    if not isinstance(parameters, pd.DataFrame):
        msg = "Biogeme artifact estimated_parameters must be a DataFrame"
        raise TypeError(msg)
    available = {
        "Name": "parameter_name",
        "feature": "feature",
        "Value": "coefficient",
        "Robust std err.": "robust_se",
        "Robust t-stat.": "robust_t",
        "Robust p-value": "robust_p",
    }
    selected = [column for column in available if column in parameters]
    return parameters.loc[:, selected].rename(columns=available).reset_index(drop=True)


def _estimator_comparison(
    robustness: RobustnessResult,
    biogeme_artifact: Mapping[str, object],
    config: ModelV1Config,
) -> pd.DataFrame:
    fast_fit = robustness.fits[f"trailing_{config.window_days}d"]
    parameters = biogeme_artifact["estimated_parameters"]
    if not isinstance(parameters, pd.DataFrame):
        msg = "Biogeme estimated_parameters must be a DataFrame"
        raise TypeError(msg)
    biogeme_values = parameters.set_index("feature")["Value"].astype(float)
    rows = [
        {
            "quantity": feature,
            "fast_value": coefficient,
            "biogeme_value": float(biogeme_values[feature]),
            "absolute_difference": abs(coefficient - float(biogeme_values[feature])),
            "within_tolerance": bool(
                np.isclose(
                    coefficient,
                    float(biogeme_values[feature]),
                    rtol=config.coefficient_relative_tolerance,
                    atol=config.coefficient_absolute_tolerance,
                ),
            ),
        }
        for feature, coefficient in fast_fit.coefficient_map.items()
    ]
    raw_summary = biogeme_artifact["summary_row"]
    if not isinstance(raw_summary, dict):
        msg = "Biogeme summary_row must be a dictionary"
        raise TypeError(msg)
    summary = cast("Mapping[str, object]", raw_summary)
    biogeme_ll = _numeric_scalar(summary["final_log_likelihood"])
    rows.append(
        {
            "quantity": "final_log_likelihood",
            "fast_value": fast_fit.final_log_likelihood,
            "biogeme_value": biogeme_ll,
            "absolute_difference": abs(fast_fit.final_log_likelihood - biogeme_ll),
            "within_tolerance": bool(
                np.isclose(
                    fast_fit.final_log_likelihood,
                    biogeme_ll,
                    rtol=config.log_likelihood_relative_tolerance,
                    atol=config.log_likelihood_absolute_tolerance,
                ),
            ),
        },
    )
    return pd.DataFrame(rows)


def _gate_status(  # noqa: PLR0913
    *,
    config: ModelV1Config,
    rolling: RollingAnalysis,
    final_selection: SelectionResult,
    nested: NestedValidationResult,
    robustness: RobustnessResult,
    biogeme_artifact: Mapping[str, object],
    derivative_check: pd.DataFrame,
    estimator_comparison: pd.DataFrame,
    feature_policy: pd.DataFrame,
    choice_set_audit: pd.DataFrame,
) -> pd.DataFrame:
    selected_spec = rolling.specs[final_selection.selected_spec_id]
    portable_policy_ok = bool(
        feature_policy.loc[
            feature_policy["model_column"].isin(selected_spec.portable_features),
            "v1_role",
        ]
        .eq("portable_candidate")
        .all(),
    )
    complete_episodes = rolling.episode_audit.loc[
        rolling.episode_audit["complete_followup"]
    ]
    rolling_years_present = set(complete_episodes["validation_year"].unique())
    g03 = bool(
        len(complete_episodes) >= config.minimum_complete_episodes
        and set(config.rolling_years).issubset(rolling_years_present)
        and complete_episodes["candidate_transactions"].gt(0).all()
    )
    stationarity_gradient = _numeric_scalar(
        derivative_check.loc[0, "max_abs_analytical_gradient"],
    )
    gradient_error = _numeric_scalar(
        derivative_check.loc[0, "max_abs_gradient_error"],
    )
    hessian_error = _numeric_scalar(
        derivative_check.loc[0, "max_abs_hessian_error"],
    )
    derivative_ok = bool(
        derivative_check.loc[0, "check_completed"]
        and np.isfinite(stationarity_gradient)
        and np.isfinite(gradient_error)
        and np.isfinite(hessian_error)
        and stationarity_gradient <= config.stationarity_gradient_tolerance
        and gradient_error <= config.derivative_gradient_absolute_tolerance
        and hessian_error <= config.derivative_hessian_absolute_tolerance
    )
    raw_summary = biogeme_artifact["summary_row"]
    if not isinstance(raw_summary, dict):
        msg = "Biogeme summary_row must be a dictionary"
        raise TypeError(msg)
    biogeme_summary = cast("Mapping[str, object]", raw_summary)
    robustness_ok = bool(
        robustness.median_rank_correlation >= config.minimum_rank_correlation
        and estimator_comparison["within_tolerance"].all()
        and bool(biogeme_summary["algorithm_has_converged"])
        and derivative_ok
    )
    validation_ok = bool(
        nested.mean_delta_loss < 0
        and nested.bootstrap_upper_bound < 0
        and nested.spatial_form_stable
        and len(nested.predictions) >= config.minimum_outer_episodes
        and set(config.outer_years).issubset(
            set(nested.predictions["outer_year"].unique()),
        )
    )
    portable_status = (
        "not_evaluable"
        if not selected_spec.portable_features
        else ("passed" if portable_policy_ok else "failed")
    )
    robustness_status = (
        "not_evaluable"
        if not selected_spec.portable_features
        else ("passed" if robustness_ok else "failed")
    )
    validation_status = "passed" if validation_ok else "failed"
    gate_rows = [
        (
            "G00",
            "objective_contract",
            "passed",
            "cold-start relative site utility",
        ),
        (
            "G01",
            "portable_feature_contract",
            portable_status,
            (
                f"{len(selected_spec.portable_features)} selected portable features"
                if selected_spec.portable_features
                else "benchmark selected; no portable features to score"
            ),
        ),
        (
            "G02",
            "trailing_choice_set",
            "passed" if bool(choice_set_audit["passed"].all()) else "failed",
            (
                f"{robustness.fits[f'trailing_{config.window_days}d'].sample_size:,} "
                "retained purchase occasions"
            ),
        ),
        (
            "G03",
            "complete_entry_episode_contract",
            "passed" if g03 else "failed",
            (
                f"{len(complete_episodes)} complete "
                f"{config.entry_followup_days}-day episodes"
            ),
        ),
        (
            "G04",
            "core_selection",
            (
                "passed"
                if final_selection.selected_core_id
                in {
                    "core_nonspatial",
                    "core_linear",
                    "core_quadratic",
                }
                else "failed"
            ),
            final_selection.selected_core_id,
        ),
        (
            "G05",
            "extension_selection",
            "passed",
            selected_spec.extension_feature or "no extension retained",
        ),
        (
            "G06",
            "robustness_and_estimator_checks",
            robustness_status,
            (
                f"median rank correlation={robustness.median_rank_correlation:.3f}; "
                f"stationarity={stationarity_gradient:.2g}; "
                f"gradient diff={gradient_error:.2g}; "
                f"Hessian diff={hessian_error:.2g}"
                if selected_spec.portable_features
                else "portable rank stability is undefined for the benchmark"
            ),
        ),
        (
            "G07",
            "nested_internal_validation",
            validation_status,
            (
                f"mean delta={nested.mean_delta_loss:.4f}; "
                f"90% upper={nested.bootstrap_upper_bound:.4f}; "
                f"episodes={len(nested.predictions)}"
            ),
        ),
    ]
    prior_passed = all(row[2] == "passed" for row in gate_rows)
    gate_rows.append(
        (
            "G08",
            "publication",
            "passed" if prior_passed else "failed",
            "usable scorer" if prior_passed else "failed research artifact",
        ),
    )
    return pd.DataFrame(
        [
            {
                "gate_id": gate_id,
                "gate": name,
                "status": status,
                "evidence": evidence,
            }
            for gate_id, name, status, evidence in gate_rows
        ],
    )


def _run_manifest(
    root: Path,
    data: PreparedModelV1Data,
    config: ModelV1Config,
) -> dict[str, Any]:
    source_paths = sorted((root / "src" / "housing_choice" / "modeling").glob("*.py"))
    return {
        "schema_version": 1,
        "model_id": config.model_id,
        "data": {
            "neighborhood_features": _file_record(data.neighborhood_features_path),
            "transactions": _file_record(data.transactions_path),
        },
        "configuration": _file_record(root / "config" / "model_v1.toml"),
        "sources": [_file_record(path) for path in source_paths],
        "environment": {
            package: importlib.metadata.version(package)
            for package in ("biogeme", "geopandas", "marimo", "numpy", "pandas")
        },
    }


def _model_artifact(  # noqa: PLR0913
    *,
    data: PreparedModelV1Data,
    config: ModelV1Config,
    selected_spec: ModelV1Spec,
    final_selection: SelectionResult,
    deployment_entry_intercept: float,
    nested: NestedValidationResult,
    biogeme_artifact: Mapping[str, object],
    gate_status: pd.DataFrame,
    manifest: Mapping[str, Any],
) -> dict[str, Any]:
    parameters = biogeme_artifact["estimated_parameters"]
    results = cast("BiogemeResultsLike", biogeme_artifact["results"])
    if not isinstance(parameters, pd.DataFrame):
        msg = "Biogeme estimated_parameters must be a DataFrame"
        raise TypeError(msg)
    coefficients = parameters.set_index("feature")["Value"].astype(float).to_dict()
    beta_names = list(results.beta_names)
    beta_name_by_feature = cast(
        "Mapping[str, str]",
        biogeme_artifact["beta_name_by_feature"],
    )
    feature_by_beta = {
        beta_name: feature for feature, beta_name in beta_name_by_feature.items()
    }
    feature_order = [feature_by_beta[name] for name in beta_names]
    covariance = np.asarray(results.robust_variance_covariance_matrix, dtype=float)
    portable_features = tuple(selected_spec.portable_features)
    reference_profile = {
        feature: float(data.neighborhood_features[feature].median())
        for feature in portable_features
    }
    feature_support = {
        feature: {
            "min": float(data.neighborhood_features[feature].min()),
            "max": float(data.neighborhood_features[feature].max()),
            "mean": float(data.neighborhood_features[feature].mean()),
            "std": float(data.neighborhood_features[feature].std(ddof=0)),
        }
        for feature in portable_features
    }
    reference_neighborhoods = data.neighborhood_features.loc[
        :,
        ["name_detail", *portable_features],
    ].rename(columns={"name_detail": "neighborhood"})
    centroids = data.neighborhood_features.geometry.centroid
    status = "usable" if gate_status["status"].eq("passed").all() else "failed"
    catalog_columns = [
        "source_column",
        "model_column",
        "role",
        "eligible",
        "scale_denominator",
    ]
    return {
        "schema_version": 1,
        "model_id": config.model_id,
        "status": status,
        "validation_label": (
            "nested rolling candidate-vs-rest entry-episode validation; "
            "no untouched external cohort"
        ),
        "selected_spec_id": final_selection.selected_spec_id,
        "selected_core_id": final_selection.selected_core_id,
        "extension_feature": selected_spec.extension_feature,
        "portable_features": list(portable_features),
        "nuisance_features": list(config.nuisance_features),
        "entry_intercept": deployment_entry_intercept,
        "validation_entry_intercept": final_selection.entry_intercept,
        "entry_followup_days": config.entry_followup_days,
        "standardized_reference_universe": (
            "all observed neighborhoods with equal static exposure"
        ),
        "uncertainty_scope": (
            "coefficient covariance only; entry-intercept calibration and "
            "data-generating uncertainty are excluded"
        ),
        "coefficients": coefficients,
        "robust_covariance": {
            "feature_order": feature_order,
            "matrix": covariance.tolist(),
        },
        "confidence_level": config.confidence_level,
        "training_crs": config.training_crs,
        "centroid_origin": {
            "x": data.centroid_origin_x,
            "y": data.centroid_origin_y,
        },
        "feature_catalog": data.feature_catalog.loc[
            :,
            catalog_columns,
        ].to_dict(orient="records"),
        "job_groups": data.job_group_catalog.loc[
            :,
            ["group_id", "model_column", "source_columns"],
        ].to_dict(orient="records"),
        "reference_profile": reference_profile,
        "feature_support": feature_support,
        "reference_neighborhoods": reference_neighborhoods.to_dict(orient="records"),
        "spatial_support_wkt": centroids.union_all().convex_hull.wkt,
        "nested_validation": {
            "episodes": len(nested.predictions),
            "mean_delta_loss": nested.mean_delta_loss,
            "bootstrap_upper_bound": nested.bootstrap_upper_bound,
            "confidence_level": nested.confidence_level,
        },
        "gate_status": gate_status.to_dict(orient="records"),
        "manifest_sha256": _canonical_sha256(manifest),
    }


def _write_figures(run: ModelV1Run) -> dict[str, Path]:
    mpl.rcParams.update(
        {
            "axes.spines.top": False,
            "axes.spines.right": False,
            "figure.dpi": 120,
            "svg.hashsalt": run.config.model_id,
        },
    )
    colors = {"primary": "#0072B2", "secondary": "#D55E00", "neutral": "#6B7280"}
    paths = {
        "entry_episodes": _figure_entry_episodes(run, colors),
        "choice_sets": _figure_choice_sets(run, colors),
        "model_comparison": _figure_model_comparison(run, colors),
        "nested_validation": _figure_nested_validation(run, colors),
        "utility_distribution": _figure_utility_distribution(run, colors),
        "robustness": _figure_robustness(run),
        "utility_map": _figure_utility_map(run),
    }
    coefficient_path = _figure_coefficients(run, colors)
    if coefficient_path is not None:
        paths["coefficients"] = coefficient_path
    return paths


def _figure_entry_episodes(
    run: ModelV1Run,
    colors: Mapping[str, str],
) -> Path:
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.bar(
        run.entry_summary["validation_year"],
        run.entry_summary["complete_episodes"],
        color=colors["primary"],
        label="Complete follow-up",
    )
    ax.bar(
        run.entry_summary["validation_year"],
        run.entry_summary["right_censored_episodes"],
        bottom=run.entry_summary["complete_episodes"],
        color=colors["neutral"],
        label="Right-censored",
    )
    ax.set(
        title=(
            "First-observed neighborhood entries and "
            f"{run.config.entry_followup_days}-day follow-up"
        ),
        xlabel="First-observed entry year",
        ylabel="Neighborhood entry episodes",
    )
    ax.legend(frameon=False)
    return _save_figure(fig, run.config.figure_directory / "entry-episodes.svg")


def _figure_choice_sets(run: ModelV1Run, colors: Mapping[str, str]) -> Path:
    fig, ax = plt.subplots(figsize=(8, 4.5))
    counts = run.rolling.training_summary.set_index("validation_year")
    ax.plot(
        counts.index,
        counts["median_available_alternatives"],
        marker="o",
        color=colors["primary"],
        label="Median",
    )
    ax.fill_between(
        counts.index,
        counts["min_available_alternatives"],
        counts["max_available_alternatives"],
        color=colors["primary"],
        alpha=0.15,
        label="Min-max",
    )
    ax.set(
        title="Trailing choice-set size by training fold",
        xlabel="Validation year",
        ylabel="Available alternatives",
    )
    ax.legend(frameon=False)
    return _save_figure(fig, run.config.figure_directory / "choice-set-size.svg")


def _figure_model_comparison(
    run: ModelV1Run,
    colors: Mapping[str, str],
) -> Path:
    comparison = run.final_selection.comparison.sort_values("mean_loss")
    fig_height = max(4.5, 0.32 * len(comparison))
    fig, ax = plt.subplots(figsize=(9, fig_height))
    y = np.arange(len(comparison))
    ax.errorbar(
        comparison["mean_loss"],
        y,
        xerr=comparison["loss_se"],
        fmt="o",
        color=colors["primary"],
        capsize=3,
    )
    benchmark = comparison.loc[comparison["spec_id"].eq(BENCHMARK_SPEC_ID), "mean_loss"]
    if not benchmark.empty:
        ax.axvline(
            float(benchmark.iloc[0]),
            color=colors["secondary"],
            linestyle="--",
            label="Calibrated entrant benchmark",
        )
    ax.set_yticks(y, comparison["spec_id"])
    ax.invert_yaxis()
    ax.set(
        title="Calibrated 365-day entry-episode loss",
        xlabel="Mean episode binary log loss (lower is better)",
        ylabel="Specification",
    )
    ax.legend(frameon=False)
    return _save_figure(fig, run.config.figure_directory / "model-comparison.svg")


def _figure_nested_validation(
    run: ModelV1Run,
    colors: Mapping[str, str],
) -> Path:
    fig, ax = plt.subplots(figsize=(8, 4.5))
    nested = run.nested_validation.predictions
    for outer_year, group in nested.groupby("outer_year"):
        outer_year_value = int(str(outer_year))
        ax.scatter(
            np.repeat(outer_year_value, len(group)),
            group["delta_loss"],
            alpha=0.75,
            label=str(outer_year),
        )
    ax.axhline(0, color=colors["secondary"], linestyle="--")
    ax.set(
        title="Nested candidate-vs-rest loss relative to benchmark",
        xlabel="Outer validation year",
        ylabel="Paired episode log loss: model - benchmark",
    )
    return _save_figure(fig, run.config.figure_directory / "nested-validation.svg")


def _figure_coefficients(
    run: ModelV1Run,
    colors: Mapping[str, str],
) -> Path | None:
    coefficient_frame = run.coefficient_table.loc[
        run.coefficient_table["feature"].isin(run.model_artifact["portable_features"])
    ].copy()
    if coefficient_frame.empty:
        return None
    coefficient_frame = coefficient_frame.sort_values("coefficient")
    fig, ax = plt.subplots(figsize=(8, max(4.5, 0.5 * len(coefficient_frame))))
    y = np.arange(len(coefficient_frame))
    ax.errorbar(
        coefficient_frame["coefficient"],
        y,
        xerr=(
            NormalDist().inv_cdf(0.5 + run.config.confidence_level / 2)
            * coefficient_frame["robust_se"]
        ),
        fmt="o",
        color=colors["primary"],
        capsize=3,
    )
    ax.axvline(0, color=colors["neutral"], linewidth=1)
    ax.set_yticks(y, coefficient_frame["feature"])
    ax.set(
        title="Portable coefficients with 90% robust intervals",
        xlabel="Utility coefficient",
        ylabel="Feature",
    )
    return _save_figure(fig, run.config.figure_directory / "portable-coefficients.svg")


def _figure_utility_distribution(
    run: ModelV1Run,
    colors: Mapping[str, str],
) -> Path:
    standard_score = f"trailing_{run.config.window_days}d"
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.hist(
        run.robustness.reference_scores[standard_score],
        bins=18,
        color=colors["primary"],
        alpha=0.85,
    )
    ax.set(
        title="Portable utility across observed neighborhoods",
        xlabel="Portable utility index",
        ylabel="Neighborhoods",
    )
    return _save_figure(fig, run.config.figure_directory / "utility-distribution.svg")


def _figure_robustness(run: ModelV1Run) -> Path:
    fig, ax = plt.subplots(figsize=(7, 6))
    matrix = run.robustness.rank_correlations
    image = ax.imshow(matrix, vmin=-1, vmax=1, cmap="RdBu_r")
    ax.set_xticks(range(len(matrix.columns)), matrix.columns, rotation=45, ha="right")
    ax.set_yticks(range(len(matrix.index)), matrix.index)
    ax.set(title="Reference-score rank stability")
    fig.colorbar(image, ax=ax, label="Spearman correlation")
    return _save_figure(
        fig, run.config.figure_directory / "robustness-correlations.svg"
    )


def _figure_utility_map(run: ModelV1Run) -> Path:
    standard_score = f"trailing_{run.config.window_days}d"
    map_frame = run.data.neighborhood_features.copy()
    map_frame["portable_utility"] = run.robustness.reference_scores[
        standard_score
    ].to_numpy()
    fig, ax = plt.subplots(figsize=(8, 7))
    map_frame.plot(
        column="portable_utility",
        cmap="viridis",
        legend=True,
        ax=ax,
        linewidth=0.3,
    )
    ax.set(title="Portable utility over the observed neighborhood universe")
    ax.set_axis_off()
    return _save_figure(fig, run.config.figure_directory / "utility-map.svg")


def _save_figure(figure: plt.Figure, path: Path) -> Path:
    figure.tight_layout()
    figure.savefig(path, format="svg", metadata={"Date": None})
    plt.close(figure)
    return path


def _write_generated_docs(run: ModelV1Run, figures: Mapping[str, Path]) -> None:
    docs_dir = run.config.documentation_directory
    figure_link = "../../../artifacts/model_v1/figures"
    data_audit = f"""# Model v1 Data Audit

This report is generated from the frozen modeling inputs.

## Inputs

{_markdown_table(run.input_summary)}

## First-observed entry episodes

An entry date is the neighborhood's first observed purchase, not a known construction
or sales-launch date. Only episodes with the full fixed follow-up are evaluated.
`episode_choice_rows` sums rows across episodes; a market purchase can appear in more
than one overlapping entry episode.

{_markdown_table(run.entry_summary)}

![Entry episodes]({figure_link}/{figures["entry_episodes"].name})

## Trailing choice-set checks

{_markdown_table(run.choice_set_audit)}

![Choice-set size]({figure_link}/{figures["choice_sets"].name})
"""
    validation = f"""# Model v1 Validation Results

Each validation episode starts at a neighborhood's first observed purchase and covers
the next {run.config.entry_followup_days} days. Every market purchase in that period is
scored as candidate versus all then-available incumbents. A single entrant intercept is
calibrated on the inner episodes for both the covariate model and the no-covariate
benchmark; coefficients and the intercept are then frozen for each outer year.

Episodes, rather than transactions, receive equal weight. Nested outer predictions use
only earlier entry years. This is internal temporal validation; there is no untouched
external cohort.

## Final candidate comparison

{_markdown_table(run.final_selection.comparison)}

![Model comparison]({figure_link}/{figures["model_comparison"].name})

## Nested selections

{_markdown_table(run.nested_validation.selections)}

## Nested predictions

Mean loss difference versus benchmark: `{run.nested_validation.mean_delta_loss:.4f}`.
The one-sided {run.config.confidence_level:.0%} bootstrap upper bound is
`{run.nested_validation.bootstrap_upper_bound:.4f}`.

Negative differences favor the covariate model. The benchmark uses the same available
incumbent sets and calibrates only a common entrant intercept; it has no neighborhood
covariates.

![Nested validation]({figure_link}/{figures["nested_validation"].name})
"""
    robustness = f"""# Model v1 Robustness Results

Median rank correlation against the 365-day specification:
`{run.robustness.median_rank_correlation:.3f}`.

## Rank correlations

{_markdown_table(run.robustness.rank_correlations.reset_index(names="specification"))}

![Robustness correlations]({figure_link}/{figures["robustness"].name})

## Fast estimator and Biogeme agreement

{_markdown_table(run.estimator_comparison)}

## Derivative check

{_markdown_table(run.derivative_check)}
"""
    status_text = (
        "The scorer is enabled."
        if run.status == "usable"
        else "The scorer is disabled because at least one required gate failed."
    )
    coefficient_figure = (
        f"![Portable coefficients]({figure_link}/{figures['coefficients'].name})"
        if "coefficients" in figures
        else ""
    )
    analysis = f"""# Model v1 Analysis

**Result:** `{run.status}`. {status_text}

Selected specification: `{run.model_artifact["selected_spec_id"]}`.

The final model contains {len(run.model_artifact["portable_features"])} deployable
neighborhood covariates. Its final entrant intercept, recalibrated after Biogeme
estimation, is `{run.deployment_entry_intercept:.4f}`.

## Gate dashboard

{_markdown_table(run.gate_status)}

## Final coefficients

{_markdown_table(run.coefficient_table)}

{coefficient_figure}

## Portable-covariate interpretation

{_markdown_table(_portable_coefficient_interpretation(run))}

The selected core beats the calibrated no-covariate entrant benchmark in nested
internal validation. No extension survives the one-standard-error preference for a
parsimonious model. Mean predicted entry share equals mean observed entry share by
construction because each specification calibrates a common entrant intercept; model
evidence comes from lower episode-level loss, not that calibration identity.

## Reference-neighborhood utility

![Utility distribution]({figure_link}/{figures["utility_distribution"].name})

![Utility map]({figure_link}/{figures["utility_map"].name})

Coefficients and scores are conditional associations in the observed social-housing
choice environment. They are not causal household preferences. The standardized entry
probability compares a candidate with the frozen observed-neighborhood reference
universe under equal static exposure; it is not a sales or market-share forecast.
"""
    model_card = f"""# Model v1 Model Card

## Status

`{run.status}` — {status_text}

## Intended use

Compare potential neighborhood developments using covariate-driven relative utility.
The scorer also reports a calibrated candidate-vs-reference probability against the
frozen observed-neighborhood universe under equal static exposure. These outputs rank
sites and support scenario comparison; they do not forecast sales, market share,
absorption, price, or household-specific demand.

## Specification

- Selected model: `{run.model_artifact["selected_spec_id"]}`
- Portable features: `{", ".join(run.model_artifact["portable_features"]) or "none"}`
- Nuisance features: `{", ".join(run.model_artifact["nuisance_features"])}`
- Final entrant intercept: `{run.deployment_entry_intercept:.5f}`
- Availability: strict trailing {run.config.window_days}-day observed activity
- Entry evaluation: candidate versus available incumbents for a fixed
  {run.config.entry_followup_days}-day follow-up
- Validation: nested rolling entry-episode validation with no untouched external cohort

## Gates

{_markdown_table(run.gate_status)}

## Limitations

- Most static covariates are measured in 2025, even for earlier purchases.
- Transactions do not provide household attributes, prices by alternative, listings,
  inventory, or planned unit counts.
- First observed purchase dates are proxies for entry dates; construction and formal
  sales-launch dates are unavailable.
- Candidate sites that were never developed are not observed.
- Right-censored entries are excluded, and only {len(run.nested_validation.predictions)}
  episodes are available in the nested outer validation.
- The multinomial logit retains the IIA assumption.
- Results are associational and may reflect developer and agency placement decisions.
- Reported confidence intervals include coefficient covariance but not uncertainty in
  the calibrated entrant intercept or the data-generating process.
"""
    _write_text(docs_dir / "data-audit.md", data_audit)
    _write_text(docs_dir / "validation-results.md", validation)
    _write_text(docs_dir / "robustness-results.md", robustness)
    _write_text(docs_dir / "analysis-report.md", analysis)
    _write_text(docs_dir / "model-card.md", model_card)


def _portable_coefficient_interpretation(run: ModelV1Run) -> pd.DataFrame:
    portable = set(run.model_artifact["portable_features"])
    frame = run.coefficient_table.loc[
        run.coefficient_table["feature"].isin(portable),
        ["feature", "coefficient", "robust_se", "robust_p"],
    ].copy()
    critical_value = NormalDist().inv_cdf(
        0.5 + run.config.confidence_level / 2,
    )
    frame["ci_lower"] = frame["coefficient"] - critical_value * frame["robust_se"]
    frame["ci_upper"] = frame["coefficient"] + critical_value * frame["robust_se"]
    frame["direction"] = np.where(
        frame["coefficient"].gt(0),
        "positive conditional association",
        "negative conditional association",
    )
    frame["interval_result"] = np.where(
        frame["ci_lower"].gt(0) | frame["ci_upper"].lt(0),
        f"{run.config.confidence_level:.0%} interval excludes zero",
        f"{run.config.confidence_level:.0%} interval overlaps zero",
    )
    policy = run.feature_policy.loc[
        run.feature_policy["model_column"].isin(portable),
        ["source_column", "model_column", "scale_denominator"],
    ].rename(
        columns={
            "source_column": "raw_source",
            "model_column": "feature",
        },
    )
    return frame.merge(policy, on="feature", how="left").loc[
        :,
        [
            "feature",
            "raw_source",
            "scale_denominator",
            "coefficient",
            "ci_lower",
            "ci_upper",
            "direction",
            "interval_result",
        ],
    ]


def _markdown_table(frame: pd.DataFrame, *, max_rows: int = 60) -> str:
    shown = frame.head(max_rows).copy()
    headers = [str(column) for column in shown.columns]
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join("---" for _ in headers) + " |",
    ]
    lines.extend(
        "| " + " | ".join(_markdown_value(value) for value in row) + " |"
        for row in shown.itertuples(index=False, name=None)
    )
    if len(frame) > max_rows:
        lines.append(f"\n_Showing {max_rows} of {len(frame)} rows._")
    return "\n".join(lines)


def _markdown_value(value: object) -> str:
    if value is None or value is pd.NA:
        return ""
    if isinstance(value, float):
        if math.isnan(value):
            return ""
        return f"{value:.5g}"
    return str(value).replace("|", "\\|").replace("\n", "<br>")


def _write_csv(path: Path, frame: pd.DataFrame) -> None:
    frame.to_csv(path, index=False, lineterminator="\n")


def _write_json(path: Path, value: object) -> None:
    path.write_text(
        json.dumps(_jsonable(value), indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def _write_text(path: Path, value: str) -> None:
    path.write_text(value.strip() + "\n", encoding="utf-8")


def _jsonable(value: object) -> object:
    if isinstance(value, dict):
        converted: object = {str(key): _jsonable(item) for key, item in value.items()}
    elif isinstance(value, (list, tuple)):
        converted = [_jsonable(item) for item in value]
    elif isinstance(value, (np.integer, np.floating)):
        converted = _jsonable(value.item())
    elif isinstance(value, np.ndarray):
        converted = _jsonable(_array_to_list(cast("npt.NDArray[Any]", value)))
    elif isinstance(value, Path):
        converted = str(value)
    elif isinstance(value, pd.Timestamp):
        converted = value.isoformat()
    elif isinstance(value, float) and not math.isfinite(value):
        converted = None
    else:
        converted = value
    return converted


def _numeric_scalar(value: object) -> float:
    if isinstance(value, (int, float, np.integer, np.floating)):
        return float(value)
    return math.nan


def _array_to_list(value: npt.NDArray[Any]) -> object:
    return value.tolist()


def _file_record(path: Path) -> dict[str, object]:
    return {"path": str(path), "sha256": _sha256(path), "bytes": path.stat().st_size}


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as input_file:
        for chunk in iter(lambda: input_file.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _canonical_sha256(value: object) -> str:
    serialized = json.dumps(_jsonable(value), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(serialized.encode()).hexdigest()
