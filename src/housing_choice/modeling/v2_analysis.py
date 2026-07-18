from __future__ import annotations

import math
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, cast

import geopandas as gpd
import numpy as np
import pandas as pd
from scipy.optimize import minimize
from scipy.special import logsumexp

from housing_choice.modeling.v1_analysis import (
    EntryEpisode,
    EntryPredictionRecord,
    PreparedModelV1Data,
    TrainingMatrices,
    build_entry_episodes,
    build_training_matrices,
    calibrate_entry_intercept,
    entry_episode_metrics,
    prepare_model_v1_data,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path
    from typing import Any

    from housing_choice.modeling.v1_config import ModelV1Config
    from housing_choice.modeling.v2_config import ModelV2Config


BENCHMARK_SPEC_ID = "calibrated_entry_benchmark"


@dataclass(frozen=True)
class FeatureTransform:
    model_column: str
    prepared_source_column: str
    family: str
    component: str
    direction_multiplier: float
    mean: float
    standard_deviation: float
    standardize: bool
    description: str


@dataclass(frozen=True)
class ModelV2Spec:
    spec_id: str
    interpretable_features: tuple[str, ...]
    spatial_features: tuple[str, ...]
    job_representation: str | None
    cluster_representation: str | None
    employment_features: tuple[str, ...]

    @property
    def all_features(self) -> tuple[str, ...]:
        return (*self.interpretable_features, *self.spatial_features)

    @property
    def complexity(self) -> int:
        return len(self.interpretable_features)


@dataclass(frozen=True)
class PreparedModelV2Data:
    base: PreparedModelV1Data
    transforms: tuple[FeatureTransform, ...]
    transform_catalog: pd.DataFrame
    feature_audit: pd.DataFrame

    @property
    def neighborhood_features(self) -> gpd.GeoDataFrame:
        return self.base.neighborhood_features


@dataclass(frozen=True)
class ConstrainedMNLFit:
    spec_id: str
    feature_names: tuple[str, ...]
    interpretable_features: tuple[str, ...]
    coefficients: np.ndarray
    ridge_penalty: float
    raw_log_likelihood: float
    penalized_objective: float
    null_log_likelihood: float
    sample_size: int
    converged: bool
    message: str
    iterations: int
    maximum_projected_gradient: float
    constrained: bool

    @property
    def coefficient_map(self) -> dict[str, float]:
        return dict(zip(self.feature_names, self.coefficients, strict=True))


@dataclass(frozen=True)
class LambdaTuningResult:
    comparison: pd.DataFrame
    fit_summary: pd.DataFrame
    coefficients: pd.DataFrame
    selected_lambda_by_spec: Mapping[str, float]
    entry_intercept_by_spec: Mapping[str, float]
    benchmark_entry_intercept: float
    benchmark_metrics: pd.DataFrame
    episode_audit: pd.DataFrame


@dataclass(frozen=True)
class HoldoutSelectionResult:
    selected_spec_id: str
    selected_lambda: float
    entry_intercept: float
    benchmark_entry_intercept: float
    comparison: pd.DataFrame
    episode_metrics: pd.DataFrame
    selected_episode_metrics: pd.DataFrame
    selected_fit: ConstrainedMNLFit
    bootstrap_summary: pd.DataFrame


@dataclass(frozen=True)
class BootstrapResult:
    coefficient_draws: pd.DataFrame
    coefficient_summary: pd.DataFrame
    covariance: np.ndarray
    successful_resamples: int


@dataclass(frozen=True)
class RobustnessResult:
    fits: Mapping[str, ConstrainedMNLFit]
    reference_scores: pd.DataFrame
    rank_correlations: pd.DataFrame
    median_rank_correlation: float


def prepare_model_v2_data(
    data_path: str | Path,
    config: ModelV2Config,
) -> PreparedModelV2Data:
    v1_compatible_config = cast("ModelV1Config", config)
    base = prepare_model_v1_data(data_path, v1_compatible_config)
    prepared = base.neighborhood_features.copy()
    definitions = _transform_definitions()
    transforms: list[FeatureTransform] = []
    for definition in definitions:
        model_column = str(definition["model_column"])
        source_column = str(definition["prepared_source_column"])
        if source_column not in prepared:
            msg = f"model_v2 prepared source is missing: {source_column}"
            raise ValueError(msg)
        source = pd.to_numeric(prepared[source_column], errors="coerce")
        if source.isna().any() or not np.isfinite(source.to_numpy(dtype=float)).all():
            msg = f"model_v2 source must be finite: {source_column}"
            raise ValueError(msg)
        direction = float(definition["direction_multiplier"])
        directed = source.astype(float) * direction
        standardize = bool(definition["standardize"])
        mean = float(directed.mean()) if standardize else 0.0
        standard_deviation = float(directed.std(ddof=0)) if standardize else 1.0
        if standard_deviation <= 0 or not np.isfinite(standard_deviation):
            msg = f"model_v2 source has zero or invalid variance: {source_column}"
            raise ValueError(msg)
        prepared[model_column] = (
            (directed - mean) / standard_deviation if standardize else directed
        )
        transforms.append(
            FeatureTransform(
                model_column=model_column,
                prepared_source_column=source_column,
                family=str(definition["family"]),
                component=str(definition["component"]),
                direction_multiplier=direction,
                mean=mean,
                standard_deviation=standard_deviation,
                standardize=standardize,
                description=str(definition["description"]),
            ),
        )

    prepared = gpd.GeoDataFrame(
        prepared,
        geometry="geometry",
        crs=base.neighborhood_features.crs,
    )
    transformed_base = replace(base, neighborhood_features=prepared)
    transform_catalog = pd.DataFrame(
        [transform.__dict__ for transform in transforms],
    )
    feature_audit = build_feature_audit(transformed_base, transform_catalog)
    return PreparedModelV2Data(
        base=transformed_base,
        transforms=tuple(transforms),
        transform_catalog=transform_catalog,
        feature_audit=feature_audit,
    )


def build_feature_audit(
    data: PreparedModelV1Data,
    transform_catalog: pd.DataFrame,
) -> pd.DataFrame:
    used_sources = set(transform_catalog["prepared_source_column"].astype(str))
    transformed_by_source = (
        transform_catalog.groupby("prepared_source_column")["model_column"]
        .agg(lambda values: ", ".join(map(str, values)))
        .to_dict()
    )
    audit = data.feature_catalog.copy()
    audit["prepared_source_column"] = audit["model_column"]
    audit["v2_role"] = np.where(
        audit["model_column"].isin(used_sources),
        "eligible_candidate",
        "excluded",
    )
    audit["v2_model_columns"] = (
        audit["model_column"].map(transformed_by_source).fillna("")
    )
    audit["v2_reason"] = np.where(
        audit["model_column"].isin(used_sources),
        "included in a preregistered v2 family",
        audit["reason"].fillna("not in the curated v2 family universe"),
    )
    group_rows = data.job_group_catalog.assign(
        source_column=lambda frame: frame["source_columns"].map(", ".join),
        model_column=lambda frame: frame["model_column"],
        family="job_accessibility",
        role="exclude",
        transform="mean of prepared sector columns",
        scale_denominator=np.nan,
        eligible=False,
        reason="derived grouped index",
        prepared_source_column=lambda frame: frame["model_column"],
        v2_role="excluded",
        v2_model_columns="",
        v2_reason="raw sector measures are estimated jointly instead",
    )
    spatial_rows = transform_catalog.loc[
        transform_catalog["component"].eq("spatial")
    ].assign(
        source_column="geometry centroid",
        role="control",
        transform="centered polynomial spatial basis, then standardized",
        scale_denominator=np.nan,
        eligible=True,
        reason="common spatial adjustment",
        v2_role="eligible_candidate",
        v2_model_columns=lambda frame: frame["model_column"],
        v2_reason="included in every v2 specification",
    )
    wanted_columns = [
        "source_column",
        "model_column",
        "family",
        "role",
        "transform",
        "scale_denominator",
        "eligible",
        "reason",
        "prepared_source_column",
        "v2_role",
        "v2_model_columns",
        "v2_reason",
    ]
    return pd.concat(
        [
            audit.loc[:, wanted_columns],
            group_rows.loc[:, wanted_columns],
            spatial_rows.loc[:, wanted_columns],
        ],
        ignore_index=True,
    )


def build_model_v2_specs(
    data: PreparedModelV2Data,
    config: ModelV2Config,
) -> dict[str, ModelV2Spec]:
    specs: dict[str, ModelV2Spec] = {}

    for job_id in config.job_representations:
        spec = _make_model_v2_spec(config, job_id, None)
        specs[spec.spec_id] = spec
    for cluster_id in config.cluster_representations:
        spec = _make_model_v2_spec(config, None, cluster_id)
        specs[spec.spec_id] = spec
    for job_id in config.job_representations:
        for cluster_id in config.cluster_representations:
            spec = _make_model_v2_spec(config, job_id, cluster_id)
            specs[spec.spec_id] = spec

    if len(specs) != 19:
        msg = f"model_v2 candidate generator produced {len(specs)} specs, expected 19"
        raise ValueError(msg)
    if any(not spec.employment_features for spec in specs.values()):
        msg = "every eligible model_v2 specification needs an employment block"
        raise ValueError(msg)
    required = {feature for spec in specs.values() for feature in spec.all_features}
    missing = sorted(required.difference(data.neighborhood_features.columns))
    if missing:
        msg = f"prepared data is missing model_v2 features: {missing}"
        raise ValueError(msg)
    return specs


def _make_model_v2_spec(
    config: ModelV2Config,
    job_id: str | None,
    cluster_id: str | None,
) -> ModelV2Spec:
    job_features = (
        tuple(config.job_representations[job_id]) if job_id is not None else ()
    )
    cluster_features = (
        tuple(config.cluster_representations[cluster_id])
        if cluster_id is not None
        else ()
    )
    components = [
        *([f"job__{job_id}"] if job_id is not None else []),
        *([f"cluster__{cluster_id}"] if cluster_id is not None else []),
    ]
    employment_features = (*job_features, *cluster_features)
    return ModelV2Spec(
        spec_id="__".join(components),
        interpretable_features=(*config.interpretable_core, *employment_features),
        spatial_features=config.spatial_controls,
        job_representation=job_id,
        cluster_representation=cluster_id,
        employment_features=employment_features,
    )


def model_spec_frame(specs: Mapping[str, ModelV2Spec]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "spec_id": spec.spec_id,
                "job_representation": spec.job_representation or "",
                "cluster_representation": spec.cluster_representation or "",
                "interpretable_parameters": spec.complexity,
                "spatial_parameters": len(spec.spatial_features),
                "employment_parameters": len(spec.employment_features),
                "interpretable_features": ", ".join(spec.interpretable_features),
            }
            for spec in specs.values()
        ],
    )


def ridge_mnl_objective(
    beta: np.ndarray,
    static_x: np.ndarray,
    choices: np.ndarray,
    availability: np.ndarray,
    ridge_penalty: float,
) -> tuple[float, np.ndarray]:
    n_observations = len(choices)
    if n_observations == 0:
        msg = "cannot estimate model_v2 without choice occasions"
        raise ValueError(msg)
    utility = np.where(availability, static_x @ beta, -np.inf)
    log_denominator = logsumexp(utility, axis=1)
    chosen_utility = utility[np.arange(n_observations), choices]
    probabilities = np.exp(utility - log_denominator[:, None])
    expected_x = probabilities.sum(axis=0) @ static_x
    chosen_x = static_x[choices].sum(axis=0)
    negative_log_likelihood = float(np.mean(log_denominator - chosen_utility))
    objective = negative_log_likelihood + 0.5 * ridge_penalty * float(beta @ beta)
    gradient = (expected_x - chosen_x) / n_observations + ridge_penalty * beta
    return objective, np.asarray(gradient, dtype=float)


def fit_constrained_ridge_mnl(  # noqa: PLR0913
    spec: ModelV2Spec,
    data: PreparedModelV2Data,
    matrices: TrainingMatrices,
    config: ModelV2Config,
    ridge_penalty: float,
    *,
    constrained: bool = True,
    observation_indices: np.ndarray | None = None,
    initial_coefficients: np.ndarray | None = None,
) -> ConstrainedMNLFit:
    static_x = data.neighborhood_features.loc[
        :,
        list(spec.all_features),
    ].to_numpy(dtype=float)
    choices = matrices.choices
    availability = matrices.availability
    if observation_indices is not None:
        choices = choices[observation_indices]
        availability = availability[observation_indices]
    initial = (
        np.asarray(initial_coefficients, dtype=float).copy()
        if initial_coefficients is not None
        else np.zeros(len(spec.all_features), dtype=float)
    )
    interpretable_count = len(spec.interpretable_features)
    bounds = (
        [(0.0, None)] * interpretable_count
        + [(None, None)] * len(spec.spatial_features)
        if constrained
        else None
    )
    optimization = minimize(
        ridge_mnl_objective,
        initial,
        args=(static_x, choices, availability, ridge_penalty),
        method="L-BFGS-B",
        jac=True,
        bounds=bounds,
        options={
            "maxiter": config.fast_max_iterations,
            "ftol": config.fast_function_tolerance,
            "gtol": config.fast_gradient_tolerance,
        },
    )
    coefficients = np.asarray(optimization.x, dtype=float)
    objective, gradient = ridge_mnl_objective(
        coefficients,
        static_x,
        choices,
        availability,
        ridge_penalty,
    )
    projected_gradient = gradient.copy()
    if constrained:
        boundary = (
            coefficients[:interpretable_count] <= config.coefficient_boundary_tolerance
        )
        projected_gradient[:interpretable_count][boundary] = np.minimum(
            gradient[:interpretable_count][boundary],
            0.0,
        )
    utility = np.where(availability, static_x @ coefficients, -np.inf)
    raw_log_likelihood = float(
        np.sum(
            utility[np.arange(len(choices)), choices] - logsumexp(utility, axis=1),
        ),
    )
    null_log_likelihood = -float(np.log(availability.sum(axis=1)).sum())
    maximum_projected_gradient = float(np.max(np.abs(projected_gradient)))
    converged = bool(
        optimization.success
        or maximum_projected_gradient <= 10 * config.fast_gradient_tolerance
    )
    return ConstrainedMNLFit(
        spec_id=spec.spec_id,
        feature_names=spec.all_features,
        interpretable_features=spec.interpretable_features,
        coefficients=coefficients,
        ridge_penalty=float(ridge_penalty),
        raw_log_likelihood=raw_log_likelihood,
        penalized_objective=float(objective),
        null_log_likelihood=null_log_likelihood,
        sample_size=len(choices),
        converged=converged,
        message=str(optimization.message),
        iterations=int(getattr(optimization, "nit", 0)),
        maximum_projected_gradient=maximum_projected_gradient,
        constrained=constrained,
    )


def score_entry_episodes(
    spec: ModelV2Spec,
    coefficients: Mapping[str, float],
    data: PreparedModelV2Data,
    episodes: Sequence[EntryEpisode],
    *,
    validation_years: Sequence[int] | None = None,
) -> tuple[EntryPredictionRecord, ...]:
    values = data.neighborhood_features.loc[
        :,
        list(spec.all_features),
    ].to_numpy(dtype=float)
    beta = np.array([coefficients[feature] for feature in spec.all_features])
    return score_entry_episodes_from_utility(
        spec.spec_id,
        values @ beta,
        episodes,
        validation_years=validation_years,
    )


def score_entry_episodes_from_utility(
    spec_id: str,
    utility: np.ndarray,
    episodes: Sequence[EntryEpisode],
    *,
    validation_years: Sequence[int] | None = None,
) -> tuple[EntryPredictionRecord, ...]:
    wanted_years = set(validation_years) if validation_years is not None else None
    records: list[EntryPredictionRecord] = []
    for episode in episodes:
        if wanted_years is not None and episode.validation_year not in wanted_years:
            continue
        incumbent_availability = episode.availability.copy()
        incumbent_availability[:, episode.neighborhood_idx] = False
        incumbent_logsum = logsumexp(
            np.where(incumbent_availability, utility[None, :], -np.inf),
            axis=1,
        )
        records.append(
            EntryPredictionRecord(
                spec_id=spec_id,
                validation_year=episode.validation_year,
                neighborhood_idx=episode.neighborhood_idx,
                neighborhood=episode.neighborhood,
                entry_date=episode.entry_date,
                followup_end_date=episode.followup_end_date,
                log_odds=utility[episode.neighborhood_idx] - incumbent_logsum,
                chosen_candidate=np.asarray(
                    episode.choices == episode.neighborhood_idx,
                    dtype=bool,
                ),
            ),
        )
    return tuple(records)


def run_lambda_tuning(
    data: PreparedModelV2Data,
    config: ModelV2Config,
    specs: Mapping[str, ModelV2Spec],
) -> LambdaTuningResult:
    config_for_v1 = cast("ModelV1Config", config)
    full_matrices = build_training_matrices(data.base, config_for_v1)
    episodes, episode_audit = build_entry_episodes(
        data.base,
        config_for_v1,
        full_matrices,
    )
    matrices_by_year = {
        year: build_training_matrices(
            data.base,
            config_for_v1,
            validation_year=year,
        )
        for year in config.tuning_years
    }
    comparison_rows: list[dict[str, object]] = []
    fit_rows: list[dict[str, object]] = []
    coefficient_rows: list[dict[str, object]] = []
    for spec in specs.values():
        for ridge_penalty in config.ridge_grid:
            records: list[EntryPredictionRecord] = []
            for validation_year, matrices in matrices_by_year.items():
                fit = fit_constrained_ridge_mnl(
                    spec,
                    data,
                    matrices,
                    config,
                    ridge_penalty,
                )
                fit_rows.append(_fit_summary_row(fit, validation_year))
                coefficient_rows.extend(
                    _coefficient_rows(fit, validation_year=validation_year),
                )
                records.extend(
                    score_entry_episodes(
                        spec,
                        fit.coefficient_map,
                        data,
                        episodes,
                        validation_years=(validation_year,),
                    ),
                )
            entry_intercept = calibrate_entry_intercept(records, config_for_v1)
            metrics = entry_episode_metrics(records, entry_intercept)
            comparison_rows.append(
                {
                    "spec_id": spec.spec_id,
                    "ridge_penalty": ridge_penalty,
                    "episodes": len(metrics),
                    "mean_loss": float(metrics["binary_loss"].mean()),
                    "loss_sd": float(metrics["binary_loss"].std()),
                    "entry_intercept": entry_intercept,
                    "interpretable_parameters": spec.complexity,
                    "employment_parameters": len(spec.employment_features),
                },
            )
    comparison = pd.DataFrame(comparison_rows)
    selected_lambda_by_spec: dict[str, float] = {}
    entry_intercept_by_spec: dict[str, float] = {}
    for spec_id, rows in comparison.groupby("spec_id"):
        selected = select_ridge_penalty(rows, config.loss_tie_tolerance)
        selected_lambda_by_spec[str(spec_id)] = float(selected["ridge_penalty"])
        entry_intercept_by_spec[str(spec_id)] = float(selected["entry_intercept"])
    comparison = comparison.assign(
        selected_lambda=lambda frame: [
            math.isclose(
                float(ridge),
                selected_lambda_by_spec[str(spec_id)],
                abs_tol=1e-12,
            )
            for spec_id, ridge in frame.loc[:, ["spec_id", "ridge_penalty"]].itertuples(
                index=False,
                name=None,
            )
        ],
    )
    benchmark_records = score_entry_episodes_from_utility(
        BENCHMARK_SPEC_ID,
        np.zeros(len(data.neighborhood_features), dtype=float),
        episodes,
        validation_years=config.tuning_years,
    )
    benchmark_entry_intercept = calibrate_entry_intercept(
        benchmark_records,
        config_for_v1,
    )
    benchmark_metrics = entry_episode_metrics(
        benchmark_records,
        benchmark_entry_intercept,
    )
    return LambdaTuningResult(
        comparison=comparison.sort_values(
            ["spec_id", "ridge_penalty"],
        ).reset_index(drop=True),
        fit_summary=pd.DataFrame(fit_rows),
        coefficients=pd.DataFrame(coefficient_rows),
        selected_lambda_by_spec=selected_lambda_by_spec,
        entry_intercept_by_spec=entry_intercept_by_spec,
        benchmark_entry_intercept=benchmark_entry_intercept,
        benchmark_metrics=benchmark_metrics,
        episode_audit=episode_audit,
    )


def run_holdout_selection(
    data: PreparedModelV2Data,
    config: ModelV2Config,
    specs: Mapping[str, ModelV2Spec],
    tuning: LambdaTuningResult,
) -> HoldoutSelectionResult:
    config_for_v1 = cast("ModelV1Config", config)
    full_matrices = build_training_matrices(data.base, config_for_v1)
    episodes, _ = build_entry_episodes(data.base, config_for_v1, full_matrices)
    selection_matrices = build_training_matrices(
        data.base,
        config_for_v1,
        validation_year=min(config.selection_years),
    )
    benchmark_records = score_entry_episodes_from_utility(
        BENCHMARK_SPEC_ID,
        np.zeros(len(data.neighborhood_features), dtype=float),
        episodes,
        validation_years=config.selection_years,
    )
    benchmark_metrics = entry_episode_metrics(
        benchmark_records,
        tuning.benchmark_entry_intercept,
    ).loc[:, ["episode_id", "binary_loss"]]
    fits: dict[str, ConstrainedMNLFit] = {}
    comparison_rows: list[dict[str, object]] = []
    metric_frames: list[pd.DataFrame] = []
    for spec in specs.values():
        ridge_penalty = tuning.selected_lambda_by_spec[spec.spec_id]
        fit = fit_constrained_ridge_mnl(
            spec,
            data,
            selection_matrices,
            config,
            ridge_penalty,
        )
        fits[spec.spec_id] = fit
        records = score_entry_episodes(
            spec,
            fit.coefficient_map,
            data,
            episodes,
            validation_years=config.selection_years,
        )
        metrics = entry_episode_metrics(
            records,
            tuning.entry_intercept_by_spec[spec.spec_id],
        ).assign(spec_id=spec.spec_id)
        compared = metrics.merge(
            benchmark_metrics,
            on="episode_id",
            suffixes=("", "_benchmark"),
            validate="one_to_one",
        ).assign(
            delta_loss=lambda frame: (
                frame["binary_loss"] - frame["binary_loss_benchmark"]
            ),
        )
        metric_frames.append(compared)
        comparison_rows.append(
            {
                "spec_id": spec.spec_id,
                "ridge_penalty": ridge_penalty,
                "episodes": len(compared),
                "mean_loss": float(compared["binary_loss"].mean()),
                "mean_benchmark_loss": float(compared["binary_loss_benchmark"].mean()),
                "mean_delta_loss": float(compared["delta_loss"].mean()),
                "loss_sd": float(compared["binary_loss"].std()),
                "entry_intercept": tuning.entry_intercept_by_spec[spec.spec_id],
                "interpretable_parameters": spec.complexity,
                "employment_parameters": len(spec.employment_features),
                "converged": fit.converged,
            },
        )
    comparison = pd.DataFrame(comparison_rows)
    if int(comparison["episodes"].min()) < config.minimum_selection_episodes:
        msg = "model_v2 has too few complete 2023-2024 selection episodes"
        raise ValueError(msg)
    best_loss = float(comparison["mean_loss"].min())
    selected_row = select_model_specification(
        comparison,
        config.loss_tie_tolerance,
    )
    selected_spec_id = str(selected_row["spec_id"])
    comparison = comparison.assign(
        within_loss_tie=lambda frame: frame["mean_loss"].le(
            best_loss + config.loss_tie_tolerance
        ),
        selected_model=lambda frame: frame["spec_id"].eq(selected_spec_id),
    ).sort_values(["mean_loss", "interpretable_parameters", "spec_id"])
    episode_metrics = pd.concat(metric_frames, ignore_index=True)
    selected_episode_metrics = episode_metrics.loc[
        episode_metrics["spec_id"].eq(selected_spec_id)
    ].copy()
    bootstrap_summary = _episode_bootstrap_summary(
        selected_episode_metrics["delta_loss"].to_numpy(dtype=float),
        config,
    )
    return HoldoutSelectionResult(
        selected_spec_id=selected_spec_id,
        selected_lambda=float(selected_row["ridge_penalty"]),
        entry_intercept=float(selected_row["entry_intercept"]),
        benchmark_entry_intercept=tuning.benchmark_entry_intercept,
        comparison=comparison.reset_index(drop=True),
        episode_metrics=episode_metrics,
        selected_episode_metrics=selected_episode_metrics,
        selected_fit=fits[selected_spec_id],
        bootstrap_summary=bootstrap_summary,
    )


def select_ridge_penalty(
    comparison: pd.DataFrame,
    loss_tie_tolerance: float,
) -> pd.Series:
    if comparison.empty:
        msg = "cannot select a ridge penalty from an empty comparison"
        raise ValueError(msg)
    best_loss = float(comparison["mean_loss"].min())
    eligible = comparison.loc[
        comparison["mean_loss"].le(best_loss + loss_tie_tolerance)
    ]
    return eligible.sort_values("ridge_penalty", ascending=False).iloc[0]


def select_model_specification(
    comparison: pd.DataFrame,
    loss_tie_tolerance: float,
) -> pd.Series:
    if comparison.empty:
        msg = "cannot select a model from an empty comparison"
        raise ValueError(msg)
    best_loss = float(comparison["mean_loss"].min())
    eligible = comparison.loc[
        comparison["mean_loss"].le(best_loss + loss_tie_tolerance)
    ]
    return eligible.sort_values(
        ["interpretable_parameters", "mean_loss", "spec_id"],
    ).iloc[0]


def bootstrap_final_coefficients(
    fit: ConstrainedMNLFit,
    spec: ModelV2Spec,
    data: PreparedModelV2Data,
    matrices: TrainingMatrices,
    config: ModelV2Config,
) -> BootstrapResult:
    rng = np.random.default_rng(config.seed)
    rows: list[dict[str, object]] = []
    successful = 0
    for resample in range(config.coefficient_bootstrap_resamples):
        indices = rng.integers(0, len(matrices.choices), size=len(matrices.choices))
        bootstrap_fit = fit_constrained_ridge_mnl(
            spec,
            data,
            matrices,
            config,
            fit.ridge_penalty,
            observation_indices=indices,
            initial_coefficients=fit.coefficients,
        )
        successful += int(bootstrap_fit.converged)
        rows.extend(
            {
                "resample": resample,
                "feature": feature,
                "coefficient": coefficient,
                "converged": bootstrap_fit.converged,
            }
            for feature, coefficient in bootstrap_fit.coefficient_map.items()
        )
    draws = pd.DataFrame(rows)
    wide = draws.pivot_table(
        index="resample",
        columns="feature",
        values="coefficient",
    ).loc[:, list(spec.all_features)]
    alpha = 1 - config.confidence_level
    summary = (
        draws.groupby("feature", as_index=False)
        .agg(
            bootstrap_mean=("coefficient", "mean"),
            bootstrap_sd=("coefficient", "std"),
            boundary_frequency=(
                "coefficient",
                lambda values: float(
                    np.mean(
                        np.asarray(values, dtype=float)
                        <= config.coefficient_boundary_tolerance
                    )
                ),
            ),
            ci_lower=("coefficient", lambda values: float(values.quantile(alpha / 2))),
            ci_upper=(
                "coefficient",
                lambda values: float(values.quantile(1 - alpha / 2)),
            ),
        )
        .set_index("feature")
        .reindex(spec.all_features)
        .reset_index()
    )
    return BootstrapResult(
        coefficient_draws=draws,
        coefficient_summary=summary,
        covariance=np.cov(wide.to_numpy(dtype=float), rowvar=False, ddof=1),
        successful_resamples=successful,
    )


def run_robustness_analysis(
    data: PreparedModelV2Data,
    config: ModelV2Config,
    spec: ModelV2Spec,
    ridge_penalty: float,
) -> RobustnessResult:
    config_for_v1 = cast("ModelV1Config", config)
    fits: dict[str, ConstrainedMNLFit] = {}
    score_columns: dict[str, np.ndarray] = {}
    x = data.neighborhood_features.loc[:, list(spec.all_features)].to_numpy(
        dtype=float,
    )
    for window_days in (config.window_days, *config.sensitivity_window_days):
        label = f"trailing_{window_days}d"
        matrices = build_training_matrices(
            data.base,
            config_for_v1,
            window_days=window_days,
        )
        window_fit = fit_constrained_ridge_mnl(
            spec,
            data,
            matrices,
            config,
            ridge_penalty,
        )
        fits[label] = window_fit
        score_columns[label] = x @ window_fit.coefficients
    scores = pd.DataFrame(
        {
            "neighborhood": data.neighborhood_features["name_detail"].to_numpy(),
            **score_columns,
        },
    )
    score_names = list(score_columns)
    rank_correlations = scores.loc[:, score_names].corr(method="spearman")
    standard_label = f"trailing_{config.window_days}d"
    alternatives = rank_correlations.loc[standard_label].drop(standard_label)
    finite = alternatives.to_numpy(dtype=float)
    finite = finite[np.isfinite(finite)]
    return RobustnessResult(
        fits=fits,
        reference_scores=scores,
        rank_correlations=rank_correlations,
        median_rank_correlation=float(np.median(finite) if len(finite) else np.nan),
    )


def _fit_summary_row(
    fit: ConstrainedMNLFit,
    validation_year: int,
) -> dict[str, object]:
    return {
        "validation_year": validation_year,
        "spec_id": fit.spec_id,
        "ridge_penalty": fit.ridge_penalty,
        "sample_size": fit.sample_size,
        "raw_log_likelihood": fit.raw_log_likelihood,
        "penalized_objective": fit.penalized_objective,
        "converged": fit.converged,
        "iterations": fit.iterations,
        "maximum_projected_gradient": fit.maximum_projected_gradient,
        "message": fit.message,
    }


def _coefficient_rows(
    fit: ConstrainedMNLFit,
    *,
    validation_year: int | None = None,
) -> list[dict[str, object]]:
    return [
        {
            "validation_year": validation_year,
            "spec_id": fit.spec_id,
            "ridge_penalty": fit.ridge_penalty,
            "feature": feature,
            "coefficient": coefficient,
            "component": (
                "interpretable" if feature in fit.interpretable_features else "spatial"
            ),
        }
        for feature, coefficient in fit.coefficient_map.items()
    ]


def _episode_bootstrap_summary(
    delta_loss: np.ndarray,
    config: ModelV2Config,
) -> pd.DataFrame:
    rng = np.random.default_rng(config.seed)
    resampled = delta_loss[
        rng.integers(
            0,
            len(delta_loss),
            size=(config.episode_bootstrap_resamples, len(delta_loss)),
        )
    ].mean(axis=1)
    alpha = 1 - config.confidence_level
    return pd.DataFrame(
        [
            {
                "episodes": len(delta_loss),
                "mean_delta_loss": float(delta_loss.mean()),
                "confidence_level": config.confidence_level,
                "ci_lower": float(np.quantile(resampled, alpha / 2)),
                "ci_upper": float(np.quantile(resampled, 1 - alpha / 2)),
                "probability_better_than_benchmark": float(np.mean(resampled < 0)),
            },
        ],
    )


def _transform_definitions() -> list[dict[str, Any]]:
    definitions: list[dict[str, Any]] = [
        {
            "model_column": "desirability_services",
            "prepared_source_column": "accessibility_services_scaled",
            "family": "services",
            "component": "interpretable",
            "direction_multiplier": 1.0,
            "standardize": True,
            "description": "accessibility to urban services; higher is better",
        },
        {
            "model_column": "desirability_city_center",
            "prepared_source_column": "travel_time_city_center_scaled",
            "family": "city_center_access",
            "component": "interpretable",
            "direction_multiplier": -1.0,
            "standardize": True,
            "description": "negative city-center travel time; higher is better",
        },
        {
            "model_column": "desirability_nearest_crossing",
            "prepared_source_column": "travel_time_nearest_crossing_scaled",
            "family": "crossing_access",
            "component": "interpretable",
            "direction_multiplier": -1.0,
            "standardize": True,
            "description": "negative nearest-crossing travel time; higher is better",
        },
        {
            "model_column": "access_is_restricted",
            "prepared_source_column": "access_is_restricted",
            "family": "controlled_access_security",
            "component": "interpretable",
            "direction_multiplier": 1.0,
            "standardize": False,
            "description": "restricted or controlled access, encoded 0/1",
        },
    ]
    sectors = (
        "all",
        "manufacture",
        "construction",
        "logistics",
        "commerce",
        "business_services",
        "care_education_health",
        "local_services",
    )
    definitions.extend(
        {
            "model_column": f"desirability_jobs_{sector}_{horizon}",
            "prepared_source_column": f"jobs_{sector}_{horizon}_2025_scaled",
            "family": "job_accessibility",
            "component": "interpretable",
            "direction_multiplier": 1.0,
            "standardize": True,
            "description": (
                f"{sector.replace('_', ' ')} jobs within {horizon} minutes"
            ),
        }
        for horizon in (10, 20)
        for sector in sectors
    )
    definitions.extend(
        [
            {
                "model_column": "desirability_mfg_cluster_proximity",
                "prepared_source_column": "mfg_distance_nearest_cluster_km_scaled",
                "family": "manufacturing_cluster",
                "component": "interpretable",
                "direction_multiplier": -1.0,
                "standardize": True,
                "description": "negative distance to nearest manufacturing cluster",
            },
            {
                "model_column": "desirability_logistics_cluster_proximity",
                "prepared_source_column": (
                    "logistics_distance_nearest_cluster_km_scaled"
                ),
                "family": "logistics_cluster",
                "component": "interpretable",
                "direction_multiplier": -1.0,
                "standardize": True,
                "description": "negative distance to nearest logistics cluster",
            },
            {
                "model_column": "desirability_mfg_jobs_within_2km",
                "prepared_source_column": "log_mfg_jobs_within_2km",
                "family": "manufacturing_cluster",
                "component": "interpretable",
                "direction_multiplier": 1.0,
                "standardize": True,
                "description": "log manufacturing-cluster jobs within 2 km",
            },
            {
                "model_column": "desirability_logistics_jobs_within_2km",
                "prepared_source_column": "log_logistics_jobs_within_2km",
                "family": "logistics_cluster",
                "component": "interpretable",
                "direction_multiplier": 1.0,
                "standardize": True,
                "description": "log logistics-cluster jobs within 2 km",
            },
            {
                "model_column": "desirability_mfg_cluster_gravity",
                "prepared_source_column": "log_mfg_cluster_gravity_inv_sq",
                "family": "manufacturing_cluster",
                "component": "interpretable",
                "direction_multiplier": 1.0,
                "standardize": True,
                "description": "inverse-square manufacturing-cluster gravity",
            },
            {
                "model_column": "desirability_logistics_cluster_gravity",
                "prepared_source_column": "log_logistics_cluster_gravity_inv_sq",
                "family": "logistics_cluster",
                "component": "interpretable",
                "direction_multiplier": 1.0,
                "standardize": True,
                "description": "inverse-square logistics-cluster gravity",
            },
        ],
    )
    for model_column, source_column, description in (
        ("spatial_centroid_east", "centroid_east_km", "east coordinate"),
        ("spatial_centroid_north", "centroid_north_km", "north coordinate"),
        (
            "spatial_centroid_east_sq",
            "centroid_east_km_sq",
            "squared east coordinate",
        ),
        (
            "spatial_centroid_north_sq",
            "centroid_north_km_sq",
            "squared north coordinate",
        ),
        (
            "spatial_centroid_east_x_north",
            "centroid_east_x_north_km2",
            "east-by-north interaction",
        ),
    ):
        definitions.append(
            {
                "model_column": model_column,
                "prepared_source_column": source_column,
                "family": "spatial_adjustment",
                "component": "spatial",
                "direction_multiplier": 1.0,
                "standardize": True,
                "description": description,
            },
        )
    return definitions
