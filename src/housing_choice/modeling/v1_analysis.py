from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, cast

import geopandas as gpd
import numpy as np
import pandas as pd
from scipy.optimize import minimize
from scipy.special import logsumexp

from housing_choice.modeling.availability import (
    ActiveChoiceSet,
    add_centroid_spatial_controls,
    build_trailing_choice_set,
    prepare_baseline_transactions,
)
from housing_choice.modeling.choice_data import align_choice_data
from housing_choice.modeling.features import (
    build_feature_catalog,
    prepare_neighborhood_features,
)
from housing_choice.modeling.job_groups import add_job_group_features
from housing_choice.modeling.spatial_features import add_centroid_quadratic_features

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping, Sequence

    from housing_choice.modeling.v1_config import ModelV1Config


SUPPLY_FEATURE = "log_active_sales_12m"
BUILT_AREA_FEATURE = "log_built_area_ha"
BENCHMARK_SPEC_ID = "supply_benchmark"


@dataclass(frozen=True)
class ModelV1Spec:
    spec_id: str
    portable_features: tuple[str, ...]
    base_core_id: str
    extension_feature: str | None
    family: str

    @property
    def complexity(self) -> int:
        return len(self.portable_features)


@dataclass(frozen=True)
class PreparedModelV1Data:
    data_path: Path
    neighborhood_features_path: Path
    transactions_path: Path
    neighborhood_raw: gpd.GeoDataFrame
    transactions_raw: pd.DataFrame
    feature_catalog: pd.DataFrame
    neighborhood_features: gpd.GeoDataFrame
    transactions: pd.DataFrame
    built_area_columns: tuple[str, ...]
    job_group_catalog: pd.DataFrame
    launch_cohorts: pd.DataFrame
    centroid_origin_x: float
    centroid_origin_y: float
    name_to_idx: Mapping[str, int]


@dataclass(frozen=True)
class TrainingMatrices:
    transactions: pd.DataFrame
    availability: np.ndarray
    log_active_sales: np.ndarray
    log_built_area: np.ndarray
    choices: np.ndarray
    choice_set: ActiveChoiceSet


@dataclass(frozen=True)
class FastMNLFit:
    spec_id: str
    feature_names: tuple[str, ...]
    coefficients: np.ndarray
    final_log_likelihood: float
    null_log_likelihood: float
    sample_size: int
    converged: bool
    message: str
    iterations: int
    include_built_area: bool

    @property
    def coefficient_map(self) -> dict[str, float]:
        return dict(zip(self.feature_names, self.coefficients, strict=True))


@dataclass(frozen=True)
class RollingAnalysis:
    specs: Mapping[str, ModelV1Spec]
    fit_summary: pd.DataFrame
    coefficients: pd.DataFrame
    launch_metrics: pd.DataFrame
    training_summary: pd.DataFrame


@dataclass(frozen=True)
class SelectionResult:
    selected_spec_id: str
    selected_core_id: str
    comparison: pd.DataFrame


@dataclass(frozen=True)
class NestedValidationResult:
    selections: pd.DataFrame
    predictions: pd.DataFrame
    mean_delta_loss: float
    bootstrap_upper_bound: float
    confidence_level: float
    spatial_form_stable: bool


@dataclass(frozen=True)
class RobustnessResult:
    fits: Mapping[str, FastMNLFit]
    reference_scores: pd.DataFrame
    rank_correlations: pd.DataFrame
    median_rank_correlation: float


def prepare_model_v1_data(
    data_path: str | Path,
    config: ModelV1Config,
) -> PreparedModelV1Data:
    data_path = Path(data_path)
    neighborhood_features_path = data_path / "generated" / "col_final.gpkg"
    transactions_path = data_path / "generated" / "transactions_final.parquet"
    neighborhood_raw = gpd.read_file(neighborhood_features_path)
    if neighborhood_raw.crs is None:
        msg = "col_final.gpkg must declare a CRS"
        raise ValueError(msg)
    neighborhood_raw = neighborhood_raw.to_crs(config.training_crs)
    training_crs = config.training_crs
    transactions_raw = pd.read_parquet(transactions_path)

    feature_catalog = build_feature_catalog(neighborhood_raw)
    prepared = prepare_neighborhood_features(neighborhood_raw, feature_catalog)
    prepared = gpd.GeoDataFrame(
        prepared,
        geometry="geometry",
        crs=neighborhood_raw.crs,
    )
    centroids = prepared.geometry.centroid
    centroid_origin_x = float(centroids.x.median())
    centroid_origin_y = float(centroids.y.median())
    prepared = prepared.pipe(add_centroid_spatial_controls)
    prepared = prepared.pipe(add_centroid_quadratic_features)
    prepared, job_group_catalog = add_job_group_features(prepared)
    prepared = gpd.GeoDataFrame(prepared, geometry="geometry", crs=training_crs)

    built_area_columns = tuple(
        sorted(
            str(column)
            for column in prepared.columns
            if str(column).startswith("built_area_")
        ),
    )
    transactions = prepare_baseline_transactions(
        transactions_raw,
        prepared["name_detail"].tolist(),
        config.modeling_year_min,
        config.modeling_year_max,
    )
    aligned_features, aligned_transactions, name_to_idx = align_choice_data(
        prepared,
        transactions,
        prepared["name_detail"].tolist(),
    )
    aligned_features = gpd.GeoDataFrame(
        aligned_features,
        geometry="geometry",
        crs=training_crs,
    )
    launch_cohorts = (
        aligned_transactions.groupby(
            ["neighborhood_idx", "neighborhood"],
            as_index=False,
        )
        .agg(launch_date=("purchase_date", "min"))
        .assign(launch_year=lambda frame: frame["launch_date"].dt.year)
        .sort_values(["launch_date", "neighborhood_idx"])
        .reset_index(drop=True)
    )
    return PreparedModelV1Data(
        data_path=data_path,
        neighborhood_features_path=neighborhood_features_path,
        transactions_path=transactions_path,
        neighborhood_raw=neighborhood_raw,
        transactions_raw=transactions_raw,
        feature_catalog=feature_catalog,
        neighborhood_features=aligned_features,
        transactions=aligned_transactions,
        built_area_columns=built_area_columns,
        job_group_catalog=job_group_catalog,
        launch_cohorts=launch_cohorts,
        centroid_origin_x=centroid_origin_x,
        centroid_origin_y=centroid_origin_y,
        name_to_idx=name_to_idx,
    )


def build_model_v1_specs(
    data: PreparedModelV1Data,
    config: ModelV1Config,
) -> dict[str, ModelV1Spec]:
    core_features = {
        "core_nonspatial": config.nonspatial_core,
        "core_linear": config.linear_core,
        "core_quadratic": config.quadratic_core,
    }
    job_extensions = tuple(data.job_group_catalog["model_column"].astype(str))
    extension_features = (*job_extensions, *config.cluster_extensions)
    extension_family = {
        **dict.fromkeys(job_extensions, "job_accessibility"),
        **{
            feature: (
                "manufacturing_cluster" if "mfg" in feature else "logistics_cluster"
            )
            for feature in config.cluster_extensions
        },
    }
    specs: dict[str, ModelV1Spec] = {
        BENCHMARK_SPEC_ID: ModelV1Spec(
            spec_id=BENCHMARK_SPEC_ID,
            portable_features=(),
            base_core_id=BENCHMARK_SPEC_ID,
            extension_feature=None,
            family="benchmark",
        ),
    }
    for core_id, features in core_features.items():
        specs[core_id] = ModelV1Spec(
            spec_id=core_id,
            portable_features=tuple(features),
            base_core_id=core_id,
            extension_feature=None,
            family="structural_core",
        )
        for extension in extension_features:
            spec_id = f"{core_id}__plus__{extension}"
            specs[spec_id] = ModelV1Spec(
                spec_id=spec_id,
                portable_features=(*features, extension),
                base_core_id=core_id,
                extension_feature=extension,
                family=extension_family[extension],
            )

    required = {
        feature for spec in specs.values() for feature in spec.portable_features
    }
    missing = sorted(required.difference(data.neighborhood_features.columns))
    if missing:
        msg = f"prepared neighborhood data is missing model_v1 features: {missing}"
        raise ValueError(msg)
    return specs


def build_training_matrices(
    data: PreparedModelV1Data,
    config: ModelV1Config,
    *,
    validation_year: int | None = None,
    window_days: int | None = None,
    excluded_neighborhoods: Iterable[str] = (),
) -> TrainingMatrices:
    transactions = data.transactions.copy()
    if validation_year is not None:
        transactions = transactions.loc[
            transactions["purchase_date"] < pd.Timestamp(validation_year, 1, 1)
        ]
    excluded = set(excluded_neighborhoods)
    if excluded:
        transactions = transactions.loc[~transactions["neighborhood"].isin(excluded)]
    transactions = transactions.sort_values(
        ["purchase_date", "transaction_id"],
    ).reset_index(drop=True)
    choice_set = build_trailing_choice_set(
        transactions,
        len(data.neighborhood_features),
        window_days=window_days or config.window_days,
        min_available_alternatives=config.min_available_alternatives,
    )
    kept = choice_set.transactions
    built_by_year = {
        int(column.rsplit("_", maxsplit=1)[1]): np.log1p(
            data.neighborhood_features[column].astype(float).to_numpy() / 10_000,
        )
        for column in data.built_area_columns
    }
    log_built_area = np.vstack(
        [built_by_year[int(year)] for year in kept["purchase_year"]],
    )
    return TrainingMatrices(
        transactions=kept,
        availability=choice_set.availability,
        log_active_sales=np.log1p(choice_set.active_sales),
        log_built_area=log_built_area,
        choices=kept["neighborhood_idx"].astype(int).to_numpy(),
        choice_set=choice_set,
    )


def fit_fast_model_v1(
    spec: ModelV1Spec,
    data: PreparedModelV1Data,
    matrices: TrainingMatrices,
    config: ModelV1Config,
    *,
    include_built_area: bool = True,
) -> FastMNLFit:
    static_x = data.neighborhood_features.loc[
        :,
        list(spec.portable_features),
    ].to_numpy(dtype=float)
    feature_names = (
        *spec.portable_features,
        SUPPLY_FEATURE,
        *((BUILT_AREA_FEATURE,) if include_built_area else ()),
    )
    n_static = len(spec.portable_features)
    choices = matrices.choices
    choice_rows = np.arange(len(choices))
    availability = matrices.availability
    log_active_sales = matrices.log_active_sales
    log_built_area = matrices.log_built_area

    def objective(beta: np.ndarray) -> tuple[float, np.ndarray]:
        static_utility = (
            static_x @ beta[:n_static]
            if n_static
            else np.zeros(static_x.shape[0], dtype=float)
        )
        supply_beta = beta[n_static]
        utility = static_utility[None, :] + supply_beta * log_active_sales
        if include_built_area:
            utility = utility + beta[-1] * log_built_area
        utility = np.where(availability, utility, -np.inf)
        log_denominator = logsumexp(utility, axis=1)
        chosen_utility = utility[choice_rows, choices]
        probabilities = np.exp(utility - log_denominator[:, None])

        gradient_parts: list[np.ndarray] = []
        if n_static:
            expected_static = probabilities.sum(axis=0) @ static_x
            chosen_static = static_x[choices].sum(axis=0)
            gradient_parts.append(expected_static - chosen_static)
        expected_supply = float(np.sum(probabilities * log_active_sales))
        chosen_supply = float(log_active_sales[choice_rows, choices].sum())
        gradient_parts.append(np.array([expected_supply - chosen_supply]))
        if include_built_area:
            expected_built = float(np.sum(probabilities * log_built_area))
            chosen_built = float(log_built_area[choice_rows, choices].sum())
            gradient_parts.append(np.array([expected_built - chosen_built]))
        return (
            float((log_denominator - chosen_utility).sum()),
            np.concatenate(gradient_parts),
        )

    optimization = minimize(
        objective,
        np.zeros(len(feature_names), dtype=float),
        method="L-BFGS-B",
        jac=True,
        options={
            "maxiter": config.fast_max_iterations,
            "ftol": config.fast_function_tolerance,
            "gtol": config.fast_gradient_tolerance,
        },
    )
    null_log_likelihood = -float(np.log(availability.sum(axis=1)).sum())
    return FastMNLFit(
        spec_id=spec.spec_id,
        feature_names=feature_names,
        coefficients=np.asarray(optimization.x, dtype=float),
        final_log_likelihood=-float(optimization.fun),
        null_log_likelihood=null_log_likelihood,
        sample_size=len(choices),
        converged=bool(optimization.success),
        message=str(optimization.message),
        iterations=int(getattr(optimization, "nit", 0)),
        include_built_area=include_built_area,
    )


def score_launch_cohort(
    fit: FastMNLFit,
    spec: ModelV1Spec,
    data: PreparedModelV1Data,
    *,
    launch_year: int,
    window_days: int,
) -> pd.DataFrame:
    features = data.neighborhood_features.loc[
        :,
        list(spec.portable_features),
    ].to_numpy(dtype=float)
    portable_beta = np.array(
        [fit.coefficient_map[feature] for feature in spec.portable_features],
        dtype=float,
    )
    portable_utility = (
        features @ portable_beta
        if len(spec.portable_features)
        else np.zeros(len(data.neighborhood_features), dtype=float)
    )
    launch_rows = data.launch_cohorts.loc[
        data.launch_cohorts["launch_year"].eq(launch_year)
    ]
    rows: list[dict[str, object]] = []
    for choice_value, neighborhood_value, launch_date_value in launch_rows.loc[
        :,
        ["neighborhood_idx", "neighborhood", "launch_date"],
    ].itertuples(index=False, name=None):
        launch_date = cast("pd.Timestamp", launch_date_value)
        prior = data.transactions.loc[
            data.transactions["purchase_date"].ge(
                launch_date - pd.Timedelta(days=window_days),
            )
            & data.transactions["purchase_date"].lt(launch_date)
        ]
        incumbent_ids = set(prior["neighborhood_idx"].astype(int))
        choice_id = cast("int", choice_value)
        comparison_ids = np.array(sorted({*incumbent_ids, choice_id}), dtype=int)
        comparison_utility = portable_utility[comparison_ids]
        candidate_position = int(np.flatnonzero(comparison_ids == choice_id)[0])
        log_probability = float(
            comparison_utility[candidate_position] - logsumexp(comparison_utility),
        )
        candidate_utility = float(comparison_utility[candidate_position])
        other_utility = np.delete(comparison_utility, candidate_position)
        lower = float(np.sum(other_utility < candidate_utility))
        tied = float(np.sum(other_utility == candidate_utility))
        percentile = (lower + 0.5 * tied) / len(other_utility)
        benchmark_loss = math.log(len(comparison_ids))
        rows.append(
            {
                "spec_id": spec.spec_id,
                "base_core_id": spec.base_core_id,
                "extension_feature": spec.extension_feature or "",
                "validation_year": launch_year,
                "neighborhood_idx": choice_id,
                "neighborhood": str(neighborhood_value),
                "launch_date": launch_date,
                "choice_set_size": len(comparison_ids),
                "log_probability": log_probability,
                "loss": -log_probability,
                "benchmark_loss": benchmark_loss,
                "delta_loss": -log_probability - benchmark_loss,
                "portable_percentile": percentile,
                "top_quartile": percentile >= 0.75,
            },
        )
    return pd.DataFrame(rows)


def run_rolling_analysis(
    data: PreparedModelV1Data,
    config: ModelV1Config,
    specs: Mapping[str, ModelV1Spec] | None = None,
) -> RollingAnalysis:
    specs = dict(specs or build_model_v1_specs(data, config))
    fit_rows: list[dict[str, object]] = []
    coefficient_rows: list[dict[str, object]] = []
    metric_frames: list[pd.DataFrame] = []
    training_rows: list[pd.DataFrame] = []

    for validation_year in config.rolling_years:
        matrices = build_training_matrices(
            data,
            config,
            validation_year=validation_year,
        )
        training_rows.append(
            matrices.choice_set.summary.assign(validation_year=validation_year),
        )
        for spec in specs.values():
            fit = fit_fast_model_v1(spec, data, matrices, config)
            fit_rows.append(
                {
                    "validation_year": validation_year,
                    "spec_id": spec.spec_id,
                    "base_core_id": spec.base_core_id,
                    "extension_feature": spec.extension_feature or "",
                    "portable_parameters": spec.complexity,
                    "parameters": len(fit.feature_names),
                    "sample_size": fit.sample_size,
                    "final_log_likelihood": fit.final_log_likelihood,
                    "null_log_likelihood": fit.null_log_likelihood,
                    "aic": 2 * len(fit.feature_names) - 2 * fit.final_log_likelihood,
                    "bic": (
                        math.log(fit.sample_size) * len(fit.feature_names)
                        - 2 * fit.final_log_likelihood
                    ),
                    "converged": fit.converged,
                    "iterations": fit.iterations,
                    "message": fit.message,
                },
            )
            coefficient_rows.extend(
                {
                    "validation_year": validation_year,
                    "spec_id": spec.spec_id,
                    "feature": feature,
                    "coefficient": coefficient,
                }
                for feature, coefficient in fit.coefficient_map.items()
            )
            metric_frames.append(
                score_launch_cohort(
                    fit,
                    spec,
                    data,
                    launch_year=validation_year,
                    window_days=config.window_days,
                ),
            )
    return RollingAnalysis(
        specs=specs,
        fit_summary=pd.DataFrame(fit_rows),
        coefficients=pd.DataFrame(coefficient_rows),
        launch_metrics=pd.concat(metric_frames, ignore_index=True),
        training_summary=pd.concat(training_rows, ignore_index=True),
    )


def aggregate_launch_metrics(
    launch_metrics: pd.DataFrame,
    specs: Mapping[str, ModelV1Spec],
    validation_years: Sequence[int],
    spec_ids: Iterable[str],
) -> pd.DataFrame:
    wanted_ids = set(spec_ids)
    filtered = launch_metrics.loc[
        launch_metrics["validation_year"].isin(validation_years)
        & launch_metrics["spec_id"].isin(wanted_ids)
    ]
    aggregate = (
        filtered.groupby("spec_id", as_index=False)
        .agg(
            developments=("neighborhood", "size"),
            mean_loss=("loss", "mean"),
            loss_sd=("loss", "std"),
            mean_delta_loss=("delta_loss", "mean"),
            mean_percentile=("portable_percentile", "mean"),
            top_quartile_rate=("top_quartile", "mean"),
        )
        .assign(
            loss_se=lambda frame: (
                frame["loss_sd"].fillna(0) / np.sqrt(frame["developments"])
            ),
            complexity=lambda frame: frame["spec_id"].map(
                {spec_id: spec.complexity for spec_id, spec in specs.items()},
            ),
            base_core_id=lambda frame: frame["spec_id"].map(
                {spec_id: spec.base_core_id for spec_id, spec in specs.items()},
            ),
            extension_feature=lambda frame: frame["spec_id"].map(
                {
                    spec_id: spec.extension_feature or ""
                    for spec_id, spec in specs.items()
                },
            ),
        )
    )
    return aggregate.sort_values(["mean_loss", "complexity", "spec_id"]).reset_index(
        drop=True,
    )


def select_one_standard_error(comparison: pd.DataFrame) -> str:
    if comparison.empty:
        msg = "cannot select a model from an empty comparison"
        raise ValueError(msg)
    best = comparison.sort_values(["mean_loss", "complexity", "spec_id"]).iloc[0]
    threshold = float(best["mean_loss"] + best["loss_se"])
    eligible = comparison.loc[comparison["mean_loss"].le(threshold)]
    return str(
        eligible.sort_values(["complexity", "mean_loss", "spec_id"]).iloc[0]["spec_id"],
    )


def select_model_v1(
    rolling: RollingAnalysis,
    config: ModelV1Config,
    validation_years: Sequence[int],
) -> SelectionResult:
    core_ids = ("core_nonspatial", "core_linear", "core_quadratic")
    core_comparison = aggregate_launch_metrics(
        rolling.launch_metrics,
        rolling.specs,
        validation_years,
        core_ids,
    )
    selected_core_id = select_one_standard_error(core_comparison)
    candidate_ids = [
        BENCHMARK_SPEC_ID,
        selected_core_id,
        *[
            spec_id
            for spec_id, spec in rolling.specs.items()
            if spec.base_core_id == selected_core_id
            and spec.extension_feature is not None
            and extension_sign_is_stable(
                rolling.coefficients,
                spec,
                validation_years,
                config.extension_sign_folds,
            )
        ],
    ]
    comparison = aggregate_launch_metrics(
        rolling.launch_metrics,
        rolling.specs,
        validation_years,
        candidate_ids,
    )
    selected_spec_id = select_one_standard_error(comparison)
    comparison = comparison.assign(
        selected_core=lambda frame: frame["base_core_id"].eq(selected_core_id),
        selected_model=lambda frame: frame["spec_id"].eq(selected_spec_id),
    )
    return SelectionResult(
        selected_spec_id=selected_spec_id,
        selected_core_id=selected_core_id,
        comparison=comparison,
    )


def extension_sign_is_stable(
    coefficients: pd.DataFrame,
    spec: ModelV1Spec,
    validation_years: Sequence[int],
    required_folds: int,
) -> bool:
    if spec.extension_feature is None:
        return True
    values = coefficients.loc[
        coefficients["spec_id"].eq(spec.spec_id)
        & coefficients["feature"].eq(spec.extension_feature)
        & coefficients["validation_year"].isin(validation_years),
        "coefficient",
    ].to_numpy(dtype=float)
    positive = int(np.sum(values > 0))
    negative = int(np.sum(values < 0))
    return max(positive, negative) >= min(required_folds, len(validation_years))


def run_nested_validation(
    rolling: RollingAnalysis,
    config: ModelV1Config,
) -> NestedValidationResult:
    selections: list[dict[str, object]] = []
    prediction_frames: list[pd.DataFrame] = []
    for outer_year in config.outer_years:
        inner_years = tuple(year for year in config.rolling_years if year < outer_year)
        selection = select_model_v1(rolling, config, inner_years)
        spec = rolling.specs[selection.selected_spec_id]
        predictions = rolling.launch_metrics.loc[
            rolling.launch_metrics["validation_year"].eq(outer_year)
            & rolling.launch_metrics["spec_id"].eq(selection.selected_spec_id)
        ].copy()
        predictions["outer_year"] = outer_year
        predictions["inner_years"] = ", ".join(map(str, inner_years))
        prediction_frames.append(predictions)
        selections.append(
            {
                "outer_year": outer_year,
                "inner_years": list(inner_years),
                "selected_core_id": selection.selected_core_id,
                "selected_spec_id": selection.selected_spec_id,
                "extension_feature": spec.extension_feature or "",
                "outer_developments": len(predictions),
            },
        )
    predictions = pd.concat(prediction_frames, ignore_index=True)
    mean_delta_loss = float(predictions["delta_loss"].mean())
    rng = np.random.default_rng(config.seed)
    delta = predictions["delta_loss"].to_numpy(dtype=float)
    resampled_means = delta[
        rng.integers(0, len(delta), size=(config.bootstrap_resamples, len(delta)))
    ].mean(axis=1)
    upper_bound = float(np.quantile(resampled_means, config.confidence_level))
    selections_frame = pd.DataFrame(selections)
    spatial_form_stable = bool(
        selections_frame["selected_core_id"].value_counts().max() >= 2
    )
    return NestedValidationResult(
        selections=selections_frame,
        predictions=predictions,
        mean_delta_loss=mean_delta_loss,
        bootstrap_upper_bound=upper_bound,
        confidence_level=config.confidence_level,
        spatial_form_stable=spatial_form_stable,
    )


def run_model_v1_robustness(
    data: PreparedModelV1Data,
    config: ModelV1Config,
    spec: ModelV1Spec,
) -> RobustnessResult:
    fits: dict[str, FastMNLFit] = {}
    score_columns: dict[str, np.ndarray] = {}
    windows = (config.window_days, *config.sensitivity_window_days)
    for window in windows:
        label = f"trailing_{window}d"
        matrices = build_training_matrices(
            data,
            config,
            window_days=window,
        )
        fit = fit_fast_model_v1(spec, data, matrices, config)
        fits[label] = fit
        score_columns[label] = _portable_reference_scores(data, spec, fit)

    standard_matrices = build_training_matrices(data, config)
    no_built_fit = fit_fast_model_v1(
        spec,
        data,
        standard_matrices,
        config,
        include_built_area=False,
    )
    fits["trailing_365d_no_built"] = no_built_fit
    score_columns["trailing_365d_no_built"] = _portable_reference_scores(
        data,
        spec,
        no_built_fit,
    )

    top_five = data.transactions["neighborhood"].value_counts().head(5).index.tolist()
    concentrated_matrices = build_training_matrices(
        data,
        config,
        excluded_neighborhoods=top_five,
    )
    concentration_fit = fit_fast_model_v1(
        spec,
        data,
        concentrated_matrices,
        config,
    )
    fits["exclude_top_5"] = concentration_fit
    score_columns["exclude_top_5"] = _portable_reference_scores(
        data,
        spec,
        concentration_fit,
    )

    reference_scores = pd.DataFrame(
        {
            "neighborhood_idx": data.neighborhood_features.index,
            "neighborhood": data.neighborhood_features["name_detail"].to_numpy(),
            **score_columns,
        },
    )
    score_names = list(score_columns)
    rank_correlations = reference_scores.loc[:, score_names].corr(method="spearman")
    standard_label = f"trailing_{config.window_days}d"
    standard_correlations = rank_correlations.loc[standard_label].drop(standard_label)
    finite_correlations = standard_correlations.to_numpy(dtype=float)
    finite_correlations = finite_correlations[np.isfinite(finite_correlations)]
    return RobustnessResult(
        fits=fits,
        reference_scores=reference_scores,
        rank_correlations=rank_correlations,
        median_rank_correlation=float(
            np.median(finite_correlations) if len(finite_correlations) else np.nan,
        ),
    )


def _portable_reference_scores(
    data: PreparedModelV1Data,
    spec: ModelV1Spec,
    fit: FastMNLFit,
) -> np.ndarray:
    if not spec.portable_features:
        return np.zeros(len(data.neighborhood_features), dtype=float)
    feature_values = data.neighborhood_features.loc[
        :,
        list(spec.portable_features),
    ].to_numpy(dtype=float)
    coefficients = np.array(
        [fit.coefficient_map[feature] for feature in spec.portable_features],
        dtype=float,
    )
    return feature_values @ coefficients


def model_spec_frame(specs: Mapping[str, ModelV1Spec]) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "spec_id": spec.spec_id,
                "base_core_id": spec.base_core_id,
                "family": spec.family,
                "extension_feature": spec.extension_feature or "",
                "portable_parameters": spec.complexity,
                "portable_features": ", ".join(spec.portable_features),
            }
            for spec in specs.values()
        ],
    )
