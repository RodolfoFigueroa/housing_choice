from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, cast

import geopandas as gpd
import numpy as np
import pandas as pd
from scipy.optimize import minimize, minimize_scalar
from scipy.special import expit, logsumexp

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
BENCHMARK_SPEC_ID = "calibrated_entry_benchmark"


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
    entry_cohorts: pd.DataFrame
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
class EntryEpisode:
    validation_year: int
    neighborhood_idx: int
    neighborhood: str
    entry_date: pd.Timestamp
    followup_end_date: pd.Timestamp
    transaction_rows: np.ndarray
    availability: np.ndarray
    choices: np.ndarray


@dataclass(frozen=True)
class EntryPredictionRecord:
    spec_id: str
    validation_year: int
    neighborhood_idx: int
    neighborhood: str
    entry_date: pd.Timestamp
    followup_end_date: pd.Timestamp
    log_odds: np.ndarray
    chosen_candidate: np.ndarray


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
    entry_records: Mapping[str, tuple[EntryPredictionRecord, ...]]
    episode_metrics: pd.DataFrame
    episode_audit: pd.DataFrame
    training_summary: pd.DataFrame


@dataclass(frozen=True)
class SelectionResult:
    selected_spec_id: str
    selected_core_id: str
    entry_intercept: float
    benchmark_entry_intercept: float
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
    entry_cohorts = (
        aligned_transactions.groupby(
            ["neighborhood_idx", "neighborhood"],
            as_index=False,
        )
        .agg(entry_date=("purchase_date", "min"))
        .assign(entry_year=lambda frame: frame["entry_date"].dt.year)
        .sort_values(["entry_date", "neighborhood_idx"])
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
        entry_cohorts=entry_cohorts,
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


def build_entry_episodes(
    data: PreparedModelV1Data,
    config: ModelV1Config,
    matrices: TrainingMatrices,
) -> tuple[tuple[EntryEpisode, ...], pd.DataFrame]:
    """Build complete, fixed-horizon entry episodes without inventing launch dates."""
    last_observed_date = cast(
        "pd.Timestamp", matrices.transactions["purchase_date"].max()
    )
    episodes: list[EntryEpisode] = []
    audit_rows: list[dict[str, object]] = []
    for (
        candidate_value,
        neighborhood_value,
        entry_date_value,
        entry_year_value,
    ) in data.entry_cohorts.loc[
        :,
        ["neighborhood_idx", "neighborhood", "entry_date", "entry_year"],
    ].itertuples(index=False, name=None):
        entry_year = cast("int", entry_year_value)
        if entry_year not in config.rolling_years:
            continue
        entry_date = cast("pd.Timestamp", entry_date_value)
        followup_end_date = entry_date + pd.Timedelta(days=config.entry_followup_days)
        complete_followup = followup_end_date <= last_observed_date
        transaction_rows = np.flatnonzero(
            matrices.transactions["purchase_date"]
            .between(entry_date, followup_end_date, inclusive="left")
            .to_numpy(),
        )
        candidate_idx = cast("int", candidate_value)
        episode_choices = matrices.choices[transaction_rows]
        candidate_transactions = int(np.sum(episode_choices == candidate_idx))
        audit_rows.append(
            {
                "validation_year": entry_year,
                "neighborhood_idx": candidate_idx,
                "neighborhood": str(neighborhood_value),
                "entry_date": entry_date,
                "followup_end_date": followup_end_date,
                "complete_followup": complete_followup,
                "market_transactions": len(transaction_rows),
                "candidate_transactions": candidate_transactions,
                "observed_candidate_share": (
                    candidate_transactions / len(transaction_rows)
                    if len(transaction_rows)
                    else np.nan
                ),
            },
        )
        if not complete_followup or not len(transaction_rows):
            continue
        availability = matrices.availability[transaction_rows].copy()
        availability[:, candidate_idx] = True
        episodes.append(
            EntryEpisode(
                validation_year=entry_year,
                neighborhood_idx=candidate_idx,
                neighborhood=str(neighborhood_value),
                entry_date=entry_date,
                followup_end_date=followup_end_date,
                transaction_rows=transaction_rows,
                availability=availability,
                choices=episode_choices,
            ),
        )
    return tuple(episodes), pd.DataFrame(audit_rows)


def score_entry_episodes(
    fit: FastMNLFit,
    spec: ModelV1Spec,
    data: PreparedModelV1Data,
    episodes: Sequence[EntryEpisode],
    *,
    validation_year: int,
) -> tuple[EntryPredictionRecord, ...]:
    return score_entry_episodes_from_coefficients(
        spec,
        fit.coefficient_map,
        data,
        episodes,
        validation_year=validation_year,
    )


def score_entry_episodes_from_coefficients(
    spec: ModelV1Spec,
    coefficients: Mapping[str, float],
    data: PreparedModelV1Data,
    episodes: Sequence[EntryEpisode],
    *,
    validation_year: int | None = None,
) -> tuple[EntryPredictionRecord, ...]:
    """Score entry episodes using only deployable neighborhood covariates."""
    feature_values = data.neighborhood_features.loc[
        :,
        list(spec.portable_features),
    ].to_numpy(dtype=float)
    portable_beta = np.array(
        [coefficients[feature] for feature in spec.portable_features],
        dtype=float,
    )
    portable_utility = (
        feature_values @ portable_beta
        if len(spec.portable_features)
        else np.zeros(len(data.neighborhood_features), dtype=float)
    )
    records: list[EntryPredictionRecord] = []
    for episode in episodes:
        if validation_year is not None and episode.validation_year != validation_year:
            continue
        incumbent_availability = episode.availability.copy()
        incumbent_availability[:, episode.neighborhood_idx] = False
        incumbent_logsum = logsumexp(
            np.where(
                incumbent_availability,
                portable_utility[None, :],
                -np.inf,
            ),
            axis=1,
        )
        records.append(
            EntryPredictionRecord(
                spec_id=spec.spec_id,
                validation_year=episode.validation_year,
                neighborhood_idx=episode.neighborhood_idx,
                neighborhood=episode.neighborhood,
                entry_date=episode.entry_date,
                followup_end_date=episode.followup_end_date,
                log_odds=(
                    portable_utility[episode.neighborhood_idx] - incumbent_logsum
                ),
                chosen_candidate=np.asarray(
                    episode.choices == episode.neighborhood_idx,
                    dtype=bool,
                ),
            ),
        )
    return tuple(records)


def calibrate_entry_intercept(
    records: Sequence[EntryPredictionRecord],
    config: ModelV1Config,
) -> float:
    if not records:
        msg = "cannot calibrate an entry intercept without complete episodes"
        raise ValueError(msg)

    def objective(intercept: float) -> float:
        return float(
            np.mean(
                [_entry_episode_loss(record, intercept) for record in records],
            ),
        )

    result = minimize_scalar(
        objective,
        bounds=(
            config.entry_intercept_lower_bound,
            config.entry_intercept_upper_bound,
        ),
        method="bounded",
    )
    return float(result.x)


def entry_episode_metrics(
    records: Sequence[EntryPredictionRecord],
    entry_intercept: float,
) -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "episode_id": (f"{record.validation_year}:{record.neighborhood_idx}"),
                "spec_id": record.spec_id,
                "validation_year": record.validation_year,
                "neighborhood_idx": record.neighborhood_idx,
                "neighborhood": record.neighborhood,
                "entry_date": record.entry_date,
                "followup_end_date": record.followup_end_date,
                "market_transactions": len(record.chosen_candidate),
                "candidate_transactions": int(record.chosen_candidate.sum()),
                "observed_candidate_share": float(record.chosen_candidate.mean()),
                "mean_predicted_candidate_probability": float(
                    expit(entry_intercept + record.log_odds).mean(),
                ),
                "binary_loss": _entry_episode_loss(record, entry_intercept),
                "entry_intercept": entry_intercept,
            }
            for record in records
        ],
    )


def _entry_episode_loss(
    record: EntryPredictionRecord,
    entry_intercept: float,
) -> float:
    logit = entry_intercept + record.log_odds
    outcomes = record.chosen_candidate.astype(float)
    return float(np.mean(np.logaddexp(0, logit) - outcomes * logit))


def run_rolling_analysis(
    data: PreparedModelV1Data,
    config: ModelV1Config,
    specs: Mapping[str, ModelV1Spec] | None = None,
) -> RollingAnalysis:
    specs = dict(specs or build_model_v1_specs(data, config))
    fit_rows: list[dict[str, object]] = []
    coefficient_rows: list[dict[str, object]] = []
    training_rows: list[pd.DataFrame] = []
    entry_records: dict[str, list[EntryPredictionRecord]] = {
        spec_id: [] for spec_id in specs
    }
    full_matrices = build_training_matrices(data, config)
    episodes, episode_audit = build_entry_episodes(data, config, full_matrices)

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
            entry_records[spec.spec_id].extend(
                score_entry_episodes(
                    fit,
                    spec,
                    data,
                    episodes,
                    validation_year=validation_year,
                ),
            )
    frozen_records = {
        spec_id: tuple(records) for spec_id, records in entry_records.items()
    }
    metric_frames = []
    for records in frozen_records.values():
        intercept = calibrate_entry_intercept(records, config)
        metric_frames.append(entry_episode_metrics(records, intercept))
    return RollingAnalysis(
        specs=specs,
        fit_summary=pd.DataFrame(fit_rows),
        coefficients=pd.DataFrame(coefficient_rows),
        entry_records=frozen_records,
        episode_metrics=pd.concat(metric_frames, ignore_index=True),
        episode_audit=episode_audit,
        training_summary=pd.concat(training_rows, ignore_index=True),
    )


def aggregate_entry_metrics(
    rolling: RollingAnalysis,
    config: ModelV1Config,
    validation_years: Sequence[int],
    spec_ids: Iterable[str],
) -> pd.DataFrame:
    wanted_ids = tuple(dict.fromkeys(spec_ids))
    benchmark_records = _records_for_years(
        rolling.entry_records[BENCHMARK_SPEC_ID],
        validation_years,
    )
    benchmark_intercept = calibrate_entry_intercept(benchmark_records, config)
    benchmark_metrics = entry_episode_metrics(
        benchmark_records,
        benchmark_intercept,
    ).loc[:, ["episode_id", "binary_loss"]]
    rows: list[dict[str, object]] = []
    for spec_id in wanted_ids:
        records = _records_for_years(
            rolling.entry_records[spec_id],
            validation_years,
        )
        intercept = calibrate_entry_intercept(records, config)
        metrics = entry_episode_metrics(records, intercept)
        compared = metrics.merge(
            benchmark_metrics,
            on="episode_id",
            suffixes=("", "_benchmark"),
            validate="one_to_one",
        )
        loss = compared["binary_loss"]
        spec = rolling.specs[spec_id]
        rows.append(
            {
                "spec_id": spec_id,
                "episodes": len(compared),
                "market_transactions": int(compared["market_transactions"].sum()),
                "candidate_transactions": int(
                    compared["candidate_transactions"].sum(),
                ),
                "mean_loss": float(loss.mean()),
                "loss_sd": float(loss.std()),
                "loss_se": float(loss.std() / np.sqrt(len(loss))),
                "mean_delta_loss": float(
                    (loss - compared["binary_loss_benchmark"]).mean(),
                ),
                "mean_observed_share": float(
                    compared["observed_candidate_share"].mean(),
                ),
                "mean_predicted_share": float(
                    compared["mean_predicted_candidate_probability"].mean(),
                ),
                "entry_intercept": intercept,
                "complexity": spec.complexity,
                "base_core_id": spec.base_core_id,
                "extension_feature": spec.extension_feature or "",
            },
        )
    return (
        pd.DataFrame(rows)
        .sort_values(
            ["mean_loss", "complexity", "spec_id"],
        )
        .reset_index(drop=True)
    )


def _records_for_years(
    records: Sequence[EntryPredictionRecord],
    validation_years: Sequence[int],
) -> tuple[EntryPredictionRecord, ...]:
    wanted_years = set(validation_years)
    return tuple(record for record in records if record.validation_year in wanted_years)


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
    core_comparison = aggregate_entry_metrics(
        rolling,
        config,
        validation_years,
        core_ids,
    )
    selected_core_id = select_one_standard_error(core_comparison)
    candidate_ids = [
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
    candidate_comparison = aggregate_entry_metrics(
        rolling,
        config,
        validation_years,
        candidate_ids,
    )
    selected_spec_id = select_one_standard_error(candidate_comparison)
    benchmark_comparison = aggregate_entry_metrics(
        rolling,
        config,
        validation_years,
        (BENCHMARK_SPEC_ID,),
    )
    comparison = (
        pd.concat(
            [benchmark_comparison, candidate_comparison],
            ignore_index=True,
        )
        .assign(
            selected_core=lambda frame: frame["base_core_id"].eq(selected_core_id),
            selected_model=lambda frame: frame["spec_id"].eq(selected_spec_id),
        )
        .sort_values(["mean_loss", "complexity", "spec_id"])
    )
    selected_row = comparison.loc[comparison["spec_id"].eq(selected_spec_id)].iloc[0]
    benchmark_row = comparison.loc[comparison["spec_id"].eq(BENCHMARK_SPEC_ID)].iloc[0]
    return SelectionResult(
        selected_spec_id=selected_spec_id,
        selected_core_id=selected_core_id,
        entry_intercept=float(selected_row["entry_intercept"]),
        benchmark_entry_intercept=float(benchmark_row["entry_intercept"]),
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
        model_records = _records_for_years(
            rolling.entry_records[selection.selected_spec_id],
            (outer_year,),
        )
        benchmark_records = _records_for_years(
            rolling.entry_records[BENCHMARK_SPEC_ID],
            (outer_year,),
        )
        predictions = entry_episode_metrics(
            model_records,
            selection.entry_intercept,
        ).merge(
            entry_episode_metrics(
                benchmark_records,
                selection.benchmark_entry_intercept,
            ).loc[:, ["episode_id", "binary_loss"]],
            on="episode_id",
            suffixes=("", "_benchmark"),
            validate="one_to_one",
        )
        predictions["delta_loss"] = (
            predictions["binary_loss"] - predictions["binary_loss_benchmark"]
        )
        predictions["outer_year"] = outer_year
        predictions["inner_years"] = ", ".join(map(str, inner_years))
        predictions["selected_spec_id"] = selection.selected_spec_id
        prediction_frames.append(predictions)
        selections.append(
            {
                "outer_year": outer_year,
                "inner_years": list(inner_years),
                "selected_core_id": selection.selected_core_id,
                "selected_spec_id": selection.selected_spec_id,
                "extension_feature": spec.extension_feature or "",
                "entry_intercept": selection.entry_intercept,
                "benchmark_entry_intercept": (selection.benchmark_entry_intercept),
                "outer_episodes": len(predictions),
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
    required_stable_folds = min(2, len(selections_frame))
    spatial_form_stable = bool(
        selections_frame["selected_core_id"].value_counts().max()
        >= required_stable_folds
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
