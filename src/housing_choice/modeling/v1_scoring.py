from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import geopandas as gpd
import numpy as np
import pandas as pd
import shapely
from scipy.special import expit, logsumexp
from scipy.stats import norm

if TYPE_CHECKING:
    from collections.abc import Mapping


class ModelV1ScoringError(ValueError):
    """Raised when an artifact or candidate frame cannot be scored safely."""


@dataclass(frozen=True)
class ModelV1Artifact:
    path: Path
    payload: Mapping[str, Any]

    @property
    def status(self) -> str:
        return str(self.payload["status"])

    @property
    def portable_features(self) -> tuple[str, ...]:
        return tuple(str(value) for value in self.payload["portable_features"])


@dataclass(frozen=True)
class CandidateScoreResult:
    scores: pd.DataFrame
    contributions: pd.DataFrame
    comparables: pd.DataFrame
    transformed_features: gpd.GeoDataFrame


def load_model_v1(path: str | Path) -> ModelV1Artifact:
    artifact_path = Path(path)
    with artifact_path.open(encoding="utf-8") as artifact_file:
        payload = json.load(artifact_file)
    if int(payload.get("schema_version", 0)) != 1:
        msg = "unsupported model_v1 artifact schema"
        raise ModelV1ScoringError(msg)
    required = {
        "status",
        "portable_features",
        "entry_intercept",
        "entry_followup_days",
        "coefficients",
        "robust_covariance",
        "training_crs",
        "centroid_origin",
        "feature_catalog",
        "job_groups",
        "reference_profile",
        "feature_support",
        "reference_neighborhoods",
        "spatial_support_wkt",
    }
    missing = sorted(required.difference(payload))
    if missing:
        msg = f"model_v1 artifact is missing fields: {missing}"
        raise ModelV1ScoringError(msg)
    return ModelV1Artifact(path=artifact_path, payload=payload)


def score_candidate_developments(
    candidates: gpd.GeoDataFrame | pd.DataFrame,
    artifact: ModelV1Artifact | str | Path,
) -> CandidateScoreResult:
    model = (
        load_model_v1(artifact)
        if not isinstance(artifact, ModelV1Artifact)
        else artifact
    )
    if model.status != "usable":
        msg = (
            "model_v1 is not approved for normal scoring; "
            f"artifact status is {model.status!r}"
        )
        raise ModelV1ScoringError(msg)
    if not model.portable_features:
        msg = "model_v1 artifact has no portable features"
        raise ModelV1ScoringError(msg)

    transformed = transform_candidate_features(candidates, model)
    payload = model.payload
    portable_features = model.portable_features
    beta = np.array(
        [float(payload["coefficients"][feature]) for feature in portable_features],
        dtype=float,
    )
    reference_profile = np.array(
        [float(payload["reference_profile"][feature]) for feature in portable_features],
        dtype=float,
    )
    feature_values = transformed.loc[:, list(portable_features)].to_numpy(dtype=float)
    centered_values = feature_values - reference_profile
    relative_utility = centered_values @ beta

    covariance_payload = payload["robust_covariance"]
    covariance_order = [str(value) for value in covariance_payload["feature_order"]]
    covariance = np.asarray(covariance_payload["matrix"], dtype=float)
    covariance_index = [
        covariance_order.index(feature) for feature in portable_features
    ]
    portable_covariance = covariance[np.ix_(covariance_index, covariance_index)]
    utility_variance = np.einsum(
        "ij,jk,ik->i",
        centered_values,
        portable_covariance,
        centered_values,
    )
    utility_se = np.sqrt(np.clip(utility_variance, 0, None))
    confidence_level = float(payload.get("confidence_level", 0.90))
    critical_value = float(norm.ppf(0.5 + confidence_level / 2))

    reference_rows = pd.DataFrame(payload["reference_neighborhoods"])
    reference_x = reference_rows.loc[:, list(portable_features)].to_numpy(dtype=float)
    reference_utility = reference_x @ beta
    candidate_utility = feature_values @ beta
    reference_logsum = float(logsumexp(reference_utility))
    entry_intercept = float(payload["entry_intercept"])
    standardized_entry_log_odds = entry_intercept + candidate_utility - reference_logsum
    standardized_entry_probability = expit(standardized_entry_log_odds)
    reference_weights = np.exp(reference_utility - reference_logsum)
    standardized_gradient = feature_values - reference_weights @ reference_x
    standardized_log_odds_variance = np.einsum(
        "ij,jk,ik->i",
        standardized_gradient,
        portable_covariance,
        standardized_gradient,
    )
    standardized_log_odds_se = np.sqrt(
        np.clip(standardized_log_odds_variance, 0, None),
    )
    standardized_ci_lower = expit(
        standardized_entry_log_odds - critical_value * standardized_log_odds_se,
    )
    standardized_ci_upper = expit(
        standardized_entry_log_odds + critical_value * standardized_log_odds_se,
    )
    percentiles = np.array(
        [
            (
                np.sum(reference_utility < value)
                + 0.5 * np.sum(reference_utility == value)
            )
            / len(reference_utility)
            for value in candidate_utility
        ],
        dtype=float,
    )

    range_flags, range_messages = _feature_range_checks(
        transformed,
        portable_features,
        payload["feature_support"],
    )
    spatial_flags = _spatial_support_checks(
        transformed,
        str(payload["spatial_support_wkt"]),
    )
    warnings = [
        "; ".join(
            [
                *range_messages[row_idx],
                *([] if spatial_flags[row_idx] else ["outside spatial convex hull"]),
            ],
        )
        for row_idx in range(len(transformed))
    ]
    scores = pd.DataFrame(
        {
            "candidate_id": transformed["candidate_id"].astype(str).to_numpy(),
            "relative_utility": relative_utility,
            "relative_odds": np.exp(np.clip(relative_utility, -700, 700)),
            "standardized_entry_log_odds": standardized_entry_log_odds,
            "standardized_entry_probability": standardized_entry_probability,
            "standardized_entry_probability_ci_lower": standardized_ci_lower,
            "standardized_entry_probability_ci_upper": standardized_ci_upper,
            "reference_percentile": percentiles,
            "utility_se": utility_se,
            "utility_ci_lower": relative_utility - critical_value * utility_se,
            "utility_ci_upper": relative_utility + critical_value * utility_se,
            "features_in_range": range_flags,
            "inside_spatial_support": spatial_flags,
            "decision_eligible": range_flags & spatial_flags,
            "warnings": warnings,
        },
    )

    contributions = pd.DataFrame(
        [
            {
                "candidate_id": str(transformed.iloc[row_idx]["candidate_id"]),
                "feature": feature,
                "candidate_value": feature_values[row_idx, feature_idx],
                "reference_value": reference_profile[feature_idx],
                "coefficient": beta[feature_idx],
                "utility_contribution": (
                    centered_values[row_idx, feature_idx] * beta[feature_idx]
                ),
            }
            for row_idx in range(len(transformed))
            for feature_idx, feature in enumerate(portable_features)
        ],
    )
    comparables = _nearest_comparables(
        transformed,
        portable_features,
        reference_rows,
    )
    return CandidateScoreResult(
        scores=scores,
        contributions=contributions,
        comparables=comparables,
        transformed_features=transformed,
    )


def transform_candidate_features(
    candidates: gpd.GeoDataFrame | pd.DataFrame,
    artifact: ModelV1Artifact,
) -> gpd.GeoDataFrame:
    prepared = _candidate_geodataframe(
        candidates, str(artifact.payload["training_crs"])
    )
    if "candidate_id" not in prepared:
        msg = "candidate inputs must include candidate_id"
        raise ModelV1ScoringError(msg)
    if (
        prepared["candidate_id"].isna().any()
        or prepared["candidate_id"].duplicated().any()
    ):
        msg = "candidate_id values must be present and unique"
        raise ModelV1ScoringError(msg)

    _apply_catalog_transforms(prepared, artifact)
    _apply_spatial_transforms(prepared, artifact)
    _apply_job_group_transforms(prepared, artifact)
    _validate_selected_features(prepared, artifact)
    return prepared


def _apply_catalog_transforms(
    prepared: gpd.GeoDataFrame,
    artifact: ModelV1Artifact,
) -> None:
    catalog = pd.DataFrame(artifact.payload["feature_catalog"])
    for spec in catalog.itertuples(index=False):
        if not bool(spec.eligible) or not isinstance(spec.model_column, str):
            continue
        model_column = str(spec.model_column)
        if model_column == "log_built_area_ha" or model_column in prepared:
            continue
        source_column = str(spec.source_column)
        if model_column == "access_is_restricted":
            _require_columns(prepared, ["access"])
            access = prepared["access"].astype(str).str.strip().str.upper()
            prepared[model_column] = access.map({"LIBRE": 0.0, "RESTRINGIDO": 1.0})
            if prepared[model_column].isna().any():
                unknown = sorted(access.loc[prepared[model_column].isna()].unique())
                msg = f"unknown candidate access categories: {unknown}"
                raise ModelV1ScoringError(msg)
            continue
        if source_column == "min(travel_time_crossing_west, travel_time_crossing_east)":
            _require_columns(
                prepared,
                ["travel_time_crossing_west", "travel_time_crossing_east"],
            )
            values = prepared[
                ["travel_time_crossing_west", "travel_time_crossing_east"]
            ].min(axis=1)
        else:
            if source_column.startswith("built_area_"):
                continue
            _require_columns(prepared, [source_column])
            values = pd.to_numeric(prepared[source_column], errors="coerce")
        denominator = _as_float(spec.scale_denominator)
        prepared[model_column] = values.astype(float) / denominator


def _apply_spatial_transforms(
    prepared: gpd.GeoDataFrame,
    artifact: ModelV1Artifact,
) -> None:
    geometry_types = prepared.geometry.geom_type
    centroid = (
        prepared.geometry
        if geometry_types.isin({"Point", "MultiPoint"}).all()
        else prepared.geometry.centroid
    )
    origin = artifact.payload["centroid_origin"]
    prepared["centroid_east_km"] = (centroid.x.to_numpy() - float(origin["x"])) / 1000
    prepared["centroid_north_km"] = (centroid.y.to_numpy() - float(origin["y"])) / 1000
    prepared["centroid_east_km_sq"] = prepared["centroid_east_km"] ** 2
    prepared["centroid_north_km_sq"] = prepared["centroid_north_km"] ** 2
    prepared["centroid_east_x_north_km2"] = (
        prepared["centroid_east_km"] * prepared["centroid_north_km"]
    )


def _apply_job_group_transforms(
    prepared: gpd.GeoDataFrame,
    artifact: ModelV1Artifact,
) -> None:
    for group in artifact.payload["job_groups"]:
        source_columns = [str(value) for value in group["source_columns"]]
        if not set(source_columns).issubset(prepared.columns):
            continue
        prepared[str(group["model_column"])] = (
            prepared.loc[
                :,
                source_columns,
            ]
            .astype(float)
            .mean(axis=1)
        )


def _validate_selected_features(
    prepared: gpd.GeoDataFrame,
    artifact: ModelV1Artifact,
) -> None:
    missing_features = sorted(
        set(artifact.portable_features).difference(prepared.columns)
    )
    if missing_features:
        msg = f"candidate inputs cannot produce selected features: {missing_features}"
        raise ModelV1ScoringError(msg)
    selected = prepared.loc[:, list(artifact.portable_features)].apply(
        pd.to_numeric,
        errors="coerce",
    )
    if selected.isna().any().any() or not np.isfinite(selected.to_numpy()).all():
        bad = [
            column
            for column in map(str, selected.columns)
            if selected[column].isna().any()
        ]
        msg = f"candidate selected features must be finite; invalid columns: {bad}"
        raise ModelV1ScoringError(msg)
    prepared.loc[:, list(artifact.portable_features)] = selected


def _candidate_geodataframe(
    candidates: gpd.GeoDataFrame | pd.DataFrame,
    training_crs: str,
) -> gpd.GeoDataFrame:
    if isinstance(candidates, gpd.GeoDataFrame):
        if candidates.crs is None:
            msg = "candidate GeoDataFrame must declare a CRS"
            raise ModelV1ScoringError(msg)
        return candidates.copy().to_crs(training_crs)
    _require_columns(candidates, ["longitude", "latitude"])
    longitude = pd.to_numeric(candidates["longitude"], errors="coerce")
    latitude = pd.to_numeric(candidates["latitude"], errors="coerce")
    if longitude.isna().any() or latitude.isna().any():
        msg = "candidate longitude and latitude must be finite numeric values"
        raise ModelV1ScoringError(msg)
    return gpd.GeoDataFrame(
        candidates.copy(),
        geometry=gpd.points_from_xy(longitude, latitude),
        crs="EPSG:4326",
    ).to_crs(training_crs)


def _feature_range_checks(
    transformed: pd.DataFrame,
    portable_features: tuple[str, ...],
    support: Mapping[str, Mapping[str, float]],
) -> tuple[np.ndarray, list[list[str]]]:
    flags = np.ones(len(transformed), dtype=bool)
    messages: list[list[str]] = [[] for _ in range(len(transformed))]
    for feature in portable_features:
        lower = float(support[feature]["min"])
        upper = float(support[feature]["max"])
        values = transformed[feature].to_numpy(dtype=float)
        in_range = (values >= lower) & (values <= upper)
        flags &= in_range
        for row_idx in np.flatnonzero(~in_range):
            messages[int(row_idx)].append(
                f"{feature} outside [{lower:.4g}, {upper:.4g}]",
            )
    return flags, messages


def _spatial_support_checks(
    transformed: gpd.GeoDataFrame,
    spatial_support_wkt: str,
) -> np.ndarray:
    support = shapely.from_wkt(spatial_support_wkt)
    return np.array(
        [bool(support.covers(geometry.centroid)) for geometry in transformed.geometry],
        dtype=bool,
    )


def _nearest_comparables(
    transformed: pd.DataFrame,
    portable_features: tuple[str, ...],
    reference_rows: pd.DataFrame,
) -> pd.DataFrame:
    reference_x = reference_rows.loc[:, list(portable_features)].to_numpy(dtype=float)
    scale = reference_x.std(axis=0, ddof=0)
    scale = np.where(scale > 0, scale, 1.0)
    candidate_x = transformed.loc[:, list(portable_features)].to_numpy(dtype=float)
    rows: list[dict[str, object]] = []
    for candidate_idx, candidate in enumerate(candidate_x):
        distance = np.sqrt((((reference_x - candidate) / scale) ** 2).mean(axis=1))
        nearest = np.argsort(distance)[:5]
        for rank, reference_idx in enumerate(nearest, start=1):
            rows.append(
                {
                    "candidate_id": str(
                        transformed.iloc[candidate_idx]["candidate_id"]
                    ),
                    "rank": rank,
                    "neighborhood": str(
                        reference_rows.iloc[reference_idx]["neighborhood"]
                    ),
                    "standardized_distance": float(distance[reference_idx]),
                },
            )
    return pd.DataFrame(rows)


def _require_columns(frame: pd.DataFrame, columns: list[str]) -> None:
    missing = sorted(set(columns).difference(frame.columns))
    if missing:
        msg = f"candidate inputs are missing columns: {missing}"
        raise ModelV1ScoringError(msg)


def _as_float(value: object) -> float:
    if isinstance(value, (int, float, np.integer, np.floating)):
        return float(value)
    msg = f"expected a numeric transform value, got {value!r}"
    raise ModelV1ScoringError(msg)
