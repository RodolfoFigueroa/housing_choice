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

if TYPE_CHECKING:
    from collections.abc import Mapping


class ModelV2ScoringError(ValueError):
    """Raised when model_v2 cannot safely transform or score a candidate."""


@dataclass(frozen=True)
class ModelV2Artifact:
    path: Path
    payload: Mapping[str, Any]

    @property
    def status(self) -> str:
        return str(self.payload["status"])

    @property
    def all_features(self) -> tuple[str, ...]:
        return tuple(str(value) for value in self.payload["all_features"])

    @property
    def interpretable_features(self) -> tuple[str, ...]:
        return tuple(str(value) for value in self.payload["interpretable_features"])

    @property
    def spatial_features(self) -> tuple[str, ...]:
        return tuple(str(value) for value in self.payload["spatial_features"])


@dataclass(frozen=True)
class CandidateScoreResultV2:
    scores: pd.DataFrame
    contributions: pd.DataFrame
    comparables: pd.DataFrame
    transformed_features: gpd.GeoDataFrame


def load_model_v2(path: str | Path) -> ModelV2Artifact:
    artifact_path = Path(path)
    with artifact_path.open(encoding="utf-8") as artifact_file:
        payload = json.load(artifact_file)
    if int(payload.get("schema_version", 0)) != 2:
        msg = "unsupported model_v2 artifact schema"
        raise ModelV2ScoringError(msg)
    required = {
        "status",
        "all_features",
        "interpretable_features",
        "spatial_features",
        "employment_features",
        "coefficients",
        "coefficient_bootstrap",
        "entry_intercept",
        "training_crs",
        "centroid_origin",
        "base_feature_catalog",
        "transforms",
        "reference_profile",
        "feature_support",
        "reference_neighborhoods",
        "spatial_support_wkt",
        "warnings",
    }
    missing = sorted(required.difference(payload))
    if missing:
        msg = f"model_v2 artifact is missing fields: {missing}"
        raise ModelV2ScoringError(msg)
    return ModelV2Artifact(path=artifact_path, payload=payload)


def score_candidate_developments_v2(  # noqa: PLR0915
    candidates: gpd.GeoDataFrame | pd.DataFrame,
    artifact: ModelV2Artifact | str | Path,
) -> CandidateScoreResultV2:
    model = (
        load_model_v2(artifact)
        if not isinstance(artifact, ModelV2Artifact)
        else artifact
    )
    if model.status != "usable":
        msg = (
            "model_v2 is not approved for normal scoring; "
            f"artifact status is {model.status!r}"
        )
        raise ModelV2ScoringError(msg)
    transformed = transform_candidate_features_v2(candidates, model)
    payload = model.payload
    all_features = model.all_features
    interpretable_features = model.interpretable_features
    spatial_features = model.spatial_features
    coefficients = np.array(
        [float(payload["coefficients"][feature]) for feature in all_features],
    )
    reference_profile = np.array(
        [float(payload["reference_profile"][feature]) for feature in all_features],
    )
    values = transformed.loc[:, list(all_features)].to_numpy(dtype=float)
    centered = values - reference_profile
    interpretable_index = [
        all_features.index(feature) for feature in interpretable_features
    ]
    spatial_index = [all_features.index(feature) for feature in spatial_features]
    interpretable_utility = (
        centered[:, interpretable_index] @ coefficients[interpretable_index]
    )
    spatial_utility = centered[:, spatial_index] @ coefficients[spatial_index]
    total_utility = interpretable_utility + spatial_utility

    bootstrap_payload = payload["coefficient_bootstrap"]
    covariance_order = [str(value) for value in bootstrap_payload["feature_order"]]
    covariance = np.asarray(bootstrap_payload["covariance"], dtype=float)
    covariance_indices = [covariance_order.index(feature) for feature in all_features]
    ordered_covariance = covariance[np.ix_(covariance_indices, covariance_indices)]
    utility_variance = np.einsum(
        "ij,jk,ik->i",
        centered,
        ordered_covariance,
        centered,
    )
    utility_se = np.sqrt(np.clip(utility_variance, 0, None))
    bootstrap_draws = np.asarray(bootstrap_payload["coefficient_draws"], dtype=float)
    draw_order = [str(value) for value in bootstrap_payload["feature_order"]]
    draw_indices = [draw_order.index(feature) for feature in all_features]
    utility_draws = centered @ bootstrap_draws[:, draw_indices].T
    confidence_level = float(payload.get("confidence_level", 0.9))
    alpha = 1 - confidence_level
    utility_ci_lower = np.quantile(utility_draws, alpha / 2, axis=1)
    utility_ci_upper = np.quantile(utility_draws, 1 - alpha / 2, axis=1)

    reference_rows = pd.DataFrame(payload["reference_neighborhoods"])
    reference_x = reference_rows.loc[:, list(all_features)].to_numpy(dtype=float)
    reference_utility = reference_x @ coefficients
    candidate_utility = values @ coefficients
    reference_logsum = float(logsumexp(reference_utility))
    entry_log_odds = (
        float(payload["entry_intercept"]) + candidate_utility - reference_logsum
    )
    entry_probability = expit(entry_log_odds)
    percentiles = np.array(
        [
            (
                np.sum(reference_utility < value)
                + 0.5 * np.sum(reference_utility == value)
            )
            / len(reference_utility)
            for value in candidate_utility
        ],
    )

    features_in_range, range_messages = _feature_range_checks(
        transformed,
        interpretable_features,
        payload["feature_support"],
    )
    inside_spatial_support = _spatial_support_checks(
        transformed,
        str(payload["spatial_support_wkt"]),
    )
    model_warnings = [str(value) for value in payload.get("warnings", [])]
    warning_text: list[str] = []
    for row_idx in range(len(transformed)):
        messages = list(range_messages[row_idx])
        if not inside_spatial_support[row_idx]:
            messages.append("outside observed spatial convex hull")
        messages.extend(model_warnings)
        warning_text.append("; ".join(messages))
    scores = pd.DataFrame(
        {
            "candidate_id": transformed["candidate_id"].astype(str).to_numpy(),
            "interpretable_relative_utility": interpretable_utility,
            "spatial_relative_utility": spatial_utility,
            "total_relative_utility": total_utility,
            "total_relative_odds": np.exp(np.clip(total_utility, -700, 700)),
            "utility_se": utility_se,
            "utility_ci_lower": utility_ci_lower,
            "utility_ci_upper": utility_ci_upper,
            "standardized_entry_log_odds": entry_log_odds,
            "standardized_entry_probability": entry_probability,
            "reference_percentile": percentiles,
            "features_in_range": features_in_range,
            "inside_spatial_support": inside_spatial_support,
            "decision_eligible": features_in_range & inside_spatial_support,
            "warnings": warning_text,
        },
    )
    transform_by_feature = {
        str(row["model_column"]): row for row in payload["transforms"]
    }
    boundary_flags = {
        str(feature): bool(value)
        for feature, value in payload.get("boundary_flags", {}).items()
    }
    contributions = pd.DataFrame(
        [
            {
                "candidate_id": str(transformed.iloc[row_idx]["candidate_id"]),
                "feature": feature,
                "family": str(transform_by_feature[feature]["family"]),
                "component": str(transform_by_feature[feature]["component"]),
                "source_column": str(
                    transform_by_feature[feature]["prepared_source_column"]
                ),
                "source_value": float(
                    transformed.iloc[row_idx][
                        str(transform_by_feature[feature]["prepared_source_column"])
                    ]
                ),
                "transformed_value": values[row_idx, feature_idx],
                "reference_value": reference_profile[feature_idx],
                "coefficient": coefficients[feature_idx],
                "utility_contribution": (
                    centered[row_idx, feature_idx] * coefficients[feature_idx]
                ),
                "at_boundary": boundary_flags.get(feature, False),
            }
            for row_idx in range(len(transformed))
            for feature_idx, feature in enumerate(all_features)
        ],
    )
    comparables = _nearest_comparables(
        transformed,
        interpretable_features,
        reference_rows,
    )
    return CandidateScoreResultV2(
        scores=scores,
        contributions=contributions,
        comparables=comparables,
        transformed_features=transformed,
    )


def transform_candidate_features_v2(
    candidates: gpd.GeoDataFrame | pd.DataFrame,
    artifact: ModelV2Artifact,
) -> gpd.GeoDataFrame:
    prepared = _candidate_geodataframe(
        candidates,
        str(artifact.payload["training_crs"]),
    )
    if "candidate_id" not in prepared:
        msg = "candidate inputs must include candidate_id"
        raise ModelV2ScoringError(msg)
    if (
        prepared["candidate_id"].isna().any()
        or prepared["candidate_id"].duplicated().any()
    ):
        msg = "candidate_id values must be present and unique"
        raise ModelV2ScoringError(msg)
    _apply_base_catalog_transforms(prepared, artifact)
    _apply_spatial_sources(prepared, artifact)
    for transform in artifact.payload["transforms"]:
        model_column = str(transform["model_column"])
        source_column = str(transform["prepared_source_column"])
        _require_columns(prepared, [source_column])
        source = pd.to_numeric(prepared[source_column], errors="coerce")
        directed = source * float(transform["direction_multiplier"])
        prepared[model_column] = (
            (directed - float(transform["mean"]))
            / float(transform["standard_deviation"])
            if bool(transform["standardize"])
            else directed
        )
    selected = prepared.loc[:, list(artifact.all_features)].apply(
        pd.to_numeric,
        errors="coerce",
    )
    if selected.isna().any().any() or not np.isfinite(selected.to_numpy()).all():
        bad = [
            str(column)
            for column in selected.columns
            if selected[column].isna().any()
            or not np.isfinite(selected[column].to_numpy(dtype=float)).all()
        ]
        msg = f"candidate selected features must be finite; invalid columns: {bad}"
        raise ModelV2ScoringError(msg)
    prepared.loc[:, list(artifact.all_features)] = selected
    return prepared


def _apply_base_catalog_transforms(
    prepared: gpd.GeoDataFrame,
    artifact: ModelV2Artifact,
) -> None:
    catalog = pd.DataFrame(artifact.payload["base_feature_catalog"])
    required_prepared_sources = {
        str(transform["prepared_source_column"])
        for transform in artifact.payload["transforms"]
        if str(transform["component"]) != "spatial"
    }
    for spec in catalog.itertuples(index=False):
        if not isinstance(spec.model_column, str):
            continue
        model_column = str(spec.model_column)
        if model_column not in required_prepared_sources or model_column in prepared:
            continue
        source_column = str(spec.source_column)
        if model_column == "access_is_restricted":
            _require_columns(prepared, ["access"])
            access = prepared["access"].astype(str).str.strip().str.upper()
            prepared[model_column] = access.map({"LIBRE": 0.0, "RESTRINGIDO": 1.0})
            if prepared[model_column].isna().any():
                unknown = sorted(access.loc[prepared[model_column].isna()].unique())
                msg = f"unknown candidate access categories: {unknown}"
                raise ModelV2ScoringError(msg)
            continue
        if source_column == "min(travel_time_crossing_west, travel_time_crossing_east)":
            crossing_columns = [
                "travel_time_crossing_west",
                "travel_time_crossing_east",
            ]
            _require_columns(prepared, crossing_columns)
            values = prepared.loc[:, crossing_columns].min(axis=1)
        else:
            _require_columns(prepared, [source_column])
            values = pd.to_numeric(prepared[source_column], errors="coerce")
        denominator = _as_float(spec.scale_denominator)
        prepared[model_column] = values.astype(float) / denominator


def _apply_spatial_sources(
    prepared: gpd.GeoDataFrame,
    artifact: ModelV2Artifact,
) -> None:
    geometry_types = prepared.geometry.geom_type
    centroids = (
        prepared.geometry
        if geometry_types.isin({"Point", "MultiPoint"}).all()
        else prepared.geometry.centroid
    )
    origin = artifact.payload["centroid_origin"]
    prepared["centroid_east_km"] = (centroids.x.to_numpy() - float(origin["x"])) / 1000
    prepared["centroid_north_km"] = (centroids.y.to_numpy() - float(origin["y"])) / 1000
    prepared["centroid_east_km_sq"] = prepared["centroid_east_km"] ** 2
    prepared["centroid_north_km_sq"] = prepared["centroid_north_km"] ** 2
    prepared["centroid_east_x_north_km2"] = (
        prepared["centroid_east_km"] * prepared["centroid_north_km"]
    )


def _candidate_geodataframe(
    candidates: gpd.GeoDataFrame | pd.DataFrame,
    training_crs: str,
) -> gpd.GeoDataFrame:
    if isinstance(candidates, gpd.GeoDataFrame):
        if candidates.crs is None:
            msg = "candidate GeoDataFrame must declare a CRS"
            raise ModelV2ScoringError(msg)
        return candidates.copy().to_crs(training_crs)
    _require_columns(candidates, ["longitude", "latitude"])
    longitude = pd.to_numeric(candidates["longitude"], errors="coerce")
    latitude = pd.to_numeric(candidates["latitude"], errors="coerce")
    if longitude.isna().any() or latitude.isna().any():
        msg = "candidate longitude and latitude must be finite numeric values"
        raise ModelV2ScoringError(msg)
    return gpd.GeoDataFrame(
        candidates.copy(),
        geometry=gpd.points_from_xy(longitude, latitude),
        crs="EPSG:4326",
    ).to_crs(training_crs)


def _feature_range_checks(
    transformed: pd.DataFrame,
    features: tuple[str, ...],
    support: Mapping[str, Mapping[str, float]],
) -> tuple[np.ndarray, list[list[str]]]:
    flags = np.ones(len(transformed), dtype=bool)
    messages: list[list[str]] = [[] for _ in range(len(transformed))]
    for feature in features:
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
    interpretable_features: tuple[str, ...],
    reference_rows: pd.DataFrame,
) -> pd.DataFrame:
    reference_x = reference_rows.loc[
        :,
        list(interpretable_features),
    ].to_numpy(dtype=float)
    candidate_x = transformed.loc[
        :,
        list(interpretable_features),
    ].to_numpy(dtype=float)
    rows: list[dict[str, object]] = []
    for candidate_idx, candidate in enumerate(candidate_x):
        distance = np.sqrt(((reference_x - candidate) ** 2).mean(axis=1))
        for rank, reference_idx in enumerate(np.argsort(distance)[:5], start=1):
            rows.append(
                {
                    "candidate_id": str(
                        transformed.iloc[candidate_idx]["candidate_id"]
                    ),
                    "rank": rank,
                    "neighborhood": str(
                        reference_rows.iloc[reference_idx]["neighborhood"]
                    ),
                    "interpretable_standardized_distance": float(
                        distance[reference_idx]
                    ),
                },
            )
    return pd.DataFrame(rows)


def _require_columns(frame: pd.DataFrame, columns: list[str]) -> None:
    missing = sorted(set(columns).difference(frame.columns))
    if missing:
        msg = f"candidate inputs are missing columns: {missing}"
        raise ModelV2ScoringError(msg)


def _as_float(value: object) -> float:
    if isinstance(value, (int, float, np.integer, np.floating)):
        return float(value)
    msg = f"expected a numeric transform value, got {value!r}"
    raise ModelV2ScoringError(msg)
