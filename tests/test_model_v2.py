from __future__ import annotations

import json
from dataclasses import replace
from types import SimpleNamespace
from typing import TYPE_CHECKING, cast

import numpy as np
import pandas as pd
import pytest

if TYPE_CHECKING:
    from pathlib import Path

    from housing_choice.modeling.availability import ActiveChoiceSet

from housing_choice.modeling import (
    ModelV2ScoringError,
    load_model_v2,
    load_model_v2_config,
    score_candidate_developments_v2,
)
from housing_choice.modeling.v1_analysis import PreparedModelV1Data, TrainingMatrices
from housing_choice.modeling.v2_analysis import (
    ModelV2Spec,
    PreparedModelV2Data,
    build_model_v2_specs,
    fit_constrained_ridge_mnl,
    prepare_model_v2_data,
    ridge_mnl_objective,
    select_model_specification,
    select_ridge_penalty,
)


def test_v2_feature_contract_builds_exactly_19_employment_specs() -> None:
    config = load_model_v2_config()
    data = prepare_model_v2_data("data", config)
    specs = build_model_v2_specs(data, config)

    assert len(specs) == 19
    assert all(spec.employment_features for spec in specs.values())
    assert len(data.transforms) == 31
    transform = data.transform_catalog.set_index("model_column")
    assert transform.loc["desirability_city_center", "direction_multiplier"] == -1
    assert (
        transform.loc[
            "desirability_mfg_cluster_proximity",
            "direction_multiplier",
        ]
        == -1
    )
    assert not bool(transform.loc["access_is_restricted", "standardize"])


def test_ridge_objective_gradient_matches_finite_difference() -> None:
    x = np.array([[0.0, 1.0], [1.0, -0.5], [2.0, 0.5]])
    choices = np.array([0, 1, 2, 1])
    availability = np.ones((4, 3), dtype=bool)
    beta = np.array([0.2, -0.4])
    _, gradient = ridge_mnl_objective(beta, x, choices, availability, 0.1)
    epsilon = 1e-6
    numerical = np.empty_like(beta)
    for index in range(len(beta)):
        step = np.zeros_like(beta)
        step[index] = epsilon
        upper, _ = ridge_mnl_objective(
            beta + step,
            x,
            choices,
            availability,
            0.1,
        )
        lower, _ = ridge_mnl_objective(
            beta - step,
            x,
            choices,
            availability,
            0.1,
        )
        numerical[index] = (upper - lower) / (2 * epsilon)

    np.testing.assert_allclose(gradient, numerical, atol=1e-7)


def test_constrained_fit_places_behaviorally_wrong_effect_at_zero() -> None:
    config = replace(load_model_v2_config(), coefficient_bootstrap_resamples=2)
    features = pd.DataFrame({"feature": [0.0, 1.0]})
    base = cast(
        "PreparedModelV1Data",
        SimpleNamespace(neighborhood_features=features),
    )
    data = PreparedModelV2Data(
        base=base,
        transforms=(),
        transform_catalog=pd.DataFrame(),
        feature_audit=pd.DataFrame(),
    )
    spec = ModelV2Spec(
        spec_id="test",
        interpretable_features=("feature",),
        spatial_features=(),
        job_representation="test",
        cluster_representation=None,
        employment_features=("feature",),
    )
    choices = np.array([0, 0, 0, 1])
    matrices = TrainingMatrices(
        transactions=pd.DataFrame(index=range(len(choices))),
        availability=np.ones((len(choices), 2), dtype=bool),
        log_active_sales=np.zeros((len(choices), 2)),
        log_built_area=np.zeros((len(choices), 2)),
        choices=choices,
        choice_set=cast("ActiveChoiceSet", None),
    )

    constrained = fit_constrained_ridge_mnl(spec, data, matrices, config, 0.0)
    unconstrained = fit_constrained_ridge_mnl(
        spec,
        data,
        matrices,
        config,
        0.0,
        constrained=False,
    )

    assert constrained.coefficients[0] == pytest.approx(0.0, abs=1e-8)
    assert unconstrained.coefficients[0] < 0


def test_selection_ties_prefer_stability_then_simplicity() -> None:
    ridge_rows = pd.DataFrame(
        {
            "ridge_penalty": [0.0, 0.1, 1.0],
            "mean_loss": [0.1000, 0.1005, 0.1008],
        },
    )
    selected_ridge = select_ridge_penalty(ridge_rows, 0.001)
    assert selected_ridge["ridge_penalty"] == 1.0

    model_rows = pd.DataFrame(
        {
            "spec_id": ["complex", "simple-b", "simple-a"],
            "mean_loss": [0.1000, 0.1008, 0.1008],
            "interpretable_parameters": [8, 5, 5],
        },
    )
    selected_model = select_model_specification(model_rows, 0.001)
    assert selected_model["spec_id"] == "simple-a"


def test_v2_scorer_decomposes_utility_and_applies_frozen_transform(
    tmp_path: Path,
) -> None:
    artifact_path = tmp_path / "model.json"
    artifact_path.write_text(json.dumps(_usable_v2_artifact()), encoding="utf-8")
    artifact = load_model_v2(artifact_path)
    candidates = pd.DataFrame(
        {
            "candidate_id": ["candidate-a"],
            "longitude": [0.0],
            "latitude": [0.0],
            "accessibility_services": [10.0],
        },
    )

    result = score_candidate_developments_v2(candidates, artifact)

    score = result.scores.iloc[0]
    assert score["interpretable_relative_utility"] == pytest.approx(2.0)
    assert score["spatial_relative_utility"] == pytest.approx(0.0)
    assert score["total_relative_utility"] == pytest.approx(2.0)
    assert result.contributions["utility_contribution"].sum() == pytest.approx(2.0)
    assert len(result.comparables) == 2
    assert bool(score["decision_eligible"])


def test_diagnostic_only_v2_artifact_refuses_scoring(tmp_path: Path) -> None:
    payload = _usable_v2_artifact()
    payload["status"] = "diagnostic_only"
    artifact_path = tmp_path / "model.json"
    artifact_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ModelV2ScoringError, match="not approved"):
        score_candidate_developments_v2(
            pd.DataFrame(
                {
                    "candidate_id": ["candidate-a"],
                    "longitude": [0.0],
                    "latitude": [0.0],
                    "accessibility_services": [10.0],
                },
            ),
            artifact_path,
        )


def _usable_v2_artifact() -> dict[str, object]:
    features = ["desirability_services", "spatial_centroid_east"]
    return {
        "schema_version": 2,
        "model_id": "test-v2",
        "status": "usable",
        "all_features": features,
        "interpretable_features": ["desirability_services"],
        "spatial_features": ["spatial_centroid_east"],
        "employment_features": ["desirability_services"],
        "coefficients": {
            "desirability_services": 2.0,
            "spatial_centroid_east": 1.0,
        },
        "coefficient_bootstrap": {
            "feature_order": features,
            "covariance": [[0.01, 0.0], [0.0, 0.01]],
            "coefficient_draws": [[2.0, 1.0], [2.1, 0.9]],
        },
        "entry_intercept": 0.0,
        "confidence_level": 0.9,
        "training_crs": "EPSG:4326",
        "centroid_origin": {"x": 0.0, "y": 0.0},
        "base_feature_catalog": [
            {
                "source_column": "accessibility_services",
                "model_column": "accessibility_services_scaled",
                "scale_denominator": 10.0,
            },
        ],
        "transforms": [
            {
                "model_column": "desirability_services",
                "prepared_source_column": "accessibility_services_scaled",
                "family": "services",
                "component": "interpretable",
                "direction_multiplier": 1.0,
                "mean": 0.0,
                "standard_deviation": 1.0,
                "standardize": True,
            },
            {
                "model_column": "spatial_centroid_east",
                "prepared_source_column": "centroid_east_km",
                "family": "spatial_adjustment",
                "component": "spatial",
                "direction_multiplier": 1.0,
                "mean": 0.0,
                "standard_deviation": 1.0,
                "standardize": True,
            },
        ],
        "reference_profile": dict.fromkeys(features, 0.0),
        "feature_support": {
            "desirability_services": {"min": 0.0, "max": 2.0},
            "spatial_centroid_east": {"min": -1.0, "max": 1.0},
        },
        "reference_neighborhoods": [
            {
                "neighborhood": "low",
                "desirability_services": 0.0,
                "spatial_centroid_east": 0.0,
            },
            {
                "neighborhood": "high",
                "desirability_services": 1.0,
                "spatial_centroid_east": 0.0,
            },
        ],
        "spatial_support_wkt": "POLYGON ((-1 -1, 1 -1, 1 1, -1 1, -1 -1))",
        "boundary_flags": dict.fromkeys(features, False),
        "warnings": [],
    }
