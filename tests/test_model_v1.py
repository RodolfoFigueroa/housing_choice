from __future__ import annotations

import json
from dataclasses import replace
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd
import pytest

if TYPE_CHECKING:
    from pathlib import Path

from housing_choice.modeling import (
    ModelV1ScoringError,
    build_trailing_choice_set,
    load_model_v1,
    load_model_v1_config,
    score_candidate_developments,
)
from housing_choice.modeling.v1_analysis import (
    EntryPredictionRecord,
    calibrate_entry_intercept,
    entry_episode_metrics,
    select_one_standard_error,
)


def test_trailing_choice_set_excludes_same_day_and_future_sales() -> None:
    transactions = pd.DataFrame(
        {
            "transaction_id": [0, 1, 2, 3],
            "neighborhood_idx": [0, 1, 0, 1],
            "purchase_date": pd.to_datetime(
                ["2020-01-01", "2020-01-01", "2020-01-02", "2020-01-02"],
            ),
            "purchase_year": [2020, 2020, 2020, 2020],
        },
    )

    choice_set = build_trailing_choice_set(transactions, 2, window_days=10)

    assert choice_set.transactions["transaction_id"].tolist() == [2, 3]
    assert choice_set.active_sales.tolist() == [[1.0, 1.0], [1.0, 1.0]]
    assert choice_set.availability.all()
    assert choice_set.summary.loc[0, "window_direction"] == "trailing"
    assert not choice_set.summary.loc[0, "same_day_sales_included"]


def test_one_standard_error_prefers_simpler_eligible_model() -> None:
    comparison = pd.DataFrame(
        {
            "spec_id": ["complex", "simple", "benchmark"],
            "mean_loss": [1.00, 1.04, 1.30],
            "loss_se": [0.05, 0.03, 0.02],
            "complexity": [6, 4, 0],
        },
    )

    assert select_one_standard_error(comparison) == "simple"


def test_entry_intercept_calibration_uses_binary_episode_outcomes() -> None:
    config = load_model_v1_config()
    record = EntryPredictionRecord(
        spec_id="simple",
        validation_year=2021,
        neighborhood_idx=0,
        neighborhood="A",
        entry_date=pd.Timestamp("2021-01-01"),
        followup_end_date=pd.Timestamp("2022-01-01"),
        log_odds=np.zeros(2),
        chosen_candidate=np.array([True, False]),
    )

    intercept = calibrate_entry_intercept((record,), config)
    metrics = entry_episode_metrics((record,), intercept)

    assert abs(intercept) < 1e-5
    assert metrics.loc[0, "market_transactions"] == 2
    assert metrics.loc[0, "candidate_transactions"] == 1
    loss = metrics["binary_loss"].astype(float).iloc[0]
    assert np.isclose(loss, np.log(2))


def test_config_contract_loads_and_validates() -> None:
    config = load_model_v1_config()

    assert config.window_days == 365
    assert config.outer_years == (2023, 2024)
    assert config.entry_followup_days == 365
    assert config.derivative_gradient_absolute_tolerance == 1e-3
    assert config.linear_core[-2:] == ("centroid_east_km", "centroid_north_km")
    assert replace(config, bootstrap_resamples=10).bootstrap_resamples == 10


def test_raw_candidate_scoring_uses_frozen_transform(tmp_path: Path) -> None:
    artifact_path = tmp_path / "model.json"
    artifact_path.write_text(json.dumps(_usable_artifact()), encoding="utf-8")
    artifact = load_model_v1(artifact_path)
    candidates = pd.DataFrame(
        {
            "candidate_id": ["candidate-a"],
            "longitude": [0.0],
            "latitude": [0.0],
            "accessibility_services": [10.0],
        },
    )

    result = score_candidate_developments(candidates, artifact)

    np.testing.assert_allclose(
        result.scores["relative_utility"].to_numpy(dtype=float),
        [1.0],
    )
    np.testing.assert_allclose(
        result.scores["relative_odds"].to_numpy(dtype=float),
        [np.e],
    )
    np.testing.assert_allclose(
        result.scores["reference_percentile"].to_numpy(dtype=float),
        [0.75],
    )
    expected_log_odds = 0.5 + 2.0 - np.logaddexp(0.0, 2.0)
    np.testing.assert_allclose(
        result.scores["standardized_entry_log_odds"].to_numpy(dtype=float),
        [expected_log_odds],
    )
    np.testing.assert_allclose(
        result.scores["standardized_entry_probability"].to_numpy(dtype=float),
        [1 / (1 + np.exp(-expected_log_odds))],
    )
    assert bool(result.scores.loc[0, "decision_eligible"])
    assert np.isclose(result.contributions["utility_contribution"].sum(), 1.0)
    assert len(result.comparables) == 2


def test_failed_artifact_refuses_normal_scoring(tmp_path: Path) -> None:
    payload = _usable_artifact()
    payload["status"] = "failed"
    artifact_path = tmp_path / "model.json"
    artifact_path.write_text(json.dumps(payload), encoding="utf-8")

    with pytest.raises(ModelV1ScoringError, match="not approved"):
        score_candidate_developments(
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


def _usable_artifact() -> dict[str, object]:
    return {
        "schema_version": 1,
        "model_id": "test-model",
        "status": "usable",
        "portable_features": ["accessibility_services_scaled"],
        "entry_intercept": 0.5,
        "entry_followup_days": 365,
        "coefficients": {"accessibility_services_scaled": 2.0},
        "robust_covariance": {
            "feature_order": ["accessibility_services_scaled"],
            "matrix": [[0.04]],
        },
        "confidence_level": 0.9,
        "training_crs": "EPSG:4326",
        "centroid_origin": {"x": 0.0, "y": 0.0},
        "feature_catalog": [
            {
                "source_column": "accessibility_services",
                "model_column": "accessibility_services_scaled",
                "role": "control",
                "eligible": True,
                "scale_denominator": 10.0,
            },
        ],
        "job_groups": [],
        "reference_profile": {"accessibility_services_scaled": 0.5},
        "feature_support": {
            "accessibility_services_scaled": {
                "min": 0.0,
                "max": 1.0,
                "mean": 0.5,
                "std": 0.5,
            },
        },
        "reference_neighborhoods": [
            {"neighborhood": "low", "accessibility_services_scaled": 0.0},
            {"neighborhood": "high", "accessibility_services_scaled": 1.0},
        ],
        "spatial_support_wkt": "POLYGON ((-1 -1, 1 -1, 1 1, -1 1, -1 -1))",
    }
