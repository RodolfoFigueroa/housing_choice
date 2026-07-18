from __future__ import annotations

import math
from typing import TYPE_CHECKING, cast

import biogeme.database as db
import numpy as np
import pandas as pd
from biogeme import models
from biogeme.biogeme import BIOGEME
from biogeme.expressions import Beta, ExpressionOrNumeric, Variable
from biogeme.results_processing import get_pandas_estimated_parameters
from scipy.special import logsumexp

from housing_choice.modeling._utils import safe_identifier
from housing_choice.modeling.estimation import make_biogeme_parameters

if TYPE_CHECKING:
    from housing_choice.modeling.v1_analysis import TrainingMatrices
    from housing_choice.modeling.v2_analysis import (
        ModelV2Spec,
        PreparedModelV2Data,
    )
    from housing_choice.modeling.v2_config import ModelV2Config


def fit_biogeme_model_v2(
    spec: ModelV2Spec,
    data: PreparedModelV2Data,
    matrices: TrainingMatrices,
    config: ModelV2Config,
    ridge_penalty: float,
) -> dict[str, object]:
    choice_frame = _build_static_choice_frame(spec, data, matrices)
    database = db.Database(f"db_{safe_identifier(spec.spec_id)}", choice_frame)
    choice = Variable("neighborhood_idx")
    beta_name_by_feature = {
        feature: f"b_{safe_identifier(feature)}" for feature in spec.all_features
    }
    betas = {
        feature: Beta(
            beta_name_by_feature[feature],
            0,
            0 if feature in spec.interpretable_features else None,
            None,
            0,
        )
        for feature in spec.all_features
    }
    utilities: dict[int, ExpressionOrNumeric] = {}
    availability: dict[int, ExpressionOrNumeric] = {}
    for alternative_idx in range(len(data.neighborhood_features)):
        utilities[alternative_idx] = sum(
            betas[feature] * Variable(f"{feature}_{alternative_idx}")
            for feature in spec.all_features
        )
        availability[alternative_idx] = Variable(f"available_{alternative_idx}")
    log_probability = models.loglogit(utilities, availability, choice)
    ridge_expression = 0.5 * ridge_penalty * sum(beta * beta for beta in betas.values())
    penalized_log_probability = log_probability - ridge_expression
    biogeme_model = BIOGEME(
        database=database,  # ty: ignore[unknown-argument]
        formulas=penalized_log_probability,  # ty: ignore[unknown-argument]
        parameters=make_biogeme_parameters(use_jit=config.use_jit),  # ty: ignore[unknown-argument]
    )
    biogeme_model.model_name = f"{config.model_id}_{safe_identifier(spec.spec_id)}"  # ty: ignore[unresolved-attribute]
    results = biogeme_model.estimate(recycle=False, run_bootstrap=False)  # ty: ignore[unresolved-attribute]
    estimated_parameters = get_pandas_estimated_parameters(estimation_results=results)
    feature_by_beta_name = {value: key for key, value in beta_name_by_feature.items()}
    estimated_parameters = estimated_parameters.assign(
        spec_id=spec.spec_id,
        feature=lambda frame: frame["Name"].map(feature_by_beta_name),
    )
    coefficient_map = cast(
        "dict[str, float]",
        estimated_parameters.set_index("feature")["Value"].astype(float).to_dict(),
    )
    static_x = data.neighborhood_features.loc[
        :,
        list(spec.all_features),
    ].to_numpy(dtype=float)
    beta = np.array([coefficient_map[feature] for feature in spec.all_features])
    utility = np.where(matrices.availability, static_x @ beta, -np.inf)
    raw_log_likelihood = float(
        np.sum(
            utility[np.arange(len(matrices.choices)), matrices.choices]
            - logsumexp(utility, axis=1),
        ),
    )
    penalized_objective = -raw_log_likelihood / len(
        matrices.choices
    ) + 0.5 * ridge_penalty * float(beta @ beta)
    raw_results = getattr(results, "raw_estimation_results", None)
    optimization_messages = getattr(raw_results, "optimization_messages", {}) or {}
    null_log_likelihood = -float(np.log(matrices.availability.sum(axis=1)).sum())
    return {
        "spec_id": spec.spec_id,
        "ridge_penalty": ridge_penalty,
        "choice_frame": choice_frame,
        "biogeme_model": biogeme_model,
        "results": results,
        "estimated_parameters": estimated_parameters,
        "beta_name_by_feature": beta_name_by_feature,
        "optimization_messages": optimization_messages,
        "raw_log_likelihood": raw_log_likelihood,
        "penalized_objective": penalized_objective,
        "summary_row": {
            "spec_id": spec.spec_id,
            "parameters": results.number_of_parameters,
            "sample_size": results.sample_size,
            "raw_log_likelihood": raw_log_likelihood,
            "penalized_log_likelihood": float(results.final_log_likelihood),
            "null_log_likelihood": null_log_likelihood,
            "mcfadden_r_squared": (
                1 - raw_log_likelihood / null_log_likelihood
                if null_log_likelihood
                else math.nan
            ),
            "penalized_objective": penalized_objective,
            "algorithm_has_converged": bool(
                getattr(results, "algorithm_has_converged", False),
            ),
        },
    }


def _build_static_choice_frame(
    spec: ModelV2Spec,
    data: PreparedModelV2Data,
    matrices: TrainingMatrices,
) -> pd.DataFrame:
    n_observations = len(matrices.choices)
    feature_data: dict[str, np.ndarray] = {}
    for alternative_idx, (_, row) in enumerate(
        data.neighborhood_features.iterrows(),
    ):
        for feature in spec.all_features:
            feature_data[f"{feature}_{alternative_idx}"] = np.full(
                n_observations,
                float(row[feature]),
            )
    availability_data = {
        f"available_{alternative_idx}": matrices.availability[
            :,
            alternative_idx,
        ].astype(int)
        for alternative_idx in range(len(data.neighborhood_features))
    }
    return pd.concat(
        [
            matrices.transactions.loc[
                :, ["neighborhood_idx", "purchase_year"]
            ].reset_index(drop=True),
            pd.DataFrame(feature_data),
            pd.DataFrame(availability_data),
        ],
        axis=1,
    )
