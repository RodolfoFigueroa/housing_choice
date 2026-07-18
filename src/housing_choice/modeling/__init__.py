from __future__ import annotations

from housing_choice.modeling._utils import safe_identifier
from housing_choice.modeling.availability import (
    ActiveChoiceSet,
    add_centroid_spatial_controls,
    build_active_choice_set,
    build_availability_choice_dataframe,
    build_trailing_choice_set,
    prepare_baseline_transactions,
    summarize_availability_by_transaction,
    validate_availability_choice_dataframe,
)
from housing_choice.modeling.choice_data import (
    align_choice_data,
    build_choice_dataframe,
    prepare_transactions,
    validate_choice_dataframe,
)
from housing_choice.modeling.diagnostics import (
    build_feature_diagnostics_frame,
    compute_feature_diagnostics,
)
from housing_choice.modeling.estimation import (
    fit_biogeme_availability_model,
    fit_biogeme_model,
    fit_fast_availability_mnl_screen,
    fit_fast_mnl_screen,
    predict_availability_choice_shares,
    predict_choice_shares,
    run_derivative_check,
)
from housing_choice.modeling.features import (
    build_feature_catalog,
    compute_scale_audit,
    nice_scale_denominator,
    prepare_neighborhood_features,
)
from housing_choice.modeling.job_groups import (
    JobGroupSpec,
    add_job_group_features,
    build_job_group_specs,
)
from housing_choice.modeling.scenarios import (
    DEFAULT_BASELINE_STATIC_COLS,
    DEFAULT_SUPPLY_FEATURE,
    StructuralBaselineInputs,
    build_structural_baseline_inputs,
)
from housing_choice.modeling.spatial_features import (
    add_centroid_grid_features,
    add_centroid_quadratic_features,
)
from housing_choice.modeling.specs import (
    build_combination_model_specs,
    build_single_candidate_model_specs,
)
from housing_choice.modeling.v1_config import ModelV1Config, load_model_v1_config
from housing_choice.modeling.v1_pipeline import ModelV1Run, run_model_v1
from housing_choice.modeling.v1_scoring import (
    CandidateScoreResult,
    ModelV1Artifact,
    ModelV1ScoringError,
    load_model_v1,
    score_candidate_developments,
)
from housing_choice.modeling.v2_config import ModelV2Config, load_model_v2_config
from housing_choice.modeling.v2_pipeline import ModelV2Run, run_model_v2
from housing_choice.modeling.v2_scoring import (
    CandidateScoreResultV2,
    ModelV2Artifact,
    ModelV2ScoringError,
    load_model_v2,
    score_candidate_developments_v2,
)

__all__ = [
    "DEFAULT_BASELINE_STATIC_COLS",
    "DEFAULT_SUPPLY_FEATURE",
    "ActiveChoiceSet",
    "CandidateScoreResult",
    "CandidateScoreResultV2",
    "JobGroupSpec",
    "ModelV1Artifact",
    "ModelV1Config",
    "ModelV1Run",
    "ModelV1ScoringError",
    "ModelV2Artifact",
    "ModelV2Config",
    "ModelV2Run",
    "ModelV2ScoringError",
    "StructuralBaselineInputs",
    "add_centroid_grid_features",
    "add_centroid_quadratic_features",
    "add_centroid_spatial_controls",
    "add_job_group_features",
    "align_choice_data",
    "build_active_choice_set",
    "build_availability_choice_dataframe",
    "build_choice_dataframe",
    "build_combination_model_specs",
    "build_feature_catalog",
    "build_feature_diagnostics_frame",
    "build_job_group_specs",
    "build_single_candidate_model_specs",
    "build_structural_baseline_inputs",
    "build_trailing_choice_set",
    "compute_feature_diagnostics",
    "compute_scale_audit",
    "fit_biogeme_availability_model",
    "fit_biogeme_model",
    "fit_fast_availability_mnl_screen",
    "fit_fast_mnl_screen",
    "load_model_v1",
    "load_model_v1_config",
    "load_model_v2",
    "load_model_v2_config",
    "nice_scale_denominator",
    "predict_availability_choice_shares",
    "predict_choice_shares",
    "prepare_baseline_transactions",
    "prepare_neighborhood_features",
    "prepare_transactions",
    "run_derivative_check",
    "run_model_v1",
    "run_model_v2",
    "safe_identifier",
    "score_candidate_developments",
    "score_candidate_developments_v2",
    "summarize_availability_by_transaction",
    "validate_availability_choice_dataframe",
    "validate_choice_dataframe",
]
