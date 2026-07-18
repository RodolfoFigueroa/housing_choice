from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Mapping


@dataclass(frozen=True)
class ModelV2Config:
    model_id: str
    modeling_year_min: int
    modeling_year_max: int
    training_crs: str
    missing_value_sentinel: int
    seed: int
    window_days: int
    sensitivity_window_days: tuple[int, ...]
    min_available_alternatives: int
    tuning_years: tuple[int, ...]
    selection_years: tuple[int, ...]
    entry_followup_days: int
    entry_intercept_lower_bound: float
    entry_intercept_upper_bound: float
    minimum_selection_episodes: int
    loss_tie_tolerance: float
    confidence_level: float
    episode_bootstrap_resamples: int
    coefficient_bootstrap_resamples: int
    interpretable_core: tuple[str, ...]
    spatial_controls: tuple[str, ...]
    job_representations: Mapping[str, tuple[str, ...]]
    cluster_representations: Mapping[str, tuple[str, ...]]
    ridge_grid: tuple[float, ...]
    fast_max_iterations: int
    fast_function_tolerance: float
    fast_gradient_tolerance: float
    coefficient_boundary_tolerance: float
    coefficient_absolute_tolerance: float
    log_likelihood_absolute_tolerance: float
    derivative_gradient_absolute_tolerance: float
    derivative_hessian_absolute_tolerance: float
    minimum_rank_correlation: float
    use_jit: bool
    artifact_directory: Path
    documentation_directory: Path
    figure_directory: Path

    @property
    def rolling_years(self) -> tuple[int, ...]:
        """Years for which complete entry episodes are constructed."""
        return tuple(dict.fromkeys((*self.tuning_years, *self.selection_years)))


def load_model_v2_config(
    path: str | Path = "config/model_v2.toml",
    *,
    project_root: str | Path | None = None,
) -> ModelV2Config:
    root = Path(project_root) if project_root is not None else Path.cwd()
    config_path = Path(path)
    if not config_path.is_absolute():
        config_path = root / config_path
    with config_path.open("rb") as config_file:
        raw = tomllib.load(config_file)

    model = _table(raw, "model")
    choice_set = _table(raw, "choice_set")
    validation = _table(raw, "validation")
    features = _table(raw, "features")
    estimation = _table(raw, "estimation")
    outputs = _table(raw, "outputs")
    config = ModelV2Config(
        model_id=str(model["model_id"]),
        modeling_year_min=_as_int(model["modeling_year_min"]),
        modeling_year_max=_as_int(model["modeling_year_max"]),
        training_crs=str(model["training_crs"]),
        missing_value_sentinel=_as_int(model["missing_value_sentinel"]),
        seed=_as_int(model["seed"]),
        window_days=_as_int(choice_set["window_days"]),
        sensitivity_window_days=_int_tuple(choice_set["sensitivity_window_days"]),
        min_available_alternatives=_as_int(
            choice_set["min_available_alternatives"],
        ),
        tuning_years=_int_tuple(validation["tuning_years"]),
        selection_years=_int_tuple(validation["selection_years"]),
        entry_followup_days=_as_int(validation["entry_followup_days"]),
        entry_intercept_lower_bound=_as_float(
            validation["entry_intercept_lower_bound"],
        ),
        entry_intercept_upper_bound=_as_float(
            validation["entry_intercept_upper_bound"],
        ),
        minimum_selection_episodes=_as_int(
            validation["minimum_selection_episodes"],
        ),
        loss_tie_tolerance=_as_float(validation["loss_tie_tolerance"]),
        confidence_level=_as_float(validation["confidence_level"]),
        episode_bootstrap_resamples=_as_int(
            validation["episode_bootstrap_resamples"],
        ),
        coefficient_bootstrap_resamples=_as_int(
            validation["coefficient_bootstrap_resamples"],
        ),
        interpretable_core=_str_tuple(features["interpretable_core"]),
        spatial_controls=_str_tuple(features["spatial_controls"]),
        job_representations=_feature_blocks(features, "job_representations"),
        cluster_representations=_feature_blocks(
            features,
            "cluster_representations",
        ),
        ridge_grid=_float_tuple(estimation["ridge_grid"]),
        fast_max_iterations=_as_int(estimation["fast_max_iterations"]),
        fast_function_tolerance=_as_float(
            estimation["fast_function_tolerance"],
        ),
        fast_gradient_tolerance=_as_float(estimation["fast_gradient_tolerance"]),
        coefficient_boundary_tolerance=_as_float(
            estimation["coefficient_boundary_tolerance"],
        ),
        coefficient_absolute_tolerance=_as_float(
            estimation["coefficient_absolute_tolerance"],
        ),
        log_likelihood_absolute_tolerance=_as_float(
            estimation["log_likelihood_absolute_tolerance"],
        ),
        derivative_gradient_absolute_tolerance=_as_float(
            estimation["derivative_gradient_absolute_tolerance"],
        ),
        derivative_hessian_absolute_tolerance=_as_float(
            estimation["derivative_hessian_absolute_tolerance"],
        ),
        minimum_rank_correlation=_as_float(
            estimation["minimum_rank_correlation"],
        ),
        use_jit=_as_bool(estimation["use_jit"]),
        artifact_directory=_rooted_path(root, outputs["artifact_directory"]),
        documentation_directory=_rooted_path(
            root,
            outputs["documentation_directory"],
        ),
        figure_directory=_rooted_path(root, outputs["figure_directory"]),
    )
    _validate_model_v2_config(config)
    return config


def _validate_model_v2_config(config: ModelV2Config) -> None:
    _validate_model_years(config)
    _validate_choice_and_validation(config)
    _validate_estimation(config)
    _validate_feature_blocks(config)


def _validate_model_years(config: ModelV2Config) -> None:
    if config.modeling_year_min >= config.modeling_year_max:
        msg = "modeling_year_min must be earlier than modeling_year_max"
        raise ValueError(msg)


def _validate_choice_and_validation(config: ModelV2Config) -> None:
    if config.window_days <= 0 or any(
        value <= 0 for value in config.sensitivity_window_days
    ):
        msg = "choice-set windows must be positive"
        raise ValueError(msg)
    if config.min_available_alternatives < 2:
        msg = "min_available_alternatives must be at least two"
        raise ValueError(msg)
    if tuple(sorted(config.rolling_years)) != config.rolling_years:
        msg = "tuning and selection years must be ordered and non-overlapping"
        raise ValueError(msg)
    if max(config.tuning_years) >= min(config.selection_years):
        msg = "tuning years must precede selection years"
        raise ValueError(msg)
    if config.entry_intercept_lower_bound >= config.entry_intercept_upper_bound:
        msg = "entry-intercept bounds must be ordered"
        raise ValueError(msg)
    if config.minimum_selection_episodes < 2:
        msg = "minimum_selection_episodes must be at least two"
        raise ValueError(msg)
    if config.loss_tie_tolerance < 0:
        msg = "loss_tie_tolerance cannot be negative"
        raise ValueError(msg)
    if not 0 < config.confidence_level < 1:
        msg = "confidence_level must be between zero and one"
        raise ValueError(msg)
    if (
        min(
            config.episode_bootstrap_resamples,
            config.coefficient_bootstrap_resamples,
        )
        < 1
    ):
        msg = "bootstrap resample counts must be positive"
        raise ValueError(msg)


def _validate_estimation(config: ModelV2Config) -> None:
    if not config.ridge_grid or min(config.ridge_grid) < 0:
        msg = "ridge_grid must contain nonnegative values"
        raise ValueError(msg)


def _validate_feature_blocks(config: ModelV2Config) -> None:
    all_features = [
        *config.interpretable_core,
        *config.spatial_controls,
        *[
            feature
            for block in config.job_representations.values()
            for feature in block
        ],
        *[
            feature
            for block in config.cluster_representations.values()
            for feature in block
        ],
    ]
    if len(set(all_features)) != len(all_features):
        msg = "model_v2 feature names must be unique across blocks"
        raise ValueError(msg)
    if len(config.job_representations) != 4 or len(config.cluster_representations) != 3:
        msg = "model_v2 requires four job and three cluster representations"
        raise ValueError(msg)


def _table(raw: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = raw.get(key)
    if not isinstance(value, dict):
        msg = f"model_v2 config must contain a [{key}] table"
        raise TypeError(msg)
    return cast("Mapping[str, object]", value)


def _feature_blocks(
    features: Mapping[str, object],
    key: str,
) -> Mapping[str, tuple[str, ...]]:
    table = _table(features, key)
    return {str(name): _str_tuple(value) for name, value in table.items()}


def _str_tuple(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        msg = "model_v2 feature blocks must be TOML arrays"
        raise TypeError(msg)
    return tuple(str(item) for item in value)


def _int_tuple(value: object) -> tuple[int, ...]:
    if not isinstance(value, list):
        msg = "model_v2 year/window lists must be TOML arrays"
        raise TypeError(msg)
    return tuple(_as_int(item) for item in value)


def _float_tuple(value: object) -> tuple[float, ...]:
    if not isinstance(value, list):
        msg = "model_v2 numeric grids must be TOML arrays"
        raise TypeError(msg)
    return tuple(_as_float(item) for item in value)


def _as_int(value: object) -> int:
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        msg = f"expected an integer config value, got {value!r}"
        raise TypeError(msg)
    return int(value)


def _as_float(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        msg = f"expected a numeric config value, got {value!r}"
        raise TypeError(msg)
    return float(value)


def _as_bool(value: object) -> bool:
    if not isinstance(value, bool):
        msg = f"expected a boolean config value, got {value!r}"
        raise TypeError(msg)
    return value


def _rooted_path(root: Path, value: object) -> Path:
    path = Path(str(value))
    return path if path.is_absolute() else root / path
