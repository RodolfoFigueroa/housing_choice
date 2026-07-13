from __future__ import annotations

import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from collections.abc import Mapping


@dataclass(frozen=True)
class ModelV1Config:
    model_id: str
    modeling_year_min: int
    modeling_year_max: int
    training_crs: str
    missing_value_sentinel: int
    seed: int
    window_days: int
    sensitivity_window_days: tuple[int, ...]
    min_available_alternatives: int
    rolling_years: tuple[int, ...]
    outer_years: tuple[int, ...]
    entry_followup_days: int
    entry_intercept_lower_bound: float
    entry_intercept_upper_bound: float
    minimum_complete_episodes: int
    minimum_outer_episodes: int
    bootstrap_resamples: int
    confidence_level: float
    minimum_rank_correlation: float
    extension_sign_folds: int
    nuisance_features: tuple[str, ...]
    nonspatial_core: tuple[str, ...]
    linear_spatial: tuple[str, ...]
    quadratic_spatial: tuple[str, ...]
    cluster_extensions: tuple[str, ...]
    use_jit: bool
    fast_max_iterations: int
    fast_function_tolerance: float
    fast_gradient_tolerance: float
    coefficient_relative_tolerance: float
    coefficient_absolute_tolerance: float
    log_likelihood_relative_tolerance: float
    log_likelihood_absolute_tolerance: float
    stationarity_gradient_tolerance: float
    derivative_gradient_absolute_tolerance: float
    derivative_hessian_absolute_tolerance: float
    artifact_directory: Path
    documentation_directory: Path
    figure_directory: Path

    @property
    def linear_core(self) -> tuple[str, ...]:
        return (*self.nonspatial_core, *self.linear_spatial)

    @property
    def quadratic_core(self) -> tuple[str, ...]:
        return (*self.linear_core, *self.quadratic_spatial)


def load_model_v1_config(
    path: str | Path = "config/model_v1.toml",
    *,
    project_root: str | Path | None = None,
) -> ModelV1Config:
    config_path = Path(path)
    root = Path(project_root) if project_root is not None else Path.cwd()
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

    config = ModelV1Config(
        model_id=str(model["model_id"]),
        modeling_year_min=_as_int(model["modeling_year_min"]),
        modeling_year_max=_as_int(model["modeling_year_max"]),
        training_crs=str(model["training_crs"]),
        missing_value_sentinel=_as_int(model["missing_value_sentinel"]),
        seed=_as_int(model["seed"]),
        window_days=_as_int(choice_set["window_days"]),
        sensitivity_window_days=_int_tuple(
            choice_set["sensitivity_window_days"],
        ),
        min_available_alternatives=_as_int(
            choice_set["min_available_alternatives"],
        ),
        rolling_years=_int_tuple(validation["rolling_years"]),
        outer_years=_int_tuple(validation["outer_years"]),
        entry_followup_days=_as_int(validation["entry_followup_days"]),
        entry_intercept_lower_bound=_as_float(
            validation["entry_intercept_lower_bound"],
        ),
        entry_intercept_upper_bound=_as_float(
            validation["entry_intercept_upper_bound"],
        ),
        minimum_complete_episodes=_as_int(
            validation["minimum_complete_episodes"],
        ),
        minimum_outer_episodes=_as_int(validation["minimum_outer_episodes"]),
        bootstrap_resamples=_as_int(validation["bootstrap_resamples"]),
        confidence_level=_as_float(validation["confidence_level"]),
        minimum_rank_correlation=_as_float(
            validation["minimum_rank_correlation"],
        ),
        extension_sign_folds=_as_int(validation["extension_sign_folds"]),
        nuisance_features=_str_tuple(features["nuisance"]),
        nonspatial_core=_str_tuple(features["nonspatial_core"]),
        linear_spatial=_str_tuple(features["linear_spatial"]),
        quadratic_spatial=_str_tuple(features["quadratic_spatial"]),
        cluster_extensions=_str_tuple(features["cluster_extensions"]),
        use_jit=_as_bool(estimation["use_jit"]),
        fast_max_iterations=_as_int(estimation["fast_max_iterations"]),
        fast_function_tolerance=_as_float(
            estimation["fast_function_tolerance"],
        ),
        fast_gradient_tolerance=_as_float(
            estimation["fast_gradient_tolerance"],
        ),
        coefficient_relative_tolerance=_as_float(
            estimation["coefficient_relative_tolerance"],
        ),
        coefficient_absolute_tolerance=_as_float(
            estimation["coefficient_absolute_tolerance"],
        ),
        log_likelihood_relative_tolerance=_as_float(
            estimation["log_likelihood_relative_tolerance"],
        ),
        log_likelihood_absolute_tolerance=_as_float(
            estimation["log_likelihood_absolute_tolerance"],
        ),
        stationarity_gradient_tolerance=_as_float(
            estimation["stationarity_gradient_tolerance"],
        ),
        derivative_gradient_absolute_tolerance=_as_float(
            estimation["derivative_gradient_absolute_tolerance"],
        ),
        derivative_hessian_absolute_tolerance=_as_float(
            estimation["derivative_hessian_absolute_tolerance"],
        ),
        artifact_directory=_rooted_path(root, outputs["artifact_directory"]),
        documentation_directory=_rooted_path(
            root,
            outputs["documentation_directory"],
        ),
        figure_directory=_rooted_path(root, outputs["figure_directory"]),
    )
    _validate_model_v1_config(config)
    return config


def _table(raw: Mapping[str, object], key: str) -> Mapping[str, object]:
    value = raw.get(key)
    if not isinstance(value, dict):
        msg = f"model_v1 config must contain a [{key}] table"
        raise TypeError(msg)
    return cast("Mapping[str, object]", value)


def _str_tuple(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        msg = "model_v1 feature lists must be TOML arrays"
        raise TypeError(msg)
    return tuple(str(item) for item in value)


def _int_tuple(value: object) -> tuple[int, ...]:
    if not isinstance(value, list):
        msg = "model_v1 year/window lists must be TOML arrays"
        raise TypeError(msg)
    return tuple(_as_int(item) for item in value)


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


def _validate_model_v1_config(config: ModelV1Config) -> None:
    if config.modeling_year_min >= config.modeling_year_max:
        msg = "modeling_year_min must be earlier than modeling_year_max"
        raise ValueError(msg)
    if config.window_days <= 0 or any(
        window <= 0 for window in config.sensitivity_window_days
    ):
        msg = "choice-set windows must be positive"
        raise ValueError(msg)
    if config.min_available_alternatives < 2:
        msg = "min_available_alternatives must be at least 2"
        raise ValueError(msg)
    _validate_validation_contract(config)
    if not 0 < config.confidence_level < 1:
        msg = "confidence_level must be between zero and one"
        raise ValueError(msg)
    portable = (
        *config.nonspatial_core,
        *config.linear_spatial,
        *config.quadratic_spatial,
    )
    if len(set(portable)) != len(portable):
        msg = "portable core feature names must be unique"
        raise ValueError(msg)
    if set(portable).intersection(config.nuisance_features):
        msg = "portable and nuisance features must not overlap"
        raise ValueError(msg)
    derivative_tolerances = (
        config.stationarity_gradient_tolerance,
        config.derivative_gradient_absolute_tolerance,
        config.derivative_hessian_absolute_tolerance,
    )
    if any(tolerance <= 0 for tolerance in derivative_tolerances):
        msg = "derivative and stationarity tolerances must be positive"
        raise ValueError(msg)


def _validate_validation_contract(config: ModelV1Config) -> None:
    if tuple(sorted(config.rolling_years)) != config.rolling_years:
        msg = "rolling_years must be sorted"
        raise ValueError(msg)
    if not set(config.outer_years).issubset(config.rolling_years):
        msg = "outer_years must be a subset of rolling_years"
        raise ValueError(msg)
    if config.entry_followup_days <= 0:
        msg = "entry_followup_days must be positive"
        raise ValueError(msg)
    if config.entry_intercept_lower_bound >= config.entry_intercept_upper_bound:
        msg = "entry intercept bounds must be ordered"
        raise ValueError(msg)
    if config.minimum_complete_episodes < 2 or config.minimum_outer_episodes < 2:
        msg = "episode minimums must be at least two"
        raise ValueError(msg)
