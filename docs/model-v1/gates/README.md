# Model v1 Gate Index

The gates form an ordered publication contract. G00–G07 assess the analysis; G08
publishes a usable scorer only when every prior gate passes.

| Gate | Contract | Failure consequence |
| --- | --- | --- |
| [G00](G00-objective.md) | Deployment objective and estimand are explicit | Stop: output has no defensible meaning |
| [G01](G01-features.md) | Selected inputs are available and portable | Stop: candidate sites cannot be scored consistently |
| [G02](G02-choice-set.md) | Availability uses only prior outcomes | Stop: estimated fit contains look-ahead leakage |
| [G03](G03-validation-design.md) | Fixed-horizon entry-episode validation is complete | Stop: no deployment-aligned evaluation |
| [G04](G04-spatial-core.md) | Spatial core is selected by a fixed rule | Stop: geography is handled ad hoc |
| [G05](G05-extension.md) | At most one stable extension is retained | Stop: feature search is not constrained |
| [G06](G06-robustness.md) | Estimation and ranking are numerically robust | Stop: results are estimator- or assumption-sensitive |
| [G07](G07-nested-validation.md) | Nested loss beats the calibrated entrant benchmark | Stop: portable features lack internal predictive evidence |
| [G08](G08-publication.md) | Artifact and scorer are guarded and auditable | Publish only a failed research artifact |

Gate statuses are not edited by hand. The notebook derives them from run evidence and
writes `artifacts/model_v1/gate-status.json`.
