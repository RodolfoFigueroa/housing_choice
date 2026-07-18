# Model v2 scoring reference

Use `load_model_v2` and `score_candidate_developments_v2`. Candidate rows need a unique
`candidate_id`, declared-CRS geometry or longitude/latitude, access coding, and the raw
columns needed by the selected feature representation. Frozen training transformations
are applied automatically. Scores outside the observed attribute range or spatial hull
are returned with `decision_eligible=False`.

`standardized_entry_probability` compares one candidate with the frozen observed
reference universe. It is a scenario-normalized diagnostic, not expected market share.
