# D006 — Publish Evidence but Fail Closed for Scoring

**Status:** Accepted

A statistically weak or numerically unstable result is still useful research evidence.
The pipeline therefore writes reports and artifacts whenever execution completes.
However, the artifact status is `usable` only if every gate passes, and the scoring API
rejects failed artifacts.

This separates reproducible analysis from permission to make development decisions.
Overriding a failed gate requires a new documented model version, not a manual status
edit.
