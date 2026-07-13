# D005 — Use Nested Rolling Validation Without Claiming a Holdout

**Status:** Accepted

Only 2020–2025 purchases are available, and late-year development launches are scarce.
Reserving a single untouched cohort would make both selection and evaluation too
fragile. Model v1 instead performs rolling selection and nested outer evaluation for
2023–2025.

This uses the available data efficiently and prevents direct selection leakage, but it
is still internal validation. Any later data vintage should be evaluated prospectively
without revising the model first.
