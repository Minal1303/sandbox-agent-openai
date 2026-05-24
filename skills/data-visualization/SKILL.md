---
name: data-visualization
description: Analyze tabular or generated data and create user-visible chart artifacts.
---

# Data Visualization

Use this skill when the user asks for charts, plots, dashboards, tables, or numeric analysis.

Workflow:

1. Inspect the available data before writing code.
2. Prefer reproducible Python scripts saved under `artifacts/` for non-trivial analysis.
3. Save charts as `artifacts/*.png` or `artifacts/*.html`.
4. Save supporting tables as `artifacts/*.csv` or `artifacts/*.json`.
5. Write a short explanation of the analysis to `artifacts/analysis.md` when useful.
6. Add every user-visible file to `artifacts/manifest.json`.

If a dependency is missing, install it in the sandbox workspace using `uv` or a local virtual
environment. Keep generated files small enough for the host application to stream back to users.
