---
name: artifact-publisher
description: Publish files from sandbox work so the host application can show them to the user.
---

# Artifact Publisher

Use this skill whenever the run creates a user-visible file.

Maintain `artifacts/manifest.json` as either a JSON array or an object with an `artifacts` array.
Each artifact entry should include:

- `path`: Workspace-relative path such as `artifacts/report.md`.
- `title`: Short display title.
- `mime_type`: Best known MIME type, such as `text/markdown`, `text/csv`, `application/json`,
  `image/png`, or `text/html`.
- `description`: One sentence explaining why the artifact matters.

Rules:

1. Only list files that exist in the sandbox workspace.
2. Keep paths workspace-relative and under `artifacts/`.
3. Do not delete prior artifact entries unless the file was intentionally replaced or removed.
4. Mention the important artifact paths in the final answer so the host can show them.
