# Standalone PostgreSQL sandbox agentic system

This is a standalone project version of the PostgreSQL-backed sandbox agent example. It can be
copied out of the OpenAI Agents Python repository and run with its own `pyproject.toml`.

The project demonstrates:

- SDK-owned PostgreSQL message persistence with `SQLAlchemySession`.
- OpenAI-managed response compaction with `OpenAIResponsesCompactionSession`.
- A general-purpose `SandboxAgent` with web search, shell, filesystem, memory, skills, and sandbox
  context compaction.
- S3-backed sandbox resume with a deterministic `RemoteSnapshot` ID derived from the conversation
  ID.
- User-visible artifact publication through `artifacts/manifest.json`.

The application does not manually save conversation messages. It only provides the PostgreSQL
SQLAlchemy engine to the Agents SDK session. The SDK owns message storage, retrieval, rewind, and
compaction behavior.

## Requirements

- Python 3.10 or later.
- An OpenAI API key.
- A PostgreSQL database reachable through an async SQLAlchemy URL.
- An S3 bucket and AWS credentials for sandbox snapshots.

## Install

From this directory:

```bash
uv sync
```

Or install with another Python environment manager:

```bash
pip install -e .
```

## Configure

Create `.env` from the sample:

```bash
cp .env.example .env
```

Set:

```bash
OPENAI_API_KEY=sk-...
DATABASE_URL=postgresql+asyncpg://user:password@localhost:5432/agents
S3_MOUNT_BUCKET=your-sandbox-snapshot-bucket
AWS_REGION=us-east-1
```

`DATABASE_URL` can also be provided as `POSTGRES_URL`. `S3_MOUNT_BUCKET` can also be provided as
`SANDBOX_SNAPSHOT_BUCKET`.

## Run

Create the SDK session tables on the first run:

```bash
uv run postgres-sandbox-agent \
  --create-tables \
  --conversation-id acme-q2-analysis \
  --query "Analyze the sample revenue data, make a chart, and tell me what to focus on."
```

Resume the same conversation and sandbox workspace by reusing the conversation ID:

```bash
uv run postgres-sandbox-agent \
  --conversation-id acme-q2-analysis \
  --query "Continue from the prior analysis and add a short executive summary artifact."
```

You can also run the package module directly:

```bash
uv run python -m postgres_sandbox_agentic_system --conversation-id acme-q2-analysis
```

## How Resume Works

Each turn follows this model:

1. Build a PostgreSQL async engine from `DATABASE_URL`.
2. Pass the engine to `SQLAlchemySession`.
3. Wrap the SQL session with `OpenAIResponsesCompactionSession`.
4. Derive a deterministic S3 snapshot ID from `--conversation-id`.
5. Create a sandbox with `RemoteSnapshot(id=<derived-id>, ...)`.
6. Run the `SandboxAgent` with the SQL-backed session and live sandbox.
7. Read `artifacts/manifest.json` so the host can display user-visible files.
8. Stop the sandbox, which persists the workspace snapshot back to S3.

Messages and compaction state live in PostgreSQL through the SDK session. Files, charts, scratch
work, sandbox memory, and artifacts live in the S3-backed sandbox snapshot.

## Tables

By default this project asks `SQLAlchemySession` to use:

- `agentic_sdk_sessions`
- `agentic_sdk_messages`

Use `--create-tables` for local demos. In production, create these tables with migrations and keep
their names stable.

## Skills

Skills are loaded lazily from `skills/`:

- `web-research`: use hosted web search for current or external facts.
- `data-visualization`: produce reproducible analysis and chart artifacts.
- `artifact-publisher`: keep the artifact manifest current.

Add another skill by creating `skills/<name>/SKILL.md`. The sandbox `Skills` capability exposes it
on the next run.

## Artifacts

The sandbox writes user-visible files under `artifacts/`. Every file intended for the user should be
listed in `artifacts/manifest.json`:

```json
[
  {
    "path": "artifacts/revenue_chart.png",
    "title": "Revenue by segment",
    "mime_type": "image/png",
    "description": "Chart showing monthly revenue trends by customer segment."
  }
]
```

This CLI prints artifact metadata and text previews. A product UI would replace that with code that
streams `sandbox.read(path)` bytes into the frontend or object storage.

## Reset

Use `--clear` to delete the S3 snapshot and clear the SDK message session for the same conversation
ID:

```bash
uv run postgres-sandbox-agent \
  --conversation-id acme-q2-analysis \
  --clear \
  --query "Start over and analyze the sample revenue data."
```

## Related Docs

- OpenAI sandbox agents guide: https://developers.openai.com/api/docs/guides/agents/sandboxes
