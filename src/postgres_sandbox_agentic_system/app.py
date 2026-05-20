"""
Standalone PostgreSQL-backed sandbox agentic system.

PostgreSQL message persistence is delegated to the Agents SDK session object. The application
passes a SQLAlchemy async engine into `SQLAlchemySession`, wraps that session with
`OpenAIResponsesCompactionSession`, and passes the wrapped session to `Runner.run`.

Sandbox workspace continuity is separate from message persistence. This project stores the
workspace in S3 through a deterministic `RemoteSnapshot` ID derived from the conversation ID.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import io
import json
import mimetypes
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from agents import (
    ModelSettings,
    OpenAIResponsesCompactionSession,
    Runner,
    SessionSettings,
    WebSearchTool,
)
from agents.extensions.memory.sqlalchemy_session import SQLAlchemySession
from agents.run import RunConfig
from agents.sandbox import (
    Manifest,
    MemoryLayoutConfig,
    RemoteSnapshot,
    SandboxAgent,
    SandboxRunConfig,
)
from agents.sandbox.capabilities import (
    Compaction,
    Filesystem,
    LocalDirLazySkillSource,
    Memory,
    Shell,
    Skills,
    StaticCompactionPolicy,
)
from agents.sandbox.entries import Dir, File, LocalDir
from agents.sandbox.sandboxes.unix_local import UnixLocalSandboxClient
from agents.sandbox.session import BaseSandboxSession, Dependencies, SandboxSession
from openai import AsyncOpenAI
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

DEFAULT_MODEL = "gpt-5.4"
DEFAULT_COMPACTION_MODEL = "gpt-5.4-mini"
DEFAULT_CONVERSATION_ID = "postgres-sandbox-agent-demo"
DEFAULT_POSTGRES_URL_ENV_VARS = ("DATABASE_URL", "POSTGRES_URL")
DEFAULT_S3_BUCKET_ENV_VARS = ("S3_MOUNT_BUCKET", "SANDBOX_SNAPSHOT_BUCKET")
DEFAULT_SNAPSHOT_PREFIX = "openai-agents-python/postgres-agentic-system/snapshots"
SNAPSHOT_CLIENT_DEPENDENCY_KEY = "standalone.postgres_sandbox_agentic_system.s3_client"
AGENT_SESSIONS_TABLE = "agentic_sdk_sessions"
AGENT_MESSAGES_TABLE = "agentic_sdk_messages"
ARTIFACTS_DIR = Path("artifacts")
ARTIFACT_MANIFEST_PATH = ARTIFACTS_DIR / "manifest.json"
PROJECT_ROOT = Path(__file__).resolve().parents[2]
SKILLS_ROOT = PROJECT_ROOT / "skills"

DEFAULT_QUERY = (
    "Use the sample revenue data in the workspace to find the strongest segment, create a chart, "
    "and save user-visible artifacts. If you need external context, use web search."
)

AGENTS_MD = """# AGENTS.md

You are operating in a resumable sandbox workspace.

Rules:

- Inspect the workspace before making claims about files or prior work.
- Use `web_search` for current or external facts.
- Use sandbox shell and filesystem tools for data analysis, visualization, generated reports,
  and code execution.
- Save user-visible outputs under `artifacts/`.
- Keep `artifacts/manifest.json` up to date with every user-visible artifact.
- If the run continues prior work, inspect `artifacts/manifest.json`, `memories/`, and relevant
  files before answering.
- Prefer concise final answers that include artifact paths the host application can display.
"""

SAMPLE_REVENUE_CSV = (
    b"month,segment,revenue_usd,active_accounts\n"
    b"2026-01,enterprise,184000,44\n"
    b"2026-01,midmarket,97000,88\n"
    b"2026-01,self_serve,31000,410\n"
    b"2026-02,enterprise,201000,47\n"
    b"2026-02,midmarket,103000,91\n"
    b"2026-02,self_serve,35000,438\n"
    b"2026-03,enterprise,236000,53\n"
    b"2026-03,midmarket,111000,96\n"
    b"2026-03,self_serve,39000,460\n"
)


@dataclass
class ArtifactPreview:
    path: str
    title: str
    mime_type: str
    description: str
    size_bytes: int | None = None
    preview: str | None = None


class S3SnapshotClient:
    """Minimal S3 adapter for `RemoteSnapshot`."""

    def __init__(self, *, bucket: str, prefix: str) -> None:
        try:
            import boto3  # type: ignore[import-untyped]
        except ModuleNotFoundError as exc:
            raise SystemExit(
                "This project requires boto3 for S3 snapshot storage. "
                "Install dependencies with `uv sync`."
            ) from exc

        self._bucket = bucket
        self._prefix = prefix.rstrip("/")
        self._s3 = boto3.client("s3")

    def upload(self, snapshot_id: str, data: io.IOBase) -> None:
        self._s3.upload_fileobj(data, self._bucket, self._object_key(snapshot_id))

    def download(self, snapshot_id: str) -> io.IOBase:
        buffer = io.BytesIO()
        self._s3.download_fileobj(self._bucket, self._object_key(snapshot_id), buffer)
        buffer.seek(0)
        return buffer

    def exists(self, snapshot_id: str) -> bool:
        from botocore.exceptions import ClientError  # type: ignore[import-untyped]

        try:
            self._s3.head_object(Bucket=self._bucket, Key=self._object_key(snapshot_id))
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
                return False
            raise
        return True

    def delete(self, snapshot_id: str) -> None:
        self._s3.delete_object(Bucket=self._bucket, Key=self._object_key(snapshot_id))

    def _object_key(self, snapshot_id: str) -> str:
        return f"{self._prefix}/{snapshot_id}.tar"


def build_agents_session_engine(postgres_url: str, *, echo: bool = False) -> AsyncEngine:
    """Build the PostgreSQL engine passed to the Agents SDK session."""
    return create_async_engine(
        postgres_url,
        echo=echo,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
        pool_timeout=30,
        pool_recycle=3600,
    )


def build_agents_session(
    *,
    session_id: str,
    engine: AsyncEngine,
    client: AsyncOpenAI | None = None,
    model: str = DEFAULT_COMPACTION_MODEL,
    create_tables: bool = True,
    compaction_mode: Literal["previous_response_id", "input", "auto"] = "auto",
    history_limit: int | None = None,
    response_compaction_threshold: int = 10,
) -> OpenAIResponsesCompactionSession:
    """Build a SQLAlchemy-backed Agents SDK session with OpenAI-managed compaction."""
    underlying_session = SQLAlchemySession(
        session_id=session_id,
        engine=engine,
        create_tables=create_tables,
        sessions_table=AGENT_SESSIONS_TABLE,
        messages_table=AGENT_MESSAGES_TABLE,
        session_settings=SessionSettings(limit=history_limit),
    )
    return OpenAIResponsesCompactionSession(
        session_id=session_id,
        underlying_session=underlying_session,
        client=client,
        model=model,
        compaction_mode=compaction_mode,
        should_trigger_compaction=lambda ctx: len(ctx["compaction_candidate_items"])
        >= response_compaction_threshold,
    )


def _build_manifest() -> Manifest:
    return Manifest(
        entries={
            "AGENTS.md": File(content=AGENTS_MD.encode("utf-8")),
            "data": Dir(
                children={
                    "sample_revenue.csv": File(content=SAMPLE_REVENUE_CSV),
                }
            ),
            ARTIFACTS_DIR: Dir(
                children={
                    "manifest.json": File(content=b"[]\n"),
                }
            ),
        }
    )


def _build_agent(*, model: str, sandbox_compaction_threshold: int) -> SandboxAgent:
    return SandboxAgent(
        name="PostgreSQL Sandbox Agent",
        model=model,
        instructions=(
            "Answer the user's request by choosing the right tools and skills. Use web search for "
            "current facts, the sandbox shell for code execution and data visualization, and the "
            "artifact publisher rules for user-visible outputs. Resume from existing workspace "
            "files and memory when they are relevant."
        ),
        default_manifest=_build_manifest(),
        tools=[WebSearchTool(search_context_size="medium", external_web_access=True)],
        capabilities=[
            Memory(
                layout=MemoryLayoutConfig(
                    memories_dir="memories/assistant",
                    sessions_dir="sessions/assistant",
                )
            ),
            Skills(lazy_from=LocalDirLazySkillSource(source=LocalDir(src=SKILLS_ROOT))),
            Filesystem(),
            Shell(),
            Compaction(policy=StaticCompactionPolicy(threshold=sandbox_compaction_threshold)),
        ],
        model_settings=ModelSettings(tool_choice="auto"),
    )


def _build_sandbox_client(*, snapshot_client: S3SnapshotClient) -> UnixLocalSandboxClient:
    dependencies = Dependencies().bind_value(
        SNAPSHOT_CLIENT_DEPENDENCY_KEY,
        snapshot_client,
    )
    return UnixLocalSandboxClient(dependencies=dependencies)


async def _create_sandbox(
    *,
    client: UnixLocalSandboxClient,
    snapshot_id: str,
) -> SandboxSession:
    return await client.create(
        manifest=_build_manifest(),
        snapshot=RemoteSnapshot(
            id=snapshot_id,
            client_dependency_key=SNAPSHOT_CLIENT_DEPENDENCY_KEY,
        ),
    )


async def _read_artifact_previews(session: BaseSandboxSession) -> list[ArtifactPreview]:
    manifest_payload = await _read_json_file(session, ARTIFACT_MANIFEST_PATH)
    entries = _artifact_entries_from_payload(manifest_payload)
    previews: list[ArtifactPreview] = []

    for entry in entries:
        path = _as_optional_string(entry.get("path"))
        if path is None:
            continue
        workspace_path = Path(path)
        if workspace_path.is_absolute() or ".." in workspace_path.parts:
            continue
        if ARTIFACTS_DIR not in [workspace_path, *workspace_path.parents]:
            continue

        mime_type = _as_optional_string(entry.get("mime_type")) or _guess_mime_type(workspace_path)
        data = await _read_file_bytes(session, workspace_path)
        title = _as_optional_string(entry.get("title")) or workspace_path.name
        description = _as_optional_string(entry.get("description")) or ""
        previews.append(
            ArtifactPreview(
                path=workspace_path.as_posix(),
                title=title,
                mime_type=mime_type,
                description=description,
                size_bytes=len(data) if data is not None else None,
                preview=_preview_text(data, mime_type),
            )
        )

    return previews


async def _read_json_file(session: BaseSandboxSession, path: Path) -> object:
    data = await _read_file_bytes(session, path)
    if data is None:
        return []
    try:
        return json.loads(data.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return []


async def _read_file_bytes(session: BaseSandboxSession, path: Path) -> bytes | None:
    try:
        handle = await session.read(path)
    except Exception:
        return None

    try:
        payload = handle.read()
    finally:
        handle.close()

    if isinstance(payload, bytes):
        return payload
    if isinstance(payload, str):
        return payload.encode("utf-8")
    if isinstance(payload, bytearray):
        return bytes(payload)
    return str(payload).encode("utf-8")


def _artifact_entries_from_payload(payload: object) -> list[dict[str, object]]:
    raw_entries: object
    if isinstance(payload, dict):
        raw_entries = payload.get("artifacts", [])
    else:
        raw_entries = payload

    if not isinstance(raw_entries, list):
        return []

    entries: list[dict[str, object]] = []
    for item in raw_entries:
        if isinstance(item, dict):
            entries.append({str(key): value for key, value in item.items()})
    return entries


def _preview_text(data: bytes | None, mime_type: str) -> str | None:
    if data is None:
        return None
    if not _is_text_mime_type(mime_type):
        return None
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return None
    stripped = text.strip()
    if len(stripped) > 1_500:
        return f"{stripped[:1_500]}\n..."
    return stripped or None


def _is_text_mime_type(mime_type: str) -> bool:
    return (
        mime_type.startswith("text/")
        or mime_type in {"application/json", "application/jsonl", "application/xml"}
        or mime_type.endswith("+json")
    )


def _guess_mime_type(path: Path) -> str:
    guessed, _ = mimetypes.guess_type(path.as_posix())
    return guessed or "application/octet-stream"


def _snapshot_id_for_conversation(conversation_id: str) -> str:
    digest = hashlib.sha256(conversation_id.encode("utf-8")).hexdigest()[:16]
    slug_chars = [
        char.lower() if char.isalnum() else "-"
        for char in conversation_id
        if char.isalnum() or char in {"-", "_", ".", " "}
    ]
    slug = "".join(slug_chars).strip("-._")[:48] or "conversation"
    return f"{slug}-{digest}"


def _as_optional_string(value: object) -> str | None:
    if isinstance(value, str) and value:
        return value
    return None


def _load_env_defaults(env_path: Path) -> None:
    if not env_path.exists():
        return

    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def _first_env_value(names: tuple[str, ...]) -> str | None:
    for name in names:
        value = os.environ.get(name)
        if value:
            return value
    return None


def _print_run_summary(
    *,
    conversation_id: str,
    snapshot_id: str,
    resumed: bool,
    result_output: object,
    artifacts: list[ArtifactPreview],
) -> None:
    print(f"\n[conversation] {conversation_id}")
    print(f"[snapshot] {snapshot_id}")
    print(f"[sandbox] {'resumed' if resumed else 'created'}")
    print("\n[assistant]")
    print(str(result_output).strip())

    print("\n[artifacts]")
    if not artifacts:
        print("No artifacts were published.")
        return

    for artifact in artifacts:
        size = f", {artifact.size_bytes} bytes" if artifact.size_bytes is not None else ""
        print(f"- {artifact.path} ({artifact.mime_type}{size})")
        if artifact.title:
            print(f"  title: {artifact.title}")
        if artifact.description:
            print(f"  description: {artifact.description}")
        if artifact.preview:
            print("  preview:")
            for line in artifact.preview.splitlines()[:10]:
                print(f"    {line}")


async def run_once(args: argparse.Namespace) -> None:
    postgres_url = args.postgres_url or _first_env_value(DEFAULT_POSTGRES_URL_ENV_VARS)
    if not postgres_url:
        raise SystemExit(
            "Set DATABASE_URL or POSTGRES_URL to a SQLAlchemy async PostgreSQL URL, "
            "for example postgresql+asyncpg://user:password@localhost:5432/agents."
        )

    s3_bucket = args.s3_bucket or _first_env_value(DEFAULT_S3_BUCKET_ENV_VARS)
    if not s3_bucket:
        raise SystemExit("Set S3_MOUNT_BUCKET or SANDBOX_SNAPSHOT_BUCKET for remote snapshots.")

    engine = build_agents_session_engine(postgres_url, echo=args.sql_echo)
    snapshot_id = _snapshot_id_for_conversation(args.conversation_id)
    snapshot_client = S3SnapshotClient(bucket=s3_bucket, prefix=args.s3_prefix)
    if args.clear:
        snapshot_client.delete(snapshot_id)

    snapshot_exists = snapshot_client.exists(snapshot_id)
    client = _build_sandbox_client(snapshot_client=snapshot_client)
    sandbox = await _create_sandbox(client=client, snapshot_id=snapshot_id)
    agent = _build_agent(
        model=args.model,
        sandbox_compaction_threshold=args.sandbox_compaction_threshold,
    )
    session = build_agents_session(
        session_id=args.conversation_id,
        engine=engine,
        client=AsyncOpenAI(),
        model=args.compaction_model,
        create_tables=args.create_tables,
        history_limit=args.history_limit,
        response_compaction_threshold=args.response_compaction_threshold,
    )
    if args.clear:
        await session.clear_session()

    try:
        async with sandbox:
            result = await Runner.run(
                agent,
                args.query,
                session=session,
                max_turns=args.max_turns,
                run_config=RunConfig(
                    group_id=args.conversation_id,
                    session_settings=SessionSettings(limit=args.history_limit),
                    sandbox=SandboxRunConfig(session=sandbox),
                    workflow_name="Standalone PostgreSQL sandbox agentic system",
                ),
            )
            artifacts = await _read_artifact_previews(sandbox)

        _print_run_summary(
            conversation_id=args.conversation_id,
            snapshot_id=snapshot_id,
            resumed=snapshot_exists,
            result_output=result.final_output,
            artifacts=artifacts,
        )
    finally:
        await client.delete(sandbox)
        await engine.dispose()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run a standalone sandbox agent with PostgreSQL conversation history, S3 snapshots, "
            "skills, memory, compaction, and artifact publishing."
        )
    )
    parser.add_argument("--conversation-id", default=DEFAULT_CONVERSATION_ID)
    parser.add_argument("--query", default=DEFAULT_QUERY)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--compaction-model", default=DEFAULT_COMPACTION_MODEL)
    parser.add_argument("--postgres-url", default=None)
    parser.add_argument("--s3-bucket", default=None)
    parser.add_argument("--s3-prefix", default=DEFAULT_SNAPSHOT_PREFIX)
    parser.add_argument("--max-turns", type=int, default=20)
    parser.add_argument("--history-limit", type=int, default=None)
    parser.add_argument("--response-compaction-threshold", type=int, default=10)
    parser.add_argument("--sandbox-compaction-threshold", type=int, default=240_000)
    parser.add_argument("--sql-echo", action="store_true")
    parser.add_argument(
        "--create-tables",
        action="store_true",
        help="Create the SDK session tables if they do not already exist.",
    )
    parser.add_argument(
        "--clear",
        action="store_true",
        help="Delete the S3 snapshot and clear PostgreSQL message history before running.",
    )
    return parser.parse_args()


def main() -> None:
    _load_env_defaults(PROJECT_ROOT / ".env")
    asyncio.run(run_once(_parse_args()))
