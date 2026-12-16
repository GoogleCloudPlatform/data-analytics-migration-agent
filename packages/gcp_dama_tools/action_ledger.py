# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Module for Agentic Migrations Action Ledger.

This module provides the core API for logging significant actions and
reconstructing the state and history of migration artifacts.
"""

from collections.abc import Mapping
import dataclasses
import datetime
import enum
import json
import pathlib
import re
from typing import Any, Iterator
import uuid

import pydantic

from . import project


class ArtifactCategory(enum.StrEnum):
  """Categories of artifacts managed during a database migration."""

  METADATA = enum.auto()
  CODE = enum.auto()
  CONFIGURATION = enum.auto()
  DATA = enum.auto()


def _get_utc_now_iso() -> str:
  return datetime.datetime.now(datetime.timezone.utc).isoformat()


class PathEncoder(json.JSONEncoder):
  """Custom JSON encoder to safely serialize pathlib.Path objects."""

  def default(self, o: Any) -> Any:
    if isinstance(o, pathlib.Path):
      return str(o.as_posix())
    return super().default(o)


def _resolve_artifact_path(artifact: pathlib.Path) -> pathlib.Path:
  """Resolves an artifact path to be strictly relative to the project root."""
  project_root = project.get_project_root()
  try:
    return (project_root / artifact).resolve().relative_to(project_root)
  except ValueError as exc:
    raise ValueError(
        f"Artifact path '{artifact}' must reside within project root"
        f" '{project_root}'"
    ) from exc


def _get_ledger_root() -> pathlib.Path:
  """Returns the directory holding the ledger logs of all artifacts."""
  return project.get_project_root() / "action_ledger"


def _get_artifact_log_dir(artifact: pathlib.Path) -> pathlib.Path:
  """Returns the ledger directory storing logs for a given artifact."""
  return _get_ledger_root() / artifact


@pydantic.dataclasses.dataclass(frozen=True)
class ActionLogEntry:
  """Structured log entry for the Action Ledger."""

  agent_id: str
  artifact_category: ArtifactCategory
  action: str
  artifact: pathlib.Path
  state_change: str
  data: Mapping[str, Any] = dataclasses.field(default_factory=dict)
  timestamp: str = dataclasses.field(default_factory=_get_utc_now_iso)


_IDENTIFIER_RE: re.Pattern[str] = re.compile(r"[A-Za-z0-9_-]+")


def _validate_identifier(value: object, name: str) -> None:
  """Raises ValueError unless `value` fully matches `_IDENTIFIER_RE`."""
  if not isinstance(value, str) or not _IDENTIFIER_RE.fullmatch(value):
    raise ValueError(
        f"{name} must match {_IDENTIFIER_RE.pattern!r}, got: {value!r}"
    )


def get_id(name: str | None = None) -> str:
  """Returns a unique identifier for an agent.

  This ensures audit integrity and avoids write collisions when parallel
  agents interact with the ledger.

  Args:
      name: An optional prefix string to make the identifier human-readable.
        When given, it may contain only ASCII letters, digits, `_` and `-`.

  Returns:
      A unique string identifier for the agent (e.g., 'name-4a0d...').

  Raises:
      ValueError: If `name` is not empty and contains other characters.
  """
  generated_uuid = str(uuid.uuid4())
  if not name:
    return generated_uuid
  _validate_identifier(name, "name")
  return f"{name}-{generated_uuid}"


def log_action(
    agent_id: str,
    artifact_category: ArtifactCategory,
    action: str,
    artifact: pathlib.Path,
    state_change: str,
    data: Mapping[str, Any] | None = None,
):
  """The primary write endpoint for the Action Ledger.

  Appends a new significant state-changing action to the ledger.

  Args:
      agent_id: A unique identifier for the agent performing the action. It may
        contain only ASCII letters, digits, `_` and `-`.
      artifact_category: Logical grouping of the artifact (e.g. 'code',
        'config').
      action: High-level operation performed (e.g. 'refactor', 'split').
      artifact: The relative Path to the target entity being operated upon.
      state_change: Concise representation of the delta or current status.
      data: A flexible field for additional context (e.g. rationale, errors).

  Raises:
      ValueError: If `agent_id` is empty or contains other characters, if the
          artifact path cannot be safely resolved within the project root, or
          if the agent's ledger file resolves outside the ledger root (for
          example through a symlink).
  """
  _validate_identifier(agent_id, "agent_id")
  artifact: pathlib.Path = _resolve_artifact_path(artifact)

  log_entry = ActionLogEntry(
      agent_id=agent_id,
      artifact_category=artifact_category,
      action=action,
      artifact=artifact,
      state_change=state_change,
      data=data or {},
  )

  log_dir: pathlib.Path = _get_artifact_log_dir(artifact)
  log_file_path: pathlib.Path = log_dir / f"{agent_id}.jsonl"
  ledger_root: pathlib.Path = _get_ledger_root().resolve()
  if not log_file_path.resolve().is_relative_to(ledger_root):
    raise ValueError(
        f"Ledger file '{log_file_path}' resolves outside '{ledger_root}'"
    )
  log_dir.mkdir(parents=True, exist_ok=True)

  with open(log_file_path, "a", encoding="utf-8") as f:
    f.write(json.dumps(dataclasses.asdict(log_entry), cls=PathEncoder) + "\n")


_WHITESPACE_REGEX: re.Pattern[str] = re.compile(r"\s*")


def _decode_log_file(log_file: pathlib.Path) -> Iterator[ActionLogEntry]:
  """Decodes all action log entries from a single JSONL file."""
  decoder: json.JSONDecoder = json.JSONDecoder()

  with log_file.open("r", encoding="utf-8") as f:
    content: str = f.read()

    idx: int = 0
    length: int = len(content)

    while idx < length:
      match: re.Match[str] | None = _WHITESPACE_REGEX.match(content, idx)
      if match:
        idx = match.end()

      if idx >= length:
        break

      try:
        parsed: Mapping[str, Any]
        chunk_idx: int
        parsed, chunk_idx = decoder.raw_decode(content, idx)
        yield ActionLogEntry(**parsed)
        idx = chunk_idx
      except json.JSONDecodeError as exc:
        raise ValueError(
            f"Corrupted Action Ledger payload in {log_file}"
        ) from exc


def get_history(artifact: pathlib.Path) -> list[ActionLogEntry]:
  """Get the timeline(s) for a specific artifact.

  Args:
      artifact: The source name of the target entity.

  Returns:
      A chronological list of ActionLogEntry objects performed on the artifact.

  Raises:
      NotADirectoryError: If the computed ledger log path exists but is hijacked
          by a regular file instead of a directory.
      ValueError: If the artifact path escapes the bounds of the project root.
  """
  artifact: pathlib.Path = _resolve_artifact_path(artifact)
  log_dir: pathlib.Path = _get_artifact_log_dir(artifact)

  if not log_dir.exists():
    return []

  if not log_dir.is_dir():
    raise NotADirectoryError(
        f"Ledger path '{log_dir}' exists but is not a directory!"
    )

  entries = []

  for log_file in log_dir.glob("*.jsonl"):
    entries.extend(_decode_log_file(log_file))

  entries.sort(key=lambda e: e.timestamp)
  return entries
