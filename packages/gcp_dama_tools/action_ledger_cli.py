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

"""Command-line interface for the Action Ledger."""

from collections.abc import Mapping, Sequence
import dataclasses
import json
import pathlib
import sys
from typing import Any, TextIO

from absl import app
from absl import flags

from . import action_ledger

_COMMAND = flags.DEFINE_enum(
    "command",
    None,
    ["get_id", "log_action", "get_history"],
    "The ledger operation to perform.",
    required=True,
)

_PREFIX_NAME = flags.DEFINE_string(
    "name",
    None,
    "Optional human-readable prefix. [Used with: get_id]",
)

_AGENT_ID = flags.DEFINE_string(
    "agent_id",
    None,
    "The unique identifier of the agent. [Used with: log_action]",
)

_CATEGORY = flags.DEFINE_enum(
    "category",
    None,
    [c.value for c in action_ledger.ArtifactCategory],
    "The artifact category. [Used with: log_action]",
)

_ACTION = flags.DEFINE_string(
    "action",
    None,
    "High-level operation performed. [Used with: log_action]",
)

_ARTIFACT = flags.DEFINE_string(
    "artifact",
    None,
    "Relative path to the artifact. [Used with: log_action, get_history]",
)

_STATE_CHANGE = flags.DEFINE_string(
    "state_change",
    None,
    "Description of the state change / delta. [Used with: log_action]",
)

_DATA = flags.DEFINE_string(
    "data",
    None,
    "Optional JSON string with additional dynamic metadata. [Used with:"
    " log_action]",
)


def _require_flag(name: str, value: str | None) -> str:
  if not value:
    raise ValueError(f"Flag '--{name}' is required for {_COMMAND.value}.")
  return value


def execute_get_id(name: str | None, stream: TextIO | None = None) -> None:
  """Executes the get_id command.

  Args:
    name: Optional human-readable prefix.
    stream: The output stream to write to, defaults to sys.stdout.
  """
  if stream is None:
    stream = sys.stdout
  stream.write(action_ledger.get_id(name) + "\n")


def execute_log_action(
    *,
    agent_id: str,
    category: str,
    action: str,
    artifact_path: str,
    state_change: str,
    data_json: str | None,
    stream: TextIO | None = None,
) -> None:
  """Executes the log_action command.

  Args:
    agent_id: The unique identifier of the agent.
    category: The artifact category.
    action: High-level operation performed.
    artifact_path: Relative path to the artifact.
    state_change: Description of the state change / delta.
    data_json: Optional JSON string with additional dynamic metadata.
    stream: The output stream to write to, defaults to sys.stdout.

  Raises:
    ValueError: In any of the following cases:
      * The `data_json` string represents an invalid JSON structure.
      * The underlying structure of the parsed JSON is not a dictionary.
      * The artifact path cannot be safely resolved within the project root.
  """
  if stream is None:
    stream = sys.stdout
  data: Mapping[str, Any] | None
  if data_json:
    try:
      data = json.loads(data_json)
    except json.JSONDecodeError as exc:
      raise ValueError(f"Error parsing --data JSON: {exc}") from exc
    if not isinstance(data, Mapping):
      raise ValueError(f"Mapping/dict expected, got {type(data).__name__}")
  else:
    data = None

  action_ledger.log_action(
      agent_id=agent_id,
      artifact_category=action_ledger.ArtifactCategory(category),
      action=action,
      artifact=pathlib.Path(artifact_path),
      state_change=state_change,
      data=data,
  )
  stream.write(f"Successfully logged action '{action}' on '{artifact_path}'.\n")


def execute_get_history(
    artifact_path: str,
    stream: TextIO | None = None,
) -> None:
  """Executes the get_history command.

  Args:
    artifact_path: Relative path to the artifact.
    stream: The output stream to write to, defaults to sys.stdout.
  """
  if stream is None:
    stream = sys.stdout
  history: list[action_ledger.ActionLogEntry] = action_ledger.get_history(
      pathlib.Path(artifact_path)
  )

  if not history:
    stream.write(f"No history found for artifact: {artifact_path}\n")
    return

  entry: action_ledger.ActionLogEntry
  for entry in history:
    stream.write(
        json.dumps(
            dataclasses.asdict(entry), cls=action_ledger.PathEncoder, indent=2
        )
        + "\n"
    )


def execute_command_from_flags(stream: TextIO | None = None) -> None:
  """Routes the parsed flags to the execution endpoints.

  Args:
    stream: The output stream to write to, defaults to sys.stdout.
  """
  if stream is None:
    stream = sys.stdout
  match _COMMAND.value:
    case "get_id":
      execute_get_id(_PREFIX_NAME.value, stream)
    case "log_action":
      execute_log_action(
          agent_id=_require_flag("agent_id", _AGENT_ID.value),
          category=_require_flag("category", _CATEGORY.value),
          action=_require_flag("action", _ACTION.value),
          artifact_path=_require_flag("artifact", _ARTIFACT.value),
          state_change=_require_flag("state_change", _STATE_CHANGE.value),
          data_json=_DATA.value,
          stream=stream,
      )
    case "get_history":
      execute_get_history(
          artifact_path=_require_flag("artifact", _ARTIFACT.value),
          stream=stream,
      )


def main(argv: Sequence[str]) -> None:
  """Executes the action ledger CLI script.

  Args:
    argv: List of unparsed command line arguments.
  """
  if len(argv) > 1:
    raise app.UsageError("Too many positional arguments. Please use flags.")

  try:
    execute_command_from_flags()
  except (ValueError, NotADirectoryError) as e:
    sys.stderr.write(str(e) + "\n")
    sys.exit(1)


def entrypoint() -> None:
  """Entrypoint for console_scripts."""
  app.run(main)


if __name__ == "__main__":
  entrypoint()
