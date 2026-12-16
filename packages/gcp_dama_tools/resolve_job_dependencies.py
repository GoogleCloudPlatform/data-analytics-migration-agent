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

"""CLI entry point to resolve Databricks job dependencies."""

from __future__ import annotations

from collections.abc import Sequence
import pathlib
import sys

from absl import app
from absl import flags
from absl import logging
import pydantic

from . import environments_config
from . import environments_utils
from . import resolve_job_dependencies_lib

_PROFILE: flags.FlagHolder[str] = flags.DEFINE_string(
    "profile",
    None,
    help="Databricks CLI profile to use.",
    required=True,
)
_JOB_ID: flags.FlagHolder[str | None] = flags.DEFINE_string(
    "job_id",
    None,
    help=(
        "Databricks Job ID to analyze (can also be passed as a positional"
        " argument)."
    ),
)
_ACCOUNT_FILE: flags.FlagHolder[str | None] = flags.DEFINE_string(
    "account_file",
    None,
    help="Path to databricks-account.json file.",
)
_ENVIRONMENT: flags.FlagHolder[str | None] = flags.DEFINE_string(
    "environment",
    None,
    help="Target environment name (e.g. production).",
)
_WORKSPACE_NAME: flags.FlagHolder[str | None] = flags.DEFINE_string(
    "workspace_name",
    None,
    help="Workspace name as defined in databricks-account.json.",
)
_OUTPUT_FILE: flags.FlagHolder[str | None] = flags.DEFINE_string(
    "output_file",
    None,
    help="Path to file to write dependencies to (prints to stdout if omitted).",
)


def main(argv: Sequence[str]) -> None:
  """Main entry point for resolving job dependencies."""
  if len(argv) > 2:
    raise app.UsageError("Too many command-line arguments.")

  # Positional job ID is still accepted for backward compatibility; usages of
  # `resolve_job_dependencies.py` should prefer `--job_id`.
  if len(argv) > 1 and _JOB_ID.value is not None:
    raise app.UsageError(
        "Cannot provide job ID both as a positional argument and via --job_id."
    )

  job_id: str | None = argv[1] if len(argv) > 1 else _JOB_ID.value
  if not job_id:
    raise app.UsageError(
        "Missing required job ID. Pass --job_id or provide it as a positional"
        " argument."
    )

  account_file: str | None = _ACCOUNT_FILE.value
  if not account_file and _ENVIRONMENT.value:
    try:
      env_root = environments_config.resolve_system_root(
          ".", _ENVIRONMENT.value, technology="databricks"
      )
    except (
        environments_config.ConfigError,
        pydantic.ValidationError,
        ValueError,
    ) as err:
      raise app.UsageError(
          f"Failed to resolve environment {_ENVIRONMENT.value!r}: {err}"
      ) from err
    account_file = str(env_root / "databricks-account.json")

  if account_file:
    try:
      environments_utils.detect_workspace(
          account_file, _PROFILE.value, _WORKSPACE_NAME.value
      )
    except (FileNotFoundError, ValueError):
      logging.exception("Workspace detection failed")
      sys.exit(1)

  dependencies: set[str] = (
      resolve_job_dependencies_lib.resolve_job_dependencies(
          databricks_profile=_PROFILE.value,
          job_id=job_id,
      )
  )

  sorted_deps: list[str] = sorted(dependencies)
  output_text: str = "".join(f"{dep}\n" for dep in sorted_deps)
  if output_file := _OUTPUT_FILE.value:
    try:
      pathlib.Path(output_file).write_text(output_text, encoding="utf-8")
    except OSError:
      logging.exception("Failed to write output to %s", output_file)
      sys.exit(1)
  else:
    print(output_text, end="")


def entrypoint() -> None:
  """Entrypoint for the CLI."""
  app.run(main)


if __name__ == "__main__":
  entrypoint()
