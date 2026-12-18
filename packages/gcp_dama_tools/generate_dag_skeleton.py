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

"""Utility to generate an Airflow DAG structure skeleton from Databricks Job JSON."""

from __future__ import annotations

import argparse
import dataclasses
import json
import logging
import pathlib
import sys
from typing import Any

import pydantic

from . import environments_config
from . import environments_utils
from . import generate_dag_skeleton_lib

# pylint: disable=g-import-not-at-top
try:
  from databricks.sdk import WorkspaceClient  # pyrefly: ignore[missing-import]
except ImportError:
  WorkspaceClient: Any = None
# pylint: enable=g-import-not-at-top


def _load_job_from_file(path: str) -> dict[str, Any] | None:
  """Loads job JSON from a direct file path."""
  p = pathlib.Path(path)
  if p.exists():
    try:
      with p.open("r", encoding="utf-8") as f:
        return json.load(f)
    except (OSError, json.JSONDecodeError) as e:
      logging.exception("Failed to parse input file: %s", e)
      sys.exit(1)
  return None


def _resolve_workspace_dir(
    *,
    account_file: str | None,
    environment: str | None,
    profile: str | None,
    workspace_name: str | None,
) -> str | None:
  """Resolves the workspace directory based on environment or profile."""
  if not account_file and (environment or profile):
    try:
      env_root = environments_config.resolve_system_root(
          ".", environment, technology="databricks"
      )
    except (
        environments_config.ConfigError,
        pydantic.ValidationError,
        ValueError,
    ):
      logging.exception("Failed to resolve source environment")
      sys.exit(1)
    account_file = str(env_root / "databricks-account.json")

  if account_file and pathlib.Path(account_file).exists() and profile:
    try:
      region, ws_name = environments_utils.detect_workspace(
          account_file, profile, workspace_name
      )
      p = pathlib.Path(account_file).resolve()
      account_dir = p.parent
      return str(account_dir / region / "workspaces" / ws_name)
    except SystemExit:
      pass
  return None


def _load_job_from_workspace(
    input_source: str, workspace_dir: str
) -> dict[str, Any] | None:
  """Tries to load job JSON from standard workspace locations."""
  ws_path = pathlib.Path(workspace_dir)
  candidates = [
      ws_path / "jobs" / input_source,
      ws_path / "jobs" / f"{input_source}.json",
      ws_path / input_source,
      ws_path / f"{input_source}.json",
  ]
  for cand in candidates:
    if not cand.exists():
      continue
    try:
      with cand.open("r", encoding="utf-8") as f:
        job_json = json.load(f)
        logging.info("Loaded job definition from %s", cand)
        return job_json
    except (OSError, json.JSONDecodeError):
      continue
  return None


def _save_job_json(
    job_json: dict[str, Any], input_source: str, workspace_dir: str
) -> None:
  """Saves the job to `jobs/<id>.json`, redacted with dbx-dumper's rules."""
  # pylint: disable=g-import-not-at-top
  try:
    if __package__ == "gcp_dama_tools":  # dbx-dumper is a separate wheel.
      from dbx_dumper.dumpers import jobs as dbx_jobs  # pyrefly: ignore[missing-import]
    else:  # In the source tree, dbx_dumper is a sibling package.
      from ..dbx_dumper.dbx_dumper.dumpers import jobs as dbx_jobs
  except ImportError as e:
    # Never save the job unredacted.
    logging.exception(
        "Saving job %s needs dbx-dumper, which is not installed (%r); nothing"
        " was saved.",
        input_source,
        e,
    )
    sys.exit(1)
  # pylint: enable=g-import-not-at-top
  redact_secrets = getattr(dbx_jobs, "redact_secrets", None)
  if not callable(redact_secrets):
    logging.error(
        "Saving job %s needs dbx-dumper>=0.1.6, which has redact_secrets;"
        " upgrade dbx-dumper. Nothing was saved.",
        input_source,
    )
    sys.exit(1)
  redacted = redact_secrets(job_json)
  jobs_dir = pathlib.Path(workspace_dir) / "jobs"
  jobs_dir.mkdir(parents=True, exist_ok=True)
  local_job_file = jobs_dir / f"{input_source}.json"
  try:
    with local_job_file.open("w", encoding="utf-8") as f:
      json.dump(redacted, f, indent=2)
    logging.info("Saved downloaded job definition to %s", local_job_file)
  except OSError as e:
    logging.warning("Failed to save downloaded job JSON: %s", e)


def _download_job_from_api(
    input_source: str, *, profile: str | None, workspace_dir: str | None
) -> dict[str, Any] | None:
  """Downloads job JSON from Databricks API."""
  if not input_source.isdigit() or not profile:
    return None

  if WorkspaceClient is None:
    logging.error("WorkspaceClient not available (databricks-sdk missing)")
    sys.exit(1)

  try:
    logging.info("Fetching job %s from Databricks API...", input_source)
    w = WorkspaceClient(profile=profile)  # pyrefly: ignore[bad-instantiation]
    job_json = w.api_client.do(
        method="GET",
        path="/api/2.1/jobs/get",
        query={"job_id": input_source},
    )

    if job_json and workspace_dir:
      _save_job_json(job_json, input_source, workspace_dir)

    return job_json
  except Exception as e:  # pylint: disable=broad-except
    # Catching all exceptions to ensure CLI fails gracefully with
    # a clean error message regardless of the specific API failure mode
    # (network, auth, not found etc.).
    logging.exception("Failed to fetch job from Databricks API: %s", e)
    sys.exit(1)


def _load_job(args: argparse.Namespace) -> dict[str, Any] | None:
  """Loads job JSON from file, workspace, or API."""
  input_source = args.input_source

  job_json = _load_job_from_file(input_source)
  if job_json is not None:
    return job_json

  workspace_dir = _resolve_workspace_dir(
      account_file=args.account_file,
      environment=args.environment,
      profile=args.profile,
      workspace_name=args.workspace_name,
  )
  if workspace_dir:
    job_json = _load_job_from_workspace(input_source, workspace_dir)
    if job_json is not None:
      return job_json

  return _download_job_from_api(
      input_source, profile=args.profile, workspace_dir=workspace_dir
  )


def main() -> None:
  logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

  parser = argparse.ArgumentParser(
      description="Generate Airflow DAG structure skeleton."
  )
  parser.add_argument(
      "input_source",
      type=str,
      help=(
          "Path to the Databricks Job JSON file, or a numeric "
          "Databricks Job ID."
      ),
  )
  parser.add_argument(
      "--account-file",
      type=str,
      help="Path to databricks-account.json file.",
  )
  parser.add_argument(
      "--environment",
      type=str,
      help="Target environment (e.g. production)",
  )
  parser.add_argument(
      "--profile",
      type=str,
      help="Databricks CLI profile to use (enables dynamic job download).",
  )
  parser.add_argument(
      "--workspace-name",
      type=str,
      help="Workspace name as defined in databricks-account.json.",
  )
  parser.add_argument(
      "--output-file",
      type=str,
      help=(
          "Path to save the generated skeleton JSON. Prints to "
          "stdout if omitted."
      ),
  )
  args = parser.parse_args()

  job_json = _load_job(args)

  if job_json is None:
    logging.error(
        "Could not find or load job source for '%s'.\n"
        "Please provide a valid file path or specify environment/profile "
        "to search or download.",
        args.input_source,
    )
    sys.exit(1)

  try:
    skeleton = generate_dag_skeleton_lib.generate_skeleton(job_json)
  except ValueError as e:
    logging.exception("Graph validation failed: %s", e)
    sys.exit(1)

  # Serialize using dataclasses.asdict()
  output_str = json.dumps(dataclasses.asdict(skeleton), indent=2)
  if args.output_file:
    with open(args.output_file, "w", encoding="utf-8") as f:
      f.write(output_str)
  else:
    print(output_str)


def entrypoint() -> None:
  """Entrypoint for the CLI."""
  main()


if __name__ == "__main__":
  entrypoint()
