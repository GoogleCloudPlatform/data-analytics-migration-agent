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

"""Prints a job's table lineage from the code lineage graph of a dbx-dump.

The graph (`<account_dir>/lineage/`) is built or refreshed first, offline.
Tables are Unity Catalog `catalog.schema.table` or Hive Metastore
`hive_metastore.db.table` names, or storage path URIs.
"""

from __future__ import annotations

import argparse
import json
import pathlib
import sys
from typing import TypedDict

import pydantic

from . import environments_config
from . import environments_utils


class TaskLineageOutput(TypedDict):
  input_tables: list[str]
  output_tables: list[str]
  notebook_path: str | None


class LineageResultOutput(TypedDict):
  job_id: str
  all_tables: list[str]
  tasks: dict[str, TaskLineageOutput]


def _compile_graph_lineage(
    graph: environments_utils.LineageGraph,
    job_id: str,
    workspace_id: str | None,
) -> LineageResultOutput:
  """Projects a job of `lineage_graph.json` onto the API's result.

  Args:
    graph: The `lineage_graph.json` contents.
    job_id: The Databricks job ID.
    workspace_id: Selected workspace ID, or `None` when no workspace filter is
      set.

  Returns:
    The tables of each task of the job; empty if the graph has no lineage for
    it.

  Raises:
    ValueError: If the job ID is in several workspaces and none is selected.
  """
  jobs, tables = graph["jobs"], graph["tables"]
  # A job's key is its ID, or its node ID when two workspaces share the ID.
  matches = sorted(
      k for k in jobs if k == job_id or k.endswith(f"/job:{job_id}")
  )
  if workspace_id is not None:
    matches = [k for k in matches if jobs[k]["workspace_id"] == workspace_id]
  if len(matches) > 1:
    raise ValueError(
        f"Job {job_id} is in several workspaces: {matches}; pass"
        " --workspace-name"
    )
  tasks: dict[str, TaskLineageOutput] = {}
  all_tables: set[str] = set()
  for task_key, task in (jobs[matches[0]]["tasks"] if matches else {}).items():
    reads = sorted(
        environments_utils.lineage_table_name(tables[t]) for t in task["reads"]
    )
    writes = sorted(
        environments_utils.lineage_table_name(tables[t]) for t in task["writes"]
    )
    tasks[task_key] = {
        "input_tables": reads,
        "output_tables": writes,
        "notebook_path": task["notebook_path"],
    }
    all_tables.update(reads, writes)
  if not matches:
    print(f"WARNING: No lineage found for job {job_id}", file=sys.stderr)
  return {"job_id": job_id, "all_tables": sorted(all_tables), "tasks": tasks}


def _parse_args() -> argparse.Namespace:
  """Parses command line arguments."""
  parser = argparse.ArgumentParser(description="Print table lineage of a job.")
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
      help="Databricks CLI profile whose host selects the workspace.",
  )
  parser.add_argument(
      "--workspace-name",
      type=str,
      help="Workspace name as defined in databricks-account.json.",
  )
  parser.add_argument(
      "--job-id",
      type=str,
      required=True,
      help="Databricks Job ID",
  )
  return parser.parse_args()


def main():
  args = _parse_args()

  try:
    if args.account_file:
      account_path = pathlib.Path(args.account_file)
    else:
      env_root = environments_config.resolve_system_root(
          ".", args.environment, technology="databricks"
      )
      account_path = env_root / "databricks-account.json"
    account_path = account_path.resolve()
    workspace_id: str | None = None
    if args.profile or args.workspace_name:
      region, ws_name = environments_utils.detect_workspace(
          str(account_path), args.profile, args.workspace_name
      )
      workspace_id = environments_utils.dumped_workspace_id(
          account_path, region, ws_name
      )
    graph = environments_utils.load_lineage_graph(account_path)
    result = _compile_graph_lineage(graph, args.job_id, workspace_id)
  except (
      FileNotFoundError,
      environments_config.ConfigError,
      pydantic.ValidationError,
      ValueError,
  ) as e:
    print(f"ERROR: {e!r}", file=sys.stderr)
    sys.exit(1)

  print(json.dumps(result, indent=2))


def entrypoint() -> None:
  """Entrypoint for the CLI."""
  main()


if __name__ == "__main__":
  entrypoint()
