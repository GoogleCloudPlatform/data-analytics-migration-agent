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

"""Job/table lineage extraction.

Ported from `databricks_migration/scripts/get_job_table_lineage.py`. The
original took a live `WorkspaceClient` in order to fetch job tasks; here the
job payload is passed in instead, which makes the whole module pure and
testable with no client at all.
"""

from __future__ import annotations

import collections
from collections.abc import Collection, Mapping, Sequence
import dataclasses
import re
from typing import Any

JsonDict = dict[str, Any]


# Databricks does not expose a public REST endpoint for job-level table lineage
# (`/api/2.0/lineage-tracking/job-table-lineages` returns 404, while
# `/api/2.0/lineage-tracking/table-lineage` requires a `table_name`). Unity
# Catalog records table and storage-path lineage for jobs, notebooks, pipelines
# and queries in `system.access.table_lineage`, keyed both by modern
# `entity_metadata` fields and by legacy `entity_type` / `entity_id`. Only
# scalar IDs are projected: `entity_metadata` also carries per-run IDs, which
# would defeat `SELECT DISTINCT` and push the inline `JSON_ARRAY` result past
# its 25 MiB ceiling.
def system_table_lineage_query(workspace_id: str | None = None) -> str:
  """Builds the `system.access.table_lineage` SQL query.

  Args:
    workspace_id: Optional numeric Databricks workspace ID to filter on the
      server. Must consist of ASCII digits when provided.

  Returns:
    The SQL `SELECT DISTINCT` statement for `system.access.table_lineage`.

  Raises:
    ValueError: If `workspace_id` is not None and not all ASCII digits.
  """
  workspace_clause = ""
  if workspace_id is not None:
    if not workspace_id.isascii() or not workspace_id.isdigit():
      raise ValueError(f"invalid workspace id {workspace_id!r}")
    workspace_clause = f"workspace_id = '{workspace_id}' AND "
  return (
      "SELECT DISTINCT entity_type, entity_id, "
      "COALESCE(entity_metadata.job_info.job_id, "
      "CASE WHEN entity_type = 'JOB' THEN entity_id END) AS job_id, "
      "COALESCE(CAST(entity_metadata.notebook_id AS STRING), "
      "CASE WHEN entity_type = 'NOTEBOOK' THEN entity_id END) AS notebook_id, "
      "COALESCE(entity_metadata.dlt_pipeline_info.dlt_pipeline_id, "
      "CASE WHEN entity_type = 'PIPELINE' THEN entity_id END) AS pipeline_id, "
      "COALESCE(entity_metadata.sql_query_id, "
      "CASE WHEN entity_type IN ('DBSQL_QUERY', 'QUERY') THEN entity_id END)"
      " AS sql_query_id, "
      "source_type, source_table_full_name, source_path, "
      "target_type, target_table_full_name, target_path "
      "FROM system.access.table_lineage "
      f"WHERE {workspace_clause}"
      "(source_table_full_name IS NOT NULL OR source_path IS NOT NULL "
      "OR target_table_full_name IS NOT NULL OR target_path IS NOT NULL)"
  )


SYSTEM_TABLE_LINEAGE_QUERY = system_table_lineage_query()

# Columns of `system_table_lineage.jsonl`, in the order they are written.
_RUNTIME_LINEAGE_COLUMNS = (
    "entity_type",
    "entity_id",
    "job_id",
    "notebook_id",
    "pipeline_id",
    "sql_query_id",
    "source_type",
    "source_table_full_name",
    "source_path",
    "target_type",
    "target_table_full_name",
    "target_path",
)
_ENDPOINT_COLUMNS = (
    "source_table_full_name",
    "source_path",
    "target_table_full_name",
    "target_path",
)
# `scheme://user:secret@` with a colon in the userinfo. A bare
# `container@account` authority (abfss, wasbs) has no colon and is kept, and so
# is a numeric `host:port` even when `@` appears later in the path or query.
# The secret may contain `/` (S3 secret keys do) or `?`, but not `@`.
_URI_CREDENTIALS_PATTERN = re.compile(
    r"^([A-Za-z][A-Za-z0-9+.-]*://)[^/@:]*:(?!\d+(?:[/?#]|$))[^@]*@"
)


@dataclasses.dataclass
class TaskLineage:
  """Tables read and written by a single job task."""

  input_tables: set[str] = dataclasses.field(default_factory=set)
  output_tables: set[str] = dataclasses.field(default_factory=set)
  notebook_path: str | None = None


@dataclasses.dataclass
class JobLineage:
  """Aggregated lineage for one job."""

  job_id: str
  all_tables: set[str] = dataclasses.field(default_factory=set)
  tasks: dict[str, TaskLineage] = dataclasses.field(default_factory=dict)

  def to_sorted_dict(self) -> JsonDict:
    """Returns a deterministic, JSON-serialisable representation."""
    return {
        "job_id": self.job_id,
        "all_tables": sorted(self.all_tables),
        "tasks": {
            key: {
                "input_tables": sorted(task.input_tables),
                "output_tables": sorted(task.output_tables),
                "notebook_path": task.notebook_path,
            }
            for key, task in sorted(self.tasks.items())
        },
    }


def tasks_by_key(job_details: Mapping[str, Any]) -> dict[str, JsonDict]:
  """Indexes a job's tasks by task key.

  Args:
    job_details: The payload of `GET /api/2.1/jobs/get`.

  Returns:
    Mapping of task key to task definition; empty if the job has no tasks.
  """
  settings = job_details.get("settings") or {}
  tasks = settings.get("tasks") or []
  indexed: dict[str, JsonDict] = {}
  for task in tasks:
    if isinstance(task, Mapping) and task.get("task_key"):
      indexed[str(task["task_key"])] = dict(task)
  return indexed


def _task_keys(item: Mapping[str, Any]) -> set[str]:
  """Extracts all task keys referenced by a lineage item."""
  keys: set[str] = set()
  if item.get("task_key"):
    keys.add(item["task_key"])
  for job_info in item.get("jobInfos", []) or []:
    if isinstance(job_info, Mapping) and job_info.get("task_key"):
      keys.add(job_info["task_key"])
  return keys


def lineage_direction(item: Mapping[str, Any]) -> str:
  """Returns 'input' or 'output' for a lineage item."""
  if item.get("direction") == "WRITE" or item.get("write"):
    return "output"
  return "input"


def _apply_item(
    item: Mapping[str, Any],
    direction: str,
    job_tasks: Mapping[str, JsonDict],
    result: JobLineage,
) -> None:
  """Folds one lineage item into `result`."""
  table_info = item.get("tableInfo")
  if not isinstance(table_info, Mapping):
    return
  table_name = table_info.get("name")
  if not table_name:
    return

  result.all_tables.add(table_name)

  for task_key in _task_keys(item):
    task_details = job_tasks.get(task_key) or {}
    notebook_task = task_details.get("notebook_task")
    if not isinstance(notebook_task, Mapping):
      continue

    task = result.tasks.setdefault(
        task_key,
        TaskLineage(notebook_path=notebook_task.get("notebook_path")),
    )
    if direction == "input":
      task.input_tables.add(table_name)
    else:
      task.output_tables.add(table_name)


def extract(
    lineage_response: Mapping[str, Any],
    job_tasks: Mapping[str, JsonDict],
    job_id: str,
) -> JobLineage:
  """Compiles a lineage API response into a structured result.

  Args:
    lineage_response: Payload of the job-table-lineages endpoint.
    job_tasks: Output of `tasks_by_key`.
    job_id: The job this lineage belongs to.

  Returns:
    The aggregated lineage.
  """
  result = JobLineage(job_id=job_id)

  for key, direction in (("upstreams", "input"), ("downstreams", "output")):
    for item in lineage_response.get(key) or []:
      if isinstance(item, Mapping):
        _apply_item(item, direction, job_tasks, result)

  for item in lineage_response.get("lineages") or []:
    if isinstance(item, Mapping):
      _apply_item(item, lineage_direction(item), job_tasks, result)

  return result


def _clean_cell(row: Mapping[str, object], column: str) -> str | None:
  """Extracts a non-empty trimmed string from `row[column]`, or None."""
  raw = row.get(column)
  if raw is None:
    return None
  cleaned = str(raw).strip()
  return cleaned or None


def _scrub_uri(uri: str) -> str:
  """Drops inline `user:secret@` credentials, then any query or fragment."""
  without_credentials = _URI_CREDENTIALS_PATTERN.sub(r"\1", uri, count=1)
  return re.split(r"[?#]", without_credentials, maxsplit=1)[0].strip()


def normalize_system_table_lineage_rows(
    rows: Sequence[Mapping[str, object]],
) -> list[dict[str, str | None]]:
  """Shapes `system.access.table_lineage` rows for `system_table_lineage.jsonl`.

  Storage paths can carry SAS tokens (`?sv=...&sig=...`) or inline
  `user:secret@` credentials; both are removed so that no secret is written and
  the same location always yields the same path.

  Args:
    rows: Rows returned by `system_table_lineage_query`.

  Returns:
    One dict per distinct edge with every `_RUNTIME_LINEAGE_COLUMNS` key, values
    trimmed to non-empty strings or None, sorted canonically. Rows with no
    source or target table or path are dropped.
  """
  distinct: set[tuple[str | None, ...]] = set()
  for row in rows:
    cleaned = {
        column: _clean_cell(row, column) for column in _RUNTIME_LINEAGE_COLUMNS
    }
    for column in ("source_path", "target_path"):
      if path := cleaned[column]:
        cleaned[column] = _scrub_uri(path) or None
    if any(cleaned[column] for column in _ENDPOINT_COLUMNS):
      distinct.add(tuple(cleaned.values()))
  return [
      dict(zip(_RUNTIME_LINEAGE_COLUMNS, values))
      for values in sorted(distinct, key=lambda key: [v or "" for v in key])
  ]


def extract_system_table_lineage(
    rows: Sequence[Mapping[str, object]],
    *,
    valid_job_ids: Collection[str] | None = None,
) -> dict[str, set[str]]:
  """Aggregates `system.access.table_lineage` rows into table -> job IDs.

  `system.access.table_lineage` retains historical runs of deleted jobs (and is
  metastore-wide when queried without a `workspace_id` predicate). Passing
  `valid_job_ids` narrows the result to jobs currently present in the workspace
  being dumped without interpolating thousands of IDs into the SQL query text.

  Args:
    rows: Rows returned by `system_table_lineage_query`.
    valid_job_ids: Optional allowlist of job IDs belonging to the workspace.

  Returns:
    Mapping from fully qualified table name (`catalog.schema.table`) to the set
    of job IDs that read from or write to that table.
  """
  allowed = (
      {str(job_id).strip() for job_id in valid_job_ids}
      if valid_job_ids is not None
      else None
  )
  by_table: dict[str, set[str]] = collections.defaultdict(set)
  for row in rows:
    job_id = _clean_cell(row, "job_id")
    if not job_id or (allowed is not None and job_id not in allowed):
      continue
    for column in ("source_table_full_name", "target_table_full_name"):
      if table_name := _clean_cell(row, column):
        by_table[table_name].add(job_id)
  return dict(by_table)
