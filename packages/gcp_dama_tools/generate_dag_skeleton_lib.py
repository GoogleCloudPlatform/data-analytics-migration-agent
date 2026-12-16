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

"""Library for generating Airflow DAG structure skeleton from Databricks Job JSON."""

from __future__ import annotations

import dataclasses
import enum
from typing import Any

from . import cron_converter
from . import dependency_graph


class TaskType(enum.StrEnum):
  NOTEBOOK_TASK = enum.auto()
  SPARK_PYTHON_TASK = enum.auto()
  SPARK_JAR_TASK = enum.auto()
  SQL_TASK = enum.auto()
  RUN_JOB_TASK = enum.auto()
  UNKNOWN_TASK = enum.auto()


class RunIf(enum.StrEnum):
  ALL_SUCCESS = enum.auto()
  AT_LEAST_ONE_SUCCESS = enum.auto()
  NONE_FAILED = enum.auto()
  ALL_DONE = enum.auto()
  AT_LEAST_ONE_FAILED = enum.auto()
  ALL_FAILED = enum.auto()


class TriggerRule(enum.StrEnum):
  ALL_SUCCESS = enum.auto()
  ONE_SUCCESS = enum.auto()
  NONE_FAILED = enum.auto()
  ALL_DONE = enum.auto()
  ONE_FAILED = enum.auto()
  ALL_FAILED = enum.auto()


@dataclasses.dataclass(frozen=True)
class SkeletonTask:
  """Represents a simplified task structure for Airflow DAG skeleton."""

  task_id: dependency_graph.SanitizedTaskId
  original_task_key: dependency_graph.OriginalTaskKey
  task_type: TaskType
  source_path: str | None
  trigger_rule: TriggerRule | None = None
  base_parameters: dict[str, Any] | None = None
  arguments: list[str] | None = None


@dataclasses.dataclass(frozen=True)
class DagsSkeleton:
  """Represents a topological Airflow DAG skeleton structure."""

  dag_id: dependency_graph.SanitizedDagId
  original_job_name: str
  schedule_placeholder: str | None
  timezone: str
  tasks: list[SkeletonTask]
  dependency_bitshifts: list[str]
  job_parameters: dict[str, Any] | None = None


_RUN_IF_TO_TRIGGER_RULE = {
    RunIf.ALL_SUCCESS: TriggerRule.ALL_SUCCESS,
    RunIf.AT_LEAST_ONE_SUCCESS: TriggerRule.ONE_SUCCESS,
    RunIf.NONE_FAILED: TriggerRule.NONE_FAILED,
    RunIf.ALL_DONE: TriggerRule.ALL_DONE,
    RunIf.AT_LEAST_ONE_FAILED: TriggerRule.ONE_FAILED,
    RunIf.ALL_FAILED: TriggerRule.ALL_FAILED,
}


def _extract_task_type_and_path(
    task: dict[str, Any],
) -> tuple[TaskType, str | None]:
  """Extracts the task type and its source path from a task definition."""
  match task:
    case {"notebook_task": dict() as details}:
      return TaskType.NOTEBOOK_TASK, details.get("notebook_path")
    case {"spark_python_task": dict() as details}:
      return TaskType.SPARK_PYTHON_TASK, details.get("python_file")
    case {"spark_jar_task": _}:
      return TaskType.SPARK_JAR_TASK, None
    case {"sql_task": _}:
      return TaskType.SQL_TASK, None
    case {"run_job_task": _}:
      return TaskType.RUN_JOB_TASK, None
    case _:
      return TaskType.UNKNOWN_TASK, None


def _extract_trigger_rule(task: dict[str, Any]) -> TriggerRule | None:
  """Maps the Databricks run_if condition to an Airflow trigger rule."""
  run_if_val_str = task.get("run_if", "ALL_SUCCESS")
  try:
    run_if_val = RunIf(run_if_val_str.lower())
  except ValueError as exc:
    raise ValueError(
        f"Invalid Databricks run_if condition: '{run_if_val_str}'"
    ) from exc

  mapped_trigger_rule = _RUN_IF_TO_TRIGGER_RULE[run_if_val]
  return (
      mapped_trigger_rule
      if mapped_trigger_rule != TriggerRule.ALL_SUCCESS
      else None
  )


def _extract_task_parameters(
    task: dict[str, Any], task_type: TaskType
) -> tuple[dict[str, Any] | None, list[str] | None]:
  """Extracts base parameters or arguments for a specific task type."""
  task_details = task.get(task_type)
  if not isinstance(task_details, dict):
    return None, None

  if "base_parameters" in task_details:
    return task_details.get("base_parameters"), None

  parameters = task_details.get("parameters")
  if isinstance(parameters, dict):
    return parameters, None
  if isinstance(parameters, list):
    return None, parameters

  return None, None


def _build_skeleton_tasks(
    tasks: list[dict[str, Any]], graph: dependency_graph.DependencyGraph
) -> list[SkeletonTask]:
  """Constructs structural skeleton tasks from raw task definitions."""
  skeleton_tasks: list[SkeletonTask] = []
  for task in tasks:
    original_key = dependency_graph.OriginalTaskKey(task["task_key"])
    sanitized_id: dependency_graph.SanitizedTaskId = graph.sanitized_id_map[
        original_key
    ]
    task_type, source_path = _extract_task_type_and_path(task)
    trigger_rule: TriggerRule | None = _extract_trigger_rule(task)
    base_parameters, arguments = _extract_task_parameters(task, task_type)

    skeleton_tasks.append(
        SkeletonTask(
            task_id=sanitized_id,
            original_task_key=original_key,
            task_type=task_type,
            source_path=source_path,
            trigger_rule=trigger_rule,
            base_parameters=base_parameters,
            arguments=arguments,
        )
    )
  return skeleton_tasks


def _extract_job_parameters(settings: dict[str, Any]) -> dict[str, Any] | None:
  """Extracts job-level parameters from the settings dictionary."""
  raw_params: dict[str, Any] | list[dict[str, Any]] | None = settings.get(
      "parameters"
  )
  if isinstance(raw_params, dict):
    return raw_params or None
  if isinstance(raw_params, list):
    extracted: dict[str, Any] = {
        p["name"]: p.get("default", "")
        for p in raw_params
        if isinstance(p, dict) and "name" in p
    }
    return extracted or None
  return None


def _resolve_schedule_and_timezone(
    settings: dict[str, Any],
) -> tuple[str | None, str]:
  """Resolves the Quartz cron expression to standard UNIX cron and extracts timezone."""
  schedule_info: dict[str, Any] = settings.get("schedule", {})
  quartz_cron: str | None = schedule_info.get("quartz_cron_expression")
  timezone: str = schedule_info.get("timezone_id", "UTC")

  schedule_placeholder: str | None = None
  if quartz_cron:
    try:
      schedule_placeholder = cron_converter.convert_quartz_to_unix(
          cron_converter.QuartzCronStr(quartz_cron)
      )
    except ValueError as e:
      raise ValueError(
          f"Failed to translate Quartz cron expression '{quartz_cron}': {e}"
      ) from e

  return schedule_placeholder, timezone


def generate_skeleton(job_json: dict[str, Any]) -> DagsSkeleton:
  """Translates Databricks Job JSON to a sanitized Airflow DagsSkeleton.

  Args:
    job_json: The raw Databricks Job JSON definition.

  Returns:
    A populated DagsSkeleton instance representing the job structure.

  Raises:
    ValueError: If the job JSON is missing required fields or has invalid
      structures (like circular dependencies).
  """
  settings: dict[str, Any] = job_json.get("settings", {})
  job_name: str | None = settings.get("name")
  if not job_name:
    raise ValueError("Job JSON is missing settings.name")

  tasks: list[dict[str, Any]] = settings.get("tasks", [])
  if not tasks:
    raise ValueError("Job JSON is missing tasks definition.")

  dag_id = dependency_graph.SanitizedDagId(
      dependency_graph.sanitize_id(job_name)
  )

  # Build graph, check for cycles, and get bitshifts
  graph: dependency_graph.DependencyGraph = dependency_graph.DependencyGraph(
      tasks
  )
  if graph.detect_cycle():
    raise ValueError("Circular dependency detected in task relationships.")

  bitshift_lines = graph.generate_bitshifts()

  skeleton_tasks = _build_skeleton_tasks(tasks, graph)
  job_parameters = _extract_job_parameters(settings)
  schedule_placeholder, timezone = _resolve_schedule_and_timezone(settings)

  return DagsSkeleton(
      dag_id=dag_id,
      original_job_name=job_name,
      schedule_placeholder=schedule_placeholder,
      timezone=timezone,
      tasks=skeleton_tasks,
      dependency_bitshifts=bitshift_lines,
      job_parameters=job_parameters,
  )
