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

"""Library for cross-environment (Databricks & Composer) SxS validation.

Provides the core operations used by the `cross_env_runner` agent skill script
to verify that a Databricks job migrated to Google Cloud Composer (Airflow) and
BigQuery produces identical data outputs:
  1. Databricks Asset Bundle (DAB) synthesis, deployment, job triggering, run
     status polling, and teardown via the Databricks CLI.
  2. Cloud Composer synchronous `dags test` execution (keeping scheduled DAGs
     paused so unpausing never fires catch-up runs) and CLI helpers via
     `gcloud`.
  3. BQMS Validation tool execution and `results.json` artifact parsing to
     verify row- and column-level data parity between source and target tables.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Iterator, Mapping, MutableMapping, MutableSequence, Sequence
import copy
import dataclasses
import enum
import glob
import itertools
import json
import os
import re
import shutil
import subprocess
from typing import Any, TypeGuard, TypedDict

from absl import logging
import yaml


class DatabricksLifeCycleState(enum.StrEnum):
  """Represents Databricks run lifecycle states."""

  PENDING = "PENDING"
  RUNNING = "RUNNING"
  TERMINATING = "TERMINATING"
  TERMINATED = "TERMINATED"
  SKIPPED = "SKIPPED"
  INTERNAL_ERROR = "INTERNAL_ERROR"
  BLOCKED = "BLOCKED"
  WAITING_FOR_RETRY = "WAITING_FOR_RETRY"
  UNKNOWN = "UNKNOWN"

  @property
  def is_terminal(self) -> bool:
    """Returns True if the run reached a final lifecycle state."""
    return self in _TERMINAL_LIFECYCLE_STATES

  @classmethod
  def from_str(cls, value: str | None) -> DatabricksLifeCycleState:
    """Safely converts a string to DatabricksLifeCycleState with fallback."""
    if value is None:
      return cls.UNKNOWN
    try:
      return cls(value.strip().upper())
    except ValueError:
      return cls.UNKNOWN


_TERMINAL_LIFECYCLE_STATES: frozenset[DatabricksLifeCycleState] = frozenset({
    DatabricksLifeCycleState.TERMINATED,
    DatabricksLifeCycleState.SKIPPED,
    DatabricksLifeCycleState.INTERNAL_ERROR,
})


class DatabricksResultState(enum.StrEnum):
  """Represents the terminal outcome of a Databricks job run (`result_state`).

  In the Databricks Jobs API (`databricks jobs get-run`), run status is split
  into two fields under `state`:
    - `life_cycle_state` (`DatabricksLifeCycleState`): tracks whether execution
      is active (`PENDING`, `RUNNING`) or finished (`TERMINATED`).
    - `result_state` (`DatabricksResultState`): records the final outcome
      (`SUCCESS`, `FAILED`, `TIMEDOUT`, `CANCELED`) and is only populated once
      `life_cycle_state` reaches `TERMINATED` (otherwise `None`).
  """

  SUCCESS = "SUCCESS"
  FAILED = "FAILED"
  TIMEDOUT = "TIMEDOUT"
  CANCELED = "CANCELED"
  MAXIMUM_CONCURRENT_RUNS_REACHED = "MAXIMUM_CONCURRENT_RUNS_REACHED"
  EXCLUDED = "EXCLUDED"
  SUCCESS_WITH_FAILURES = "SUCCESS_WITH_FAILURES"
  UNKNOWN = "UNKNOWN"

  @classmethod
  def from_str(cls, value: str | None) -> DatabricksResultState | None:
    """Safely converts a string to DatabricksResultState with fallback."""
    if value is None:
      return None
    try:
      return cls(value.strip().upper())
    except ValueError:
      return cls.UNKNOWN


@dataclasses.dataclass(frozen=True)
class DatabricksRunStatus:
  """Represents the execution status of a Databricks Job Run.

  Attributes:
    life_cycle_state: Lifecycle state of the run.
    result_state: Result state of the run, or None if still running.
    state_message: Optional status message returned by Databricks.
    run_page_url: Optional URL to the Databricks run page.
  """

  life_cycle_state: DatabricksLifeCycleState
  result_state: DatabricksResultState | None = None
  state_message: str | None = None
  run_page_url: str | None = None

  @property
  def is_completed(self) -> bool:
    """Returns True if the run has reached a terminal life cycle state."""
    return self.life_cycle_state.is_terminal

  @property
  def is_success(self) -> bool:
    """Returns True if the run completed successfully."""
    return (
        self.life_cycle_state == DatabricksLifeCycleState.TERMINATED
        and self.result_state == DatabricksResultState.SUCCESS
    )


# The job name is also the bundle resource key passed directly after
# `databricks bundle run` (without `--`, because `bundle run` executes words
# after `--` as a local command), so `clean_job_definition` keeps only ASCII
# letters, digits and underscores, never starts with a digit, and replaces
# all-underscore names with `migrated_job`.
_BUNDLE_KEY_UNSAFE_CHAR_REGEX: re.Pattern[str] = re.compile(r"[^A-Za-z0-9_]")
_BUNDLE_KEY_REGEX: re.Pattern[str] = re.compile(
    r"[A-Za-z][A-Za-z0-9_]*|_+[A-Za-z0-9][A-Za-z0-9_]*"
)


def _bundle_command(
    subcommand: str,
    *args: str,
    databricks_env: str,
    databricks_profile: str,
    extra_flags: Sequence[str] = (),
) -> list[str]:
  """Returns a `databricks bundle` argv for the target env and profile."""
  return [
      "databricks",
      "bundle",
      subcommand,
      *args,
      "-t",
      databricks_env,
      f"--profile={databricks_profile}",
      *extra_flags,
  ]


def deploy_databricks_bundle(
    *,
    bundle_dir: str,
    databricks_env: str,
    databricks_profile: str,
) -> None:
  """Deploys the generated Databricks Asset Bundle.

  Args:
    bundle_dir: Directory containing the bundle configuration.
    databricks_env: Target Databricks environment name.
    databricks_profile: Databricks CLI authentication profile to use.

  Raises:
    subprocess.CalledProcessError: If bundle deployment command fails.
  """
  logging.info(
      "Deploying Databricks Bundle to environment: %s using profile: %s...",
      databricks_env,
      databricks_profile,
  )
  command: list[str] = _bundle_command(
      "deploy",
      databricks_env=databricks_env,
      databricks_profile=databricks_profile,
  )
  subprocess.check_call(command, cwd=bundle_dir)
  logging.info("Databricks Bundle deployment successful.")


def destroy_databricks_bundle(
    *,
    bundle_dir: str,
    databricks_env: str,
    databricks_profile: str,
) -> None:
  """Destroys the deployed Databricks Asset Bundle and its resources.

  Args:
    bundle_dir: Directory containing the bundle configuration.
    databricks_env: Target Databricks environment name.
    databricks_profile: Databricks CLI authentication profile to use.

  Raises:
    subprocess.CalledProcessError: If bundle destroy command fails.
  """
  logging.info(
      "Destroying Databricks Bundle in environment: %s using profile: %s...",
      databricks_env,
      databricks_profile,
  )
  command: list[str] = _bundle_command(
      "destroy",
      databricks_env=databricks_env,
      databricks_profile=databricks_profile,
      extra_flags=("--auto-approve",),
  )
  subprocess.check_call(command, cwd=bundle_dir)
  logging.info("Databricks Bundle destroyed.")


def trigger_databricks_job(
    *,
    bundle_dir: str,
    job_name: str,
    databricks_env: str,
    databricks_profile: str,
) -> str | None:
  """Triggers the deployed Databricks job.

  Args:
    bundle_dir: Directory containing the bundle configuration.
    job_name: Bundle resource key of the job, as returned by
      `clean_job_definition`.
    databricks_env: Target Databricks environment name.
    databricks_profile: Databricks CLI authentication profile to use.

  Returns:
    The Databricks Run ID, or None if triggering or parsing fails.

  Raises:
    ValueError: If `job_name` is not a key that `clean_job_definition` returns.
  """
  # The key directly follows `run` without a `--` separator, because
  # `databricks bundle run` runs any words after `--` as a local command, so
  # only keys that `clean_job_definition` returns are accepted.
  if not _BUNDLE_KEY_REGEX.fullmatch(job_name):
    raise ValueError(f"Invalid Databricks bundle job key: {job_name!r}")
  logging.info(
      "Triggering Databricks Job '%s' in '%s' using profile '%s'...",
      job_name,
      databricks_env,
      databricks_profile,
  )
  command: list[str] = _bundle_command(
      "run",
      job_name,
      databricks_env=databricks_env,
      databricks_profile=databricks_profile,
      extra_flags=("-o", "json"),
  )
  try:
    output: str = subprocess.check_output(command, cwd=bundle_dir, text=True)
  except subprocess.CalledProcessError:
    logging.exception("Failed to trigger Databricks job.")
    return None

  try:
    run_response: DatabricksRunResponse = json.loads(output)
  except json.JSONDecodeError as err:
    logging.error("Failed to parse Databricks bundle run output: %r", err)
    return None

  if not isinstance(run_response, dict):
    logging.error(
        "Expected JSON dictionary in Databricks run response: %s", output
    )
    return None

  run_id_val: str | int | None = run_response.get("run_id")
  if run_id_val is None:
    logging.error("No run_id returned in Databricks run response: %s", output)
    return None

  run_id: str = str(run_id_val)
  logging.info("Databricks Run ID: %s", run_id)
  return run_id


class DatabricksRunResponse(TypedDict, total=False):
  """Represents Databricks bundle run JSON response."""

  run_id: str | int


class DatabricksRunState(TypedDict, total=False):
  """Represents the state block in Databricks run status response."""

  life_cycle_state: str
  result_state: str
  state_message: str


class DatabricksRunStatusResponse(TypedDict, total=False):
  """Represents Databricks run get JSON response."""

  state: DatabricksRunState
  run_page_url: str


class JobParameter(TypedDict, total=False):
  """Represents a top-level Databricks job parameter definition."""

  name: str
  default: str


class TaskDefinition(TypedDict, total=False):
  """Represents a Databricks job task definition."""

  task_key: str
  base_parameters: dict[str, str]
  parameters: dict[str, str]


class JobSettings(TypedDict, total=False):
  """Represents the settings block of a Databricks job definition."""

  name: str
  parameters: list[JobParameter]
  tasks: list[TaskDefinition]


class JobDefinition(TypedDict, total=False):
  """Represents a Databricks job JSON payload."""

  name: str
  settings: JobSettings
  parameters: list[JobParameter]
  tasks: list[TaskDefinition]


def get_databricks_status(
    *,
    run_id: str,
    databricks_profile: str,
) -> DatabricksRunStatus:
  """Retrieves the current execution status of a Databricks run.

  Args:
    run_id: Databricks Job Run ID.
    databricks_profile: Databricks CLI profile to use.

  Returns:
    A DatabricksRunStatus representing current state.

  Raises:
    ValueError: If `run_id` is empty or starts with `-`.
  """
  if not run_id or run_id.startswith("-"):
    raise ValueError(f"Invalid Databricks run ID: {run_id!r}")
  cmd: list[str] = [
      "databricks",
      "jobs",
      "get-run",
      f"--profile={databricks_profile}",
      "--output",
      "json",
      "--",
      run_id,
  ]
  result: subprocess.CompletedProcess[str] = subprocess.run(
      cmd,
      text=True,
      capture_output=True,
      check=False,
  )
  if result.returncode != 0:
    logging.error(
        "Failed to get Databricks status (exit code %d): %s",
        result.returncode,
        result.stderr.strip() or result.stdout.strip(),
    )
    return DatabricksRunStatus(
        life_cycle_state=DatabricksLifeCycleState.UNKNOWN,
        result_state=None,
    )

  output: str = result.stdout

  try:
    status_response: DatabricksRunStatusResponse = json.loads(output)
  except json.JSONDecodeError as err:
    logging.error("Failed to parse Databricks status output: %r", err)
    return DatabricksRunStatus(
        life_cycle_state=DatabricksLifeCycleState.UNKNOWN,
        result_state=None,
    )

  if not isinstance(status_response, dict):
    logging.error(
        "Expected JSON dictionary in Databricks status response: %s", output
    )
    return DatabricksRunStatus(
        life_cycle_state=DatabricksLifeCycleState.UNKNOWN,
        result_state=None,
    )

  state_data: DatabricksRunState = status_response.get(
      "state", DatabricksRunState()
  )
  state_message: object = state_data.get("state_message")
  run_page_url: object = status_response.get("run_page_url")
  return DatabricksRunStatus(
      life_cycle_state=DatabricksLifeCycleState.from_str(
          state_data.get("life_cycle_state")
      ),
      result_state=DatabricksResultState.from_str(
          state_data.get("result_state")
      ),
      state_message=state_message if isinstance(state_message, str) else None,
      run_page_url=run_page_url if isinstance(run_page_url, str) else None,
  )


@dataclasses.dataclass(frozen=True)
class CatalogParameter:
  """A catalog parameter rewritten by `apply_catalog_suffix`.

  Attributes:
    location: Where the parameter is defined, e.g. `parameters` (job level) or
      `tasks[t1].notebook_task.base_parameters`.
    name: Parameter name.
    value: Parameter value after suffixing.
  """

  location: str
  name: str
  value: str


# Exact Databricks dynamic value reference to a top-level job parameter.
_JOB_PARAM_REF_REGEX: re.Pattern[str] = re.compile(
    r"\{\{\s*job\.parameters\.([^{}\s]+)\s*\}\}"
)


def _is_suffixed_job_param_ref(
    value: str, suffixed_job_params: Collection[str]
) -> bool:
  """Returns True when `value` references an already-suffixed job parameter."""
  if not suffixed_job_params:
    return False
  match: re.Match[str] | None = _JOB_PARAM_REF_REGEX.fullmatch(value)
  return bool(match and match.group(1) in suffixed_job_params)


def _apply_catalog_suffix_to_parameter_map(
    params: MutableMapping[str, Any],
    suffix: str,
    location: str,
    suffixed_job_params: Collection[str] = (),
) -> list[CatalogParameter]:
  """Appends suffix to non-blank values whose keys contain 'catalog'."""
  rewritten: list[CatalogParameter] = []
  for key, val in params.items():
    if (
        isinstance(val, str)
        and val.strip()
        and "catalog" in key.lower()
        and not _is_suffixed_job_param_ref(val, suffixed_job_params)
    ):
      params[key] = val + suffix
      rewritten.append(CatalogParameter(location, key, params[key]))
  return rewritten


# A command-line style parameter: `-<name>` or `--<name>`, optionally followed
# by `=<value>`, or `<name>=<value>`. Names are plain identifiers, so Spark
# settings, URIs and URLs that contain `catalog=` never match.
_LIST_PARAMETER_REGEX: re.Pattern[str] = re.compile(
    r"(?P<flag>--?)?(?P<name>[A-Za-z0-9_][A-Za-z0-9_-]*)(?:=(?P<value>.*))?",
    re.DOTALL,
)


def _apply_catalog_suffix_to_parameter_list(
    params: MutableSequence[Any],
    suffix: str,
    location: str,
    suffixed_job_params: Collection[str] = (),
) -> list[CatalogParameter]:
  """Appends suffix to catalog values in a command-line style parameter list."""
  rewritten: list[CatalogParameter] = []
  index: int = 0
  while index < len(params):
    entry_index: int = index
    entry: Any = params[index]
    index += 1
    match: re.Match[str] | None = (
        _LIST_PARAMETER_REGEX.fullmatch(entry)
        if isinstance(entry, str)
        else None
    )
    if not match or "catalog" not in match.group("name").lower():
      continue
    value: str | None = match.group("value")
    if value is not None:
      # The value ends the entry, so suffixing the entry suffixes the value.
      if value.strip() and not _is_suffixed_job_param_ref(
          value, suffixed_job_params
      ):
        params[entry_index] = entry + suffix
        rewritten.append(
            CatalogParameter(location, match.group("name"), value + suffix)
        )
      continue
    if (
        not match.group("flag")
        or index >= len(params)
        or not isinstance(params[index], str)
    ):
      continue
    next_entry: str = params[index]
    # A value starting with `-` is the next flag, not a catalog.
    if not next_entry.strip() or next_entry.startswith("-"):
      continue
    if not _is_suffixed_job_param_ref(next_entry, suffixed_job_params):
      params[index] = next_entry + suffix
      rewritten.append(
          CatalogParameter(location, match.group("name"), params[index])
      )
    index += 1
  return rewritten


# Task fields holding `{name: value}` parameter maps and command-line style
# parameter lists; `parameters` is a map in some task types and a list in
# others.
_PARAMETER_MAP_FIELDS: frozenset[str] = frozenset({
    "base_parameters",
    "job_parameters",
    "named_parameters",
    "notebook_params",
    "parameters",
    "python_named_params",
    "sql_params",
})
_PARAMETER_LIST_FIELDS: frozenset[str] = frozenset({
    "jar_params",
    "parameters",
    "python_params",
    "spark_submit_params",
})


def _apply_catalog_suffix_to_task(
    task: MutableMapping[str, Any],
    suffix: str,
    location: str,
    suffixed_job_params: Collection[str] = (),
) -> list[CatalogParameter]:
  """Appends validation suffix to catalog parameters within a task."""
  containers: list[tuple[str, MutableMapping[str, Any]]] = [
      (location, task)
  ] + [
      (f"{location}.{key}", val)
      for key, val in task.items()
      if isinstance(val, MutableMapping)
  ]
  rewritten: list[CatalogParameter] = []
  for container_location, container in containers:
    for field, params in container.items():
      field_location: str = f"{container_location}.{field}"
      if field in _PARAMETER_MAP_FIELDS and isinstance(params, MutableMapping):
        rewritten.extend(
            _apply_catalog_suffix_to_parameter_map(
                params, suffix, field_location, suffixed_job_params
            )
        )
      elif field in _PARAMETER_LIST_FIELDS and isinstance(
          params, MutableSequence
      ):
        rewritten.extend(
            _apply_catalog_suffix_to_parameter_list(
                params, suffix, field_location, suffixed_job_params
            )
        )

  dbt_task: object = task.get("dbt_task")
  if (
      isinstance(dbt_task, MutableMapping)
      and (catalog := _non_blank_str(dbt_task, "catalog"))
      and not _is_suffixed_job_param_ref(catalog, suffixed_job_params)
  ):
    dbt_task["catalog"] = catalog + suffix
    rewritten.append(
        CatalogParameter(f"{location}.dbt_task", "catalog", dbt_task["catalog"])
    )
  return rewritten


def _apply_catalog_suffix_to_job_parameters(
    parameters: Sequence[JobParameter | MutableMapping[str, Any]], suffix: str
) -> list[CatalogParameter]:
  """Appends validation suffix to job-level parameter definitions."""
  rewritten: list[CatalogParameter] = []
  for param in parameters:
    name: str = str(param.get("name", ""))
    default: str | None = param.get("default")
    if (
        isinstance(default, str)
        and default.strip()
        and "catalog" in name.lower()
    ):
      suffixed: str = default + suffix
      param["default"] = suffixed
      rewritten.append(CatalogParameter("parameters", name, suffixed))
  return rewritten


def _iter_tasks(
    job_definition: Mapping[str, Any],
) -> Iterator[tuple[str, MutableMapping[str, Any]]]:
  """Yields (location, task) for each task and its nested for_each tasks."""
  tasks: object = job_definition.get("tasks")
  if not isinstance(tasks, list):
    return
  for index, task in enumerate(tasks):
    if not isinstance(task, MutableMapping):
      continue
    task_key: str = str(task.get("task_key") or index)
    location: str = f"tasks[{task_key}]"
    nested_task: object = task
    while isinstance(nested_task, MutableMapping):
      yield location, nested_task
      for_each_task: object = nested_task.get("for_each_task")
      nested_task = (
          for_each_task.get("task")
          if isinstance(for_each_task, Mapping)
          else None
      )
      location += ".for_each_task.task"


def apply_catalog_suffix(
    job_definition: JobSettings | MutableMapping[str, Any], suffix: str
) -> list[CatalogParameter]:
  """Appends validation suffix in-place to any parameter related to catalogs.

  Rewrites the parameters whose name contains `catalog`: job parameters,
  parameter maps and `--<name> <value>`, `--<name>=<value>` or `<name>=<value>`
  entries (also with a single `-`) of parameter lists in every task (including
  tasks nested in `for_each_task`), and `dbt_task.catalog`. Exact
  `{{job.parameters.<name>}}` references to job parameters already suffixed
  above are left unchanged so they are not suffixed twice. Blank values,
  catalog names hard-coded in notebook code, and parameters such as schemas or
  paths are not rewritten.

  Args:
    job_definition: The Databricks job definition mapping to modify in-place.
    suffix: The suffix string to append to catalog names.

  Returns:
    The rewritten catalog parameters, in job order; empty if `suffix` is empty.
  """
  if not suffix:
    return []

  rewritten: list[CatalogParameter] = []
  parameters: list[JobParameter] | None = job_definition.get("parameters")
  if isinstance(parameters, list):
    rewritten.extend(
        _apply_catalog_suffix_to_job_parameters(parameters, suffix)
    )

  suffixed_job_params: frozenset[str] = frozenset(p.name for p in rewritten)
  for location, task in _iter_tasks(job_definition):
    rewritten.extend(
        _apply_catalog_suffix_to_task(
            task, suffix, location, suffixed_job_params
        )
    )
  return rewritten


def _remove_keys(
    mapping: MutableMapping[str, Any], keys: Iterable[str]
) -> None:
  """Removes specified keys in-place from mapping if present."""
  for key in keys:
    mapping.pop(key, None)


# Keys stripped from the job before deployment: workspace-specific metadata,
# and settings that would make the deployed copy start runs on its own
# (`schedule`, `trigger`, `triggers`, `continuous`), alert the job's recipients
# (notifications) or run as another identity (`run_as`). A denylist is used
# instead of an allowlist so bundle deployment preserves all other job settings
# (e.g. clusters, tags).
_UNSUPPORTED_JOB_KEYS: frozenset[str] = frozenset({
    "job_id",
    "creator_user_name",
    "created_time",
    "run_as_user_name",
    "run_as_owner",
    "schedule",
    "trigger",
    "triggers",
    "continuous",
    "email_notifications",
    "webhook_notifications",
    "notification_settings",
    "run_as",
})

# Notification settings stripped from every task, including nested tasks.
_UNSUPPORTED_TASK_KEYS: frozenset[str] = frozenset({
    "email_notifications",
    "webhook_notifications",
    "notification_settings",
})


def _disable_task_subscriptions(task: MutableMapping[str, Any]) -> None:
  """Removes and pauses nested subscriptions on SQL and dashboard tasks."""
  sql_task: object = task.get("sql_task")
  if isinstance(sql_task, MutableMapping):
    for section_key in ("alert", "dashboard"):
      section: object = sql_task.get(section_key)
      if isinstance(section, MutableMapping):
        # Removing `subscriptions` alone falls back to the alert's or
        # dashboard's built-in subscribers unless `pause_subscriptions` is set.
        section.pop("subscriptions", None)
        section["pause_subscriptions"] = True

  dashboard_task: object = task.get("dashboard_task")
  if isinstance(dashboard_task, MutableMapping):
    dashboard_task.pop("subscription", None)


def clean_job_definition(
    raw_job_definition: JobDefinition | Mapping[str, Any],
) -> tuple[str, dict[str, Any]]:
  """Unwraps settings, removes non-portable keys, and normalizes job name.

  Also strips notification settings, disables nested `sql_task` alert/dashboard
  subscriptions (`pause_subscriptions=True`) and `dashboard_task.subscription`.
  The job name keeps only ASCII letters, digits and underscores and does not
  start with a digit, since it is also the bundle resource key.

  Args:
    raw_job_definition: The raw Databricks job JSON mapping; left unchanged.

  Returns:
    A tuple of (sanitized_job_name, cleaned_job_definition).
  """
  settings: JobSettings | None = raw_job_definition.get("settings")
  job_definition: dict[str, Any] = copy.deepcopy(
      dict(settings)
      if isinstance(settings, Mapping)
      else dict(raw_job_definition)
  )

  _remove_keys(job_definition, _UNSUPPORTED_JOB_KEYS)
  for _, task in _iter_tasks(job_definition):
    _remove_keys(task, _UNSUPPORTED_TASK_KEYS)
    _disable_task_subscriptions(task)

  job_name: str = _BUNDLE_KEY_UNSAFE_CHAR_REGEX.sub(
      "_", str(job_definition.get("name") or "")
  )
  if not job_name.strip("_"):
    job_name = "migrated_job"
  elif job_name[0].isdigit():
    job_name = f"job_{job_name}"
  job_definition["name"] = job_name

  return job_name, job_definition


_BUNDLE_WORKSPACE_ROOT: str = (
    "/Workspace/Users/${workspace.current_user.userName}"
    "/.bundle/${bundle.name}/${bundle.target}"
)


def build_bundle_config(
    *,
    job_name: str,
    job_definition: JobSettings | Mapping[str, Any],
    notebooks_dir: str,
    databricks_environment: str,
    workspace_host: str,
) -> dict[str, Any]:
  """Constructs the Databricks Asset Bundle configuration dictionary.

  Args:
    job_name: Sanitized name of the job.
    job_definition: Cleaned job definition mapping.
    notebooks_dir: Path to the directory containing notebooks to sync.
    databricks_environment: Target Databricks environment name.
    workspace_host: Workspace host that every bundle target is pinned to.

  Returns:
    A dictionary representing the databricks.yml bundle structure.
  """
  return {
      "bundle": {"name": f"{job_name}_migration_bundle"},
      "workspace": {"host": workspace_host},
      "sync": {
          "paths": [{
              "src": notebooks_dir,
              "dst": f"{_BUNDLE_WORKSPACE_ROOT}/notebooks",
          }]
      },
      "resources": {"jobs": {job_name: job_definition}},
      # Development mode pauses schedules and triggers. Both targets set it,
      # since "default" replaces the first entry when databricks_environment
      # is "default".
      "targets": {
          databricks_environment: {
              "mode": "development",
              "workspace": {"root_path": _BUNDLE_WORKSPACE_ROOT},
          },
          "default": {
              "mode": "development",
              "workspace": {"root_path": _BUNDLE_WORKSPACE_ROOT},
          },
      },
  }


@dataclasses.dataclass(frozen=True)
class GeneratedBundle:
  """A Databricks Asset Bundle written by `generate_bundle`.

  Attributes:
    bundle_dir: Directory containing `databricks.yml`.
    job_name: Sanitized name of the job.
    catalog_parameters: Catalog parameters rewritten with the suffix.
  """

  bundle_dir: str
  job_name: str
  catalog_parameters: tuple[CatalogParameter, ...]


def generate_bundle(
    *,
    job_json_path: str,
    notebooks_dir: str,
    bundle_dir: str,
    databricks_environment: str,
    validation_catalog_suffix: str,
    workspace_host: str,
) -> GeneratedBundle:
  """Generates a Databricks Asset Bundle on disk.

  Catalog names hard-coded in notebook code are not rewritten; only job and
  task parameters whose name contains `catalog` get the suffix.

  Args:
    job_json_path: Path to the local Databricks job JSON file.
    notebooks_dir: Path to the directory of notebooks.
    bundle_dir: Target directory to store the generated bundle.
    databricks_environment: Target Databricks environment name.
    validation_catalog_suffix: Suffix to append to catalog parameters.
    workspace_host: Workspace host that every bundle target is pinned to.

  Returns:
    The generated bundle's directory, job name and rewritten catalog
    parameters.
  """
  logging.info("Generating Databricks Asset Bundle in %s...", bundle_dir)

  with open(job_json_path, "r", encoding="utf-8") as f:
    raw_job_def: JobDefinition = json.load(f)

  job_name: str
  job_def: dict[str, Any]
  job_name, job_def = clean_job_definition(raw_job_def)

  catalog_parameters: list[CatalogParameter] = apply_catalog_suffix(
      job_def, validation_catalog_suffix
  )

  bundle: dict[str, Any] = build_bundle_config(
      job_name=job_name,
      job_definition=job_def,
      notebooks_dir=notebooks_dir,
      databricks_environment=databricks_environment,
      workspace_host=workspace_host,
  )

  os.makedirs(bundle_dir, exist_ok=True)
  yml_path: str = os.path.join(bundle_dir, "databricks.yml")
  with open(yml_path, "w", encoding="utf-8") as f:
    yaml.safe_dump(bundle, f, sort_keys=False)

  logging.info("Bundle generated at %s", yml_path)
  return GeneratedBundle(bundle_dir, job_name, tuple(catalog_parameters))


class ComposerDagState(enum.StrEnum):
  """Represents Cloud Composer / Airflow DAG run execution states."""

  SUCCESS = "success"
  RUNNING = "running"
  FAILED = "failed"
  QUEUED = "queued"
  SKIPPED = "skipped"
  UNKNOWN = "unknown"

  @classmethod
  def from_str(cls, value: str | None) -> ComposerDagState:
    """Safely converts a string to ComposerDagState with fallback.

    Args:
      value: Raw state string from Airflow / Composer.

    Returns:
      Matching ComposerDagState member, or UNKNOWN if invalid or None.
    """
    if value is None:
      return cls.UNKNOWN
    try:
      return cls(value.strip().lower())
    except ValueError:
      return cls.UNKNOWN

  @property
  def is_terminal(self) -> bool:
    """Returns True if the DAG run reached a terminal state."""
    return self in _TERMINAL_COMPOSER_STATES

  @property
  def is_success(self) -> bool:
    """Returns True if the DAG run completed successfully."""
    return self is ComposerDagState.SUCCESS


_TERMINAL_COMPOSER_STATES: frozenset[ComposerDagState] = frozenset({
    ComposerDagState.SUCCESS,
    ComposerDagState.FAILED,
    ComposerDagState.SKIPPED,
})

_DAG_RUN_ID_REGEX: re.Pattern[str] = re.compile(
    r'"dag_run_id"\s*:\s*"(?P<dag_run_id>[^"]+)"'
)


def extract_composer_dag_run_id(output: str) -> str | None:
  """Extracts the DAG run ID from Composer trigger output.

  Args:
    output: Raw stdout from the gcloud composer dags trigger command.

  Returns:
    The extracted dag_run_id string, or None if not found.
  """
  # gcloud output often includes informational logs (e.g. kubeconfig entry
  # generation) before the JSON payload, making direct json.loads() fail.
  match: re.Match[str] | None = _DAG_RUN_ID_REGEX.search(output)
  return match.group("dag_run_id") if match else None


def parse_composer_dag_state(output: str) -> ComposerDagState:
  """Parses Composer / Airflow DAG run state from command output.

  Args:
    output: Raw stdout from the gcloud composer dags state command.

  Returns:
    The matching ComposerDagState, or ComposerDagState.UNKNOWN.
  """
  # gcloud commands output log lines first; scan from the bottom to find
  # the latest valid DAG state, ignoring any trailing CLI warnings or banners.
  for line in reversed(output.splitlines()):
    clean_line: str = line.strip()
    if clean_line:
      state: ComposerDagState = ComposerDagState.from_str(clean_line)
      if state is not ComposerDagState.UNKNOWN:
        return state
  return ComposerDagState.UNKNOWN


@dataclasses.dataclass(frozen=True)
class ComposerEnvironment:
  """Identifies a Cloud Composer environment in GCP.

  Attributes:
    project: GCP project ID hosting the Cloud Composer environment.
    location: Cloud Composer region.
    environment: Cloud Composer environment name.
  """

  project: str
  location: str
  environment: str


def _composer_run_command(
    composer: ComposerEnvironment, *airflow_args: str
) -> list[str]:
  """Returns a `gcloud composer environments run` argv for `composer`."""
  return [
      "gcloud",
      "composer",
      "environments",
      "run",
      composer.environment,
      "--project",
      composer.project,
      "--location",
      composer.location,
      *airflow_args,
  ]


def run_composer_dag_test(
    composer: ComposerEnvironment,
    *,
    dag_id: str,
) -> bool:
  """Executes a single synchronous Airflow DAG test run without unpausing.

  Runs `airflow dags test` via `gcloud composer environments run` so a paused
  DAG (`is_paused_upon_creation=True`) executes one isolated `DagRun` without
  invoking the Airflow scheduler or triggering an extra catch-up `scheduled__`
  run.

  Args:
    composer: Target Cloud Composer environment coordinates.
    dag_id: Airflow DAG ID to execute.

  Returns:
    True if `dags test` completed with exit code 0, or False if `dag_id` is
    blank, starts with `-`, or the command failed.
  """
  clean_dag_id: str = dag_id.strip()
  if not clean_dag_id or clean_dag_id.startswith("-"):
    logging.warning("Invalid dag_id %r provided to test Composer DAG.", dag_id)
    return False

  logging.info(
      "Testing Composer DAG %r in %r (project=%s, location=%s) via dags"
      " test...",
      clean_dag_id,
      composer.environment,
      composer.project,
      composer.location,
  )
  command: list[str] = _composer_run_command(
      composer, "dags", "test", "--", clean_dag_id
  )
  result: subprocess.CompletedProcess[str] = subprocess.run(
      command,
      text=True,
      capture_output=True,
      check=False,
  )
  if result.returncode != 0:
    output_details: str = "\n".join(
        part for part in (result.stdout.strip(), result.stderr.strip()) if part
    )
    logging.error(
        "Composer DAG %r failed during dags test (exit code %d): %s",
        clean_dag_id,
        result.returncode,
        output_details,
    )
    return False

  logging.info(
      "Composer DAG %r completed dags test successfully.", clean_dag_id
  )
  return True


def trigger_composer_dag(
    *,
    composer_project: str,
    composer_location: str,
    composer_env: str,
    dag_id: str,
) -> str | None:
  """Triggers an unpaused Airflow DAG on Cloud Composer via the scheduler.

  Deprecated: Retained with legacy keyword arguments for backward compatibility
  with external `gcp-dama-tools` library callers. Paused DAGs (`is_paused=True`)
  stay `queued` indefinitely under `dags trigger`, and unpausing a scheduled DAG
  spawns an extra catch-up `scheduled__` run; prefer
  `run_composer_dag_test(composer, dag_id=...)`.

  Args:
    composer_project: GCP Project ID.
    composer_location: Cloud Composer environment location (e.g. region name).
    composer_env: Cloud Composer environment name.
    dag_id: Airflow DAG ID to trigger.

  Returns:
    The triggered DAG run ID, or None if triggering or parsing fails.
  """
  logging.info(
      "Triggering Composer DAG %r in %r (project=%s, location=%s)...",
      dag_id,
      composer_env,
      composer_project,
      composer_location,
  )
  composer = ComposerEnvironment(
      project=composer_project,
      location=composer_location,
      environment=composer_env,
  )
  command: list[str] = _composer_run_command(
      composer, "dags", "trigger", "--", dag_id, "-o", "json"
  )
  result: subprocess.CompletedProcess[str] = subprocess.run(
      command,
      text=True,
      capture_output=True,
      check=False,
  )
  if result.returncode != 0:
    logging.error(
        "Failed to trigger Composer DAG %r (exit code %d): %s",
        dag_id,
        result.returncode,
        result.stderr.strip() or result.stdout.strip(),
    )
    return None

  run_id: str | None = extract_composer_dag_run_id(result.stdout)
  if not run_id:
    logging.error("Could not parse dag_run_id from output: %s", result.stdout)
    return None

  logging.info("Composer DAG Run ID: %s", run_id)
  return run_id


def get_composer_status(
    *,
    composer_project: str,
    composer_location: str,
    composer_env: str,
    dag_id: str,
    dag_run_id: str,
) -> ComposerDagState:
  """Retrieves the execution status of a Composer DAG run.

  Deprecated: Retained with legacy keyword arguments for backward compatibility
  with external `gcp-dama-tools` library callers; prefer synchronous execution
  via `run_composer_dag_test(composer, dag_id=...)`.

  Args:
    composer_project: GCP Project ID.
    composer_location: Cloud Composer environment location (e.g. region name).
    composer_env: Cloud Composer environment name.
    dag_id: Airflow DAG ID.
    dag_run_id: Specific DAG Run ID to check.

  Returns:
    The current ComposerDagState, or ComposerDagState.UNKNOWN if the run ID is
    blank, the command fails, or the output cannot be parsed.
  """
  clean_run_id: str = dag_run_id.strip()
  if not clean_run_id:
    logging.warning("No dag_run_id provided to check Composer status.")
    return ComposerDagState.UNKNOWN

  composer = ComposerEnvironment(
      project=composer_project,
      location=composer_location,
      environment=composer_env,
  )
  command: list[str] = _composer_run_command(
      composer, "dags", "state", "--", dag_id, clean_run_id
  )
  result: subprocess.CompletedProcess[str] = subprocess.run(
      command,
      text=True,
      capture_output=True,
      check=False,
  )
  if result.returncode != 0:
    logging.error(
        "Failed to get Composer status for DAG %r (run_id=%r, exit code %d):"
        " %s",
        dag_id,
        clean_run_id,
        result.returncode,
        result.stderr.strip() or result.stdout.strip(),
    )
    return ComposerDagState.UNKNOWN

  return parse_composer_dag_state(result.stdout)


# Note: the source-agnostic BQMS validation models and runner could be
# extracted into a shared validation module.
class ValidationStatus(enum.StrEnum):
  """Represents the BQMS validation status of a single table.

  Mirrors the `ResultStatus` enum reported by the BigQuery Migration Service
  validation engine.
  """

  IN_PROGRESS = "IN_PROGRESS"
  COMPLETED = "COMPLETED"
  HEALED = "HEALED"
  COMPLETED_WITH_MISMATCHES = "COMPLETED_WITH_MISMATCHES"
  ESCALATED = "ESCALATED"
  SKIPPED = "SKIPPED"
  ERROR = "ERROR"
  RUNNING_SCHEMA = "RUNNING_SCHEMA"
  COMPLETED_SCHEMA = "COMPLETED_SCHEMA"
  RUNNING_AGGREGATE = "RUNNING_AGGREGATE"
  COMPLETED_AGGREGATE = "COMPLETED_AGGREGATE"
  RUNNING_DATA = "RUNNING_DATA"
  COMPLETED_DATA = "COMPLETED_DATA"
  RUNNING_CODE = "RUNNING_CODE"
  COMPLETED_CODE = "COMPLETED_CODE"
  UNKNOWN = "UNKNOWN"

  @property
  def is_success(self) -> bool:
    """Returns True if the table validated successfully."""
    return self in _SUCCESSFUL_VALIDATION_STATUSES

  @classmethod
  def from_str(cls, value: str | None) -> ValidationStatus:
    """Safely converts a string to ValidationStatus with fallback."""
    if value is None:
      return cls.UNKNOWN
    try:
      return cls(value.strip().upper())
    except ValueError:
      return cls.UNKNOWN


# Mirrors ResultStatus.isSuccessful(). Every other status, including the
# in-progress and pillar-specific ones, means the table did not validate.
_SUCCESSFUL_VALIDATION_STATUSES: frozenset[ValidationStatus] = frozenset({
    ValidationStatus.COMPLETED,
    ValidationStatus.HEALED,
})


class ValidationRunState(enum.StrEnum):
  """Represents the outcome of a BQMS validation run as a whole."""

  COMPLETED = "COMPLETED"
  INVALID_INPUT = "INVALID_INPUT"
  EXECUTION_FAILED = "EXECUTION_FAILED"
  RESULTS_UNAVAILABLE = "RESULTS_UNAVAILABLE"


class ValidationArtifact(enum.StrEnum):
  """Represents a file produced by a BQMS validation run.

  Values are the artifact file names, relative to the artifacts directory.
  """

  RESULTS_JSON = "results.json"
  SUMMARY = "validation_summary.txt"
  COLUMN_DETAILS = "column_details.txt"
  QUERIES_SQL = "queries.sql"


@dataclasses.dataclass(frozen=True)
class ValidationTableResult:
  """Represents the validation outcome for a single table.

  Attributes:
    table_name: Name of the validated target table.
    status: Validation status reported for the table.
  """

  table_name: str
  status: ValidationStatus


@dataclasses.dataclass(frozen=True)
class ValidationReport:
  """Represents the outcome of a BQMS validation run.

  Attributes:
    run_state: Outcome of the run itself, as opposed to its results.
    artifacts_dir: Directory holding the validation artifacts, stored exactly as
      the caller provided it so that the caller's frame of reference is
      preserved.
    available_artifacts: Artifacts found in artifacts_dir.
    table_results: Validation result for each validated table.
  """

  run_state: ValidationRunState
  artifacts_dir: str
  available_artifacts: frozenset[ValidationArtifact] = frozenset()
  table_results: tuple[ValidationTableResult, ...] = ()

  @property
  def is_completed(self) -> bool:
    """Returns True if the run finished and produced table results."""
    return self.run_state == ValidationRunState.COMPLETED and bool(
        self.table_results
    )

  @property
  def is_success(self) -> bool:
    """Returns True if the run completed and every table validated."""
    return self.is_completed and all(
        result.status.is_success for result in self.table_results
    )

  def artifact_path(self, artifact: ValidationArtifact) -> str:
    """Returns the artifact path, in the same frame as artifacts_dir."""
    return os.path.join(self.artifacts_dir, artifact)


_UNKNOWN_TABLE_NAME = "unknown"


def _parse_table_result(entry: Mapping[str, Any]) -> ValidationTableResult:
  """Converts one results.json entry into a ValidationTableResult."""
  # Missing or unexpectedly typed fields degrade to an unknown table name and
  # an UNKNOWN status, so a malformed report cannot raise out of the parser.
  target_table: Any = entry.get("targetTable")
  table_name: Any = (
      target_table.get("name") if isinstance(target_table, dict) else None
  )
  status: Any = entry.get("status")
  return ValidationTableResult(
      table_name=(
          table_name if isinstance(table_name, str) else _UNKNOWN_TABLE_NAME
      ),
      status=ValidationStatus.from_str(
          status if isinstance(status, str) else None
      ),
  )


def parse_validation_results(*, artifacts_dir: str) -> ValidationReport:
  """Parses the artifacts of a BQMS validation run into a report.

  Args:
    artifacts_dir: Directory holding the validation artifacts.

  Returns:
    A ValidationReport whose run state is RESULTS_UNAVAILABLE when results.json
    is missing or unparseable, and COMPLETED otherwise.
  """
  available_artifacts: frozenset[ValidationArtifact] = frozenset(
      artifact
      for artifact in ValidationArtifact
      if os.path.isfile(os.path.join(artifacts_dir, artifact))
  )
  results_path: str = os.path.join(
      artifacts_dir, ValidationArtifact.RESULTS_JSON
  )
  try:
    with open(results_path, "rt", encoding="utf-8") as results_file:
      results = json.load(results_file)
  except (OSError, json.JSONDecodeError) as err:
    logging.error("Failed to read validation results %r: %r", results_path, err)
  else:
    if isinstance(results, list):
      return ValidationReport(
          run_state=ValidationRunState.COMPLETED,
          artifacts_dir=artifacts_dir,
          available_artifacts=available_artifacts,
          table_results=tuple(
              _parse_table_result(entry)
              for entry in results
              if isinstance(entry, dict)
          ),
      )
    logging.error("Found no list of table results in %r.", results_path)

  return ValidationReport(
      run_state=ValidationRunState.RESULTS_UNAVAILABLE,
      artifacts_dir=artifacts_dir,
      available_artifacts=available_artifacts,
  )


_MIN_SUPPORTED_JAVA_VER: int = 11
_FIRST_UNSUPPORTED_JAVA_VER: int = 23
_JAVA_VERSION_REGEX: re.Pattern[str] = re.compile(
    r'version "(?:1\.)?(?P<major>\d+)'
)
_JDK21_SEARCH_PATTERNS: tuple[str, ...] = (
    "/usr/lib/jvm/*21*",
    "~/.sdkman/candidates/java/21.*",
    "/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home",
    "/usr/local/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home",
    "/Library/Java/JavaVirtualMachines/*21*.jdk/Contents/Home",
    "C:/Program Files/*/*21*",
)


def find_jdk21_home(
    search_patterns: Sequence[str] = _JDK21_SEARCH_PATTERNS,
) -> str | None:
  """Returns the first existing JDK 21 home directory from candidate patterns."""
  for pattern in search_patterns:
    expanded: str = os.path.expanduser(pattern)
    for candidate in sorted(glob.glob(expanded), reverse=True):
      if shutil.which("java", path=os.path.join(candidate, "bin")):
        return candidate
  return None


def _warn_on_unsupported_java_version(
    *, java_bin: str = "java", env: Mapping[str, str] | None = None
) -> None:
  """Logs a warning if the Java version falls outside the supported range."""
  try:
    result: subprocess.CompletedProcess[str] = subprocess.run(
        [java_bin, "-version"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
  except OSError:
    return

  version_output: str = f"{result.stderr}\n{result.stdout}"
  if (match := _JAVA_VERSION_REGEX.search(version_output)) is None:
    return

  major: int = int(match.group("major"))
  if not (_MIN_SUPPORTED_JAVA_VER <= major < _FIRST_UNSUPPORTED_JAVA_VER):
    logging.warning(
        "Detected Java %d; BQMS validation requires Java >= %d and < %d.",
        major,
        _MIN_SUPPORTED_JAVA_VER,
        _FIRST_UNSUPPORTED_JAVA_VER,
    )


@dataclasses.dataclass(frozen=True)
class _RequiredScopeField:
  """A per-connection scope field required by the BQMS Validation CLI.

  Attributes:
    yaml_keys: Connection YAML keys checked in order (first non-None wins);
      `yaml_keys[0]` is the canonical property name shown in diagnostics.
    env_suffix: Suffix appended to `BQMS_VALIDATION_<CONNECTION>_`.
  """

  yaml_keys: tuple[str, ...]
  env_suffix: str

  @property
  def display_name(self) -> str:
    """Canonical YAML property name shown in diagnostics."""
    return self.yaml_keys[0]


@dataclasses.dataclass(frozen=True)
class _DialectScopeRule:
  """Required connection scope fields for a single SQL dialect.

  Attributes:
    dialect_label: Human-readable display label for the dialect (e.g.,
      "Databricks").
    fields: Required scope fields for the dialect.
  """

  dialect_label: str
  fields: tuple[_RequiredScopeField, ...]


# Mirrors ConnectionManager.fromInput in the BQMS Validation CLI, which
# enforces non-null default scope fields on every connection in `connections`
# (even when table entries use 3-part qualified names). Note that BigQuery uses
# `PROJECTID` without an underscore in its environment variable override.
_REQUIRED_CONNECTION_SCOPES: Mapping[str, _DialectScopeRule] = {
    "databricks": _DialectScopeRule(
        dialect_label="Databricks",
        fields=(
            _RequiredScopeField(
                yaml_keys=("catalog", "database"),
                env_suffix="CATALOG",
            ),
            _RequiredScopeField(
                yaml_keys=("schema",),
                env_suffix="SCHEMA",
            ),
        ),
    ),
    "snowflake": _DialectScopeRule(
        dialect_label="Snowflake",
        fields=(
            _RequiredScopeField(
                yaml_keys=("database",),
                env_suffix="DATABASE",
            ),
            _RequiredScopeField(
                yaml_keys=("schema",),
                env_suffix="SCHEMA",
            ),
        ),
    ),
    "bigquery": _DialectScopeRule(
        dialect_label="BigQuery",
        fields=(
            _RequiredScopeField(
                yaml_keys=("projectId",),
                env_suffix="PROJECTID",
            ),
            _RequiredScopeField(
                yaml_keys=("dataset",),
                env_suffix="DATASET",
            ),
        ),
    ),
}


def _resolve_connection_scope_value(
    conn_cfg: Mapping[str, object],
    env_key: str,
    yaml_keys: Sequence[str],
    environ: Mapping[str, str],
) -> object:
  """Resolves a connection scope value with CLI environment override rules."""
  if env_key in environ:
    return environ[env_key]
  for key in yaml_keys:
    if (value := conn_cfg.get(key)) is not None:
      return value
  return None


def _is_non_blank_scope_scalar(value: object) -> bool:
  """Returns True when `value` is a non-blank string or integer identifier."""
  if isinstance(value, bool) or not isinstance(value, (str, int)):
    return False
  return bool(str(value).strip())


def _validate_connection_entry(
    conn_name: object,
    conn_cfg: object,
    *,
    resolved_path: str,
    environ: Mapping[str, str],
) -> list[str]:
  """Validates required scope fields for a single connection."""
  if not isinstance(conn_cfg, Mapping):
    return [
        f"Connection {conn_name!r} in {resolved_path!r} must be a YAML mapping."
    ]

  dialect_raw: object = conn_cfg.get("dialect")
  if not isinstance(dialect_raw, str):
    return []
  rule: _DialectScopeRule | None = _REQUIRED_CONNECTION_SCOPES.get(
      dialect_raw.strip().lower()
  )
  if rule is None:
    return []

  env_prefix: str = f"BQMS_VALIDATION_{str(conn_name).upper()}_"
  errors: list[str] = []
  for field in rule.fields:
    env_key: str = f"{env_prefix}{field.env_suffix}"
    resolved: object = _resolve_connection_scope_value(
        conn_cfg, env_key, field.yaml_keys, environ
    )
    if not _is_non_blank_scope_scalar(resolved):
      errors.append(
          f"Connection {conn_name!r} ({rule.dialect_label}) is missing"
          f" required {field.display_name!r}; set"
          f" 'connections.{conn_name}.{field.display_name}' in"
          f" {resolved_path!r} or export {env_key}."
      )
  return errors


def _load_validation_config_yaml(config_path: str) -> tuple[str, object]:
  """Resolves `config_path` and loads its parsed YAML content in binary mode."""
  resolved_path: str = os.path.abspath(os.path.expanduser(config_path))
  with open(resolved_path, "rb") as config_file:
    return resolved_path, yaml.safe_load(config_file)


def validate_connection_scopes(
    config_path: str,
    *,
    environ: Mapping[str, str] | None = None,
) -> tuple[str, ...]:
  """Checks that every connection in `config_path` sets required scope fields.

  The BQMS Validation CLI requires default scope fields on every connection
  defined under `connections` (`catalog` and `schema` on `databricks`,
  `database` and `schema` on `snowflake`, `projectId` and `dataset` on
  `bigquery`), throwing an uncaught `IllegalArgumentException` at startup if any
  is omitted. An empty file or a mapping without `connections` returns no errors
  so other CLI validation paths can still run.

  Args:
    config_path: Path to the BQMS validation YAML configuration file.
    environ: Environment variables used for `BQMS_VALIDATION_<CONN>_*` overrides
      (defaults to `os.environ`).

  Returns:
    A tuple of human-readable validation error messages; empty when valid.
  """
  resolved_path: str = os.path.abspath(os.path.expanduser(config_path))
  try:
    _, raw_config = _load_validation_config_yaml(resolved_path)
  except (OSError, yaml.YAMLError) as err:
    return (f"Failed to parse validation config {resolved_path!r}: {err!r}",)

  if raw_config is None:
    return ()
  if not isinstance(raw_config, Mapping):
    return (f"Validation config {resolved_path!r} must be a YAML mapping.",)
  if "connections" not in raw_config:
    return ()

  connections: object = raw_config["connections"]
  if not isinstance(connections, Mapping):
    return (
        (
            f"Field 'connections' in validation config {resolved_path!r} must"
            " be a YAML mapping."
        ),
    )

  effective_env: Mapping[str, str] = os.environ if environ is None else environ
  errors: list[str] = []
  for conn_name, conn_cfg in connections.items():
    errors.extend(
        _validate_connection_entry(
            conn_name,
            conn_cfg,
            resolved_path=resolved_path,
            environ=effective_env,
        )
    )
  return tuple(errors)


class TemporalType(enum.StrEnum):
  """Supported BigQuery temporal types inspected in `whereClause` filters."""

  DATE = "DATE"
  TIMESTAMP = "TIMESTAMP"
  DATETIME = "DATETIME"
  TIME = "TIME"


@dataclasses.dataclass(frozen=True)
class WhereClauseIssue:
  """Represents a BQMS validation `whereClause` incompatible with staging.

  During the `DATA` pillar, BQMS validation stages sampled source rows into a
  temporary BigQuery `sampleTable` where temporal columns (`DATE`, `TIMESTAMP`,
  `DATETIME`, `TIME`) are stored as `STRING`, then splices the effective target
  `whereClause` into both `sampleTable` and `targetTable`. Comparing an uncast
  column against a typed BigQuery temporal value fails joined-table creation
  with `No matching signature for operator ... for argument types: STRING, ...`.

  Attributes:
    scope: Config path of the effective filter (for example
      `tables[0].whereClause` or `tables[0].targetTable.whereClause`).
    table_name: Target table name (or `unknown` if unset) for log context.
    temporal_type: Detected BigQuery temporal type (`DATE`, `TIMESTAMP`,
      `DATETIME`, or `TIME`).
  """

  scope: str
  table_name: str
  temporal_type: TemporalType


_MASKED_STRING_LITERAL: str = "'s'"
_TEMPORAL_KEYWORD: str = r"(?:TIMESTAMP|DATETIME|DATE|TIME)"
_SQL_LITERAL_AND_COMMENT_REGEX: re.Pattern[str] = re.compile(
    r"""
      --[^\r\n]*                 # SQL line comment -> replaced with space
    | /\*[\s\S]*?\*/             # SQL block comment -> replaced with space
    | `[^`]*`                    # backticked identifier -> replaced with 'ident'
    | '(?:\\.|''|[^'\\])*'       # single-quoted literal -> replaced with 's'
    | "(?:\\.|""|[^"\\])*"       # double-quoted literal -> replaced with 's'
    """,
    re.VERBOSE,
)
_SQL_RESERVED_WORDS: str = (
    r"AS|AND|OR|NOT|IN|IS|NULL|TRUE|FALSE|BETWEEN"
    r"|CURRENT_DATE|CURRENT_TIMESTAMP|CURRENT_DATETIME|CURRENT_TIME"
)
_SQL_QUALIFIED_IDENT: str = (
    rf"(?:[A-Za-z_]\w*\.)*(?!(?:{_SQL_RESERVED_WORDS})\b)[A-Za-z_]\w*"
)
# Excludes leading identifier or qualifier characters before the column token.
_UNCAST_COLUMN_LHS: str = (
    rf"(?<![A-Za-z0-9_.])"
    rf"(?:{_SQL_QUALIFIED_IDENT}|\(\s*{_SQL_QUALIFIED_IDENT}\s*\))"
)
# Excludes trailing identifier/qualifier chars, function calls (`DATE(col)`),
# and typed-literal prefixes (`DATE 's'`).
_UNCAST_COLUMN_RHS: str = (
    rf"(?:\(\s*{_SQL_QUALIFIED_IDENT}\s*\)"
    rf"|{_SQL_QUALIFIED_IDENT}(?![\w.]|\s*(?:\(|{_MASKED_STRING_LITERAL})))"
)
_TYPED_TEMPORAL_VALUE: str = rf"""
    (?<![\w.])(?:
        # Typed literal: DATE '2026-11-01'
        {_TEMPORAL_KEYWORD}\s*{_MASKED_STRING_LITERAL}
      | # Constructor: DATE('2026-11-01') or DATE(2026, 11, 1)
        {_TEMPORAL_KEYWORD}\s*\(\s*(?:{_MASKED_STRING_LITERAL}|\d)[^()]*\)
      | # Current temporal function or keyword: CURRENT_DATE or CURRENT_DATE()
        CURRENT_{_TEMPORAL_KEYWORD}\b(?:\s*\([^()]*\))?
      | # Cast string literal: CAST('2026-11-01' AS DATE)
        (?:SAFE_CAST|TRY_CAST|CAST)\s*\(
            \s*{_MASKED_STRING_LITERAL}\s+AS\s+{_TEMPORAL_KEYWORD}\b\s*
        \)
      | # Temporal arithmetic or truncation: DATE_ADD, DATE_SUB, DATE_TRUNC
        {_TEMPORAL_KEYWORD}_(?:ADD|SUB|TRUNC)\s*\((?:[^()]|\([^()]*\))*\)
      | # Parse function: PARSE_DATE('%Y%m%d', '20261101')
        PARSE_{_TEMPORAL_KEYWORD}\s*\(
            \s*{_MASKED_STRING_LITERAL}\s*,\s*{_MASKED_STRING_LITERAL}\s*
        \)
    )
"""
_SQL_COMPARISON_OP: str = r"(?:<=|>=|<>|!=|=|<|>)"
_UNCAST_TEMPORAL_PREDICATE_REGEX: re.Pattern[str] = re.compile(
    rf"""
    (?:
        # Uncast column on LHS: col = DATE 's'
        {_UNCAST_COLUMN_LHS}\s*{_SQL_COMPARISON_OP}\s*
        (?P<rhs>{_TYPED_TEMPORAL_VALUE})
      |
        # Reversed operand order: DATE 's' <= col
        (?P<lhs>{_TYPED_TEMPORAL_VALUE})\s*{_SQL_COMPARISON_OP}\s*
        {_UNCAST_COLUMN_RHS}
      |
        # Range predicate: col [NOT] BETWEEN DATE 's' AND ...
        {_UNCAST_COLUMN_LHS}\s+(?:NOT\s+)?BETWEEN\s+
        (?:
            (?P<b1>{_TYPED_TEMPORAL_VALUE})
          | {_MASKED_STRING_LITERAL}\s+AND\s+(?P<b2>{_TYPED_TEMPORAL_VALUE})
        )
      |
        # Membership predicate: col [NOT] IN (..., CURRENT_DATE(), ...)
        {_UNCAST_COLUMN_LHS}\s+(?:NOT\s+)?IN\s*
        \((?:[^()]|\([^()]*\))*?(?P<in_item>{_TYPED_TEMPORAL_VALUE})
    )
    """,
    re.IGNORECASE | re.VERBOSE,
)
_TEMPORAL_TYPE_REGEX: re.Pattern[str] = re.compile(
    rf"(?:CURRENT_|PARSE_)?(?P<kind>{_TEMPORAL_KEYWORD})"
    rf"(?:_(?:ADD|SUB|TRUNC))?\b",
    re.IGNORECASE,
)


def _replace_sql_token_for_temporal_check(match: re.Match[str]) -> str:
  """Replaces a matched SQL comment, identifier, or literal with a safe stub."""
  token: str = match.group(0)
  if token.startswith(("--", "/*")):
    return " "
  if token.startswith("`"):
    return "ident"
  return _MASKED_STRING_LITERAL


def _sanitize_sql_for_temporal_check(clause: str) -> str:
  """Masks SQL comments, quoted strings, and backticked identifiers."""
  return _SQL_LITERAL_AND_COMMENT_REGEX.sub(
      _replace_sql_token_for_temporal_check, clause
  )


def _find_clause_temporal_types(clause: str) -> tuple[TemporalType, ...]:
  """Returns distinct typed temporal keywords compared to uncast columns."""
  sanitized: str = _sanitize_sql_for_temporal_check(clause)
  found: dict[TemporalType, None] = {}
  for match in _UNCAST_TEMPORAL_PREDICATE_REGEX.finditer(sanitized):
    fragment: str = next(
        val for val in match.groupdict().values() if val is not None
    )
    if (type_match := _TEMPORAL_TYPE_REGEX.search(fragment)) is not None:
      found[TemporalType(type_match.group("kind").upper())] = None
  return tuple(found)


def _is_non_str_sequence(value: object) -> TypeGuard[Sequence[object]]:
  """Returns True when `value` is a Sequence other than `str` or `bytes`."""
  return isinstance(value, Sequence) and not isinstance(value, (str, bytes))


def _non_blank_str(mapping: Mapping[str, object], key: str) -> str | None:
  """Returns `mapping[key]` when it is a non-blank string, else None."""
  value: object = mapping.get(key)
  return value if isinstance(value, str) and value.strip() else None


def _collect_table_where_clause_issues(
    entry: Mapping[str, object], index: int
) -> list[WhereClauseIssue]:
  """Collects staging-incompatible `whereClause` issues for one table entry."""
  target_raw: object = entry.get("targetTable")
  target_map: Mapping[str, object] = (
      target_raw if isinstance(target_raw, Mapping) else {}
  )
  table_name: str = _non_blank_str(target_map, "name") or _UNKNOWN_TABLE_NAME

  # `TableConfig.fromInput` propagates table-level `whereClause` into
  # `targetTable.whereClause` only when `targetTable.whereClause` is unset or
  # blank; `sourceTable.whereClause` runs exclusively on the source database.
  if (target_clause := _non_blank_str(target_map, "whereClause")) is not None:
    scope = f"tables[{index}].targetTable.whereClause"
    effective_clause = target_clause
  elif (table_clause := _non_blank_str(entry, "whereClause")) is not None:
    scope = f"tables[{index}].whereClause"
    effective_clause = table_clause
  else:
    return []

  return [
      WhereClauseIssue(
          scope=scope, table_name=table_name, temporal_type=temporal_type
      )
      for temporal_type in _find_clause_temporal_types(effective_clause)
  ]


def find_typed_temporal_where_clause_issues(
    config: Mapping[str, object],
) -> tuple[WhereClauseIssue, ...]:
  """Finds `whereClause` filters comparing uncast columns to typed temporals.

  Args:
    config: Parsed BQMS `validation-config.yaml` mapping.

  Returns:
    A tuple of `WhereClauseIssue` entries in table order for every effective
    target `whereClause` that compares an uncast column against a typed
    BigQuery temporal literal, constructor, or `CURRENT_*` expression.
  """
  tables: object = config.get("tables")
  if not _is_non_str_sequence(tables):
    return ()

  return tuple(
      itertools.chain.from_iterable(
          _collect_table_where_clause_issues(entry, index)
          for index, entry in enumerate(tables)
          if isinstance(entry, Mapping)
      )
  )


def warn_on_typed_temporal_where_clauses(
    config_path: str,
) -> tuple[WhereClauseIssue, ...]:
  """Logs preflight warnings for `whereClause` filters with uncast temporals.

  Reads only table filter metadata (never connection credentials or raw filter
  values in log messages) and degrades quietly on unreadable or malformed YAML
  so the BQMS validation CLI remains authoritative for config syntax errors.

  Args:
    config_path: Path to the BQMS `validation-config.yaml` file.

  Returns:
    Detected `WhereClauseIssue` entries, or an empty tuple if none were found
    or the file could not be parsed as a YAML mapping.
  """
  try:
    resolved_path, loaded = _load_validation_config_yaml(config_path)
  except (OSError, yaml.YAMLError):
    return ()

  if not isinstance(loaded, Mapping):
    return ()

  issues: tuple[WhereClauseIssue, ...] = (
      find_typed_temporal_where_clause_issues(loaded)
  )
  for issue in issues:
    string_cast_hint: str = (
        " or CAST(<col> AS STRING) = 'YYYY-MM-DD'"
        if issue.temporal_type is TemporalType.DATE
        else ""
    )
    logging.warning(
        "Validation config %(path)s (%(scope)s for target table %(table)r)"
        " compares an uncast column against a typed %(type)s value. BQMS"
        " validation stages sampled source temporal columns as STRING in"
        " BigQuery and applies this filter to both staging and target tables,"
        " failing joined-table creation with 'No matching signature for"
        " operator ... for argument types: STRING, %(type)s'. Cast the column"
        " explicitly (for example, CAST(<col> AS %(type)s) = %(type)s"
        " '...'%(hint)s).",
        {
            "path": resolved_path,
            "scope": issue.scope,
            "table": issue.table_name,
            "type": issue.temporal_type,
            "hint": string_cast_hint,
        },
    )
  return issues


def run_validation(
    *,
    config_path: str,
    bqms_command: str,
    java_home: str | None = None,
    artifacts_dir: str = os.curdir,
    warn_on_where_clauses: bool = True,
) -> ValidationReport:
  """Runs the BQMS validation tool and parses its results.

  Args:
    config_path: Path to the validation config YAML file.
    bqms_command: BQMS validation launcher script, either a path or a name to
      resolve on PATH.
    java_home: JDK home directory to prepend to PATH for the run, or None to use
      the java already on PATH. BQMS validation needs Java 11 or newer, and
      breaks on Java 23 or newer where Hadoop authentication throws
      UnsupportedOperationException for getSubject.
    artifacts_dir: Directory to run the tool in, and so the directory it writes
      its artifacts to. Created if it does not exist.
    warn_on_where_clauses: Whether to run the `whereClause` temporal preflight
      warning check before invoking the CLI.

  Returns:
    A ValidationReport. Unusable arguments yield INVALID_INPUT and a failing
    tool yields EXECUTION_FAILED; this function neither raises nor exits.
  """
  config_path = os.path.abspath(os.path.expanduser(config_path))
  if not os.path.isfile(config_path):
    logging.error("Found no validation config %r.", config_path)
    return ValidationReport(
        run_state=ValidationRunState.INVALID_INPUT,
        artifacts_dir=artifacts_dir,
    )

  if (validation_command := shutil.which(bqms_command)) is None:
    logging.error(
        "Found no executable BQMS validation command %r.", bqms_command
    )
    return ValidationReport(
        run_state=ValidationRunState.INVALID_INPUT,
        artifacts_dir=artifacts_dir,
    )

  env: dict[str, str] = os.environ.copy()

  if java_home:
    java_bin_dir: str = os.path.join(java_home, "bin")
    if (java_bin := shutil.which("java", path=java_bin_dir)) is None:
      logging.error("Found no executable java in java_home %r.", java_home)
      return ValidationReport(
          run_state=ValidationRunState.INVALID_INPUT,
          artifacts_dir=artifacts_dir,
      )
    env["JAVA_HOME"] = java_home
    env["PATH"] = java_bin_dir + os.pathsep + env.get("PATH", "")
  else:
    java_bin = "java"

  if scope_errors := validate_connection_scopes(config_path, environ=env):
    for scope_error in scope_errors:
      logging.error("%s", scope_error)
    return ValidationReport(
        run_state=ValidationRunState.INVALID_INPUT,
        artifacts_dir=artifacts_dir,
    )

  _warn_on_unsupported_java_version(java_bin=java_bin, env=env)
  if warn_on_where_clauses:
    warn_on_typed_temporal_where_clauses(config_path)
  os.makedirs(artifacts_dir, exist_ok=True)
  result: subprocess.CompletedProcess[str] = subprocess.run(
      [validation_command, "validate", config_path],
      cwd=artifacts_dir,
      env=env,
      text=True,
      capture_output=True,
      check=False,
  )
  if result.returncode != 0:
    logging.error(
        "BQMS validation failed (exit code %d): %s",
        result.returncode,
        result.stderr.strip() or result.stdout.strip(),
    )
    return ValidationReport(
        run_state=ValidationRunState.EXECUTION_FAILED,
        artifacts_dir=artifacts_dir,
    )

  return parse_validation_results(artifacts_dir=artifacts_dir)
