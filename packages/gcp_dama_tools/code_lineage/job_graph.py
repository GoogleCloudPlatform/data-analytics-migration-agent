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

"""Job and task nodes, compute routing and S0 job evidence from the Jobs API.

`build_job` turns one `jobs/get` payload into the `job` and `task` nodes of
the lineage graph and the `DEPENDS_ON`, `TRIGGERS` and `RUNS` evidence of the
S0 skeleton stage (design §5.1, §5.2). Each task gets the metastore key of the
compute it runs on, and the catalog its sessions start in if that compute's
`spark_conf` sets one. `{{...}}` parameter references are kept as raw templates.
A JAR task links to the exported Scala source of its main class, if any.
"""

from collections.abc import Mapping
import dataclasses
import enum
import types

from . import ids
from . import json_values
from . import metastore_key
from . import model

_STAGE = model.StageName.S0_SKELETON
_TASK_SUFFIX = "_task"
# Task types, from the `<type>_task` key of a task.
_NOTEBOOK = "notebook"
_SPARK_PYTHON = "spark_python"
_PYTHON_WHEEL = "python_wheel"
_SPARK_JAR = "spark_jar"
_SPARK_SUBMIT = "spark_submit"
_DBT = "dbt"
_SQL = "sql"
_PIPELINE = "pipeline"
_RUN_JOB = "run_job"
_CONDITION = "condition"
_FOR_EACH = "for_each"
_UNKNOWN_TASK_TYPE = "unknown"
# Code sources of a task.
_GIT = "GIT"
_WORKSPACE = "WORKSPACE"
_DBFS_SCHEME = "dbfs:"
_VOLUMES_PREFIX = "/Volumes/"
# Task types that run on a SQL warehouse when they name one.
_WAREHOUSE_TASK_TYPES = frozenset({_SQL, _DBT, _NOTEBOOK})
# Task types that run code; without a cluster they run on serverless compute.
_CODE_TASK_TYPES = frozenset(
    {_NOTEBOOK, _SPARK_PYTHON, _PYTHON_WHEEL, _SPARK_JAR, _SPARK_SUBMIT, _DBT}
)
# Task types that take key-value parameters, so job parameters reach them.
# Wheel tasks also take them, but S0 links no wheel code, so they get no RUNS.
_KEY_VALUE_TASK_TYPES = frozenset({_NOTEBOOK, _SQL})
# The JSON paths of their parameter maps in a task, also below a `for_each`.
_PARAM_MAPS = (
    ("notebook_task", "base_parameters"),
    ("sql_task", "parameters"),
    ("for_each_task", "task", "notebook_task", "base_parameters"),
    ("for_each_task", "task", "sql_task", "parameters"),
)
_NO_CODE_TASK_TYPES = frozenset({_RUN_JOB, _CONDITION})
# A sentinel key for compute without one; its `source_attrs` are empty.
_NO_KEY = metastore_key.MetastoreKey("", None, ())
# The `spark_conf` key of the catalog that a cluster's sessions start in.
INITIAL_CATALOG_CONF = "spark.databricks.sql.initial.catalog.name"


class ComputeKind(enum.StrEnum):
  """The kind of compute a task runs on."""

  NEW_CLUSTER = "new_cluster"
  JOB_CLUSTER = "job_cluster"
  EXISTING_CLUSTER = "existing_cluster"
  WAREHOUSE = "warehouse"
  PIPELINE = "pipeline"
  SERVERLESS = "serverless"
  NONE = "none"


@dataclasses.dataclass(frozen=True)
class ComputeRef:
  """The compute entity a task runs on; the key type of `compute_keys`.

  Attributes:
    kind: The kind of compute.
    ref: The task key for `new_cluster` (the outer task's key for a `for_each`
      task), job cluster key, cluster ID, warehouse ID, pipeline ID or
      environment key; None if there is none.
  """

  kind: ComputeKind
  ref: str | None = None


class RunsStatus(enum.StrEnum):
  """Whether a task has `RUNS` evidence, and if not, why."""

  LINKED = "linked"
  # The code is outside the workspace (a Git repository, cloud storage).
  UNAVAILABLE = "unavailable"
  # S0 cannot name the code unit (wheel, JAR, dbt, dashboard, unknown type).
  UNSUPPORTED = "unsupported"
  # The task runs no code (`run_job`, `condition`).
  NO_CODE = "no_code"


class RunsReason(enum.StrEnum):
  """Why a task has no `RUNS` evidence."""

  GIT_SOURCE = "git_source"
  CLOUD_STORAGE = "cloud_storage"
  RELATIVE_PATH = "relative_path"
  MISSING_PATH = "missing_path"
  MISSING_CODE = "missing_code"
  MISSING_PIPELINE_ID = "missing_pipeline_id"
  MISSING_NESTED_TASK = "missing_nested_task"
  DASHBOARD = "dashboard"
  ALERT = "alert"
  DBT = _DBT
  PYTHON_WHEEL = _PYTHON_WHEEL
  SPARK_JAR = _SPARK_JAR
  SPARK_SUBMIT = _SPARK_SUBMIT
  NO_CODE = "no_code"
  UNSUPPORTED_TASK_TYPE = "unsupported_task_type"


@dataclasses.dataclass(frozen=True)
class RunsTarget:
  """The code unit a task runs, or why there is none.

  Attributes:
    code_unit_id: The ID of the code unit; None if there is no `RUNS` edge.
    status: Whether there is a `RUNS` edge, and if not, why.
    reason: Why there is no edge; None when linked.
    source: `WORKSPACE` or `GIT` for code named by a path; None otherwise.
    attrs: Extra task attrs, e.g. `git_path` for code in a Git repository.
  """

  code_unit_id: str | None
  status: RunsStatus
  reason: RunsReason | None = None
  source: str | None = None
  attrs: Mapping[str, object] = dataclasses.field(default_factory=dict)


class ProblemKind(enum.StrEnum):
  """Kinds of problems that `build_job` reports."""

  NO_RUNS = "no_runs"
  DUPLICATE_TASK_KEY = "duplicate_task_key"
  MISSING_TASK_KEY = "missing_task_key"
  DANGLING_DEPENDENCY = "dangling_dependency"
  MISSING_COMPUTE_KEY = "missing_compute_key"


@dataclasses.dataclass(frozen=True)
class Problem:
  """Something in a job that S0 could not turn into graph rows.

  Attributes:
    kind: The kind of problem.
    task_key: The task concerned, or None for the job (e.g. a job cluster).
    detail: The reason, missing key or compute, if any.
  """

  kind: ProblemKind
  task_key: str | None
  detail: str | None = None


@dataclasses.dataclass(frozen=True)
class JobGraph:
  """The graph rows of one job, and what could not be turned into rows.

  Attributes:
    nodes: The `job` node, then one `task` node per unique task key.
    evidence: The `DEPENDS_ON`, `TRIGGERS` and `RUNS` evidence of the tasks.
    problems: What could not be turned into rows, for the S0 report.
  """

  nodes: tuple[model.Node, ...]
  evidence: tuple[model.Evidence, ...]
  problems: tuple[Problem, ...]


_UNLINKED_TASK_REASONS: Mapping[str, RunsReason] = types.MappingProxyType({
    reason.value: reason
    for reason in (
        RunsReason.DBT,
        RunsReason.PYTHON_WHEEL,
        RunsReason.SPARK_JAR,
        RunsReason.SPARK_SUBMIT,
    )
})


def task_type(task: Mapping[str, object]) -> str:
  """Returns the type of a task, e.g. `notebook` for a `notebook_task`."""
  for key, value in task.items():
    if key.endswith(_TASK_SUFFIX) and isinstance(value, Mapping):
      return key.removesuffix(_TASK_SUFFIX)
  return _UNKNOWN_TASK_TYPE


def compute_of(task: Mapping[str, object]) -> ComputeRef:
  """Returns the compute a task runs on.

  SQL, dbt and notebook tasks that name a warehouse run on it; otherwise
  `new_cluster` > `job_cluster_key` > `existing_cluster_id`, then the
  pipeline of a pipeline task. A code task with none of these, or any task
  with an `environment_key`, runs on serverless compute. A `for_each` task
  runs on the compute of its nested task.

  Args:
    task: A task of a `jobs/get` payload.
  """
  kind = task_type(task)
  if kind == _FOR_EACH:
    nested = _nested_task(task)
    if not nested:
      return ComputeRef(ComputeKind.NONE)
    compute = compute_of(nested)
    if compute.kind == ComputeKind.NEW_CLUSTER:
      return ComputeRef(
          ComputeKind.NEW_CLUSTER,
          json_values.as_text(task.get("task_key")) or compute.ref,
      )
    return compute
  body = _body(task, kind)
  warehouse_id = json_values.as_text(body.get("warehouse_id"))
  if kind in _WAREHOUSE_TASK_TYPES and warehouse_id:
    return ComputeRef(ComputeKind.WAREHOUSE, warehouse_id)
  if isinstance(task.get("new_cluster"), Mapping):
    return ComputeRef(
        ComputeKind.NEW_CLUSTER, json_values.as_text(task.get("task_key"))
    )
  if job_cluster_key := json_values.as_text(task.get("job_cluster_key")):
    return ComputeRef(ComputeKind.JOB_CLUSTER, job_cluster_key)
  if cluster_id := json_values.as_text(task.get("existing_cluster_id")):
    return ComputeRef(ComputeKind.EXISTING_CLUSTER, cluster_id)
  if kind == _PIPELINE and (
      pipeline_id := json_values.as_text(body.get("pipeline_id"))
  ):
    return ComputeRef(ComputeKind.PIPELINE, pipeline_id)
  environment_key = json_values.as_text(task.get("environment_key"))
  if environment_key or kind in _CODE_TASK_TYPES:
    return ComputeRef(ComputeKind.SERVERLESS, environment_key)
  return ComputeRef(ComputeKind.NONE)


def initial_catalog(spec: Mapping[str, object]) -> str | None:
  """Returns the catalog that a cluster spec's sessions start in, if set.

  Only `INITIAL_CATALOG_CONF` is read from the spec's `spark_conf`.

  Args:
    spec: A `new_cluster`, job cluster or `clusters/get` spec.

  Returns:
    The stripped value; None if it is unset, not text, blank, or a template
    (`{{...}}`, `$VAR`) that S0 cannot resolve.
  """
  spark_conf = json_values.as_mapping(spec.get("spark_conf"))
  value = spark_conf.get(INITIAL_CATALOG_CONF)
  if not isinstance(value, str) or "{{" in value or "$" in value:
    return None
  return value.strip() or None


def has_spark_jar_task(settings: Mapping[str, object]) -> bool:
  """Returns whether job settings have a `spark_jar` task, maybe nested.

  Args:
    settings: The `settings` of a `jobs/get` payload.
  """
  tasks = map(
      json_values.as_mapping, json_values.as_list(settings.get("tasks"))
  )
  return any(task_type(_effective_task(task)) == _SPARK_JAR for task in tasks)


def runs_target(
    workspace_id: str,
    task: Mapping[str, object],
    git_source: Mapping[str, object] | None,
    main_classes: Mapping[str, str] | None = None,
) -> RunsTarget:
  """Returns the code unit a task runs, or why S0 cannot link one.

  Args:
    workspace_id: The workspace of the job.
    task: A task of a `jobs/get` payload.
    git_source: The job's `git_source`, or None. Code of a task whose `source`
      is `GIT` (the default when the job has a `git_source`) is unavailable.
    main_classes: The code unit ID of the Scala source that declares each class
      or object, by fully qualified name. A `spark_jar` task whose
      `main_class_name` is in it links to that unit; None links none.
  """
  kind = task_type(task)
  body = _body(task, kind)
  if kind == _FOR_EACH:
    nested = _nested_task(task)
    if nested:
      return runs_target(workspace_id, nested, git_source, main_classes)
    return _no_target(RunsStatus.UNSUPPORTED, RunsReason.MISSING_NESTED_TASK)
  if kind in _NO_CODE_TASK_TYPES:
    return _no_target(RunsStatus.NO_CODE, RunsReason.NO_CODE)
  if kind == _SPARK_JAR and (target := _main_class_target(body, main_classes)):
    return target
  if reason := _UNLINKED_TASK_REASONS.get(kind):
    return _no_target(RunsStatus.UNSUPPORTED, reason)
  if kind == _PIPELINE:
    if pipeline_id := json_values.as_text(body.get("pipeline_id")):
      code_unit_id = ids.dlt_pipeline(workspace_id, pipeline_id)
      return RunsTarget(code_unit_id, RunsStatus.LINKED)
    return _no_target(RunsStatus.UNSUPPORTED, RunsReason.MISSING_PIPELINE_ID)
  if kind == _SQL:
    return _sql_target(workspace_id, body, git_source)
  if kind == _NOTEBOOK:
    return _path_target(workspace_id, body, "notebook_path", git_source)
  if kind == _SPARK_PYTHON:
    return _path_target(workspace_id, body, "python_file", git_source)
  return _no_target(RunsStatus.UNSUPPORTED, RunsReason.UNSUPPORTED_TASK_TYPE)


def build_job(
    workspace_id: str,
    job: Mapping[str, object],
    compute_keys: Mapping[ComputeRef, metastore_key.MetastoreKey],
    *,
    extractor_version: str,
    main_classes: Mapping[str, str] | None = None,
    initial_catalogs: Mapping[ComputeRef, str] | None = None,
    redacted_paths: frozenset[json_values.JsonPath] = frozenset(),
) -> JobGraph:
  """Returns the S0 nodes, evidence and problems of one job.

  The `job` node holds the name, the job parameters (name → default), the
  `git_source` and the job clusters (`spark_env_vars` and metastore key; the
  `spark_conf` is not stored, so a raw JDBC URL never is). Each `task` node
  holds its type, compute, metastore key and `RUNS` status, and the
  `initial_catalog` of its compute if any (the only `spark_conf` value stored).
  The `RUNS` payload holds the parameters as written: job parameters are pushed
  down to tasks that take key-value parameters and override task parameters of
  the same name, and list parameters go to `argv`. A parameter map that lost a
  line to the dumper's redaction marks the payload `params_incomplete`. A
  malformed task is reported as a problem; the other tasks are still built.

  Args:
    workspace_id: The workspace of the job.
    job: A `jobs/get` payload, with `job_id` and `settings`.
    compute_keys: The metastore key of each compute entity of the job.
      Serverless compute missing from it gets `builtin:<ws>`.
    extractor_version: The extractor version of the evidence.
    main_classes: The Scala source of each main class; see `runs_target`.
    initial_catalogs: The `initial_catalog` of each compute entity that sets one
      (see `initial_catalog`); None gives no task one.
    redacted_paths: The JSON paths in `job` of the objects and arrays that lost
      lines to redaction (see `ipynb_repair.RepairedJson`). A notebook task's
      `base_parameters` or a SQL task's `parameters` among them (also as a
      `for_each` task's nested task), or the job's `parameters`, make the
      parameters of that notebook or SQL task incomplete.

  Raises:
    ValueError: If the job has no usable `job_id`.
  """
  return _JobBuilder(
      workspace_id,
      job,
      compute_keys,
      extractor_version,
      main_classes,
      initial_catalogs or {},
      redacted_paths,
  ).build()


class _JobBuilder:
  """Collects the nodes, evidence and problems of one job."""

  def __init__(
      self,
      workspace_id: str,
      job: Mapping[str, object],
      compute_keys: Mapping[ComputeRef, metastore_key.MetastoreKey],
      extractor_version: str,
      main_classes: Mapping[str, str] | None,
      initial_catalogs: Mapping[ComputeRef, str],
      redacted_paths: frozenset[json_values.JsonPath],
  ) -> None:
    """Initializes the builder; see `build_job` for the arguments."""
    raw_job_id = json_values.as_text(job.get("job_id"))
    if raw_job_id is None:
      raise ValueError(f"Job has no usable job_id: {job.get('job_id')!r}")
    self._workspace_id = workspace_id
    self._raw_job_id = raw_job_id
    self._job_id = ids.job(workspace_id, raw_job_id)
    self._settings = json_values.as_mapping(job.get("settings"))
    self._compute_keys = compute_keys
    self._extractor_version = extractor_version
    self._main_classes = main_classes
    self._initial_catalogs = initial_catalogs
    git_source = json_values.as_mapping(self._settings.get("git_source"))
    self._git_source = dict(git_source) if git_source else None
    self._job_params = _job_parameters(self._settings)
    self._job_clusters = _job_clusters(self._settings)
    self._job_params_incomplete = any(
        path[:2] == ("settings", "parameters") for path in redacted_paths
    )
    self._redacted_paths = redacted_paths
    self._incomplete_task_keys: set[str] = set()
    self._nodes: list[model.Node] = []
    self._evidence: list[model.Evidence] = []
    self._problems: list[Problem] = []

  def build(self) -> JobGraph:
    """Returns the job's graph rows."""
    self._nodes.append(self._job_node())
    tasks = self._unique_tasks()
    for task_key, task in tasks.items():
      self._add_task(task_key, task, tasks)
    return JobGraph(
        tuple(self._nodes), tuple(self._evidence), tuple(self._problems)
    )

  def _job_node(self) -> model.Node:
    """Returns the `job` node; a job cluster without a key is a problem."""
    clusters: dict[str, object] = {}
    for cluster_key, spec in self._job_clusters.items():
      compute = ComputeRef(ComputeKind.JOB_CLUSTER, cluster_key)
      resolved = self._resolve_key(compute)
      if resolved is None:
        self._add_missing_key_problem(compute, None)
      clusters[cluster_key] = {
          "spark_env_vars": dict(
              json_values.as_mapping(spec.get("spark_env_vars"))
          ),
          **_key_attrs(compute, resolved),
      }
    name = json_values.as_text(self._settings.get("name"))
    return model.Node(
        id=self._job_id,
        kind=model.NodeKind.JOB,
        created_stage=_STAGE,
        workspace_id=self._workspace_id,
        name=name,
        attrs={
            "name": name,
            "parameters": dict(self._job_params),
            "git_source": self._git_source,
            "job_clusters": clusters,
        },
    )

  def _unique_tasks(self) -> dict[str, Mapping[str, object]]:
    """Returns the tasks by key; duplicate or missing keys are problems."""
    tasks: dict[str, Mapping[str, object]] = {}
    for index, task in enumerate(
        map(
            json_values.as_mapping,
            json_values.as_list(self._settings.get("tasks")),
        )
    ):
      task_key = json_values.as_text(task.get("task_key"))
      if task_key is None:
        self._problems.append(Problem(ProblemKind.MISSING_TASK_KEY, None))
      elif task_key in tasks:
        self._problems.append(Problem(ProblemKind.DUPLICATE_TASK_KEY, task_key))
      else:
        tasks[task_key] = task
        if any(
            ("settings", "tasks", index, *field) in self._redacted_paths
            for field in _PARAM_MAPS
        ):
          self._incomplete_task_keys.add(task_key)
    return tasks

  def _add_task(
      self,
      task_key: str,
      task: Mapping[str, object],
      tasks: Mapping[str, Mapping[str, object]],
  ) -> None:
    """Adds a task's node, its evidence and its problems."""
    task_id = ids.task(self._workspace_id, self._raw_job_id, task_key)
    compute = compute_of(task)
    resolved = self._resolve_key(compute)
    if resolved is None and not self._is_known_gap(compute):
      self._add_missing_key_problem(compute, task_key)
    target = runs_target(
        self._workspace_id, task, self._git_source, self._main_classes
    )
    reason = target.reason.value if target.reason else None
    attrs: dict[str, object] = {
        "task_type": task_type(task),
        "compute": compute.kind.value,
        **_key_attrs(compute, resolved),
        "runs_status": target.status.value,
        "runs_reason": reason,
        **target.attrs,
    }
    if catalog := self._initial_catalogs.get(compute):
      attrs["initial_catalog"] = catalog
    self._nodes.append(
        model.Node(
            id=task_id,
            kind=model.NodeKind.TASK,
            created_stage=_STAGE,
            workspace_id=self._workspace_id,
            name=task_key,
            attrs=attrs,
        )
    )
    self._add_evidence(
        model.EdgeKind.TRIGGERS, self._job_id, task_id, {"task_key": task_key}
    )
    self._add_dependencies(task_id, task_key, task, tasks)
    nested = _nested_task(task) if task_type(task) == _FOR_EACH else None
    effective = nested or task
    self._add_trigger(task_id, effective)
    if target.code_unit_id is None:
      self._problems.append(Problem(ProblemKind.NO_RUNS, task_key, reason))
    else:
      payload = self._runs_payload(task_key, task, nested, target)
      self._add_evidence(
          model.EdgeKind.RUNS, task_id, target.code_unit_id, payload
      )

  def _add_dependencies(
      self,
      task_id: str,
      task_key: str,
      task: Mapping[str, object],
      tasks: Mapping[str, Mapping[str, object]],
  ) -> None:
    """Adds `DEPENDS_ON` from a task to each task it depends on."""
    for dependency in map(
        json_values.as_mapping, json_values.as_list(task.get("depends_on"))
    ):
      upstream = json_values.as_text(dependency.get("task_key"))
      if upstream is None or upstream not in tasks:
        self._problems.append(
            Problem(ProblemKind.DANGLING_DEPENDENCY, task_key, upstream)
        )
        continue
      upstream_id = ids.task(self._workspace_id, self._raw_job_id, upstream)
      payload = {"outcome": dependency.get("outcome")}
      self._add_evidence(
          model.EdgeKind.DEPENDS_ON, task_id, upstream_id, payload
      )

  def _add_trigger(self, task_id: str, effective: Mapping[str, object]) -> None:
    """Adds `TRIGGERS` to the job that a `run_job` task (or nested task) runs.

    Args:
      task_id: The ID of the task.
      effective: The task, or the nested task of a `for_each` task.
    """
    if task_type(effective) != _RUN_JOB:
      return
    body = _body(effective, _RUN_JOB)
    child_job_id = json_values.as_text(body.get("job_id"))
    if child_job_id is None:
      return
    payload = {
        "job_parameters": dict(
            json_values.as_mapping(body.get("job_parameters"))
        )
    }
    child_id = ids.job(self._workspace_id, child_job_id)
    self._add_evidence(model.EdgeKind.TRIGGERS, task_id, child_id, payload)

  def _runs_payload(
      self,
      task_key: str,
      task: Mapping[str, object],
      nested: Mapping[str, object] | None,
      target: RunsTarget,
  ) -> dict[str, object]:
    """Returns the `RUNS` payload: the parameters the task passes its code.

    Args:
      task_key: The task's key.
      task: The task.
      nested: The nested task of a `for_each` task, or None.
      target: The task's code target.
    """
    effective = nested or task
    kind = task_type(effective)
    body = _body(effective, kind)
    params: dict[str, object] = {}
    # Notebook `base_parameters` and SQL `parameters` (a map; list-type
    # `parameters` go to `argv`).
    for field in ("base_parameters", "parameters"):
      params.update(json_values.as_mapping(body.get(field)))
    if kind in _KEY_VALUE_TASK_TYPES:
      params.update(self._job_params)
    payload: dict[str, object] = {
        "task_type": kind,
        "params": params,
        "argv": list(json_values.as_list(body.get("parameters"))),
        "job_params": dict(self._job_params),
        "source": target.source,
    }
    if kind in _KEY_VALUE_TASK_TYPES and (
        task_key in self._incomplete_task_keys or self._job_params_incomplete
    ):
      payload["params_incomplete"] = True
    if nested is not None:
      for_each = _body(task, _FOR_EACH)
      payload["for_each"] = {
          "inputs": for_each.get("inputs"),
          "concurrency": for_each.get("concurrency"),
          "nested_task_key": json_values.as_text(nested.get("task_key")),
      }
    return payload

  def _resolve_key(
      self, compute: ComputeRef
  ) -> metastore_key.MetastoreKey | None:
    """Returns the metastore key of a compute entity, or None if unknown.

    Serverless compute missing from the keys gets `builtin:<ws>`.

    Args:
      compute: The compute entity.
    """
    resolved = self._compute_keys.get(compute)
    if resolved is None and compute.kind == ComputeKind.SERVERLESS:
      return metastore_key.resolve(self._workspace_id, [], serverless=True)
    return resolved

  def _is_known_gap(self, compute: ComputeRef) -> bool:
    """Returns whether a missing key needs no task-level problem.

    No compute needs no key, and a declared job cluster without a key is
    already reported once for the job.

    Args:
      compute: The compute entity of a task.
    """
    return compute.kind == ComputeKind.NONE or (
        compute.kind == ComputeKind.JOB_CLUSTER
        and compute.ref in self._job_clusters
    )

  def _add_missing_key_problem(
      self, compute: ComputeRef, task_key: str | None
  ) -> None:
    """Reports a compute entity that has no metastore key."""
    self._problems.append(
        Problem(
            ProblemKind.MISSING_COMPUTE_KEY,
            task_key,
            f"{compute.kind.value}:{compute.ref}",
        )
    )

  def _add_evidence(
      self,
      edge_kind: model.EdgeKind,
      src_id: str,
      dst_id: str,
      payload: Mapping[str, object],
  ) -> None:
    """Adds one S0 job-definition evidence record."""
    self._evidence.append(
        model.Evidence(
            edge_kind=edge_kind,
            src_id=src_id,
            dst_id=dst_id,
            kind=model.EvidenceKind.JOB_DEF,
            level=model.Level.A,
            stage=_STAGE,
            extractor_version=self._extractor_version,
            payload=payload,
        )
    )


def _key_attrs(
    compute: ComputeRef, resolved: metastore_key.MetastoreKey | None
) -> dict[str, object]:
  """Returns the `metastore_key` and `metastore_key_source` attrs."""
  key = resolved or _NO_KEY
  return {
      "metastore_key": key.key or None,
      "metastore_key_source": key.source_attrs(compute.kind.value),
  }


def _sql_target(
    workspace_id: str,
    body: Mapping[str, object],
    git_source: Mapping[str, object] | None,
) -> RunsTarget:
  """Returns the target of a SQL task: a saved query, a file, or a reason."""
  if isinstance(body.get("dashboard"), Mapping):
    return _no_target(RunsStatus.UNSUPPORTED, RunsReason.DASHBOARD)
  if isinstance(body.get("alert"), Mapping):
    return _no_target(RunsStatus.UNSUPPORTED, RunsReason.ALERT)
  if query_id := json_values.as_text(
      json_values.as_mapping(body.get("query")).get("query_id")
  ):
    return RunsTarget(ids.query(workspace_id, query_id), RunsStatus.LINKED)
  sql_file = json_values.as_mapping(body.get("file"))
  if sql_file:
    return _path_target(workspace_id, sql_file, "path", git_source)
  return _no_target(RunsStatus.UNSUPPORTED, RunsReason.MISSING_CODE)


def _path_target(
    workspace_id: str,
    body: Mapping[str, object],
    path_field: str,
    git_source: Mapping[str, object] | None,
) -> RunsTarget:
  """Returns the target of code named by a path in `body[path_field]`."""
  path = json_values.as_text(body.get(path_field))
  if path is None:
    return _no_target(RunsStatus.UNSUPPORTED, RunsReason.MISSING_PATH)
  task_source = json_values.as_text(body.get("source"))
  if task_source:
    source = task_source.upper()
  else:
    source = _GIT if git_source else _WORKSPACE
  if source == _GIT:
    return RunsTarget(
        None,
        RunsStatus.UNAVAILABLE,
        reason=RunsReason.GIT_SOURCE,
        source=source,
        attrs={"git_path": path},
    )
  is_dbfs = path.startswith(_DBFS_SCHEME)
  local_path = path.removeprefix(_DBFS_SCHEME)
  if local_path.startswith(_VOLUMES_PREFIX) or ("://" in path and not is_dbfs):
    return _no_target(RunsStatus.UNAVAILABLE, RunsReason.CLOUD_STORAGE, source)
  if not local_path.startswith("/"):
    return _no_target(RunsStatus.UNSUPPORTED, RunsReason.RELATIVE_PATH, source)
  if is_dbfs:
    code_unit_id = ids.dbfs_file(workspace_id, path)
  else:
    code_unit_id = ids.code_unit(
        workspace_id, ids.normalize_workspace_path(path)
    )
  return RunsTarget(code_unit_id, RunsStatus.LINKED, source=source)


def _main_class_target(
    body: Mapping[str, object], main_classes: Mapping[str, str] | None
) -> RunsTarget | None:
  """Returns the target of a JAR task whose main class has a source, or None.

  Args:
    body: The `spark_jar_task` settings.
    main_classes: The Scala source of each main class; see `runs_target`.
  """
  name = json_values.as_text(body.get("main_class_name"))
  if name is None or not main_classes or name not in main_classes:
    return None
  return RunsTarget(
      main_classes[name],
      RunsStatus.LINKED,
      source=_WORKSPACE,
      attrs={"main_class_name": name},
  )


def _no_target(
    status: RunsStatus, reason: RunsReason, source: str | None = None
) -> RunsTarget:
  """Returns a target without a code unit."""
  return RunsTarget(None, status, reason=reason, source=source)


def _job_parameters(settings: Mapping[str, object]) -> dict[str, object]:
  """Returns the job parameters of job settings, name → default."""
  params: dict[str, object] = {}
  for param in map(
      json_values.as_mapping, json_values.as_list(settings.get("parameters"))
  ):
    if name := json_values.as_text(param.get("name")):
      params[name] = param.get("default")
  return params


def _job_clusters(
    settings: Mapping[str, object],
) -> dict[str, Mapping[str, object]]:
  """Returns the `new_cluster` spec of each declared job cluster, by key."""
  clusters: dict[str, Mapping[str, object]] = {}
  for cluster in map(
      json_values.as_mapping, json_values.as_list(settings.get("job_clusters"))
  ):
    if cluster_key := json_values.as_text(cluster.get("job_cluster_key")):
      clusters[cluster_key] = json_values.as_mapping(cluster.get("new_cluster"))
  return clusters


def _nested_task(task: Mapping[str, object]) -> Mapping[str, object] | None:
  """Returns the nested task of a `for_each` task, or None if it has none."""
  return json_values.as_mapping(_body(task, _FOR_EACH).get("task")) or None


def _effective_task(task: Mapping[str, object]) -> Mapping[str, object]:
  """Returns the nested task of a `for_each` task, else the task itself."""
  nested = _nested_task(task) if task_type(task) == _FOR_EACH else None
  return nested or task


def _body(task: Mapping[str, object], kind: str) -> Mapping[str, object]:
  """Returns the `<kind>_task` settings of a task, or an empty mapping."""
  return json_values.as_mapping(task.get(f"{kind}{_TASK_SUFFIX}"))
