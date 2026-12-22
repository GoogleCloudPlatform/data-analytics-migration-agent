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

"""The S0 skeleton loader: jobs, DLT pipelines and queries with metastore keys.

`load_workspace_skeleton` fetches one workspace's clusters, warehouses, DLT
pipelines, saved queries and jobs through `skeleton_api`, resolves the
metastore key of every compute entity, and writes Job/Task nodes, pipeline and
query code units and their evidence in resumable batches (design §5.1).
`SkeletonStage` runs the code loader and then this loader per workspace, and
loads the config's ADF dump, if any.
"""

import collections
from collections.abc import (
    Callable,
    Container,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
import contextlib
import dataclasses
import functools
import hashlib
import http
import itertools
import json
import pathlib
import types
from typing import Protocol, TypeVar

from . import adf_dump
from . import adf_graph
from . import code_loader
from . import code_mirror
from . import config
from . import ids
from . import ipynb_repair
from . import job_graph
from . import json_values
from . import metastore_key
from . import model
from . import pipeline
from . import pipelines_queries
from . import rest_retry
from . import scala_entrypoints
from . import skeleton_api
from . import store
from . import workspace_api

EXTRACTOR_VERSION = "11"
# Flags of a key that S0 could not resolve from complete sources.
CLUSTER_NOT_FOUND = "cluster_not_found"
WAREHOUSE_NOT_FOUND = "warehouse_not_found"
PIPELINE_NOT_FOUND = "pipeline_not_found"
# A task whose compute is gone got the workspace's only known key instead of
# `unknown:<ws>`; see `_SkeletonLoad._apply_workspace_only_key`.
WORKSPACE_ONLY_KEY = "workspace_only_key"
_NOT_FOUND_FLAGS = frozenset(
    {CLUSTER_NOT_FOUND, WAREHOUSE_NOT_FOUND, PIPELINE_NOT_FOUND}
)
INCOMPLETE_SOURCES = "incomplete_sources"
_S0 = model.StageName.S0_SKELETON
_REPORT_DIR = "skeleton"
_REPORT_NAME = "skeleton_report.json"
_ADF_REPORT_NAME = "adf_dump_report.json"
_ADF_GRAPH_REPORT_NAME = "adf_graph_report.json"
# The dumper's `jobs/<job_id>.json` folder, beside an offline `local_dir`.
_JOBS_DIR = "jobs"
# The failure of a symlinked `jobs/` folder or job file, which S0 never reads.
_SYMLINK_ERROR = "symlink, not followed"
# `cluster_source` of all-purpose clusters; job clusters are read from jobs.
_ALL_PURPOSE_SOURCES = frozenset({"UI", "API"})
_WAREHOUSE_CONFIG_LOCATION = "warehouse_config"
# The largest init script read; the workspace SOURCE export limit.
_MAX_SCRIPT_BYTES = 10 * 1024 * 1024
ACTIVE_EXPORTED_CODE_UNIT_SQL = (
    "coalesce(json_extract_string(attrs, '$.source'), 'workspace') IN"
    " ('workspace', 'repo')"
    " AND coalesce(json_extract_string(attrs, '$.deleted'), '') <> 'true'"
    " AND coalesce(json_extract_string(attrs, '$.export_status'), '') ="
    " 'exported'"
)
_EXTENSION_TO_LANGUAGE = types.MappingProxyType({
    ".py": "PYTHON",
    ".sql": "SQL",
    ".scala": "SCALA",
    ".r": "R",
})
_TASK_TYPE_LANGUAGE = types.MappingProxyType({
    "spark_python": (".py", "PYTHON"),
    "sql": (".sql", "SQL"),
})
_STEM_EXTENSION_PRIORITY = types.MappingProxyType({
    ".ipynb": 0,
    "": 1,
    ".py": 2,
    ".sql": 3,
    ".scala": 4,
    ".r": 5,
})
# Longest extensions first so `_strip_code_extension` strips the full suffix.
_CODE_EXTENSIONS = (".ipynb", ".scala", ".sql", ".py", ".r")
# Task attrs that only some `RUNS` targets set; a rewritten task clears them.
_OPTIONAL_TASK_ATTRS = (
    "code_loaded",
    "git_path",
    "main_class_name",
    "initial_catalog",
)
_ComputeKind = job_graph.ComputeKind
_Arg = TypeVar("_Arg")

# Opens the REST client of a workspace, e.g. `code_loader.make_rest_client`.
ClientFactory = Callable[
    [config.WorkspaceConfig, code_loader.CodeLoaderOptions],
    contextlib.AbstractContextManager[workspace_api.JsonClient],
]


class SkeletonSink(Protocol):
  """Where the loader writes; `pipeline.StageContext` satisfies this."""

  def is_completed(self, unit_id: str) -> bool:
    """Returns whether an earlier attempt of this run completed `unit_id`."""
    ...

  def write_batch(
      self,
      units: Iterable[model.CompletedUnit],
      *,
      nodes: Iterable[model.Node],
      evidence: Iterable[model.Evidence],
  ) -> None:
    """Writes `nodes` and `evidence` and marks `units` completed, at once."""
    ...


@dataclasses.dataclass(frozen=True)
class SkeletonOptions:
  """Options of the S0 skeleton loader.

  Attributes:
    check_policy_compliance: Whether to flag policy drift of clusters and job
      clusters.
    batch_size: Pipelines or queries per `SkeletonSink.write_batch`; shared with
      `code_loader.CodeLoaderOptions`.
  """

  check_policy_compliance: bool = True
  batch_size: int = 200

  @classmethod
  def from_mapping(cls, options: Mapping[str, object]) -> "SkeletonOptions":
    """Builds the options from a config mapping; missing keys get defaults.

    Args:
      options: The skeleton options.

    Returns:
      The validated options.

    Raises:
      ValueError: If a key is unknown or a value has the wrong type.
    """
    defaults = cls()
    known = {field.name for field in dataclasses.fields(cls)}
    if unknown := sorted(set(options) - known):
      raise ValueError(f"Unknown skeleton option(s): {', '.join(unknown)}")
    check = options.get(
        "check_policy_compliance", defaults.check_policy_compliance
    )
    if not isinstance(check, bool):
      raise ValueError(
          f"Option 'check_policy_compliance' must be a bool: {check!r}"
      )
    size = options.get("batch_size", defaults.batch_size)
    if isinstance(size, bool) or not isinstance(size, int) or size < 1:
      raise ValueError(
          f"Option 'batch_size' must be a positive integer: {size!r}"
      )
    return cls(check_policy_compliance=check, batch_size=size)


def split_options(
    options: Mapping[str, object],
) -> tuple[code_loader.CodeLoaderOptions, SkeletonOptions]:
  """Splits flat S0 options into code loader and skeleton options.

  Args:
    options: The S0 stage options; a key both take (`batch_size`) goes to both.

  Returns:
    The code loader options and the skeleton options.

  Raises:
    ValueError: If a key belongs to neither, or a value is invalid.
  """
  code_keys = {
      f.name for f in dataclasses.fields(code_loader.CodeLoaderOptions)
  }
  skeleton_keys = {f.name for f in dataclasses.fields(SkeletonOptions)}
  if unknown := sorted(set(options) - code_keys - skeleton_keys):
    raise ValueError(f"Unknown S0 option(s): {', '.join(unknown)}")
  return (
      code_loader.CodeLoaderOptions.from_mapping(
          {key: value for key, value in options.items() if key in code_keys}
      ),
      SkeletonOptions.from_mapping(
          {key: value for key, value in options.items() if key in skeleton_keys}
      ),
  )


@dataclasses.dataclass(frozen=True)
class SkeletonFailure:
  """An object that S0 could not fetch or read.

  Attributes:
    name: The object, e.g. a job ID or an init script location.
    error: What went wrong.
    status: The HTTP status, if the failure came from a response.
  """

  name: str
  error: str
  status: int | None = None


@dataclasses.dataclass(frozen=True)
class PolicyDrift:
  """A cluster or job cluster that does not comply with its policy.

  Attributes:
    name: `cluster:<id>`, or `<job ID>/job_cluster:<key>` for a job cluster.
    policy_id: The policy.
    violations: The violated settings, as the API reports them.
  """

  name: str
  policy_id: str
  violations: Mapping[str, object]


@dataclasses.dataclass
class SkeletonReport:
  """What one workspace's skeleton load did; written as JSON.

  Attributes:
    workspace_id: The workspace.
    jobs: Jobs written in this attempt.
    tasks: Tasks written in this attempt.
    pipelines: DLT pipelines written.
    queries: Saved queries written in this attempt.
    resumed: Jobs and queries completed by an earlier attempt of this run.
    deleted_jobs: Stored jobs found gone from the workspace in this run.
    deleted_pipelines: Stored pipelines found gone in this run.
    stem_fallbacks: `RUNS` and `INCLUDES` targets resolved via stem fallback.
    suffix_fallbacks: Those of `stem_fallbacks` that matched a trailing part of
      the target path (`local_dir` workspaces only).
    workspace_only_key_tasks: Tasks whose compute is gone that got the
      workspace's only known metastore key.
    initial_catalog_tasks: Tasks written with an `initial_catalog`.
    initial_catalog_unknown_cluster_tasks: Tasks written on an existing cluster
      that S0 has no definition of (offline, or not found), so their initial
      catalog is unknown.
    tasks_without_runs: Why each task without `RUNS` evidence has none.
    repaired_job_files: The number of dumper marker lines dropped from each
      dumped job file that only they broke, by file path (offline workspaces
      only).
    unreadable_init_scripts: Locations of init scripts S0 could not read.
    failures: Objects that could not be fetched or read.
    drift: Clusters and job clusters that violate their policy.
    warnings: Other problems of the jobs, e.g. dangling dependencies.
  """

  workspace_id: str
  jobs: int = 0
  tasks: int = 0
  pipelines: int = 0
  queries: int = 0
  resumed: int = 0
  deleted_jobs: int = 0
  deleted_pipelines: int = 0
  stem_fallbacks: int = 0
  suffix_fallbacks: int = 0
  workspace_only_key_tasks: int = 0
  initial_catalog_tasks: int = 0
  initial_catalog_unknown_cluster_tasks: int = 0
  tasks_without_runs: dict[str, str | None] = dataclasses.field(
      default_factory=dict
  )
  repaired_job_files: dict[str, int] = dataclasses.field(default_factory=dict)
  unreadable_init_scripts: set[str] = dataclasses.field(default_factory=set)
  failures: list[SkeletonFailure] = dataclasses.field(default_factory=list)
  drift: list[PolicyDrift] = dataclasses.field(default_factory=list)
  warnings: list[str] = dataclasses.field(default_factory=list)

  def to_json(self) -> str:
    """Returns the report as deterministic JSON, with lists sorted."""
    report = {
        "workspace_id": self.workspace_id,
        "counts": {
            "jobs": self.jobs,
            "tasks": self.tasks,
            "pipelines": self.pipelines,
            "queries": self.queries,
            "resumed": self.resumed,
            "deleted_jobs": self.deleted_jobs,
            "deleted_pipelines": self.deleted_pipelines,
            "stem_fallbacks": self.stem_fallbacks,
            "suffix_fallbacks": self.suffix_fallbacks,
            "workspace_only_key_tasks": self.workspace_only_key_tasks,
            "initial_catalog_tasks": self.initial_catalog_tasks,
            "initial_catalog_unknown_cluster_tasks": (
                self.initial_catalog_unknown_cluster_tasks
            ),
            "repaired_jobs": len(self.repaired_job_files),
        },
        "tasks_without_runs": self.tasks_without_runs,
        "repaired_job_files": self.repaired_job_files,
        "unreadable_init_scripts": sorted(self.unreadable_init_scripts),
        "failures": [
            dataclasses.asdict(failure)
            for failure in sorted(self.failures, key=_failure_sort_key)
        ],
        "drift": [
            dataclasses.asdict(drift)
            for drift in sorted(self.drift, key=_drift_sort_key)
        ],
        "warnings": sorted(self.warnings),
    }
    return json.dumps(report, indent=2, sort_keys=True) + "\n"


def load_workspace_skeleton(
    graph: store.GraphStore,
    sink: SkeletonSink,
    workspace: config.WorkspaceConfig,
    api: skeleton_api.SkeletonApi,
    ws_api: workspace_api.WorkspaceApi,
    options: SkeletonOptions,
    output_dir: pathlib.Path,
) -> SkeletonReport:
  """Loads one workspace's jobs, DLT pipelines and queries for S0.

  Keys: a cluster spec (all-purpose, `new_cluster` or job cluster) uses its
  `spark_conf`, its init scripts and the global init scripts; a warehouse uses
  the workspace's `data_access_config` unless it is serverless (`builtin:`);
  a pipeline task takes its pipeline's key. An unknown cluster or warehouse
  gets `unknown:` with `cluster_not_found` / `warehouse_not_found`. A task on
  a cluster whose `spark_conf` sets `job_graph.INITIAL_CATALOG_CONF` gets that
  catalog as its `initial_catalog`.

  Writes the pipelines, then the queries (one unit each), then one batch per
  job (unit: the job ID), then the `workspace` node's `clusters`,
  `warehouses` and `metastore_keys`; with `workspace.metastore_key` set,
  `metastore_keys` is just that key (per-task and per-pipeline keys are not
  changed). Units an earlier attempt completed are skipped. Each written node
  replaces its object-valued attrs and clears `deleted`. A rewritten job's or
  pipeline's earlier S0 evidence is marked stale first; a stored job or
  pipeline that is gone gets `deleted: true` and its evidence marked stale.

  A `RUNS` or `INCLUDES` target with no code unit is resolved by stem (see
  `resolve_by_stem`). For a workspace with `local_dir`, whose local tree may
  leave out a mount prefix such as `/Repos/<user>/<repo>`, a trailing part of
  the target path may match too. A `spark_jar` task runs the exported Scala
  code unit that declares its `main_class_name` at the top level, if any; a
  class declared in several units links to the one with the lowest path.

  Args:
    graph: The graph store; read, and used to mark evidence stale.
    sink: Where nodes, evidence and completed units are written.
    workspace: The workspace to load.
    api: The workspace's skeleton REST API.
    ws_api: The workspace's Workspace API, to read init scripts.
    options: The loader options.
    output_dir: The output directory: query mirror and report.

  Returns:
    The report, also written to `skeleton/<ws>/skeleton_report.json`.

  Raises:
    rest_retry.ApiError: If a list call fails, or a request fails for the
      credentials. A 403 or 404 on one object is reported instead; a 403 on
      the global init scripts or the warehouse config adds
      `incomplete_sources` to the affected keys.
  """
  load = _SkeletonLoad(
      graph,
      sink,
      workspace.id,
      api,
      ws_api,
      options,
      metastore_key_override=workspace.metastore_key,
      suffix_fallback=workspace.local_dir is not None,
  )
  report = load.run(output_dir)
  _write_report(output_dir, report)
  return report


@dataclasses.dataclass(frozen=True)
class StemCandidate:
  """An exported workspace/repo `code_unit` candidate for stem fallback."""

  node_id: str
  path: str
  language: str | None = None


class _SkeletonLoad:
  """The state of one `load_workspace_skeleton` call."""

  def __init__(
      self,
      graph: store.GraphStore,
      sink: SkeletonSink,
      workspace_id: str,
      api: skeleton_api.SkeletonApi,
      ws_api: workspace_api.WorkspaceApi,
      options: SkeletonOptions,
      *,
      metastore_key_override: str | None = None,
      suffix_fallback: bool = False,
      offline_key: metastore_key.MetastoreKey | None = None,
  ) -> None:
    """Initializes the load; see `load_workspace_skeleton` and `_offline_load`."""
    self._graph = graph
    self._sink = sink
    self._ws = workspace_id
    self._api = api
    self._ws_api = ws_api
    self._options = options
    self._metastore_key_override = metastore_key_override
    self._suffix_fallback = suffix_fallback
    self._offline_key = offline_key
    self._report = SkeletonReport(workspace_id)
    self._scripts: dict[str, str | None] = {}
    self._global_scripts: list[metastore_key.GlobalInitScript] = []
    self._cluster_flags: tuple[str, ...] = ()
    self._warehouse_settings: list[metastore_key.Setting] = []
    self._warehouse_flags: tuple[str, ...] = ()
    self._warehouses: dict[str, Mapping[str, object]] = {}
    self._cluster_keys: dict[str, metastore_key.MetastoreKey] = {}
    # The initial catalog of each cluster that S0 has the definition of.
    self._cluster_catalogs: dict[str, str | None] = {}
    self._pipeline_keys: dict[str, metastore_key.MetastoreKey] = {}
    self._keys: set[str] = set()
    self._units_by_stem: dict[str, list[StemCandidate]] | None = None
    self._main_class_units: dict[str, str] | None = None

  def run(self, output_dir: pathlib.Path) -> SkeletonReport:
    """Loads the workspace; see `load_workspace_skeleton`."""
    self._load_global_scripts()
    self._load_warehouse_config()
    self._warehouses = _by_id(self._api.list_warehouses(), "id")
    workspace_attrs = {
        "clusters": self._load_clusters(),
        "warehouses": self._warehouse_summary(),
    }
    self._load_pipelines()
    self._load_queries(output_dir)
    self._load_jobs(output_dir)
    self._apply_workspace_only_key()
    metastore_keys = (
        sorted(self._keys)
        if self._metastore_key_override is None
        else [self._metastore_key_override]
    )
    workspace_node = model.Node(
        id=ids.workspace(self._ws),
        kind=model.NodeKind.WORKSPACE,
        created_stage=_S0,
        workspace_id=self._ws,
        attrs={**workspace_attrs, "metastore_keys": metastore_keys},
    )
    self._write([], [workspace_node])
    return self._report

  def run_offline(
      self, jobs_dir: pathlib.Path, output_dir: pathlib.Path
  ) -> SkeletonReport:
    """Loads the dumped `jobs/<job_id>.json` payloads of a workspace.

    Each file is one `jobs/get` payload, loaded like a listed job and completed
    with its SHA-256. A file that does not parse only because the dumper
    replaced lines with its marker is loaded without them (see
    `ipynb_repair.repair_redacted_json`) and listed in `repaired_job_files`. A
    file
    that cannot be read as a job is reported and not completed, and its job
    counts as listed, so it is not marked deleted. Stored jobs without a file
    are marked deleted.
    A symlinked `jobs/` folder or file is reported as a failure and never
    read; a symlinked folder leaves all stored jobs as they are, and a
    symlinked file's job counts as listed.

    Args:
      jobs_dir: The dumped `jobs/` folder.
      output_dir: The output directory, for main class mirrors.

    Returns:
      The report of the load.
    """
    listed_ids: set[str] = set()
    if jobs_dir.is_symlink():  # Never followed: it may point outside the dump.
      self._fail(str(jobs_dir), _SYMLINK_ERROR)
      return self._report  # Not listed, so no stored job is marked deleted.
    paths = sorted(jobs_dir.glob("*.json")) if jobs_dir.is_dir() else []
    for path in paths:
      listed_ids.add(ids.job(self._ws, path.stem))
      if path.is_symlink():
        self._fail(str(path), _SYMLINK_ERROR)
        continue
      try:
        raw = path.read_bytes()
        job, raw_job_id, repaired = _parse_job_file(raw)
      except (OSError, ValueError) as error:
        self._fail(str(path), str(error))
        continue
      redacted_paths = repaired.redacted_paths if repaired else frozenset()
      job_id = ids.job(self._ws, raw_job_id)
      listed_ids.add(job_id)
      if self._sink.is_completed(job_id):
        self._report.resumed += 1
      else:
        if repaired is not None:
          self._report.repaired_job_files[str(path)] = repaired.redacted_lines
        content_hash = hashlib.sha256(raw).hexdigest()
        self._load_job(
            job_id,
            raw_job_id,
            job,
            output_dir,
            content_hash,
            redacted_paths=redacted_paths,
        )
    # The `ws:<ws>/job:` prefix of `ids.job`.
    prefix = f"{ids.workspace(self._ws)}/job:"
    self._report.deleted_jobs = self._mark_deleted(
        model.NodeKind.JOB, prefix, listed_ids
    )
    return self._report

  def _load_global_scripts(self) -> None:
    """Reads the global init scripts; a 403 flags cluster keys incomplete."""
    try:
      entries = self._api.list_global_init_scripts()
    except rest_retry.PermanentApiError as error:
      if error.status != http.HTTPStatus.FORBIDDEN:
        raise
      self._fail("global_init_scripts", error.message, error.status)
      self._cluster_flags = (INCOMPLETE_SOURCES,)
      return
    for entry in entries:
      script_id = json_values.as_text(entry.get("script_id"))
      if script_id is None:
        continue
      payload = self._get(
          f"global:{script_id}", self._api.get_global_init_script, script_id
      )
      text = payload.get("script") if payload is not None else None
      position = entry.get("position")
      script = metastore_key.GlobalInitScript(
          script_id,
          position if isinstance(position, int) else 0,
          json_values.is_true(entry.get("enabled")),
          text if isinstance(text, str) else None,
      )
      if script.text is None:
        self._report.unreadable_init_scripts.add(script.location)
      self._global_scripts.append(script)

  def _load_warehouse_config(self) -> None:
    """Reads the warehouse settings; a 403 flags warehouse keys incomplete."""
    try:
      warehouse_config = self._api.warehouse_config()
    except rest_retry.PermanentApiError as error:
      if error.status != http.HTTPStatus.FORBIDDEN:
        raise
      self._fail("warehouse_config", error.message, error.status)
      self._warehouse_flags = (INCOMPLETE_SOURCES,)
      return
    for entry in map(
        json_values.as_mapping,
        json_values.as_list(warehouse_config.get("data_access_config")),
    ):
      conf_key = json_values.as_text(entry.get("key"))
      value = json_values.as_text(entry.get("value"))
      if conf_key in metastore_key.METASTORE_CONF_KEYS and value is not None:
        self._warehouse_settings.append(
            metastore_key.Setting(
                conf_key,
                value,
                metastore_key.SettingKind.WAREHOUSE_CONFIG,
                _WAREHOUSE_CONFIG_LOCATION,
            )
        )

  def _load_clusters(self) -> dict[str, object]:
    """Loads the all-purpose clusters; returns their keys and policy drift.

    Also caches each cluster's key and initial catalog for
    `_existing_cluster_key`, adds the key to `metastore_keys`, and reports
    drift; so it runs before the jobs load.

    Returns:
      The Workspace `clusters` attrs, by cluster ID.
    """
    summary: dict[str, object] = {}
    clusters = _by_id(self._api.list_clusters(), "cluster_id")
    for cluster_id, spec in sorted(clusters.items()):
      if spec.get("cluster_source") not in _ALL_PURPOSE_SOURCES:
        continue
      key = self._cluster_key(spec)
      self._cluster_keys[cluster_id] = key
      self._cluster_catalogs[cluster_id] = job_graph.initial_catalog(spec)
      self._keys.add(key.key)
      entry: dict[str, object] = {
          "name": json_values.as_text(spec.get("cluster_name")),
          "metastore_key": key.key,
          "metastore_key_source": key.source_attrs(
              _ComputeKind.EXISTING_CLUSTER
          ),
      }
      policy_id = json_values.as_text(spec.get("policy_id"))
      if policy_id is not None and self._options.check_policy_compliance:
        name = f"cluster:{cluster_id}"
        compliance = self._get(name, self._api.cluster_compliance, cluster_id)
        if compliance is not None:
          entry["policy"] = self._policy(name, policy_id, compliance)
      summary[cluster_id] = entry
    return summary

  def _warehouse_summary(self) -> dict[str, object]:
    """Returns the warehouses with their keys."""
    summary: dict[str, object] = {}
    for warehouse_id, warehouse in sorted(self._warehouses.items()):
      key = self._warehouse_key(warehouse_id)
      self._keys.add(key.key)
      summary[warehouse_id] = {
          "name": json_values.as_text(warehouse.get("name")),
          "warehouse_type": json_values.as_text(
              warehouse.get("warehouse_type")
          ),
          "metastore_key": key.key,
          "metastore_key_source": key.source_attrs(_ComputeKind.WAREHOUSE),
      }
    return summary

  def _load_pipelines(self) -> None:
    """Writes each DLT pipeline's code unit and `INCLUDES` evidence."""
    graphs: list[pipelines_queries.PipelineGraph] = []
    listed_ids: set[str] = set()
    workspace_code_paths = exported_pipeline_source_paths(self._graph, self._ws)
    for status in self._api.list_pipelines():
      pipeline_id = json_values.as_text(status.get("pipeline_id"))
      if pipeline_id is None:
        continue
      node_id = ids.dlt_pipeline(self._ws, pipeline_id)
      listed_ids.add(node_id)
      payload = self._get(node_id, self._api.get_pipeline, pipeline_id)
      if payload is None:
        continue
      spec = {**json_values.as_mapping(payload.get("spec")), "id": pipeline_id}
      clusters = json_values.as_list(spec.get("clusters"))
      texts: dict[str, str] = {}
      for cluster in map(json_values.as_mapping, clusters):
        texts.update(self._script_texts(cluster))
      graph = pipelines_queries.pipeline_graph(
          self._ws,
          spec,
          script_texts=texts,
          extractor_version=EXTRACTOR_VERSION,
          workspace_code_paths=workspace_code_paths,
          pre_filtered_code_paths=True,
      )
      for pattern in graph.unmatched_globs:
        self._report.warnings.append(
            f"Pipeline {node_id} glob {pattern!r} matched no exported code"
            " units"
        )
      evidence = self._with_includes_stem_fallback(graph.evidence)
      graph = dataclasses.replace(graph, evidence=evidence)
      self._pipeline_keys[pipeline_id] = graph.key
      self._keys.add(graph.key.key)
      graphs.append(graph)
    size = self._options.batch_size
    for start in range(0, len(graphs), size):
      batch = graphs[start : start + size]
      nodes = [graph.node for graph in batch]
      self._graph.mark_evidence_stale(
          [node.id for node in nodes], stages=[_S0], match_dst=False
      )
      self._write(
          [], nodes, itertools.chain.from_iterable(g.evidence for g in batch)
      )
    self._report.pipelines = len(graphs)
    # The `ws:<ws>/pipeline:` prefix of `ids.dlt_pipeline`.
    prefix = f"{ids.workspace(self._ws)}/pipeline:"
    self._report.deleted_pipelines = self._mark_deleted(
        model.NodeKind.CODE_UNIT, prefix, listed_ids
    )

  def _load_queries(self, output_dir: pathlib.Path) -> None:
    """Mirrors each saved query and writes its code unit as a unit."""
    listed_ids: set[str] = set()
    pending: list[model.Node] = []
    for entry in self._api.list_queries():
      query_id = json_values.as_text(entry.get("id"))
      if query_id is None:
        continue
      node_id = ids.query(self._ws, query_id)
      listed_ids.add(node_id)
      if self._sink.is_completed(node_id):
        self._report.resumed += 1
        continue
      payload = self._get(node_id, self._api.get_query, query_id)
      if payload is None:
        continue
      query = {**payload, "id": query_id}
      pending.append(pipelines_queries.query_unit(self._ws, query, output_dir))
      self._report.queries += 1
      if len(pending) >= self._options.batch_size:
        self._write_queries(pending)
    self._write_queries(pending)
    # The `ws:<ws>/query:` prefix of `ids.query`.
    prefix = f"{ids.workspace(self._ws)}/query:"
    self._mark_deleted(model.NodeKind.CODE_UNIT, prefix, listed_ids)

  def _write_queries(self, pending: list[model.Node]) -> None:
    """Writes and clears `pending` query nodes, each a completed unit."""
    units = [
        model.CompletedUnit(node.id, node.content_hash) for node in pending
    ]
    if units:
      self._write(units, pending)
    pending.clear()

  def _load_jobs(self, output_dir: pathlib.Path) -> None:
    """Writes every job, and marks stored jobs that are gone as deleted."""
    listed_ids: set[str] = set()
    for listed_job in self._api.list_jobs():
      raw_job_id = json_values.as_text(listed_job.get("job_id"))
      if raw_job_id is None:
        settings = json_values.as_mapping(listed_job.get("settings"))
        name = json_values.as_text(settings.get("name"))
        self._report.warnings.append(f"Job without a job_id: name={name!r}")
        continue
      job_id = ids.job(self._ws, raw_job_id)
      listed_ids.add(job_id)
      if self._sink.is_completed(job_id):
        self._report.resumed += 1
        self._keys.update(key for _, key in self._stored_tasks(job_id) if key)
        continue
      job = self._get(job_id, self._api.full_job, listed_job)
      if job is not None:
        self._load_job(job_id, raw_job_id, job, output_dir)
    # The `ws:<ws>/job:` prefix of `ids.job`.
    prefix = f"{ids.workspace(self._ws)}/job:"
    self._report.deleted_jobs = self._mark_deleted(
        model.NodeKind.JOB, prefix, listed_ids
    )

  def _load_job(
      self,
      job_id: str,
      raw_job_id: str,
      job: Mapping[str, object],
      output_dir: pathlib.Path,
      content_hash: str | None = None,
      *,
      redacted_paths: frozenset[json_values.JsonPath] = frozenset(),
  ) -> None:
    """Writes one job's nodes and evidence as one unit; see `build_job`."""
    settings = json_values.as_mapping(job.get("settings"))
    main_classes = (
        self._main_classes(output_dir)
        if job_graph.has_spark_jar_task(settings)
        else None
    )
    compute_keys, initial_catalogs = self._compute_settings(settings)
    built = job_graph.build_job(
        self._ws,
        job,
        compute_keys,
        extractor_version=EXTRACTOR_VERSION,
        main_classes=main_classes,
        initial_catalogs=initial_catalogs,
        redacted_paths=redacted_paths,
    )
    job_node, *task_nodes = built.nodes
    job_node = self._with_policies(job_node, raw_job_id, settings)
    task_nodes, evidence = self._with_code_loaded(task_nodes, built.evidence)
    for node in task_nodes:
      if (
          key := json_values.as_text(node.attrs.get("metastore_key"))
      ) and not _is_not_found_task(node.attrs):
        self._keys.add(key)
      if "initial_catalog" in node.attrs:
        self._report.initial_catalog_tasks += 1
      elif node.attrs.get("compute") == _ComputeKind.EXISTING_CLUSTER and (
          self._offline_key is not None or _is_not_found_task(node.attrs)
      ):
        self._report.initial_catalog_unknown_cluster_tasks += 1
    for problem in built.problems:
      if problem.kind == job_graph.ProblemKind.NO_RUNS and problem.task_key:
        task_id = ids.task(self._ws, raw_job_id, problem.task_key)
        self._report.tasks_without_runs[task_id] = problem.detail
      else:
        self._report.warnings.append(
            f"{job_id}: {problem.kind} task={problem.task_key}"
            f" detail={problem.detail}"
        )
    stored_task_ids = [task_id for task_id, _ in self._stored_tasks(job_id)]
    current_task_ids = {node.id for node in task_nodes}
    removed_tasks = [
        self._deleted_node(task_id, model.NodeKind.TASK)
        for task_id in stored_task_ids
        if task_id not in current_task_ids
    ]
    self._graph.mark_evidence_stale(
        [job_id, *stored_task_ids], stages=[_S0], match_dst=False
    )
    self._write(
        [model.CompletedUnit(job_id, content_hash)],
        [job_node, *task_nodes, *removed_tasks],
        evidence,
    )
    self._report.jobs += 1
    self._report.tasks += len(task_nodes)

  def _compute_settings(self, settings: Mapping[str, object]) -> tuple[
      dict[job_graph.ComputeRef, metastore_key.MetastoreKey],
      dict[job_graph.ComputeRef, str],
  ]:
    """Returns each compute entity's metastore key and set initial catalog."""
    keys: dict[job_graph.ComputeRef, metastore_key.MetastoreKey] = {}
    catalogs: dict[job_graph.ComputeRef, str | None] = {}
    offline = self._offline_key  # An offline load's key for all compute.
    for cluster in map(
        json_values.as_mapping,
        json_values.as_list(settings.get("job_clusters")),
    ):
      if cluster_key := json_values.as_text(cluster.get("job_cluster_key")):
        compute = job_graph.ComputeRef(_ComputeKind.JOB_CLUSTER, cluster_key)
        spec = json_values.as_mapping(cluster.get("new_cluster"))
        keys[compute] = offline or self._cluster_key(spec)
        catalogs[compute] = job_graph.initial_catalog(spec)
    for task in map(
        json_values.as_mapping, json_values.as_list(settings.get("tasks"))
    ):
      compute = job_graph.compute_of(task)
      nested = json_values.as_mapping(
          json_values.as_mapping(task.get("for_each_task")).get("task")
      )
      ref = compute.ref
      match compute.kind:
        case _ComputeKind.NEW_CLUSTER:
          spec = json_values.as_mapping((nested or task).get("new_cluster"))
          keys[compute] = offline or self._cluster_key(spec)
          catalogs[compute] = job_graph.initial_catalog(spec)
        case _ComputeKind.EXISTING_CLUSTER if ref:
          keys[compute] = offline or self._existing_cluster_key(ref)
          # Filled by `_existing_cluster_key`; never offline.
          catalogs[compute] = self._cluster_catalogs.get(ref)
        case _ComputeKind.WAREHOUSE if ref:
          keys[compute] = offline or self._warehouse_key(ref)
        case _ComputeKind.PIPELINE if ref:
          keys[compute] = offline or self._pipeline_key(ref)
    return keys, {
        compute: catalog for compute, catalog in catalogs.items() if catalog
    }

  def _cluster_key(
      self, spec: Mapping[str, object]
  ) -> metastore_key.MetastoreKey:
    """Returns the key of a cluster spec, with the global init scripts."""
    settings, flags = metastore_key.cluster_settings(
        spec,
        global_scripts=self._global_scripts,
        script_texts=self._script_texts(spec),
    )
    return metastore_key.resolve(
        self._ws, settings, flags=(*flags, *self._cluster_flags)
    )

  def _existing_cluster_key(
      self, cluster_id: str
  ) -> metastore_key.MetastoreKey:
    """Returns the key of a cluster by ID, fetching one not listed."""
    if cluster_id not in self._cluster_keys:
      spec = self._get(
          f"cluster:{cluster_id}", self._api.get_cluster, cluster_id
      )
      self._cluster_keys[cluster_id] = (
          self._cluster_key(spec)
          if spec is not None
          else _unknown_key(self._ws, CLUSTER_NOT_FOUND)
      )
      if spec is not None:
        self._cluster_catalogs[cluster_id] = job_graph.initial_catalog(spec)
    return self._cluster_keys[cluster_id]

  def _warehouse_key(self, warehouse_id: str) -> metastore_key.MetastoreKey:
    """Returns the key of a SQL warehouse by ID."""
    warehouse = self._warehouses.get(warehouse_id)
    if warehouse is None:
      return _unknown_key(self._ws, WAREHOUSE_NOT_FOUND)
    if json_values.is_true(warehouse.get("enable_serverless_compute")):
      return metastore_key.resolve(self._ws, [], serverless=True)
    return metastore_key.resolve(
        self._ws, self._warehouse_settings, flags=self._warehouse_flags
    )

  def _pipeline_key(self, pipeline_id: str) -> metastore_key.MetastoreKey:
    """Returns the key of a DLT pipeline by ID."""
    return self._pipeline_keys.get(pipeline_id) or _unknown_key(
        self._ws, PIPELINE_NOT_FOUND
    )

  def _script_texts(self, spec: Mapping[str, object]) -> dict[str, str]:
    """Returns the readable init scripts of a cluster spec, by location."""
    texts: dict[str, str] = {}
    for ref in metastore_key.init_script_refs(spec):
      text = self._script_text(ref) if ref.readable else None
      if text is None:
        self._report.unreadable_init_scripts.add(ref.location)
      else:
        texts[ref.location] = text
    return texts

  def _script_text(self, ref: metastore_key.InitScriptRef) -> str | None:
    """Returns a workspace or DBFS init script, or None if unreadable.

    A script that cannot be read is reported, unless the credentials failed.

    Args:
      ref: A readable init script entry of a cluster spec.

    Returns:
      The script's text, or None if it could not be read.

    Raises:
      rest_retry.ApiError: If the credentials fail.
    """
    if ref.location not in self._scripts:
      self._scripts[ref.location] = None
      try:
        if ref.location_type == "workspace":
          content = self._ws_api.export_source(ref.path)
        else:
          content = self._ws_api.dbfs_read(
              ref.path, max_bytes=_MAX_SCRIPT_BYTES
          )
        self._scripts[ref.location] = content.decode("utf-8")
      except ValueError as error:  # A relative path, or not UTF-8.
        self._fail(ref.location, str(error))
      except rest_retry.PermanentApiError as error:
        if error.credentials_failed:
          raise
        self._fail(ref.location, error.message, error.status)
    return self._scripts[ref.location]

  def _with_policies(
      self,
      job_node: model.Node,
      raw_job_id: str,
      settings: Mapping[str, object],
  ) -> model.Node:
    """Returns the job node with the policy compliance of its job clusters."""
    policies: dict[str, str] = {}
    for cluster in map(
        json_values.as_mapping,
        json_values.as_list(settings.get("job_clusters")),
    ):
      cluster_key = json_values.as_text(cluster.get("job_cluster_key"))
      spec = json_values.as_mapping(cluster.get("new_cluster"))
      if cluster_key and (
          policy_id := json_values.as_text(spec.get("policy_id"))
      ):
        policies[cluster_key] = policy_id
    if not policies or not self._options.check_policy_compliance:
      return job_node
    compliance = self._get(job_node.id, self._api.job_compliance, raw_job_id)
    if compliance is None:
      return job_node
    clusters = dict(json_values.as_mapping(job_node.attrs.get("job_clusters")))
    for check in map(
        json_values.as_mapping,
        json_values.as_list(compliance.get("job_cluster_checks")),
    ):
      cluster_key = json_values.as_text(check.get("job_cluster_key"))
      if cluster_key in policies and cluster_key in clusters:
        name = f"{job_node.id}/job_cluster:{cluster_key}"
        clusters[cluster_key] = {
            **json_values.as_mapping(clusters[cluster_key]),
            "policy": self._policy(name, policies[cluster_key], check),
        }
    attrs = {**job_node.attrs, "job_clusters": clusters}
    return dataclasses.replace(job_node, attrs=attrs)

  def _policy(
      self, name: str, policy_id: str, compliance: Mapping[str, object]
  ) -> dict[str, object]:
    """Returns the `policy` attrs of a compliance check; drift is reported."""
    compliant = json_values.is_true(compliance.get("is_compliant"))
    violations = dict(json_values.as_mapping(compliance.get("violations")))
    if not compliant:
      self._report.drift.append(PolicyDrift(name, policy_id, violations))
    return {"id": policy_id, "compliant": compliant, "violations": violations}

  def _with_code_loaded(
      self, nodes: list[model.Node], evidence: Sequence[model.Evidence]
  ) -> tuple[list[model.Node], tuple[model.Evidence, ...]]:
    """Returns `(nodes, evidence)` with `code_loaded` and extension fallback."""
    target_ids = [
        row.dst_id for row in evidence if row.edge_kind == model.EdgeKind.RUNS
    ]
    if not target_ids:
      return nodes, tuple(evidence)
    existing_ids, loaded_ids = self._query_target_status(target_ids)
    resolved_evidence, newly_loaded = self._resolve_evidence_by_stem(
        evidence, existing_ids, edge_kind=model.EdgeKind.RUNS
    )
    loaded = loaded_ids | newly_loaded
    targets = {
        row.src_id: row.dst_id
        for row in resolved_evidence
        if row.edge_kind == model.EdgeKind.RUNS
    }
    marked: list[model.Node] = []
    for node in nodes:
      if node.id in targets:
        attrs = {**node.attrs, "code_loaded": targets[node.id] in loaded}
        marked.append(dataclasses.replace(node, attrs=attrs))
      else:
        marked.append(node)
    return marked, resolved_evidence

  def _with_includes_stem_fallback(
      self, evidence: Sequence[model.Evidence]
  ) -> tuple[model.Evidence, ...]:
    """Resolves missing DLT pipeline `INCLUDES` targets via stem fallback."""
    target_ids = [
        row.dst_id
        for row in evidence
        if row.edge_kind == model.EdgeKind.INCLUDES
    ]
    if not target_ids:
      return tuple(evidence)
    existing_ids, _ = self._query_target_status(target_ids)
    resolved_evidence, _ = self._resolve_evidence_by_stem(
        evidence, existing_ids, edge_kind=model.EdgeKind.INCLUDES
    )
    return resolved_evidence

  def _query_target_status(
      self, target_ids: Sequence[str]
  ) -> tuple[set[str], set[str]]:
    """Returns `(existing_ids, loaded_ids)` among `target_ids` in `node`."""
    rows = self._graph.connection.execute(
        "SELECT id,"
        " coalesce(json_extract_string(attrs, '$.deleted'), '') <> 'true'"
        " AND coalesce(json_extract_string(attrs, '$.export_status'), '') <>"
        " 'failed'"
        " FROM node WHERE list_contains(?, id)",
        [list(target_ids)],
    ).fetchall()
    existing_ids = {node_id for node_id, _ in rows}
    loaded_ids = {node_id for node_id, is_loaded in rows if is_loaded}
    return existing_ids, loaded_ids

  def _resolve_evidence_by_stem(
      self,
      evidence: Sequence[model.Evidence],
      existing_ids: Container[str],
      *,
      edge_kind: model.EdgeKind,
  ) -> tuple[tuple[model.Evidence, ...], set[str]]:
    """Returns `evidence` with missing `nb:` targets resolved by stem."""
    nb_prefix = f"{ids.workspace(self._ws)}/nb:"

    def _needs_fallback(row: model.Evidence) -> bool:
      return (
          row.edge_kind == edge_kind
          and row.dst_id not in existing_ids
          and row.dst_id.startswith(nb_prefix)
      )

    if not any(_needs_fallback(row) for row in evidence):
      return tuple(evidence), set()
    by_stem = self._exported_units_by_stem()
    updated: list[model.Evidence] = []
    newly_loaded: set[str] = set()
    for row in evidence:
      if not _needs_fallback(row):
        updated.append(row)
        continue
      resolved = _resolve_row_by_stem(
          row, by_stem, suffix_fallback=self._suffix_fallback
      )
      if resolved is None:
        updated.append(row)
        continue
      resolved_row, by_suffix = resolved
      updated.append(resolved_row)
      newly_loaded.add(resolved_row.dst_id)
      self._report.stem_fallbacks += 1
      if by_suffix:
        self._report.suffix_fallbacks += 1
    return tuple(updated), newly_loaded

  def _exported_units_by_stem(self) -> dict[str, list[StemCandidate]]:
    """Returns active exported workspace candidates grouped by stem."""
    if self._units_by_stem is None:
      self._units_by_stem = exported_units_by_stem(self._graph, self._ws)
    return self._units_by_stem

  def _main_classes(self, output_dir: pathlib.Path) -> dict[str, str]:
    """Returns the Scala code unit that declares each top-level class.

    Built on first use from the mirror files of active exported code units
    whose path ends in `.scala` or whose language is `SCALA`, so a run without
    JAR tasks reads none. `.ipynb` mirrors are skipped: they hold notebook
    JSON, whose code is in strings. A class declared in several units maps to
    the one with the lowest path, and the report gets a warning.

    Args:
      output_dir: The output directory that mirror paths are relative to.

    Returns:
      The code unit ID, by fully qualified class or object name.
    """
    if self._main_class_units is None:
      self._main_class_units, warnings = _index_main_classes(
          self._graph, self._ws, output_dir
      )
      self._report.warnings.extend(warnings)
    return self._main_class_units

  def _stored_tasks(self, job_id: str) -> list[tuple[str, str | None]]:
    """Returns a job's active stored tasks and their live metastore keys."""
    rows = self._graph.connection.execute(
        "SELECT id, json_extract_string(attrs, '$.metastore_key'),"
        " json_extract_string(attrs, '$.metastore_key_source.flags') FROM node"
        " WHERE kind = ? AND starts_with(id, ?)"
        " AND coalesce(json_extract_string(attrs, '$.deleted'), '') <> 'true'",
        [model.NodeKind.TASK.value, f"{job_id}/task:"],
    ).fetchall()
    return [
        (
            task_id,
            None
            if not _NOT_FOUND_FLAGS.isdisjoint(_parse_flags(flags_json))
            else key,
        )
        for task_id, key, flags_json in rows
    ]

  def _apply_workspace_only_key(self) -> None:
    """Gives tasks whose compute is gone the workspace's only known key.

    A deleted cluster, warehouse or pipeline says nothing about its metastore,
    so such a task gets `unknown:<ws>` with a `*_not_found` flag. When every
    compute entity that could be read uses one known key (and none has an
    unresolved `unknown:<ws>` configuration), that key is the best estimate for
    the gone one too (design §5.2), and keeping `unknown:<ws>` would split each
    table the task touches into two Dataset nodes. The task gets that key and
    the `workspace_only_key` flag; its `*_not_found` flag stays. With several
    keys, an unresolved live configuration, or no known key, the task keeps
    `unknown:<ws>` and `unknown:<ws>` joins `metastore_keys`. Stored tasks of
    earlier attempts are covered too.
    """
    unknown = ids.metastore_unknown(self._ws)
    rows = self._graph.connection.execute(
        "SELECT id, json_extract_string(attrs, '$.metastore_key_source.flags')"
        " FROM node WHERE kind = ? AND workspace_id = ?"
        " AND json_extract_string(attrs, '$.metastore_key') = ?"
        " AND coalesce(json_extract_string(attrs, '$.deleted'), '') <> 'true'"
        " ORDER BY id",
        [model.NodeKind.TASK.value, self._ws, unknown],
    ).fetchall()
    not_found = [
        (task_id, flags)
        for task_id, flags_json in rows
        if not _NOT_FOUND_FLAGS.isdisjoint(flags := _parse_flags(flags_json))
    ]
    if not not_found:
      return
    known = sorted(self._keys)
    if len(known) != 1 or known[0] == unknown:
      self._keys.add(unknown)
      return
    patches = [
        model.Node(
            id=task_id,
            kind=model.NodeKind.TASK,
            created_stage=_S0,
            workspace_id=self._ws,
            attrs={
                "metastore_key": known[0],
                "metastore_key_source": {
                    "flags": sorted({*flags, WORKSPACE_ONLY_KEY})
                },
            },
        )
        for task_id, flags in not_found
    ]
    # A merge-patch: `metastore_key_source` keeps its other fields.
    self._graph.upsert_nodes(patches)
    self._report.workspace_only_key_tasks = len(patches)

  def _deleted_node(self, node_id: str, kind: model.NodeKind) -> model.Node:
    """Returns a node patch that sets `deleted: True`."""
    return model.Node(
        id=node_id,
        kind=kind,
        created_stage=_S0,
        workspace_id=self._ws,
        attrs={"deleted": True},
    )

  def _mark_deleted(
      self, kind: model.NodeKind, prefix: str, listed_ids: set[str]
  ) -> int:
    """Marks stored nodes that are gone deleted, and their evidence stale.

    Units derived from ADF (`id_derived`) are left to `_load_adf_graph`.

    Args:
      kind: The kind of the nodes: jobs, or pipeline/query code units.
      prefix: The ID prefix of the workspace's nodes of that kind.
      listed_ids: The IDs the workspace still lists.

    Returns:
      The number of nodes newly marked deleted.
    """
    rows = self._graph.connection.execute(
        "SELECT id FROM node WHERE kind = ? AND starts_with(id, ?) AND"
        " coalesce(json_extract_string(attrs, '$.deleted'), '') <> 'true' AND"
        " coalesce(json_extract_string(attrs, '$.id_derived'), '') <> 'true'",
        [kind.value, prefix],
    ).fetchall()
    gone = sorted({node_id for (node_id,) in rows} - listed_ids)
    if not gone:
      return 0
    task_ids: list[str] = []
    for node_id in gone:
      task_ids += [task_id for task_id, _ in self._stored_tasks(node_id)]
    self._graph.mark_evidence_stale(
        [*gone, *task_ids], stages=[_S0], match_dst=False
    )
    deleted = [
        *(self._deleted_node(node_id, kind) for node_id in gone),
        *(
            self._deleted_node(task_id, model.NodeKind.TASK)
            for task_id in task_ids
        ),
    ]
    self._write([], deleted)
    return len(gone)

  def _write(
      self,
      units: Iterable[model.CompletedUnit],
      nodes: Iterable[model.Node],
      evidence: Iterable[model.Evidence] = (),
  ) -> None:
    """Writes a batch in which each node replaces its object-valued attrs.

    Node attrs are merge-patched (RFC 7396): an object attr written again
    would keep the keys that are gone (a removed cluster, a lost policy), and
    `deleted` would stay set. A rewritten task would also keep optional attrs
    that no longer apply (`code_loaded`, `git_path`, `main_class_name`,
    `initial_catalog`). A reset entry before each node clears them.

    Args:
      units: The units the batch completes.
      nodes: The nodes to write.
      evidence: The evidence to write.
    """
    rows: list[model.Node] = []
    for node in nodes:
      reset: dict[str, object] = {
          key: None
          for key, value in node.attrs.items()
          if isinstance(value, Mapping)
      }
      reset["deleted"] = None
      if node.kind == model.NodeKind.TASK and "runs_status" in node.attrs:
        reset.update(dict.fromkeys(_OPTIONAL_TASK_ATTRS))
      rows += [dataclasses.replace(node, attrs=reset), node]
    self._sink.write_batch(units, nodes=rows, evidence=evidence)

  def _get(
      self,
      name: str,
      fetch: Callable[[_Arg], Mapping[str, object]],
      arg: _Arg,
  ) -> Mapping[str, object] | None:
    """Returns `fetch(arg)`, or None after reporting a failure of `name`."""
    try:
      return fetch(arg)
    except rest_retry.PermanentApiError as error:
      if not _is_object_error(error):
        raise
      self._fail(name, error.message, error.status)
      return None

  def _fail(self, name: str, error: str, status: int | None = None) -> None:
    """Reports that `name` could not be fetched or read."""
    self._report.failures.append(SkeletonFailure(name, error, status))


class SkeletonStage:
  """Stage S0: loads workspace code, then the jobs skeleton, per workspace.

  A workspace with a `local_dir` loads its code from the local folder. With no
  `profile` too, it is loaded offline, with no REST request: its code, the
  dumped `jobs/<job_id>.json` beside `local_dir` if any, and its
  `metastore_key` (if set) as its only `metastore_keys` entry. With a
  `profile`, its jobs skeleton still comes from REST (hybrid mode).

  With `adf_dump` set, the stage then reads the ADF dump offline, secrets
  replaced and runs reduced, writes its report to
  `skeleton/adf_dump_report.json`, and writes its pipelines, activities and
  notebook `RUNS` (`adf_graph`), one batch per factory. First, with or without
  `adf_dump`, it deletes the rows of factories that an older ADF dump reader
  wrote (`GraphStore.purge_older_adf_rows`).
  """

  def __init__(
      self, client_factory: ClientFactory = code_loader.make_rest_client
  ) -> None:
    """Initializes the stage.

    Args:
      client_factory: Opens each workspace's REST client; by default one that
        authenticates with the workspace's CLI profile.
    """
    self._client_factory = client_factory

  @property
  def name(self) -> model.StageName:
    """The stage this class implements."""
    return _S0

  @property
  def extractor_version(self) -> str:
    """The version recorded with each run."""
    return EXTRACTOR_VERSION

  def run(self, context: pipeline.StageContext) -> dict[str, int]:
    """Runs the code and skeleton loaders per workspace, then the ADF reader.

    Args:
      context: The run's store, config, options and progress.

    Returns:
      Counts of this attempt, summed over the workspaces (`jobs_repaired`: the
      dumped job files loaded after dropping dumper marker lines, each also
      logged as a warning), and the `adf_*` counts of the ADF dump if the
      config names one, with the `adf_pipeline_nodes`, `adf_activity_nodes`,
      `adf_dlt_units` (derived DLT units only; a loaded pipeline that DLT calls
      link to counts with its workspace's pipelines), `adf_runs_evidence` and
      `adf_observed_runs_evidence` written; `adf_older_reader_evidence_purged`,
      `adf_older_reader_units_purged` and `adf_older_reader_nodes_purged` too
      if the purge of older ADF reader rows deleted any.

    Raises:
      ValueError: If an option is unknown or invalid.
      rest_retry.ApiError: If a workspace load fails.
      adf_dump.Error: If the configured ADF dump cannot be read.
    """
    code_options, skeleton_options = split_options(context.options)
    purge = context.store.purge_older_adf_rows(adf_dump.READER_VERSION)
    # The purged units are no longer completed: a resume rewrites them.
    context = dataclasses.replace(
        context, completed_unit_ids=context.completed_unit_ids - purge.units
    )
    counts: collections.Counter[str] = collections.Counter(
        _older_adf_reader_counts(context, purge)
    )
    for workspace in context.config.workspaces:
      export, report = self._load_workspace(
          context, workspace, code_options, skeleton_options
      )
      for path, lines in sorted(report.repaired_job_files.items()):
        context.logger.warning(
            "%s: repaired %d line(s) that the dumper redacted", path, lines
        )
      counts.update(
          code_units_exported=export.exported,
          jobs_loaded=report.jobs,
          jobs_repaired=len(report.repaired_job_files),
          tasks_without_runs=len(report.tasks_without_runs),
          pipelines_loaded=report.pipelines,
          queries_loaded=report.queries,
          skeleton_failures=len(report.failures),
          initial_catalog_tasks=report.initial_catalog_tasks,
          initial_catalog_unknown_cluster_tasks=(
              report.initial_catalog_unknown_cluster_tasks
          ),
      )
    adf_path = context.config.adf_dump
    if adf_path is not None:
      dump = adf_dump.read_adf_dump(adf_path)
      report_path = context.config.output_dir / _REPORT_DIR / _ADF_REPORT_NAME
      report_path.parent.mkdir(parents=True, exist_ok=True)
      report_path.write_text(dump.report.to_json(), encoding="utf-8")
      for warning in dump.report.warnings:
        context.logger.warning("ADF dump %s: %s", adf_path, warning)
      if dump.report.warnings_omitted:
        context.logger.warning(
            "ADF dump %s: %d further warning(s) omitted",
            adf_path,
            dump.report.warnings_omitted,
        )
      counts.update(
          adf_factories=len(dump.factories),
          adf_linked_services=len(dump.linked_services),
          adf_pipelines=len(dump.pipelines),
          adf_activities=sum(map(len, dump.activities.values())),
          adf_datasets=len(dump.datasets),
          adf_triggers=len(dump.triggers),
          adf_integration_runtimes=len(dump.integration_runtimes),
          adf_dataflows=len(dump.dataflows),
          adf_bad_lines=dump.report.bad_lines.total(),
          adf_runs=dump.report.runs_total,
          adf_runs_unmatched=dump.report.runs_unmatched,
          adf_parameter_sets=dump.report.parameter_sets,
          adf_secrets_replaced=dump.report.secrets_replaced.total(),
      )
      counts.update(_load_adf_graph(context, dump))
    return dict(counts)

  def _load_workspace(
      self,
      context: pipeline.StageContext,
      workspace: config.WorkspaceConfig,
      code_options: code_loader.CodeLoaderOptions,
      skeleton_options: SkeletonOptions,
  ) -> tuple[code_loader.ExportReport, SkeletonReport]:
    """Loads one workspace's code and skeleton over one REST client.

    A workspace with a `local_dir` loads its code from disk first. If it has no
    `profile`, it gets an empty skeleton report, no REST client is opened, and
    its `metastore_key` (if set) is written as the `workspace` node's only
    `metastore_keys` entry; if unset, `metastore_keys` is removed so that a
    previously configured override does not outlive its config.

    Args:
      context: The run's store, config, options and progress.
      workspace: The workspace to load.
      code_options: The code loader options.
      skeleton_options: The skeleton loader options.

    Returns:
      The code export report and the skeleton report.
    """
    output_dir = context.config.output_dir
    if workspace.local_dir is None:
      with self._client_factory(workspace, code_options) as client:
        export = code_loader.load_workspace_code(
            context.store,
            context,
            workspace,
            workspace_api.WorkspaceApi(client),
            code_options,
            output_dir,
        )
        report = _load_live_skeleton(
            context, workspace, client, skeleton_options
        )
      return export, report
    export = code_loader.load_local_workspace_code(
        context.store, context, workspace, code_options, output_dir
    )
    if workspace.profile is None:
      context.write_batch([], nodes=[_metastore_override_node(workspace)])
      jobs_dir = workspace.local_dir.parent / _JOBS_DIR
      load = _offline_load(context, workspace)
      report = load.run_offline(jobs_dir, output_dir)
      _write_report(output_dir, report)
      return export, report
    with self._client_factory(workspace, code_options) as client:
      report = _load_live_skeleton(context, workspace, client, skeleton_options)
    return export, report


def _older_adf_reader_counts(
    context: pipeline.StageContext, purge: store.AdfPurge
) -> dict[str, int]:
  """Returns the counts of `purge`, empty if it deleted nothing; logs them."""
  if not purge.deleted_any:
    return {}
  counts = {
      "adf_older_reader_evidence_purged": purge.evidence_deleted,
      "adf_older_reader_units_purged": len(purge.units),
      "adf_older_reader_nodes_purged": purge.nodes_deleted,
  }
  context.logger.warning(
      "Deleted the rows that an older ADF dump reader wrote: %s, units e.g. %s",
      counts,
      ", ".join(sorted(purge.units)[:5]) or "none",
  )
  return counts


def _load_live_skeleton(
    context: pipeline.StageContext,
    workspace: config.WorkspaceConfig,
    client: workspace_api.JsonClient,
    options: SkeletonOptions,
) -> SkeletonReport:
  """Runs `load_workspace_skeleton` for `workspace` over REST `client`."""
  return load_workspace_skeleton(
      context.store,
      context,
      workspace,
      skeleton_api.SkeletonApi(client),
      workspace_api.WorkspaceApi(client),
      options,
      context.config.output_dir,
  )


class _OfflineClient:
  """The REST client of an offline workspace, which must send no request."""

  def get_json(
      self, path: str, params: Mapping[str, str] | None = None
  ) -> dict[str, object]:
    raise RuntimeError(
        f"Offline S0 must not call the REST API: {path} {params}"
    )


def _offline_load(
    context: pipeline.StageContext, workspace: config.WorkspaceConfig
) -> _SkeletonLoad:
  """Returns the load of an offline workspace's dumped jobs.

  Every compute entity gets the workspace's `metastore_key` (else
  `builtin:<ws>`), policy compliance is not checked, and stem fallback may
  match a path suffix.

  Args:
    context: The S0 run's context.
    workspace: The workspace, with a `local_dir` and no `profile`.
  """
  client = _OfflineClient()
  key = workspace.metastore_key or ids.metastore_builtin(workspace.id)
  return _SkeletonLoad(
      context.store,
      context,
      workspace.id,
      skeleton_api.SkeletonApi(client),
      workspace_api.WorkspaceApi(client),
      SkeletonOptions(check_policy_compliance=False),
      metastore_key_override=workspace.metastore_key,
      suffix_fallback=True,
      offline_key=metastore_key.MetastoreKey(key, None, ()),
  )


def _parse_job_file(
    raw: bytes,
) -> tuple[Mapping[str, object], str, ipynb_repair.RepairedJson | None]:
  """Returns the job, `job_id` and repair (or None) of a file; or ValueError."""
  repaired = None
  try:
    parsed = json.loads(raw)
  except ValueError:  # Bad JSON or UTF-8, maybe only the dumper's.
    if (repaired := ipynb_repair.repair_redacted_json(raw)) is None:
      raise
    parsed = repaired.value
  job = json_values.as_mapping(parsed)
  if (raw_job_id := json_values.as_text(job.get("job_id"))) is None:
    raise ValueError(f"no usable job_id: {job.get('job_id')!r}")
  return job, raw_job_id, repaired


def _write_report(output_dir: pathlib.Path, report: SkeletonReport) -> None:
  """Writes `report` to `skeleton/<ws>/skeleton_report.json`."""
  ws_dir = code_mirror.sanitize_component(report.workspace_id)
  path = output_dir / _REPORT_DIR / ws_dir / _REPORT_NAME
  path.parent.mkdir(parents=True, exist_ok=True)
  path.write_text(report.to_json(), encoding="utf-8")


def _index_main_classes(
    graph: store.GraphStore, workspace_id: str, output_dir: pathlib.Path
) -> tuple[dict[str, str], list[str]]:
  """Returns the index of `_SkeletonLoad._main_classes` and its warnings."""
  path_sql = "lower(coalesce(json_extract_string(attrs, '$.path'), ''))"
  local_path_sql = (
      "lower(coalesce(json_extract_string(attrs, '$.local_path'), ''))"
  )
  language_sql = "upper(coalesce(json_extract_string(attrs, '$.language'), ''))"
  rows = graph.connection.execute(
      "SELECT id, json_extract_string(attrs, '$.local_path') FROM node"
      " WHERE kind = ? AND workspace_id = ?"
      f" AND {ACTIVE_EXPORTED_CODE_UNIT_SQL}"
      f" AND (ends_with({path_sql}, '.scala') OR {language_sql} = 'SCALA')"
      f" AND NOT ends_with({local_path_sql}, '.ipynb')"
      " ORDER BY json_extract_string(attrs, '$.path'), id",
      [model.NodeKind.CODE_UNIT.value, workspace_id],
  ).fetchall()
  warnings: list[str] = []
  declaring: dict[str, list[str]] = collections.defaultdict(list)
  for node_id, local_path in rows:
    if local_path is None or not code_mirror.is_mirror_file(
        output_dir, local_path
    ):
      continue
    try:
      code = (output_dir / local_path).read_text(
          encoding="utf-8", errors="replace"
      )
    except OSError as error:
      warnings.append(f"Cannot read {local_path} for main classes: {error}")
      continue
    for name in scala_entrypoints.declared_classes(code):
      declaring[name].append(node_id)
  for name, unit_ids in declaring.items():
    if len(unit_ids) > 1:
      warnings.append(
          f"Main class {name} is declared in {len(unit_ids)} code units"
          f" ({', '.join(unit_ids)}); linking {unit_ids[0]}"
      )
  return {name: unit_ids[0] for name, unit_ids in declaring.items()}, warnings


def _load_adf_graph(
    context: pipeline.StageContext, dump: adf_dump.AdfDump
) -> collections.Counter[str]:
  """Writes the ADF pipelines and activities of `dump`, one batch per factory.

  A factory's batch completes the unit `adf:<factory>`, and is skipped if an
  earlier attempt of the run completed it; its stored S0 evidence is marked
  stale first, also that of the DLT units derived from its Web calls, and a
  derived unit it no longer gives is marked `deleted`. A notebook or Python
  file path links to the exported code unit it names in the workspace, else to
  an exported one found by stem as for a job task's path (by suffix too in a
  `local_dir` workspace), else to the unit it names; a main class to the Scala
  unit that declares it, as for a `spark_jar` task. Cluster keys come from the
  `ws:<id>` nodes' `clusters`. A DLT call links to the loaded (not derived or
  deleted) pipeline of its configured workspace and name, the first by ID if
  several have the name (a warning names the shared names that calls link).
  The report goes to `skeleton/adf_graph_report.json`.

  Args:
    context: The S0 run's context.
    dump: The ADF dump.

  Returns:
    The `adf_graph.AdfGraph` counts of the factories written.
  """
  workspaces = {ws.id: ws for ws in context.config.workspaces}
  workspace_by_host = {
      host: ws.id
      for ws in workspaces.values()
      if (host := adf_graph.host_name(ws.host)) is not None
  }
  units_by_stem: dict[str, dict[str, list[StemCandidate]]] = {}

  def resolve_unit(workspace_id: str, path: str, task_type: str) -> str:
    if workspace_id not in units_by_stem:
      units_by_stem[workspace_id] = exported_units_by_stem(
          context.store, workspace_id
      )
    by_stem = units_by_stem[workspace_id]
    normalized = ids.normalize_workspace_path(path)
    unit_id = ids.code_unit(workspace_id, normalized)
    stem = strip_code_extension(normalized)
    if any(c.node_id == unit_id for c in by_stem.get(stem, ())):
      return unit_id
    suffix_fallback = workspaces[workspace_id].local_dir is not None
    found = resolve_by_stem(
        by_stem,
        normalized,
        task_type=task_type,
        suffix_fallback=suffix_fallback,
    )
    return found or unit_id

  main_classes: dict[str, dict[str, str]] = {}

  def main_class_unit(workspace_id: str, name: str) -> str | None:
    if workspace_id not in main_classes:
      main_classes[workspace_id], warnings = _index_main_classes(
          context.store, workspace_id, context.config.output_dir
      )
      for warning in warnings:
        context.logger.warning("ADF main classes: %s", warning)
    return main_classes[workspace_id].get(name)

  cluster_keys: dict[str, dict[str, str]] = {}
  for workspace_id, clusters in context.store.connection.execute(
      "SELECT workspace_id, json_extract(attrs, '$.clusters') FROM node"
      " WHERE kind = ? AND json_extract(attrs, '$.clusters') IS NOT NULL",
      [model.NodeKind.WORKSPACE.value],
  ).fetchall():
    cluster_keys[workspace_id] = {
        cluster_id: key
        for cluster_id, entry in json_values.as_mapping(
            json.loads(clusters)
        ).items()
        if (
            key := json_values.as_text(
                json_values.as_mapping(entry).get("metastore_key")
            )
        )
    }
  counts: collections.Counter[str] = collections.Counter()
  known_dlt_pipelines, shared_by_unit = _load_known_dlt_pipelines(
      context.store, list(workspaces)
  )
  graphs, report = adf_graph.build_adf_graph(
      dump,
      workspace_by_host,
      resolve_unit,
      main_class_unit=main_class_unit,
      cluster_keys=cluster_keys,
      # Read once per workspace.
      pipeline_source_paths=functools.cache(
          functools.partial(exported_pipeline_source_paths, context.store)
      ),
      known_dlt_pipelines=known_dlt_pipelines,
      extractor_version=EXTRACTOR_VERSION,
  )
  run_targets = {
      row.dst_id
      for row in itertools.chain.from_iterable(g.evidence for g in graphs)
      if row.edge_kind == model.EdgeKind.RUNS
  }
  # Only the shared names of the pipelines that calls link to.
  shared = sorted(
      label for unit, label in shared_by_unit.items() if unit in run_targets
  )
  if shared:
    context.logger.warning(
        "ADF DLT calls: %d pipeline name(s) are shared, linking the first"
        " pipeline by ID, e.g. %s",
        len(shared),
        ", ".join(shared[:5]),
    )
  # `run` has made the folder for the dump report.
  report_path = context.config.output_dir / _REPORT_DIR / _ADF_GRAPH_REPORT_NAME
  report_path.write_text(report.to_json(), encoding="utf-8")
  for graph in graphs:
    # The `adf:<factory>` prefix of `ids.adf_pipeline`.
    unit_id = f"adf:{graph.factory}"
    if context.is_completed(unit_id):
      continue
    _write_adf_factory(context, graph, unit_id)
    counts.update(graph.counts)
  return counts


def _load_known_dlt_pipelines(
    graph: store.GraphStore, workspace_ids: Sequence[str]
) -> tuple[dict[str, dict[str, adf_graph.KnownPipeline]], dict[str, str]]:
  """Returns the loaded DLT pipelines by name by workspace, and shared names."""
  # Loaded: not derived and not deleted. Of the pipelines of a workspace that
  # share a name the first by ID wins; the second mapping gives the winner's
  # unit ID the warning label of its name.
  known: dict[str, dict[str, adf_graph.KnownPipeline]] = {}
  shared_by_unit: dict[str, str] = {}
  for workspace_id, name, unit_id, key in graph.connection.execute(
      "SELECT workspace_id, json_extract_string(attrs, '$.name'), id,"
      " json_extract_string(attrs, '$.metastore_key') FROM node"
      " WHERE kind = ? AND list_contains(?::VARCHAR[], workspace_id)"
      " AND json_extract_string(attrs, '$.source') = 'pipeline'"
      " AND json_extract_string(attrs, '$.name') IS NOT NULL"
      " AND coalesce(json_extract_string(attrs, '$.id_derived'), '') <> 'true'"
      " AND coalesce(json_extract_string(attrs, '$.deleted'), '') <> 'true'"
      " ORDER BY workspace_id, id",
      [model.NodeKind.CODE_UNIT.value, list(workspace_ids)],
  ).fetchall():
    by_name = known.setdefault(workspace_id, {})
    if name in by_name:
      shared_by_unit[by_name[name].unit_id] = f"{name!r} in ws:{workspace_id}"
    else:
      by_name[name] = adf_graph.KnownPipeline(unit_id, key)
  return known, shared_by_unit


def _write_adf_factory(
    context: pipeline.StageContext, graph: adf_graph.AdfGraph, unit_id: str
) -> None:
  """Replaces a factory's ADF rows by `graph`; tags its unit with the reader."""
  sql = context.store.connection.execute
  stored = sql(
      "SELECT id FROM node WHERE kind IN (?, ?) AND starts_with(id, ?)",
      [
          model.NodeKind.ADF_PIPELINE.value,
          model.NodeKind.ADF_ACTIVITY.value,
          f"{unit_id}/",
      ],
  ).fetchall()
  # The DLT units derived from the factory's Web calls in an earlier run.
  derived = dict(
      sql(
          "SELECT id, workspace_id FROM node WHERE kind = ?"
          " AND json_extract_string(attrs, '$.adf_factory') = ?"
          " AND coalesce(json_extract_string(attrs, '$.id_derived'), '') ="
          " 'true' ORDER BY id",
          [model.NodeKind.CODE_UNIT.value, graph.factory],
      ).fetchall()
  )
  written = {node.id for node in graph.nodes}
  # Units written now are staled too: another factory may have built them.
  # Evidence that only points at them (e.g. another factory's) stays.
  context.store.mark_evidence_stale(
      sorted({*(node_id for (node_id,) in stored), *derived, *written}),
      stages=[_S0],
      match_dst=False,
  )
  # A reset before each node: its attrs replace the stored ones instead of
  # being merge-patched (RFC 7396) into them; a derived unit that the factory
  # no longer gives is marked deleted.
  gone = [
      model.Node(
          node_id,
          model.NodeKind.CODE_UNIT,
          _S0,
          workspace_id=workspace_id,
          attrs={"deleted": True},
      )
      for node_id, workspace_id in derived.items()
      if node_id not in written
  ]
  rows = itertools.chain.from_iterable(
      (
          dataclasses.replace(
              node, attrs=dict.fromkeys(sorted({*node.attrs, "deleted"}))
          ),
          node,
      )
      for node in graph.nodes
  )
  context.write_batch(
      [model.CompletedUnit(unit_id, adf_dump.READER_VERSION)],
      nodes=itertools.chain(rows, gone),
      evidence=graph.evidence,
  )


def _metastore_override_node(workspace: config.WorkspaceConfig) -> model.Node:
  """Returns the `workspace` node patch that lists only its override key.

  Args:
    workspace: The workspace; without a `metastore_key`, the patch removes
      `metastore_keys` (RFC 7396 null), so standalone paths fall back to the
      built-in default.
  """
  keys = None if workspace.metastore_key is None else [workspace.metastore_key]
  return model.Node(
      id=ids.workspace(workspace.id),
      kind=model.NodeKind.WORKSPACE,
      created_stage=_S0,
      workspace_id=workspace.id,
      attrs={"metastore_keys": keys},
  )


def _by_id(
    entries: Iterable[Mapping[str, object]], field: str
) -> dict[str, Mapping[str, object]]:
  """Returns the entries that have a usable `field`, by its value."""
  return {
      entry_id: entry
      for entry in entries
      if (entry_id := json_values.as_text(entry.get(field))) is not None
  }


def _unknown_key(workspace_id: str, flag: str) -> metastore_key.MetastoreKey:
  """Returns `unknown:<ws>` with `flag`."""
  return metastore_key.MetastoreKey(
      ids.metastore_unknown(workspace_id), None, (flag,)
  )


def _is_not_found_task(attrs: Mapping[str, object]) -> bool:
  """Returns whether a task's `metastore_key_source.flags` has `*_not_found`."""
  source = json_values.as_mapping(attrs.get("metastore_key_source"))
  flags = json_values.as_list(source.get("flags"))
  return not _NOT_FOUND_FLAGS.isdisjoint(flags)


def _parse_flags(flags_json: str | None) -> list[str]:
  """Returns the flag strings from a JSON array column, or an empty list."""
  loaded = json.loads(flags_json) if flags_json else []
  return [flag for flag in json_values.as_list(loaded) if isinstance(flag, str)]


def _failure_sort_key(failure: SkeletonFailure) -> tuple[str, str, int]:
  """Returns a key that orders failures totally, None statuses first."""
  status = -1 if failure.status is None else failure.status
  return failure.name, failure.error, status


def _drift_sort_key(drift: PolicyDrift) -> tuple[str, str, str]:
  """Returns a key that orders drift records totally."""
  violations = json.dumps(drift.violations, sort_keys=True, default=str)
  return drift.name, drift.policy_id, violations


def _is_object_error(error: rest_retry.PermanentApiError) -> bool:
  """Returns whether `error` concerns one object, not the whole workspace.

  That is a 403 or 404, a 400 for an object that does not exist (see
  `ApiError.not_found`), or a malformed response to a sent request (no
  status, but an API path). A 401 or a token provider error is not.

  Args:
    error: An error of a `get` or compliance call.

  Returns:
    Whether the run can report the error and go on.
  """
  if error.status is None:
    return error.path is not None
  return error.status in rest_retry.OBJECT_SCOPED_STATUSES or error.not_found


def strip_code_extension(path: str) -> str:
  """Returns `path` without a trailing code extension like `.py`."""
  lower = path.lower()
  for ext in _CODE_EXTENSIONS:
    if lower.endswith(ext) and len(path) > len(ext):
      return path[: -len(ext)]
  return path


def _resolve_row_by_stem(
    row: model.Evidence,
    by_stem: Mapping[str, Sequence[StemCandidate]],
    *,
    suffix_fallback: bool = False,
) -> tuple[model.Evidence, bool] | None:
  """Returns `row` re-pointed to a compatible stem candidate, or None.

  Args:
    row: Evidence whose `nb:` target has no code unit.
    by_stem: Candidates by stem, from `exported_units_by_stem`.
    suffix_fallback: See `resolve_by_stem`.

  Returns:
    The re-pointed row and whether a trailing part of the target path matched,
    or None if no candidate is compatible.
  """
  original_path = ids.code_unit_path(row.dst_id)
  if not original_path:
    return None
  task_type = (
      json_values.as_text(row.payload.get("task_type")) if row.payload else None
  )
  match = _match_stem(
      by_stem,
      original_path,
      task_type=task_type,
      suffix_fallback=suffix_fallback,
  )
  if match is None:
    return None
  payload = {**(row.payload or {}), "resolved_from_path": original_path}
  resolved = dataclasses.replace(row, dst_id=match.node_id, payload=payload)
  return resolved, match.by_suffix


def _is_compatible_stem_candidate(
    original_path: str,
    candidate: StemCandidate,
    stem: str,
    *,
    task_type: str | None = None,
) -> bool:
  """Returns whether `candidate` is a compatible fallback for `original_path`.

  *   For `spark_python` or `sql` file tasks, only the matching file extension
      (`.py` / `.sql`) or an extensionless notebook in that language (`PYTHON` /
      `SQL`) is compatible — never `.ipynb`.
  *   For `notebook` tasks or DLT `INCLUDES`: an extensionless `original_path`
      matches any code extension on `stem`; a path with an explicit extension
      matches the same extension, `.ipynb`, or an extensionless notebook whose
      language (if set) matches the extension's language.

  Args:
    original_path: The missing target path from the task or library.
    candidate: The exported code unit sharing `stem`.
    stem: The extensionless stem path.
    task_type: `row.payload["task_type"]`, if from a job `RUNS` edge.
  """
  cand_ext = candidate.path[len(stem) :].lower()
  if task_type in _TASK_TYPE_LANGUAGE:
    expected_ext, expected_lang = _TASK_TYPE_LANGUAGE[task_type]
    if cand_ext == expected_ext:
      return True
    if not cand_ext:
      return candidate.language in (None, expected_lang)
    return False
  if original_path == stem:
    return True
  orig_ext = original_path[len(stem) :].lower()
  if not cand_ext:
    expected_lang = _EXTENSION_TO_LANGUAGE.get(orig_ext)
    if expected_lang is not None and candidate.language is not None:
      return candidate.language == expected_lang
    return True
  if orig_ext in (".py", ".ipynb"):
    return cand_ext in (".ipynb", ".py")
  return cand_ext in (".ipynb", orig_ext)


def _preferred_stem_candidate(
    candidates: Sequence[StemCandidate],
    stem: str,
    *,
    task_type: str | None = None,
) -> str:
  """Returns the deterministically preferred `node_id` among stem candidates.

  For `spark_python` and `sql` file tasks, prefers an exact-extension file
  (`.py` / `.sql`) before an extensionless notebook. Otherwise prefers `.ipynb`
  first, then exact extensionless `stem`, then `.py`, `.sql`, `.scala`, `.r`,
  breaking ties by `(path, node_id)`.

  Args:
    candidates: `StemCandidate` entries sharing `stem`.
    stem: The extensionless stem path.
    task_type: `row.payload["task_type"]`, if from a job `RUNS` edge.
  """

  def _rank(item: StemCandidate) -> tuple[int, str, str]:
    ext = item.path[len(stem) :].lower()
    if task_type in _TASK_TYPE_LANGUAGE:
      expected_ext, _ = _TASK_TYPE_LANGUAGE[task_type]
      priority = 0 if ext == expected_ext else 1
    else:
      priority = _STEM_EXTENSION_PRIORITY.get(ext, 6)
    return (priority, item.path, item.node_id)

  return min(candidates, key=_rank).node_id


def exported_pipeline_source_paths(
    graph: store.GraphStore, workspace_id: str
) -> list[str]:
  """Returns the sorted normalized DLT source paths of active exported units."""
  rows = graph.connection.execute(
      "SELECT json_extract_string(attrs, '$.path'),"
      " json_extract_string(attrs, '$.object_type') FROM node WHERE kind = ?"
      f" AND workspace_id = ? AND {ACTIVE_EXPORTED_CODE_UNIT_SQL}",
      [model.NodeKind.CODE_UNIT.value, workspace_id],
  ).fetchall()
  paths: set[str] = set()
  for path, object_type in rows:
    if not isinstance(path, str) or not path.startswith("/"):
      continue
    normalized = ids.normalize_workspace_path(path)
    if pipelines_queries.is_pipeline_source_path(
        normalized, object_type=json_values.as_text(object_type)
    ):
      paths.add(normalized)
  return sorted(paths)


def exported_units_by_stem(
    graph: store.GraphStore, workspace_id: str
) -> dict[str, list[StemCandidate]]:
  """Returns active exported workspace/repo `StemCandidate`s, by stem."""
  nb_prefix = f"{ids.workspace(workspace_id)}/nb:"
  rows = graph.connection.execute(
      "SELECT id, json_extract_string(attrs, '$.language') FROM node"
      " WHERE kind = ? AND workspace_id = ?"
      f" AND starts_with(id, ?) AND {ACTIVE_EXPORTED_CODE_UNIT_SQL}",
      [model.NodeKind.CODE_UNIT.value, workspace_id, nb_prefix],
  ).fetchall()
  by_stem: dict[str, list[StemCandidate]] = collections.defaultdict(list)
  for node_id, language in rows:
    path = ids.code_unit_path(node_id)
    if path:
      norm_lang = (
          language.strip().upper()
          if isinstance(language, str) and language.strip()
          else None
      )
      by_stem[strip_code_extension(path)].append(
          StemCandidate(node_id, path, norm_lang)
      )
  return dict(by_stem)


def resolve_by_stem(
    by_stem: Mapping[str, Sequence[StemCandidate]],
    path: str,
    *,
    task_type: str | None = None,
    suffix_fallback: bool = False,
) -> str | None:
  """Returns the preferred compatible stem candidate of `path`, or None.

  Args:
    by_stem: Candidates by stem, from `exported_units_by_stem`.
    path: The target path that has no code unit.
    task_type: `row.payload["task_type"]`, if from a job `RUNS` edge.
    suffix_fallback: If `path`'s own stem has no compatible candidate, try the
      trailing component suffixes of the stem, longest first (`/a/b/x`, then
      `/b/x`, then `/x`). The first suffix with a compatible candidate wins. For
      local trees that leave out a mount prefix such as `/Repos/u/r`.

  Returns:
    The `node_id` of the preferred candidate, or None.
  """
  match = _match_stem(
      by_stem, path, task_type=task_type, suffix_fallback=suffix_fallback
  )
  return None if match is None else match.node_id


@dataclasses.dataclass(frozen=True)
class _StemMatch:
  """A stem fallback target, and whether a suffix of the path matched it."""

  node_id: str
  by_suffix: bool


def _match_stem(
    by_stem: Mapping[str, Sequence[StemCandidate]],
    path: str,
    *,
    task_type: str | None,
    suffix_fallback: bool,
) -> _StemMatch | None:
  """Returns the stem fallback target of `path`; see `resolve_by_stem`."""
  stem = strip_code_extension(path)
  node_id = _preferred_compatible(by_stem, path, stem, task_type=task_type)
  if node_id is not None:
    return _StemMatch(node_id, by_suffix=False)
  if not suffix_fallback:
    return None
  # `stem` is a prefix of `path`, so `path[start:]` is the matching suffix of
  # `path`, extension included.
  for start in _suffix_starts(stem):
    node_id = _preferred_compatible(
        by_stem, path[start:], stem[start:], task_type=task_type
    )
    if node_id is not None:
      return _StemMatch(node_id, by_suffix=True)
  return None


def _suffix_starts(stem: str) -> Iterator[int]:
  """Yields where the shorter trailing component suffixes of `stem` start.

  For `/a/b/x`, yields the starts of `/b/x` and `/x`, longest first. Each
  suffix starts with `/` and is more than `/`, so it holds whole components.

  Args:
    stem: An extensionless path.
  """
  start = stem.find("/", 1)
  while 0 < start < len(stem) - 1:
    yield start
    start = stem.find("/", start + 1)


def _preferred_compatible(
    by_stem: Mapping[str, Sequence[StemCandidate]],
    path: str,
    stem: str,
    *,
    task_type: str | None,
) -> str | None:
  """Returns the preferred candidate of exactly `stem` for `path`, or None."""
  compatible = [
      candidate
      for candidate in by_stem.get(stem, ())
      if _is_compatible_stem_candidate(
          path, candidate, stem, task_type=task_type
      )
  ]
  return (
      _preferred_stem_candidate(compatible, stem, task_type=task_type)
      if compatible
      else None
  )
