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

"""Builds the S0 nodes, evidence and report of the pipelines in an ADF dump.

`build_adf_graph` gives each data factory's pipeline and activity nodes, the
structure edges between them (`TRIGGERS`, `DEPENDS_ON`), and level-A `adf_def`
`RUNS` from each active Databricks notebook, Python or JAR activity to its code
unit, one per call chain (a root or Started trigger, `ExecutePipeline`
activities, `ForEach` items), with the parameter values that `adf_expressions`
works out from the definitions along it. Each distinct parameter set of a
pipeline's runs adds one more chain from the pipeline, with level-B
`run_observed` `RUNS`. A Web activity that creates or edits a DLT pipeline
gives, per chain, the DLT spec of its request body; the specs of a factory that
name the same workspace and pipeline merge into one DLT code unit (ID
`ws:<ws>/pipeline:name:<name>`, attr `id_derived`), with `RUNS` to it per chain;
if the workspace has a loaded pipeline of that name, the `RUNS` go to it
instead. A `jobs/run-now` call with a fixed job ID gives `TRIGGERS` to the job.
The `RUNS` payload is the contract that S2 reads (`invocation_paths`).
`AdfReport` counts what links, per factory and per target host.
"""

import collections
from collections.abc import Callable, Iterator, Mapping, Sequence
import dataclasses
import datetime
import enum
import hashlib
import json
import math
import types
from typing import NamedTuple, TypeVar
import urllib.parse

from . import adf_dump  # Relative imports for standalone package execution.
from . import adf_expressions
from . import adf_web
from . import ids
from . import json_values
from . import metastore_key
from . import model
from . import pipelines_queries

_S0 = model.StageName.S0_SKELETON
_INACTIVE = "Inactive"
_STARTED = "Started"
_EXECUTE_PIPELINE = "ExecutePipeline"
_FOREACH = "ForEach"
_SET_VARIABLE = "SetVariable"
_JAR = "DatabricksSparkJar"
_WEB = "WebActivity"
_DLT_KINDS = (adf_web.WebKind.DLT_CREATE, adf_web.WebKind.DLT_EDIT)
# The methods of DLT create/edit and `jobs/run-now` calls; other Web calls get
# no chains.
_CHAINED_WEB_METHODS = ("POST", "PUT")
# The path field and task type (as in `skeleton_loader.resolve_by_stem`) of the
# activities that run a workspace file; a JAR activity names a main class.
_PATH_FIELDS: Mapping[str, tuple[str, str]] = types.MappingProxyType({
    "DatabricksNotebook": ("notebookPath", "notebook"),
    "DatabricksSparkPython": ("pythonFile", "spark_python"),
})
# Tumbling window triggers keep their schedule in `typeProperties` itself.
_WINDOW_FIELDS = ("frequency", "interval", "startTime")
# The most pipelines in one call chain, as `invocation_paths.MAX_DEPTH` (which
# this module cannot import), and the most call chains to one activity.
MAX_CHAIN_DEPTH = 16
MAX_CHAINS = 256
# The most run parameter sets of a pipeline (most frequent first) with a chain.
MAX_PARAMETER_SETS = 128

# Returns the code unit ID that a workspace path names, given the workspace ID,
# the path and the task type (as in `skeleton_loader.resolve_by_stem`).
UnitResolver = Callable[[str, str, str], str]
# Returns the code unit that declares a main class in a workspace, given the
# workspace ID and the class name; None if no unit declares it.
MainClassResolver = Callable[[str, str], str | None]


class KnownPipeline(NamedTuple):
  """A loaded (not derived) DLT pipeline: its unit ID and stored metastore key."""

  unit_id: str
  metastore_key: str | None


# The loaded DLT pipelines by name, by workspace ID.
KnownPipelines = Mapping[str, Mapping[str, KnownPipeline]]
# Returns the sorted exported paths that a DLT `glob.include` can match in a
# workspace (as `pipelines_queries.pipeline_graph` takes them pre-filtered).
CodePathsResolver = Callable[[str], Sequence[str]]
# The call chains to an activity: their steps (ending with the activity) and
# the context its values evaluate in.
_Calls = list[tuple[tuple[str, ...], adf_expressions.Context]]


class Unlinked(enum.StrEnum):
  """Why a Databricks activity has no `RUNS`."""

  NO_LINKED_SERVICE = "no_linked_service"
  HOST_UNRESOLVED = "host_unresolved"
  INACTIVE = "inactive"
  WORKSPACE_NOT_IN_CONFIG = "workspace_not_in_config"
  PATH_UNRESOLVED = "path_unresolved"
  MAIN_CLASS_NOT_FOUND = "main_class_not_found"
  NO_CHAIN = "no_chain"  # Only a cycle or a cut chain reaches it.


@dataclasses.dataclass
class AdfCounts:
  """The counts of one factory, or of the activities that target one host.

  Attributes:
    pipelines: The pipelines (per host: those with an activity on the host).
    activities: The activities by type (per host: the Databricks ones).
    runs_linked: The Databricks activities with `RUNS`.
    unlinked: The Databricks activities without `RUNS`, by `Unlinked` reason.
    chains_cut: Per factory, the call chains cut, by reason: `cycle`, `depth`
      (more than `MAX_CHAIN_DEPTH` pipelines) or `chains` (more than
      `MAX_CHAINS` to one Databricks or `POST`/`PUT` Web activity).
    parameter_sets_capped: Per factory, the run parameter sets beyond
      `MAX_PARAMETER_SETS` of a pipeline, which get no chain.
    dlt_unlinked: Per factory, the DLT create or edit Web activities that give
      no DLT unit, by `Unlinked` or `adf_web.DltUnlinked` reason (of their first
      definition chain).
    dlt_config_conflicts: Per factory, the `configuration` keys of a DLT unit
      that its calls set to different values.
    web_activities: Per factory, the Web activities by `adf_web.WebKind`, as
      their pipeline's defaults give their URL.
    dlt_pipelines: Per host, the distinct names in the DLT specs of the calls to
      it, from definition and run chains.
    in_config: Whether a configured workspace has the host; None per factory.
  """

  pipelines: int = 0
  activities: collections.Counter[str] = dataclasses.field(
      default_factory=collections.Counter
  )
  runs_linked: int = 0
  unlinked: collections.Counter[str] = dataclasses.field(
      default_factory=collections.Counter
  )
  chains_cut: collections.Counter[str] = dataclasses.field(
      default_factory=collections.Counter
  )
  parameter_sets_capped: int = 0
  dlt_unlinked: collections.Counter[str] = dataclasses.field(
      default_factory=collections.Counter
  )
  dlt_config_conflicts: int = 0
  web_activities: collections.Counter[str] = dataclasses.field(
      default_factory=collections.Counter
  )
  dlt_pipelines: int = 0
  in_config: bool | None = None


@dataclasses.dataclass
class AdfReport:
  """What `build_adf_graph` linked; written as JSON.

  Attributes:
    by_factory: The counts of each factory.
    by_target_host: The counts of each lower-case host that a Databricks
      activity's linked service or a DLT call names, configured or not.
    run_window: The `first` and `last` readable `runStart` of the dump's runs of
      defined pipelines, as ISO text; None if there is none.
  """

  by_factory: dict[str, AdfCounts] = dataclasses.field(default_factory=dict)
  by_target_host: dict[str, AdfCounts] = dataclasses.field(default_factory=dict)
  run_window: dict[str, str] | None = None

  def to_json(self) -> str:
    """Returns the report as deterministic JSON, with sorted keys."""
    report = {
        "by_factory": {name: vars(c) for name, c in self.by_factory.items()},
        "by_target_host": {
            name: vars(c) for name, c in self.by_target_host.items()
        },
        "run_window": self.run_window,
    }
    return json.dumps(report, indent=2, sort_keys=True) + "\n"


@dataclasses.dataclass(frozen=True)
class AdfGraph:
  """The S0 rows of one data factory.

  Attributes:
    factory: The factory name, as in node IDs.
    nodes: The pipeline, activity and derived DLT unit nodes.
    evidence: The `TRIGGERS`, `DEPENDS_ON`, `RUNS` and DLT `INCLUDES` evidence.
    counts: `adf_pipeline_nodes`, `adf_activity_nodes`, `adf_dlt_units` (derived
      units only), `adf_runs_evidence` (level-A `RUNS`) and
      `adf_observed_runs_evidence` (`run_observed` ones).
  """

  factory: str
  nodes: tuple[model.Node, ...]
  evidence: tuple[model.Evidence, ...]
  counts: Mapping[str, int]


def host_name(url: object) -> str | None:
  """Returns the lower-case host name of a URL or bare host; None if none."""
  if not isinstance(url, str) or not url.strip():
    return None
  text = url.strip()
  try:
    return urllib.parse.urlsplit(text if "//" in text else f"//{text}").hostname
  except ValueError:  # E.g. an unmatched `[` in a malformed domain.
    return None


def build_adf_graph(
    dump: adf_dump.AdfDump,
    workspace_by_host: Mapping[str, str],
    resolve_unit: UnitResolver,
    *,
    main_class_unit: MainClassResolver,
    cluster_keys: Mapping[str, Mapping[str, str]],
    pipeline_source_paths: CodePathsResolver,
    known_dlt_pipelines: KnownPipelines,
    extractor_version: str,
) -> tuple[list[AdfGraph], AdfReport]:
  """Returns the S0 nodes and evidence of each factory of `dump`, and a report.

  The node attrs, edges and `RUNS` payload are listed in the README ("ADF
  graph (S0)"). Values are evaluated from the pipeline's parameter defaults
  and the system values `DataFactory` and `Pipeline`; a linked service from
  its parameter defaults, overridden by the activity's values.

  Args:
    dump: The ADF dump.
    workspace_by_host: The configured workspace ID by lower-case host name.
    resolve_unit: Resolves a workspace path in a workspace to its code unit.
    main_class_unit: Finds the code unit that declares a JAR's main class.
    cluster_keys: The metastore key of each all-purpose cluster ID, by workspace
      ID.
    pipeline_source_paths: Gives the exported paths that a DLT `glob.include`
      library can match.
    known_dlt_pipelines: The loaded DLT pipelines that DLT calls link to by
      workspace and name, with no derived unit.
    extractor_version: The extractor version of the evidence.

  Returns:
    One graph per factory name, in key order, and the report.
  """
  pipelines: collections.defaultdict[str, list[adf_dump.ObjectKey]] = (
      collections.defaultdict(list)
  )
  for key in dump.pipelines:
    pipelines[key.factory.factory].append(key)
  builder = _Builder(
      dump,
      workspace_by_host,
      resolve_unit,
      main_class_unit,
      cluster_keys,
      pipeline_source_paths,
      known_dlt_pipelines,
      extractor_version,
  )
  graphs: list[AdfGraph] = []
  for factory, keys in pipelines.items():
    builder.nodes, builder.evidence = [], []
    for key in keys:
      builder.add_pipeline(key)
    builder.add_runs(keys)
    builder.add_observed_runs(keys)
    builder.add_dlt_units(factory)
    kinds = collections.Counter(node.kind for node in builder.nodes)
    run_kinds = collections.Counter(
        row.kind
        for row in builder.evidence
        if row.edge_kind == model.EdgeKind.RUNS
    )
    graphs.append(
        AdfGraph(
            factory=factory,
            nodes=tuple(builder.nodes),
            evidence=tuple(builder.evidence),
            counts={
                "adf_pipeline_nodes": kinds[model.NodeKind.ADF_PIPELINE],
                "adf_activity_nodes": kinds[model.NodeKind.ADF_ACTIVITY],
                "adf_dlt_units": kinds[model.NodeKind.CODE_UNIT],
                "adf_runs_evidence": run_kinds[model.EvidenceKind.ADF_DEF],
                "adf_observed_runs_evidence": run_kinds[
                    model.EvidenceKind.RUN_OBSERVED
                ],
            },
        )
    )
  starts: list[datetime.datetime] = []
  for pipeline_runs in dump.runs.values():
    starts += filter(
        None, (pipeline_runs.first_run_start, pipeline_runs.last_run_start)
    )
  if starts:
    builder.report.run_window = {
        "first": min(starts).isoformat(),
        "last": max(starts).isoformat(),
    }
  for host, names in builder.dlt_names.items():
    builder.report.by_target_host.setdefault(
        host, AdfCounts(in_config=host in workspace_by_host)
    ).dlt_pipelines = len(names)
  return graphs, builder.report


def _defaults(
    specs: Mapping[str, object], field: str = "defaultValue"
) -> dict[str, object]:
  """Returns the `field` value of each parameter or variable spec with one."""
  return {
      name: spec[field]
      for name, spec in specs.items()
      if isinstance(spec, Mapping) and field in spec
  }


def _bound_run_value(
    name: str, spec: Mapping[str, object], value: str
) -> adf_expressions.Result:
  """Binds a run's parameter value as `spec` types it; a secret is a hole."""
  # ADF masks `SecureString` values and a scrubbed text holds the secret marker:
  # never names. A scrubbed Object or Array keeps its other members bindable.
  typed = _typed_run_value(spec, value)
  if (isinstance(typed, str) and adf_dump.SECRET_MARKER in typed) or str(
      spec.get("type", "")
  ).lower() == "securestring":
    hole = adf_expressions.Hole(
        adf_expressions.HoleReason.REDACTED_SECRET, name
    )
    return adf_expressions.Result(None, (hole,), str(hole))
  return adf_expressions.Result(typed)


def _hide_scrubbed(
    name: str, result: adf_expressions.Result
) -> adf_expressions.Result:
  """Holes a known value with the marker (a scrubbed Object/Array member)."""
  if result.known and adf_dump.SECRET_MARKER in json.dumps(
      result.value, default=str
  ):
    hole = adf_expressions.Hole(
        adf_expressions.HoleReason.REDACTED_SECRET, name
    )
    return adf_expressions.Result(None, (hole,), str(hole))
  return result


def _typed_run_value(spec: object, value: str) -> object:
  """Returns a run's text `value` as the type its parameter `spec` declares.

  Args:
    spec: The parameter's spec; empty for a parameter the pipeline lacks.
    value: The value as the run records it.

  Returns:
    A list or object for `array`/`object`, a number for `int` or a finite
    `float`, a bool for `bool` (`true`/`false` in any case); else `value` as is
    (no type, another type, or text that does not parse as the type).
  """
  kind = str(json_values.as_mapping(spec).get("type", "")).lower()
  if kind in ("array", "object"):
    try:
      parsed = json.loads(value)
    except (ValueError, RecursionError):  # Bad, too long or too deep JSON.
      return value
    return (
        parsed
        if isinstance(parsed, list if kind == "array" else dict)
        else value
    )
  if kind == "int":
    try:
      return int(value)
    except ValueError:
      return value
  if kind == "float":
    try:
      number = float(value)
    except ValueError:
      return value
    return number if math.isfinite(number) else value
  if kind == "bool" and value.lower() in ("true", "false"):
    return value.lower() == "true"
  return value


def _run_values(
    declared: Mapping[str, object], example: Mapping[str, str]
) -> dict[str, adf_expressions.Result]:
  """Returns a run's parameter values, typed as `declared`; secrets are holes."""
  specs = {
      name.lower(): json_values.as_mapping(spec)
      for name, spec in declared.items()
  }
  return {
      name: _bound_run_value(name, specs.get(name.lower(), {}), value)
      for name, value in example.items()
  }


def _child(activity: adf_dump.Activity) -> str | None:
  """Returns the pipeline an `ExecutePipeline` activity runs; else None."""
  if activity.type != _EXECUTE_PIPELINE:
    return None
  typed = json_values.as_mapping(activity.definition.get("typeProperties"))
  return json_values.as_text(
      json_values.as_mapping(typed.get("pipeline")).get("referenceName")
  )


def _is_chained(activity: adf_dump.Activity) -> bool:
  """Returns whether an activity is a Databricks or `POST`/`PUT` Web one."""
  if activity.type in (*_PATH_FIELDS, _JAR):
    return True
  typed = json_values.as_mapping(activity.definition.get("typeProperties"))
  method = typed.get("method")
  return (
      activity.type == _WEB
      and isinstance(method, str)
      and method.upper() in _CHAINED_WEB_METHODS
  )


def _unknown(detail: str) -> adf_expressions.Result:
  hole = adf_expressions.Hole(
      adf_expressions.HoleReason.UNKNOWN_EXPRESSION, detail
  )
  return adf_expressions.Result(None, (hole,), str(hole))


_V = TypeVar("_V")


def _put_case_insensitive(mapping: dict[str, _V], key: str, value: _V) -> None:
  """Sets `key` in `mapping`, replacing any existing key with the same case-fold."""
  folded = key.lower()
  existing = next((k for k in mapping if k.lower() == folded), None)
  if existing is not None and existing != key:
    del mapping[existing]
  mapping[key] = value


def _foreach_calls(
    loop_id: str, items: object, calls: _Calls, budget: int
) -> tuple[_Calls, int]:
  """Expands `calls` over one `ForEach`, allocating at most `budget` calls."""
  expanded: _Calls = []
  dropped = 0
  for steps, context in calls:
    result = adf_expressions.evaluate(items, context)
    if not result.known or not isinstance(result.value, list):
      if len(expanded) < budget:
        unknown = result if result.holes else _unknown("items")
        expanded.append((steps, dataclasses.replace(context, item=unknown)))
      else:
        dropped += 1
      continue
    room = budget - len(expanded)
    if room <= 0:
      dropped += len(result.value)
      continue
    kept = result.value[:room]
    dropped += len(result.value) - len(kept)
    for index, item in enumerate(kept):
      each = dataclasses.replace(context, item=adf_expressions.Result(item))
      expanded.append(((*steps, f"{loop_id}[{index}]"), each))
  return expanded, dropped


def _trigger_starts(
    pipeline_id: str, triggers: Sequence[Mapping[str, object]]
) -> list[tuple[tuple[str, ...], dict[str, adf_expressions.Result]]]:
  """Returns the first steps and passed values of each Started trigger's chain."""
  # A trigger that starts the pipeline more than once gets indexed steps.
  started = [trigger for trigger in triggers if trigger["active"]]
  totals = collections.Counter(str(trigger["name"]) for trigger in started)
  seen: collections.Counter[str] = collections.Counter()
  starts = []
  for trigger in started:
    name = str(trigger["name"])
    suffix = f"[{seen[name]}]" if totals[name] > 1 else ""
    seen[name] += 1
    passed = {
        parameter: adf_expressions.evaluate(raw, adf_expressions.Context())
        for parameter, raw in json_values.as_mapping(
            trigger["parameters"]
        ).items()
    }
    step = f"{pipeline_id}/trigger:{name}{suffix}"
    starts.append(((pipeline_id, step), passed))
  return starts


def _mark_reached(
    start: adf_dump.ObjectKey,
    outgoing: Mapping[adf_dump.ObjectKey, Sequence[adf_dump.ObjectKey]],
    reached: set[adf_dump.ObjectKey],
) -> None:
  """Adds to `reached` the pipelines that `start` reaches through `outgoing`."""
  pending = [start]
  while pending:
    node = pending.pop()
    if node in reached:
      continue
    reached.add(node)
    pending.extend(outgoing.get(node, ()))


@dataclasses.dataclass(frozen=True)
class _Link:
  """Where an activity runs through one chain; its `RUNS` row, else `reason`."""

  host: str | None = None
  workspace_id: str | None = None
  reason: Unlinked | None = None
  runs: tuple[str, str, Mapping[str, object]] | None = None


@dataclasses.dataclass(frozen=True)
class _DltCall:
  """A DLT create or edit call through one chain, and the spec it sends.

  Attributes:
    chain: The call chain, ending with the Web activity.
    workspace_id: The workspace the call goes to.
    kind: Whether the call creates or edits the pipeline.
    spec: The spec of the call's body.
    observed: The `run_count` and `parameter_set` of a run chain; empty for a
      definition chain.
  """

  chain: tuple[str, ...]
  workspace_id: str
  kind: adf_web.WebKind
  spec: adf_web.DltSpec
  observed: Mapping[str, object]


def _merge_dlt_specs(
    calls: Sequence[_DltCall],
) -> tuple[dict[str, object], set[str]]:
  """Returns the merged spec and conflicting `configuration` keys of calls."""
  # Edit calls come first, then create calls, each in chain order: the first
  # call with a field gives it, libraries are a union, and each `configuration`
  # key takes its first known value; a key set to values that differ, in value
  # or type (`true` and `1`), conflicts.
  spec: dict[str, object] = {}
  libraries: list[object] = []
  seen: set[str] = set()
  configuration: dict[str, object] = {}
  conflicts: set[str] = set()
  edits_first = sorted(
      calls, key=lambda each: each.kind != adf_web.WebKind.DLT_EDIT
  )
  for call in edits_first:
    for field, value in call.spec.spec.items():
      spec.setdefault(field, value)
    for library in json_values.as_list(call.spec.spec.get("libraries")):
      canonical = json.dumps(library, sort_keys=True, separators=(",", ":"))
      if canonical not in seen:
        seen.add(canonical)
        libraries.append(library)
    conf = json_values.as_mapping(call.spec.spec.get("configuration"))
    for conf_key, value in conf.items():
      existing = configuration.setdefault(conf_key, value)
      if type(existing) is not type(value) or existing != value:
        conflicts.add(conf_key)
  spec.update(
      libraries=libraries,
      configuration=configuration,
      id=f"name:{calls[0].spec.name}",
  )
  return spec, conflicts


def _run_config(spec: Mapping[str, object]) -> dict[str, object]:
  """Returns a run's known DLT config, as `pipeline_graph`: no blanks or secrets."""
  configuration = json_values.as_mapping(spec.get("configuration"))
  config: dict[str, object] = {
      "configuration": {
          conf_key: value
          for conf_key, value in configuration.items()
          if not conf_key.startswith(
              pipelines_queries.METASTORE_CONNECTION_PREFIX
          )
      },
  }
  for field in ("catalog", "target", "schema"):
    if text := json_values.as_text(spec.get(field)):
      config[field] = text
  return config


@dataclasses.dataclass(frozen=True)
class _RunNow:
  """A `jobs/run-now` call with a fixed job ID: the ID of the job's node."""

  job_node_id: str


def _pipeline_triggers(
    dump: adf_dump.AdfDump,
) -> dict[adf_dump.ObjectKey, list[dict[str, object]]]:
  """Returns the triggers that start each pipeline, by pipeline key."""
  triggers: collections.defaultdict[
      adf_dump.ObjectKey, list[dict[str, object]]
  ] = collections.defaultdict(list)
  for key, definition in dump.triggers.items():
    properties = json_values.as_mapping(definition.record.get("properties"))
    typed = json_values.as_mapping(properties.get("typeProperties"))
    state = json_values.as_text(properties.get("runtimeState"))
    window = {name: typed[name] for name in _WINDOW_FIELDS if name in typed}
    # Most trigger types list `pipelines`; a tumbling window has one `pipeline`.
    references = [
        *json_values.as_list(properties.get("pipelines")),
        properties.get("pipeline"),
    ]
    for reference in map(json_values.as_mapping, references):
      name = json_values.as_text(
          json_values.as_mapping(reference.get("pipelineReference")).get(
              "referenceName"
          )
      )
      if name is not None:
        triggers[adf_dump.ObjectKey(key.factory, name)].append({
            "name": key.name,
            "type": json_values.as_text(properties.get("type")),
            "runtime_state": state,
            "active": state == _STARTED,
            "recurrence": typed.get("recurrence") or window or None,
            "parameters": dict(
                json_values.as_mapping(reference.get("parameters"))
            ),
        })
  return triggers


class _Builder:
  """Collects the nodes and evidence of the current factory, and the report."""

  def __init__(
      self,
      dump: adf_dump.AdfDump,
      workspace_by_host: Mapping[str, str],
      resolve_unit: UnitResolver,
      main_class_unit: MainClassResolver,
      cluster_keys: Mapping[str, Mapping[str, str]],
      pipeline_source_paths: CodePathsResolver,
      known_dlt_pipelines: KnownPipelines,
      extractor_version: str,
  ) -> None:
    self._dump = dump
    self._workspace_by_host = workspace_by_host
    self._resolve_unit = resolve_unit
    self._main_class_unit = main_class_unit
    self._cluster_keys = cluster_keys
    self._pipeline_source_paths = pipeline_source_paths
    self._known_dlt_pipelines = known_dlt_pipelines
    self._extractor_version = extractor_version
    self._triggers = _pipeline_triggers(dump)
    self._factories = {
        key.factory: json_values.as_mapping(factory.record.get("properties"))
        for key, factory in dump.factories.items()
    }
    self._inactive: dict[adf_dump.ObjectKey, set[str]] = {}
    self._calls: collections.defaultdict[str, _Calls] = collections.defaultdict(
        list
    )
    # The DLT calls of the current factory that give a spec, in chain order,
    # and the reason of each DLT activity whose definition chains give none.
    self._dlt_calls: list[_DltCall] = []
    self._dlt_unlinked: dict[str, Unlinked | adf_web.DltUnlinked] = {}
    # The names of the DLT specs of the calls to each host, of all factories.
    self.dlt_names: collections.defaultdict[str, set[str]] = (
        collections.defaultdict(set)
    )
    self.report = AdfReport()
    self.nodes: list[model.Node] = []
    self.evidence: list[model.Evidence] = []

  def add_pipeline(self, key: adf_dump.ObjectKey) -> None:
    """Adds a pipeline's node, its activities and their evidence."""
    factory = key.factory.factory
    counts = self.report.by_factory.setdefault(factory, AdfCounts())
    counts.pipelines += 1
    pipeline_id = ids.adf_pipeline(factory, key.name)
    properties = json_values.as_mapping(
        self._dump.pipelines[key].record.get("properties")
    )
    parameters = json_values.as_mapping(properties.get("parameters"))
    folder = json_values.as_mapping(properties.get("folder"))
    runs = self._dump.runs.get(key)
    self.nodes.append(
        model.Node(
            id=pipeline_id,
            kind=model.NodeKind.ADF_PIPELINE,
            created_stage=_S0,
            name=key.name,
            attrs={
                "name": key.name,
                "folder": json_values.as_text(folder.get("name")),
                "parameters": dict(parameters),
                "variables": dict(
                    json_values.as_mapping(properties.get("variables"))
                ),
                "factory": dataclasses.asdict(key.factory),
                "triggers": self._triggers.get(key, []),
                "run_count": runs.run_count if runs is not None else 0,
                "ran_in_window": runs is not None and runs.run_count > 0,
            },
        )
    )
    activities = self._dump.activities.get(key, ())
    names = {a.name for a in activities if a.name is not None}
    # Flattened depth first, so a control activity comes before its nested
    # activities, which it deactivates too.
    inactive = self._inactive[key] = set()
    for activity in activities:
      if activity.name is not None and (
          activity.definition.get("state") == _INACTIVE
          or activity.parent in inactive
      ):
        inactive.add(activity.name)
    context = self._context(key, {})
    for activity in activities:
      if activity.name is None:
        continue
      activity_id = ids.adf_activity(factory, key.name, activity.name)
      definition = activity.definition
      self.nodes.append(
          model.Node(
              id=activity_id,
              kind=model.NodeKind.ADF_ACTIVITY,
              created_stage=_S0,
              name=activity.name,
              attrs={
                  "type": activity.type,
                  "linked_service": json_values.as_text(
                      json_values.as_mapping(
                          definition.get("linkedServiceName")
                      ).get("referenceName")
                  ),
                  "parent": activity.parent,
                  "branch": activity.branch,
                  "depth": activity.depth,
                  "inactive": activity.name in inactive,
              },
          )
      )
      counts.activities[str(activity.type)] += 1
      typed = json_values.as_mapping(definition.get("typeProperties"))
      if activity.type == _WEB:
        url = adf_expressions.evaluate(typed.get("url"), context)
        call = adf_web.classify(typed.get("method"), url)
        counts.web_activities[call.kind] += 1
      # Structure: from the enclosing activity (or pipeline), to the activities
      # it waits for, and to a child pipeline; flagged if an end is inactive.
      is_inactive = activity.name in inactive
      self._add(
          model.EdgeKind.TRIGGERS,
          pipeline_id
          if activity.parent is None
          else ids.adf_activity(factory, key.name, activity.parent),
          activity_id,
          {} if activity.parent is None else {"branch": activity.branch},
          is_inactive,
      )
      for dependency in map(
          json_values.as_mapping,
          json_values.as_list(definition.get("dependsOn")),
      ):
        upstream = json_values.as_text(dependency.get("activity"))
        if upstream is not None and upstream in names:
          self._add(
              model.EdgeKind.DEPENDS_ON,
              activity_id,
              ids.adf_activity(factory, key.name, upstream),
              {"dependency_conditions": dependency.get("dependencyConditions")},
              is_inactive or upstream in inactive,
          )
      child = _child(activity)
      if child is not None:
        passed: dict[str, object] = {}
        for name, raw in json_values.as_mapping(
            typed.get("parameters")
        ).items():
          result = adf_expressions.evaluate(raw, context)
          passed[name] = result.value if result.known else raw
        waits = typed.get("waitOnCompletion")
        self._add(
            model.EdgeKind.TRIGGERS,
            activity_id,
            ids.adf_pipeline(factory, child),
            {"parameters": passed, "wait_on_completion": waits},
            is_inactive,
        )

  def _context(
      self,
      key: adf_dump.ObjectKey,
      passed: Mapping[str, adf_expressions.Result],
  ) -> adf_expressions.Context:
    """Returns a pipeline's context: its defaults overridden by `passed`."""
    properties = json_values.as_mapping(
        self._dump.pipelines[key].record.get("properties")
    )
    parameters = _defaults(json_values.as_mapping(properties.get("parameters")))
    for name, result in passed.items():
      _put_case_insensitive(
          parameters, name, result.value if result.known else result
      )
    variables = {
        name: adf_expressions.Result(value)
        for name, value in _defaults(
            json_values.as_mapping(properties.get("variables"))
        ).items()
    }
    factory = self._factories.get(key.factory, {})
    context = adf_expressions.Context(
        parameters=parameters,
        global_parameters=_defaults(
            json_values.as_mapping(factory.get("globalParameters")), "value"
        ),
        variables=variables,
        system={"DataFactory": key.factory.factory, "Pipeline": key.name},
    )
    # A variable is its default, or the value of its one active top-level
    # `SetVariable` (in activity order); multiple setters, `AppendVariable`,
    # or control-flow-nested setters mark it unknown up front.
    setters: list[tuple[str, str, int, Mapping[str, object]]] = []
    for activity in self._dump.activities.get(key, ()):
      if (
          activity.type not in (_SET_VARIABLE, "AppendVariable")
          or activity.name in self._inactive[key]
      ):
        continue
      typed = json_values.as_mapping(activity.definition.get("typeProperties"))
      if isinstance(name := typed.get("variableName"), str):
        setters.append((str(activity.type), name, activity.depth, typed))
    counts = collections.Counter(name.lower() for _, name, _, _ in setters)
    top_level: list[tuple[str, Mapping[str, object]]] = []
    for kind, name, depth, typed in setters:
      if counts[name.lower()] == 1 and kind == _SET_VARIABLE and depth == 0:
        top_level.append((name, typed))
      else:
        _put_case_insensitive(variables, name, _unknown(f"variables.{name}"))
    for name, typed in top_level:
      _put_case_insensitive(
          variables,
          name,
          adf_expressions.evaluate(typed.get("value"), context),
      )
    return context

  def add_runs(self, keys: Sequence[adf_dump.ObjectKey]) -> None:
    """Adds the `RUNS` and run-now `TRIGGERS` of a factory, keeps DLT calls.

    The chains start as `_record_chains` says; `entry_id` is their first step.

    Args:
      keys: The factory's pipelines.
    """
    self._calls.clear()
    self._dlt_calls.clear()
    self._dlt_unlinked.clear()
    self._record_chains(keys)
    for key in keys:
      pipeline_id = ids.adf_pipeline(key.factory.factory, key.name)
      fallback = self._context(key, {})
      inactive = self._inactive[key]
      hosts: set[str] = set()
      for activity_id, activity in self._databricks_activities(key):
        hosts.update(
            self._add_runs(
                activity,
                self._calls.get(activity_id, []),
                ((pipeline_id, activity_id), fallback),
                activity.name in inactive,
            )
        )
      for host in hosts:
        self.report.by_target_host[host].pipelines += 1
      for activity in self._dump.activities.get(key, ()):
        if activity.type == _WEB and activity.name is not None:
          activity_id = ids.adf_activity(
              key.factory.factory, key.name, activity.name
          )
          self._add_web_calls(
              activity_id,
              activity,
              self._calls.get(activity_id, []),
              fallback,
              activity.name in inactive,
          )

  def _record_chains(self, keys: Sequence[adf_dump.ObjectKey]) -> None:
    """Records the call chains from each root, Started trigger and cycle."""
    # A pipeline with no Started trigger and no active `ExecutePipeline` caller
    # is a root, with its defaults; each Started trigger starts a chain with
    # its parameters. Isolated cycles (no outside caller and no Started
    # trigger) are seeded once with defaults, so their activities link and
    # their back-edge is cut and counted.
    key_set = set(keys)
    called: set[str | None] = set()
    outgoing: dict[adf_dump.ObjectKey, list[adf_dump.ObjectKey]] = {}
    for key in keys:
      children: list[adf_dump.ObjectKey] = []
      for activity in self._dump.activities.get(key, ()):
        if activity.name is None or activity.name in self._inactive[key]:
          continue
        child = _child(activity)
        if child is not None:
          called.add(child)
          child_key = adf_dump.ObjectKey(key.factory, child)
          if child_key in key_set:
            children.append(child_key)
      outgoing[key] = children
    reached: set[adf_dump.ObjectKey] = set()
    for key in keys:
      pipeline_id = ids.adf_pipeline(key.factory.factory, key.name)
      starts = _trigger_starts(pipeline_id, self._triggers.get(key, []))
      if not starts and key.name not in called:
        starts = [((pipeline_id,), {})]
      for steps, passed in starts:
        _mark_reached(key, outgoing, reached)
        self._visit(key, steps, passed, ())
    for key in keys:
      if key not in reached:
        _mark_reached(key, outgoing, reached)
        pipeline_id = ids.adf_pipeline(key.factory.factory, key.name)
        self._visit(key, (pipeline_id,), {}, ())

  def _add_web_calls(
      self,
      activity_id: str,
      activity: adf_dump.Activity,
      calls: _Calls,
      fallback: adf_expressions.Context,
      inactive: bool,
  ) -> None:
    """Adds a Web activity's run-now `TRIGGERS`, keeps its DLT specs."""
    # A DLT create/edit call whose chains give no spec keeps the reason of its
    # first chain; with no chain (evaluated with `fallback`, its defaults),
    # `inactive`, or `no_chain` if only a cut chain reaches it.
    # `add_dlt_units` counts it unless a run chain links it.
    typed = json_values.as_mapping(activity.definition.get("typeProperties"))
    if not calls:
      url = adf_expressions.evaluate(typed.get("url"), fallback)
      if adf_web.classify(typed.get("method"), url).kind in _DLT_KINDS:
        reason = Unlinked.INACTIVE if inactive else Unlinked.NO_CHAIN
        self._dlt_unlinked[activity_id] = reason
      return
    first_reason: Unlinked | adf_web.DltUnlinked | None = None
    linked = False
    job_node_ids: set[str] = set()
    for chain, context in calls:
      target = self._web_target(typed, context, run_chain=False)
      if isinstance(target, _RunNow):
        job_node_ids.add(target.job_node_id)
      elif isinstance(target, tuple):
        linked = True
        self._dlt_calls.append(_DltCall(chain, *target, observed={}))
      elif target is not None:
        first_reason = first_reason or target
    for job_node_id in sorted(job_node_ids):
      self._add(model.EdgeKind.TRIGGERS, activity_id, job_node_id, {})
    if first_reason is not None and not linked:
      self._dlt_unlinked[activity_id] = first_reason

  def _web_target(
      self,
      typed: Mapping[str, object],
      context: adf_expressions.Context,
      *,
      run_chain: bool,
  ) -> (
      tuple[str, adf_web.WebKind, adf_web.DltSpec]
      | _RunNow
      | Unlinked
      | adf_web.DltUnlinked
      | None
  ):
    """Returns what a Web call links to, else why a DLT call links nothing.

    Each host of a DLT create or edit call is reported, with the names of its
    readable specs, also outside the config.

    Args:
      typed: The Web activity's `typeProperties`.
      context: The values of the call chain.
      run_chain: Whether the chain is a run's; only definition chains give a
        run-now `TRIGGERS`.

    Returns:
      The workspace ID, call kind and spec of a DLT create or edit call, else
      the reason it gives none; the job of a run-now call with a fixed job ID
      to a configured workspace; else None.
    """
    url = adf_expressions.evaluate(typed.get("url"), context)
    call = adf_web.classify(typed.get("method"), url)
    workspace_id = (
        None if call.host is None else self._workspace_by_host.get(call.host)
    )
    if call.kind == adf_web.WebKind.RUN_NOW:
      if run_chain or workspace_id is None:
        return None
      job_id = adf_web.run_now_job_id(typed.get("body"), context)
      return None if job_id is None else _RunNow(ids.job(workspace_id, job_id))
    if call.kind not in _DLT_KINDS:
      return None
    if call.host is None:
      return Unlinked.HOST_UNRESOLVED
    names = self.dlt_names[call.host]  # The host is reported even if empty.
    spec = adf_web.dlt_spec(typed.get("body"), context)
    if isinstance(spec, adf_web.DltSpec):
      names.add(spec.name)
    if workspace_id is None:
      return Unlinked.WORKSPACE_NOT_IN_CONFIG
    if isinstance(spec, adf_web.DltUnlinked):
      return spec
    return workspace_id, call.kind, spec

  def add_dlt_units(self, factory: str) -> None:
    """Adds a DLT unit per workspace and name of the factory's DLT calls.

    A name of a loaded pipeline of the workspace (`known_dlt_pipelines`) links
    to it: the calls' specs are ignored, and the `RUNS` carry its stored
    metastore key (`unknown:<ws>` if it has none). Else the derived unit's spec
    is `_merge_dlt_specs` of its definition calls (of its run calls if it has
    none); its conflicting `configuration` keys count in
    `dlt_config_conflicts`. Each call gets `RUNS` to the unit; a run chain's are
    level-B `run_observed`, to a derived unit with the run's own known
    `configuration`, `catalog`, `target` and `schema` as `config`, for its path
    only. Call after `add_observed_runs`.

    Args:
      factory: The factory the calls are in.
    """
    counts = self.report.by_factory[factory]
    linked = {call.chain[-1] for call in self._dlt_calls}
    for activity_id, reason in self._dlt_unlinked.items():
      if activity_id not in linked:
        counts.dlt_unlinked[reason] += 1
    self._dlt_unlinked.clear()
    by_unit: dict[str, list[_DltCall]] = {}
    for call in self._dlt_calls:
      unit_id = ids.dlt_pipeline(call.workspace_id, f"name:{call.spec.name}")
      by_unit.setdefault(unit_id, []).append(call)
    self._dlt_calls.clear()
    for derived_id, calls in by_unit.items():
      workspace_id = calls[0].workspace_id
      known = self._known_dlt_pipelines.get(workspace_id, {})
      real = known.get(calls[0].spec.name)
      if real is None:
        # Run values never reach the unit, so level-A paths never bind them.
        definitions = [call for call in calls if not call.observed] or calls
        spec, conflicts = _merge_dlt_specs(definitions)
        counts.dlt_config_conflicts += len(conflicts)
        unit_id = derived_id
        metastore = self._add_dlt_unit(workspace_id, spec, factory)
      else:
        unit_id = real.unit_id
        metastore = real.metastore_key or ids.metastore_unknown(workspace_id)
      for call in calls:
        self._add_dlt_run(call, unit_id, metastore, derived=real is None)

  def _add_dlt_unit(
      self,
      workspace_id: str,
      spec: Mapping[str, object],
      factory: str,
  ) -> str:
    """Adds a derived DLT unit and its `INCLUDES`; returns its metastore key."""
    graph = pipelines_queries.pipeline_graph(
        workspace_id,
        spec,
        script_texts={},
        extractor_version=self._extractor_version,
        workspace_code_paths=self._pipeline_source_paths(workspace_id),
        pre_filtered_code_paths=True,
    )
    attrs = {
        **graph.node.attrs,
        "id_derived": True,
        "adf_factory": factory,
    }
    self.nodes.append(dataclasses.replace(graph.node, attrs=attrs))
    for row in graph.evidence:
      path = ids.code_unit_path(row.dst_id)
      if path is not None:
        row = dataclasses.replace(
            row, dst_id=self._resolve_unit(workspace_id, path, "notebook")
        )
      self.evidence.append(row)
    return graph.key.key

  def _add_dlt_run(
      self, call: _DltCall, unit_id: str, metastore: str, *, derived: bool
  ) -> None:
    """Adds a DLT call's `RUNS`; a run chain's are level-B `run_observed`."""
    # Only a derived unit takes a run's own config; a loaded one keeps its own.
    payload = {
        "entry_id": call.chain[0],
        "chain": list(call.chain),
        "params": {},
        "unresolved": {},
        "metastore_key": metastore,
        "workspace_id": call.workspace_id,
    }
    if not call.observed:
      self._add(model.EdgeKind.RUNS, call.chain[-1], unit_id, payload)
      return
    observed = {**payload, **call.observed}
    if derived:
      observed["config"] = _run_config(call.spec.spec)
    self._add(
        model.EdgeKind.RUNS,
        call.chain[-1],
        unit_id,
        observed,
        kind=model.EvidenceKind.RUN_OBSERVED,
        level=model.Level.B,
    )

  def _databricks_activities(
      self, key: adf_dump.ObjectKey
  ) -> Iterator[tuple[str, adf_dump.Activity]]:
    """Yields the ID and record of a pipeline's named Databricks activities."""
    for activity in self._dump.activities.get(key, ()):
      if activity.name is not None and (
          activity.type in _PATH_FIELDS or activity.type == _JAR
      ):
        yield (
            ids.adf_activity(key.factory.factory, key.name, activity.name),
            activity,
        )

  def add_observed_runs(self, keys: Sequence[adf_dump.ObjectKey]) -> None:
    """Adds level-B `run_observed` `RUNS` per run parameter set of a pipeline.

    Each of a pipeline's first `MAX_PARAMETER_SETS` sets (the rest count as
    `parameter_sets_capped`) starts a chain at the pipeline (step
    `<pipeline>/run:<hash>`) with the set's latest values, typed as the
    pipeline declares; a text value with the secret marker, or of a
    `SecureString` parameter, is a `redacted_secret` hole (a scrubbed Object or
    Array keeps its other members). Only active Databricks and `POST`/`PUT`
    Web activities link; the DLT calls of the Web ones are kept for
    `add_dlt_units`. The chain stays out of `ExecutePipeline` children: their
    own runs hold what the parent passed. Call after `add_runs`, whose chains
    it drops.

    Args:
      keys: The factory's pipelines.
    """
    for key in keys:
      runs = self._dump.runs.get(key)
      if runs is None:
        continue
      kept = runs.parameter_sets[:MAX_PARAMETER_SETS]
      self.report.by_factory[key.factory.factory].parameter_sets_capped += len(
          runs.parameter_sets
      ) - len(kept)
      properties = json_values.as_mapping(
          self._dump.pipelines[key].record.get("properties")
      )
      declared = json_values.as_mapping(properties.get("parameters"))
      for parameter_set in kept:
        passed = _run_values(declared, parameter_set.example)
        self._add_set_runs(key, parameter_set, passed)

  def _add_set_runs(
      self,
      key: adf_dump.ObjectKey,
      parameter_set: adf_dump.ParameterSet,
      passed: Mapping[str, adf_expressions.Result],
  ) -> None:
    """Adds the `RUNS` of one run parameter set's chain, keeps its DLT calls."""
    digest = hashlib.sha256(
        json.dumps(dict(parameter_set.masked), sort_keys=True).encode()
    ).hexdigest()[:8]
    observed = {"run_count": parameter_set.run_count, "parameter_set": digest}
    factory = key.factory.factory
    pipeline_id = ids.adf_pipeline(factory, key.name)
    activities = {
        ids.adf_activity(factory, key.name, activity.name): activity
        for activity in self._dump.activities.get(key, ())
        if activity.name is not None
    }
    self._calls.clear()
    steps = (pipeline_id, f"{pipeline_id}/run:{digest}")
    self._visit(key, steps, passed, (), follow_children=False)
    # `_visit` records the chains of active `_is_chained` activities only.
    for activity_id, calls in self._calls.items():
      activity = activities[activity_id]
      typed = json_values.as_mapping(activity.definition.get("typeProperties"))
      for chain, context in calls:
        if activity.type == _WEB:
          target = self._web_target(typed, context, run_chain=True)
          if isinstance(target, tuple):
            self._dlt_calls.append(_DltCall(chain, *target, observed))
          continue
        link = self._link(activity, chain, context, inactive=False)
        if link.runs is not None:
          src_id, unit_id, payload = link.runs
          self._add(
              model.EdgeKind.RUNS,
              src_id,
              unit_id,
              {**payload, **observed},
              kind=model.EvidenceKind.RUN_OBSERVED,
              level=model.Level.B,
          )

  def _visit(
      self,
      key: adf_dump.ObjectKey,
      steps: tuple[str, ...],
      passed: Mapping[str, adf_expressions.Result],
      callers: tuple[adf_dump.ObjectKey, ...],
      *,
      follow_children: bool = True,
  ) -> None:
    """Records the chains to a pipeline's active `_is_chained` activities."""
    # A known `ForEach` list gives a chain per item, else `item()` is a hole;
    # `callers` are the pipelines the chain passed through before `key`, and
    # without `follow_children` (a run chain) `ExecutePipeline` activities are
    # skipped and cuts are not counted, as the report's are definition chains
    # only.
    factory = key.factory.factory
    cuts = (
        self.report.by_factory[factory].chains_cut
        if follow_children
        else collections.Counter()
    )
    context = self._context(key, passed)
    activities = self._dump.activities.get(key, ())
    ancestors: list[adf_dump.Activity] = []
    for activity in activities:
      del ancestors[activity.depth :]
      # Enclosing `ForEach` activities in preorder (outermost first).
      loops = [
          (
              ids.adf_activity(factory, key.name, ancestor.name),
              json_values.as_mapping(
                  ancestor.definition.get("typeProperties")
              ).get("items"),
          )
          for ancestor in ancestors
          if ancestor.type == _FOREACH and ancestor.name is not None
      ]
      ancestors.append(activity)
      child = _child(activity) if follow_children else None
      if activity.name is None or activity.name in self._inactive[key]:
        continue
      if child is None and not _is_chained(activity):
        continue
      activity_id = ids.adf_activity(factory, key.name, activity.name)
      recorded = self._calls[activity_id]
      budget = max(0, MAX_CHAINS - len(recorded))
      if budget == 0 and not loops:
        cuts["chains"] += 1
        continue
      calls: _Calls = [(steps, context)]
      dropped = 0
      for loop_id, items in loops:
        calls, loop_dropped = _foreach_calls(loop_id, items, calls, budget)
        dropped += loop_dropped
      if dropped:
        cuts["chains"] += dropped
      typed = json_values.as_mapping(activity.definition.get("typeProperties"))
      child_key = (
          None if child is None else adf_dump.ObjectKey(key.factory, child)
      )
      for call_steps, call_context in calls:
        if len(recorded) >= MAX_CHAINS:
          cuts["chains"] += 1
          continue
        chain = (*call_steps, activity_id)
        recorded.append((chain, call_context))
        if child_key is None or child_key not in self._dump.pipelines:
          continue
        if child_key == key or child_key in callers:
          cuts["cycle"] += 1
        elif len(callers) + 2 > MAX_CHAIN_DEPTH:
          cuts["depth"] += 1
        else:
          self._visit(
              child_key,
              (*chain, ids.adf_pipeline(factory, child_key.name)),
              {
                  name: adf_expressions.evaluate(raw, call_context)
                  for name, raw in json_values.as_mapping(
                      typed.get("parameters")
                  ).items()
              },
              (*callers, key),
          )

  def _add_runs(
      self,
      activity: adf_dump.Activity,
      calls: _Calls,
      fallback: tuple[tuple[str, ...], adf_expressions.Context],
      inactive: bool,
  ) -> set[str]:
    """Adds `RUNS` per linked chain and counts the activity per factory and host.

    Args:
      activity: The Databricks activity to resolve.
      calls: Reaching `(chain, context)` pairs from active roots and triggers.
      fallback: Default `(chain, context)` used for host reporting when no chain
        reaches `activity`.
      inactive: Whether the activity or an enclosing control activity is
        inactive.

    Returns:
      The distinct target workspace host names resolved across all chains (or
      from `fallback` when no chain reaches `activity`), including hosts where
      the activity stays unlinked; empty if no host resolves.
    """
    # Factory totals count the activity once: its first linked chain, else its
    # first chain, else (with no chain) as in `fallback`, its defaults.
    links = [self._link(activity, *call, inactive) for call in calls]
    runs = [link.runs for link in links if link.runs is not None]
    link = next(
        (each for each in links if each.runs is not None),
        links[0] if links else None,
    )
    if link is None:  # No chain reaches it; the defaults give its host.
      link = self._link(activity, *fallback, inactive)
      reason = link.reason
      if reason in (
          None,
          Unlinked.PATH_UNRESOLVED,
          Unlinked.MAIN_CLASS_NOT_FOUND,
      ):
        reason = Unlinked.NO_CHAIN
      link = dataclasses.replace(link, reason=reason, runs=None)
    factory_counts = self.report.by_factory[activity.pipeline.factory.factory]
    if link.reason is None:
      factory_counts.runs_linked += 1
    else:
      factory_counts.unlinked[link.reason] += 1
    by_host: dict[str, _Link] = {}
    for each in links or [link]:
      if each.host is None:
        continue
      previous = by_host.get(each.host)
      if previous is None or (previous.runs is None and each.runs is not None):
        by_host[each.host] = each
    for host, host_link in by_host.items():
      host_counts = self.report.by_target_host.setdefault(
          host, AdfCounts(in_config=host_link.workspace_id is not None)
      )
      host_counts.activities[str(activity.type)] += 1
      if host_link.reason is None:
        host_counts.runs_linked += 1
      else:
        host_counts.unlinked[host_link.reason] += 1
    for each in runs:
      self._add(model.EdgeKind.RUNS, *each)
    return set(by_host)

  def _link(
      self,
      activity: adf_dump.Activity,
      chain: tuple[str, ...],
      context: adf_expressions.Context,
      inactive: bool,
  ) -> _Link:
    """Resolves where a Databricks activity runs through `chain`."""
    reference = json_values.as_mapping(
        activity.definition.get("linkedServiceName")
    )
    service = json_values.as_text(reference.get("referenceName"))
    linked = None
    if service is not None:
      service_key = adf_dump.ObjectKey(activity.pipeline.factory, service)
      linked = self._dump.linked_services.get(service_key)
    if linked is None:
      return _Link(reason=Unlinked.NO_LINKED_SERVICE)
    # The linked service's context: its parameter defaults, overridden by the
    # activity's values; a value only a run knows leaves a hole.
    properties = json_values.as_mapping(linked.record.get("properties"))
    values = _defaults(json_values.as_mapping(properties.get("parameters")))
    for name, raw in json_values.as_mapping(
        reference.get("parameters")
    ).items():
      result = adf_expressions.evaluate(raw, context)
      if result.known:
        _put_case_insensitive(values, name, result.value)
      else:
        folded = name.lower()
        for existing in [k for k in values if k.lower() == folded]:
          del values[existing]
    service_context = adf_expressions.Context(linked_service=values)
    service_typed = json_values.as_mapping(properties.get("typeProperties"))
    host = host_name(
        adf_expressions.evaluate(
            service_typed.get("domain"), service_context
        ).value
    )
    if host is None:
      return _Link(reason=Unlinked.HOST_UNRESOLVED)
    workspace_id = self._workspace_by_host.get(host)
    # The target: a workspace file, or the unit that declares a main class.
    typed = json_values.as_mapping(activity.definition.get("typeProperties"))
    unit_id: str | None = None
    if inactive:
      reason = Unlinked.INACTIVE
    elif workspace_id is None:
      reason = Unlinked.WORKSPACE_NOT_IN_CONFIG
    elif activity.type == _JAR:
      reason = Unlinked.MAIN_CLASS_NOT_FOUND
      main_class = adf_expressions.evaluate(typed.get("mainClassName"), context)
      if isinstance(main_class.value, str):
        unit_id = self._main_class_unit(workspace_id, main_class.value)
    else:
      reason = Unlinked.PATH_UNRESOLVED
      field, task_type = _PATH_FIELDS[str(activity.type)]
      path = adf_expressions.evaluate(typed.get(field), context).value
      if isinstance(path, str) and path.startswith("/"):
        unit_id = self._resolve_unit(workspace_id, path, task_type)
    if workspace_id is None or unit_id is None:
      return _Link(host, workspace_id, reason=reason)
    # The metastore key: `unknown:` if a run fills a Spark conf metastore
    # setting or `existingClusterId`, from the conf if it selects one, from
    # the existing cluster's stored key, else `unknown:` if unread
    # `newClusterInitScripts` are set; None means the workspace default.
    spark_conf: dict[str, object] = {}
    run_filled = False
    for conf_key, raw in json_values.as_mapping(
        service_typed.get("newClusterSparkConf")
    ).items():
      result = adf_expressions.evaluate(raw, service_context)
      if result.known:
        spark_conf[conf_key] = result.value
      elif conf_key in metastore_key.METASTORE_CONF_KEYS:
        run_filled = True
    settings, flags = metastore_key.cluster_settings(
        {"spark_conf": spark_conf}, global_scripts=(), script_texts={}
    )
    resolved = metastore_key.resolve(workspace_id, settings, flags=flags)
    raw_cluster = service_typed.get("existingClusterId")
    cluster_result = (
        adf_expressions.evaluate(raw_cluster, service_context)
        if raw_cluster is not None
        else adf_expressions.Result(None)
    )
    raw_init_scripts = service_typed.get("newClusterInitScripts")
    init_scripts_result = (
        adf_expressions.evaluate(raw_init_scripts, service_context)
        if raw_init_scripts is not None
        else adf_expressions.Result([])
    )
    has_init_scripts = not init_scripts_result.known or bool(
        init_scripts_result.value
    )
    metastore: str | None = None
    if run_filled or not cluster_result.known:
      metastore = ids.metastore_unknown(workspace_id)
    elif resolved.setting is not None:
      metastore = resolved.key
    elif isinstance(cluster_result.value, str) and cluster_result.value:
      metastore = self._cluster_keys.get(workspace_id, {}).get(
          cluster_result.value
      )
    elif has_init_scripts:
      metastore = ids.metastore_unknown(workspace_id)
    params: dict[str, object] = {}
    unresolved: dict[str, dict[str, str | None]] = {}
    base_parameters = json_values.as_mapping(typed.get("baseParameters"))
    for name, raw in base_parameters.items():
      result = _hide_scrubbed(name, adf_expressions.evaluate(raw, context))
      if result.known:
        params[name] = result.value
      else:
        hole_reason = result.holes[0].reason.value
        unresolved[name] = {"reason": hole_reason, "pattern": result.pattern}
    payload = {
        "entry_id": chain[0],
        "chain": list(chain),
        "params": params,
        "unresolved": unresolved,
        "metastore_key": metastore,
        "workspace_id": workspace_id,
    }
    return _Link(host, workspace_id, runs=(chain[-1], unit_id, payload))

  def _add(
      self,
      edge_kind: model.EdgeKind,
      src_id: str,
      dst_id: str,
      payload: Mapping[str, object],
      inactive: bool = False,
      *,
      kind: model.EvidenceKind = model.EvidenceKind.ADF_DEF,
      level: model.Level = model.Level.A,
  ) -> None:
    """Adds one S0 evidence record (`adf_def`/A by default); flags inactive."""
    if inactive:
      payload = {**payload, "inactive": True}
    self.evidence.append(
        model.Evidence(
            edge_kind=edge_kind,
            src_id=src_id,
            dst_id=dst_id,
            kind=kind,
            level=level,
            stage=_S0,
            extractor_version=self._extractor_version,
            payload=payload,
        )
    )
