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

"""Invocation paths of stage S2: entry points and `%run`/`notebook.run` chains.

`entry_paths` lists the paths that start a run (design §5.1): each active S0
`RUNS` from a job task to an exported CodeUnit, saved query or DLT pipeline;
each active S0 `RUNS` from an ADF activity to an exported CodeUnit or DLT
pipeline, with the call chain, values and holes of its payload (origin
`run_observed` for a run parameter set's `RUNS`); each exported CodeUnit that no
active `RUNS`, `INCLUDES` or `CALLS` reaches; and each saved query and DLT
pipeline that no active level-A `RUNS` reaches (none for a pipeline derived
from ADF calls). A pipeline's path goes on to each notebook or file it
`INCLUDES`, with its
`configuration` as `conf:` values and its `catalog` and `target` (or `schema`)
as the default session. A query's path has its parameter defaults as `widget:`
values and, standalone, its warehouse's metastore key. A job task's path
starts in its task's `initial_catalog`, a standalone CodeUnit's in its
workspace's configured `default_catalog`.

`walk` follows the S1 `INCLUDES` (`%run`) and `CALLS` (`dbutils.notebook.run`)
evidence from a path's CodeUnit, depth first. A target inherits the path's
metastore key and initial catalog; a `%run` target also keeps the
orchestrator's parameters and the path config, a `notebook.run` target gets
neither. A call back to a unit on the path, or deeper than `MAX_DEPTH`, is cut.
"""

import collections
from collections.abc import Mapping, Sequence
import dataclasses
import json

from . import binding
from . import ids
from . import json_values
from . import model
from . import python_values
from . import skeleton_loader
from . import store

# The longest chain of `%run` and `notebook.run` calls that `walk` follows.
MAX_DEPTH = 16
_ACTIVE = model.EvidenceStatus.ACTIVE.value
_PIPELINE = "pipeline"
_QUERY = "query"
_WIDGET = python_values.ParamSource.WIDGET
_CONF = python_values.ParamSource.CONF
_NOT_DELETED_SQL = (
    "coalesce(json_extract_string(attrs, '$.deleted'), '') <> 'true'"
)
_PIPELINE_SQL = (
    f"json_extract_string(attrs, '$.source') = '{_PIPELINE}'"
    f" AND {_NOT_DELETED_SQL}"
)
_QUERY_SQL = (
    f"json_extract_string(attrs, '$.source') = '{_QUERY}' AND"
    f" {_NOT_DELETED_SQL} AND coalesce(json_extract_string(attrs,"
    " '$.export_status'), '') = 'exported'"
)
_EXPORTED_UNITS_SQL = (
    "SELECT id FROM node WHERE kind = 'code_unit'"
    f" AND {skeleton_loader.ACTIVE_EXPORTED_CODE_UNIT_SQL}"
)
_JOB_TASK_ENTRIES_SQL = f"""
SELECT e.src_id, e.dst_id, t.workspace_id,
  json_extract_string(t.attrs, '$.metastore_key'),
  json_extract(e.payload, '$.params'),
  json_extract_string(t.attrs, '$.initial_catalog'),
  coalesce(json_extract_string(e.payload, '$.params_incomplete'), '') = 'true'
FROM evidence e JOIN node t ON t.id = e.src_id
WHERE e.edge_kind = 'RUNS' AND e.status = '{_ACTIVE}' AND t.kind = 'task'
  AND coalesce(json_extract_string(t.attrs, '$.deleted'), '') <> 'true'
  AND e.dst_id IN (SELECT id FROM node WHERE kind = 'code_unit' AND (
    ({skeleton_loader.ACTIVE_EXPORTED_CODE_UNIT_SQL})
    OR ({_QUERY_SQL}) OR ({_PIPELINE_SQL})))
ORDER BY e.src_id, e.dst_id
"""
_ADF_ENTRIES_SQL = f"""
    SELECT e.evidence_id, e.dst_id, u.workspace_id, e.payload, e.kind
    FROM evidence e
    JOIN node a ON a.id = e.src_id
    JOIN node u ON u.id = e.dst_id
    WHERE e.edge_kind = 'RUNS' AND e.status = '{_ACTIVE}'
      AND a.kind = '{model.NodeKind.ADF_ACTIVITY.value}'
      AND (e.dst_id IN ({_EXPORTED_UNITS_SQL})
        OR e.dst_id IN (SELECT id FROM node WHERE kind = 'code_unit'
          AND {_PIPELINE_SQL}))
    ORDER BY e.src_id, e.dst_id, e.evidence_id
"""
_STANDALONE_UNITS_SQL = f"""
SELECT id, workspace_id FROM node
WHERE kind = 'code_unit' AND workspace_id IS NOT NULL
  AND {skeleton_loader.ACTIVE_EXPORTED_CODE_UNIT_SQL}
  AND id NOT IN (SELECT dst_id FROM evidence WHERE status = '{_ACTIVE}'
    AND edge_kind IN ('RUNS', 'INCLUDES', 'CALLS'))
ORDER BY id
"""
_UNRUN_UNITS_SQL = f"""
SELECT id, workspace_id, attrs FROM node
WHERE kind = 'code_unit' AND workspace_id IS NOT NULL
  AND (({_PIPELINE_SQL}) OR ({_QUERY_SQL}))
  AND json_extract_string(attrs, '$.source') = ?
  AND coalesce(json_extract_string(attrs, '$.id_derived'), '') <> 'true'
  AND id NOT IN (SELECT dst_id FROM evidence WHERE status = '{_ACTIVE}'
    AND edge_kind = 'RUNS' AND level = '{model.Level.A.value}')
ORDER BY id
"""
_CONFIGURED_UNITS_SQL = f"""
SELECT id, attrs FROM node
WHERE kind = 'code_unit' AND (({_PIPELINE_SQL}) OR ({_QUERY_SQL}))
"""
_PIPELINE_LIBRARIES_SQL = f"""
SELECT DISTINCT src_id, dst_id FROM evidence
WHERE edge_kind = 'INCLUDES' AND status = '{_ACTIVE}'
  AND stage = '{model.StageName.S0_SKELETON.value}'
  AND dst_id IN ({_EXPORTED_UNITS_SQL})
ORDER BY src_id, dst_id
"""
# Call templates (`#` in the ID) are no CodeUnits, so they are not followed.
_CALL_EDGES_SQL = f"""
SELECT src_id, edge_kind, dst_id, cell, line,
  json_extract(payload, '$.arguments')
FROM evidence
WHERE edge_kind IN ('INCLUDES', 'CALLS') AND status = '{_ACTIVE}'
  AND stage = '{model.StageName.S1_STATIC_PARSE.value}'
  AND dst_id IN ({_EXPORTED_UNITS_SQL})
ORDER BY src_id, cell, line, dst_id
"""


@dataclasses.dataclass(frozen=True)
class PathConfig:
  """What a DLT pipeline or a saved query gives the code on its path.

  Attributes:
    values: Raw values by hole name: a pipeline's `configuration` as `conf:<k>`,
      a query's parameter defaults as `widget:<k>`.
    catalog: The default catalog of table names, or None.
    database: The default database of table names, or None; in a DLT pipeline
      also the schema that `live.` stands for.
    dlt: Whether the code runs in a DLT pipeline.
  """

  values: Mapping[str, object] = dataclasses.field(default_factory=dict)
  catalog: str | None = None
  database: str | None = None
  dlt: bool = False


@dataclasses.dataclass(frozen=True)
class PathEntry:
  """One invocation path to a CodeUnit.

  Attributes:
    unit_id: The CodeUnit the path runs.
    entry_id: The entry point: a job, an ADF pipeline, a pipeline, or the unit
      itself if standalone.
    steps: The node IDs on the path, ending with `unit_id`.
    metastore_key: The metastore that table names resolve against.
    params: The raw parameters the orchestrator passes, by widget name.
    reached_by_orchestrator: Whether a job runs the path.
    config: What a pipeline or query on the path gives its code.
    initial_catalog: The catalog the path's sessions start in, inherited by
      every call target (they run on the same cluster); None for the metastore
      default. A pipeline's `config.catalog` comes first.
    origin: Where `params` come from: a job, an ADF definition, or the parameter
      set of ADF runs, whose level B every evidence on the path gets.
    unresolved: The `(reason, pattern)` of each parameter the orchestrator
      passes with a value only a run knows, by widget name; it binds nothing.
    params_incomplete: Whether the job's parameter map lost entries to the
      dumper's redaction (the `RUNS` payload's `params_incomplete`), so a widget
      missing from `params` may still be set.
  """

  unit_id: str
  entry_id: str
  steps: tuple[str, ...]
  metastore_key: str
  params: Mapping[str, object] = dataclasses.field(default_factory=dict)
  reached_by_orchestrator: bool = True
  config: PathConfig = dataclasses.field(default_factory=PathConfig)
  initial_catalog: str | None = None
  origin: binding.Origin = binding.Origin.JOB_DEF
  unresolved: Mapping[str, tuple[binding.UnresolvedReason, str]] = (
      dataclasses.field(default_factory=dict)
  )
  params_incomplete: bool = False

  @property
  def path_id(self) -> str:
    """The `invocation_path` ID of the path."""
    return ids.invocation_path_id(self.entry_id, self.steps)


@dataclasses.dataclass(frozen=True)
class CallEdge:
  """An active S1 `INCLUDES` (`%run`) or `CALLS` (`notebook.run`) row.

  Attributes:
    edge_kind: `INCLUDES` or `CALLS`.
    dst_id: The CodeUnit called.
    cell: The caller's cell of the call.
    line: The caller's line of the call.
    arguments: The payload's raw `arguments`: the `$k=v` texts of a `%run`, or
      the argument patterns of a `notebook.run` (a dict if they are a literal).
  """

  edge_kind: model.EdgeKind
  dst_id: str
  cell: int | None
  line: int | None
  arguments: object


@dataclasses.dataclass(frozen=True)
class Visit:
  """A CodeUnit that a path reaches, and how.

  Attributes:
    path: The path to the unit.
    caller: The visit whose unit called this one; None for the path's entry
      unit.
    edge: The call from `caller`, or None.
    depth: The number of calls from the entry unit.
  """

  path: PathEntry
  caller: "Visit | None" = None
  edge: CallEdge | None = None
  depth: int = 0

  def child(self, edge: CallEdge) -> "Visit":
    """Returns the visit of the unit that `edge` calls from this one.

    Args:
      edge: A call from this visit's unit; a `%run` keeps the orchestrator's
        parameters (unresolved and incomplete ones too) and the path config, a
        `notebook.run` drops them.
    """
    is_include = edge.edge_kind == model.EdgeKind.INCLUDES
    path = dataclasses.replace(
        self.path,
        unit_id=edge.dst_id,
        steps=(*self.path.steps, edge.dst_id),
        params=self.path.params if is_include else {},
        config=self.path.config if is_include else PathConfig(),
        unresolved=self.path.unresolved if is_include else {},
        params_incomplete=self.path.params_incomplete and is_include,
    )
    return Visit(path, self, edge, self.depth + 1)


def entry_paths(
    graph: store.GraphStore, default_catalogs: Mapping[str, str] | None = None
) -> list[PathEntry]:
  """Returns every path that starts a run; see the module docstring.

  Args:
    graph: The graph store.
    default_catalogs: The `initial_catalog` of standalone CodeUnit paths, by
      workspace ID; None (or a workspace missing from it) gives them none.

  Returns:
    The job task, ADF activity, standalone CodeUnit, pipeline and query paths,
    in that order. A query's path has its parameter defaults; a pipeline's path
    is replaced by one path per library, with the pipeline's config.

  Raises:
    ValueError: If the payload of an ADF activity's `RUNS` is malformed.
  """
  entries = (
      _job_task_entries(graph)
      + _adf_entries(graph)
      + _standalone_entries(graph, default_catalogs or {})
      + _pipeline_entries(graph)
      + _query_entries(graph)
  )
  return _with_unit_config(graph, entries)


def workspace_default_key(graph: store.GraphStore, workspace_id: str) -> str:
  """Returns the metastore key of a workspace's paths without orchestrator.

  Args:
    graph: The graph store.
    workspace_id: The workspace.

  Returns:
    The single key in the `ws:<id>` node's `metastore_keys`; `builtin:<ws>`
    if it lists none (or there is no such node); `unknown:<ws>` if several.
  """
  rows = graph.connection.execute(
      "SELECT json_extract(attrs, '$.metastore_keys') FROM node WHERE id = ?",
      [ids.workspace(workspace_id)],
  ).fetchall()
  value = rows[0][0] if rows else None
  keys = json.loads(value) if value is not None else []
  if not isinstance(keys, list) or not keys:
    return ids.metastore_builtin(workspace_id)
  if len(keys) == 1 and isinstance(keys[0], str):
    return keys[0]
  return ids.metastore_unknown(workspace_id)


def _job_task_entries(graph: store.GraphStore) -> list[PathEntry]:
  """Returns a path per active `RUNS` from a job task to a runnable unit.

  Args:
    graph: The graph store.

  Returns:
    The paths `job → task → unit` to exported CodeUnits, saved queries and DLT
    pipelines, with the task's `metastore_key` (`unknown:<ws>` if it has
    none), `initial_catalog`, the `RUNS` payload's `params` and whether they
    are incomplete.
  """
  entries: list[PathEntry] = []
  rows = graph.connection.execute(_JOB_TASK_ENTRIES_SQL).fetchall()
  for (
      task_id,
      unit_id,
      workspace_id,
      key,
      params_json,
      catalog,
      incomplete,
  ) in rows:
    params = json.loads(params_json) if params_json is not None else {}
    job_id = task_id.rpartition("/task:")[0]
    entries.append(
        PathEntry(
            unit_id=unit_id,
            entry_id=job_id,
            steps=(job_id, task_id, unit_id),
            metastore_key=key or ids.metastore_unknown(workspace_id),
            params=params if isinstance(params, dict) else {},
            initial_catalog=catalog,
            params_incomplete=incomplete,
        )
    )
  return entries


def _adf_entries(graph: store.GraphStore) -> list[PathEntry]:
  """Returns a path per active ADF `RUNS` to an exported unit or DLT pipeline.

  Args:
    graph: The graph store.

  Returns:
    The paths `<payload chain> → unit` from the payload's `entry_id`, with its
    `params` and `unresolved` values (origin `adf_def`, or `run_observed` for
    the `RUNS` of a run parameter set, whose optional `config` gives a DLT
    pipeline's `configuration`, `catalog` and `target` (or `schema`) for that
    path) and its `metastore_key`, else the `workspace_default_key` of the
    unit's workspace.

  Raises:
    ValueError: If a payload is malformed; the message names the evidence.
  """
  default_keys: dict[str, str] = {}
  entries: list[PathEntry] = []
  rows = graph.connection.execute(_ADF_ENTRIES_SQL).fetchall()
  for evidence_id, unit_id, workspace_id, payload_json, kind in rows:
    observed = kind == model.EvidenceKind.RUN_OBSERVED
    try:
      payload = json.loads(payload_json)
      if not isinstance(payload, Mapping):
        raise ValueError("payload is not a JSON object")
      entry_id, chain, params, unresolved, key = map(
          payload.get,
          ("entry_id", "chain", "params", "unresolved", "metastore_key"),
      )
      run_count, parameter_set = map(
          payload.get, ("run_count", "parameter_set")
      )
      config = _run_config(payload.get("config"))
      if not (
          isinstance(entry_id, str)
          and entry_id
          and isinstance(chain, list)
          and chain
          and all(isinstance(step, str) and step for step in chain)
          and isinstance(params, dict)
          and isinstance(unresolved, dict)
          and (key is None or (isinstance(key, str) and bool(key)))
          and (
              not observed
              or (
                  isinstance(run_count, int)
                  and not isinstance(run_count, bool)
                  and run_count > 0
                  and isinstance(parameter_set, str)
                  and parameter_set
              )
          )
      ):
        raise ValueError("a field is missing, empty or has the wrong type")
      holes: dict[str, tuple[binding.UnresolvedReason, str]] = {}
      for name, hole in unresolved.items():
        reason, pattern = hole["reason"], hole["pattern"]
        if not isinstance(pattern, str):
          raise ValueError(f"the pattern of {name!r} is not text")
        holes[name] = (binding.UnresolvedReason(reason), pattern)
    except (KeyError, TypeError, ValueError) as error:
      raise ValueError(
          f"Malformed ADF RUNS payload in evidence {evidence_id}: {error!r}"
      ) from error
    if key is None:
      if workspace_id not in default_keys:
        default_keys[workspace_id] = workspace_default_key(graph, workspace_id)
      key = default_keys[workspace_id]
    entries.append(
        PathEntry(
            unit_id=unit_id,
            entry_id=entry_id,
            steps=(*chain, unit_id),
            metastore_key=key,
            params=params,
            origin=(
                binding.Origin.RUN_OBSERVED
                if observed
                else binding.Origin.ADF_DEF
            ),
            unresolved=holes,
            config=config,
        )
    )
  return entries


def _run_config(raw: object) -> PathConfig:
  """Returns a DLT run's `config` payload as a path's config.

  Args:
    raw: The `config` of a `RUNS` payload; None gives an empty config.

  Raises:
    ValueError: If `raw` is not an object, its `configuration` not an object,
      or its `catalog`, `target` or `schema` not text.
  """
  config = {} if raw is None else raw
  if not isinstance(config, dict):
    raise ValueError("config is not a JSON object")
  conf = config.get("configuration", {})
  if not isinstance(conf, dict) or not all(
      isinstance(config.get(field, ""), str)
      for field in ("catalog", "target", "schema")
  ):
    raise ValueError("a config field has the wrong type")
  return PathConfig(  # A blank text is missing, as in `_pipeline_config`.
      hole_values(conf, _CONF),
      catalog=json_values.as_text(config.get("catalog")),
      database=json_values.as_text(config.get("target"))
      or json_values.as_text(config.get("schema")),
  )


def _standalone_entries(
    graph: store.GraphStore, default_catalogs: Mapping[str, str]
) -> list[PathEntry]:
  """Returns a path per exported unit that no `RUNS`/`INCLUDES`/`CALLS` reach.

  Args:
    graph: The graph store.
    default_catalogs: The initial catalog of the paths, by workspace ID.

  Returns:
    The paths `unit`, with the `workspace_default_key` of its workspace and
    `reached_by_orchestrator` False.
  """
  keys: dict[str, str] = {}
  entries: list[PathEntry] = []
  rows = graph.connection.execute(_STANDALONE_UNITS_SQL).fetchall()
  for unit_id, workspace_id in rows:
    if workspace_id not in keys:
      keys[workspace_id] = workspace_default_key(graph, workspace_id)
    entries.append(
        _standalone(
            unit_id, keys[workspace_id], default_catalogs.get(workspace_id)
        )
    )
  return entries


def _pipeline_entries(graph: store.GraphStore) -> list[PathEntry]:
  """Returns a path per DLT pipeline that no active level-A `RUNS` reaches.

  A pipeline derived from ADF calls (`id_derived`) gets none: only its `RUNS`
  give it paths.

  Args:
    graph: The graph store.

  Returns:
    The paths `pipeline`, with the pipeline's `metastore_key` (`unknown:<ws>`
    if it has none) and `reached_by_orchestrator` False.
  """
  return [
      _standalone(
          unit_id,
          json_values.as_text(attrs.get("metastore_key"))
          or ids.metastore_unknown(workspace_id),
      )
      for unit_id, workspace_id, attrs in _unrun_units(graph, _PIPELINE)
  ]


def _query_entries(graph: store.GraphStore) -> list[PathEntry]:
  """Returns a path per exported saved query that no level-A `RUNS` reaches.

  Args:
    graph: The graph store.

  Returns:
    The paths `query`, with the metastore key of the query's warehouse in the
    `ws:<id>` node's `warehouses` (else the `workspace_default_key`) and
    `reached_by_orchestrator` False.
  """
  warehouses: dict[str, Mapping[str, object]] = {}
  default_keys: dict[str, str] = {}
  entries: list[PathEntry] = []
  for unit_id, workspace_id, attrs in _unrun_units(graph, _QUERY):
    if workspace_id not in warehouses:
      warehouses[workspace_id] = _warehouses(graph, workspace_id)
      default_keys[workspace_id] = workspace_default_key(graph, workspace_id)
    warehouse_id = json_values.as_text(attrs.get("warehouse_id")) or ""
    warehouse = json_values.as_mapping(
        warehouses[workspace_id].get(warehouse_id)
    )
    key = json_values.as_text(warehouse.get("metastore_key"))
    entries.append(_standalone(unit_id, key or default_keys[workspace_id]))
  return entries


def call_edges(graph: store.GraphStore) -> dict[str, list[CallEdge]]:
  """Returns the active S1 `INCLUDES`/`CALLS` rows to exported units.

  Args:
    graph: The graph store.

  Returns:
    The rows by caller, in `(cell, line)` order.
  """
  edges: collections.defaultdict[str, list[CallEdge]] = collections.defaultdict(
      list
  )
  rows = graph.connection.execute(_CALL_EDGES_SQL).fetchall()
  for src_id, edge_kind, dst_id, cell, line, arguments in rows:
    edges[src_id].append(
        CallEdge(
            model.EdgeKind(edge_kind),
            dst_id,
            cell,
            line,
            json.loads(arguments) if arguments is not None else None,
        )
    )
  return dict(edges)


def walk(
    root: PathEntry,
    edges: Mapping[str, Sequence[CallEdge]],
    *,
    max_depth: int = MAX_DEPTH,
) -> tuple[list[Visit], int]:
  """Follows the calls from a path's unit, depth first.

  Args:
    root: The entry path.
    edges: The calls by caller, in source order.
    max_depth: The longest chain of calls followed.

  Returns:
    The visits, the root's first and each unit's targets in call order, and
    the number of calls cut: to a unit already on the path, or deeper than
    `max_depth`.
  """
  visits: list[Visit] = []
  cut = 0
  pending = [Visit(root)]
  while pending:
    visit = pending.pop()
    visits.append(visit)
    targets: list[Visit] = []
    for edge in edges.get(visit.path.unit_id, ()):
      if edge.dst_id in visit.path.steps or visit.depth >= max_depth:
        cut += 1
      else:
        targets.append(visit.child(edge))
    pending += reversed(targets)
  return visits, cut


def hole_values(raw: object, source: str) -> dict[str, object]:
  """Returns the entries of a raw JSON object by hole name.

  Args:
    raw: The object, e.g. task parameters; anything else gives no entries.
    source: The hole source, e.g. `widget`.

  Returns:
    The values by `<source>:<key>`.
  """
  return {
      f"{source}:{key}": value
      for key, value in json_values.as_mapping(raw).items()
  }


def _standalone(
    unit_id: str, metastore_key: str, initial_catalog: str | None = None
) -> PathEntry:
  """Returns the path `unit` that no orchestrator runs."""
  return PathEntry(
      unit_id=unit_id,
      entry_id=unit_id,
      steps=(unit_id,),
      metastore_key=metastore_key,
      reached_by_orchestrator=False,
      initial_catalog=initial_catalog,
  )


def _unrun_units(
    graph: store.GraphStore, source: str
) -> list[tuple[str, str, Mapping[str, object]]]:
  """Returns `(id, workspace_id, attrs)` of the pipelines or queries not run."""
  rows = graph.connection.execute(_UNRUN_UNITS_SQL, [source]).fetchall()
  return [
      (unit_id, workspace_id, json_values.as_mapping(json.loads(attrs)))
      for unit_id, workspace_id, attrs in rows
  ]


def _warehouses(
    graph: store.GraphStore, workspace_id: str
) -> Mapping[str, object]:
  """Returns the `warehouses` attr of a workspace's node; empty if none."""
  rows = graph.connection.execute(
      "SELECT json_extract(attrs, '$.warehouses') FROM node WHERE id = ?",
      [ids.workspace(workspace_id)],
  ).fetchall()
  if not rows or rows[0][0] is None:
    return {}
  return json_values.as_mapping(json.loads(rows[0][0]))


def _with_unit_config(
    graph: store.GraphStore, entries: Sequence[PathEntry]
) -> list[PathEntry]:
  """Returns `entries` with the config of the queries and pipelines they run.

  Args:
    graph: The graph store.
    entries: The paths; a path to a pipeline is replaced by one path per
      exported library that the pipeline `INCLUDES`.
  """
  configured_units = {
      unit_id: json_values.as_mapping(json.loads(attrs))
      for unit_id, attrs in graph.connection.execute(
          _CONFIGURED_UNITS_SQL
      ).fetchall()
  }
  libraries: collections.defaultdict[str, list[str]] = collections.defaultdict(
      list
  )
  for pipeline_id, library_id in graph.connection.execute(
      _PIPELINE_LIBRARIES_SQL
  ).fetchall():
    libraries[pipeline_id].append(library_id)
  configured: list[PathEntry] = []
  for entry in entries:
    attrs = configured_units.get(entry.unit_id)
    if attrs is None:
      configured.append(entry)
    elif attrs.get("source") == _QUERY:
      parameters = attrs.get("parameters")
      config = PathConfig(hole_values(parameters, _WIDGET))
      configured.append(dataclasses.replace(entry, config=config))
    else:  # A run's own pipeline config (`entry.config`) goes over the unit's.
      unit_config = _pipeline_config(attrs)
      config = dataclasses.replace(
          unit_config,
          values={**unit_config.values, **entry.config.values},
          catalog=entry.config.catalog or unit_config.catalog,
          database=entry.config.database or unit_config.database,
      )
      configured += [
          dataclasses.replace(
              entry,
              unit_id=library_id,
              steps=(*entry.steps, library_id),
              config=config,
          )
          for library_id in libraries[entry.unit_id]
      ]
  return configured


def _pipeline_config(attrs: Mapping[str, object]) -> PathConfig:
  """Returns a DLT pipeline's config from its node's attrs."""
  return PathConfig(
      hole_values(attrs.get("configuration"), _CONF),
      catalog=json_values.as_text(attrs.get("catalog")),
      database=json_values.as_text(attrs.get("target"))
      or json_values.as_text(attrs.get("schema")),
      dlt=True,
  )
