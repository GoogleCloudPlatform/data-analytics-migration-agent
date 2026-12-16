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

"""Stage S2, static binding: fills template holes along each invocation path.

`invocation_paths` gives the paths: job tasks, standalone CodeUnits, DLT
pipelines and saved queries (design §5.1), each followed through `%run` and
`dbutils.notebook.run` calls. On each unit a path reaches, the unit's S1
templates are filled with `binding.resolve` from a layered scope (§5.3, see
`_Scopes.scope`): orchestrator parameters, then caller arguments, then the
values of the unit's own code, of the units it `%run`s and of its `%run`
caller, then the pipeline's `configuration` or the query's parameter defaults,
then the unit's widget defaults and SQL `SET` / `DECLARE` values. On a job path
whose parameter map lost entries to the dumper's redaction, a widget no listed
job parameter or `notebook.run` argument sets stays unresolved instead of
taking a `%run` argument, the path config or a default. A filled
name, qualified with the template's `USE` session (in a DLT pipeline, by
default its catalog and target, which `live.` stands for; elsewhere, by default
the path's initial catalog), gives a Dataset node and `READS`/`WRITES`
evidence from the unit; each filled hole gives `BINDS`, both at level A, or
level B with kind `run_observed` on an ADF run path; each unfilled hole gives
level-U `BINDS` with its reason. The
`LOCATION` of a `CREATE TABLE` is filled from the same scope into the `WRITES`
payload (`location`, and `location_unresolved` if a hole stays unfilled). Temp
and DLT views give no Dataset. A fresh run retires all earlier S2 evidence
first; a resumed run skips the entry paths already completed.
"""

import collections
from collections.abc import Iterable, Mapping, Sequence
import dataclasses
import itertools
import json
import posixpath
import types
from typing import TypeVar

from . import binding
from . import ids
from . import invocation_paths
from . import json_values
from . import model
from . import pipeline
from . import python_extractor
from . import python_values
from . import sql_extractor
from . import store

EXTRACTOR_VERSION = "11"
_S2 = model.StageName.S2_STATIC_BINDING
# File extensions of local dumps; Databricks' `notebookPath()` has none.
_NOTEBOOK_SUFFIXES = frozenset({".ipynb", ".py", ".scala", ".sql"})
# Entry paths per `write_batch`; the S1 batch size.
_BATCH_SIZE = 200
_COUNT_NAMES = (
    "paths",
    "paths_cut_cycle",
    "reads",
    "writes",
    "binds",
    "binds_unresolved",
)
NO_DATASET_VIEW_TYPES = frozenset({"temp", "global_temp", "dlt"})
_ACCESS_EDGES = types.MappingProxyType({
    model.EdgeKind.READS_T: model.EdgeKind.READS,
    model.EdgeKind.WRITES_T: model.EdgeKind.WRITES,
})
_WIDGET = python_values.ParamSource.WIDGET
_VARIABLE_SOURCE = python_values.ParamSource.VAR
# Param sources whose values bind as code defaults, below the path config.
_DEFAULT_SOURCES = frozenset({
    _WIDGET,
    python_values.ParamSource.CONF,
    python_values.ParamSource.SQL_VAR,
})
_SESSION_KEYS = (sql_extractor.CURRENT_CATALOG, sql_extractor.CURRENT_DATABASE)
_LIVE_SCHEMA = "live"
_HoleT = TypeVar("_HoleT", binding.BoundHole, binding.UnresolvedHole)
_Layer = Mapping[str, binding.Binding]
_ACTIVE = model.EvidenceStatus.ACTIVE.value
_TEMPLATE_USES_SQL = f"""
SELECT e.src_id, e.edge_kind, e.dst_id, e.file, e.cell, e.line, t.attrs
FROM evidence e JOIN node t ON t.id = e.dst_id
WHERE list_contains(?, e.src_id) AND e.status = '{_ACTIVE}'
  AND e.edge_kind IN ('READS_T', 'WRITES_T') AND t.kind = 'template'
ORDER BY e.src_id, e.cell, e.line, e.dst_id
"""
_DEFINED_PARAMS_SQL = f"""
SELECT e.src_id, e.cell, p.id, p.attrs
FROM evidence e JOIN node p ON p.id = e.dst_id
WHERE list_contains(?, e.src_id) AND e.status = '{_ACTIVE}'
  AND e.edge_kind = 'DEFINES' AND p.kind = 'param'
"""


@dataclasses.dataclass(frozen=True)
class _TemplateUse:
  """A unit's active `READS_T`/`WRITES_T` evidence row and its Template."""

  edge_kind: model.EdgeKind
  template_id: str
  file: str | None
  cell: int | None
  line: int | None
  attrs: Mapping[str, object]


@dataclasses.dataclass(frozen=True)
class _UnitParams:
  """The values a unit's own code sets.

  Attributes:
    variables: Its `(hole, binding, cell)` `var:` entries, which the units that
      `%run` it see too.
    defaults: Its widget defaults and its `conf:` and `sql_var:` values; an
      empty or blank widget default is a placeholder (`Binding.placeholder`).
  """

  variables: tuple[tuple[str, binding.Binding, int | None], ...] = ()
  defaults: _Layer = dataclasses.field(default_factory=dict)

  def variables_before(
      self, before_cell: int | None
  ) -> dict[str, binding.Binding]:
    """Returns `var:` bindings from cells before `before_cell` (all if None)."""
    return {
        hole: found
        for hole, found, cell in self.variables
        if _is_before(cell, before_cell)
    }


class StaticBindingStage:
  """Stage S2: writes Datasets and `BINDS`/`READS`/`WRITES` per path."""

  @property
  def name(self) -> model.StageName:
    """The stage this class implements."""
    return _S2

  @property
  def extractor_version(self) -> str:
    """The version recorded with each run."""
    return EXTRACTOR_VERSION

  def run(self, context: pipeline.StageContext) -> dict[str, int]:
    """Binds every entry path and its calls in batches of `_BATCH_SIZE`.

    Args:
      context: The run's store, options and completed paths.

    Returns:
      Counts of this attempt: `paths` (invocation paths written, call targets
      included), `paths_cut_cycle` (calls not followed: a cycle, or deeper
      than `invocation_paths.MAX_DEPTH`), `reads` and `writes` (evidence
      rows), `binds` (filled: level A, or B on a run path) and
      `binds_unresolved` (level U).

    Raises:
      ValueError: If the config sets any S2 option; S2 takes none.
    """
    if context.options:
      unknown = ", ".join(sorted(context.options))
      raise ValueError(f"Unknown S2 option(s): {unknown}")
    graph = context.store
    if not context.completed_unit_ids:
      code_units = graph.content_hashes(model.NodeKind.CODE_UNIT).keys()
      graph.mark_evidence_stale(code_units, stages=[_S2], match_dst=False)
    edges = invocation_paths.call_edges(graph)
    default_catalogs = {
        workspace.id: workspace.default_catalog
        for workspace in context.config.workspaces
        if workspace.default_catalog is not None
    }
    entries = [
        entry
        for entry in invocation_paths.entry_paths(graph, default_catalogs)
        if not context.is_completed(entry.path_id)
    ]
    counts = collections.Counter(dict.fromkeys(_COUNT_NAMES, 0))
    for start in range(0, len(entries), _BATCH_SIZE):
      batch = entries[start : start + _BATCH_SIZE]
      counts.update(_bind_batch(context, batch, edges))
    return dict(counts)


def _bind_batch(
    context: pipeline.StageContext,
    entries: Sequence[invocation_paths.PathEntry],
    edges: Mapping[str, Sequence[invocation_paths.CallEdge]],
) -> collections.Counter[str]:
  """Binds one batch of entry paths and their calls, and writes it.

  Args:
    context: The run's context.
    entries: The entry paths; each is completed with all its call targets.
    edges: The `%run` and `notebook.run` calls, by caller.

  Returns:
    The batch's counts; see `StaticBindingStage.run`.
  """
  visits, cut = _walk_all(entries, edges)
  unit_ids = sorted({visit.path.unit_id for visit in visits})
  uses = _template_uses(context.store, unit_ids)
  scopes = _Scopes(_unit_params(context.store, unit_ids), edges)
  uc_keys = {
      workspace.id: workspace.uc_metastore_key
      for workspace in context.config.workspaces
  }
  nodes: list[model.Node] = []
  evidence: list[model.Evidence] = []
  for visit in visits:
    # Code unit IDs are `ws:<workspace>/...`.
    workspace_id = visit.path.unit_id.partition("/")[0].removeprefix("ws:")
    for use in uses.get(visit.path.unit_id, ()):
      scope = scopes.scope(visit, use.cell)
      use_nodes, use_evidence = _bind_template(
          visit.path, use, scope, uc_keys.get(workspace_id)
      )
      nodes += use_nodes
      evidence += use_evidence
  paths = {
      path.path_id: model.InvocationPath(
          path.path_id, path.entry_id, path.steps, path.metastore_key
      )
      for path in (visit.path for visit in visits)
  }
  context.write_batch(
      [model.CompletedUnit(entry.path_id) for entry in entries],
      nodes=nodes,
      evidence=evidence,
      paths=paths.values(),
  )
  return _batch_counts(evidence, paths=len(paths), cut=cut)


def _walk_all(
    entries: Sequence[invocation_paths.PathEntry],
    edges: Mapping[str, Sequence[invocation_paths.CallEdge]],
) -> tuple[list[invocation_paths.Visit], int]:
  """Returns the visits of all `entries` and the number of calls cut."""
  visits: list[invocation_paths.Visit] = []
  cut = 0
  for entry in entries:
    entry_visits, entry_cut = invocation_paths.walk(entry, edges)
    visits += entry_visits
    cut += entry_cut
  return visits, cut


def _batch_counts(
    evidence: Sequence[model.Evidence], *, paths: int, cut: int
) -> collections.Counter[str]:
  """Returns the counts of a batch; see `StaticBindingStage.run`."""
  binds = [r.level for r in evidence if r.edge_kind == model.EdgeKind.BINDS]
  return collections.Counter(
      paths=paths,
      paths_cut_cycle=cut,
      reads=sum(row.edge_kind == model.EdgeKind.READS for row in evidence),
      writes=sum(row.edge_kind == model.EdgeKind.WRITES for row in evidence),
      binds=len(binds) - binds.count(model.Level.U),
      binds_unresolved=binds.count(model.Level.U),
  )


class _Scopes:
  """Builds the scope of the code of a visit; see `scope`."""

  def __init__(
      self,
      params: Mapping[str, _UnitParams],
      edges: Mapping[str, Sequence[invocation_paths.CallEdge]],
  ) -> None:
    """Initializes the builder.

    Args:
      params: The values of each visited unit's own code.
      edges: The `%run` and `notebook.run` calls, by caller.
    """
    self._params = params
    self._edges = edges
    # Keyed by `id(visit)`: `Visit` holds mappings, so it is not hashable, and
    # the visits of a batch outlive this builder.
    self._cache: dict[tuple[int, int | None], binding.Scope] = {}

  def scope(
      self, visit: invocation_paths.Visit, before_cell: int | None
  ) -> binding.Scope:
    """Returns the bindings that a visit's code sees in a cell.

    Layers, highest first: the orchestrator's parameters as `widget:` holes
    (on the entry unit and its `%run` targets); the arguments of the call that
    ran the unit; the unit's own `var:` values before the cell; those of the
    units it `%run`s before the cell (the later `%run` first); for a `%run`
    target, these same layers of its caller at the `%run`; the path config;
    the unit's widget defaults and `conf:` / `sql_var:` values, those of the
    units it `%run`s before the cell, and those of its `%run` callers (the
    nearest first), where an empty or blank widget default is a placeholder
    skipped by ordinary holes and only `""` selects the next operand of an
    `or:` hole; `context:notebook_path` (see `_notebook_path_layer`). On a path
    whose job parameters are incomplete (`PathEntry.params_incomplete`), a
    `widget:` hole that no job parameter binds stays unresolved with reason
    `incomplete_parameters`, as the job may set it in the lost entries: it
    does not take a `%run` argument (see `_arguments`), the path config or a
    default.

    Args:
      visit: The visit.
      before_cell: The cell of the code; None for the end of the unit.
    """
    key = (id(visit), before_cell)
    if key not in self._cache:
      path = visit.path
      config = _raw_layer(path.config.values, binding.Origin.PATH_CONFIG)
      defaults = self._default_layers(visit, before_cell)
      masked: _Layer = {}
      missing: dict[str, binding.UnresolvedReason] = {}
      if path.params_incomplete:
        reason = binding.UnresolvedReason.INCOMPLETE_PARAMETERS
        names = itertools.chain.from_iterable((config, *defaults))
        masked = dict.fromkeys(
            (name for name in names if name.startswith(f"{_WIDGET}:")),
            binding.Binding("", path.origin, unresolved=reason),
        )
        missing[_WIDGET] = reason
      layers = [
          *self._shared_layers(visit, before_cell),
          masked,
          config,
          *defaults,
          _notebook_path_layer(visit),
      ]
      self._cache[key] = binding.Scope(tuple(layers), missing)
    return self._cache[key]

  def _shared_layers(
      self, visit: invocation_paths.Visit, before_cell: int | None
  ) -> list[_Layer]:
    """Returns the layers of `scope` above the path config."""
    path = visit.path
    own = self._params.get(path.unit_id, _UnitParams())
    params = invocation_paths.hole_values(path.params, _WIDGET)
    unresolved = {
        f"{_WIDGET}:{name}": binding.Binding(
            pattern, path.origin, unresolved=reason
        )
        for name, (reason, pattern) in path.unresolved.items()
    }
    layers = [
        {**_raw_layer(params, path.origin), **unresolved},
        self._arguments(visit),
        own.variables_before(before_cell),
        *(
            included.variables_before(None)
            for included in self._included(
                path.unit_id, before_cell, {path.unit_id}
            )
        ),
    ]
    if (run_caller := _run_caller(visit)) is not None:
      caller, run_cell = run_caller
      layers += self._shared_layers(caller, run_cell)
    return layers

  def _default_layers(
      self, visit: invocation_paths.Visit, before_cell: int | None
  ) -> list[_Layer]:
    """Returns code defaults of a unit, its `%run`s, and its `%run` callers."""
    unit_id = visit.path.unit_id
    layers = [
        self._params.get(unit_id, _UnitParams()).defaults,
        *(
            included.defaults
            for included in self._included(unit_id, before_cell, {unit_id})
        ),
    ]
    if (run_caller := _run_caller(visit)) is not None:
      caller, run_cell = run_caller
      layers += self._default_layers(caller, run_cell)
    return layers

  def _arguments(self, visit: invocation_paths.Visit) -> _Layer:
    """Returns the arguments of the call that ran a visit's unit, as widgets.

    `%run $k=v` texts are bound as written, except on a path whose job
    parameters are incomplete, where the job may set the widget in a lost
    entry, and that beats them. `notebook.run` argument patterns
    are filled in the caller's scope at the call; one that stays unfilled is
    bound with the reason, so the hole does not fall back to a default.

    Args:
      visit: The visit; the entry unit has no arguments.
    """
    edge, caller = visit.edge, visit.caller
    if edge is None or caller is None:
      return {}
    arguments = invocation_paths.hole_values(edge.arguments, _WIDGET)
    if edge.edge_kind == model.EdgeKind.INCLUDES:
      if visit.path.params_incomplete:
        return {}
      return _raw_layer(arguments, binding.Origin.CALLER_ARGUMENT)
    caller_scope = self.scope(caller, edge.cell)
    return {
        name: _filled_argument(value, caller_scope)
        for name, value in arguments.items()
        if isinstance(value, str)
    }

  def _included(
      self, unit_id: str, before_cell: int | None, seen: set[str]
  ) -> list[_UnitParams]:
    """Returns the `_UnitParams` of the units that a unit `%run`s.

    Args:
      unit_id: The unit.
      before_cell: Only `%run`s in earlier cells count; None for all.
      seen: The units already collected, or being collected; updated, so each
        unit's values are added once (at their highest precedence) and cycles
        stop.

    Returns:
      The later `%run` first; each target's own values before those of the
      units it `%run`s.
    """
    params: list[_UnitParams] = []
    for edge in reversed(self._edges.get(unit_id, ())):
      if (
          edge.edge_kind != model.EdgeKind.INCLUDES
          or edge.dst_id in seen
          or not _is_before(edge.cell, before_cell)
      ):
        continue
      seen.add(edge.dst_id)
      params.append(self._params.get(edge.dst_id, _UnitParams()))
      params += self._included(edge.dst_id, None, seen)
    return params


def _run_caller(
    visit: invocation_paths.Visit,
) -> tuple[invocation_paths.Visit, int | None] | None:
  """Returns the `%run` caller of a visit, if any.

  Args:
    visit: The visit.

  Returns:
    The caller's visit and the cell of its `%run`; None for the entry unit
    and for a `notebook.run` target.
  """
  edge, caller = visit.edge, visit.caller
  if (
      edge is None
      or caller is None
      or edge.edge_kind != model.EdgeKind.INCLUDES
  ):
    return None
  return caller, edge.cell


def _notebook_path_layer(visit: invocation_paths.Visit) -> _Layer:
  """Returns `context:notebook_path` bound to the visit's notebook path.

  A `%run` target runs as its top `%run` caller, so the path is that
  caller's; a file extension is stripped, since `notebookPath()` has none. A
  pipeline or query unit has no path and binds nothing.

  Args:
    visit: The visit.
  """
  while (run_caller := _run_caller(visit)) is not None:
    visit = run_caller[0]
  path = ids.code_unit_path(visit.path.unit_id)
  if path is None:
    return {}
  stem, suffix = posixpath.splitext(path)
  if suffix.lower() in _NOTEBOOK_SUFFIXES:
    path = stem
  value = python_values.StrValue((path,)).pattern
  found = binding.Binding(value, binding.Origin.NOTEBOOK_CONTEXT)
  return {python_values.NOTEBOOK_PATH.name: found}


def _is_before(cell: int | None, before_cell: int | None) -> bool:
  """Returns whether `cell` precedes `before_cell`; unknown cells do."""
  return before_cell is None or cell is None or cell < before_cell


def _raw_layer(
    values: Mapping[str, object], origin: binding.Origin
) -> dict[str, binding.Binding]:
  """Returns the bindings of raw JSON values by hole name; drops containers."""
  return {
      name: found
      for name, value in values.items()
      if (found := binding.raw_binding(value, origin))
  }


def _filled_argument(pattern: str, scope: binding.Scope) -> binding.Binding:
  """Returns a `notebook.run` argument pattern filled in the caller's scope.

  Args:
    pattern: The argument's pattern.
    scope: The caller's scope at the call.

  Returns:
    The filled text, keeping the worst-level non-literal origin from `scope`
    (the first at a tie); or the pattern with the reason of its first unfilled
    hole (`malformed_name` if it is not a valid pattern).
  """
  origin = binding.Origin.CALLER_ARGUMENT
  try:
    resolution = binding.resolve(pattern, scope)
  except ValueError:
    reason = binding.UnresolvedReason.MALFORMED_NAME
    return binding.Binding(pattern, origin, unresolved=reason)
  if resolution.text is None:
    reason = resolution.unresolved[0].reason
    return binding.Binding(pattern, origin, unresolved=reason)
  resolved_origin = max(
      (
          hole.origin
          for hole in resolution.bound
          if hole.origin.evidence_kind != model.EvidenceKind.LITERAL
      ),
      key=lambda found: found.level.rank,
      default=origin,
  )
  return binding.Binding(
      python_values.StrValue((resolution.text,)).pattern, resolved_origin
  )


def _template_uses(
    graph: store.GraphStore, unit_ids: Sequence[str]
) -> dict[str, list[_TemplateUse]]:
  """Returns the template uses of `unit_ids`, by unit, in source order."""
  uses: collections.defaultdict[str, list[_TemplateUse]] = (
      collections.defaultdict(list)
  )
  rows = graph.connection.execute(_TEMPLATE_USES_SQL, [unit_ids]).fetchall()
  for unit_id, edge_kind, template_id, file, cell, line, attrs in rows:
    uses[unit_id].append(
        _TemplateUse(
            model.EdgeKind(edge_kind),
            template_id,
            file,
            cell,
            line,
            json.loads(attrs),
        )
    )
  return uses


def _param_cell(
    attrs: Mapping[str, object], fallback_cell: int | None
) -> int | None:
  """Returns the last binding cell in `attrs['locations']`, else `fallback_cell`."""
  cells = [
      cell
      for location in json_values.as_list(attrs.get("locations"))
      if isinstance(cell := json_values.as_mapping(location).get("cell"), int)
      and not isinstance(cell, bool)
  ]
  return cells[-1] if cells else fallback_cell


def _unit_params(
    graph: store.GraphStore, unit_ids: Sequence[str]
) -> dict[str, _UnitParams]:
  """Returns the values that the own code of `unit_ids` sets, by unit.

  A Param's value is its last set value (e.g. SQL `SET k = v`), else its
  default (e.g. a widget's or a `DECLARE`'s); one that is not text is skipped,
  and an empty or blank widget value is a placeholder binding.

  Args:
    graph: The graph store.
    unit_ids: The units.
  """
  variables: collections.defaultdict[
      str, dict[str, tuple[binding.Binding, int | None]]
  ] = collections.defaultdict(dict)
  defaults: collections.defaultdict[str, dict[str, binding.Binding]] = (
      collections.defaultdict(dict)
  )
  rows = graph.connection.execute(_DEFINED_PARAMS_SQL, [unit_ids]).fetchall()
  for unit_id, cell, param_id, attrs_json in rows:
    attrs = json.loads(attrs_json)
    source = attrs.get("source")
    values = [
        v
        for v in json_values.as_list(attrs.get("values"))
        if isinstance(v, str)
    ]
    value = values[-1] if values else attrs.get("default")
    if not isinstance(value, str):
      continue
    # An empty or blank widget default is a placeholder for an orchestrator
    # value: an ordinary hole falls through to lower layers or `no_binding`,
    # and only an empty (`""`) default selects the next operand of an `or:`
    # hole (blank defaults stay unresolved).
    found = binding.Binding(
        value,
        binding.Origin.CODE_DEFAULT,
        param_id,
        placeholder=source == _WIDGET and not value.strip(),
    )
    hole = f"{source}:{attrs.get('key')}"
    if source == _VARIABLE_SOURCE:
      variables[unit_id][hole] = (found, _param_cell(attrs, cell))
    elif source in _DEFAULT_SOURCES:
      defaults[unit_id][hole] = found
  return {
      unit_id: _UnitParams(
          tuple(
              (hole, found, cell)
              for hole, (found, cell) in variables[unit_id].items()
          ),
          defaults[unit_id],
      )
      for unit_id in {*variables, *defaults}
  }


def _bind_template(
    entry: invocation_paths.PathEntry,
    use: _TemplateUse,
    scope: binding.Scope,
    uc_metastore_key: str | None,
) -> tuple[list[model.Node], list[model.Evidence]]:
  """Returns the Dataset node and evidence of one template use on a path."""
  attrs = use.attrs
  op = attrs.get("op")
  if (
      op == python_extractor.TemplateOp.CALL
      or attrs.get("view_type") in NO_DATASET_VIEW_TYPES
  ):
    return [], []
  if op == python_extractor.TemplateOp.SQL:
    reason = binding.UnresolvedReason.SQL_STATEMENT_FAILED
    return [], [_template_failure(entry, use, reason)]
  malformed = binding.UnresolvedReason.MALFORMED_NAME
  config = entry.config
  try:
    name = binding.resolve(str(attrs.get("pattern") or ""), scope)
    text = _live_table(attrs, name.text, config)
    keys = _session_keys(attrs, text)
    session = [
        binding.resolve(_session_pattern(attrs, key, entry), scope)
        for key in keys
    ]
  except ValueError:
    return [], [_template_failure(entry, use, malformed)]
  resolutions = [name, *session]
  bound = _distinct(r.bound for r in resolutions)
  unresolved = _distinct(r.unresolved for r in resolutions)
  evidence = [_hole_evidence(entry, use, h) for h in (*bound, *unresolved)]
  if text is None or unresolved:
    return [], evidence
  values = {key: r.text or None for key, r in zip(keys, session, strict=True)}
  try:
    dataset = binding.dataset_node(
        text,
        is_path=attrs.get("kind") == python_extractor.TemplateKind.PATH,
        stage=_S2,
        current_catalog=values.get(sql_extractor.CURRENT_CATALOG),
        current_database=values.get(sql_extractor.CURRENT_DATABASE),
        metastore_key=entry.metastore_key,
        uc_metastore_key=uc_metastore_key,
    )
  except ValueError:
    return [], [*evidence, _template_failure(entry, use, malformed)]
  # A `CREATE TABLE ... LOCATION`: the location filled in the same scope, for
  # S4's `LOCATED_AT`.
  location: dict[str, object] = {}
  if pattern := attrs.get("location"):
    try:
      filled = binding.resolve(str(pattern), scope)
    except ValueError:
      location = {"location": None, "location_unresolved": malformed}
    else:
      location = {"location": filled.text}
      if filled.text is None:
        location["location_unresolved"] = filled.unresolved[0].reason
  return [dataset], [
      *evidence,
      _access_evidence(entry, use, dataset, bound, location),
  ]


def _live_table(
    attrs: Mapping[str, object],
    name: str | None,
    config: invocation_paths.PathConfig,
) -> str | None:
  """Returns a filled name, `live.<t>` as `<target>.<t>` in a pipeline.

  Args:
    attrs: The Template's attrs; paths are returned as they are.
    name: The filled name, or None if it has unresolved holes.
    config: The path config; a DLT pipeline's database is its target. Without
      one, `live.<t>` is returned as it is.
  """
  target = config.database
  if (
      name is None
      or not config.dlt
      or not target
      or attrs.get("kind") == python_extractor.TemplateKind.PATH
  ):
    return name
  try:
    if binding.table_part_count(name) != 2:
      return name
  except ValueError:
    return name
  schema, _, table = name.partition(".")
  if schema.strip().strip("`").lower() != _LIVE_SCHEMA:
    return name
  # A 2-part name, so the template's `USE` database does not apply.
  return f"`{target}`.{table}" if "." in target else f"{target}.{table}"


def _session_pattern(
    attrs: Mapping[str, object],
    key: str,
    entry: invocation_paths.PathEntry,
) -> str:
  """Returns a template's session value pattern, else the path's default.

  Args:
    attrs: The Template's attrs.
    key: `current_catalog` or `current_database`.
    entry: The path: its config (e.g. a DLT pipeline's catalog and target), then
      its initial catalog.

  Returns:
    The pattern; empty text (no value) if neither has one.
  """
  pattern = attrs.get(key)
  if pattern:
    return str(pattern)
  config = entry.config
  if key == sql_extractor.CURRENT_CATALOG:
    default = config.catalog or entry.initial_catalog
  else:
    default = config.database
  return python_values.StrValue((default,)).pattern if default else ""


def _session_keys(
    attrs: Mapping[str, object], name: str | None
) -> tuple[str, ...]:
  """Returns the session attrs that qualify a template's filled name.

  Args:
    attrs: The Template's attrs.
    name: The filled name, or None if it has unresolved holes.

  Returns:
    Catalog and database for a 1-part table name, the catalog for a 2-part
    one, and none for paths, longer names or an unresolved name.
  """
  if name is None or attrs.get("kind") == python_extractor.TemplateKind.PATH:
    return ()
  try:
    part_count = binding.table_part_count(name)
  except ValueError:
    return ()
  return {1: _SESSION_KEYS, 2: (sql_extractor.CURRENT_CATALOG,)}.get(
      part_count, ()
  )


def _distinct(groups: Iterable[Sequence[_HoleT]]) -> list[_HoleT]:
  """Returns the holes of all groups without repeats, in order."""
  return list(dict.fromkeys(itertools.chain.from_iterable(groups)))


def _path_kind_level(
    entry: invocation_paths.PathEntry, origins: Iterable[binding.Origin]
) -> tuple[model.EvidenceKind, model.Level]:
  """Returns the evidence kind and level on a path of values from `origins`.

  Args:
    entry: The path; its origin wins when its level is worse, so a run path
      gives level B even to literal names.
    origins: The origins of the filled values.

  Returns:
    The kind and level of the worst-level non-literal origin (the first at a
    tie) or of the path's origin; else `literal` at level A.
  """
  found = max(
      (o for o in origins if o.evidence_kind != model.EvidenceKind.LITERAL),
      key=lambda origin: origin.level.rank,
      default=None,
  )
  level = model.Level.A if found is None else found.level
  chosen = entry.origin if entry.origin.level.rank > level.rank else found
  if chosen is None:
    return model.EvidenceKind.LITERAL, model.Level.A
  return chosen.evidence_kind, chosen.level


def _access_evidence(
    entry: invocation_paths.PathEntry,
    use: _TemplateUse,
    dataset: model.Node,
    bound: Sequence[binding.BoundHole],
    location: Mapping[str, object],
) -> model.Evidence:
  """Returns `READS`/`WRITES` from the unit to a Dataset on a path.

  Args:
    entry: The path.
    use: The template use; gives the edge kind, location and payload.
    dataset: The Dataset node of the filled template.
    bound: The filled holes; with the path, they give the evidence kind and
      level (see `_path_kind_level`).
    location: The payload keys of a `CREATE TABLE ... LOCATION`: `location` (the
      filled text, or None) and, if unfilled, `location_unresolved`.
  """
  kind, level = _path_kind_level(entry, (hole.origin for hole in bound))
  return model.Evidence(
      edge_kind=_ACCESS_EDGES[use.edge_kind],
      src_id=entry.unit_id,
      dst_id=dataset.id,
      kind=kind,
      level=level,
      stage=_S2,
      extractor_version=EXTRACTOR_VERSION,
      path_id=entry.path_id,
      file=use.file,
      cell=use.cell,
      line=use.line,
      payload={
          "template_id": use.template_id,
          "pattern": use.attrs.get("pattern"),
          "resolved_name": dataset.name,
          "op": use.attrs.get("op"),
          "api": use.attrs.get("api"),
          "reached_by_orchestrator": entry.reached_by_orchestrator,
          **location,
      },
  )


def _hole_evidence(
    entry: invocation_paths.PathEntry,
    use: _TemplateUse,
    hole: binding.BoundHole | binding.UnresolvedHole,
) -> model.Evidence:
  """Returns `BINDS` from a hole's Param to a template on a path.

  Args:
    entry: The path.
    use: The template use.
    hole: A filled hole gives its value and origin, from its defining Param
      (else the unit's Param of the hole), at level A (B on an ADF run path, see
      `_path_kind_level`); an unfilled one level U with its reason.
  """
  source, _, key = hole.hole.partition(":")
  is_json = source == python_values.JSON_SOURCE
  base = python_values.decode_json_hole(key)[0] if is_json else hole.hole
  param_id = ids.param(entry.unit_id, base)
  if isinstance(hole, binding.UnresolvedHole):
    payload = {"hole": hole.hole, "reason": hole.reason}
    return _binds(entry, use, param_id, payload)
  payload = {"hole": hole.hole, "value": hole.value, "origin": hole.origin}
  return _binds(entry, use, hole.param_id or param_id, payload, hole.origin)


def _template_failure(
    entry: invocation_paths.PathEntry,
    use: _TemplateUse,
    reason: binding.UnresolvedReason,
) -> model.Evidence:
  """Returns level-U `BINDS` from the unit for a template no hole explains."""
  return _binds(entry, use, entry.unit_id, {"hole": None, "reason": reason})


def _binds(
    entry: invocation_paths.PathEntry,
    use: _TemplateUse,
    src_id: str,
    payload: Mapping[str, object],
    origin: binding.Origin | None = None,
) -> model.Evidence:
  """Returns S2 `BINDS` to `use`'s template; level U without an origin."""
  if origin is None:
    kind, level = model.EvidenceKind.LITERAL, model.Level.U
  else:  # A path origin at a worse level wins (see `_path_kind_level`).
    kind, level = _path_kind_level(entry, (origin,))
  return model.Evidence(
      edge_kind=model.EdgeKind.BINDS,
      src_id=src_id,
      dst_id=use.template_id,
      kind=kind,
      level=level,
      stage=_S2,
      extractor_version=EXTRACTOR_VERSION,
      path_id=entry.path_id,
      payload=payload,
  )
