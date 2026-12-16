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

"""Stage S1, static parse: `%run` cells and Python table I/O become evidence.

Each resolvable `%run` cell of a new or changed CodeUnit gives `INCLUDES`
evidence from the caller to the target CodeUnit (design §5.2); each
`dbutils.notebook.run` with a literal path likewise gives `CALLS` evidence.
Missing targets fall back to a stem candidate like S0's `RUNS` targets, or keep
their exact ID; callers are resolved again when a unit with their target's stem
changes. A `dbutils.notebook.run` path that is not a literal (or cannot be
resolved) becomes an `op: call` Template node with `CALLS` evidence, level A
if it has only known holes, else U.

The Python and SQL cells go through `python_extractor`: each table or path
read or write and each view becomes a Template node `<unit>#t:<hash>.<k>`
with `READS_T` (reads) or `WRITES_T` (writes, views) evidence from the unit,
at level A, or U for patterns with an `unknown:` or `arg:` hole. In SQL cells,
`.sql` files and DBSQL queries, each statement's tables and paths become
templates at the statement's line; `spark.sql` text gives them at the call's
line. A SQL statement that cannot be extracted becomes an `op: sql` template at
level U with its `error`. Holes in SQL (`${x}`, `:p`, `IDENTIFIER(:p)`, `$p`,
and `{{p}}` in DBSQL queries) become typed holes. A view's node lists its source
template IDs; a read of a temp view gets no node but `READS_T` evidence to each
source of the view. A Python helper `def` called in the unit gives its
templates at each call site, with the call's arguments folded in and a
`function` attr, instead of one template with `arg:` holes at the `def`. The
top-level helpers of each `%run` target (its Python cells, extracted on the
fly) are bound in the caller after its `%run` cell, so their calls and return
values fold there too; a caller is parsed again when its target changes.
Each value source (widget, Spark conf, environment variable, argument, task
value, SQL session variable, session catalog/database, exported variable,
`dbutils.fs.mount` mount point)
becomes a Param node `<unit>#param:<source>:<key>` with `DEFINES` evidence from
the unit; SQL `USE`, `SET k = v`, `DECLARE`, `SET VAR` and `CREATE WIDGET`
give them too, and a SQL read of a temp view created in Python (or the other
way round) points to the view's sources. A DBSQL query starts with its
`catalog` and `schema` attrs as the current catalog and database. A Python
cell that cannot be parsed is skipped and counted. Re-parsing a unit retires
its old evidence and removes its old Template and Param nodes (see
`pipeline.retire_s1_units`).

Scala cells (`%scala` cells, Scala notebooks and `.scala` files) go through
`scala_extractor` in the same walk, sharing the session, conf keys and temp
views with the Python and SQL cells: their table and path reads and writes,
temp views and `spark.sql` text become Template nodes and evidence the same
way, counted in the `scala_*` counts, and a Scala cell that does not tokenize
or is nested too deeply to walk is skipped and counted. Their value sources
(also JVM system properties and Typesafe config paths, as `sysprop` and
`config` Params) and exported `val`s become Param nodes, and their
`dbutils.notebook.run` calls `CALLS` evidence, like those of Python cells. A
file whose first line is a `Databricks notebook source` header is parsed as a
notebook.

A unit whose split fails is not completed, so the next S1 run parses it again.
"""

import collections
from collections.abc import Iterator, Mapping, Sequence
import dataclasses
import json
import types

from . import ids
from . import model
from . import notebook_splitter
from . import pipeline
from . import python_extractor
from . import python_values
from . import scala_extractor
from . import skeleton_loader
from . import sql_extractor
from . import sql_holes
from . import store

EXTRACTOR_VERSION = "17"
_S1 = model.StageName.S1_STATIC_PARSE
_SCALA = notebook_splitter.Language.SCALA
# CodeUnits per `write_batch`; the `SkeletonOptions.batch_size` default.
_BATCH_SIZE = 200
_COUNT_NAMES = (
    "units_parsed",
    "units_failed",
    "run_includes",
    "run_targets_stem_resolved",
    "run_targets_unresolved",
    "python_templates",
    "python_templates_unresolved",
    "python_views",
    "python_params",
    "python_cells_failed",
    "sql_templates",
    "sql_templates_unresolved",
    "sql_statements",
    "sql_statements_failed",
    "sql_statements_ignored",
    "scala_templates",
    "scala_templates_unresolved",
    "scala_views",
    "scala_cells_failed",
    "notebook_calls",
    "notebook_calls_stem_resolved",
    "notebook_calls_unresolved",
)
# Template attrs that only some nodes have; written as None when missing.
_OPTIONAL_TEMPLATE_ATTRS = types.MappingProxyType(
    dict.fromkeys(
        sorted({
            *python_extractor.OPTIONAL_TEMPLATE_ATTRS,
            "base_path",
            "current_catalog",
            "current_database",
            "sources",
            "streaming",
        })
    )
)
# Edges whose evidence `_stale_callers` resolves again.
_CALLER_EDGES = (model.EdgeKind.INCLUDES.value, model.EdgeKind.CALLS.value)
# The top-level helpers of a unit, by name.
_Functions = Mapping[str, python_extractor.HelperFunction]


class StaticParseStage:
  """Stage S1: writes the evidence and Templates of new or changed CodeUnits."""

  @property
  def name(self) -> model.StageName:
    """The stage this class implements."""
    return _S1

  @property
  def extractor_version(self) -> str:
    """The version recorded with each run."""
    return EXTRACTOR_VERSION

  def run(self, context: pipeline.StageContext) -> dict[str, int]:
    """Parses the planned CodeUnits in batches of `_BATCH_SIZE`.

    Args:
      context: The run's store, config, options and incremental plan.

    Returns:
      Counts of this attempt: `units_parsed`, `units_failed`, `run_includes`,
      `run_targets_stem_resolved`, `run_targets_unresolved`,
      `python_templates` (Template nodes), `python_templates_unresolved`
      (of those, level U: e.g. SQL text or an `unknown:` hole),
      `python_views` (view templates),
      `python_params` (Param nodes), `python_cells_failed` (Python cells
      that cannot be parsed), `sql_templates` (Template nodes from SQL
      cells), `sql_templates_unresolved` (of those, level U: e.g. a failed
      statement or an `unknown:` hole), `sql_statements`,
      `sql_statements_failed`,
      `sql_statements_ignored` (admin and maintenance statements),
      `scala_templates` (Template nodes from Scala cells),
      `scala_templates_unresolved` (of those, with an `unknown:` or `arg:`
      hole), `scala_views`, `scala_cells_failed` (Scala cells that do not
      tokenize or are nested too deeply to walk), `notebook_calls`
      (`dbutils.notebook.run` calls),
      `notebook_calls_stem_resolved` (calls resolved by stem) and
      `notebook_calls_unresolved` (calls that became call templates).

    Raises:
      ValueError: If the config sets any S1 option; S1 takes none.
    """
    if context.options:
      unknown = ", ".join(sorted(context.options))
      raise ValueError(f"Unknown S1 option(s): {unknown}")
    plan = context.incremental
    deleted = plan.deleted if plan is not None else ()
    resolver = _StemResolver(context.store, deleted)
    to_parse = plan.to_parse if plan is not None else ()
    callers: list[str] = []
    if plan is not None:
      callers = _stale_callers(context.store, plan, resolver)
    if callers:
      context.logger.info("Resolving %d unchanged callers again", len(callers))
      pipeline.retire_s1_units(context.store, callers)
      to_parse = tuple(sorted({*to_parse, *callers}))
    counts = collections.Counter(dict.fromkeys(_COUNT_NAMES, 0))
    # The helpers of each `%run` target; a deleted target has none.
    functions_cache: dict[str, _Functions] = dict.fromkeys(deleted, {})
    for start in range(0, len(to_parse), _BATCH_SIZE):
      batch = to_parse[start : start + _BATCH_SIZE]
      counts.update(_parse_batch(context, batch, resolver, functions_cache))
    if deleted and to_parse:  # The runner retired these before this run.
      context.store.mark_evidence_stale(deleted)
    return dict(counts)


class _StemResolver:
  """Resolves `%run` target paths to CodeUnit IDs, like S0's `RUNS` fallback."""

  def __init__(self, graph: store.GraphStore, deleted: Sequence[str]) -> None:
    """Initializes the resolver; `deleted` units are never resolved to."""
    self._graph = graph
    self._deleted = frozenset(deleted)
    self._by_stem: dict[str, dict[str, list[skeleton_loader.StemCandidate]]] = (
        {}
    )

  def resolve(
      self, workspace_id: str, target_path: str
  ) -> tuple[str, str | None]:
    """Returns `(dst_id, target_path if stem-resolved else None)`."""
    exact_id = ids.code_unit(workspace_id, target_path)
    if workspace_id not in self._by_stem:
      units = skeleton_loader.exported_units_by_stem(self._graph, workspace_id)
      self._by_stem[workspace_id] = {
          stem: [
              unit for unit in candidates if unit.node_id not in self._deleted
          ]
          for stem, candidates in units.items()
      }
    by_stem = self._by_stem[workspace_id]
    stem = skeleton_loader.strip_code_extension(target_path)
    if any(unit.node_id == exact_id for unit in by_stem.get(stem, ())):
      return exact_id, None
    resolved_id = skeleton_loader.resolve_by_stem(by_stem, target_path)
    if resolved_id is None:
      return exact_id, None
    return resolved_id, target_path


def _stale_callers(
    graph: store.GraphStore,
    plan: pipeline.IncrementalPlan,
    resolver: _StemResolver,
) -> list[str]:
  """Returns unchanged callers whose run targets moved, changed or are gone."""
  # Only rows of a caller's latest parse whose target stem matches a new,
  # changed or deleted unit can resolve differently. A target that resolves to
  # a deleted unit is skipped: the runner retires evidence pointing at it.
  # `CALLS` to a call template (`#` in its ID) never resolves to a unit.
  changed = {_stem_key(unit_id) for unit_id in plan.to_parse + plan.deleted}
  changed.discard(None)
  if not changed:
    return []
  unchanged, deleted = frozenset(plan.unchanged), frozenset(plan.deleted)
  to_parse = frozenset(plan.to_parse)
  rows = graph.connection.execute(
      "SELECT e.src_id, n.workspace_id, e.dst_id, e.edge_kind, e.status,"
      " json_extract_string(e.payload, '$.resolved_from_path')"
      " FROM evidence e JOIN node n ON n.id = e.src_id"
      " JOIN stage_unit u ON u.unit_id = e.src_id AND u.run_id = e.stage_run_id"
      " WHERE e.stage = ? AND e.edge_kind IN (?, ?) AND u.stage = ?",
      [_S1.value, *_CALLER_EDGES, _S1.value],
  ).fetchall()
  callers: set[str] = set()
  for src_id, workspace_id, dst_id, edge_kind, status, from_path in rows:
    if "#" in dst_id:
      continue
    if src_id not in unchanged or _stem_key(dst_id) not in changed:
      continue
    # A `%run` caller folds its target's helpers: parse it again when the
    # target is parsed again or deleted.
    if edge_kind == model.EdgeKind.INCLUDES and (
        dst_id in to_parse or dst_id in deleted
    ):
      callers.add(src_id)
      continue
    target_path = from_path or (ids.code_unit_path(dst_id) or "")
    new_dst_id, _ = resolver.resolve(workspace_id, target_path)
    is_active = status == model.EvidenceStatus.ACTIVE
    if new_dst_id not in deleted and (new_dst_id != dst_id or not is_active):
      callers.add(src_id)
  return sorted(callers)


def _stem_key(node_id: str) -> tuple[str, str] | None:
  """Returns `(ws:<ws>, stem)` of a `ws:<ws>/nb:<path>` ID; None for others."""
  workspace, separator, _ = node_id.partition("/nb:")
  if not separator:
    return None
  path = ids.code_unit_path(node_id) or ""
  return workspace, skeleton_loader.strip_code_extension(path)


def _parse_batch(
    context: pipeline.StageContext,
    unit_ids: Sequence[str],
    resolver: _StemResolver,
    functions_cache: dict[str, _Functions],
) -> collections.Counter[str]:
  """Parses one batch of CodeUnits and writes it; returns its counts."""
  counts: collections.Counter[str] = collections.Counter()
  units: list[model.CompletedUnit] = []
  nodes: list[model.Node] = []
  evidence: list[model.Evidence] = []
  output_dir = context.config.output_dir
  for node in _load_code_units(context.store, unit_ids):
    split = notebook_splitter.split_code_unit(node, output_dir=output_dir)
    if split.error is not None:
      context.logger.warning("Cannot split %s: %s", node.id, split.error)
      counts["units_failed"] += 1
      continue
    unit_evidence, unresolved = _includes_evidence(node, split, resolver)
    for run in unresolved:
      context.logger.debug(
          "Unresolved %%run %r in %s: %s",
          run.raw_target,
          node.id,
          run.error or "the CodeUnit has no workspace_id",
      )
    run_functions = {
        row.cell: _target_functions(context, row.dst_id, functions_cache)
        for row in unit_evidence
        if row.cell is not None  # Always set by `_includes_evidence`.
    }
    template_nodes, template_evidence, python_counts = _python_rows(
        context, node, split, resolver, run_functions
    )
    units.append(model.CompletedUnit(node.id, node.content_hash))
    nodes += template_nodes
    evidence += unit_evidence + template_evidence
    counts.update(
        units_parsed=1,
        run_includes=len(unit_evidence),
        run_targets_stem_resolved=sum(
            "resolved_from_path" in row.payload for row in unit_evidence
        ),
        run_targets_unresolved=len(unresolved),
    )
    counts.update(python_counts)
  if units:
    context.write_batch(units, nodes=nodes, evidence=evidence)
  return counts


def _load_code_units(
    graph: store.GraphStore, unit_ids: Sequence[str]
) -> Iterator[model.Node]:
  """Yields the stored nodes of `unit_ids`, ordered by ID."""
  rows = graph.connection.execute(
      "SELECT id, kind, workspace_id, name, attrs, content_hash, created_stage"
      " FROM node WHERE list_contains(?, id) ORDER BY id",
      [list(unit_ids)],
  ).fetchall()
  for row in rows:
    node_id, kind, workspace_id, name, attrs_json, content_hash, stage = row
    attrs = json.loads(attrs_json)
    yield model.Node(
        id=node_id,
        kind=kind,
        created_stage=stage,
        workspace_id=workspace_id,
        name=name,
        attrs=attrs if isinstance(attrs, dict) else {},
        content_hash=content_hash,
    )


def _includes_evidence(
    node: model.Node,
    split: notebook_splitter.SplitNotebook,
    resolver: _StemResolver,
) -> tuple[list[model.Evidence], list[notebook_splitter.RunCommand]]:
  """Returns a unit's `INCLUDES` evidence and its unresolvable `%run`s."""
  evidence: list[model.Evidence] = []
  unresolved: list[notebook_splitter.RunCommand] = []
  for cell in split.cells:
    run = cell.run
    if run is None:
      continue
    if run.target_path is None or node.workspace_id is None:
      unresolved.append(run)
      continue
    dst_id, resolved_from_path = resolver.resolve(
        node.workspace_id, run.target_path
    )
    payload: dict[str, object] = {
        "raw_target": run.raw_target,
        "arguments": dict(run.arguments),
    }
    if resolved_from_path is not None:
      payload["resolved_from_path"] = resolved_from_path
    evidence.append(
        model.Evidence(
            edge_kind=model.EdgeKind.INCLUDES,
            src_id=node.id,
            dst_id=dst_id,
            kind=model.EvidenceKind.LITERAL,
            level=model.Level.A,
            stage=_S1,
            extractor_version=EXTRACTOR_VERSION,
            file=cell.file,
            cell=cell.index,
            line=cell.start_line,
            payload=payload,
        )
    )
  return evidence, unresolved


def _target_functions(
    context: pipeline.StageContext, dst_id: str, cache: dict[str, _Functions]
) -> _Functions:
  """Returns the top-level helpers of the Python cells of a `%run` target.

  A missing target (debug log) or one that does not split (warning) gives none;
  its caller is still parsed.

  Args:
    context: The run's context, for its store, config and logger.
    dst_id: The target's CodeUnit ID.
    cache: The helpers of the targets extracted so far in the run; updated.
  """
  if dst_id in cache:
    return cache[dst_id]
  cache[dst_id] = {}
  target = next(_load_code_units(context.store, [dst_id]), None)
  if target is None:
    context.logger.debug("%%run target %s is not a stored CodeUnit", dst_id)
    return cache[dst_id]
  output_dir = context.config.output_dir
  split = notebook_splitter.split_code_unit(target, output_dir=output_dir)
  if split.error is not None:
    context.logger.warning(
        "Cannot split %%run target %s: %s", dst_id, split.error
    )
    return cache[dst_id]
  cells = [
      cell
      for cell in split.cells
      if cell.language == notebook_splitter.Language.PYTHON
  ]
  cache[dst_id] = python_extractor.extract_python(cells).functions
  return cache[dst_id]


def _python_rows(
    context: pipeline.StageContext,
    node: model.Node,
    split: notebook_splitter.SplitNotebook,
    resolver: _StemResolver,
    run_functions: Mapping[int, _Functions],
) -> tuple[list[model.Node], list[model.Evidence], collections.Counter[str]]:
  """Extracts a unit's templates, calls and params; logs skipped ones.

  Args:
    context: The run's context, for its logger.
    node: The CodeUnit.
    split: The unit's cells.
    resolver: Resolves the literal paths of `dbutils.notebook.run` calls.
    run_functions: The helpers of each `%run` target, by the index of its `%run`
      cell.

  Returns:
    The Template and Param nodes, their evidence, and the counts of
    `_template_counts`, `python_params`, `python_cells_failed`,
    `scala_cells_failed` and those of `_call_rows`.
  """
  is_query = node.attrs.get("source") == "query"
  sql_source = (
      sql_holes.SqlSource.QUERY if is_query else sql_holes.SqlSource.NOTEBOOK
  )
  extraction = python_extractor.extract_python(
      split.cells,
      sql_source=sql_source,
      session=_query_session(node) if is_query else None,
      extractors={_SCALA: scala_extractor.ScalaExtractor()},
      run_functions=run_functions,
  )
  for warning in extraction.warnings:
    context.logger.warning("Extracting %s: %s", node.id, warning)
  # Shared, so a call template never takes the ID of an I/O template.
  ordinals: collections.Counter[str] = collections.Counter()
  nodes, evidence = _template_rows(node, extraction.templates, ordinals)
  call_nodes, call_evidence, call_counts = _call_rows(
      node, extraction.calls, resolver, ordinals
  )
  param_nodes, param_evidence = _param_rows(node, extraction.params)
  counts = _template_counts(extraction, split.cells)
  counts.update(
      # One DEFINES row per Param; `param_nodes` also holds dict-default resets.
      python_params=len(param_evidence),
      python_cells_failed=extraction.cells_failed,
      scala_cells_failed=extraction.cells_failed_by_language.get(_SCALA, 0),
  )
  counts.update(call_counts)
  return (
      nodes + call_nodes + param_nodes,
      evidence + call_evidence + param_evidence,
      counts,
  )


def _query_session(node: model.Node) -> dict[str, str]:
  """Returns a DBSQL query's `catalog` and `schema` attrs as its session.

  Args:
    node: A `source: query` CodeUnit, with the attrs that
      `pipelines_queries.query_unit` writes; a missing or blank one is left out.

  Returns:
    The `current_catalog` and `current_database` patterns.
  """
  session: dict[str, str] = {}
  for key, attr in (
      (sql_extractor.CURRENT_CATALOG, "catalog"),
      (sql_extractor.CURRENT_DATABASE, "schema"),
  ):
    value = node.attrs.get(attr)
    if isinstance(value, str) and value.strip():
      session[key] = python_values.StrValue((value,)).pattern
  return session


def _template_counts(
    extraction: python_extractor.PythonExtraction,
    cells: Sequence[notebook_splitter.Cell],
) -> collections.Counter[str]:
  """Returns the Template node counts of Python, SQL and Scala cells.

  A record counts for the language of its cell.

  Args:
    extraction: What `extract_python` found in a unit.
    cells: The unit's cells.

  Returns:
    `python_templates`, `python_templates_unresolved` (level U: SQL text, an
    `unknown:` or `arg:` hole, or a source-less temp view) and
    `python_views`; `sql_templates` and `sql_templates_unresolved` (level U,
    the same way: e.g. a failed statement) for SQL cells; `scala_templates`,
    `scala_templates_unresolved` (level U, the same way) and `scala_views` for
    Scala cells; and the unit's `sql_statements`, `sql_statements_failed` and
    `sql_statements_ignored`.
  """
  language_by_cell = {cell.index: cell.language for cell in cells}
  python: list[python_extractor.TemplateRecord] = []
  sql: list[python_extractor.TemplateRecord] = []
  scala: list[python_extractor.TemplateRecord] = []
  for record in extraction.templates:
    if record.is_view_alias:
      continue
    language = language_by_cell.get(record.cell)
    if language == notebook_splitter.Language.SQL:
      sql.append(record)
    elif language == _SCALA:
      scala.append(record)
    else:
      python.append(record)
  return collections.Counter(
      python_templates=len(python),
      python_templates_unresolved=sum(not _is_level_a(r) for r in python),
      python_views=sum(
          r.op == python_extractor.TemplateOp.VIEW for r in python
      ),
      sql_templates=len(sql),
      sql_templates_unresolved=sum(not _is_level_a(r) for r in sql),
      sql_statements=extraction.sql_statements,
      sql_statements_failed=extraction.sql_statements_failed,
      sql_statements_ignored=extraction.sql_statements_ignored,
      scala_templates=len(scala),
      scala_templates_unresolved=sum(not _is_level_a(r) for r in scala),
      scala_views=sum(r.op == python_extractor.TemplateOp.VIEW for r in scala),
  )


def _call_rows(
    node: model.Node,
    calls: Sequence[python_extractor.CallRecord],
    resolver: _StemResolver,
    ordinals: collections.Counter[str],
) -> tuple[list[model.Node], list[model.Evidence], collections.Counter[str]]:
  """Returns the rows of a unit's `dbutils.notebook.run` calls.

  A literal path that resolves like a `%run` target gives `CALLS` evidence at
  level A to the target CodeUnit (or a stem candidate). Any other path gives a
  call Template node with `CALLS` evidence to it: level A if every hole has a
  known source, else U.

  Args:
    node: The CodeUnit the calls come from.
    calls: The unit's calls, in walk order.
    resolver: Resolves a target path to a CodeUnit ID.
    ordinals: The next ordinal of each normalized template pattern; updated.

  Returns:
    The call Template nodes, the `CALLS` evidence and the counts
    `notebook_calls`, `notebook_calls_stem_resolved` and
    `notebook_calls_unresolved` (call Template nodes).
  """
  nodes: list[model.Node] = []
  evidence: list[model.Evidence] = []
  counts = collections.Counter(
      notebook_calls=len(calls),
      notebook_calls_stem_resolved=0,
      notebook_calls_unresolved=0,
  )
  for call in calls:
    payload = _call_payload(call)
    target_path = _call_target(call)
    if target_path is not None and node.workspace_id is not None:
      dst_id, resolved_from_path = resolver.resolve(
          node.workspace_id, target_path
      )
      if resolved_from_path is not None:
        payload["resolved_from_path"] = resolved_from_path
        counts["notebook_calls_stem_resolved"] += 1
      is_level_a = True
    else:
      dst_id = _next_template_id(node.id, call.path.pattern, ordinals)
      nodes.append(_call_template_node(node, dst_id, call))
      counts["notebook_calls_unresolved"] += 1
      is_level_a = call.path.resolved
    evidence.append(
        _record_evidence(
            node,
            call,
            model.EdgeKind.CALLS,
            dst_id,
            is_level_a=is_level_a,
            payload=payload,
        )
    )
  return nodes, evidence, counts


def _call_target(call: python_extractor.CallRecord) -> str | None:
  """Returns the resolved target of a call with a literal path, else None."""
  literal = call.path.literal_text
  if literal is None:
    return None
  target_path, _ = notebook_splitter.resolve_target(literal, call.file)
  return target_path


def _call_payload(call: python_extractor.CallRecord) -> dict[str, object]:
  """Returns the `CALLS` payload of a call: its API, target and arguments."""
  return {
      "api": call.api,
      "raw_target": call.path.pattern,
      "arguments": (
          None if call.arguments is None else _value_json(call.arguments)
      ),
      "timeout": None if call.timeout is None else call.timeout.pattern,
  }


def _call_template_node(
    node: model.Node, template_id: str, call: python_extractor.CallRecord
) -> model.Node:
  """Returns the call Template node of a call whose target is not resolved.

  Args:
    node: The CodeUnit.
    template_id: The Template node ID.
    call: The call; its notebook's path is the `base_path` of a relative target.
  """
  return model.Node(
      id=template_id,
      kind=model.NodeKind.TEMPLATE,
      created_stage=_S1,
      workspace_id=node.workspace_id,
      attrs={
          **_OPTIONAL_TEMPLATE_ATTRS,
          "op": python_extractor.TemplateOp.CALL,
          "kind": python_extractor.TemplateKind.PATH,
          "pattern": call.path.pattern,
          "holes": list(call.path.holes),
          "resolved": call.path.resolved,
          "api": call.api,
          "base_path": call.file,
      },
  )


def _next_template_id(
    unit_id: str, pattern: str, ordinals: collections.Counter[str]
) -> str:
  """Returns the next template ID of `pattern` in a unit; counts it."""
  normalized = ids.normalize_template_pattern(pattern)
  template_id = ids.template(unit_id, normalized, ordinals[normalized])
  ordinals[normalized] += 1
  return template_id


def _param_rows(
    node: model.Node, records: Sequence[python_extractor.ParamRecord]
) -> tuple[list[model.Node], list[model.Evidence]]:
  """Returns a Param node and its `DEFINES` evidence per `(source, key)`.

  Node attrs are merge-patched (RFC 7396), so a dict `default` written again
  would keep the keys that are gone; a reset entry before the node clears it.

  Args:
    node: The CodeUnit the records come from.
    records: The unit's param records, in source order.
  """
  groups: collections.defaultdict[
      tuple[str, str], list[python_extractor.ParamRecord]
  ] = collections.defaultdict(list)
  for record in records:
    groups[(record.source, record.key)].append(record)
  nodes: list[model.Node] = []
  evidence: list[model.Evidence] = []
  for (source, key), group in groups.items():
    param_id = ids.param(node.id, f"{source}:{key}")
    roles = sorted({record.role for record in group})
    param_node = _param_node(node, param_id, group, roles)
    if isinstance(param_node.attrs.get("default"), Mapping):
      nodes.append(dataclasses.replace(param_node, attrs={"default": None}))
    nodes.append(param_node)
    evidence.append(_param_evidence(node, param_id, group, roles))
  return nodes, evidence


def _param_node(
    node: model.Node,
    param_id: str,
    group: Sequence[python_extractor.ParamRecord],
    roles: Sequence[str],
) -> model.Node:
  """Returns the Param node of the records of one `(source, key)`.

  Attrs: `source`, `key`, `default` (the first definition's value, or the first
  getter fallback default if no definition has one), `values` (the distinct
  values set), `roles` and `locations` (`{cell, line}`).

  Args:
    node: The CodeUnit the records come from.
    param_id: The Param node ID.
    group: The records, in source order.
    roles: The records' distinct roles, sorted.
  """
  default = _param_default(group)
  set_values = [
      _value_json(record.value)
      for record in group
      if record.role == python_extractor.ParamRole.SET
      and record.value is not None
  ]
  locations = dict.fromkeys((record.cell, record.line) for record in group)
  return model.Node(
      id=param_id,
      kind=model.NodeKind.PARAM,
      created_stage=_S1,
      workspace_id=node.workspace_id,
      attrs={
          "source": group[0].source,
          "key": group[0].key,
          "default": default,
          "values": _distinct(set_values),
          "roles": list(roles),
          "locations": [
              {"cell": cell, "line": line} for cell, line in locations
          ],
      },
  )


def _param_default(group: Sequence[python_extractor.ParamRecord]) -> object:
  """Returns the first `DEFINE` (else `USE`) default value in `group`."""
  for role in (
      python_extractor.ParamRole.DEFINE,
      python_extractor.ParamRole.USE,
  ):
    for record in group:
      if record.role == role and record.value is not None:
        return _value_json(record.value)
  return None


def _param_evidence(
    node: model.Node,
    param_id: str,
    group: Sequence[python_extractor.ParamRecord],
    roles: Sequence[str],
) -> model.Evidence:
  """Returns `node`'s `DEFINES` evidence for a Param, at its first record."""
  first = group[0]
  return model.Evidence(
      edge_kind=model.EdgeKind.DEFINES,
      src_id=node.id,
      dst_id=param_id,
      kind=model.EvidenceKind.LITERAL,
      level=model.Level.A,
      stage=_S1,
      extractor_version=EXTRACTOR_VERSION,
      file=first.file,
      cell=first.cell,
      line=first.line,
      payload={"source": first.source, "key": first.key, "roles": list(roles)},
  )


def _value_json(value: python_values.Value) -> object:
  """Returns a folded value as JSON: a pattern, or a dict or list of them."""
  match value:
    case python_values.StrValue():
      return value.pattern
    case python_values.DictValue(items=items):
      return {key: _value_json(item) for key, item in items}
    case python_values.SeqValue(items=items):
      return [_value_json(item) for item in items]
  return None


def _distinct(values: Sequence[object]) -> list[object]:
  """Returns `values` without repeats (by JSON text), in order."""
  by_text = {json.dumps(value, sort_keys=True): value for value in values}
  return list(by_text.values())


def _template_rows(
    node: model.Node,
    records: Sequence[python_extractor.TemplateRecord],
    ordinals: collections.Counter[str],
) -> tuple[list[model.Node], list[model.Evidence]]:
  """Returns the Template nodes and `READS_T`/`WRITES_T` evidence of records.

  Records with the same normalized pattern get ordinals 0, 1, ... in order. A
  read of a temp view gets no node: it gives `READS_T` evidence to each of the
  view's source templates instead.

  Args:
    node: The CodeUnit the records come from.
    records: The unit's records, in source order.
    ordinals: The next ordinal of each normalized template pattern; updated.
  """
  nodes: list[model.Node] = []
  evidence: list[model.Evidence] = []
  # Keyed by `id()`: equal records (e.g. from an unrolled loop) are distinct
  # nodes.
  ids_by_record: dict[int, str] = {}
  for record in records:
    if record.is_view_alias:
      continue
    template_id = _next_template_id(node.id, record.value.pattern, ordinals)
    ids_by_record[id(record)] = template_id
    source_ids = _source_ids(record, ids_by_record)
    nodes.append(_template_node(node, template_id, record, source_ids))
    evidence.append(_template_evidence(node, template_id, record))
  for record in records:
    if record.is_view_alias:
      evidence += _view_read_evidence(node, record, ids_by_record)
  return nodes, evidence


def _source_ids(
    record: python_extractor.TemplateRecord, ids_by_record: Mapping[int, str]
) -> list[str]:
  """Returns the template IDs of a record's sources that have a node."""
  source_ids = (ids_by_record.get(id(source)) for source in record.sources)
  return [source_id for source_id in source_ids if source_id is not None]


def _is_resolved(record: python_extractor.TemplateRecord) -> bool:
  """Returns whether `record` is resolved without a source-less temp view."""
  return record.value.resolved and "via_temp_view" not in record.attrs


def _template_node(
    node: model.Node,
    template_id: str,
    record: python_extractor.TemplateRecord,
    source_ids: Sequence[str],
) -> model.Node:
  """Returns the Template node of `record`, found in CodeUnit `node`.

  Optional attrs the record lacks are written as None: node attrs are
  merge-patched, so this drops a value an earlier parse wrote.

  Args:
    node: The CodeUnit.
    template_id: The Template node ID.
    record: The record.
    source_ids: For a view, the template IDs of its sources.
  """
  value = record.value
  attrs: dict[str, object] = {
      **_OPTIONAL_TEMPLATE_ATTRS,
      "op": record.op,
      "kind": record.kind,
      "pattern": value.pattern,
      "holes": list(value.holes),
      "resolved": _is_resolved(record),
      "api": record.api,
      **record.attrs,
  }
  if record.op == python_extractor.TemplateOp.VIEW:
    attrs["sources"] = list(source_ids)
  return model.Node(
      id=template_id,
      kind=model.NodeKind.TEMPLATE,
      created_stage=_S1,
      workspace_id=node.workspace_id,
      attrs=attrs,
  )


def _is_level_a(record: python_extractor.TemplateRecord) -> bool:
  """Returns whether a record's evidence is level A: not SQL, resolved."""
  return _is_resolved(record) and record.op != python_extractor.TemplateOp.SQL


def _template_evidence(
    node: model.Node,
    template_id: str,
    record: python_extractor.TemplateRecord,
) -> model.Evidence:
  """Returns `node`'s evidence for `record`: level U for SQL or unresolved."""
  is_level_a = _is_level_a(record)
  is_write = record.op in (
      python_extractor.TemplateOp.WRITE,
      python_extractor.TemplateOp.VIEW,
  )
  return _record_evidence(
      node,
      record,
      model.EdgeKind.WRITES_T if is_write else model.EdgeKind.READS_T,
      template_id,
      is_level_a=is_level_a,
      payload={"api": record.api, "op": record.op},
  )


def _view_read_evidence(
    node: model.Node,
    record: python_extractor.TemplateRecord,
    ids_by_record: Mapping[int, str],
) -> list[model.Evidence]:
  """Returns `READS_T` evidence from `node` to each source of a viewed read.

  The level is U if the read's name or the source is SQL text or has an
  `unknown:` hole, else A.

  Args:
    node: The CodeUnit.
    record: A read of a temp view.
    ids_by_record: The template ID of each record with a node, by `id()`.
  """
  evidence: list[model.Evidence] = []
  payload = {
      "api": record.api,
      "op": python_extractor.TemplateOp.READ,
      "via_temp_view": record.attrs.get("via_temp_view"),
  }
  for source in record.sources:
    template_id = ids_by_record.get(id(source))
    if template_id is None:
      continue
    is_level_a = (
        record.value.resolved
        and source.value.resolved
        and source.op != python_extractor.TemplateOp.SQL
    )
    evidence.append(
        _record_evidence(
            node,
            record,
            model.EdgeKind.READS_T,
            template_id,
            is_level_a=is_level_a,
            payload=payload,
        )
    )
  return evidence


def _record_evidence(
    node: model.Node,
    record: python_extractor.TemplateRecord | python_extractor.CallRecord,
    edge_kind: model.EdgeKind,
    dst_id: str,
    *,
    is_level_a: bool,
    payload: Mapping[str, object],
) -> model.Evidence:
  """Returns `node`'s literal S1 evidence to `dst_id`, at `record`'s location.

  Args:
    node: The CodeUnit.
    record: The record the evidence comes from.
    edge_kind: The edge kind.
    dst_id: The template ID, or the called CodeUnit's ID.
    is_level_a: Whether the level is A rather than U.
    payload: The evidence payload.
  """
  return model.Evidence(
      edge_kind=edge_kind,
      src_id=node.id,
      dst_id=dst_id,
      kind=model.EvidenceKind.LITERAL,
      level=model.Level.A if is_level_a else model.Level.U,
      stage=_S1,
      extractor_version=EXTRACTOR_VERSION,
      file=record.file,
      cell=record.cell,
      line=record.line,
      payload=dict(payload),
  )
