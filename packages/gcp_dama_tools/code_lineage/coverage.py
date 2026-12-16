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

"""Resolution report of a lineage stage (design §5.3, §8).

`coverage_report` summarizes the store after a lineage stage:

* `templates`: the Templates that active S1 `READS_T`/`WRITES_T` use. One is
  resolved if the `template_id` payload of an active `READS`/`WRITES` row
  names it, on any path. This reads `evidence`, not `edge`: `derive_edges`
  keeps one payload per edge, so of several templates of a unit that resolve
  to one Dataset, only one would show there. A template without a resolved
  row is `without_dataset` if S2 never gives it one (a `call`, or a temp,
  global temp or DLT view, as in `static_binding.NO_DATASET_VIEW_TYPES`), else
  unresolved. `resolution_rate` is the percentage of resolved templates among
  the resolved and unresolved ones; `without_dataset` ones do not count.
* `store_edges`: the `edge` rows by kind and confidence (A–U).
* `table_edges`: the edges of `table_projection` by confidence (A–U).
* `table_graph`: the size of the stored table graph. An edge has an ambiguous
  target if other flows also write its target table.
* `location_aliases`: every alias group of `dataset_aliases`, used or not:
  `groups`, `merged_nodes` (distinct members beyond their group's canonical
  one) and `links_by_source`, plus the `dataset_aliases.COUNT_KEYS` guard
  counts.
* `top_unresolved_holes`: the active level-U `BINDS` grouped by hole and
  reason, the most templates first.
* `unreferenced_code_units`: the exported CodeUnits that no path from a job,
  DLT pipeline or saved query reaches, through `%run` and `notebook.run`.
"""

import collections
import itertools

from . import dataset_aliases
from . import invocation_paths
from . import model
from . import skeleton_loader
from . import static_binding
from . import store
from . import table_projection

_ACTIVE = model.EvidenceStatus.ACTIVE.value
_NO_DATASET_VIEW_SQL = ", ".join(
    f"'{view_type}'"
    for view_type in sorted(static_binding.NO_DATASET_VIEW_TYPES)
)
_TEMPLATES_SQL = f"""
WITH used AS (
  SELECT DISTINCT t.id,
    coalesce(json_extract_string(t.attrs, '$.op'), '') = 'call'
    OR coalesce(json_extract_string(t.attrs, '$.view_type'), '')
      IN ({_NO_DATASET_VIEW_SQL}) AS no_dataset
  FROM node t JOIN evidence e ON e.dst_id = t.id
  WHERE t.kind = 'template' AND e.status = '{_ACTIVE}'
    AND e.edge_kind IN ('READS_T', 'WRITES_T')
), resolved AS (
  SELECT DISTINCT json_extract_string(payload, '$.template_id') AS id
  FROM evidence
  WHERE status = '{_ACTIVE}' AND edge_kind IN ('READS', 'WRITES')
)
SELECT count(*),
  count(*) FILTER (WHERE r.id IS NOT NULL),
  count(*) FILTER (WHERE r.id IS NULL AND NOT u.no_dataset),
  count(*) FILTER (WHERE r.id IS NULL AND u.no_dataset)
FROM used u LEFT JOIN resolved r ON r.id = u.id
"""
_STORE_EDGES_SQL = (
    "SELECT kind, level, count(*) FROM edge GROUP BY kind, level"
    " ORDER BY kind, level"
)
_HOLES_SQL = f"""
SELECT json_extract_string(payload, '$.hole') AS hole,
  json_extract_string(payload, '$.reason') AS reason,
  count(DISTINCT dst_id) AS templates, min(dst_id)
FROM evidence
WHERE status = '{_ACTIVE}' AND edge_kind = 'BINDS' AND level = 'U'
GROUP BY hole, reason
ORDER BY templates DESC, hole, reason
LIMIT ?
"""
_REFERENCED_ENTRIES_SQL = (
    f"SELECT id FROM node en WHERE {table_projection.REFERENCED_ENTRY_SQL}"
)
_EXPORTED_UNITS_SQL = (
    "SELECT id FROM node WHERE kind = 'code_unit'"
    f" AND {skeleton_loader.ACTIVE_EXPORTED_CODE_UNIT_SQL} ORDER BY id"
)


def coverage_report(
    graph: store.GraphStore,
    stage: model.StageName,
    projection: table_projection.Projection,
    *,
    top_holes: int = 20,
) -> dict[str, object]:
  """Returns the resolution report of the store after `stage`.

  Args:
    graph: The graph store, with its edges derived.
    stage: The lineage stage just run.
    projection: The table-level projection of the store.
    top_holes: The most unresolved holes listed.

  Returns:
    A JSON-serializable report with the keys `stage`, `templates` (`total`,
    `resolved`, `unresolved`, `without_dataset`, `resolution_rate`),
    `store_edges` (`{kind: {confidence: n}}`), `table_edges`
    (`{confidence: n}`), `table_graph` (`nodes`, `nodes_without_edges`,
    `edges`, `edge_flows`, `ambiguous_target_edges`), `location_aliases`
    (`groups`, `merged_nodes`, `links_by_source`, the guard counts),
    `top_unresolved_holes`
    (each `{hole, reason, templates, example_template_id}`) and
    `unreferenced_code_units`; see the module docstring.
  """
  return {
      "stage": stage.value,
      "templates": _template_counts(graph),
      "store_edges": _store_edges(graph),
      "table_edges": _table_edges(projection),
      "table_graph": _table_graph(projection),
      "location_aliases": _location_aliases(projection.alias_map),
      "top_unresolved_holes": _top_holes(graph, top_holes),
      "unreferenced_code_units": _unreferenced_code_units(graph),
  }


def _template_counts(graph: store.GraphStore) -> dict[str, int | float | None]:
  """Returns the number of templates in total and per outcome, and the rate.

  Args:
    graph: The graph store.

  Returns:
    The counts, and `resolution_rate`: the percentage of resolved templates
    among the resolved and unresolved ones, to 1 decimal, or None if there
    are none.
  """
  ((total, resolved, unresolved, without_dataset),) = graph.connection.execute(
      _TEMPLATES_SQL
  ).fetchall()
  judged = resolved + unresolved
  return {
      "total": total,
      "resolved": resolved,
      "unresolved": unresolved,
      "without_dataset": without_dataset,
      "resolution_rate": round(100 * resolved / judged, 1) if judged else None,
  }


def _store_edges(graph: store.GraphStore) -> dict[str, dict[str, int]]:
  """Returns the number of `edge` rows by kind and confidence (A–U)."""
  counts: dict[str, dict[str, int]] = {}
  rows = graph.connection.execute(_STORE_EDGES_SQL).fetchall()
  for kind, level, count in rows:
    counts.setdefault(kind, {})[level] = count
  return counts


def _table_edges(
    projection: table_projection.Projection,
) -> dict[str, int]:
  """Returns the number of table edges by confidence (A–U), best first."""
  counts = collections.Counter(edge.level for edge in projection.edges)
  return {level.value: counts[level] for level in model.Level if counts[level]}


def _table_graph(projection: table_projection.Projection) -> dict[str, int]:
  """Counts the nodes, edges and ambiguous-target edges of `projection`."""
  edges = projection.edges
  linked = {edge.src_id for edge in edges} | {edge.dst_id for edge in edges}
  return {
      "nodes": len(projection.datasets),
      "nodes_without_edges": len(projection.datasets.keys() - linked),
      "edges": len(edges),
      "edge_flows": sum(len(edge.flows) for edge in edges),
      "ambiguous_target_edges": sum(
          len(projection.datasets[edge.dst_id].writers) > len(edge.writers)
          for edge in edges
      ),
  }


def _location_aliases(aliases: dataset_aliases.AliasMap) -> dict[str, object]:
  """Counts the alias groups, merged nodes, links by source and guard drops."""
  groups = aliases.groups.values()
  links = itertools.chain.from_iterable(group.links for group in groups)
  sources = collections.Counter(link.source for link in links)
  # A DBFS path can be a member of one group per workspace.
  merged: set[str] = set().union(
      *(set(group.member_ids) - {group.canonical_id} for group in groups)
  )
  return {
      "groups": len(groups),
      "merged_nodes": len(merged),
      "links_by_source": dict(sources),
      **aliases.counts,
  }


def _top_holes(graph: store.GraphStore, limit: int) -> list[dict[str, object]]:
  """Returns the active level-U `BINDS` holes, ranked by distinct templates.

  A template counts for a hole even if another path resolves it.

  Args:
    graph: The graph store.
    limit: The most holes returned.
  """
  rows = graph.connection.execute(_HOLES_SQL, [limit]).fetchall()
  return [
      {
          "hole": hole,
          "reason": reason,
          "templates": templates,
          "example_template_id": example,
      }
      for hole, reason, templates, example in rows
  ]


def _unreferenced_code_units(graph: store.GraphStore) -> list[str]:
  """Returns the exported CodeUnits that no referenced path reaches."""
  referenced_entries = {
      entry_id
      for (entry_id,) in graph.connection.execute(
          _REFERENCED_ENTRIES_SQL
      ).fetchall()
  }
  edges = invocation_paths.call_edges(graph)
  reached: set[str] = set()
  for entry in invocation_paths.entry_paths(graph):
    if entry.entry_id in referenced_entries:
      visits, _ = invocation_paths.walk(entry, edges)
      reached.update(visit.path.unit_id for visit in visits)
  rows = graph.connection.execute(_EXPORTED_UNITS_SQL).fetchall()
  return [unit_id for (unit_id,) in rows if unit_id not in reached]
