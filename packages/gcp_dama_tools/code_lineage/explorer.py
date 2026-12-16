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

"""The `explorer.html` page of `lineage pack`.

`payload` reads the export tables of `pack_tables.build` into an overview of the
migration groups with at least `min_group_tables` tables and one view per such
group; `columns` and `lanes` place the tables of a view in columns and workspace
lanes. A view also shows, marked `outside`, each referenced table that a group
table links to or from only through unreferenced code, and each table that a
source of the group is built from; these tables never move the column of a
group table relative to another. `write_html` embeds the payload in
`explorer_template.html`, a page that loads nothing from the network; it orders
the tables inside a cell and routes the links itself.
"""

import collections
from collections.abc import Collection, Mapping, Sequence
import html
import json
import pathlib
import re
from typing import TypedDict

import duckdb

from . import pack_tables

_TEMPLATE = pathlib.Path(__file__).with_name("explorer_template.html")
_MAX_ROUTES = 12
# The share of tables with a dependency level above which columns follow it.
_LEVEL_SHARE = 0.8
_LONG_LABEL = 40
_HMS_PREFIX_RE = re.compile(r"^hms:[^/]*/")
_REFERENCED_STARTED_BY = (
    "('job', 'adf_pipeline', 'dlt_pipeline', 'saved_query')"
)
# The tables of each shown group: its members and its sources.
_MEMBERS = """
    WITH members AS (
      SELECT migration_group, table_id FROM tables
      WHERE migration_group IS NOT NULL
      UNION SELECT migration_group, table_id FROM group_sources
    ), shown AS (
      SELECT m.* FROM members m JOIN migration_groups g USING (migration_group)
      WHERE g.tables >= $min_group_tables
    )
"""
# The links of each view, with whether any route is referenced (job, DLT
# pipeline or saved query): the links between two tables of the shown group
# (`outside_id` NULL); the links with no referenced route between a group table
# (not a source) and a table of `$referenced` outside the shown group; and the
# links into a source of the shown group from a table outside it, referenced or
# not (`outside_id` is the table outside the group).
_VIEW_LINKS = f"""{_MEMBERS},
    link_ref AS (
      SELECT source_table_id, target_table_id,
        bool_or(started_by IN {_REFERENCED_STARTED_BY}) AS referenced
      FROM link_routes
      GROUP BY source_table_id, target_table_id
    ),
    links AS (
      SELECT l.source_table_id, l.target_table_id,
        l.seen_at_runtime AND NOT l.found_in_code AS runtime_only,
        coalesce(r.referenced, false) AS referenced
      FROM table_links l
      LEFT JOIN link_ref r USING (source_table_id, target_table_id)
    ),
    group_tables AS (
      SELECT migration_group, table_id FROM tables
      WHERE migration_group IN (SELECT migration_group FROM shown)
    ),
    referenced_tables AS (
      SELECT unnest($referenced::VARCHAR[]) AS table_id
    ),
    group_ends AS (
      SELECT g.migration_group, l.source_table_id, l.target_table_id,
        l.runtime_only, l.referenced, l.target_table_id AS other_id
      FROM links l JOIN group_tables g ON g.table_id = l.source_table_id
      WHERE NOT l.referenced
      UNION ALL
      SELECT g.migration_group, l.source_table_id, l.target_table_id,
        l.runtime_only, l.referenced, l.source_table_id
      FROM links l JOIN group_tables g ON g.table_id = l.target_table_id
      WHERE NOT l.referenced
    ),
    source_ends AS (
      SELECT g.migration_group, l.source_table_id, l.target_table_id,
        l.runtime_only, l.referenced, l.source_table_id AS other_id
      FROM links l JOIN group_sources g ON g.table_id = l.target_table_id
      WHERE g.migration_group IN (SELECT migration_group FROM shown)
    ),
    view_links AS (
      SELECT a.migration_group, l.source_table_id, l.target_table_id,
        l.runtime_only, l.referenced, NULL::VARCHAR AS outside_id
      FROM links l
      JOIN shown a ON a.table_id = l.source_table_id
      JOIN shown b ON b.table_id = l.target_table_id
        AND b.migration_group = a.migration_group
      UNION ALL
      SELECT e.migration_group, e.source_table_id, e.target_table_id,
        e.runtime_only, e.referenced, e.other_id
      FROM (
        SELECT * FROM group_ends
        WHERE other_id IN (SELECT table_id FROM referenced_tables)
        UNION ALL
        SELECT * FROM source_ends
      ) e
      WHERE NOT EXISTS (
        SELECT 1 FROM shown s
        WHERE s.migration_group = e.migration_group
          AND s.table_id = e.other_id
      )
    )
"""
_NODES_SQL = f"""{_VIEW_LINKS}
    SELECT s.migration_group, t.table_id, t.table_name, t.role, t.kind,
      t.dependency_level, t.workspaces, t.aliases, false AS outside
    FROM shown s JOIN tables t USING (table_id)
    UNION ALL
    SELECT DISTINCT v.migration_group, t.table_id, t.table_name, t.role,
      t.kind, t.dependency_level, t.workspaces, t.aliases, true
    FROM view_links v JOIN tables t ON t.table_id = v.outside_id
    ORDER BY migration_group, outside, table_id
"""
_EDGES_SQL = f"""{_VIEW_LINKS}
    SELECT migration_group, source_table_id, target_table_id, runtime_only,
      referenced
    FROM view_links
    ORDER BY ALL
"""
# Up to `$max_routes` distinct routes per link in a shown view, keeping
# referenced routes first and preserving distinct `job_id`s with the same name.
_ROUTES_SQL = f"""{_VIEW_LINKS},
    shown_links AS (
      SELECT DISTINCT source_table_id, target_table_id FROM view_links
    ),
    distinct_routes AS (
      SELECT DISTINCT r.source_table_id, r.target_table_id, r.workspace,
        r.started_by, r.job_id, coalesce(r.job_name, r.job_id) AS job,
        r.task_name, r.notebook, r.seen_at_runtime
      FROM link_routes r
      JOIN shown_links s
        ON s.source_table_id = r.source_table_id
        AND s.target_table_id = r.target_table_id
    ),
    ranked AS (
      SELECT source_table_id, target_table_id, workspace, started_by, job,
        task_name, notebook, seen_at_runtime,
        count(*) OVER (
          PARTITION BY source_table_id, target_table_id
        ) AS via_total,
        row_number() OVER (
          PARTITION BY source_table_id, target_table_id
          ORDER BY coalesce(started_by NOT IN {_REFERENCED_STARTED_BY}, true),
            job IS NULL, workspace, notebook, job, job_id, task_name,
            started_by, seen_at_runtime
        ) AS rn
      FROM distinct_routes
    )
    SELECT source_table_id, target_table_id, workspace, started_by, job,
      task_name, notebook, seen_at_runtime, via_total
    FROM ranked
    WHERE rn <= $max_routes
    ORDER BY source_table_id, target_table_id, rn
"""
# The sources that at least two shown groups read, for the overview; like
# `_NODES_SQL`, only those in `tables`.
_SHARED_SQL = """
    SELECT table_id, migration_group FROM group_sources
    JOIN migration_groups USING (migration_group)
    WHERE tables >= $min_group_tables
      AND table_id IN (SELECT table_id FROM tables)
    QUALIFY count(*) OVER (PARTITION BY table_id) >= 2
    ORDER BY ALL
"""
_OVERVIEW = "1_overview"
_SHARED_LANE = "Used from several workspaces"
_UNKNOWN_LANE = "No workspace known"


class _Route(TypedDict):
  workspace: str | None
  entry: str | None
  job: str | None
  task: str | None
  notebook: str
  runtime: bool


class _Node(TypedDict):
  id: str
  label: str
  key: str
  role: str
  kind: str
  level: int | None
  column: int
  lane: str | None
  ws: list[str]
  aliases: list[str]
  outside: bool


class _Edge(TypedDict):
  src: str
  dst: str
  via: list[_Route]
  via_total: int
  runtime_only: bool
  referenced: bool


class _View(TypedDict):
  id: str
  name: str
  nodes: list[_Node]
  edges: list[_Edge]
  lanes: list[str]
  headings: list[str]


class Payload(TypedDict):
  """The data that `explorer_template.html` reads."""

  title: str
  views: list[_View]


def columns(
    levels: Mapping[str, int | None],
    edges: Collection[tuple[str, str]],
    *,
    outside: Collection[str],
) -> dict[str, int]:
  """Returns the column of each table of a view.

  When at least 80 % of the tables have a dependency level, the column is the
  level minus the lowest one, and tables without a level go to column 0.
  Otherwise it is the longest path from a table without upstream tables, over
  the links that do not close a cycle.

  An outside table goes one column right of the rightmost table it is built
  from, else left of the leftmost table it feeds: by their difference in level
  when the columns follow the levels, else (or when a level is missing or the
  difference is under 1) by one column. One with no link to an inner table goes
  to column 0. When that leaves a column below 0, every column moves right by
  the same amount.

  Args:
    levels: The dependency level of each table of the view, or None.
    edges: The `(source, target)` links between tables of the view.
    outside: The tables of `levels` outside the group; they take no part in
      placing the others.
  """
  outside_tables = set(outside)
  inner = {t: level for t, level in levels.items() if t not in outside_tables}
  known = [level for level in inner.values() if level is not None]
  by_level = bool(known) and len(known) >= _LEVEL_SHARE * len(inner)
  if by_level:
    low = min(known)
    column = {
        table: 0 if level is None else level - low
        for table, level in inner.items()
    }
  else:
    downstream: dict[str, list[str]] = {table: [] for table in inner}
    for src, dst in sorted(edges):
      if src in inner and dst in inner:
        downstream[src].append(dst)
    # Reverse depth-first postorder: a link that closes a cycle points back.
    seen: set[str] = set()
    order: list[str] = []
    for root in inner:
      if root in seen:
        continue
      seen.add(root)
      stack = [(root, iter(downstream[root]))]
      while stack:
        table, targets = stack[-1]
        if (target := next(targets, None)) is None:
          stack.pop()
          order.append(table)
        elif target not in seen:
          seen.add(target)
          stack.append((target, iter(downstream[target])))
    order.reverse()
    rank = {table: i for i, table in enumerate(order)}
    column = dict.fromkeys(inner, 0)
    for table in order:
      for target in downstream[table]:
        if rank[target] > rank[table]:
          column[target] = max(column[target], column[table] + 1)

  # Outside tables, from the columns of the inner tables they link to.
  after: dict[str, list[int]] = {table: [] for table in outside_tables}
  before: dict[str, list[int]] = {table: [] for table in outside_tables}
  for src, dst in edges:
    if dst in outside_tables and src in inner:
      after[dst].append(column[src] + 1)
    elif src in outside_tables and dst in inner:
      src_level, dst_level = levels[src], levels[dst]
      if not by_level or src_level is None or dst_level is None:
        before[src].append(column[dst] - 1)
      else:
        before[src].append(column[dst] - max(dst_level - src_level, 1))
  for table in outside_tables:
    column[table] = (
        max(after[table]) if after[table] else min(before[table], default=0)
    )
  shift = max(0, -min(column.values(), default=0))
  return {table: column[table] + shift for table in levels}


def lanes(workspaces: Mapping[str, Sequence[str]]) -> dict[str, str]:
  """Returns the workspace lane of each table of a view.

  A table used from one workspace is in that workspace's lane, others are in
  "Used from several workspaces" or "No workspace known". A view whose tables
  all fall in one lane gets no lanes: the result is empty.

  Args:
    workspaces: The workspaces of each table of the view.
  """
  lane: dict[str, str] = {}
  for table, ids in workspaces.items():
    if len(ids) == 1:
      lane[table] = ids[0]
    elif ids:
      lane[table] = _SHARED_LANE
    else:
      lane[table] = _UNKNOWN_LANE
  return lane if len(set(lane.values())) > 1 else {}


def _label(name: str, key: str = "") -> str:
  """Returns a box label; keeps `hms:` prefix when `key` disambiguates."""
  text = key if key.startswith("hms:") else _HMS_PREFIX_RE.sub("", name)
  parts = text.rstrip("/").split("/")
  if len(text) > _LONG_LABEL and len(parts) > 2:
    return "…/" + "/".join(parts[-2:])
  return text


def _disambiguate_labels(nodes: list[_Node]) -> None:
  """Replaces colliding shortened `…/...` labels in one view with their key."""
  counts = collections.Counter(node["label"] for node in nodes)
  for node in nodes:
    if counts[node["label"]] > 1 and node["label"].startswith("…/"):
      node["label"] = node["key"]


def payload(
    conn: duckdb.DuckDBPyConnection,
    lineage_tables: Mapping[str, pack_tables.LineageTable],
    *,
    title: str,
    min_group_tables: int,
) -> Payload:
  """Returns the data of `explorer.html`.

  Args:
    conn: A connection that holds the export tables of `pack_tables.build`.
    lineage_tables: The `tables` of the stage's `lineage_graph.json`; gives the
      key of each table and whether it is referenced (a table without
      `referenced` is not, so it is shown outside a group only when a source of
      the group is built from it).
    title: The page title.
    min_group_tables: The fewest tables a group needs to get a view.
  """
  key_by_id = {
      table["dataset_id"]: key for key, table in lineage_tables.items()
  }
  params = {"min_group_tables": min_group_tables}
  view_params = params | {
      "referenced": [
          table["dataset_id"]
          for table in lineage_tables.values()
          if table.get("referenced")
      ]
  }
  routes_by_link: collections.defaultdict[tuple[str, str], list[_Route]] = (
      collections.defaultdict(list)
  )
  via_total_by_link: dict[tuple[str, str], int] = {}
  for (
      src,
      dst,
      workspace,
      entry,
      job,
      task,
      notebook,
      runtime,
      via_total,
  ) in conn.execute(
      _ROUTES_SQL, view_params | {"max_routes": _MAX_ROUTES}
  ).fetchall():
    routes_by_link[src, dst].append({
        "workspace": workspace,
        "entry": entry,
        "job": job,
        "task": task,
        "notebook": notebook,
        "runtime": runtime,
    })
    via_total_by_link[src, dst] = via_total
  groups = conn.execute(
      "SELECT migration_group, group_name, tables, sources, workspaces FROM"
      " migration_groups WHERE tables >= $min_group_tables ORDER BY ALL",
      params,
  ).fetchall()
  nodes_by_group: dict[str, list[_Node]] = {group[0]: [] for group in groups}
  edges_by_group: dict[str, list[_Edge]] = {group[0]: [] for group in groups}
  node_by_id: dict[str, _Node] = {}
  for group, *row in conn.execute(_NODES_SQL, view_params).fetchall():
    table_id, name, role, kind, level, workspaces, aliases, outside = row
    key = key_by_id.get(table_id, table_id)
    node: _Node = {
        "id": table_id,
        "label": _label(name, key),
        "key": key,
        "role": role,
        "kind": "path" if kind == "storage path" else "table",
        "level": level,
        "column": 0,
        "lane": None,
        "ws": workspaces,
        "aliases": aliases,
        "outside": outside,
    }
    nodes_by_group[group].append(node)
    if not outside:
      node_by_id.setdefault(table_id, node)
  for group, src, dst, runtime_only, referenced in conn.execute(
      _EDGES_SQL, view_params
  ).fetchall():
    routes = routes_by_link.get((src, dst), [])
    edges_by_group[group].append({
        "src": src,
        "dst": dst,
        "via": routes,
        "via_total": via_total_by_link.get((src, dst), 0),
        "runtime_only": runtime_only,
        "referenced": referenced,
    })

  views: list[_View] = []
  group_nodes: list[_Node] = []
  for group, group_name, n_tables, n_sources, workspaces in groups:
    nodes, edges = nodes_by_group[group], edges_by_group[group]
    _disambiguate_labels(nodes)
    column_by_table = columns(
        {node["id"]: node["level"] for node in nodes},
        [(edge["src"], edge["dst"]) for edge in edges],
        outside={node["id"] for node in nodes if node["outside"]},
    )
    lane_by_table = lanes({node["id"]: node["ws"] for node in nodes})
    for node in nodes:
      node["column"] = column_by_table[node["id"]]
      node["lane"] = lane_by_table.get(node["id"])
    view_id = f"group:{group}"
    name = f"{group} {group_name} (tables {n_tables}, sources {n_sources})"
    views.append({
        "id": view_id,
        "name": name,
        "nodes": nodes,
        "edges": edges,
        # The shared lane last, after the unknown one.
        "lanes": sorted(
            set(lane_by_table.values()),
            key=lambda lane: (
                lane == _SHARED_LANE,
                lane == _UNKNOWN_LANE,
                lane,
            ),
        ),
        "headings": [],
    })
    group_nodes.append({
        "id": view_id,
        "label": f"{group} {group_name}",
        "key": name,
        "role": "group",
        "kind": "group",
        "level": None,
        "column": 1,
        "lane": None,
        "ws": workspaces,
        "aliases": [],
        "outside": False,
    })

  # The overview: the shown groups, and the sources that several of them read.
  source_nodes: dict[str, _Node] = {}
  overview_edges: list[_Edge] = []
  for table_id, group in conn.execute(_SHARED_SQL, params).fetchall():
    if table_id not in source_nodes:
      source = node_by_id[table_id].copy()
      source["column"], source["lane"] = 0, None
      source_nodes[table_id] = source
    overview_edges.append({
        "src": table_id,
        "dst": f"group:{group}",
        "via": [],
        "via_total": 0,
        "runtime_only": False,
        "referenced": True,
    })
  overview: _View = {
      "id": _OVERVIEW,
      "name": "Overview",
      "nodes": [*source_nodes.values(), *group_nodes],
      "edges": overview_edges,
      "lanes": [],
      "headings": ["Sources shared by several groups", "Migration groups"],
  }
  return {"title": title, "views": [overview, *views]}


def write_html(path: pathlib.Path, data: Payload) -> None:
  """Writes `explorer.html` with `data` (from `payload`) embedded."""
  values = {
      "TITLE": html.escape(data["title"]),
      # No `<` at all, so no tag or comment can start inside the script.
      "PAYLOAD": json.dumps(data).replace("<", "\\u003c"),
  }
  page = re.sub(
      r"__(TITLE|PAYLOAD)__",
      lambda marker: values[marker[1]],
      _TEMPLATE.read_text("utf-8"),
  )
  path.write_text(page, "utf-8")
