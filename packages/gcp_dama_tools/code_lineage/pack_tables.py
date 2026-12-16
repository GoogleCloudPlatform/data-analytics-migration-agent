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

"""The table-only export of `lineage pack`.

`build` creates the five export tables from the store, attached read-only as
`g`, and the reports of the stage that built its table graph. Writer and reader
stats map each accessed Dataset to its table as the accessing workspace sees it
(`dataset_aliases`), like the table projection. `write` copies the tables to
Parquet files.
"""

from collections.abc import Mapping
import pathlib
from typing import NotRequired, TypedDict

import duckdb
import pyarrow as pa

from . import dataset_aliases
from . import model
from . import show
from . import store

EXPORT_TABLES = tuple(
    "tables table_links link_routes migration_groups group_sources".split()
)
_ACTIVE = model.EvidenceStatus.ACTIVE.value
_STRING = pa.string()
_INT = pa.int64()
_REPORT_TABLES_SCHEMA = pa.schema([
    ("table_id", _STRING),
    ("role", _STRING),
    ("migration_group", _STRING),
    ("dependency_level", _INT),
    ("aliases", pa.list_(_STRING)),
])
_ACCESS_TARGETS_SCHEMA = pa.schema(
    [("dst_id", _STRING), ("workspace", _STRING), ("table_id", _STRING)]
)
_REPORT_GROUPS_SCHEMA = pa.schema([
    ("migration_group", _STRING),
    ("group_name", _STRING),
    ("jobs", _INT),
    ("first_level", _INT),
    ("last_level", _INT),
    ("loops", _INT),
    ("sequential_groups", _INT),
    ("sources", pa.list_(_STRING)),
])
# A personal workspace path: `/Users/...` or legacy `/Repos/<email>/...`.
_PERSONAL_RE = r"^(/Workspace)?/(Users/|Repos/[^/]+@)"
# A notebook path that marks a copy, backup or experiment without matching
# common production names like `copy_into_*`, `deep_clone_*` or `training`.
_SCRATCH_RE = (
    r"(^|[/_\-\s(])(scratch|sandbox|dummy|poc)([/_\-\s).]|$)"
    r"|(^|/)copy of "
    r"|\((clone|copy|[0-9]+)\)"
    r"|[_\-](copy|bkp|backup|old)(/|\.|$)"
)


def _notebook_kind_sql(path_expr: str) -> str:
  """Returns a SQL CASE classifying a notebook path expression."""
  return (
      f"CASE WHEN {path_expr} IS NULL THEN 'unknown'"
      f" WHEN regexp_matches({path_expr}, '{_PERSONAL_RE}') THEN 'personal'"
      f" WHEN regexp_matches(lower({path_expr}), '{_SCRATCH_RE}')"
      " THEN 'scratch'"
      " ELSE 'shared' END"
  )


# Whether a flow (`table_edge_via` row `v`) shows its link in code or in runs.
# `run_observed` pairs are job runs (S3), except on an ADF pipeline's paths,
# where S3 never attributes rows and `run_observed` is S2 binding with the
# parameter values of ADF runs: code, not runtime lineage. A link's flags are
# those of its flows.
_RUN_OBSERVED = model.EvidenceKind.RUN_OBSERVED.value
_ON_ADF_PATH_SQL = f"coalesce(v.entry_kind = '{store.ADF_ENTRY}', false)"
_FOUND_IN_CODE_SQL = (
    f"({_ON_ADF_PATH_SQL} OR len(list_filter(v.kinds,"
    f" lambda kind: kind <> '{_RUN_OBSERVED}')) > 0)"
)
_SEEN_AT_RUNTIME_SQL = (
    f"(NOT {_ON_ADF_PATH_SQL} AND list_contains(v.kinds, '{_RUN_OBSERVED}'))"
)


# The active table accesses of CodeUnits, before alias mapping.
_ACCESS_SQL = f"""
    CREATE TEMP TABLE access AS
    SELECT e.edge_kind, e.dst_id, e.src_id AS unit_id,
      replace(split_part(e.src_id, '/', 1), 'ws:', '') AS workspace,
      u.attrs->>'$.path' AS notebook
    FROM g.evidence e LEFT JOIN g.node u ON u.id = e.src_id
    WHERE e.status = '{_ACTIVE}' AND e.edge_kind IN ('READS', 'WRITES')
      AND e.src_id LIKE 'ws:%'
"""
# Run in order, after the `report_*` relations are registered. Group table and
# source counts come from the graph roles of the tables.
_SQL = (
    """
    CREATE TEMP TABLE table_access AS
    SELECT * FROM access JOIN access_targets USING (dst_id, workspace)
    """,
    """
    CREATE TEMP TABLE group_sources AS
    SELECT DISTINCT migration_group, unnest(sources) AS table_id
    FROM report_groups ORDER BY ALL
    """,
    """
    CREATE TEMP TABLE tables AS
    WITH io AS (
      SELECT table_id,
        list_sort(list_distinct(
          list(workspace) FILTER (edge_kind = 'WRITES'))) AS writer_workspaces,
        list_sort(list_distinct(
          list(workspace) FILTER (edge_kind = 'READS'))) AS reader_workspaces,
        count(DISTINCT unit_id) FILTER (
          edge_kind = 'WRITES' AND notebook IS NOT NULL) AS writer_notebooks,
        count(DISTINCT unit_id) FILTER (
          edge_kind = 'READS' AND notebook IS NOT NULL) AS reader_notebooks,
        list_sort(list_distinct(
          list(notebook) FILTER (edge_kind = 'WRITES')))[1:3]
          AS writer_notebook_examples
      FROM table_access GROUP BY table_id
    ), ends AS (
      SELECT table_id, workspace AS workspace_id FROM table_access
      UNION ALL SELECT src_id, workspace_id FROM g.table_edge_via
      UNION ALL SELECT dst_id, workspace_id FROM g.table_edge_via
    ), ws AS (
      SELECT table_id, list_sort(list_distinct(list(workspace_id))) AS ids
      FROM ends GROUP BY table_id
    ), up AS (
      SELECT dst_id AS table_id, count(*) AS n FROM g.table_edge GROUP BY 1
    ), down AS (
      SELECT src_id AS table_id, count(*) AS n FROM g.table_edge GROUP BY 1
    ), sources AS (
      SELECT table_id, list(migration_group ORDER BY migration_group) AS groups
      FROM group_sources GROUP BY table_id
    )
    SELECT t.dataset_id AS table_id,
      coalesce(n.name, t.dataset_id) AS table_name,
      CASE WHEN t.dataset_id LIKE 'path:%' THEN 'storage path'
        ELSE coalesce(n.attrs->>'$.type', 'table') END AS kind,
      n.attrs->>'$.metastore_key' AS metastore,
      coalesce(r.role, 'unknown') AS role, r.migration_group,
      r.dependency_level,
      coalesce(sources.groups, []::VARCHAR[]) AS source_for_groups,
      coalesce(up.n, 0) AS upstream_tables,
      coalesce(down.n, 0) AS downstream_tables,
      coalesce(io.writer_workspaces, []::VARCHAR[]) AS writer_workspaces,
      coalesce(io.reader_workspaces, []::VARCHAR[]) AS reader_workspaces,
      coalesce(io.writer_notebooks, 0) AS writer_notebooks,
      coalesce(io.reader_notebooks, 0) AS reader_notebooks,
      coalesce(io.writer_notebook_examples, []::VARCHAR[])
        AS writer_notebook_examples,
      t.reader_count, t.writer_count,
      coalesce(ws.ids, []::VARCHAR[]) AS workspaces,
      coalesce(r.aliases, []::VARCHAR[]) AS aliases
    FROM g.table_node t
    LEFT JOIN g.node n ON n.id = t.dataset_id
    LEFT JOIN report_tables r ON r.table_id = t.dataset_id
    LEFT JOIN io ON io.table_id = t.dataset_id
    LEFT JOIN ws ON ws.table_id = t.dataset_id
    LEFT JOIN up ON up.table_id = t.dataset_id
    LEFT JOIN down ON down.table_id = t.dataset_id
    LEFT JOIN sources ON sources.table_id = t.dataset_id
    ORDER BY table_id
    """,
    f"""
    CREATE TEMP TABLE link_routes AS
    SELECT v.src_id AS source_table_id, src.table_name AS source_table,
      v.dst_id AS target_table_id, dst.table_name AS target_table,
      v.workspace_id AS workspace, v.entry_kind AS started_by,
      j.name AS job_name, v.job_id, k.name AS task_name,
      v.entry_id, en.attrs->>'$.path' AS entry_notebook,
      CASE WHEN en.attrs->>'$.path' IS NOT NULL
        THEN {_notebook_kind_sql("en.attrs->>'$.path'")}
      END AS entry_notebook_kind,
      v.path_id,
      coalesce(u.attrs->>'$.path', v.unit_id) AS notebook,
      {_notebook_kind_sql("u.attrs->>'$.path'")} AS notebook_kind,
      {_FOUND_IN_CODE_SQL} AS found_in_code,
      {_SEEN_AT_RUNTIME_SQL} AS seen_at_runtime
    FROM g.table_edge_via v
    LEFT JOIN tables src ON src.table_id = v.src_id
    LEFT JOIN tables dst ON dst.table_id = v.dst_id
    LEFT JOIN g.node j ON j.id = v.job_id
    LEFT JOIN g.node k ON k.id = v.task_id
    LEFT JOIN g.node en ON en.id = v.entry_id
    LEFT JOIN g.node u ON u.id = v.unit_id
    ORDER BY ALL
    """,
    """
    CREATE TEMP TABLE table_links AS
    WITH routes AS (
      SELECT source_table_id, target_table_id, count(*) AS route_count,
        bool_or(found_in_code) AS found_in_code,
        bool_or(seen_at_runtime) AS seen_at_runtime,
        bool_or(job_id IS NOT NULL) AS run_by_a_job,
        bool_or(
          notebook_kind = 'shared'
          AND coalesce(
            started_by <> 'standalone'
            OR entry_notebook_kind IS NULL
            OR entry_notebook_kind = 'shared',
            false
          )
        ) AS from_shared_notebook,
        bool_and(
          notebook_kind IN ('personal', 'scratch')
          AND (
            entry_notebook_kind IS NULL
            OR entry_notebook_kind IN ('personal', 'scratch')
          )
          AND coalesce(started_by = 'standalone', false)
        ) AS all_personal_or_scratch,
        list_sort(list_distinct(list(workspace))) AS workspaces
      FROM link_routes GROUP BY ALL
    ), links AS (
      SELECT e.src_id AS source_table_id, src.table_name AS source_table,
        e.dst_id AS target_table_id, dst.table_name AS target_table,
        coalesce(r.found_in_code, false) AS found_in_code,
        coalesce(r.seen_at_runtime, false) AS seen_at_runtime,
        coalesce(r.run_by_a_job, false) AS run_by_a_job,
        coalesce(r.from_shared_notebook, false) AS from_shared_notebook,
        coalesce(r.all_personal_or_scratch, false) AS all_personal_or_scratch,
        coalesce(r.route_count, 0) AS route_count,
        coalesce(r.workspaces, []::VARCHAR[]) AS workspaces
      FROM g.table_edge e
      LEFT JOIN tables src ON src.table_id = e.src_id
      LEFT JOIN tables dst ON dst.table_id = e.dst_id
      LEFT JOIN routes r
        ON r.source_table_id = e.src_id AND r.target_table_id = e.dst_id
    )
    SELECT source_table_id, source_table, target_table_id, target_table,
      found_in_code, seen_at_runtime, run_by_a_job, from_shared_notebook,
      route_count > 0 AND all_personal_or_scratch AND NOT run_by_a_job
        AND NOT seen_at_runtime AS only_personal_or_scratch,
      route_count, workspaces
    FROM links ORDER BY source_table_id, target_table_id
    """,
    """
    CREATE TEMP TABLE migration_groups AS
    WITH members AS (
      SELECT migration_group, count(*) AS n,
        count(*) FILTER (role = 'intermediate') AS intermediate,
        count(*) FILTER (role = 'terminal') AS terminal,
        list_sort(list_distinct(flatten(list(workspaces)))) AS workspaces
      FROM tables WHERE migration_group IS NOT NULL GROUP BY 1
    ), sources AS (
      SELECT s.migration_group, count(*) AS n,
        count(*) FILTER (t.role = 'external_source') AS external,
        count(*) FILTER (t.role = 'entry') AS entry,
        count(*) FILTER (len(t.source_for_groups) > 1) AS shared
      FROM group_sources s JOIN tables t USING (table_id) GROUP BY 1
    ), writers AS (
      SELECT t.migration_group, count(DISTINCT a.unit_id) AS n
      FROM table_access a JOIN tables t USING (table_id)
      WHERE a.edge_kind = 'WRITES' AND a.notebook IS NOT NULL
      GROUP BY 1
    )
    SELECT migration_group, g.group_name, coalesce(m.n, 0) AS tables,
      coalesce(m.intermediate, 0) AS intermediate_tables,
      coalesce(m.terminal, 0) AS terminal_tables,
      coalesce(s.n, 0) AS sources, coalesce(s.external, 0) AS external_sources,
      coalesce(s.entry, 0) AS entry_sources,
      coalesce(s.shared, 0) AS sources_shared_with_other_groups, g.jobs,
      coalesce(w.n, 0) AS writer_notebooks, g.first_level, g.last_level,
      g.loops, g.sequential_groups,
      coalesce(m.workspaces, []::VARCHAR[]) AS workspaces
    FROM report_groups g
    LEFT JOIN members m USING (migration_group)
    LEFT JOIN sources s USING (migration_group)
    LEFT JOIN writers w USING (migration_group)
    ORDER BY migration_group
    """,
)


class LineageTable(TypedDict):
  """The fields of a `lineage_graph.json` table that the export reads."""

  dataset_id: str
  aliases: NotRequired[list[str]]
  referenced: NotRequired[bool]


def sql_literal(text: str) -> str:
  """Returns `text` as a quoted SQL string literal."""
  return "'" + text.replace("'", "''") + "'"


def sql_identifier(name: str) -> str:
  """Returns `name` as a double-quoted SQL identifier."""
  return '"' + name.replace('"', '""') + '"'


def build(
    conn: duckdb.DuckDBPyConnection,
    reports: show.Reports,
    lineage_tables: Mapping[str, LineageTable],
) -> None:
  """Creates the five export tables as temp tables of `conn`.

  Args:
    conn: A connection with the store attached as `g`.
    reports: The planning reports of the stage that built the table graph.
    lineage_tables: The `tables` of that stage's `lineage_graph.json`.

  Raises:
    ValueError: If a table of `lineage_tables` has no `dataset_id`, a report
      names a table that `lineage_tables` does not have, or a `LOCATED_AT` row
      of the store is malformed (`dataset_aliases.alias_map`).
    KeyError: If a report lacks a required field.
  """
  key_to_id: dict[str, str] = {}
  for key, table in lineage_tables.items():
    if not isinstance(dataset_id := table.get("dataset_id"), str):
      raise ValueError(f"table {key!r} has no dataset_id")
    key_to_id[key] = dataset_id

  def table_id(key: str) -> str:
    if key not in key_to_id:
      raise ValueError(f"table {key!r} is not in lineage_graph.json")
    return key_to_id[key]

  # Per table: role, group and level (`tables` wins), and aliases.
  roles: dict[str, tuple[str, str | None, int | None]] = {}
  for key, unreferenced in reports.layers["unreferenced_tables"].items():
    roles[table_id(key)] = (unreferenced["role"], None, None)
  for key, entry in reports.layers["tables"].items():
    roles[table_id(key)] = (
        entry["role"],
        entry["group"],
        entry["dependency_level"],
    )
  table_rows: list[dict[str, object]] = []
  for key, table in lineage_tables.items():
    dataset_id = key_to_id[key]
    role, group, level = roles.get(dataset_id, (None, None, None))
    table_rows.append({
        "table_id": dataset_id,
        "role": role,
        "migration_group": group,
        "dependency_level": level,
        "aliases": sorted(table.get("aliases", [])),
    })

  # Per group: what only `migration_groups.json` knows, and its sources.
  group_rows: list[dict[str, object]] = []
  for group in reports.groups["groups"]:
    first, last = group["dependency_level_span"] or (None, None)
    group_rows.append({
        "migration_group": group["id"],
        "group_name": group["name"],
        "jobs": len(group["jobs"]),
        "first_level": first,
        "last_level": last,
        "loops": sum(1 for item in group["cycles"] if item["kind"] == "cycle"),
        "sequential_groups": sum(
            1 for item in group["cycles"] if item["kind"] == "sequential_group"
        ),
        "sources": [table_id(item["table"]) for item in group["prerequisites"]],
    })

  for name, rows, schema in (
      ("report_tables", table_rows, _REPORT_TABLES_SCHEMA),
      ("report_groups", group_rows, _REPORT_GROUPS_SCHEMA),
  ):
    conn.register(name, pa.Table.from_pylist(rows, schema=schema))

  # The table of each accessed Dataset, as the accessing workspace sees it.
  conn.execute(_ACCESS_SQL)
  conn.execute("USE g")  # `alias_map` reads the unqualified store tables.
  try:
    aliases = dataset_aliases.alias_map(conn)
  finally:
    conn.execute("USE memory")
  targets = conn.execute("SELECT DISTINCT dst_id, workspace FROM access")
  target_rows = [
      {"dst_id": dst, "workspace": ws, "table_id": aliases.canonical(dst, ws)}
      for dst, ws in targets.fetchall()
  ]
  conn.register(
      "access_targets",
      pa.Table.from_pylist(target_rows, schema=_ACCESS_TARGETS_SCHEMA),
  )
  for sql in _SQL:
    conn.execute(sql)


def write(conn: duckdb.DuckDBPyConnection, pack_dir: pathlib.Path) -> None:
  """Writes the tables of `build` and a script of views under `pack_dir/raw`."""
  parquet_dir = pack_dir / "raw" / "parquet"
  parquet_dir.mkdir(parents=True)
  views: list[str] = []
  for table in EXPORT_TABLES:
    path = parquet_dir / f"{table}.parquet"
    conn.execute(
        f"COPY {table} TO {sql_literal(str(path))}"
        " (FORMAT PARQUET, COMPRESSION ZSTD)"
    )
    views.append(
        f"CREATE VIEW {table} AS SELECT * FROM"
        f" read_parquet('raw/parquet/{table}.parquet');"
    )
  (pack_dir / "raw" / "views_duckdb.sql").write_text(
      "\n".join(views) + "\n", "utf-8"
  )
