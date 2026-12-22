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

"""The ready queries of `lineage pack`.

`QUERIES` are written against the views of `raw/views_duckdb.sql`, so a reader
can rerun them from the pack folder; `write` saves each one with its result.
Text cells of a result that start with a formula character get a leading `'`,
so a spreadsheet does not run them (OWASP CSV injection guidance).
"""

import dataclasses
import pathlib
import textwrap

import duckdb

from . import pack_tables

# Replaced by the quoted ID of the table that query 07 looks at.
_FOCUS = "$focus"
# The intermediate table (not a storage path) with the most links, else the
# table with the most links, else any table.
_FOCUS_SQL = """
    SELECT table_id FROM tables
    ORDER BY role = 'intermediate' AND kind <> 'storage path' DESC,
      upstream_tables + downstream_tables DESC, table_id
    LIMIT 1
"""
# First characters that start a spreadsheet formula. `contains`, unlike `IN`
# (a hash join), keeps the subquery's order.
_FORMULA_CHARS_SQL = "'=+-@＝＋－＠' || chr(9) || chr(10) || chr(13)"


@dataclasses.dataclass(frozen=True)
class Query:
  """A ready query written against the views of `raw/views_duckdb.sql`.

  Attributes:
    name: The folder name under `queries/` (and filename stem).
    question: One-line summary of the question the query answers.
    sql: DuckDB SQL text without a trailing `;`.
  """

  name: str
  question: str
  sql: str


QUERIES: tuple[Query, ...] = (
    Query(
        "01_tables",
        "Every table: role, group, level, links, writers and readers",
        """
        SELECT table_name, role, migration_group, source_for_groups,
          dependency_level, upstream_tables, downstream_tables,
          writer_workspaces, writer_notebooks, reader_workspaces,
          reader_notebooks, table_id
        FROM tables
        ORDER BY migration_group NULLS LAST, dependency_level NULLS LAST,
          table_name, table_id
        """,
    ),
    Query(
        "02_table_links",
        "Every link between two tables and how it is known",
        """
        SELECT source_table, target_table, found_in_code, seen_at_runtime,
          run_by_a_job, from_shared_notebook, only_personal_or_scratch,
          route_count, workspaces, source_table_id, target_table_id
        FROM table_links
        ORDER BY source_table, target_table, source_table_id, target_table_id
        """,
    ),
    Query(
        "03_links_run_by_jobs",
        "The job, task and notebook behind each link that a job runs",
        """
        SELECT workspace, job_name, task_name, notebook, notebook_kind,
          source_table, target_table, seen_at_runtime
        FROM link_routes WHERE job_name IS NOT NULL OR job_id IS NOT NULL
        ORDER BY workspace, job_name, job_id, task_name, notebook, source_table,
          target_table, source_table_id, target_table_id, entry_id, path_id
        """,
    ),
    Query(
        "04_migration_groups",
        "The migration groups, largest first",
        "SELECT * FROM migration_groups ORDER BY tables DESC, migration_group",
    ),
    Query(
        "05_sources_shared_by_groups",
        "Sources that several migration groups read",
        """
        SELECT t.table_name, t.role, count(*) AS groups,
          list(s.migration_group ORDER BY s.migration_group)
            AS migration_groups,
          s.table_id
        FROM group_sources s JOIN tables t USING (table_id)
        GROUP BY t.table_name, t.role, s.table_id HAVING count(*) > 1
        ORDER BY groups DESC, t.table_name, s.table_id
        """,
    ),
    Query(
        "06_tables_used_from_several_workspaces",
        "Tables that links in more than one workspace touch",
        """
        SELECT table_name, role, migration_group, workspaces,
          writer_workspaces, reader_workspaces, table_id
        FROM tables WHERE len(workspaces) > 1
        ORDER BY len(workspaces) DESC, table_name, table_id
        """,
    ),
    Query(
        "07_upstream_and_downstream_of_one_table",
        "Tables up to 3 links upstream and downstream of one table",
        f"""
        WITH RECURSIVE focus(table_id) AS (
          SELECT {_FOCUS}
        ), up(table_id, steps) AS (
          SELECT table_id, 0 FROM tables
          WHERE table_id IN (SELECT table_id FROM focus)
          UNION SELECT l.source_table_id, up.steps + 1
          FROM table_links l JOIN up ON l.target_table_id = up.table_id
          WHERE up.steps < 3
        ), down(table_id, steps) AS (
          SELECT table_id, 0 FROM tables
          WHERE table_id IN (SELECT table_id FROM focus)
          UNION SELECT l.target_table_id, down.steps + 1
          FROM table_links l JOIN down ON l.source_table_id = down.table_id
          WHERE down.steps < 3
        ), reach AS (
          SELECT 'upstream' AS direction, table_id, min(steps) AS steps
          FROM up
          WHERE steps > 0 AND table_id NOT IN (SELECT table_id FROM focus)
          GROUP BY table_id
          UNION ALL SELECT 'downstream', table_id, min(steps)
          FROM down
          WHERE steps > 0 AND table_id NOT IN (SELECT table_id FROM focus)
          GROUP BY table_id
        )
        SELECT r.direction, r.steps, t.table_name, t.role, t.migration_group,
          r.table_id
        FROM reach r JOIN tables t USING (table_id)
        ORDER BY r.direction DESC, r.steps, t.table_name, r.table_id
        """,
    ),
    Query(
        "08_code_and_runtime_evidence",
        "Per workspace: links found in code, seen at runtime, or both",
        """
        WITH per_workspace AS (
          SELECT workspace, source_table_id, target_table_id,
            bool_or(found_in_code) AS found_in_code,
            bool_or(seen_at_runtime) AS seen_at_runtime,
            bool_or(job_id IS NOT NULL) AS run_by_a_job,
            bool_and(
              notebook_kind IN ('personal', 'scratch')
              AND (
                entry_notebook_kind IS NULL
                OR entry_notebook_kind IN ('personal', 'scratch')
              )
              AND coalesce(started_by = 'standalone', false)
            ) AND NOT bool_or(job_id IS NOT NULL)
              AND NOT bool_or(seen_at_runtime) AS only_personal_or_scratch
          FROM link_routes
          GROUP BY workspace, source_table_id, target_table_id
          UNION ALL
          SELECT NULL::VARCHAR AS workspace, source_table_id, target_table_id,
            found_in_code, seen_at_runtime, run_by_a_job,
            only_personal_or_scratch
          FROM table_links
          WHERE route_count = 0
        )
        SELECT workspace,
          count(*) FILTER (found_in_code AND NOT seen_at_runtime) AS code_only,
          count(*) FILTER (found_in_code AND seen_at_runtime)
            AS code_and_runtime,
          count(*) FILTER (NOT found_in_code) AS runtime_only,
          count(*) FILTER (run_by_a_job) AS run_by_a_job,
          count(*) FILTER (only_personal_or_scratch)
            AS only_personal_or_scratch,
          count(*) AS links
        FROM per_workspace GROUP BY workspace ORDER BY workspace NULLS LAST
        """,
    ),
    Query(
        "09_sources_of_each_group",
        "The sources of each group, who writes them, which groups also read",
        """
        SELECT s.migration_group, t.table_name, t.role, t.writer_workspaces,
          t.writer_notebooks, t.writer_notebook_examples,
          list_filter(t.source_for_groups,
            lambda other: other <> s.migration_group) AS other_groups,
          s.table_id
        FROM group_sources s JOIN tables t USING (table_id)
        ORDER BY s.migration_group, t.table_name, s.table_id
        """,
    ),
    Query(
        "10_workspace_to_workspace",
        "Tables and storage paths written in one workspace, read in another",
        """
        WITH writers AS (
          SELECT table_name, kind, reader_workspaces,
            unnest(writer_workspaces) AS writer
          FROM tables
        ), pairs AS (
          SELECT table_name, kind, writer, unnest(reader_workspaces) AS reader
          FROM writers
        )
        SELECT writer AS writer_workspace, reader AS reader_workspace,
          count(*) FILTER (kind <> 'storage path') AS tables,
          count(*) FILTER (kind = 'storage path') AS storage_paths,
          list_sort(list(table_name))[1:3] AS examples
        FROM pairs WHERE writer <> reader GROUP BY writer, reader
        ORDER BY count(*) DESC, writer, reader
        """,
    ),
)


def write(
    conn: duckdb.DuckDBPyConnection, pack_dir: pathlib.Path
) -> tuple[str, dict[str, int]]:
  """Writes `queries/<name>/query.sql` and `result.csv` under `pack_dir`.

  `result.csv` neutralizes formula-leading text cells; `query.sql` does not.

  Args:
    conn: A connection that holds the export tables of `pack_tables.build`.
    pack_dir: The pack folder.

  Returns:
    The table ID that query 07 looks at ('' when there is no table), and the
    result row count of each query by name.
  """
  focus_row = conn.execute(_FOCUS_SQL).fetchone()
  focus = focus_row[0] if focus_row else ""
  rows: dict[str, int] = {}
  for query in QUERIES:
    sql = textwrap.dedent(query.sql).strip("\n")
    sql = sql.replace(_FOCUS, pack_tables.sql_literal(focus))
    query_dir = pack_dir / "queries" / query.name
    query_dir.mkdir(parents=True)
    (query_dir / "query.sql").write_text(
        f"-- {query.question}.\n{sql};\n", "utf-8"
    )
    csv_path = pack_tables.sql_literal(str(query_dir / "result.csv"))
    safe_sql = _spreadsheet_safe_sql(conn, sql)
    ((rows[query.name],),) = conn.execute(
        f"COPY ({safe_sql}) TO {csv_path} (HEADER)"
    ).fetchall()
  return focus, rows


def _spreadsheet_safe_sql(conn: duckdb.DuckDBPyConnection, sql: str) -> str:
  """Returns `sql` with a `'` before each text cell that starts a formula."""
  columns = conn.execute(f"DESCRIBE SELECT * FROM ({sql})").fetchall()
  items: list[str] = []
  for name, column_type, *_ in columns:
    column = pack_tables.sql_identifier(name)
    if column_type == "VARCHAR":
      first = f"left({column}, 1)"
      items.append(
          f"CASE WHEN {first} <> '' AND contains({_FORMULA_CHARS_SQL}, {first})"
          f" THEN '''' || {column} ELSE {column} END AS {column}"
      )
    else:
      items.append(column)
  return f"SELECT {', '.join(items)} FROM ({sql})"
