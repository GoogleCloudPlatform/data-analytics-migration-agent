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

"""`lineage pack`: the handoff folder of a lineage store.

`build_pack` attaches the store read-only to an in-memory DuckDB as `g`, so the
store file never changes. It reads the planning reports of the stage of the
latest stage run, which must have finished, since the `table_*` tables hold its
projection. It writes the table-only export of `pack_tables`, optionally a
copy of every store table (refusing a store with unexpected tables or JSON
columns), the `explorer.html` page of `explorer`, the queries
of `pack_queries` and a README to `<out>/<name>/`, and zips that folder to
`<out>/<name>.zip`. Both are built in a staging folder under `<out>` and
swapped in only when complete, so a failed run keeps the previous pack.
"""

import collections
from collections.abc import Mapping, Sequence
import json
import pathlib
import re
import shutil
import tempfile
import zipfile

import duckdb

from . import config
from . import explorer
from . import model
from . import outputs
from . import pack_queries
from . import pack_tables
from . import schema
from . import show
from . import store

_PACK_MARKER = "raw/views_duckdb.sql"
_LATEST_RUNS_SQL = """
    SELECT stage, finished_at, counts
    FROM g.stage_run
    QUALIFY row_number() OVER (
      PARTITION BY stage ORDER BY started_at DESC, run_id DESC
    ) = 1
    ORDER BY finished_at IS NULL DESC, finished_at DESC, run_id DESC
"""
_LIVE_COUNTS_SQL = """
    SELECT (SELECT count(*) FROM g.table_node),
      (SELECT count(*) FROM g.table_edge),
      (SELECT count(*) FROM g.table_edge_via)
"""
_STORE_TABLES_SQL = """
    SELECT schema_name, table_name FROM duckdb_tables()
    WHERE database_name = 'g'
    ORDER BY schema_name, table_name
"""
_JSON_COLUMNS_SQL = """
    SELECT schema_name, table_name, column_name FROM duckdb_columns()
    WHERE database_name = 'g' AND data_type = 'JSON'
    ORDER BY schema_name, table_name, column_index
"""
# The only tables `--include-store` copies; a tampered store may hold others.
_STORE_TABLES = frozenset((*schema.TABLES, "store_meta"))
_IDENTIFIER = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


class Error(ValueError):
  """The store or its reports cannot be packed."""


def _check_target(
    target: pathlib.Path, *, db_path: pathlib.Path, output_dir: pathlib.Path
) -> None:
  """Refuses to overwrite a non-pack target or anything owning the store."""
  resolved = target.resolve()
  for protected in (db_path.resolve(), output_dir.resolve()):
    if resolved == protected or resolved in protected.parents:
      raise Error(
          f"Refusing to write pack to {target}: it contains {protected}"
      )
  if target.is_symlink() or target.exists():
    marker = target / _PACK_MARKER
    if target.is_symlink() or not target.is_dir() or not marker.is_file():
      raise Error(
          f"Refusing to replace {target}: it is not an existing lineage pack"
          f" (missing {_PACK_MARKER})"
      )


def _check_zip_target(zip_target: pathlib.Path, name: str) -> None:
  """Refuses to overwrite a non-pack zip archive at `zip_target`."""
  if not zip_target.is_symlink() and not zip_target.exists():
    return
  if zip_target.is_symlink() or not zip_target.is_file():
    raise Error(
        f"Refusing to replace {zip_target}: it is not an existing lineage pack"
        " zip"
    )
  prefix = f"{name}/"
  marker = f"{prefix}{_PACK_MARKER}"
  try:
    with zipfile.ZipFile(zip_target, "r") as archive:
      names = archive.namelist()
  except (zipfile.BadZipFile, OSError) as e:
    raise Error(
        f"Refusing to replace {zip_target}: not a readable lineage pack zip"
        f" ({e})"
    ) from e
  if (
      not names
      or marker not in names
      or any(not entry.startswith(prefix) for entry in names)
  ):
    raise Error(
        f"Refusing to replace {zip_target}: it is not an existing lineage pack"
        f" zip (expected entries under {prefix!r} with {marker!r})"
    )


def _check_schema_version(db_path: pathlib.Path, versions: list[int]) -> None:
  """Raises `Error` if `versions` does not match `store.SCHEMA_VERSION`."""
  if versions == [store.SCHEMA_VERSION]:
    return
  if len(versions) == 1 and versions[0] > store.SCHEMA_VERSION:
    raise Error(
        f"{db_path} has schema version {versions[0]}, newer than"
        f" {store.SCHEMA_VERSION} of this build; use a newer `lineage`"
    )
  if len(versions) == 1 and versions[0] < store.SCHEMA_VERSION:
    raise Error(
        f"{db_path} has schema version {versions[0]}, older than"
        f" {store.SCHEMA_VERSION}; run `lineage run` to migrate it"
    )
  raise Error(
      f"{db_path} has schema version {versions}, not [{store.SCHEMA_VERSION}];"
      " rebuild it with `lineage run`"
  )


def build_pack(
    lineage_config: config.LineageConfig,
    *,
    out: pathlib.Path,
    name: str,
    title: str,
    min_group_tables: int,
    include_store: bool,
) -> tuple[pathlib.Path, pathlib.Path]:
  """Writes the pack of the store of `lineage_config` to `<out>/<name>/`.

  Args:
    lineage_config: The pipeline configuration: store and output directory.
    out: The folder that receives the pack; created if missing.
    name: The pack's folder name; replaces an existing pack of that name and its
      zip.
    title: The title of `explorer.html` and the README.
    min_group_tables: The fewest tables a migration group needs to get a view in
      `explorer.html`.
    include_store: Whether to add every store table under `raw/store/`.

  Returns:
    The pack folder and its zip.

  Raises:
    Error: If `name` is not a plain folder name, `<out>/<name>` exists and is
      not a pack or contains the store/output directory, the store is missing,
      has another schema version, or its latest stage run is missing,
      unfinished, or out of sync with the table graph, or that stage's reports
      are missing, unreadable or inconsistent, or `include_store` is set and
      the store has an unexpected table or JSON column.
    OSError: If the pack cannot be written.
    duckdb.Error: If a store table cannot be read.
  """
  if name in ("", ".", "..") or pathlib.PurePath(name).name != name:
    raise Error(
        f"The pack name {name!r} is not a plain folder name (under {out})"
    )
  db_path = lineage_config.db_path
  if not db_path.is_file():
    raise Error(f"No store at {db_path}; run `lineage run` first")
  target = out / name
  zip_target = out / f"{name}.zip"
  _check_target(target, db_path=db_path, output_dir=lineage_config.output_dir)
  _check_zip_target(zip_target, name)
  with duckdb.connect() as conn:
    # The store's schema version and latest stage run.
    try:
      conn.execute(
          f"ATTACH {pack_tables.sql_literal(str(db_path))} AS g (READ_ONLY)"
      )
      ((versions,),) = conn.execute(
          "SELECT list(schema_version) FROM g.store_meta"
      ).fetchall()
      _check_schema_version(db_path, versions)
      latest_run = conn.execute(_LATEST_RUNS_SQL).fetchone()
    except duckdb.Error as e:
      raise Error(f"Cannot read the store {db_path}: {e}") from e
    if latest_run is None:
      raise Error(f"{db_path} has no stage run; run `lineage run`")
    stage_name, finished_at, counts_json = latest_run
    if finished_at is None:
      raise Error(
          f"{db_path}: the latest {stage_name} run is unfinished; finish it"
          " with `lineage run --resume` first"
      )
    if counts_json is not None:
      try:
        recorded = json.loads(counts_json)
      except ValueError:
        recorded = None
      if isinstance(recorded, dict) and all(
          k in recorded for k in ("table_node", "table_edge", "table_edge_via")
      ):
        expected = (
            recorded["table_node"],
            recorded["table_edge"],
            recorded["table_edge_via"],
        )
        live = conn.execute(_LIVE_COUNTS_SQL).fetchone()
        if live != expected:
          raise Error(
              f"{db_path}: table graph counts {live} do not match the latest"
              f" finished {stage_name} run {expected}; run `lineage run`"
          )
    try:
      stage = model.parse_stage_name(stage_name)
    except ValueError as e:
      raise Error(f"{db_path}: {e}") from e

    # That stage's reports.
    report_dir = (
        lineage_config.output_dir / outputs.REPORTS_DIR_NAME / stage.value
    )
    graph_path = report_dir / outputs.LINEAGE_GRAPH_FILE_NAME
    try:
      reports = show.read_reports(report_dir)
      lineage_tables = json.loads(graph_path.read_text("utf-8"))["tables"]
    except show.Error as e:
      raise Error(str(e)) from e
    except (OSError, ValueError, KeyError, TypeError) as e:
      raise Error(f"Cannot read {graph_path}: {type(e).__name__}: {e}") from e

    # Build in a staging folder, then swap it and its zip in.
    out.mkdir(parents=True, exist_ok=True)
    work = pathlib.Path(tempfile.mkdtemp(dir=out, prefix=f".{name}."))
    staged, staged_zip = work / "pack", work / "pack.zip"
    retired, retired_zip = work / "previous", work / "previous.zip"
    try:
      conn.execute(
          "SET temp_directory ="
          f" {pack_tables.sql_literal(str(work / 'duckdb_tmp'))}"
      )
      try:
        pack_tables.build(conn, reports, lineage_tables)
      except (KeyError, ValueError, TypeError, AttributeError) as e:
        raise Error(
            f"Cannot pack {db_path} with the reports in {report_dir}:"
            f" {type(e).__name__}: {e}"
        ) from e
      pack_tables.write(conn, staged)
      store_rows = (
          _write_store(conn, staged, db_path=db_path) if include_store else None
      )
      data = explorer.payload(
          conn, lineage_tables, title=title, min_group_tables=min_group_tables
      )
      explorer.write_html(staged / "explorer.html", data)
      focus, query_rows = pack_queries.write(conn, staged)
      (staged / "README.md").write_text(
          _readme(
              conn,
              staged,
              title=title,
              group_views=sum(
                  view["id"].startswith("group:") for view in data["views"]
              ),
              min_group_tables=min_group_tables,
              focus=focus,
              query_rows=query_rows,
              store_rows=store_rows,
          ),
          "utf-8",
      )
      with zipfile.ZipFile(staged_zip, "w") as archive:
        for path in sorted(staged.rglob("*")):
          if path.is_file():
            arcname = f"{name}/{path.relative_to(staged).as_posix()}"
            compress_type = (
                zipfile.ZIP_STORED
                if path.suffix == ".parquet"
                else zipfile.ZIP_DEFLATED
            )
            archive.write(path, arcname, compress_type=compress_type)
      if target.exists():
        target.rename(retired)
      if zip_target.exists():
        zip_target.rename(retired_zip)
      staged.rename(target)
      staged_zip.rename(zip_target)
    except BaseException:
      # Restore the previous folder and zip when they were moved aside.
      if retired.exists():
        if target.exists():
          target.rename(staged)
        retired.rename(target)
      if retired_zip.exists():
        retired_zip.replace(zip_target)
      shutil.rmtree(work, ignore_errors=True)
      raise
  shutil.rmtree(work)
  return target, zip_target


def _write_store(
    conn: duckdb.DuckDBPyConnection,
    pack_dir: pathlib.Path,
    *,
    db_path: pathlib.Path,
) -> list[tuple[str, int]]:
  """Copies the store tables to `raw/store/` with views; returns row counts."""
  # Refuse an unknown table or JSON column name of the store before building
  # any COPY or view SQL from it.
  tables: list[str] = []
  for schema_name, table in conn.execute(_STORE_TABLES_SQL).fetchall():
    if schema_name != "main" or table not in _STORE_TABLES:
      qualified = f"{schema_name}.{table}"
      raise Error(
          f"{db_path}: unexpected store table {qualified!r}; refusing to"
          " pack it"
      )
    tables.append(table)
  json_columns: collections.defaultdict[str, list[str]] = (
      collections.defaultdict(list)
  )
  for schema_name, table, column in conn.execute(_JSON_COLUMNS_SQL).fetchall():
    if (
        schema_name != "main"
        or table not in _STORE_TABLES
        or not _IDENTIFIER.fullmatch(column)
    ):
      qualified = f"{schema_name}.{table}.{column}"
      raise Error(
          f"{db_path}: unexpected JSON column {qualified!r} in the store"
      )
    json_columns[table].append(pack_tables.sql_identifier(column))

  # Copy each table and add its view, quoting every name.
  store_dir = pack_dir / "raw" / "store"
  store_dir.mkdir()
  resolved_store_dir = store_dir.resolve()
  rows: list[tuple[str, int]] = []
  views: list[str] = []
  for table in tables:
    target = store_dir / f"{table}.parquet"
    # Defense in depth: unreachable while _STORE_TABLES holds plain identifiers.
    if target.resolve().parent != resolved_store_dir:
      raise Error(f"{db_path}: store table {table!r} escapes {store_dir}")
    quoted = pack_tables.sql_identifier(table)
    ((count,),) = conn.execute(
        f"COPY g.{quoted} TO {pack_tables.sql_literal(str(target))}"
        " (FORMAT PARQUET, COMPRESSION ZSTD)"
    ).fetchall()
    rows.append((table, count))
    casts = ", ".join(f"CAST({c} AS JSON) AS {c}" for c in json_columns[table])
    parquet = pack_tables.sql_literal(f"raw/store/{table}.parquet")
    views.append(
        f"CREATE VIEW {quoted} AS SELECT *"
        + (f" REPLACE ({casts})" if casts else "")
        + f" FROM read_parquet({parquet});"
    )
  with (pack_dir / "raw" / "views_duckdb.sql").open("a", encoding="utf-8") as f:
    f.write("\n".join(views) + "\n")
  return rows


def _readme(
    conn: duckdb.DuckDBPyConnection,
    pack_dir: pathlib.Path,
    *,
    title: str,
    group_views: int,
    min_group_tables: int,
    focus: str,
    query_rows: Mapping[str, int],
    store_rows: Sequence[tuple[str, int]] | None,
) -> str:
  """Returns the pack's `README.md`; `store_rows` None means no `raw/store/`."""
  counts = {
      table: conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
      for table in pack_tables.EXPORT_TABLES
  }
  lines = [
      f"# {title}",
      "",
      (
          f"A table lineage pack: {counts['tables']:,} tables,"
          f" {counts['table_links']:,} links between them,"
          f" {counts['link_routes']:,} routes (the workspace, job, task and"
          f" notebook behind a link) and {counts['migration_groups']:,}"
          f" migration groups, {group_views:,} of them with a view in"
          " `explorer.html`."
      ),
      "",
      "## Files",
      "",
      "| File | Bytes |",
      "| --- | ---: |",
      *(
          f"| `{path.relative_to(pack_dir).as_posix()}` |"
          f" {path.stat().st_size:,} |"
          for path in sorted(pack_dir.rglob("*"))
          if path.is_file()
      ),
      "| `README.md` | this file |",
      "",
      "## The explorer",
      "",
      (
          "Open `explorer.html` in a browser; it needs no server and no"
          " network. It opens on the overview: the migration groups with at"
          f" least {min_group_tables} tables and the sources that several of"
          " them read. Double-click a group to open its view. Click a table to"
          " highlight its links, or a link to see up to 12 distinct routes."
          " The search box marks tables in the open view whose name, key or"
          " other name, or the notebook or job of one of their embedded"
          " routes, contains the text (and on the overview marks groups whose"
          " view matches)."
      ),
      "",
      "## Queries",
      "",
      (
          "Each `queries/<name>/` holds `query.sql` and its result,"
          " `result.csv`. To run a query again, start the DuckDB CLI in this"
          " folder:"
      ),
      "",
      "```shell",
      "duckdb -init raw/views_duckdb.sql",
      "D .read queries/04_migration_groups/query.sql",
      "D COPY (SELECT * FROM tables) TO 'tables.csv' (HEADER);",
      "```",
      "",
      "| Query | Question | Rows |",
      "| --- | --- | ---: |",
      *(
          f"| `{query.name}` | {query.question} | {query_rows[query.name]:,} |"
          for query in pack_queries.QUERIES
      ),
      "",
      "## Export tables",
      "",
      "`raw/views_duckdb.sql` defines a view for each file of `raw/parquet/`.",
  ]
  for table in pack_tables.EXPORT_TABLES:
    # Not `DESCRIBE tables`, which lists every table.
    described = conn.execute(f"DESCRIBE SELECT * FROM {table}").fetchall()
    lines += [
        "",
        f"### `{table}` ({counts[table]:,} rows)",
        "",
        "| Column | Type |",
        "| --- | --- |",
        *(f"| `{column}` | {kind} |" for column, kind, *_ in described),
    ]
  if store_rows is not None:
    lines += [
        "",
        "## Full store",
        "",
        (
            "`raw/store/<table>.parquet` copies each table of the lineage"
            " store, and `raw/views_duckdb.sql` defines a view for each, with"
            " JSON columns cast back to JSON."
        ),
        "",
        "| Table | Rows |",
        "| --- | ---: |",
        *(f"| `{table}` | {rows:,} |" for table, rows in store_rows),
    ]
  if focus:
    focus_note = (
        f"- Query `07` looks at the table `{focus}`; change the ID in its"
        " `query.sql` to look at another one."
    )
  else:
    focus_note = "- The store has no tables, so query `07` has no focus table."
  lines += [
      "",
      "## Caveats",
      "",
      (
          "- Links come from the code (`found_in_code`) and from job runs"
          " (`seen_at_runtime`); a link that neither shows is not in the pack."
      ),
      "- `notebook_kind` is a guess from the notebook path.",
      (
          f"- Groups with fewer than {min_group_tables} tables have no view in"
          " `explorer.html`; they are in the export and the queries."
      ),
      focus_note,
  ]
  return "\n".join(lines) + "\n"
