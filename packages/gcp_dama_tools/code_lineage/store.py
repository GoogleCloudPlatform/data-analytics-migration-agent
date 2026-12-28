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

"""DuckDB-backed working store of the code-only lineage graph.

Every lineage stage reads from and writes to one `GraphStore`: it upserts
nodes, appends evidence, re-derives the `edge` table from the evidence and
writes a Parquet snapshot of all tables. Writes are columnar: each batch
becomes one Arrow table, written by set-based SQL statements in one
transaction.

Typical stage:

  with store.GraphStore(db_path, snapshot_root) as graph:
    run_id = graph.start_stage_run("s0_skeleton", extractor_version="1")
    graph.upsert_nodes(nodes)
    graph.add_evidence(evidence)
    graph.derive_edges()
    graph.finish_stage_run(run_id)
    graph.snapshot("s0_skeleton")
"""

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
import contextlib
import dataclasses
import datetime
import json
import os
import pathlib
import re
import types
import uuid

import duckdb
import pyarrow as pa

from . import ids
from . import model
from . import schema

Clock = Callable[[], datetime.datetime]
Migration = Callable[[duckdb.DuckDBPyConnection], None]


def _add_stage_unit_table(conn: duckdb.DuckDBPyConnection) -> None:
  """Migrates a store from schema version 1 to 2."""
  conn.execute(schema.STAGE_UNIT_DDL)


def _add_table_graph_tables(conn: duckdb.DuckDBPyConnection) -> None:
  """Migrates a store from schema version 2 to 3."""
  for ddl in (
      schema.TABLE_EDGE_DDL,
      schema.TABLE_EDGE_VIA_DDL,
      schema.TABLE_NODE_DDL,
  ):
    conn.execute(ddl)


# Bump on every change to `schema.DDL` and append a migration to MIGRATIONS;
# store_test fails if the DDL changes without a bump.
SCHEMA_VERSION = 3
# MIGRATIONS[v - 1] upgrades a store from schema version v to v + 1. They run
# in order, in the transaction that opens the store.
MIGRATIONS: tuple[Migration, ...] = (
    _add_stage_unit_table,
    _add_table_graph_tables,
)
_META_DDL = (
    "CREATE TABLE IF NOT EXISTS store_meta (schema_version INTEGER NOT NULL)"
)

_STAGE_NAME: re.Pattern[str] = re.compile(r"[A-Za-z0-9_.-]+")
_RESERVED_STAGE_NAMES: frozenset[str] = frozenset({".", ".."})
# The JSON escape of a UTF-16 surrogate (`json.dumps` escapes non-ASCII). Valid
# pairs match too; `_to_json` then only takes its slower path.
_SURROGATE_ESCAPE: re.Pattern[str] = re.compile(r"\\u[dD][89a-fA-F]")
_BATCH_VIEW = "_graph_store_batch"
_MERGED_TABLE = "_graph_store_merged"
_OLDER_ADF_TABLE = "_graph_store_older_adf"

_STRING = pa.string()
_TIMESTAMP = pa.timestamp("us", tz="UTC")

_NODE_ARROW_SCHEMA = pa.schema([
    ("id", _STRING),
    ("kind", _STRING),
    ("workspace_id", _STRING),
    ("name", _STRING),
    ("attrs", _STRING),
    ("content_hash", _STRING),
    ("created_stage", _STRING),
    ("updated_at", _TIMESTAMP),
])

# One row per batch entry, merged into the stored node by the rules of
# `GraphStore.upsert_nodes`. A new node's attrs are merge-patched onto `{}`,
# which drops None-valued keys, so re-upserting it leaves its attrs unchanged.
_MERGED_NODES_SQL = f"""
SELECT b.id, b.kind,
  coalesce(node.workspace_id, b.workspace_id) AS workspace_id,
  coalesce(b.name, node.name) AS name,
  json_merge_patch(coalesce(node.attrs, '{{}}'), CAST(b.attrs AS JSON))
    AS attrs,
  coalesce(b.content_hash, node.content_hash) AS content_hash,
  coalesce(node.created_stage, b.created_stage) AS created_stage,
  b.updated_at
FROM {_BATCH_VIEW} AS b LEFT JOIN node ON node.id = b.id
"""

_EVIDENCE_ARROW_SCHEMA = pa.schema([
    ("evidence_id", _STRING),
    ("edge_kind", _STRING),
    ("src_id", _STRING),
    ("dst_id", _STRING),
    ("path_id", _STRING),
    ("kind", _STRING),
    ("level", _STRING),
    ("stage", _STRING),
    ("extractor_version", _STRING),
    ("file", _STRING),
    ("cell", pa.int32()),
    ("line", pa.int32()),
    ("run_id", _STRING),
    ("prompt_version", _STRING),
    ("payload", _STRING),
    ("status", _STRING),
    ("created_at", _TIMESTAMP),
    ("stage_run_id", _STRING),
])

_INVOCATION_PATH_ARROW_SCHEMA = pa.schema([
    ("path_id", _STRING),
    ("entry_id", _STRING),
    ("steps", pa.list_(_STRING)),
    ("metastore_key", _STRING),
])

_STAGE_UNIT_ARROW_SCHEMA = pa.schema([
    ("run_id", _STRING),
    ("stage", _STRING),
    ("unit_id", _STRING),
    ("content_hash", _STRING),
    ("completed_at", _TIMESTAMP),
])

# A node's kind never changes: its ID already encodes the kind.
_KIND_MISMATCH_SQL = f"""
SELECT node.id, node.kind, b.kind
FROM node JOIN {_BATCH_VIEW} AS b ON node.id = b.id
WHERE node.kind <> b.kind
LIMIT 1
"""

_INSERT_EVIDENCE_SQL = f"""
INSERT INTO evidence (
  evidence_id, edge_kind, src_id, dst_id, path_id, kind, level, stage,
  extractor_version, file, cell, line, run_id, prompt_version, payload, status,
  created_at, stage_run_id
)
SELECT evidence_id, edge_kind, src_id, dst_id, path_id, kind, level, stage,
  extractor_version, file, cell, line, run_id, prompt_version,
  CAST(payload AS JSON), status, created_at, stage_run_id
FROM {_BATCH_VIEW}
"""

# Computed IDs hash the observation, so a stored copy can differ only in
# status: re-adding active evidence reactivates a stale copy.
_ADD_COMPUTED_EVIDENCE_SQL = f"""
{_INSERT_EVIDENCE_SQL}
ON CONFLICT (evidence_id) DO UPDATE SET
  status = excluded.status,
  stage_run_id = excluded.stage_run_id
WHERE evidence.status = '{model.EvidenceStatus.STALE.value}'
  AND excluded.status = '{model.EvidenceStatus.ACTIVE.value}'
"""

# A caller-set ID names the observation, e.g. a human answer that can be
# revised: re-adding it replaces the stored copy.
_ADD_EXPLICIT_EVIDENCE_SQL = f"""
{_INSERT_EVIDENCE_SQL}
ON CONFLICT (evidence_id) DO UPDATE SET
  kind = excluded.kind,
  level = excluded.level,
  payload = excluded.payload,
  file = excluded.file,
  cell = excluded.cell,
  line = excluded.line,
  run_id = excluded.run_id,
  prompt_version = excluded.prompt_version,
  status = excluded.status,
  created_at = excluded.created_at,
  stage_run_id = excluded.stage_run_id
"""

# Matches IDs up to any `#` (templates, params). Parameters: stages to restrict
# to (NULL for all); whether evidence that only points at a node counts too.
_MARK_EVIDENCE_STALE_SQL = f"""
UPDATE evidence SET status = '{model.EvidenceStatus.STALE.value}'
WHERE status = '{model.EvidenceStatus.ACTIVE.value}'
  AND kind <> '{model.EvidenceKind.HUMAN.value}'
  AND (CAST($1 AS VARCHAR[]) IS NULL OR list_contains($1, stage))
  AND (split_part(src_id, '#', 1) IN (SELECT id FROM {_BATCH_VIEW})
    OR ($2 AND split_part(dst_id, '#', 1) IN (SELECT id FROM {_BATCH_VIEW})))
"""

_FORGET_UNITS_SQL = f"""
DELETE FROM stage_unit
WHERE stage = $1 AND unit_id IN (SELECT id FROM {_BATCH_VIEW})
"""

_DELETE_CHILD_NODES_SQL = f"""
DELETE FROM node
WHERE strpos(id, '#') > 0
  AND split_part(id, '#', 1) IN (SELECT id FROM {_BATCH_VIEW})
"""

_STALE_EVIDENCE_SOURCES_SQL = f"""
SELECT DISTINCT split_part(src_id, '#', 1) FROM evidence
WHERE status = '{model.EvidenceStatus.STALE.value}'
  AND kind <> '{model.EvidenceKind.HUMAN.value}' AND stage = $1
  AND split_part(dst_id, '#', 1) IN (SELECT id FROM {_BATCH_VIEW})
"""

_UPSERT_INVOCATION_PATHS_SQL = f"""
INSERT INTO invocation_path (path_id, entry_id, steps, metastore_key)
SELECT path_id, entry_id, steps, metastore_key
FROM {_BATCH_VIEW}
ON CONFLICT (path_id) DO UPDATE SET
  entry_id = excluded.entry_id,
  steps = excluded.steps,
  metastore_key = coalesce(excluded.metastore_key, metastore_key)
"""

_UPSERT_STAGE_UNITS_SQL = f"""
INSERT INTO stage_unit (run_id, stage, unit_id, content_hash, completed_at)
SELECT run_id, stage, unit_id, content_hash, completed_at
FROM {_BATCH_VIEW}
ON CONFLICT (run_id, unit_id) DO UPDATE SET
  content_hash = excluded.content_hash,
  completed_at = excluded.completed_at
"""

# Tie-breaks on `started_at` are described in `GraphStore.latest_stage_run`.
_LATEST_STAGE_RUN_SQL = """
SELECT run_id, stage, started_at, finished_at, extractor_version
FROM stage_run
WHERE stage = ? AND (finished_at IS NOT NULL OR NOT ?)
ORDER BY started_at DESC, finished_at IS NULL DESC, finished_at DESC,
  run_id DESC
LIMIT 1
"""

_LATEST_COMPLETED_UNITS_SQL = """
SELECT u.unit_id, u.content_hash, r.extractor_version
FROM stage_unit AS u JOIN stage_run AS r USING (run_id)
WHERE u.stage = ? AND (r.finished_at IS NOT NULL OR NOT ?)
QUALIFY row_number() OVER (
  PARTITION BY u.unit_id
  ORDER BY u.completed_at DESC, r.started_at DESC, r.run_id DESC
) = 1
"""

_LEVEL_RANK_CASES = " ".join(
    f"WHEN '{level.value}' THEN {level.rank}" for level in model.Level
)
_LEVEL_RANK_SQL = f"CASE level {_LEVEL_RANK_CASES} END"

# Order that puts the winning evidence of an edge group first: human evidence
# always wins, then the best level, then the newest row, then a stable
# tie-break on the ID.
_WINNER_ORDER_SQL = (
    f"CASE WHEN kind = '{model.EvidenceKind.HUMAN.value}' THEN 0 ELSE 1 END, "
    f"{_LEVEL_RANK_SQL}, created_at DESC, evidence_id"
)

_DERIVE_EDGES_SQL = f"""
INSERT INTO edge (src_id, dst_id, kind, path_id, level, evidence_ids, attrs)
SELECT
  src_id,
  dst_id,
  edge_kind,
  path_id,
  first(level ORDER BY {_WINNER_ORDER_SQL}),
  list(evidence_id ORDER BY evidence_id),
  first(payload ORDER BY {_WINNER_ORDER_SQL})
FROM evidence
WHERE status = '{model.EvidenceStatus.ACTIVE.value}'
GROUP BY src_id, dst_id, edge_kind, path_id
"""

_S0 = model.StageName.S0_SKELETON.value
_S2 = model.StageName.S2_STATIC_BINDING.value
_S4 = model.StageName.S4_DATASET_MATCHING.value
_ADF_NODE_KINDS_SQL = (
    f"'{model.NodeKind.ADF_PIPELINE.value}',"
    f" '{model.NodeKind.ADF_ACTIVITY.value}'"
)
# The S0 `adf:` units that hold a row of another reader version (NULL too).
_OLDER_ADF_UNITS_SQL = f"""
    SELECT unit_id FROM stage_unit
    WHERE stage = '{_S0}' AND starts_with(unit_id, 'adf:')
      AND content_hash IS DISTINCT FROM $1
"""
_DELETE_OLDER_ADF_UNITS_SQL = f"""
    DELETE FROM stage_unit
    WHERE stage = '{_S0}' AND unit_id IN ({_OLDER_ADF_UNITS_SQL})
    RETURNING unit_id
"""
_HAS_QUEUED_ROWS_SQL = f"SELECT EXISTS (SELECT 1 FROM {_OLDER_ADF_TABLE})"
# Adds to the purge table every S4 code and mount location (`ddl` and `mount`
# sources, any status): S4 may have built it from an older reader's value, and
# writes it again. A NULL owner keeps S2 completions out of the purge.
_ADD_PURGED_S4_LOCATIONS_SQL = f"""
    INSERT INTO {_OLDER_ADF_TABLE} (row_kind, row_key, owner)
    SELECT 'evidence', evidence_id, NULL FROM evidence
    WHERE stage = '{_S4}'
      AND edge_kind = '{model.EdgeKind.LOCATED_AT.value}'
      AND kind = '{model.EvidenceKind.LITERAL.value}'
"""
_TEMPLATES_WITH_CANDIDATES_SQL = f"""
    SELECT id FROM node
    WHERE kind = '{model.NodeKind.TEMPLATE.value}'
      AND json_exists(attrs, '$.candidates')
    ORDER BY id
"""
_DELETE_S4_UNITS_SQL = f"DELETE FROM stage_unit WHERE stage = '{_S4}'"
# Adds to the purge table the Datasets that S2 or S4 created and that purged
# evidence points at or from, e.g. a table named by a bound ADF value or the
# `path:` Dataset of a bound DDL `LOCATION`.
_ADD_PURGED_DATASETS_SQL = f"""
    INSERT INTO {_OLDER_ADF_TABLE} (row_kind, row_key, owner)
    WITH endpoint AS (
      SELECT unnest([e.src_id, e.dst_id]) AS id FROM evidence AS e
      WHERE e.evidence_id IN (
        SELECT row_key FROM {_OLDER_ADF_TABLE} WHERE row_kind = 'evidence'
      )
    )
    SELECT DISTINCT 'dataset', d.id, NULL FROM node AS d JOIN endpoint USING (id)
    WHERE d.kind = '{model.NodeKind.DATASET.value}'
      AND d.created_stage IN ('{_S2}', '{_S4}')
"""
# Deletes the S2 completions of every path from an entry of a purged owner. S2
# completes only an entry's own path, also when the evidence lies on a `%run`
# or `notebook.run` path below it, so a resumed S2 binds the whole chain again.
_DELETE_PURGED_PATH_UNITS_SQL = f"""
    DELETE FROM stage_unit
    WHERE stage = '{model.StageName.S2_STATIC_BINDING.value}' AND unit_id IN (
      SELECT path_id FROM invocation_path
      WHERE starts_with(entry_id, 'adf:')
        AND split_part(entry_id, '/pl:', 1) IN (
          SELECT owner FROM {_OLDER_ADF_TABLE} WHERE owner IS NOT NULL
        )
    )
"""
# Derived from evidence and Datasets; the end of the stage run rebuilds them.
_TABLE_GRAPH_TABLES = ("table_edge", "table_edge_via", "table_node")
_DELETE_PURGED_EVIDENCE_SQL = f"""
    DELETE FROM evidence WHERE evidence_id IN (
      SELECT row_key FROM {_OLDER_ADF_TABLE} WHERE row_kind = 'evidence'
    )
"""
# Run after `_DELETE_PURGED_EVIDENCE_SQL`: a Dataset that remaining evidence
# still names stays.
_DELETE_PURGED_NODES_SQL = f"""
    DELETE FROM node
    WHERE id IN (
        SELECT row_key FROM {_OLDER_ADF_TABLE} WHERE row_kind = 'node'
      )
      OR (id IN (
          SELECT row_key FROM {_OLDER_ADF_TABLE} WHERE row_kind = 'dataset'
        )
        AND NOT EXISTS (SELECT 1 FROM evidence AS e WHERE e.src_id = node.id)
        AND NOT EXISTS (SELECT 1 FROM evidence AS e WHERE e.dst_id = node.id))
"""

_INSERT_TABLE_EDGES_SQL = f"""
INSERT INTO table_edge (src_id, dst_id, level, kinds, referenced, flow_count)
SELECT src_id, dst_id, level, kinds, referenced, flow_count
FROM {_BATCH_VIEW}
ORDER BY src_id, dst_id
"""

STANDALONE_ENTRY = "standalone"
JOB_ENTRY = "job"
ADF_ENTRY = "adf_pipeline"
# The kind of the entry node of a path, aliased `en`: a job, an ADF pipeline, or
# a CodeUnit whose source is a DLT pipeline or a saved query, starts a
# referenced path; any other entry, or a missing node, a standalone one
# (`table_projection` derives `REFERENCED_ENTRY_SQL` from it).
ENTRY_KIND_SQL = f"""CASE
    WHEN en.kind = '{model.NodeKind.JOB.value}' THEN '{JOB_ENTRY}'
    WHEN en.kind = '{model.NodeKind.ADF_PIPELINE.value}' THEN '{ADF_ENTRY}'
    WHEN en.kind = '{model.NodeKind.CODE_UNIT.value}'
      AND json_extract_string(en.attrs, '$.source') = 'pipeline'
      THEN 'dlt_pipeline'
    WHEN en.kind = '{model.NodeKind.CODE_UNIT.value}'
      AND json_extract_string(en.attrs, '$.source') = 'query'
      THEN 'saved_query'
    ELSE '{STANDALONE_ENTRY}'
  END"""

# `entry_kind` is NULL if the path is not stored.
_INSERT_TABLE_EDGE_VIAS_SQL = f"""
INSERT INTO table_edge_via (
  src_id, dst_id, workspace_id, entry_kind, entry_id, job_id, task_id, unit_id,
  path_id, referenced, level, kinds, read_evidence_ids, write_evidence_ids
)
SELECT b.src_id, b.dst_id, u.workspace_id,
  CASE WHEN b.entry_id IS NOT NULL THEN {ENTRY_KIND_SQL} END,
  b.entry_id, b.job_id, b.task_id, b.unit_id, b.path_id, b.referenced,
  b.level, b.kinds, b.read_evidence_ids, b.write_evidence_ids
FROM {_BATCH_VIEW} AS b
LEFT JOIN node AS u ON u.id = b.unit_id
LEFT JOIN node AS en ON en.id = b.entry_id
ORDER BY b.src_id, b.dst_id, b.unit_id, b.path_id NULLS FIRST
"""

_INSERT_TABLE_NODES_SQL = f"""
INSERT INTO table_node (dataset_id, reader_count, writer_count, referenced)
SELECT dataset_id, reader_count, writer_count, referenced
FROM {_BATCH_VIEW}
ORDER BY dataset_id
"""


def utc_now() -> datetime.datetime:
  """The default `Clock`: the current time in UTC."""
  return datetime.datetime.now(datetime.timezone.utc)


def older_adf_owners_sql(table_ref: str) -> str:
  """Returns SQL listing the ADF rows of owners without a current-reader unit.

  Each ADF row has one owner, the unit `adf:<factory>` of its factory: an ADF
  pipeline or activity node by its ID up to `/pl:`, a derived DLT unit
  (`id_derived`) by its `adf_factory` attr, and non-human evidence by the
  `adf:` entry of its path, else by its `src_id`'s owner. An owner is current
  when it has S0 `stage_unit` rows and each has `content_hash` `$1`, the reader
  version; else (no row, or a row with NULL or another version) it is older.
  Human evidence is never listed. S4 locations have no owner: the purge of an
  owner's rows deletes them too.

  Args:
    table_ref: How the query reads each table, with `{table}` in place of its
      name, e.g. `{table}` or `g.{table}`.

  Returns:
    A query with parameter `$1` that yields `(row_kind, row_key, owner)`:
    `evidence` rows keyed by `evidence_id` and `node` rows keyed by `id`.
  """
  evidence, node, stage_unit, path = (
      table_ref.replace("{table}", table)
      for table in ("evidence", "node", "stage_unit", "invocation_path")
  )
  return f"""
      WITH node_owner AS (
        SELECT id, CASE WHEN kind IN ({_ADF_NODE_KINDS_SQL})
            THEN split_part(id, '/pl:', 1)
            ELSE 'adf:' || json_extract_string(attrs, '$.adf_factory')
          END AS owner
        FROM {node}
        WHERE kind IN ({_ADF_NODE_KINDS_SQL})
          OR (kind = '{model.NodeKind.CODE_UNIT.value}'
            AND json_extract_string(attrs, '$.id_derived') = 'true'
            AND json_extract_string(attrs, '$.adf_factory') IS NOT NULL)
      ), evidence_owner AS (
        SELECT e.evidence_id, coalesce(
            if(starts_with(p.entry_id, 'adf:'),
              split_part(p.entry_id, '/pl:', 1), NULL),
            if(starts_with(e.src_id, 'adf:'),
              split_part(e.src_id, '/pl:', 1), NULL),
            n.owner) AS owner
        FROM {evidence} AS e
        LEFT JOIN {path} AS p ON p.path_id = e.path_id
        LEFT JOIN node_owner AS n ON n.id = split_part(e.src_id, '#', 1)
        WHERE e.kind <> '{model.EvidenceKind.HUMAN.value}'
      ), owned AS (
        SELECT 'evidence' AS row_kind, evidence_id AS row_key, owner
        FROM evidence_owner WHERE owner IS NOT NULL
        UNION ALL
        SELECT 'node', id, owner FROM node_owner
      )
      SELECT row_kind, row_key, owner FROM owned
      WHERE owner NOT IN (
        SELECT unit_id FROM {stage_unit}
        WHERE stage = '{_S0}' AND unit_id IS NOT NULL
        GROUP BY unit_id
        HAVING bool_and(content_hash IS NOT DISTINCT FROM $1)
      )
      ORDER BY owner, row_kind, row_key
  """


def has_older_adf_rows(
    conn: duckdb.DuckDBPyConnection, reader_version: str
) -> bool:
  """Returns whether `GraphStore.purge_older_adf_rows` would delete a row.

  Args:
    conn: A connection to the store; read-only is enough.
    reader_version: The current `adf_dump.READER_VERSION`.
  """
  owners_sql = older_adf_owners_sql("{table}")
  rows = conn.execute(
      f"SELECT EXISTS ({owners_sql}) OR EXISTS ({_OLDER_ADF_UNITS_SQL})",
      [reader_version],
  ).fetchall()
  return bool(rows[0][0])


@dataclasses.dataclass(frozen=True)
class AdfPurge:
  """What `GraphStore.purge_older_adf_rows` deleted.

  Attributes:
    evidence_deleted: The number of evidence rows deleted, S4 locations
      included.
    units: The `adf:<factory>` units whose S0 completions were deleted.
    nodes_deleted: The number of ADF, derived DLT unit and Dataset nodes
      deleted, S4 Datasets included.
  """

  evidence_deleted: int
  units: frozenset[str]
  nodes_deleted: int

  @property
  def deleted_any(self) -> bool:
    """Whether the purge deleted any row."""
    return bool(self.evidence_deleted or self.units or self.nodes_deleted)


def _without_lone_surrogates(value: object) -> object:
  """Returns `value` with each lone surrogate in its strings made U+FFFD.

  Recurses through mappings (keys and values), lists and tuples; a valid
  surrogate pair becomes the one code point it encodes.

  Args:
    value: A JSON-serializable value.
  """
  if isinstance(value, str):
    return value.encode("utf-16", "surrogatepass").decode("utf-16", "replace")
  if isinstance(value, Mapping):
    return {
        _without_lone_surrogates(k): _without_lone_surrogates(v)
        for k, v in value.items()
    }
  if isinstance(value, (list, tuple)):
    return [_without_lone_surrogates(item) for item in value]
  return value


def _to_json(value: Mapping[str, object]) -> str:
  """Returns `value` as JSON text that DuckDB accepts.

  DuckDB's JSON cast rejects lone UTF-16 surrogates (U+D800 to U+DFFF), which a
  Python string can hold (e.g. a regex literal in parsed code), so they are
  replaced with U+FFFD; other strings are written unchanged.

  Args:
    value: A JSON-serializable mapping.
  """
  text = json.dumps(value, sort_keys=True)
  if _SURROGATE_ESCAPE.search(text) is None:
    return text
  return json.dumps(_without_lone_surrogates(value), sort_keys=True)


def _first_not_none(*values: str | None) -> str | None:
  return next((value for value in values if value is not None), None)


def _kind_mismatch_error(
    node_id: str, stored_kind: str, new_kind: str
) -> ValueError:
  return ValueError(
      f"Node {node_id!r} has kind {stored_kind!r}, got {new_kind!r}; a node's"
      " kind never changes"
  )


def _compose_attr_patches(
    earlier: Mapping[str, object], later: Mapping[str, object]
) -> dict[str, object] | None:
  """Composes two RFC 7396 merge patches into one, if that is exact.

  Applying the result must equal applying `earlier` and then `later` to any
  stored value. That fails only when `earlier` sets a key to a non-object
  (including None, a deletion) and `later` patches that key with an object:
  applied in sequence, `later` starts from `{}`, whereas the composed patch
  would merge into the stored object.

  Args:
    earlier: The patch applied first.
    later: The patch applied second.

  Returns:
    The composed patch, or None if no single patch is exactly equivalent.
  """
  composed = dict(earlier)
  for key, value in later.items():
    if key in composed and isinstance(value, Mapping):
      previous = composed[key]
      if not isinstance(previous, Mapping):
        return None
      nested = _compose_attr_patches(previous, value)
      if nested is None:
        return None
      composed[key] = nested
    else:
      composed[key] = value
  return composed


def _merge_batch_duplicate(
    earlier: model.Node, later: model.Node
) -> model.Node | None:
  """Merges two batch entries with one ID as successive upserts would.

  Args:
    earlier: The entry that comes first in the batch.
    later: The entry that comes next, with the same ID.

  Returns:
    One entry equivalent to upserting `earlier` and then `later`, or None if
    their attrs cannot be merged exactly.

  Raises:
    ValueError: If the entries have different kinds.
  """
  if later.kind != earlier.kind:
    raise _kind_mismatch_error(earlier.id, earlier.kind.value, later.kind.value)
  attrs = _compose_attr_patches(earlier.attrs, later.attrs)
  if attrs is None:
    return None
  return dataclasses.replace(
      earlier,
      workspace_id=_first_not_none(earlier.workspace_id, later.workspace_id),
      name=_first_not_none(later.name, earlier.name),
      attrs=attrs,
      content_hash=_first_not_none(later.content_hash, earlier.content_hash),
  )


def _split_into_rounds(batch: Iterable[model.Node]) -> list[list[model.Node]]:
  """Merges entries that share a node ID, then splits the rest into rounds.

  Entries with one ID are merged client-side exactly as successive upserts
  would merge them, so a batch that repeats IDs usually needs one round.
  When two entries' attrs cannot be merged exactly (see
  `_compose_attr_patches`), the later entry is kept apart instead. Round `k`
  holds the `k`-th remaining entry of every ID. One SQL upsert may touch a
  row only once, so running the rounds one after another applies the batch
  exactly as separate upserts would.

  Args:
    batch: Nodes to write.

  Returns:
    The rounds; empty if `batch` is empty.

  Raises:
    ValueError: If entries with one ID have different kinds.
  """
  entries_by_id: dict[str, list[model.Node]] = {}
  for node in batch:
    entries = entries_by_id.setdefault(node.id, [])
    if entries:
      merged = _merge_batch_duplicate(entries[-1], node)
      if merged is not None:
        entries[-1] = merged
        continue
    entries.append(node)
  rounds: list[list[model.Node]] = []
  for entries in entries_by_id.values():
    for index, node in enumerate(entries):
      if index == len(rounds):
        rounds.append([])
      rounds[index].append(node)
  return rounds


def _merge_duplicate_paths(
    batch: Iterable[model.InvocationPath],
) -> list[model.InvocationPath]:
  """Merges paths that share an ID; a later None metastore_key keeps the old."""
  merged: dict[str, model.InvocationPath] = {}
  for path in batch:
    earlier = merged.get(path.path_id)
    if earlier is not None and path.metastore_key is None:
      merged[path.path_id] = dataclasses.replace(
          path, metastore_key=earlier.metastore_key
      )
    else:
      merged[path.path_id] = path
  return list(merged.values())


def _nodes_to_arrow(
    nodes: Sequence[model.Node], updated_at: datetime.datetime
) -> pa.Table:
  return pa.Table.from_pydict(
      {
          "id": [node.id for node in nodes],
          "kind": [node.kind.value for node in nodes],
          "workspace_id": [node.workspace_id for node in nodes],
          "name": [node.name for node in nodes],
          "attrs": [_to_json(node.attrs) for node in nodes],
          "content_hash": [node.content_hash for node in nodes],
          "created_stage": [node.created_stage for node in nodes],
          "updated_at": [updated_at] * len(nodes),
      },
      schema=_NODE_ARROW_SCHEMA,
  )


def _key_by_evidence_id(
    batch: Iterable[model.Evidence],
) -> dict[str, model.Evidence]:
  """Keys evidence by its explicit or computed ID; the first duplicate wins."""
  rows_by_id: dict[str, model.Evidence] = {}
  for evidence in batch:
    rows_by_id.setdefault(
        evidence.evidence_id or ids.evidence_id(evidence), evidence
    )
  return rows_by_id


def _evidence_to_arrow(
    rows_by_id: Mapping[str, model.Evidence], created_at: datetime.datetime
) -> pa.Table:
  rows = list(rows_by_id.values())
  return pa.Table.from_pydict(
      {
          "evidence_id": list(rows_by_id),
          "edge_kind": [row.edge_kind.value for row in rows],
          "src_id": [row.src_id for row in rows],
          "dst_id": [row.dst_id for row in rows],
          "path_id": [row.path_id for row in rows],
          "kind": [row.kind.value for row in rows],
          "level": [row.level.value for row in rows],
          "stage": [row.stage for row in rows],
          "extractor_version": [row.extractor_version for row in rows],
          "file": [row.file for row in rows],
          "cell": [row.cell for row in rows],
          "line": [row.line for row in rows],
          "run_id": [row.run_id for row in rows],
          "prompt_version": [row.prompt_version for row in rows],
          "payload": [_to_json(row.payload) for row in rows],
          "status": [row.status.value for row in rows],
          "created_at": [created_at] * len(rows),
          "stage_run_id": [row.stage_run_id for row in rows],
      },
      schema=_EVIDENCE_ARROW_SCHEMA,
  )


def _invocation_paths_to_arrow(
    paths: Sequence[model.InvocationPath],
) -> pa.Table:
  return pa.Table.from_pydict(
      {
          "path_id": [path.path_id for path in paths],
          "entry_id": [path.entry_id for path in paths],
          "steps": [list(path.steps) for path in paths],
          "metastore_key": [path.metastore_key for path in paths],
      },
      schema=_INVOCATION_PATH_ARROW_SCHEMA,
  )


def _ids_to_arrow(node_ids: Iterable[str]) -> pa.Table | None:
  """Returns distinct `node_ids` as a one-column table, or None if empty."""
  unique_ids = list(dict.fromkeys(node_ids))
  return pa.table({"id": pa.array(unique_ids, _STRING)}) if unique_ids else None


def _stage_units_to_arrow(
    run_id: str,
    stage: str,
    hashes_by_unit: Mapping[str, str | None],
    completed_at: datetime.datetime,
) -> pa.Table:
  count = len(hashes_by_unit)
  return pa.Table.from_pydict(
      {
          "run_id": [run_id] * count,
          "stage": [stage] * count,
          "unit_id": list(hashes_by_unit),
          "content_hash": list(hashes_by_unit.values()),
          "completed_at": [completed_at] * count,
      },
      schema=_STAGE_UNIT_ARROW_SCHEMA,
  )


def _validate_stage_name(stage: str) -> None:
  """Raises ValueError unless `stage` is one safe path segment."""
  if not _STAGE_NAME.fullmatch(stage) or stage in _RESERVED_STAGE_NAMES:
    raise ValueError(
        f"Stage name must match {_STAGE_NAME.pattern} and not be '.' or '..',"
        f" got {stage!r}"
    )


def _sql_string_literal(text: str) -> str:
  """Quotes `text` as a SQL string literal, for statements without params."""
  escaped = text.replace("'", "''")
  return f"'{escaped}'"


class GraphStore:
  """A lineage graph held in one DuckDB file, with Parquet snapshots.

  The store is single-writer: open at most one `GraphStore` per file at a
  time. The `edge` table is derived; only `derive_edges` writes to it. The
  table graph is derived too; only `replace_table_graph` writes to it.
  """

  def __init__(
      self,
      db_path: str | os.PathLike[str],
      snapshot_root: str | os.PathLike[str],
      *,
      clock: Clock = utc_now,
  ):
    """Opens or creates the store and its tables.

    Args:
      db_path: DuckDB database file, or `:memory:` for an in-memory store.
      snapshot_root: Directory under which `snapshot` writes one subdirectory
        per stage.
      clock: Returns the current time; used for `updated_at`, `created_at` and
        stage-run timestamps.

    Raises:
      ValueError: If the file was written with a newer schema version.
    """
    self._conn = duckdb.connect(os.fspath(db_path))
    self._snapshot_root = pathlib.Path(snapshot_root)
    self._clock = clock
    try:
      # TIMESTAMPTZ values come back in the session time zone. With the ICU
      # extension it defaults to the host's zone; without ICU (as in some
      # DuckDB builds) there is no such setting and it is always UTC.
      with contextlib.suppress(duckdb.CatalogException):
        self._conn.execute("SET TimeZone = 'UTC'")
      with self._transaction():
        self._migrate(db_path)
        for statement in schema.DDL:
          self._conn.execute(statement)
    except BaseException:
      self._conn.close()
      raise

  def _migrate(self, db_path: str | os.PathLike[str]) -> None:
    """Records the schema version of a new store and upgrades an older one.

    Args:
      db_path: The store's database file, for the error message.

    Raises:
      ValueError: If the file was written with a newer schema version.
    """
    self._conn.execute(_META_DDL)
    rows = self._conn.execute(
        "SELECT schema_version FROM store_meta"
    ).fetchall()
    if not rows:
      self._conn.execute("INSERT INTO store_meta VALUES (?)", [SCHEMA_VERSION])
      return
    ((version,),) = rows
    if version > SCHEMA_VERSION:
      raise ValueError(
          f"{os.fspath(db_path)} has schema version {version}, newer than"
          f" {SCHEMA_VERSION} of this build"
      )
    for migration in MIGRATIONS[version - 1 : SCHEMA_VERSION - 1]:
      migration(self._conn)
    if version < SCHEMA_VERSION:
      self._conn.execute(
          "UPDATE store_meta SET schema_version = ?", [SCHEMA_VERSION]
      )

  @property
  def connection(self) -> duckdb.DuckDBPyConnection:
    """The underlying connection, for read queries only."""
    return self._conn

  def close(self) -> None:
    """Closes the connection; the store cannot be used afterwards."""
    self._conn.close()

  def __enter__(self) -> "GraphStore":
    return self

  def __exit__(
      self,
      exc_type: type[BaseException] | None,
      exc_value: BaseException | None,
      traceback: types.TracebackType | None,
  ) -> None:
    self.close()

  @contextlib.contextmanager
  def _transaction(self) -> Iterator[None]:
    """Runs the body in one transaction, rolling back on any exception.

    A failed commit is rolled back too, so the connection never stays inside
    a transaction and later `begin` calls keep working.
    """
    self._conn.begin()
    try:
      yield
      self._conn.commit()
    except BaseException:
      # A commit that failed may already have ended the transaction.
      with contextlib.suppress(duckdb.TransactionException):
        self._conn.rollback()
      raise

  def _run_on_batch(
      self, batch: pa.Table, sql: str, params: Sequence[object] = ()
  ) -> int:
    """Runs `sql` over `batch` registered as a view; returns the row count."""
    self._conn.register(_BATCH_VIEW, batch)
    try:
      ((count,),) = self._conn.execute(sql, params).fetchall()
    finally:
      self._conn.unregister(_BATCH_VIEW)
    return count

  def _merge_nodes(self, nodes: pa.Table) -> None:
    """Writes `nodes`, merged into the stored nodes, in the open transaction.

    Merged rows replace the stored ones by DELETE and INSERT rather than
    UPDATE: repeatedly updating the same nodes crashed DuckDB 1.4.4 (some
    builds) with SIGSEGV.

    Args:
      nodes: Rows with distinct IDs, in `_NODE_ARROW_SCHEMA`.
    """
    self._conn.register(_BATCH_VIEW, nodes)
    try:
      self._conn.execute(
          f"CREATE OR REPLACE TEMP TABLE {_MERGED_TABLE} AS {_MERGED_NODES_SQL}"
      )
    finally:
      self._conn.unregister(_BATCH_VIEW)
    self._conn.execute(
        f"DELETE FROM node WHERE id IN (SELECT id FROM {_MERGED_TABLE})"
    )
    self._conn.execute(f"INSERT INTO node BY NAME FROM {_MERGED_TABLE}")
    self._conn.execute(f"DROP TABLE {_MERGED_TABLE}")

  def _check_kinds_unchanged(self, nodes: pa.Table) -> None:
    """Raises ValueError if a node in `nodes` is stored with another kind."""
    self._conn.register(_BATCH_VIEW, nodes)
    try:
      # Fully consumed before the view goes away.
      mismatches = self._conn.execute(_KIND_MISMATCH_SQL).fetchall()
    finally:
      self._conn.unregister(_BATCH_VIEW)
    if mismatches:
      raise _kind_mismatch_error(*mismatches[0])

  def upsert_nodes(self, batch: Iterable[model.Node]) -> int:
    """Inserts nodes, merging into existing nodes with the same ID.

    `attrs` is merge-patched (RFC 7396) onto the stored value, or onto `{}`
    for a new node, so a None value removes its key rather than being stored
    as JSON null. On a merge, `kind` must match the stored kind (node IDs
    already encode it), `created_stage` and a stored `workspace_id` are kept
    (node IDs already encode the workspace), other fields are replaced only
    by non-None values, and `updated_at` is set to now. Entries of one batch
    that share an ID are applied in batch order, exactly as separate upserts
    would be: they are merged client-side, and only entries whose attrs
    cannot be merged exactly are split into further rounds of distinct IDs.
    Each round's entries are merged with the stored nodes and written back,
    all in one transaction.

    Args:
      batch: Nodes to write.

    Returns:
      The number of distinct nodes written.

    Raises:
      ValueError: If a node's kind differs from its stored kind or from that
        of another entry with the same ID; nothing is written.
    """
    with self._transaction():
      return self._write_nodes(batch)

  def _write_nodes(self, batch: Iterable[model.Node]) -> int:
    """Upserts nodes in the caller's transaction; see `upsert_nodes`."""
    rounds = _split_into_rounds(batch)
    if not rounds:
      return 0
    updated_at = self._clock()
    for nodes in rounds:
      nodes_table = _nodes_to_arrow(nodes, updated_at)
      self._check_kinds_unchanged(nodes_table)
      self._merge_nodes(nodes_table)
    return len(rounds[0])

  def add_evidence(self, batch: Iterable[model.Evidence]) -> int:
    """Adds evidence, keyed by its explicit or computed ID.

    A missing ID is filled with `ids.evidence_id`, which hashes the
    observation, so adding it again changes nothing, except that active
    evidence reactivates a stale stored copy (and records its
    `stage_run_id`). An explicit `evidence_id` names the observation instead,
    e.g. a human answer: adding it again replaces the stored copy's kind,
    level, payload, file, cell, line, run, prompt version, status,
    `created_at` and `stage_run_id`. Within a batch the first entry with an
    ID wins.

    Args:
      batch: Evidence to add.

    Returns:
      The number of rows inserted, reactivated or replaced.

    Raises:
      TypeError: If a payload is not JSON-serializable.
    """
    with self._transaction():
      return self._write_evidence(batch)

  def _write_evidence(self, batch: Iterable[model.Evidence]) -> int:
    """Appends evidence in the caller's transaction; see `add_evidence`."""
    rows_by_id = _key_by_evidence_id(batch)
    created_at = self._clock()
    computed = {i: row for i, row in rows_by_id.items() if not row.evidence_id}
    explicit = {i: row for i, row in rows_by_id.items() if row.evidence_id}
    writes = [
        (_evidence_to_arrow(rows, created_at), sql)
        for rows, sql in (
            (computed, _ADD_COMPUTED_EVIDENCE_SQL),
            (explicit, _ADD_EXPLICIT_EVIDENCE_SQL),
        )
        if rows
    ]
    if not writes:
      return 0
    return sum(self._run_on_batch(table, sql) for table, sql in writes)

  def mark_evidence_stale(
      self,
      node_ids: Iterable[str],
      *,
      stages: Iterable[str] | None = None,
      match_dst: bool = True,
  ) -> int:
    """Marks the active, non-human evidence of `node_ids` stale.

    Evidence belongs to a node when its `src_id` (or, with `match_dst`, its
    `dst_id`) is the node or one of its templates or params (`<id>#...`).
    Stale evidence no longer supports edges; adding it again reactivates it.

    Args:
      node_ids: Nodes whose evidence to mark, e.g. deleted code units.
      stages: Only mark evidence produced by these stages; None for all.
      match_dst: Whether evidence that only points at a node is marked too.

    Returns:
      The number of rows marked stale.
    """
    if (ids_table := _ids_to_arrow(node_ids)) is None:
      return 0
    stage_list = None if stages is None else list(stages)
    with self._transaction():
      return self._run_on_batch(
          ids_table, _MARK_EVIDENCE_STALE_SQL, [stage_list, match_dst]
      )

  def forget_completed_units(self, stage: str, unit_ids: Iterable[str]) -> int:
    """Deletes `stage`'s completions of `unit_ids` in every run.

    Args:
      stage: Name of the stage.
      unit_ids: Units whose completions to delete.

    Returns:
      The number of `stage_unit` rows deleted, one per run per unit.
    """
    if (ids_table := _ids_to_arrow(unit_ids)) is None:
      return 0
    with self._transaction():
      return self._run_on_batch(ids_table, _FORGET_UNITS_SQL, [stage])

  def delete_child_nodes(self, unit_ids: Iterable[str]) -> int:
    """Deletes the `#`-suffixed child nodes (Templates, Params) of `unit_ids`.

    Args:
      unit_ids: Owner CodeUnit IDs whose `<id>#<suffix>` nodes to delete.

    Returns:
      The number of `node` rows deleted.
    """
    if (ids_table := _ids_to_arrow(unit_ids)) is None:
      return 0
    with self._transaction():
      return self._run_on_batch(ids_table, _DELETE_CHILD_NODES_SQL)

  def stale_evidence_sources(
      self, stage: str, node_ids: Iterable[str]
  ) -> set[str]:
    """Returns the owners of `stage`'s stale evidence pointing at `node_ids`.

    Args:
      stage: Name of the stage that produced the evidence.
      node_ids: Nodes the evidence points at.

    Returns:
      Owners (`src_id` up to any `#`) of stale non-human rows pointing there.
    """
    if (ids_table := _ids_to_arrow(node_ids)) is None:
      return set()
    self._conn.register(_BATCH_VIEW, ids_table)
    try:
      rows = self._conn.execute(_STALE_EVIDENCE_SOURCES_SQL, [stage]).fetchall()
    finally:
      self._conn.unregister(_BATCH_VIEW)
    return {source for (source,) in rows}

  def content_hashes(self, kind: model.NodeKind) -> dict[str, str | None]:
    """Returns the `content_hash` of every node of `kind`, keyed by node ID."""
    rows = self._conn.execute(
        "SELECT id, content_hash FROM node WHERE kind = ?", [kind.value]
    ).fetchall()
    return dict(rows)

  def upsert_invocation_paths(
      self, batch: Iterable[model.InvocationPath]
  ) -> int:
    """Inserts invocation paths, replacing paths with the same ID.

    A None `metastore_key` does not overwrite a stored one. Entries of one
    batch that share an ID are merged in batch order first, the same way.

    Args:
      batch: Invocation paths to write.

    Returns:
      The number of distinct paths written.
    """
    with self._transaction():
      return self._write_paths(batch)

  def _write_paths(self, batch: Iterable[model.InvocationPath]) -> int:
    """Upserts paths in the open transaction; see `upsert_invocation_paths`."""
    paths = _merge_duplicate_paths(batch)
    if not paths:
      return 0
    self._run_on_batch(
        _invocation_paths_to_arrow(paths), _UPSERT_INVOCATION_PATHS_SQL
    )
    return len(paths)

  def write_unit_batch(
      self,
      run_id: str,
      units: Iterable[model.CompletedUnit],
      *,
      nodes: Iterable[model.Node] = (),
      evidence: Iterable[model.Evidence] = (),
      paths: Iterable[model.InvocationPath] = (),
  ) -> None:
    """Writes one batch of a stage run and marks its units completed.

    Nodes, evidence and paths are written as by `upsert_nodes`,
    `add_evidence` and `upsert_invocation_paths` (evidence without a
    `stage_run_id` gets `run_id`), then each unit is recorded
    in `stage_unit` under the run's stage, all in one transaction: a unit is
    completed exactly when its batch is stored, so a resumed run can skip it.
    A unit ID repeated in this run or in `units` keeps its last content hash.

    Args:
      run_id: ID returned by `start_stage_run`.
      units: Units this batch completes.
      nodes: Nodes to upsert.
      evidence: Evidence to append.
      paths: Invocation paths to upsert.

    Raises:
      KeyError: If no run with `run_id` exists; nothing is written.
      TypeError: If an evidence payload is not JSON-serializable; nothing is
        written.
    """
    with self._transaction():
      stage = self._stage_of_run(run_id)
      self._write_nodes(nodes)
      self._write_evidence(
          dataclasses.replace(row, stage_run_id=row.stage_run_id or run_id)
          for row in evidence
      )
      self._write_paths(paths)
      hashes_by_unit = {unit.unit_id: unit.content_hash for unit in units}
      if hashes_by_unit:
        units_table = _stage_units_to_arrow(
            run_id, stage, hashes_by_unit, self._clock()
        )
        self._run_on_batch(units_table, _UPSERT_STAGE_UNITS_SQL)

  def _stage_of_run(self, run_id: str) -> str:
    """Returns the stage of run `run_id`; raises KeyError if it is unknown."""
    rows = self._conn.execute(
        "SELECT stage FROM stage_run WHERE run_id = ?", [run_id]
    ).fetchall()
    if not rows:
      raise KeyError(f"No stage run with ID {run_id!r}")
    return rows[0][0]

  def completed_units(self, run_id: str) -> dict[str, str | None]:
    """Returns the units completed by one stage run.

    Args:
      run_id: ID returned by `start_stage_run`.

    Returns:
      The `content_hash` of each unit the run completed, keyed by unit ID;
      empty if the run completed no units or does not exist.
    """
    rows = self._conn.execute(
        "SELECT unit_id, content_hash FROM stage_unit WHERE run_id = ?"
        " ORDER BY unit_id",
        [run_id],
    ).fetchall()
    return dict(rows)

  def latest_completed_units(
      self, stage: str, *, finished_only: bool = False
  ) -> dict[str, tuple[str | None, str]]:
    """Returns the newest completion of every unit by any run of `stage`.

    Finished and unfinished runs both count unless `finished_only`. The newest
    completion is the one with the latest completion time; ties go to the
    later-started run, then to the highest run ID.

    Args:
      stage: Name of the stage.
      finished_only: Whether to consider only finished runs.

    Returns:
      Per unit ID, the `(content_hash, extractor_version)` of its newest
      completion, the version being that of the completing run; empty if no
      run of `stage` completed a unit.
    """
    rows = self._conn.execute(
        _LATEST_COMPLETED_UNITS_SQL, [stage, finished_only]
    ).fetchall()
    return {
        unit_id: (content_hash, extractor_version)
        for unit_id, content_hash, extractor_version in rows
    }

  def latest_stage_run(
      self, stage: str, *, finished_only: bool = False
  ) -> model.StageRun | None:
    """Returns the most recently started run of `stage`.

    Among runs started at the same time, an unfinished run comes first, then
    the one that finished last; remaining ties go to the highest run ID.

    Args:
      stage: Name of the stage.
      finished_only: Whether to consider only finished runs.

    Returns:
      The newest matching run, or None if `stage` has no matching run.
    """
    rows = self._conn.execute(
        _LATEST_STAGE_RUN_SQL, [stage, finished_only]
    ).fetchall()
    if not rows:
      return None
    run_id, stage_name, started_at, finished_at, extractor_version = rows[0]
    return model.StageRun(
        run_id=run_id,
        stage=stage_name,
        started_at=started_at,
        finished_at=finished_at,
        extractor_version=extractor_version,
    )

  def start_stage_run(self, stage: str, extractor_version: str) -> str:
    """Records the start of a stage run.

    Args:
      stage: Name of the stage.
      extractor_version: Version of the stage's extractor.

    Returns:
      The new run ID, to pass to `finish_stage_run`.
    """
    run_id = str(uuid.uuid4())
    self._conn.execute(
        "INSERT INTO stage_run (run_id, stage, started_at, extractor_version)"
        " VALUES (?, ?, ?, ?)",
        [run_id, stage, self._clock(), extractor_version],
    )
    return run_id

  def finish_stage_run(
      self, run_id: str, counts: Mapping[str, int] | None = None
  ) -> None:
    """Records the end of a stage run.

    Args:
      run_id: ID returned by `start_stage_run`.
      counts: Counts to store with the run, or None to store the row count of
        every table.

    Raises:
      KeyError: If no run with `run_id` exists.
    """
    if counts is None:
      counts = self.table_row_counts()
    updated = self._conn.execute(
        "UPDATE stage_run SET finished_at = ?, counts = CAST(? AS JSON)"
        " WHERE run_id = ? RETURNING run_id",
        [self._clock(), _to_json(counts), run_id],
    ).fetchall()
    if not updated:
      raise KeyError(f"No stage run with ID {run_id!r}")

  def table_row_counts(self) -> dict[str, int]:
    """Returns the number of rows in every table, keyed by table name."""
    return {
        table: (
            self._conn.execute(f"SELECT count(*) FROM {table}").fetchall()[0][0]
        )
        for table in schema.TABLES
    }

  def purge_older_adf_rows(self, reader_version: str) -> AdfPurge:
    """Deletes the ADF rows that an older ADF dump reader wrote.

    In one transaction: the evidence and nodes that `older_adf_owners_sql`
    lists and, if it lists any, S4's code and mount locations and template
    candidates (see `_purge_s4_outputs`), the Datasets that S2 or S4 created
    and that only deleted evidence named, the S2 completions of the paths
    from those owners' entries, every S0 completion of an `adf:` unit with a
    completion whose `content_hash` is not `reader_version` (NULL included),
    then, if anything was deleted, every edge, re-derived from the remaining
    evidence as by `derive_edges`, and the table graph, emptied until a stage
    run rebuilds it, and the stage snapshots (see `_delete_snapshots`).

    Args:
      reader_version: The current `adf_dump.READER_VERSION`.

    Returns:
      What was deleted.
    """
    owners_sql = older_adf_owners_sql("{table}")
    with self._transaction():
      self._conn.execute(
          f"CREATE OR REPLACE TEMP TABLE {_OLDER_ADF_TABLE} AS {owners_sql}",
          [reader_version],
      )
      rows = self._conn.execute(_HAS_QUEUED_ROWS_SQL).fetchall()
      if rows[0][0]:
        self._purge_s4_outputs()
      self._conn.execute(_ADD_PURGED_DATASETS_SQL)
      ((evidence_deleted,),) = self._conn.execute(
          _DELETE_PURGED_EVIDENCE_SQL
      ).fetchall()
      ((nodes_deleted,),) = self._conn.execute(
          _DELETE_PURGED_NODES_SQL
      ).fetchall()
      self._conn.execute(_DELETE_PURGED_PATH_UNITS_SQL)
      self._conn.execute(f"DROP TABLE {_OLDER_ADF_TABLE}")
      units = self._conn.execute(
          _DELETE_OLDER_ADF_UNITS_SQL, [reader_version]
      ).fetchall()
      purge = AdfPurge(
          evidence_deleted=evidence_deleted,
          units=frozenset(unit_id for (unit_id,) in units),
          nodes_deleted=nodes_deleted,
      )
      if purge.deleted_any:
        self._conn.execute("DELETE FROM edge")
        self._conn.execute(_DERIVE_EDGES_SQL)
        for table in _TABLE_GRAPH_TABLES:
          self._conn.execute(f"DELETE FROM {table}")
        # Before the commit: if it fails, the next S0 purges and retries it.
        self._delete_snapshots()
    return purge

  def _purge_s4_outputs(self) -> None:
    """Queues S4's literal `LOCATED_AT` rows and drops its derived state.

    In the purge's transaction: adds every S4 code and mount location to the
    purge table, drops each Template's `candidates` attr and deletes every S4
    completion, so S4 writes them again from the current reader's values.
    """
    self._conn.execute(_ADD_PURGED_S4_LOCATIONS_SQL)
    templates = self._conn.execute(_TEMPLATES_WITH_CANDIDATES_SQL).fetchall()
    self._write_nodes(
        model.Node(
            id=template_id,
            kind=model.NodeKind.TEMPLATE,
            created_stage=_S4,
            attrs={"candidates": None},  # None drops the key.
        )
        for (template_id,) in templates
    )
    self._conn.execute(_DELETE_S4_UNITS_SQL)

  def _delete_snapshots(self) -> None:
    """Deletes the files `snapshot` writes, and each stage folder it empties.

    A symlink, as `snapshot_root`, a stage folder or a file, is never followed
    or deleted, and other files stay, with their folder.
    """
    root = self._snapshot_root
    if root.is_symlink() or not root.is_dir():
      return
    for stage_dir in sorted(root.iterdir()):
      if stage_dir.is_symlink() or not stage_dir.is_dir():
        continue
      removed = False
      for table in schema.TABLES:
        snapshot_file = stage_dir / f"{table}.parquet"
        if not snapshot_file.is_symlink() and snapshot_file.is_file():
          snapshot_file.unlink()
          removed = True
      if removed and not any(stage_dir.iterdir()):
        stage_dir.rmdir()

  def derive_edges(self) -> int:
    """Rebuilds the `edge` table from active evidence.

    Evidence is grouped by (src_id, dst_id, edge_kind, path_id), where a
    None `path_id` forms its own group. Each group becomes one edge whose
    `evidence_ids` lists all its rows, sorted. The edge's level and attrs
    come from the winning row: human evidence first, then the best level
    (A > B > C > D > U), then the newest row, then the lowest
    `evidence_id`. Stale evidence is ignored.

    Returns:
      The number of edges.
    """
    with self._transaction():
      self._conn.execute("DELETE FROM edge")
      ((count,),) = self._conn.execute(_DERIVE_EDGES_SQL).fetchall()
    return count

  def replace_table_graph(
      self, *, edges: pa.Table, vias: pa.Table, nodes: pa.Table
  ) -> dict[str, int]:
    """Rebuilds `table_edge`, `table_edge_via` and `table_node` in full.

    All three tables are emptied and refilled in one transaction, so a failed
    rebuild keeps the previous rows. Rows are inserted ordered by their key.
    Each via row gets `workspace_id` from its CodeUnit node and `entry_kind`
    from its entry node (`ENTRY_KIND_SQL`; NULL if the path is not stored).

    Args:
      edges: One row per table edge, with the `table_edge` columns.
      vias: One row per edge and flow, with the `table_edge_via` columns except
        `workspace_id` and `entry_kind`.
      nodes: One row per Dataset, with the `table_node` columns.

    Returns:
      The number of rows written, keyed by table name.
    """
    batches = (
        ("table_edge", edges, _INSERT_TABLE_EDGES_SQL),
        ("table_edge_via", vias, _INSERT_TABLE_EDGE_VIAS_SQL),
        ("table_node", nodes, _INSERT_TABLE_NODES_SQL),
    )
    with self._transaction():
      for table, _, _ in batches:
        self._conn.execute(f"DELETE FROM {table}")
      counts = {
          table: self._run_on_batch(batch, sql) for table, batch, sql in batches
      }
    return counts

  def snapshot(self, stage: str) -> pathlib.Path:
    """Writes every table to `<snapshot_root>/<stage>/<table>.parquet`.

    Files of an earlier snapshot of the same stage are overwritten.

    Args:
      stage: Stage name; must be a single path segment of letters, digits, `_`,
        `.` or `-`, and not `.` or `..`.

    Returns:
      The snapshot directory.

    Raises:
      ValueError: If `stage` is not a safe path segment.
    """
    _validate_stage_name(stage)
    snapshot_dir = self._snapshot_root / stage
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    for table in schema.TABLES:
      target = _sql_string_literal(str(snapshot_dir / f"{table}.parquet"))
      self._conn.execute(f"COPY {table} TO {target} (FORMAT PARQUET)")
    return snapshot_dir
