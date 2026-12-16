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

"""Reads `dbx-dump` metastore exports (`tables-raw.jsonl`) as inventory.

`parse_tables` reads an export's rows (UC and Hive field variants) into
`TableRecord`s, skipping and counting the lines the dumper redacted;
`inventory` turns them into Dataset nodes and level-A `LOCATED_AT` (table →
`path:`) and `DEFINED_ON` (view → table) evidence.
"""

import collections
from collections.abc import Iterable, Mapping
import dataclasses
import functools
import itertools
import json
import pathlib
import types

from . import binding
from . import ids
from . import ipynb_repair
from . import json_values
from . import model
from . import python_values
from . import sql_extractor

EXTRACTOR_VERSION = "2"
TABLES_FILE = "metadata/tables-raw.jsonl"
TABLES = "metastore_tables"
LOCATED_AT = "metastore_located_at"
DEFINED_ON = "metastore_defined_on"
ROWS_SKIPPED = "metastore_rows_skipped"
ROWS_REDACTED = "metastore_rows_redacted"
VIEWS_UNPARSED = "metastore_views_unparsed"
COUNT_KEYS = (
    TABLES,
    LOCATED_AT,
    DEFINED_ON,
    ROWS_SKIPPED,
    ROWS_REDACTED,
    VIEWS_UNPARSED,
)
_EDGE_COUNTS = types.MappingProxyType({
    model.EdgeKind.LOCATED_AT: LOCATED_AT,
    model.EdgeKind.DEFINED_ON: DEFINED_ON,
})
_STORAGE_SCHEMES = tuple("abfss abfs wasbs wasb s3 s3a s3n gs adl dbfs".split())
# Lower-case prefixes of storage locations: cloud URIs and DBFS paths.
STORAGE_PREFIXES = ("/", *(f"{scheme}:" for scheme in _STORAGE_SCHEMES))
# Per `TableRecord` field, the row keys and then the `detailed_info` keys (a
# Hive `DESCRIBE TABLE EXTENDED` block) it is read from.
_ALIASES: Mapping[str, tuple[tuple[str, ...], tuple[str, ...]]] = (
    types.MappingProxyType({
        "catalog": (("catalog_name", "catalog"), ("Catalog",)),
        "schema": (("schema_name", "schema", "database"), ("Database",)),
        "name": (("name", "table_name", "tableName"), ("Table",)),
        "table_type": (("table_type",), ("Type",)),
        "format": (("data_source_format",), ("Provider",)),
        "location": (
            ("storage_location", "storage_path", "location"),
            ("Location",),
        ),
        "view_text": (
            ("view_text", "view_definition"),
            ("View Text", "View Original Text"),
        ),
        "view_namespace": ((), ("View Catalog and Namespace",)),
    })
)


@dataclasses.dataclass(frozen=True, kw_only=True)
class TableRecord:
  """One table or view of a metastore export, as the dumper wrote it."""

  catalog: str | None
  schema: str
  name: str
  table_type: str | None
  format: str | None
  location: str | None
  view_text: str | None
  view_namespace: str | None
  line: int


def parse_tables(
    raw: bytes, path: pathlib.Path
) -> tuple[list[TableRecord], collections.Counter[str]]:
  """Parses the tables of a `tables-raw.jsonl` export.

  Args:
    raw: The export's bytes.
    path: The file `raw` was read from, for error messages.

  Returns:
    The records, and the `ROWS_SKIPPED` (rows without a schema or name) and
    `ROWS_REDACTED` (lines that are only the dumper's redaction marker) counts.

  Raises:
    ValueError: If `raw` is not UTF-8 or a line is neither a JSON object nor
      the redaction marker; the message starts with `<path>:<line>:`.
  """
  try:
    text = raw.decode("utf-8")
  except UnicodeDecodeError as e:
    raise ValueError(f"{path}: not UTF-8: {e}") from e
  records: list[TableRecord] = []
  counts = collections.Counter({ROWS_SKIPPED: 0, ROWS_REDACTED: 0})
  # Only `\n` ends a record; `splitlines` would also split at U+2028 in strings.
  for line_number, line in enumerate(text.split("\n"), start=1):
    stripped = line.strip()
    if not stripped:
      continue
    # The dumper replaced a row that held a secret; nothing of it is left.
    if stripped == ipynb_repair.REDACTION_MARKER:
      counts[ROWS_REDACTED] += 1
      continue
    try:
      row = json.loads(line)
      if not isinstance(row, dict):
        raise ValueError(f"expected a JSON object, got {type(row).__name__}")
    except ValueError as e:
      raise ValueError(f"{path}:{line_number}: {e}") from e
    detailed = json_values.as_mapping(row.get("detailed_info"))
    fields = {field: _field(row, detailed, field) for field in _ALIASES}
    schema, name = fields.pop("schema"), fields.pop("name")
    if schema is None or name is None:
      counts[ROWS_SKIPPED] += 1
      continue
    records.append(
        TableRecord(schema=schema, name=name, line=line_number, **fields)
    )
  return records, counts


def _field(
    row: Mapping[str, object], detailed: Mapping[str, object], field: str
) -> str | None:
  """Returns the first non-blank text of `field`'s `_ALIASES` keys, if any."""
  row_keys, info_keys = _ALIASES[field]
  values = [row.get(k) for k in row_keys] + [detailed.get(k) for k in info_keys]
  return next(filter(None, map(json_values.as_text, values)), None)


def location_path(location: str) -> str | None:
  """Returns the `path:` ID that `inventory` locates a table at, if any.

  None for a value that is not a storage location (`jdbc:...`, a relative
  path) or that is empty without its trailing slashes (a bare `/`).

  Args:
    location: A record's `location`.
  """
  if not location.lower().startswith(STORAGE_PREFIXES):
    return None
  try:
    return ids.dataset_path(location)
  except ValueError:
    return None


def table_node(
    record: TableRecord,
    *,
    stage: model.StageName,
    metastore_key: str,
    uc_metastore_key: str | None,
) -> model.Node:
  """Returns the Dataset node of a record's table, without its export attrs.

  Args:
    record: The record.
    stage: The stage that records the node.
    metastore_key: The key that 2-part names resolve against.
    uc_metastore_key: The key that 3-part names resolve against, if any.

  Raises:
    ValueError: If the record's name is malformed.
  """
  # A dotted part is quoted to stay one part; a backticked one is kept as is.
  parts = [
      f"`{part}`" if "." in part and "`" not in part else part
      for part in (record.catalog, record.schema, record.name)
      if part
  ]
  return binding.dataset_node(
      ".".join(parts),
      is_path=False,
      stage=stage,
      current_catalog=None,
      current_database=None,
      metastore_key=metastore_key,
      uc_metastore_key=uc_metastore_key,
  )


def inventory(
    records: Iterable[TableRecord],
    *,
    stage: model.StageName,
    workspace_id: str | None,
    metastore_key: str,
    uc_metastore_key: str | None,
    file: str,
) -> tuple[list[model.Node], list[model.Evidence], collections.Counter[str]]:
  """Returns the Dataset nodes and inventory evidence of export records.

  Args:
    records: The records of one export.
    stage: The stage that records the nodes and evidence.
    workspace_id: The workspace the export belongs to; None for a metastore's.
    metastore_key: The key that 2-part names resolve against.
    uc_metastore_key: The key that 3-part names resolve against, if any.
    file: The export's name in evidence `file` and payloads.

  Returns:
    The nodes, the evidence (one row per distinct edge), and the `COUNT_KEYS`
    counts; a record whose name is malformed is skipped and counted in
    `ROWS_SKIPPED`.
  """
  dataset = functools.partial(
      binding.dataset_node,
      stage=stage,
      current_catalog=None,
      current_database=None,
      metastore_key=metastore_key,
      uc_metastore_key=uc_metastore_key,
  )
  nodes: list[model.Node] = []
  evidence: list[model.Evidence] = []
  counts = collections.Counter(dict.fromkeys(COUNT_KEYS, 0))
  for record in records:
    try:
      table = table_node(
          record,
          stage=stage,
          metastore_key=metastore_key,
          uc_metastore_key=uc_metastore_key,
      )
    except ValueError:
      counts[ROWS_SKIPPED] += 1
      continue
    nodes.append(
        dataclasses.replace(
            table,
            attrs={
                **table.attrs,
                "table_type": record.table_type,
                "format": record.format,
                "storage_location": record.location,
                "source": "metastore_export",
            },
        )
    )
    counts[TABLES] += 1
    targets: dict[tuple[model.EdgeKind, str], model.Node] = {}
    # LOCATED_AT: tables on a storage location.
    location = record.location
    if location is not None and location_path(location) is not None:
      path_node = dataset(location, is_path=True)
      targets[(model.EdgeKind.LOCATED_AT, path_node.id)] = path_node
    if record.view_text:
      bases, unparsed = _view_sources(
          record,
          stage=stage,
          metastore_key=metastore_key,
          uc_metastore_key=uc_metastore_key,
      )
      counts[VIEWS_UNPARSED] += int(unparsed)
      for base in bases:
        if base.id != table.id:
          targets[(model.EdgeKind.DEFINED_ON, base.id)] = base
    for (edge_kind, target_id), target in targets.items():
      nodes.append(target)
      evidence.append(
          model.Evidence(
              edge_kind=edge_kind,
              src_id=table.id,
              dst_id=target_id,
              kind=model.EvidenceKind.INVENTORY,
              level=model.Level.A,
              stage=stage,
              extractor_version=EXTRACTOR_VERSION,
              file=file,
              line=record.line,
              payload={
                  "workspace_id": workspace_id,
                  "metastore_key": table.attrs["metastore_key"],
                  "table_type": record.table_type,
                  "file": file,
              },
          )
      )
      counts[_EDGE_COUNTS[edge_kind]] += 1
  return nodes, evidence, counts


def _view_sources(
    record: TableRecord,
    *,
    stage: model.StageName,
    metastore_key: str,
    uc_metastore_key: str | None,
) -> tuple[list[model.Node], bool]:
  """Returns the tables a view's text reads, and whether any failed to parse."""
  # Unqualified names resolve in the view's creation namespace, else in its own
  # catalog and schema.
  ns_catalog, _, ns_database = (record.view_namespace or "").rpartition(".")
  statements = sql_extractor.extract_sql(
      python_values.StrValue((record.view_text or "",))
  )
  unparsed = any(s.error for s in statements)
  bases: list[model.Node] = []
  for source in itertools.chain.from_iterable(s.tables for s in statements):
    name = source.name.literal_text
    if (
        source.op != sql_extractor.SqlOp.READ
        or source.kind != sql_extractor.SqlKind.TABLE
        or name is None
    ):
      continue
    try:
      bases.append(
          binding.dataset_node(
              name,
              is_path=False,
              stage=stage,
              current_catalog=ns_catalog or record.catalog,
              current_database=ns_database or record.schema,
              metastore_key=metastore_key,
              uc_metastore_key=uc_metastore_key,
          )
      )
    except ValueError:
      unparsed = True
  return bases, unparsed
