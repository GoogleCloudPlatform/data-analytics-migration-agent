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

"""Hive Metastore support: SQL result shaping and `DESCRIBE` normalisation.

The legacy `hive_metastore` catalog is invisible to the Unity Catalog REST API
-- `/api/2.1/unity-catalog/catalogs` simply does not return it -- so the only
way to read it is to run SQL on a warehouse. This module owns the pure
transformations that path needs, so they are testable without the SDK:

* `column_names` / `chunk_rows` / `next_chunk_index` turn the chunks of a SQL
  Statement Execution payload into row dicts.
* `normalize` turns `DESCRIBE TABLE EXTENDED` rows into a record shaped like a
  Unity Catalog `TableInfo`, so that `tables-raw.jsonl` is homogeneous.
* `storage_failure` tells a `DESCRIBE` that failed because the table's storage
  could not be read apart from any other failure.

`normalize` is a port of `DatabricksJsonlTask.enrichHiveMetastoreTable` from the
Java dumper. The field mapping is deliberately identical, including its
oddities (both `table_type` and `type`, both `storage_location` and `location`),
because the output is consumed by tooling written against the Java dump.

One deliberate divergence: Java parses timestamps with `SimpleDateFormat`, which
resolves zone-less patterns against the default JVM timezone, so `created_at`
depends on where the dumper ran. Here a zone-less timestamp is read as UTC.
"""

from __future__ import annotations

from collections.abc import Sequence
import datetime
import json
import re
from typing import Any

JsonDict = dict[str, Any]

CATALOG_NAME = "hive_metastore"

# Column names `DESCRIBE` output arrives under, most specific first. Which one
# is present depends on the runtime, and a warehouse that returns positional
# columns only gives us `column_0`..`column_2`.
_COL_NAME_KEYS = ("col_name", "colName", "column_0", "name")
_DATA_TYPE_KEYS = ("data_type", "dataType", "column_1", "type")
_COMMENT_KEYS = ("comment", "column_2")

# Keys the schema name arrives under in `SHOW SCHEMAS` output.
SCHEMA_NAME_KEYS = ("databaseName", "database", "namespace")
# Keys the table name arrives under in `SHOW TABLES` output.
TABLE_NAME_KEYS = ("tableName", "name")

_SECTION_COLUMNS = "columns"
_SECTION_PARTITION = "partition"
_SECTION_DETAILED = "detailed"
_SECTION_STORAGE = "storage"
_SECTION_OTHER = "other"

# `DESCRIBE` renders table properties as a bracketed, comma-separated list. A
# value may itself contain a comma, so entries are split only where the comma
# is followed by something that looks like the next `key=`.
_PROPERTY_SPLIT = re.compile(r",\s*(?=[^,]+?=)")

_BYTES_PATTERN = re.compile(r"(\d+)\s+bytes")
_ROWS_PATTERN = re.compile(r"(\d+)\s+rows")

# Tried in order, matching the Java list -- minus its leading
# `EEE MMM dd HH:mm:ss zzz yyyy`, which `_parse_zoned` owns instead. Handing
# that shape to `strptime` would make the result depend on the host timezone:
# `%Z` accepts UTC, GMT and whatever the local zone happens to be called, so
# the same dump run in Los Angeles and in Zurich would disagree about what
# `PST` means -- one parsing it and one discarding it. Pinning the offsets in
# a table is what makes the output reproducible.
_TIMESTAMP_FORMATS = (
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S.%f%z",
    "%Y-%m-%dT%H:%M:%S%z",
)

# Databricks renders `Created Time` in the session timezone, which is only
# usually UTC. Java's `SimpleDateFormat` resolves these abbreviations, so
# dropping the field where Java keeps it would be a parity gap. The table
# covers what a warehouse realistically reports; anything outside it is read as
# UTC, the same assumption already made for zone-less values.
_ZONED_PATTERN = re.compile(
    r"^(?P<head>\w{3} \w{3} \d{2} \d{2}:\d{2}:\d{2}) "
    r"(?P<zone>[A-Za-z]{2,5}) (?P<year>\d{4})$"
)
_ZONE_OFFSET_HOURS = {
    "UT": 0,
    "UTC": 0,
    "GMT": 0,
    "Z": 0,
    "EST": -5,
    "EDT": -4,
    "CST": -6,
    "CDT": -5,
    "MST": -7,
    "MDT": -6,
    "PST": -8,
    "PDT": -7,
    "BST": 1,
    "IST": 1,
    "CET": 1,
    "CEST": 2,
    "EET": 2,
    "EEST": 3,
    "JST": 9,
    "AEST": 10,
    "AEDT": 11,
}


def value(row: dict[str, Any], keys: tuple[str, ...]) -> str | None:
  """Returns the first non-null value among `keys`, stringified."""
  for key in keys:
    found = row.get(key)
    if found is not None:
      return str(found)
  return None


# Why a warehouse could not read a table's storage, keyed by what the customer
# has to fix, with message fragments that identify each cause. `DESCRIBE` on a
# Delta table reads the transaction log, so these fail every metadata statement
# about the table alike; the Statement Execution API reports them all as
# `BAD_REQUEST`, which leaves the message as the only signal. Checked in order:
# `credentials` before `network` because a missing Azure RBAC role and a
# storage firewall share the "not authorized to perform this operation"
# wording, and only the former adds "using this permission". The cloud-specific
# credential and firewall fragments cover Azure (ABFS/ADLS) storage only, which
# is where these failures were observed; S3 and GCS permission errors are not
# recognised, so they are reported as `other` and still get the fallback.
STORAGE_CREDENTIALS = "credentials"
STORAGE_NETWORK = "network"
STORAGE_MISSING_PATH = "missing-path"
_STORAGE_FAILURES: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        STORAGE_MISSING_PATH,
        (
            "DELTA_PATH_DOES_NOT_EXIST",
            "PATH_NOT_FOUND",
            "FileNotFoundException",
        ),
    ),
    (
        STORAGE_CREDENTIALS,
        (
            "Failure to initialize configuration for storage account",
            "fs.azure.account.key",
            "AADSTS",
            "AADToken",
            "KeyProviderException",
            "AuthenticationFailed",
            "AuthorizationPermissionMismatch",
            "not authorized to perform this operation using this permission",
        ),
    ),
    (
        STORAGE_NETWORK,
        (
            "UnknownHostException",
            "Name or service not known",
            "AuthorizationFailure",
            "not authorized to perform this operation",
        ),
    ),
)


def storage_failure(message: str) -> str | None:
  """Names the storage problem behind a failed statement, if it was one.

  Args:
    message: The error message of the failed statement.

  Returns:
    `STORAGE_CREDENTIALS`, `STORAGE_NETWORK` or `STORAGE_MISSING_PATH`, or None
    when the message does not describe a storage read failure.
  """
  for kind, fragments in _STORAGE_FAILURES:
    if any(fragment in message for fragment in fragments):
      return kind
  return None


def column_names(payload: JsonDict) -> list[str | None]:
  """Reads the result column names out of a statement response.

  The names live in the manifest, which is sent once with the statement
  response and *not* repeated on the individual result chunks, so they are
  read once and carried across every chunk of the same statement.

  Args:
    payload: The statement response, as returned by `as_dict()`.

  Returns:
    One entry per column, in position order. An entry is None where the
    manifest named no column, which is what makes the positional
    `column_0`/`column_1` lookups in `normalize` worth having.
  """
  manifest = payload.get("manifest") or {}
  columns = (manifest.get("schema") or {}).get("columns")
  if not isinstance(columns, list):
    columns = ((payload.get("result") or {}).get("schema") or {}).get("columns")
  if not isinstance(columns, list):
    return []
  return [
      str(c.get("name")) if isinstance(c, dict) and c.get("name") else None
      for c in columns
  ]


def chunk_rows(
    chunk: JsonDict | None, names: Sequence[str | None]
) -> list[JsonDict]:
  """Maps one result chunk's `data_array` onto column-keyed row dicts.

  Args:
    chunk: A `ResultData`: either the `result` of a statement response, or a
      chunk fetched by index. Both carry `data_array`.
    names: Column names, from `column_names`.

  Returns:
    One dict per row, keyed by column name, falling back to `column_<index>`
    for columns the manifest did not name.
  """
  data = (chunk or {}).get("data_array")
  if not isinstance(data, list):
    return []

  rows: list[JsonDict] = []
  for row in data:
    values: JsonDict = {}
    for index, cell in enumerate(row):
      name = names[index] if index < len(names) and names[index] else None
      values[name or f"column_{index}"] = cell
    rows.append(values)
  return rows


def next_chunk_index(chunk: JsonDict | None) -> int | None:
  """Returns the index of the chunk that follows `chunk`, if there is one.

  An absent field is how the API says the result set is complete. Anything
  unparseable is read the same way, because the alternative -- guessing at an
  index -- would fetch the wrong chunk.

  Args:
    chunk: A `ResultData`, as returned by `as_dict()`.

  Returns:
    The next chunk index, or None when this was the last chunk.
  """
  index = (chunk or {}).get("next_chunk_index")
  if index is None or isinstance(index, bool):
    return None
  try:
    return int(index)
  except (TypeError, ValueError):
    return None


def statement_rows(payload: JsonDict) -> list[JsonDict]:
  """Maps the *first* result chunk of a statement response onto row dicts.

  A result set is returned split across chunks, so this is the whole result
  only when `next_chunk_index(payload["result"])` is None. Collecting the rest
  needs the connection, so it belongs to the caller; see
  `client.SdkWorkspaceClient.execute_statement`.

  Args:
    payload: The statement response, as returned by `as_dict()`.

  Returns:
    One dict per row in the first chunk, keyed by column name.
  """
  return chunk_rows(payload.get("result") or {}, column_names(payload))


def _parse_zoned(trimmed: str) -> int | None:
  """Parses `EEE MMM dd HH:mm:ss zzz yyyy` when `strptime` rejects the zone.

  Args:
    trimmed: The whitespace-stripped timestamp.

  Returns:
    Epoch milliseconds, or None when the text is not in this shape. An
    unrecognised zone abbreviation is treated as UTC rather than discarded.
  """
  match = _ZONED_PATTERN.match(trimmed)
  if match is None:
    return None
  try:
    naive = datetime.datetime.strptime(
        f"{match.group('head')} {match.group('year')}", "%a %b %d %H:%M:%S %Y"
    )
  except ValueError:
    return None
  offset_hours = _ZONE_OFFSET_HOURS.get(match.group("zone").upper(), 0)
  tzinfo = datetime.timezone(datetime.timedelta(hours=offset_hours))
  return int(naive.replace(tzinfo=tzinfo).timestamp() * 1000)


def parse_timestamp_ms(text: str | None) -> int | None:
  """Parses a `DESCRIBE` timestamp into epoch milliseconds.

  Args:
    text: The raw timestamp, or None.

  Returns:
    Epoch milliseconds, or None when the value is absent, `UNKNOWN`, or in no
    recognised format. Zone-less values are read as UTC.
  """
  if text is None:
    return None
  trimmed = text.strip()
  if not trimmed or trimmed.upper() == "UNKNOWN":
    return None

  for fmt in _TIMESTAMP_FORMATS:
    try:
      parsed = datetime.datetime.strptime(trimmed, fmt)
    except ValueError:
      continue
    if parsed.tzinfo is None:
      parsed = parsed.replace(tzinfo=datetime.timezone.utc)
    return int(parsed.timestamp() * 1000)

  zoned = _parse_zoned(trimmed)
  if zoned is not None:
    return zoned

  try:
    return int(trimmed)
  except ValueError:
    return None


def parse_table_properties(text: str | None) -> dict[str, str]:
  """Parses the `Table Properties` string into a mapping.

  Args:
    text: The raw value, which is either a JSON object or a bracketed `[k=v,
      k2=v2]` list depending on the runtime.

  Returns:
    The parsed properties, empty when there are none.
  """
  if text is None:
    return {}
  trimmed = text.strip()
  if not trimmed:
    return {}

  if trimmed.startswith("{") and trimmed.endswith("}"):
    try:
      parsed = json.loads(trimmed)
    except ValueError:
      parsed = None
    if isinstance(parsed, dict):
      return {str(k): str(v) for k, v in parsed.items()}

  if trimmed.startswith("[") and trimmed.endswith("]"):
    trimmed = trimmed[1:-1].strip()
  if not trimmed:
    return {}

  properties: dict[str, str] = {}
  for entry in _PROPERTY_SPLIT.split(trimmed):
    if not entry:
      continue
    key, separator, raw = entry.partition("=")
    if not separator:
      properties[entry.strip()] = ""
      continue
    key = key.strip()
    raw = raw.strip()
    if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in ("'", '"'):
      raw = raw[1:-1]
    properties[key] = raw
  return properties


def _column(name: str, data_type: str, position: int, comment: str | None):
  """Builds one column entry in the Java key order."""
  column: JsonDict = {
      "name": name,
      "type_text": data_type,
      "type_name": data_type.upper(),
      "position": position,
  }
  if comment:
    column["comment"] = comment
  return column


def _section_for(header: str) -> str | None:
  """Maps a `#`-prefixed `DESCRIBE` header to the section it opens.

  Args:
    header: The trimmed, lowercased header text.

  Returns:
    The new section, or None to leave the current section alone.
  """
  if "detailed table information" in header or "table information" in header:
    return _SECTION_DETAILED
  if "partition information" in header:
    return _SECTION_PARTITION
  if "storage information" in header:
    return _SECTION_STORAGE
  if header.startswith("# col_name"):
    # A column header inside another section, not a section of its own.
    return None
  return _SECTION_OTHER


def _parse_sections(
    described_rows: list[JsonDict],
) -> tuple[list[JsonDict], list[JsonDict], dict[str, str], dict[str, str]]:
  """Splits `DESCRIBE` output into columns, partitions and info maps."""
  section = _SECTION_COLUMNS
  columns: list[JsonDict] = []
  partition_columns: list[JsonDict] = []
  detailed: dict[str, str] = {}
  storage: dict[str, str] = {}

  for row in described_rows:
    col_name = value(row, _COL_NAME_KEYS)
    data_type = value(row, _DATA_TYPE_KEYS)
    comment = value(row, _COMMENT_KEYS)

    if col_name is None:
      continue
    name = col_name.strip()
    if not name:
      continue

    if name.startswith("#"):
      new_section = _section_for(name.lower())
      if new_section is not None:
        section = new_section
      continue

    if section == _SECTION_COLUMNS:
      if data_type:
        columns.append(_column(name, data_type, len(columns), comment))
    elif section == _SECTION_PARTITION:
      if data_type:
        partition = _column(name, data_type, len(partition_columns), comment)
        partition_columns.append(partition)
        index = len(partition_columns) - 1
        existing = next(
            (c for c in columns if str(c.get("name")).lower() == name.lower()),
            None,
        )
        if existing is not None:
          existing["partition_index"] = index
        else:
          promoted = dict(partition)
          promoted["position"] = len(columns)
          promoted["partition_index"] = index
          columns.append(promoted)
    elif section == _SECTION_STORAGE:
      storage[name] = data_type or ""
    elif section == _SECTION_DETAILED:
      detailed[name] = data_type or ""
    elif data_type:
      # _SECTION_OTHER: keep anything that carries a value.
      detailed[name] = data_type

  return columns, partition_columns, detailed, storage


def _apply_detailed(record: JsonDict, detailed: dict[str, str]) -> None:
  """Copies the `Detailed Table Information` block onto the record."""
  record["detailed_info"] = detailed

  table_type = detailed.get("Type")
  if table_type:
    record["table_type"] = table_type.upper()
    record["type"] = table_type
    record["is_managed_location"] = table_type.upper() == "MANAGED"

  provider = detailed.get("Provider")
  if provider:
    record["data_source_format"] = provider.upper()
    record["provider"] = provider

  location = detailed.get("Location")
  if location:
    record["storage_location"] = location
    record["location"] = location

  for key, field in (("Owner", "owner"), ("Created By", "created_by")):
    if detailed.get(key):
      record[field] = detailed[key]

  created_time = detailed.get("Created Time")
  if created_time:
    record["created_time"] = created_time
    epoch = parse_timestamp_ms(created_time)
    record["created_at"] = epoch if epoch is not None else created_time

  last_access = detailed.get("Last Access")
  if last_access:
    record["last_access"] = last_access
    epoch = parse_timestamp_ms(last_access)
    if epoch is not None:
      record["last_access_time"] = epoch

  if detailed.get("Comment"):
    record["comment"] = detailed["Comment"]

  table_properties = detailed.get("Table Properties")
  if table_properties:
    properties = parse_table_properties(table_properties)
    record["properties"] = properties
    record["table_properties"] = table_properties
    last_ddl = properties.get("transient_lastDdlTime")
    if last_ddl is not None:
      try:
        seconds = int(last_ddl)
      except ValueError:
        pass
      else:
        record["last_ddl_time"] = seconds
        record["updated_at"] = seconds * 1000
  else:
    record.setdefault("properties", {})

  view_text = detailed.get("View Text") or detailed.get("View Original Text")
  if view_text:
    record["view_definition"] = view_text
    record["view_text"] = view_text

  statistics = detailed.get("Statistics")
  if statistics:
    record["statistics"] = statistics
    match = _BYTES_PATTERN.search(statistics)
    if match:
      record["total_size"] = int(match.group(1))
    match = _ROWS_PATTERN.search(statistics)
    if match:
      record["rows_count"] = int(match.group(1))


def _apply_storage(record: JsonDict, storage: dict[str, str]) -> None:
  """Copies the `Storage Information` block onto the record."""
  record["storage_properties"] = storage
  for key, field in (
      ("SerDe Library", "serialization_lib"),
      ("InputFormat", "input_format"),
      ("OutputFormat", "output_format"),
      ("Compressed", "compressed"),
  ):
    if key in storage:
      record[field] = storage[key]


def normalize(
    record: JsonDict, described_rows: list[JsonDict] | None
) -> JsonDict:
  """Enriches a `SHOW TABLES` record with parsed `DESCRIBE` output.

  Args:
    record: The base record, already carrying `catalog_name`, `schema_name`,
      `name` and `table_name`. Mutated in place.
    described_rows: Rows from `DESCRIBE TABLE EXTENDED`, or None when the
      describe failed.

  Returns:
    The same record, for convenience.
  """
  if not described_rows:
    record.setdefault("columns", [])
    record.setdefault("properties", {})
    return record

  columns, partition_columns, detailed, storage = _parse_sections(
      described_rows
  )

  record["columns"] = columns
  if partition_columns:
    record["partition_columns"] = partition_columns

  if detailed:
    _apply_detailed(record, detailed)
  else:
    record.setdefault("properties", {})

  if storage:
    _apply_storage(record, storage)

  return record


def base_record(
    schema: str, table: str, row: JsonDict, *, catalog: str = CATALOG_NAME
) -> JsonDict:
  """Builds the pre-`DESCRIBE` record for one Hive Metastore table.

  Mirrors the Java task: the `SHOW TABLES` row is kept whole and the identity
  fields are forced, so a record is still self-describing if the describe call
  later fails.

  Args:
    schema: The Hive Metastore schema.
    table: The table name.
    row: The raw `SHOW TABLES` row.
    catalog: The catalog the table was read from.

  Returns:
    The base record.
  """
  record = dict(row)
  record["catalog_name"] = catalog
  record["schema_name"] = schema
  record["table_name"] = table
  record["name"] = table
  return record


# The `catalog_type` given to the synthesized records below. Unity Catalog's
# own enum has no member for the legacy metastore, because as far as Unity
# Catalog is concerned it does not exist. The value is therefore ours, and is
# chosen to be self-evident rather than to impersonate a real one.
CATALOG_TYPE = "HIVE_METASTORE"


def catalog_record(catalog: str = CATALOG_NAME) -> JsonDict:
  """Builds the `catalogs.jsonl` record for the Hive Metastore.

  **This is a deliberate divergence from the Java dumper**, which writes Hive
  Metastore tables into `tables-raw.jsonl` and nothing into `catalogs.jsonl`
  or `databases.jsonl`. That leaves the tables orphaned: a consumer walking
  catalogs to databases to tables never reaches them, and a consumer reading
  tables first finds a `catalog_name` that matches no catalog.

  Only fields whose values are actually known are set. Unity Catalog records
  carry an owner, timestamps, a metastore ID and a securable ID; none of
  those exist for a legacy metastore, and inventing them would be worse than
  their absence. The keys that are set use Unity Catalog's spelling so that a
  consumer can treat all catalogs uniformly.

  Args:
    catalog: The Hive Metastore catalog name from the account file.

  Returns:
    The catalog record.
  """
  return {
      "name": catalog,
      "full_name": catalog,
      "catalog_type": CATALOG_TYPE,
      "securable_type": "CATALOG",
  }


def schema_record(schema: str, *, catalog: str = CATALOG_NAME) -> JsonDict:
  """Builds the `databases.jsonl` record for one Hive Metastore schema.

  Synthesized for the same reason as `catalog_record`, and equally sparse:
  `SHOW SCHEMAS` returns a name and nothing else, so a name is all that is
  claimed here.

  Args:
    schema: The schema name, as `SHOW SCHEMAS` reported it.
    catalog: The Hive Metastore catalog name from the account file.

  Returns:
    The schema record.
  """
  return {
      "name": schema,
      "catalog_name": catalog,
      "full_name": f"{catalog}.{schema}",
      "catalog_type": CATALOG_TYPE,
      "securable_type": "SCHEMA",
  }
