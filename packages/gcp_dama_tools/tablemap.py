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

"""Table Mapping CLI and tables.yaml Compiler.

Compiles human-authored mapping configurations (tables.config.yaml) against
Databricks metadata dumps (tables-raw.jsonl) to generate tables.yaml mapping
files, and resolves them during code and SQL translation.

Mappings are stored as
`<mappings-dir>/<technology>/<namespace>/<db>/<schema>/<table>.yaml`, with
BQMS-cleaned path components (see `filename_cleaner`). A mapping's identity is
its `sourceName` field; lookups never parse names out of paths.

Subcommands:
  build: Crawls the source system's dump (by default the reference environment's
    `source/<env>/<technology>/<account>/`) for tables-raw.jsonl files, matches
    them against configuration rules, and replaces the mappings of each
    namespace found in the dump.
  find: Searches mappings by table name suffix and outputs matching mappings as
    a JSON array of `{technology, namespace, sourceName, targetName, path}`
    objects; `path` is relative to the mappings directory's parent.
  get: Resolves an FQN to its tables.yaml mapping and outputs the file as is.
  import-snowflake: Extracts a Snowflake dumper zip into
    `source/<env>/snowflake/<accountId>/metadata/`.
  check-snowflake: Checks the mappings and dumps of the reference environment's
    Snowflake systems (see `snowflake_check`).
  apply-ddl: Runs a BigQuery DDL file of schema-only `CREATE [OR REPLACE] TABLE`
    and `DROP TABLE` statements with `bq query` in the exclusive project of the
    development environment of `gcp/environments.yaml`, refusing other
    statements, CTAS, external resource clauses/options, and tables of other
    projects.

Typical Usage:
  $ gcp-dama-tablemap build --technology databricks
  $ gcp-dama-tablemap find transactions
  $ gcp-dama-tablemap get sales.prod.transactions --technology databricks
  $ gcp-dama-tablemap check-snowflake --json
"""

from __future__ import annotations

import argparse
import collections
from collections.abc import (
    Callable,
    Iterator,
    Mapping,
    MutableMapping,
    Sequence,
)
import contextlib
import dataclasses
import hashlib
import itertools
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any, Literal, TypeGuard

import pydantic
import yaml

from . import bqms_runner
from . import config_parser
from . import environments_config
from . import project
from . import resolver
from . import snowflake_check
from . import snowflake_source
from . import type_mapper

_DEFAULT_CONFIG_FILE = "tables.config.yaml"
_LEGACY_TABLES_MIGRATION_FILE = "migration/tables-migration.yaml"
_DEFAULT_CONFIG_DIR = "migration/table-mappings"
_HIVE_METASTORE_CATALOG = "hive_metastore"
_HMS_WORKSPACE_NAMESPACE_PREFIX = "hms-ws-"
_UNITY_CATALOG_NAMESPACE_PREFIX = "uc-"
_SYSTEM_SCHEMAS: frozenset[str] = frozenset({"information_schema"})
_LABEL_MAX_LENGTH = 63
# A longer label key or value keeps its first _LABEL_PREFIX_LENGTH characters,
# then "_" and the first _LABEL_HASH_LENGTH hex digits of a SHA-256 hash.
_LABEL_HASH_LENGTH = 8
_LABEL_PREFIX_LENGTH = _LABEL_MAX_LENGTH - 1 - _LABEL_HASH_LENGTH
_MAX_LABELS_PER_TABLE = 64
_LABEL_DISALLOWED_CHARS = re.compile(r"[^a-z0-9_-]+")
_URI_SCHEME_RE = re.compile(r"^[a-z][a-z0-9+.-]*:", re.IGNORECASE)
# BigQuery allows at most 1,024 characters in a column description, counted in
# UTF-16 code units (an emoji counts as two); a longer one keeps its first 1,021
# units, followed by "...".
_COLUMN_DESCRIPTION_MAX_LENGTH = 1024
_COLUMN_DESCRIPTION_ELLIPSIS = "..."
_COLUMN_TAGS_PREFIX = "Tags: "
_COLUMN_COMMENT_TAGS_SEP = " | "
# Comment line breaks other than "\n". BigQuery DDL and dbt YAML write every
# line break as "\n" (YAML also reads NEL, U+2028 and U+2029 as line breaks),
# so descriptions keep only "\n" and come back from BigQuery unchanged.
_COMMENT_LINE_BREAKS = re.compile(r"\r\n?|[\x85\u2028\u2029]")


def _clean_label_text(text: str) -> str:
  """Lowercases, turns each run of disallowed characters into '_', trims '_'."""
  return _LABEL_DISALLOWED_CHARS.sub("_", text.strip().lower()).strip("_")


def _shorten_label_text(text: str, original: str) -> str:
  """Keeps at most 63 characters; a short hash keeps long names unique."""
  if len(text) <= _LABEL_MAX_LENGTH:
    return text
  digest = hashlib.sha256(original.encode("utf-8")).hexdigest()
  return f"{text[:_LABEL_PREFIX_LENGTH]}_{digest[:_LABEL_HASH_LENGTH]}"


def to_label_key(tag_name: str) -> str:
  """Converts a Databricks tag name into a valid BigQuery label key."""
  key = _clean_label_text(tag_name)
  if not key[:1].isalpha():  # A label key must start with a letter.
    key = f"t_{key}"
  return _shorten_label_text(key, tag_name)


def to_label_value(tag_value: str | None) -> str:
  """Converts a Databricks tag value into a valid BigQuery label value."""
  value = tag_value or ""
  return _shorten_label_text(_clean_label_text(value), value)


def tags_to_labels(tags: Mapping[str, str | None] | None) -> dict[str, str]:
  """Returns {label_key: label_value}. Raises ValueError if not possible."""
  if not tags:
    return {}
  labels: dict[str, str] = {}
  tag_of_key: dict[str, str] = {}
  for tag_name in sorted(tags):
    key = to_label_key(tag_name)
    if key in labels:
      raise ValueError(
          f"Tags {tag_of_key[key]!r} and {tag_name!r} both become label"
          f" {key!r}."
      )
    labels[key] = to_label_value(tags[tag_name])
    tag_of_key[key] = tag_name
  if len(labels) > _MAX_LABELS_PER_TABLE:
    raise ValueError(
        f"{len(labels)} tags; BigQuery allows {_MAX_LABELS_PER_TABLE}."
    )
  return labels


def _normalize_tags(raw_tags: object) -> dict[str, str]:
  """Returns {tag_name: tag_value}, with '' for a tag without a value.

  Tags that are not a mapping are ignored.

  Args:
    raw_tags: The `tags` of a table or column in tables-raw.jsonl.
  """
  if not isinstance(raw_tags, Mapping):
    return {}
  return {str(k): "" if v is None else str(v) for k, v in raw_tags.items()}


def format_column_description(
    comment: str | None, tags: Mapping[str, str | None] | None
) -> tuple[str | None, bool]:
  """Returns the BigQuery description of a column and whether it was cut.

  BigQuery has no column labels, so the metadata tags of a column follow its
  comment: `<comment> | Tags: k1=v1, k2`, or `Tags: k1=v1, k2` without a
  comment. Tags are sorted by name, a tag without a value is written as its
  name, and line breaks in values become spaces. Every line break in the
  comment becomes a line feed. A description longer than BigQuery allows (1,024
  UTF-16 code units, so an emoji counts as two) keeps its first 1,021 units,
  followed by `...`.

  Args:
    comment: Comment of the column, or None.
    tags: Metadata (non-governed) tags of the column, or None.

  Returns:
    The description (None without a comment and tags), and whether it was cut.
  """
  if isinstance(comment, str):
    comment = _COMMENT_LINE_BREAKS.sub("\n", comment)
  description = comment
  if tags:
    entries: list[str] = []
    for tag_name in sorted(tags):
      value = " ".join((tags[tag_name] or "").splitlines()).strip()
      entries.append(f"{tag_name}={value}" if value else tag_name)
    tags_text = _COLUMN_TAGS_PREFIX + ", ".join(entries)
    clean_comment = comment.strip() if isinstance(comment, str) else ""
    description = (
        f"{clean_comment}{_COLUMN_COMMENT_TAGS_SEP}{tags_text}"
        if clean_comment
        else tags_text
    )
  if not isinstance(description, str):
    return description, False
  # The BigQuery API rejects a description over 1,024 UTF-16 code units.
  # "surrogatepass" keeps a lone surrogate from the source instead of failing.
  utf16 = description.encode("utf-16-le", "surrogatepass")
  if len(utf16) <= 2 * _COLUMN_DESCRIPTION_MAX_LENGTH:
    return description, False
  kept_units = _COLUMN_DESCRIPTION_MAX_LENGTH - len(
      _COLUMN_DESCRIPTION_ELLIPSIS
  )
  kept = utf16[: 2 * kept_units].decode("utf-16-le", "surrogatepass")
  if kept and "\ud800" <= kept[-1] <= "\udbff":
    kept = kept[:-1]  # The cut split a surrogate pair.
  return kept + _COLUMN_DESCRIPTION_ELLIPSIS, True


_MAX_BQ_CLUSTERING_COLUMNS = 4
_BQ_SUPPORTED_PARTITION_TARGET_TYPES = frozenset({
    "INT64",
    "DATE",
    "TIMESTAMP",
    "DATETIME",
})
_BQ_SUPPORTED_CLUSTERING_TARGET_TYPES = frozenset({
    "INT64",
    "BOOL",
    "NUMERIC",
    "BIGNUMERIC",
    "STRING",
    "DATE",
    "TIMESTAMP",
    "DATETIME",
    "GEOGRAPHY",
})


def _clean_payload(payload: Any) -> Any:
  """Removes None values and empty collections to match tables.yaml schema.

  Args:
    payload: An arbitrary data structure (dict, list, or primitive).

  Returns:
    The cleaned data structure, or None if empty.
  """
  match payload:
    case dict():
      cleaned_dict = {
          key: cleaned_val
          for key, value in payload.items()
          if (cleaned_val := _clean_payload(value)) is not None
      }
      return cleaned_dict or None
    case list():
      cleaned_list = [
          cleaned_item
          for item in payload
          if (cleaned_item := _clean_payload(item)) is not None
      ]
      return cleaned_list or None
    case _:
      return payload


_IDENTITY_META_PREFIX = "delta.identity."


class IdentityModel(pydantic.BaseModel):
  """tables.yaml identity column specification.

  Databricks declares identity columns as
  `GENERATED {ALWAYS | BY DEFAULT} AS IDENTITY [(START WITH n INCREMENT BY m)]`
  and Unity Catalog exposes the definition as `delta.identity.*` keys in the
  column's `type_json.metadata`. BigQuery supports the same clause on INT64,
  so the metadata is carried verbatim for the DDL generator and the DML
  translators.

  Attributes:
    generated: Generation mode, `ALWAYS` or `BY_DEFAULT`.
    start: Sequence start value (Databricks default 1).
    step: Sequence increment (Databricks default 1, may be negative).
    high_water_mark: Last value allocated by Databricks, when known.
  """

  generated: Literal["ALWAYS", "BY_DEFAULT"]
  start: int = 1
  step: int = 1
  high_water_mark: int | None = pydantic.Field(
      default=None, alias="highWaterMark"
  )

  model_config = pydantic.ConfigDict(
      populate_by_name=True,
      serialize_by_alias=True,
  )


def _to_int(value: object) -> int | None:
  """Coerces an int, or a numeric string, to int; None otherwise.

  `bool` is rejected (it is an `int` subclass) and a malformed value yields
  None rather than a sentinel, because `0` is a legal sequence value.

  Args:
    value: Raw `delta.identity.*` metadata value.

  Returns:
    The integer value, or None when `value` is not an integer.
  """
  if isinstance(value, bool):
    return None
  if isinstance(value, int):
    return value
  if isinstance(value, str):
    try:
      return int(value.strip())
    except ValueError:
      return None
  return None


def _to_bool(value: object) -> bool:
  """Coerces a JSON bool or its string form (`"true"`/`"false"`) to bool."""
  if isinstance(value, str):
    return value.strip().lower() == "true"
  return bool(value)


def _extract_identity(uc_type_json: object) -> IdentityModel | None:
  """Returns the identity specification of a column, if any.

  Args:
    uc_type_json: Decoded Unity Catalog `type_json` of the column (a dict), or
      None when the column has none.

  Returns:
    An IdentityModel built from the `delta.identity.*` keys of
    `type_json.metadata`, or None when the column is not an identity column.
  """
  if not isinstance(uc_type_json, Mapping):
    return None
  metadata = uc_type_json.get("metadata")
  if not isinstance(metadata, Mapping) or not any(
      key.startswith(_IDENTITY_META_PREFIX) for key in metadata
  ):
    return None
  allow_explicit = _to_bool(metadata.get("delta.identity.allowExplicitInsert"))
  start = _to_int(metadata.get("delta.identity.start"))
  step = _to_int(metadata.get("delta.identity.step"))
  return IdentityModel(
      generated="BY_DEFAULT" if allow_explicit else "ALWAYS",
      start=1 if start is None else start,
      step=1 if step is None else step,
      high_water_mark=_to_int(metadata.get("delta.identity.highWaterMark")),
  )


_GENERATION_EXPRESSION_META_KEY = "delta.generationExpression"
_DEFAULT_EXPRESSION_META_KEY = "CURRENT_DEFAULT"


class GeneratedModel(pydantic.BaseModel):
  """tables.yaml generated column specification.

  Databricks declares a generated column as `col TYPE GENERATED ALWAYS AS
  (<expr>)`; Delta stores the value physically and recomputes it on every
  write, and Unity Catalog exposes the expression as
  `type_json.metadata["delta.generationExpression"]`. BigQuery has no stored
  generation expression (a column DEFAULT may not reference other columns),
  so the expression is carried in the mapping and the column is maintained by
  compute-on-write in every translated writer (see the SQL translation skill's
  generated column pattern card).

  Attributes:
    source_expression: The Spark SQL expression as written in the Databricks
      DDL, verbatim.
    depends_on: Source column names the expression references, in table column
      order; lets writer rewrites detect an UPDATE of a base column.
  """

  source_expression: str = pydantic.Field(alias="sourceExpression")
  depends_on: list[str] = pydantic.Field(
      default_factory=list, alias="dependsOn"
  )

  model_config = pydantic.ConfigDict(
      populate_by_name=True,
      serialize_by_alias=True,
  )


_STRING_LITERAL_RE = re.compile(
    r"'(?:''|\\.|[^'\\])*'|\"(?:\"\"|\\.|[^\"\\])*\""
)
_BACKTICK_IDENT_RE = re.compile(r"`([^`]+)`")
_AS_TYPE_KEYWORD_RE = re.compile(
    r"\bAS\s+[A-Za-z_][A-Za-z0-9_]*", re.IGNORECASE
)
_UNQUOTED_TOKEN_RE = re.compile(
    r"(?<![.\w])(?P<ident>[A-Za-z_][A-Za-z0-9_]*)(?P<call>\s*\()?"
)


def _extract_uc_metadata_expr(type_json: object, key: str) -> str | None:
  """Returns a non-blank string expression from `type_json.metadata[key]`.

  Args:
    type_json: Decoded `type_json` mapping of a Unity Catalog column record, or
      None when the column has no `type_json`.
    key: Metadata key to read (such as `CURRENT_DEFAULT` or
      `delta.generationExpression`).
  """
  if not isinstance(type_json, Mapping):
    return None
  metadata = type_json.get("metadata")
  if not isinstance(metadata, Mapping):
    return None
  expr = metadata.get(key)
  if not isinstance(expr, str) or not expr.strip():
    return None
  return expr.strip()


def _extract_generated_model(type_json: object) -> GeneratedModel | None:
  """Builds a GeneratedModel when `type_json` carries a generation expression."""
  expr = _extract_uc_metadata_expr(type_json, _GENERATION_EXPRESSION_META_KEY)
  if expr is None:
    return None
  return GeneratedModel(source_expression=expr)


def _column_references(
    expression: str, base_columns: Sequence[ColumnModel]
) -> list[str]:
  """Returns the non-generated source columns referenced by `expression`.

  String literals, function names (`fn(...)`), `AS <type>` keywords and
  nested `.field` accesses are ignored, while backticked identifiers are
  preserved intact; the result keeps the table's column order.

  Args:
    expression: The Spark SQL generation expression.
    base_columns: Non-generated columns of the table, in position order.
  """
  without_strings = _STRING_LITERAL_RE.sub(" ", expression)
  referenced = {
      ident.casefold() for ident in _BACKTICK_IDENT_RE.findall(without_strings)
  }
  unquoted = _AS_TYPE_KEYWORD_RE.sub(
      " ", _BACKTICK_IDENT_RE.sub(" ", without_strings)
  )
  for token_match in _UNQUOTED_TOKEN_RE.finditer(unquoted):
    if token_match.group("call") is None:
      referenced.add(token_match.group("ident").casefold())
  return [
      col.source_name
      for col in base_columns
      if col.source_name.casefold() in referenced
  ]


def _resolve_generated_columns(columns: Sequence[ColumnModel]) -> None:
  """Populates `depends_on` on generated columns.

  Runs once all columns of the table have been compiled so forward column
  references are available.

  Args:
    columns: Compiled columns of the table, in position order (mutated).
  """
  base_columns = [col for col in columns if col.generated is None]
  for col in columns:
    if col.generated is None:
      continue
    col.generated.depends_on = _column_references(
        col.generated.source_expression, base_columns
    )


def _warn_generated_layout_columns(
    target_partitioning: Sequence[str],
    target_clustering: Sequence[str],
    columns_by_source_name: Mapping[str, ColumnModel],
    *,
    table_name: str = "",
) -> None:
  """Warns when generated columns are kept as BigQuery partition/clustering keys.

  The layout is kept (the column is physical on both engines), but a NULL
  partition key silently lands rows in BigQuery's `__NULL__` partition, so
  every writer must compute the column; the warning makes that visible at
  build time.

  Args:
    target_partitioning: Selected BigQuery partition column(s), source names.
    target_clustering: Selected BigQuery clustering columns, source names.
    columns_by_source_name: Case-folded lookup map from source column name to
      ColumnModel.
    table_name: Source table FQN included in the stderr warning.
  """
  generated_keys = [
      name
      for name in [*target_partitioning, *target_clustering]
      if (col := columns_by_source_name.get(name.casefold())) is not None
      and col.generated is not None
  ]
  if not generated_keys:
    return
  prefix = f"{table_name}: " if table_name else ""
  sys.stderr.write(
      f"Warning: {prefix}Generated column(s) {generated_keys} used as BigQuery"
      " partitioning / clustering key(s); BigQuery stores no generation"
      " expression, so every writer must compute the column"
      " (compute-on-write, see the generated column DDL pattern).\n"
  )


def _keep_first_identity_column(
    columns: Sequence[ColumnModel], *, table_name: str = ""
) -> None:
  """Clears `identity` on every identity column after the first.

  BigQuery allows at most one identity column per table. The mapping is
  binding for the generated DDL, so the choice is made here (first identity
  column in position order) and reported on stderr, instead of leaving the
  SQL translator and the `is_identity` verification to disagree.

  Args:
    columns: Compiled columns of the table, in position order (mutated).
    table_name: Source table FQN included in the stderr warning.
  """
  identity_columns = [col for col in columns if col.identity is not None]
  if len(identity_columns) <= 1:
    return
  dropped = [col.target_name for col in identity_columns[1:]]
  for col in identity_columns[1:]:
    col.identity = None
  prefix = f"{table_name}: " if table_name else ""
  sys.stderr.write(
      f"Warning: {prefix}BigQuery allows one identity column per table;"
      f" keeping {identity_columns[0].target_name} and dropping identity on"
      f" {dropped} (declared as plain INT64).\n"
  )


class ColumnModel(pydantic.BaseModel):
  """tables.yaml Column model.

  Attributes:
    source_name: Source column identifier in Databricks Unity Catalog.
    source_type: BQMS source type representation dictionary, or None.
    target_name: Transformed target column identifier in BigQuery.
    target_type: BQMS target type representation dictionary, or None.
    description: BigQuery column description: the column comment followed by the
      metadata tags of the column (see `format_column_description`).
    not_null: Flag indicating whether column has a NOT NULL constraint.
    source_default: Column DEFAULT expression as written in Databricks, or None.
    target_default: Column DEFAULT expression in BigQuery GoogleSQL, set only
      when the source default could be translated mechanically; None otherwise.
    identity: Identity column specification, or None.
    generated: Generated column specification (`GENERATED ALWAYS AS (<expr>)`),
      or None.
    source_comment: Databricks column comment, set only when the column also has
      metadata tags (`description` then holds both and may be cut), or None.
    source_tags: Metadata (non-governed) Databricks column tags that
      `description` was built from, or None.
  """

  source_name: str = pydantic.Field(
      serialization_alias="sourceName", validation_alias="source_name"
  )
  source_type: dict[str, Any] | None = pydantic.Field(
      default=None,
      alias="sourceType",
  )
  target_name: str = pydantic.Field(
      serialization_alias="targetName", validation_alias="target_name"
  )
  target_type: dict[str, Any] | None = pydantic.Field(
      default=None,
      alias="targetType",
  )
  description: str | None = pydantic.Field(default=None)
  not_null: bool | None = pydantic.Field(
      default=None,
      alias="notNull",
  )
  source_default: str | None = pydantic.Field(
      default=None,
      alias="sourceDefault",
  )
  target_default: str | None = pydantic.Field(
      default=None,
      alias="targetDefault",
  )
  identity: IdentityModel | None = pydantic.Field(default=None)
  generated: GeneratedModel | None = pydantic.Field(default=None)
  source_comment: str | None = pydantic.Field(
      default=None,
      alias="sourceComment",
  )
  source_tags: dict[str, str] | None = pydantic.Field(
      default=None,
      alias="sourceTags",
  )

  model_config = pydantic.ConfigDict(
      populate_by_name=True,
      serialize_by_alias=True,
  )


class TableMappingModel(pydantic.BaseModel):
  """tables.yaml Table mapping model.

  Attributes:
    source_name: Fully-qualified source table name (catalog.schema.relation).
    target_name: Fully-qualified target table name (project.dataset.relation).
    source_partitioning_columns: Partitioning columns in source table.
    target_partitioning_columns: Transformed partitioning columns in target.
    target_clustering_columns: Transformed clustering columns in target.
    source_primary_key_columns: Primary key columns in source table.
    source_locations: Storage or external table source paths.
    target_locations: Destination Cloud Storage paths.
    description: Optional table comment or description.
    ddl_path: Optional path to external DDL file.
    target_architecture: Target architecture identifier (e.g. bq_native).
    target_format: Target storage format (e.g. bigquery).
    labels: Converted BigQuery table labels dictionary.
    source_tags: Original Databricks source table tags dictionary.
    columns: Ordered list of column transformations.
  """

  source_name: str = pydantic.Field(
      serialization_alias="sourceName", validation_alias="source_name"
  )
  target_name: str = pydantic.Field(
      serialization_alias="targetName", validation_alias="target_name"
  )
  source_partitioning_columns: list[str] | None = pydantic.Field(
      default=None,
      alias="sourcePartitioningColumns",
  )
  target_partitioning_columns: list[str] | None = pydantic.Field(
      default=None,
      alias="targetPartitioningColumns",
  )
  target_clustering_columns: list[str] | None = pydantic.Field(
      default=None,
      alias="targetClusteringColumns",
  )
  source_primary_key_columns: list[str] | None = pydantic.Field(
      default=None,
      alias="sourcePrimaryKeyColumns",
  )
  source_locations: list[str] | None = pydantic.Field(
      default=None,
      alias="sourceLocations",
  )
  target_locations: list[str] | None = pydantic.Field(
      default=None,
      alias="targetLocations",
  )
  description: str | None = pydantic.Field(default=None)
  ddl_path: str | None = pydantic.Field(
      default=None,
      alias="ddlPath",
  )
  target_architecture: str | None = pydantic.Field(
      default=None,
      alias="targetArchitecture",
  )
  target_format: str | None = pydantic.Field(
      default=None,
      alias="targetFormat",
  )
  labels: dict[str, str] | None = pydantic.Field(default=None)
  source_tags: dict[str, str] | None = pydantic.Field(
      default=None,
      alias="sourceTags",
  )
  columns: list[ColumnModel] = pydantic.Field(default_factory=list)

  model_config = pydantic.ConfigDict(
      populate_by_name=True,
      serialize_by_alias=True,
  )


def _resolve_target_columns(
    source_columns: Sequence[str] | None,
    add_columns: Sequence[str] | None,
    remove_columns: Sequence[str] | None,
) -> list[str]:
  """Resolves target columns with addition precedence and exclusion filtering.

  When add_columns is specified, it completely replaces the source columns.
  Otherwise, source_columns are used as the baseline. In both cases, any
  columns listed in remove_columns are excluded, while preserving original
  order.

  Args:
    source_columns: Baseline source column names.
    add_columns: Explicit columns to add/replace from mapping rule.
    remove_columns: Column names to exclude.

  Returns:
    List of resolved target column names.
  """
  remove_set = set(remove_columns or ())
  candidates = (
      add_columns if add_columns is not None else (source_columns or ())
  )
  return [col for col in candidates if col not in remove_set]


def _has_target_type_in(
    col: ColumnModel | None, allowed: frozenset[str]
) -> bool:
  """Checks whether a column's BigQuery target type belongs to `allowed`."""
  if col is None:
    return False
  target_type_name = (col.target_type or {}).get("name", "").upper()
  return target_type_name in allowed


def _drop_identity_candidates(
    partition_candidates: Sequence[str],
    clustering_candidates: Sequence[str],
    columns_by_source_name: Mapping[str, ColumnModel],
    *,
    table_name: str = "",
) -> tuple[list[str], list[str]]:
  """Removes identity columns from the partition and clustering candidates.

  BigQuery does not support partitioning or clustering on an identity column;
  every dropped column is reported once on stderr.

  Args:
    partition_candidates: Candidate source partition column names.
    clustering_candidates: Candidate source clustering column names.
    columns_by_source_name: Case-folded lookup map from source column name to
      ColumnModel.
    table_name: Source table FQN included in the stderr warning.

  Returns:
    A tuple of (partition_candidates, clustering_candidates) without identity
    columns, in their original order.
  """

  def is_identity(col_name: str) -> bool:
    col = columns_by_source_name.get(col_name.casefold())
    return col is not None and col.identity is not None

  dropped = list(
      dict.fromkeys(
          c
          for c in [*partition_candidates, *clustering_candidates]
          if is_identity(c)
      )
  )
  if dropped:
    prefix = f"{table_name}: " if table_name else ""
    sys.stderr.write(
        f"Warning: {prefix}Dropping identity column(s) {dropped}: BigQuery"
        " does not support partitioning or clustering on identity columns.\n"
    )
  return (
      [c for c in partition_candidates if not is_identity(c)],
      [c for c in clustering_candidates if not is_identity(c)],
  )


def _emit_partition_and_clustering_warnings(
    *,
    table_name: str,
    initial_partition_cols: Sequence[str],
    target_partitioning: Sequence[str],
    demoted_to_clustering: Sequence[str],
    dropped_unsupported: Sequence[str],
    combined_clustering: Sequence[str],
) -> None:
  """Writes diagnostic stderr warnings for partition and clustering rewrites.

  Args:
    table_name: Source table FQN included in the warnings (may be empty).
    initial_partition_cols: Source partition candidates before any rule ran.
    target_partitioning: Partition column(s) kept for BigQuery.
    demoted_to_clustering: Partition columns that became clustering columns.
    dropped_unsupported: Columns dropped because BigQuery cannot cluster on
      their target type.
    combined_clustering: Clustering columns before the 4-column cap.
  """
  prefix = f"{table_name}: " if table_name else ""
  if demoted_to_clustering:
    sys.stderr.write(
        f"Warning: {prefix}Demoting partition column(s)"
        f" {list(demoted_to_clustering)} to clustering to satisfy BigQuery"
        " partitioning constraints.\n"
    )
  if dropped_unsupported:
    sys.stderr.write(
        f"Warning: {prefix}Dropping column(s) with unsupported BigQuery"
        f" clustering types: {list(dropped_unsupported)}.\n"
    )
  if initial_partition_cols and not target_partitioning:
    sys.stderr.write(
        f"Warning: {prefix}Table becomes unpartitioned in BigQuery after"
        " dropping or demoting partition column(s)"
        f" {list(initial_partition_cols)}.\n"
    )
  if len(combined_clustering) > _MAX_BQ_CLUSTERING_COLUMNS:
    dropped_overflow = list(combined_clustering[_MAX_BQ_CLUSTERING_COLUMNS:])
    sys.stderr.write(
        f"Warning: {prefix}Truncating clustering columns to"
        f" {_MAX_BQ_CLUSTERING_COLUMNS}; dropped {dropped_overflow}.\n"
    )


def _apply_bq_partition_and_clustering_rules(
    partition_candidates: Sequence[str],
    clustering_candidates: Sequence[str],
    columns_by_source_name: Mapping[str, ColumnModel],
    *,
    table_name: str = "",
) -> tuple[list[str], list[str]]:
  """Applies BigQuery partitioning and clustering constraints.

  - Keeps the first partition candidate as the sole BigQuery partition column if
    its target type is INT64, DATE, TIMESTAMP, or DATETIME.
  - Promotes any remaining partition columns (or all partition columns when the
    first column is not supported) ahead of `clustering_candidates`.
  - Drops identity columns from both candidate lists first (see
    `_drop_identity_candidates`).
  - Filters out columns whose target type is not supported by BigQuery
    clustering, deduplicates clustering columns, removes any column already
    selected as the BigQuery partition column, and caps the result at 4 columns.
  - Warns on stderr when columns are demoted, dropped, or truncated, and when
    a partitioned source table ends up with no BigQuery partition column.
  - Warns on stderr (without dropping them) when generated columns are kept
    as partition / clustering keys, because every writer must compute them.

  Args:
    partition_candidates: Candidate source partition column names.
    clustering_candidates: Candidate source clustering column names.
    columns_by_source_name: Case-folded lookup map from source column name to
      ColumnModel.
    table_name: Source table FQN included in diagnostic stderr warnings.

  Returns:
    A tuple of (target_partitioning_columns, target_clustering_columns) using
    source column names (prior to rename remapping).
  """
  initial_partition_cols = list(partition_candidates)
  partition_candidates, clustering_candidates = _drop_identity_candidates(
      partition_candidates,
      clustering_candidates,
      columns_by_source_name,
      table_name=table_name,
  )
  target_partitioning: list[str] = []
  overflow_clustering: list[str] = []

  if partition_candidates:
    first_col = partition_candidates[0]
    col_model = columns_by_source_name.get(first_col.casefold())
    if _has_target_type_in(col_model, _BQ_SUPPORTED_PARTITION_TARGET_TYPES):
      target_partitioning = [first_col]
      overflow_clustering = list(partition_candidates[1:])
    else:
      overflow_clustering = list(partition_candidates)

  target_partitioning_folded = {c.casefold() for c in target_partitioning}
  deduped_clustering: list[str] = []
  seen_folded: set[str] = set()
  for col_name in [*overflow_clustering, *clustering_candidates]:
    folded = col_name.casefold()
    if folded not in target_partitioning_folded and folded not in seen_folded:
      seen_folded.add(folded)
      deduped_clustering.append(col_name)

  combined_clustering: list[str] = []
  dropped_unsupported: list[str] = []
  for col_name in deduped_clustering:
    col = columns_by_source_name.get(col_name.casefold())
    if _has_target_type_in(col, _BQ_SUPPORTED_CLUSTERING_TARGET_TYPES):
      combined_clustering.append(col_name)
    else:
      dropped_unsupported.append(col_name)

  # Only columns that actually survive as clustering columns are "demoted";
  # overflow partition columns with unclusterable types (e.g. JSON) are
  # reported under `dropped_unsupported` instead.
  overflow_folded = {c.casefold() for c in overflow_clustering}
  demoted_to_clustering = [
      c for c in combined_clustering if c.casefold() in overflow_folded
  ]
  _emit_partition_and_clustering_warnings(
      table_name=table_name,
      initial_partition_cols=initial_partition_cols,
      target_partitioning=target_partitioning,
      demoted_to_clustering=demoted_to_clustering,
      dropped_unsupported=dropped_unsupported,
      combined_clustering=combined_clustering,
  )
  final_clustering = combined_clustering[:_MAX_BQ_CLUSTERING_COLUMNS]
  _warn_generated_layout_columns(
      target_partitioning,
      final_clustering,
      columns_by_source_name,
      table_name=table_name,
  )

  return (target_partitioning, final_clustering)


def _apply_nested_not_null(type_spec: Any, uc_type: Any) -> None:
  """Copies nested NOT NULL flags from a Unity Catalog type_json into a type spec.

  For every struct field whose Unity Catalog entry has `"nullable": false`,
  sets `notNull: true` on the matching `fields[]` entry of `type_spec`.
  Structs and arrays of structs are walked recursively; array elements
  themselves and map types are left unchanged.

  Args:
    type_spec: BQMS type dictionary (`name`, optional `fields`/`elementType`),
      mutated in place.
    uc_type: Parsed `type_json["type"]` value (dict for struct/array, str for
      primitives).
  """
  if not isinstance(type_spec, Mapping) or not isinstance(uc_type, Mapping):
    return
  uc_kind = uc_type.get("type")
  if (
      uc_kind == "struct"
      and _is_json_array(type_spec.get("fields"))
      and _is_json_array(uc_type.get("fields"))
  ):
    uc_fields = {
        f.get("name"): f for f in uc_type["fields"] if isinstance(f, Mapping)
    }
    for field_spec in type_spec["fields"]:
      if not isinstance(field_spec, dict):
        continue
      uc_field = uc_fields.get(field_spec.get("name"))
      if uc_field is None:
        continue
      nullable = uc_field.get("nullable")
      if nullable is not None and not nullable:
        field_spec["notNull"] = True
      _apply_nested_not_null(field_spec.get("type"), uc_field.get("type"))
  elif uc_kind == "array" and isinstance(type_spec.get("elementType"), Mapping):
    _apply_nested_not_null(type_spec["elementType"], uc_type.get("elementType"))


# Column DEFAULT expressions that `tablemap build` translates itself. Zero-
# argument Databricks functions, keyed by lower-cased name without parentheses
# (Databricks accepts both `current_user()` and `CURRENT_USER`), mapped to the
# BigQuery spelling per target type name. A function whose BigQuery result type
# does not match the target column type (e.g. `current_timestamp()` on a
# column that maps to STRING) is not translated. CURRENT_DATETIME() and
# CURRENT_DATE() evaluate in UTC, so those entries assume a UTC Databricks
# session; the mapping payload reference documents the non-UTC case.
_DEFAULT_FUNCTION_MAP: Mapping[str, Mapping[str, str]] = {
    "current_timestamp": {
        "TIMESTAMP": "CURRENT_TIMESTAMP()",
        "DATETIME": "CURRENT_DATETIME()",
    },
    "now": {
        "TIMESTAMP": "CURRENT_TIMESTAMP()",
        "DATETIME": "CURRENT_DATETIME()",
    },
    "current_date": {"DATE": "CURRENT_DATE()"},
    "current_user": {"STRING": "SESSION_USER()"},
    "session_user": {"STRING": "SESSION_USER()"},
    "uuid": {"STRING": "GENERATE_UUID()"},
    "rand": {"FLOAT64": "RAND()"},
}

# Typed literal keywords (`DATE '2026-01-01'`) and the BigQuery type they
# produce; the literal is translated only onto a column of that type.
_TYPED_LITERAL_TYPES: Mapping[str, str] = {
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "timestamp_ltz": "TIMESTAMP",
    "timestamp_ntz": "DATETIME",
}
_TYPED_LITERAL_RE = re.compile(
    r"^(?P<keyword>[a-z_]+)\s*(?P<literal>'[^']*')$", re.IGNORECASE
)

# Literals spelled identically in Databricks and GoogleSQL: quoted strings,
# plain numbers, booleans and NULL. Spark-only spellings (type suffixes such as
# `0L` or `1.5D`, hex `X'0A'`) deliberately do not match.
_PORTABLE_LITERAL_RE = re.compile(
    r"""^(?:
        '(?:[^'\\]|\\.)*'                       # 'string'
      | "(?:[^"\\]|\\.)*"                       # "string"
      | -?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?         # number
      | true | false | null
    )$""",
    re.IGNORECASE | re.VERBOSE,
)


def _translate_default(
    source_default: str | None, target_type: Mapping[str, Any] | None
) -> str | None:
  """Returns the GoogleSQL form of a Databricks column DEFAULT, if mechanical.

  Only expressions whose translation needs no judgement are handled here:
  portable literals, typed DATE/TIMESTAMP literals on a matching column type,
  and known zero-argument functions whose BigQuery equivalent matches the
  target column type. Everything else returns None and is left to the SQL
  translation skill, which sees the untranslated `sourceDefault`.

  Args:
    source_default: The Databricks DEFAULT expression, or None.
    target_type: The compiled BQMS target type of the column, or None.
  """
  if source_default is None:
    return None
  target_name = (
      str(target_type.get("name") or "").upper()
      if isinstance(target_type, Mapping)
      else ""
  )
  function_key = source_default.lower().replace(" ", "").removesuffix("()")
  if function_key in _DEFAULT_FUNCTION_MAP:
    return _DEFAULT_FUNCTION_MAP[function_key].get(target_name)
  typed_literal = _TYPED_LITERAL_RE.match(source_default)
  if typed_literal:
    literal_type = _TYPED_LITERAL_TYPES.get(
        typed_literal.group("keyword").lower()
    )
    if literal_type is None or literal_type != target_name:
      return None
    return f"{literal_type} {typed_literal.group('literal')}"
  if _PORTABLE_LITERAL_RE.match(source_default):
    return source_default
  return None


def _compile_column(
    raw_column: Mapping[str, Any],
    *,
    table_context: Mapping[str, str],
    config: config_parser.Config,
    global_type_conversions: dict[str, Any],
) -> ColumnModel:
  """Compiles a single column schema definition into a ColumnModel.

  Args:
    raw_column: Source column dictionary from JSON schema dump.
    table_context: Table context dictionary containing database, schema, and
      relation.
    config: Loaded table mapping configuration.
    global_type_conversions: Global type conversion dictionary.

  Returns:
    The compiled ColumnModel instance.
  """
  if not isinstance(raw_column, Mapping):
    raise TypeError(
        "Column schema definition must be a mapping, got"
        f" {type(raw_column).__name__}"
    )

  col_name = raw_column.get("name")
  type_text = raw_column.get("type_text") or raw_column.get("type", "")

  source_type = (
      type_mapper.parse_to_bqms_source_type(type_text) if type_text else None
  )

  col_context: dict[str, str] = {
      **table_context,
      "attribute": str(col_name or ""),
      "type": str(type_text or ""),
  }
  target_col = config.apply_attribute_rules(col_context)
  target_col_name = str(target_col.get("attribute") or col_name or "")

  override_type = target_col.get(config_parser.OVERRIDE_TYPE_KEY)
  if override_type:
    target_type = type_mapper.parse_to_bqms_target_type(
        str(override_type), global_type_conversions
    )
  elif type_text:
    target_type = type_mapper.parse_to_bqms_target_type(
        type_text, global_type_conversions
    )
  else:
    target_type = None

  comment = raw_column.get("comment") or raw_column.get("description")
  source_tags = _normalize_tags(raw_column.get("tags"))
  col_desc, col_desc_cut = format_column_description(comment, source_tags)
  # Kept apart so that SQL translation never has to split `description`.
  source_comment = None
  if source_tags and isinstance(comment, str) and comment.strip():
    source_comment = _COMMENT_LINE_BREAKS.sub("\n", comment).strip()
  if col_desc_cut:
    tags_note = "; sourceTags keeps every tag" if source_tags else ""
    sys.stderr.write(
        f"Warning: {table_context.get('database')}."
        f"{table_context.get('schema')}.{table_context.get('relation')}."
        f"{col_name}: column description cut to"
        f" {_COLUMN_DESCRIPTION_MAX_LENGTH} characters, the BigQuery"
        f" limit{tags_note}.\n"
    )

  # Unity Catalog `type_json` carries what the flat column record lacks:
  # nested (STRUCT field) NOT NULL, the column DEFAULT expression
  # (`metadata.CURRENT_DEFAULT`), the identity definition
  # (`metadata.delta.identity.*`) and the generation expression
  # (`metadata.delta.generationExpression`). Decode it once for all four.
  raw_type_json = raw_column.get("type_json")
  uc_type_json: object = None
  if isinstance(raw_type_json, str) and raw_type_json:
    try:
      uc_type_json = json.loads(raw_type_json)
    except ValueError:
      uc_type_json = None
  if isinstance(uc_type_json, Mapping):
    _apply_nested_not_null(source_type, uc_type_json.get("type"))
    _apply_nested_not_null(target_type, uc_type_json.get("type"))
  source_default = _extract_uc_metadata_expr(
      uc_type_json, _DEFAULT_EXPRESSION_META_KEY
  )
  target_default = _translate_default(source_default, target_type)

  # In BQMS tables.yaml, notNull is only emitted when True; nullable columns
  # omit the field entirely.
  is_nullable = raw_column.get("nullable")
  is_not_null = raw_column.get("not_null")
  not_null = (
      True
      if is_not_null or (is_nullable is not None and not is_nullable)
      else None
  )

  return ColumnModel(
      source_name=str(col_name or ""),
      source_type=source_type,
      target_name=target_col_name,
      target_type=target_type,
      description=col_desc,
      not_null=not_null,
      source_default=source_default,
      target_default=target_default,
      identity=_extract_identity(uc_type_json),
      generated=_extract_generated_model(uc_type_json),
      source_comment=source_comment,
      source_tags=source_tags or None,
  )


def _is_json_array(val: object) -> TypeGuard[Sequence[Any]]:
  """Returns True when `val` is a non-string/bytes Sequence."""
  return isinstance(val, Sequence) and not isinstance(
      val, (str, bytes, bytearray)
  )


def _extract_column_names(raw_items: Any) -> list[str]:
  """Extracts column names from a sequence of strings or column mappings."""
  if not _is_json_array(raw_items):
    return []
  names: list[str] = []
  for item in raw_items:
    if isinstance(item, str) and item:
      names.append(item)
    elif isinstance(item, Mapping) and item.get("name"):
      names.append(str(item["name"]))
  return names


def _extract_partition_columns(data: Mapping[str, Any]) -> list[str]:
  """Extracts partition column names from Unity Catalog or Hive records."""
  explicit = _extract_column_names(
      data.get("partition_columns") or data.get("partitioning_columns")
  )
  if explicit:
    return explicit

  raw_columns = data.get("columns")
  if not _is_json_array(raw_columns):
    return []

  partitioned_cols = [
      col
      for col in raw_columns
      if isinstance(col, Mapping) and col.get("partition_index") is not None
  ]
  partitioned_cols.sort(key=lambda col: int(col["partition_index"]))
  return [str(col["name"]) for col in partitioned_cols if col.get("name")]


def _extract_clustering_columns(data: Mapping[str, Any]) -> list[str]:
  """Extracts clustering column names from top-level field or properties."""
  explicit = _extract_column_names(data.get("clustering_columns"))
  if explicit:
    return explicit

  properties = data.get("properties")
  if not isinstance(properties, Mapping):
    return []

  raw_clustering = properties.get("clusteringColumns")
  if isinstance(raw_clustering, str) and raw_clustering.strip().startswith("["):
    try:
      raw_clustering = json.loads(raw_clustering)
    except json.JSONDecodeError:
      return []

  if not _is_json_array(raw_clustering):
    return []

  cols: list[str] = []
  for entry in raw_clustering:
    if isinstance(entry, str) and entry:
      cols.append(entry)
    elif _is_json_array(entry):
      parts = [str(p) for p in entry if p]
      if parts:
        cols.append(".".join(parts))
  return cols


def _extract_primary_key_columns(data: Mapping[str, Any]) -> list[str]:
  """Extracts primary key column names from explicit field or constraints."""
  explicit = _extract_column_names(data.get("primary_key_columns"))
  if explicit:
    return explicit

  constraints = data.get("table_constraints")
  if not _is_json_array(constraints):
    return []

  pks: list[str] = []
  for constraint in constraints:
    if isinstance(constraint, Mapping):
      pk_constraint = constraint.get("primary_key_constraint")
      if isinstance(pk_constraint, Mapping):
        pks.extend(_extract_column_names(pk_constraint.get("child_columns")))
  return pks


def _compile_partition_and_clustering(
    data: Mapping[str, Any],
    target_context: Mapping[str, Any],
    columns: Sequence[ColumnModel],
    *,
    table_name: str = "",
) -> tuple[list[str], list[str], list[str]]:
  """Resolves source and target partitioning and clustering columns.

  Args:
    data: Raw source table metadata dictionary.
    target_context: Transformed target context from relation mapping rules.
    columns: Compiled ColumnModel instances for the table.
    table_name: Source table FQN included in diagnostic stderr warnings.

  Returns:
    A tuple of (source_partitioning, target_partitioning, target_clustering).
  """
  source_partitioning = _extract_partition_columns(data)
  partition_cfg = (target_context.get("partition") or {}).get("simple") or {}
  partition_candidates = _resolve_target_columns(
      source_partitioning,
      partition_cfg.get("add"),
      partition_cfg.get("remove"),
  )

  source_clustering = _extract_clustering_columns(data)
  clustering_cfg = target_context.get("clustering") or {}
  clustering_candidates = _resolve_target_columns(
      source_clustering,
      clustering_cfg.get("add"),
      clustering_cfg.get("remove"),
  )

  columns_by_source_name = {col.source_name.casefold(): col for col in columns}
  target_partitioning, target_clustering = (
      _apply_bq_partition_and_clustering_rules(
          partition_candidates,
          clustering_candidates,
          columns_by_source_name,
          table_name=table_name,
      )
  )

  col_rename_map = {
      col.source_name.casefold(): col.target_name for col in columns
  }
  return (
      source_partitioning,
      [col_rename_map.get(col.casefold(), col) for col in target_partitioning],
      [col_rename_map.get(col.casefold(), col) for col in target_clustering],
  )


def _compile_table_payload(
    data: Mapping[str, Any],
    *,
    config: config_parser.Config,
    global_convert: dict[str, Any],
) -> tuple[dict[str, str], dict[str, Any]]:
  """Compiles a single table schema definition into a tables.yaml dictionary.

  Args:
    data: Raw source table metadata dictionary.
    config: Loaded table mapping configuration.
    global_convert: Global type conversion dictionary.

  Returns:
    A tuple of (context_dictionary, cleaned_tables_yaml_dictionary).
  """
  if not isinstance(data, Mapping):
    raise TypeError(
        f"Table schema data must be a mapping, got {type(data).__name__}"
    )

  source_locations: list[str] = []
  if data.get("storage_location"):
    source_locations.append(str(data["storage_location"]))
  elif data.get("location"):
    source_locations.append(str(data["location"]))

  context: dict[str, str] = {
      "database": str(data.get("catalog_name") or ""),
      "schema": str(data.get("schema_name") or ""),
      "relation": str(data.get("name") or ""),
  }
  if source_locations:
    context["uri"] = source_locations[0]

  target_context = config.apply_relation_rules(context)

  source_name = (
      f"{context['database']}.{context['schema']}.{context['relation']}"
  )
  target_name = (
      f"{target_context['database']}."
      f"{target_context['schema']}."
      f"{target_context['relation']}"
  )

  source_pks: list[str] = _extract_primary_key_columns(data)

  target_locations: list[str] = []
  ext_locs = target_context.get("external_locations")
  if isinstance(ext_locs, list) and ext_locs:
    target_locations.extend(str(loc) for loc in ext_locs if loc)
  elif target_context.get("gcs_data_path"):
    target_locations.append(str(target_context["gcs_data_path"]))

  raw_columns = data.get("columns") or []
  columns = [
      _compile_column(
          col,
          table_context=context,
          config=config,
          global_type_conversions=global_convert,
      )
      for col in raw_columns
  ]
  _keep_first_identity_column(columns, table_name=source_name)
  _resolve_generated_columns(columns)

  source_partitioning, target_partitioning, target_clustering = (
      _compile_partition_and_clustering(
          data, target_context, columns, table_name=source_name
      )
  )

  source_tags = _normalize_tags(data.get("tags"))
  try:
    labels = tags_to_labels(source_tags)
  except ValueError as e:
    # Tags that cannot become labels must not stop the whole build: the table
    # gets no labels, and sourceTags keeps the tags for review.
    sys.stderr.write(f"Warning: {source_name}: no labels written: {e}\n")
    labels = {}

  table_model = TableMappingModel(
      source_name=source_name,
      target_name=target_name,
      source_partitioning_columns=source_partitioning or None,
      target_partitioning_columns=target_partitioning or None,
      target_clustering_columns=target_clustering or None,
      source_primary_key_columns=source_pks or None,
      source_locations=source_locations or None,
      target_locations=target_locations or None,
      description=data.get("comment") or data.get("description"),
      ddl_path=target_context.get("ddl_path") or data.get("ddl_path"),
      target_architecture=target_context.get("target_architecture"),
      target_format=target_context.get("target_format"),
      labels=labels or None,
      source_tags=source_tags or None,
      columns=columns,
  )

  raw_dict = table_model.model_dump(by_alias=True, exclude_none=True)
  cleaned = _clean_payload(raw_dict)
  cleaned_dict: dict[str, Any] = cleaned if isinstance(cleaned, dict) else {}
  return context, cleaned_dict


class BuildError(ValueError):
  """Raised when `tablemap build` cannot produce consistent mappings."""


def _hms_workspace_namespace(file_path: pathlib.Path) -> str | None:
  """Returns the Hive Metastore namespace derived from a dump file path.

  `dbx-dumper` writes each workspace's Hive Metastore tables to
  `.../workspaces/<workspace>/metadata/tables-raw.jsonl`; such files map to
  namespace `hms-ws-<workspace>`.

  Args:
    file_path: Path of a tables-raw.jsonl file.

  Returns:
    `hms-ws-<workspace>`, or None if `file_path` is not in that layout.
  """
  parts = file_path.absolute().parts
  if len(parts) >= 4 and parts[-2] == "metadata" and parts[-4] == "workspaces":
    return _HMS_WORKSPACE_NAMESPACE_PREFIX + parts[-3]
  return None


def _record_namespace(
    record: Mapping[str, object],
    *,
    file_path: pathlib.Path,
    namespace_override: str | None,
    source_ref: str,
) -> str:
  """Returns the mappings namespace of a tables-raw.jsonl record.

  Unity Catalog records map to `uc-<metastore_id>`. Hive Metastore records
  (catalog `hive_metastore`) carry no metastore ID; they map to
  `hms-ws-<workspace>` when they come from
  `.../workspaces/<workspace>/metadata/tables-raw.jsonl` and otherwise need an
  explicit namespace. `namespace_override` (from `--namespace`) wins for all
  records.

  Args:
    record: Raw source table metadata record.
    file_path: The tables-raw.jsonl file the record was read from.
    namespace_override: Namespace passed with `--namespace`, if any.
    source_ref: `<file>:<line>` of the record, used in error messages.

  Returns:
    The validated namespace.

  Raises:
    BuildError: If no namespace can be derived from the record.
    ValueError: If the namespace is not a valid directory name.
  """
  if namespace_override is not None:
    return resolver.validate_namespace(namespace_override)
  catalog = str(record.get("catalog_name") or "")
  table = f"{catalog}.{record.get('schema_name')}.{record.get('name')}"
  if catalog.casefold() == _HIVE_METASTORE_CATALOG:
    hms_namespace = _hms_workspace_namespace(file_path)
    if hms_namespace is None:
      raise BuildError(
          f"Table {table!r} ({source_ref}) is a Hive Metastore table outside"
          " a <dump>/workspaces/<workspace>/metadata/ directory. Only dumps"
          " in the dbx-dumper layout are supported."
      )
    return resolver.validate_namespace(hms_namespace)
  metastore_id = record.get("metastore_id")
  if not isinstance(metastore_id, str) or not metastore_id.strip():
    raise BuildError(
        f"Table {table!r} ({source_ref}) has no metastore_id to derive a"
        " namespace from; pass --namespace."
    )
  return resolver.validate_namespace(
      _UNITY_CATALOG_NAMESPACE_PREFIX + metastore_id.strip()
  )


def _resolve_source_dir(
    args: argparse.Namespace, project_root: pathlib.Path
) -> pathlib.Path:
  """Returns `--source-dir`, or the system root from `environments.yaml`.

  Args:
    args: Parsed CLI arguments for `build`.
    project_root: Root directory of the migration project.

  Returns:
    The validated source dump directory path.

  Raises:
    BuildError: If `--source-dir` is combined with `--env` or `--account-id`,
      or if `environments.yaml` cannot resolve the source system.
    FileNotFoundError: If the resolved source directory does not exist.
    NotADirectoryError: If the resolved source path is not a directory.
  """
  if args.source_dir:
    if args.env or args.account_id:
      raise BuildError(
          "--source-dir cannot be combined with --env or --account-id"
      )
    source_path = pathlib.Path(args.source_dir)
  else:
    try:
      source_path = environments_config.resolve_system_root(
          project_root,
          args.env,
          technology=args.technology,
          account_id=args.account_id,
      )
    except (environments_config.ConfigError, pydantic.ValidationError) as e:
      environments_file = (
          project_root / "source" / environments_config.ENVIRONMENTS_FILE_NAME
      )
      raise BuildError(
          f"Cannot resolve the source directory from {environments_file}: {e}"
      ) from e
  if not source_path.exists():
    raise FileNotFoundError(f"Source directory '{source_path}' does not exist.")
  if not source_path.is_dir():
    raise NotADirectoryError(f"Source path '{source_path}' is not a directory.")
  return source_path


def _iter_jsonl_records(
    file_path: pathlib.Path,
) -> Iterator[tuple[int, dict[str, Any]]]:
  """Yields `(line_num, record)` for each valid JSON line in `file_path`."""
  try:
    with file_path.open("r", encoding="utf-8") as handle:
      for line_num, line in enumerate(handle, start=1):
        stripped = line.strip()
        if not stripped:
          continue
        try:
          yield line_num, json.loads(stripped)
        except json.JSONDecodeError as e:
          sys.stderr.write(
              f"Warning: Skipping unreadable line {line_num} in"
              f" '{file_path}': {e}\n"
          )
  except (UnicodeDecodeError, OSError) as e:
    sys.stderr.write(f"Warning: Skipping unreadable file '{file_path}': {e}\n")


@dataclasses.dataclass(frozen=True)
class _CompiledMapping:
  """A compiled table mapping waiting to be written.

  Attributes:
    source_name: The mapping's `sourceName`.
    source_ref: `<file>:<line>` of the tables-raw.jsonl record.
    payload: The tables.yaml payload.
  """

  source_name: str
  source_ref: str
  payload: Mapping[str, object]


def _add_mapping(
    namespace_mappings: MutableMapping[pathlib.PurePosixPath, _CompiledMapping],
    rel_path: pathlib.PurePosixPath,
    mapping: _CompiledMapping,
    *,
    namespace: str,
) -> None:
  """Adds `mapping` at `rel_path`, failing if another table cleans to it.

  Args:
    namespace_mappings: Compiled mappings of `namespace`, keyed by path relative
      to the namespace directory; updated in place.
    rel_path: Path of `mapping` relative to the namespace directory.
    mapping: The compiled mapping to add.
    namespace: Namespace of `namespace_mappings`, used in error messages.

  Raises:
    BuildError: If another table already maps to `rel_path`.
  """
  previous = namespace_mappings.get(rel_path)
  if previous is not None:
    raise BuildError(
        f"Tables {previous.source_name!r} ({previous.source_ref}) and"
        f" {mapping.source_name!r} ({mapping.source_ref}) both map to"
        f" '{namespace}/{rel_path}' after BQMS file name cleaning; rename one"
        " of them, or build them into different namespaces."
    )
  namespace_mappings[rel_path] = mapping


def _write_staged_namespace_mappings(
    staging: pathlib.Path,
    mappings: Mapping[pathlib.PurePosixPath, _CompiledMapping],
) -> None:
  """Writes per-table YAMLs and the combined `tables.yaml` into `staging`."""
  ordered_items = sorted(mappings.items())
  for rel_path, mapping in ordered_items:
    out_path = staging.joinpath(*rel_path.parts)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(
        yaml.safe_dump(
            dict(mapping.payload), sort_keys=False, default_flow_style=False
        ),
        encoding="utf-8",
    )
  resolver.write_combined_tables_yaml(
      staging, [mapping.payload for _, mapping in ordered_items]
  )


def _replace_namespace_dir(
    technology_dir: pathlib.Path,
    namespace: str,
    mappings: Mapping[pathlib.PurePosixPath, _CompiledMapping],
) -> None:
  """Replaces `<technology_dir>/<namespace>` with freshly written mappings.

  The new mappings are written to a hidden staging directory first, so a failed
  write leaves the previous mappings untouched.

  Args:
    technology_dir: `<mappings-dir>/<technology>`.
    namespace: Namespace directory name.
    mappings: Compiled mappings keyed by path relative to the namespace dir.
  """
  technology_dir.mkdir(parents=True, exist_ok=True)
  staging = pathlib.Path(
      tempfile.mkdtemp(prefix=f".{namespace}.new-", dir=technology_dir)
  )
  try:
    _write_staged_namespace_mappings(staging, mappings)
  except BaseException:
    shutil.rmtree(staging, ignore_errors=True)
    raise

  target = technology_dir / namespace
  backup: pathlib.Path | None = None
  try:
    if target.exists():
      backup_dir = pathlib.Path(
          tempfile.mkdtemp(prefix=f".{namespace}.old-", dir=technology_dir)
      )
      try:
        backup_dir.rmdir()
        target.rename(backup_dir)
      except BaseException:
        shutil.rmtree(backup_dir, ignore_errors=True)
        raise
      backup = backup_dir
    staging.rename(target)
  except BaseException:
    if backup is not None and backup.exists() and not target.exists():
      backup.rename(target)
    shutil.rmtree(staging, ignore_errors=True)
    raise
  if backup is not None:
    # The new mappings are live; a leftover hidden backup is harmless.
    shutil.rmtree(backup, ignore_errors=True)


def _global_type_conversions(config: config_parser.Config) -> dict[str, Any]:
  """Returns global `type_convert` rules keyed by lowercased source type."""
  if not config.global_config or not config.global_config.type_convert:
    return {}
  return {
      src_type.lower(): target_type
      for src_type, target_type in config.global_config.type_convert.items()
  }


def _missing_namespace_config_error(
    config_dir: pathlib.Path, technology: str, namespace: str
) -> BuildError:
  """Returns the BuildError raised when no configs apply to `namespace`."""
  return BuildError(
      f"No {config_parser.CONFIG_FILE_GLOB} files apply to namespace"
      f" '{namespace}' (none in '{config_dir / technology}' or"
      f" '{config_dir / technology / namespace}'). Add a shared"
      f" {config_parser.CONFIG_FILE_GLOB} file or per-namespace"
      f" {config_parser.CONFIG_FILE_GLOB} before building mappings."
  )


@dataclasses.dataclass
class _ConfigResolver:
  """Resolves and caches `config_parser.Config` and type conversions per namespace."""

  technology: str
  config_dir: pathlib.Path | None = None
  static_config: config_parser.Config | None = None
  cache: dict[str, tuple[config_parser.Config, dict[str, Any]]] = (
      dataclasses.field(default_factory=dict)
  )

  def for_namespace(
      self, namespace: str
  ) -> tuple[config_parser.Config, dict[str, Any]]:
    """Returns `(merged_config, global_type_conversions)` for `namespace`."""
    cached = self.cache.get(namespace)
    if cached is not None:
      return cached
    if self.static_config is not None:
      result = (
          self.static_config,
          _global_type_conversions(self.static_config),
      )
      self.cache[namespace] = result
      return result
    if self.config_dir is None:
      raise BuildError("No configuration directory available.")
    files = config_parser.discover_config_files(
        self.config_dir, self.technology, namespace
    )
    if files:
      loaded = config_parser.load_config_dir(
          self.config_dir, self.technology, namespace
      )
    else:
      raise _missing_namespace_config_error(
          self.config_dir, self.technology, namespace
      )
    result = (loaded, _global_type_conversions(loaded))
    self.cache[namespace] = result
    return result


def _is_system_schema(record: object) -> bool:
  """Returns whether `record` belongs to a built-in system schema."""
  if not isinstance(record, Mapping):
    return False
  schema_name = record.get("schema_name")
  return (
      isinstance(schema_name, str)
      and schema_name.strip().casefold() in _SYSTEM_SCHEMAS
  )


def _compile_mappings(
    source_path: pathlib.Path,
    *,
    config_resolver: _ConfigResolver,
    namespace_override: str | None,
) -> dict[str, dict[pathlib.PurePosixPath, _CompiledMapping]]:
  """Compiles all tables-raw.jsonl records under `source_path` by namespace.

  Built-in system schemas (`information_schema`) are skipped.

  Args:
    source_path: Directory searched recursively for tables-raw.jsonl files.
    config_resolver: Per-namespace table mapping configuration resolver.
    namespace_override: Namespace passed with `--namespace`, if any.

  Returns:
    Compiled mappings keyed by namespace, then by path relative to the
    namespace directory.

  Raises:
    BuildError: If a record has no namespace, no config applies to a namespace
      in directory mode, or two tables clean to one path.
    ValueError: If a record cannot be compiled.
  """
  by_namespace: collections.defaultdict[
      str, dict[pathlib.PurePosixPath, _CompiledMapping]
  ] = collections.defaultdict(dict)
  for file_path in sorted(source_path.rglob("tables-raw.jsonl")):
    for line_num, record in _iter_jsonl_records(file_path):
      if _is_system_schema(record):
        continue
      source_ref = f"{file_path}:{line_num}"
      namespace = _record_namespace(
          record,
          file_path=file_path,
          namespace_override=namespace_override,
          source_ref=source_ref,
      )
      ns_config, global_convert = config_resolver.for_namespace(namespace)
      try:
        context, payload = _compile_table_payload(
            record, config=ns_config, global_convert=global_convert
        )
        rel_path = resolver.mapping_relpath(
            context["database"], context["schema"], context["relation"]
        )
      except (pydantic.ValidationError, KeyError, TypeError, ValueError) as e:
        raise ValueError(
            f"Failed to compile table schema in '{file_path}'"
            f" (line {line_num}): {e}"
        ) from e
      _add_mapping(
          by_namespace[namespace],
          rel_path,
          _CompiledMapping(
              source_name=str(payload.get("sourceName", "")),
              source_ref=source_ref,
              payload=payload,
          ),
          namespace=namespace,
      )
  return dict(by_namespace)


@dataclasses.dataclass(frozen=True)
class _BuildPaths:
  """Resolved input and output locations of `tablemap build`.

  Attributes:
    source_dir: Directory searched for tables-raw.jsonl files.
    config_file: The tables.config.yaml file.
    config_dir: Directory containing <technology>/[<namespace>/]*.config.yaml.
    technology_dir: `<mappings-dir>/<technology>`.
    uses_legacy_config: True if `config_file` fell back to
      `migration/tables-migration.yaml`.
  """

  source_dir: pathlib.Path
  config_file: pathlib.Path
  config_dir: pathlib.Path
  technology_dir: pathlib.Path
  uses_legacy_config: bool = False


def _resolve_build_paths(args: argparse.Namespace) -> _BuildPaths:
  """Returns the source, config and output locations of `tablemap build`.

  Args:
    args: Parsed CLI arguments for `build`.

  Returns:
    The resolved build locations.

  Raises:
    BuildError: If the source directory cannot be resolved or conflicting
      config flags are supplied.
    FileNotFoundError: If the source directory does not exist.
    NotADirectoryError: If the source path is not a directory.
  """
  if args.config and args.config_dir:
    raise BuildError("--config cannot be combined with --config-dir")
  project_root = project.get_project_root()
  source_dir = _resolve_source_dir(args, project_root)
  uses_legacy_config = False
  if args.config:
    config_file = pathlib.Path(args.config)
  else:
    default_cfg = project_root / _DEFAULT_CONFIG_FILE
    legacy_cfg = project_root / _LEGACY_TABLES_MIGRATION_FILE
    uses_legacy_config = not default_cfg.exists() and legacy_cfg.is_file()
    config_file = legacy_cfg if uses_legacy_config else default_cfg
  config_dir = (
      pathlib.Path(args.config_dir)
      if args.config_dir
      else project_root / _DEFAULT_CONFIG_DIR
  )
  output_root = (
      pathlib.Path(args.output_dir)
      if args.output_dir
      else project_root / resolver.MAPPINGS_DIR_NAME
  ).resolve()
  return _BuildPaths(
      source_dir=source_dir,
      config_file=config_file,
      config_dir=config_dir,
      technology_dir=output_root / args.technology,
      uses_legacy_config=uses_legacy_config,
  )


def _discover_all_tech_config_files(
    config_dir: pathlib.Path,
    technology: str,
    namespace: str | None = None,
) -> list[pathlib.Path]:
  """Discovers shared and per-namespace *.config.yaml files for `technology`."""
  if namespace is not None:
    return config_parser.discover_config_files(
        config_dir, technology, namespace
    )
  tech_dir = config_dir / technology
  if not tech_dir.is_dir():
    return []
  shared = sorted(
      cfg_path
      for cfg_path in tech_dir.glob(config_parser.CONFIG_FILE_GLOB)
      if cfg_path.is_file()
  )
  per_ns = sorted(
      cfg_path
      for cfg_path in tech_dir.glob(f"*/{config_parser.CONFIG_FILE_GLOB}")
      if cfg_path.is_file()
  )
  return shared + per_ns


def _validate_all_configs_in_dir(
    config_dir: pathlib.Path,
    technology: str,
    namespace: str | None,
) -> None:
  """Validates all *.config.yaml files under `<config_dir>/<technology>`."""
  yaml_files = _discover_all_tech_config_files(
      config_dir, technology, namespace
  )
  if not yaml_files:
    if namespace is not None and _discover_all_tech_config_files(
        config_dir, technology
    ):
      raise _missing_namespace_config_error(config_dir, technology, namespace)
    config_parser.load_config_dir(config_dir, technology, namespace)
    return
  for cfg_path in yaml_files:
    cfg = config_parser.load_config_file(cfg_path)
    _warn_schemeless_uri_matches(cfg, cfg_path)


def _warn_ignored_root_config(
    config_file: pathlib.Path, tech_dir: pathlib.Path
) -> None:
  """Warns that `config_file` is ignored because directory configs exist."""
  sys.stderr.write(
      f"Warning: Ignoring '{config_file}' because"
      f" {config_parser.CONFIG_FILE_GLOB} files exist under"
      f" '{tech_dir}'. Move its rules into that"
      " directory (or delete it) to keep a single configuration layout.\n"
  )


def _warn_schemeless_uri_matches(
    config: config_parser.Config, config_path: pathlib.Path
) -> None:
  """Warns if any rule's `match.uri` or `match.uriRegex` lacks a URI scheme."""
  for rule in config.all_rules():
    if rule.match is None:
      continue
    uri = rule.match.uri
    if uri and not _URI_SCHEME_RE.match(uri):
      clean_uri = uri.rstrip("/")
      sys.stderr.write(
          f"Warning: '{config_path}' contains a `match.uri` pattern"
          f" '{uri}' without a URI scheme (e.g. 'dbfs:/')."
          " `match.uri` performs an exact full-string match against a single"
          f" table's storage URI (e.g. 'dbfs:{uri}'); to match a mount or"
          " directory prefix, use `match.uriRegex` with a scheme and wildcard"
          f" (e.g. 'dbfs:{clean_uri}/.*').\n"
      )
    uri_regex = rule.match.uri_regex
    # Regexes may legitimately start with `.*` or `(dbfs|abfss):`, so only warn
    # when the pattern (after an optional `^` anchor) starts with a bare `/`.
    if uri_regex and (stripped_regex := uri_regex.lstrip("^")).startswith("/"):
      example_regex = f"dbfs:{stripped_regex}"
      sys.stderr.write(
          f"Warning: '{config_path}' contains a `match.uriRegex` pattern"
          f" '{uri_regex}' without a URI scheme (e.g. 'dbfs:/')."
          " Include the scheme in `match.uriRegex` (e.g."
          f" '{example_regex}').\n"
      )


def _resolve_config_source(
    args: argparse.Namespace, paths: _BuildPaths
) -> _ConfigResolver:
  """Creates a `_ConfigResolver` from CLI arguments and resolved paths."""
  has_dir_configs = bool(
      _discover_all_tech_config_files(paths.config_dir, args.technology)
  )
  chosen_dir: pathlib.Path | None = None
  if args.config and paths.config_file.is_dir():
    chosen_dir = paths.config_file
  elif not args.config and (args.config_dir or has_dir_configs):
    chosen_dir = paths.config_dir

  if chosen_dir is not None:
    if not args.config and not args.config_dir and paths.config_file.is_file():
      _warn_ignored_root_config(paths.config_file, chosen_dir / args.technology)
    _validate_all_configs_in_dir(chosen_dir, args.technology, args.namespace)
    return _ConfigResolver(technology=args.technology, config_dir=chosen_dir)

  if paths.uses_legacy_config:
    sys.stderr.write(
        f"Warning: '{paths.config_file}' is a legacy configuration path;"
        f" move its rules into '{paths.config_dir / args.technology}/'"
        f" ({config_parser.CONFIG_FILE_GLOB}).\n"
    )
  loaded = config_parser.load_config(
      paths.config_file.read_text(encoding="utf-8")
  )
  _warn_schemeless_uri_matches(loaded, paths.config_file)
  return _ConfigResolver(technology=args.technology, static_config=loaded)


def _replace_namespace_dirs(
    technology_dir: pathlib.Path,
    by_namespace: Mapping[
        str, Mapping[pathlib.PurePosixPath, _CompiledMapping]
    ],
) -> dict[str, int]:
  """Replaces the directory of each namespace in `by_namespace`.

  Args:
    technology_dir: `<mappings-dir>/<technology>`.
    by_namespace: Compiled mappings keyed by namespace, then by path relative to
      the namespace directory.

  Returns:
    The number of mappings written per namespace, in namespace order.
  """
  counts: dict[str, int] = {}
  for namespace, mappings in sorted(by_namespace.items()):
    _replace_namespace_dir(technology_dir, namespace, mappings)
    counts[namespace] = len(mappings)
  return counts


@dataclasses.dataclass(frozen=True)
class _SnowflakeDump:
  """A Snowflake dump selected for `build --technology snowflake`.

  Attributes:
    source: `--dump` value, `--source-dir` dump, or dump found under
      `source/<env>/snowflake/<accountId>/`.
    system_namespace: Normalized `accountId` of the configured system the dump
      was found under, or None for an explicit `--dump` / `--source-dir`.
  """

  source: str | pathlib.Path
  system_namespace: str | None = None


def _requested_snowflake_namespace(args: argparse.Namespace) -> str | None:
  """Returns the normalized `--namespace`, or None if it was not passed."""
  if args.namespace is None:
    return None
  return snowflake_source.normalize_snowflake_host(args.namespace)


def _snowflake_system_root(
    args: argparse.Namespace,
    project_root: pathlib.Path,
    requested_ns: str | None,
) -> pathlib.Path:
  """Resolves `source/<env>/snowflake/<accountId>` for a Snowflake build.

  `--account-id` names the system directory explicitly. Otherwise the system of
  the environment whose normalized `accountId` equals `--namespace` is used, or
  the environment's single Snowflake system when `--namespace` is not passed.

  Args:
    args: Parsed `build` arguments.
    project_root: Root directory of the migration project.
    requested_ns: Normalized `--namespace`, if any.

  Returns:
    The system root directory.

  Raises:
    environments_config.ConfigError: If `source/environments.yaml` cannot be
      loaded or does not configure a matching Snowflake system.
    pydantic.ValidationError: If `source/environments.yaml` is invalid.
    ValueError: If an argument is not a valid path segment.
  """
  if args.account_id or requested_ns is None:
    return environments_config.resolve_system_root(
        project_root,
        args.env,
        technology="snowflake",
        account_id=args.account_id,
    )
  systems = environments_config.list_systems(
      project_root, args.env, technology="snowflake"
  )
  matching = [
      system
      for system in systems
      if snowflake_source.normalize_snowflake_host(system.account_id)
      == requested_ns
  ]
  if not matching:
    raise environments_config.InvalidEnvironmentConfigError(
        f"No Snowflake system with namespace {requested_ns!r} in"
        " source/environments.yaml (configured: "
        f"{', '.join(s.account_id for s in systems) or '<none>'})"
    )
  return environments_config.resolve_system_root(
      project_root,
      args.env,
      technology="snowflake",
      account_id=matching[0].account_id,
  )


def _discover_snowflake_dump(
    args: argparse.Namespace,
    project_root: pathlib.Path,
    requested_ns: str | None,
) -> _SnowflakeDump | None:
  """Resolves the Snowflake dump from `--dump`, `--source-dir`, or `source/`."""
  if args.dump:
    return _SnowflakeDump(str(args.dump))
  if args.source_dir:
    if args.env or args.account_id:
      raise BuildError(
          "--source-dir cannot be combined with --env or --account-id"
      )
    src_path = pathlib.Path(args.source_dir)
    discovered = snowflake_source.discover_dump(src_path)
    return _SnowflakeDump(discovered if discovered is not None else src_path)
  try:
    sys_root = _snowflake_system_root(args, project_root, requested_ns)
  except (
      environments_config.ConfigError,
      pydantic.ValidationError,
      ValueError,
  ) as e:
    if args.bqms_output:
      return None
    environments_file = (
        project_root / "source" / environments_config.ENVIRONMENTS_FILE_NAME
    )
    raise BuildError(
        "Cannot resolve the Snowflake source directory from"
        f" {environments_file}: {e}"
    ) from e
  discovered = snowflake_source.discover_dump(sys_root)
  if discovered is None:
    return None
  return _SnowflakeDump(
      discovered,
      system_namespace=snowflake_source.normalize_snowflake_host(sys_root.name),
  )


def _resolve_snowflake_namespace(
    args: argparse.Namespace,
    project_root: pathlib.Path,
    requested_ns: str | None,
    dump_ns: str | None,
) -> str:
  """Resolves the normalized Snowflake namespace (`<org>-<account>`)."""
  if requested_ns is not None:
    return requested_ns
  if dump_ns is not None:
    return dump_ns
  if args.account_id:
    return snowflake_source.normalize_snowflake_host(args.account_id)
  try:
    sys_root = environments_config.resolve_system_root(
        project_root,
        args.env,
        technology="snowflake",
        account_id=None,
    )
    return snowflake_source.normalize_snowflake_host(sys_root.name)
  except (
      environments_config.ConfigError,
      pydantic.ValidationError,
      ValueError,
  ) as e:
    raise BuildError(
        "Cannot determine Snowflake namespace; pass --namespace or --dump."
    ) from e


def _check_snowflake_dump_account(
    dump: _SnowflakeDump, dump_ns: str, requested_ns: str | None
) -> bool:
  """Checks that a dump belongs to the namespace being built.

  Args:
    dump: The selected dump.
    dump_ns: Account identifier read from the dump.
    requested_ns: Normalized `--namespace`, if any.

  Returns:
    True if the dump should be used, False if a dump discovered under
    `source/` belongs to another account and must be skipped (a warning is
    written to stderr).

  Raises:
    BuildError: If an explicit `--dump` / `--source-dir` belongs to another
      account than `--namespace`.
  """
  expected_ns = requested_ns or dump.system_namespace
  if expected_ns is None or dump_ns == expected_ns:
    return True
  if dump.system_namespace is None:
    raise BuildError(
        f"Snowflake dump '{dump.source}' belongs to account '{dump_ns}', not"
        f" to namespace '{expected_ns}'."
    )
  sys.stderr.write(
      f"Warning: skipping Snowflake dump '{dump.source}': it belongs to"
      f" account '{dump_ns}', not to namespace '{expected_ns}'.\n"
  )
  return False


def _check_snowflake_namespace_configs(
    config_dir: pathlib.Path,
    namespace: str,
    *,
    has_dir_configs: bool | None = None,
) -> None:
  """Fails closed when directory mode has configs, none for `namespace`."""
  if config_parser.discover_config_files(config_dir, "snowflake", namespace):
    return
  if has_dir_configs is None:
    has_dir_configs = bool(
        _discover_all_tech_config_files(config_dir, "snowflake")
    )
  if has_dir_configs:
    raise _missing_namespace_config_error(config_dir, "snowflake", namespace)


def _resolve_snowflake_config_paths(
    args: argparse.Namespace,
    project_root: pathlib.Path,
    namespace: str,
) -> tuple[pathlib.Path | None, pathlib.Path | None]:
  """Resolves `(config_dir, config_file)` for a Snowflake BQMS build.

  Args:
    args: Parsed command-line arguments for `build`.
    project_root: Resolved migration project root directory.
    namespace: Normalized target Snowflake namespace.

  Returns:
    `(config_dir, config_file)` with at most one non-None entry, or
    `(None, None)` when non-directory mode has no config files.

  Raises:
    BuildError: If directory mode is active (any `*.config.yaml` exists under
      `<config_dir>/snowflake/`) and no config file applies to `namespace`.
  """
  if args.config:
    cfg_path = pathlib.Path(args.config)
    if cfg_path.is_dir():
      _check_snowflake_namespace_configs(cfg_path, namespace)
      return cfg_path, None
    return None, cfg_path
  if args.config_dir:
    cfg_dir = pathlib.Path(args.config_dir)
    _check_snowflake_namespace_configs(cfg_dir, namespace)
    return cfg_dir, None
  default_cfg_dir = project_root / _DEFAULT_CONFIG_DIR
  default_cfg_file = project_root / _DEFAULT_CONFIG_FILE
  if _discover_all_tech_config_files(default_cfg_dir, "snowflake"):
    if default_cfg_file.is_file():
      _warn_ignored_root_config(default_cfg_file, default_cfg_dir / "snowflake")
    _check_snowflake_namespace_configs(
        default_cfg_dir, namespace, has_dir_configs=True
    )
    return default_cfg_dir, None
  if default_cfg_file.is_file():
    return None, default_cfg_file
  return None, None


def _run_snowflake_translation(
    args: argparse.Namespace,
    project_root: pathlib.Path,
    local_dump: pathlib.Path,
    namespace: str,
    technology_dir: pathlib.Path,
) -> int:
  """Runs BQMS metadata translation and imports the resulting mappings."""
  bqms_settings = bqms_runner.resolve_bqms_settings(
      project_root,
      project=args.project,
      location=args.location,
      gcs_base_path=args.gcs_base_path,
  )
  config_dir, config_file = _resolve_snowflake_config_paths(
      args, project_root, namespace
  )
  return bqms_runner.run_bqms_translation(
      dump=local_dump,
      namespace=namespace,
      target_technology_dir=technology_dir,
      bqms_settings=bqms_settings,
      config_dir=config_dir,
      config_file=config_file,
  )


def _write_build_result(
    technology: str,
    source_desc: str,
    technology_dir: pathlib.Path,
    counts: Mapping[str, int],
) -> None:
  """Writes the JSON build summary to stdout."""
  total = sum(counts.values())
  sys.stdout.write(
      json.dumps({
          "status": "success",
          "message": (
              f"Successfully built mappings into '{technology_dir}'"
              f" ({total} tables)"
          ),
          "technology": technology,
          "sourceDir": source_desc,
          "outputDir": str(technology_dir),
          "namespaces": dict(counts),
      })
      + "\n"
  )


def _build_snowflake(args: argparse.Namespace) -> int:
  """Executes `tablemap build --technology snowflake`."""
  if args.config and args.config_dir:
    raise BuildError("--config cannot be combined with --config-dir")
  project_root = project.get_project_root()
  requested_ns = _requested_snowflake_namespace(args)
  dump = _discover_snowflake_dump(args, project_root, requested_ns)
  output_root = (
      pathlib.Path(args.output_dir)
      if args.output_dir
      else project_root / resolver.MAPPINGS_DIR_NAME
  ).resolve()
  technology_dir = output_root / "snowflake"

  with contextlib.ExitStack() as stack:
    local_dump: pathlib.Path | None = None
    dump_ns: str | None = None
    if dump is not None:
      local_dump = stack.enter_context(
          snowflake_source.local_dump_path(dump.source)
      )
      dump_ns = snowflake_source.account_identifier(local_dump)
      if not _check_snowflake_dump_account(dump, dump_ns, requested_ns):
        local_dump = dump_ns = None
    namespace = _resolve_snowflake_namespace(
        args, project_root, requested_ns, dump_ns
    )
    if args.bqms_output:
      count = bqms_runner.copy_bqms_output(
          args.bqms_output,
          target_technology_dir=technology_dir,
          namespace=namespace,
          dump=local_dump,
      )
      source_desc = str(args.bqms_output)
    else:
      if local_dump is None or dump is None:
        raise BuildError(
            "Snowflake build requires --bqms-output, --dump, or a Snowflake"
            " dump under source/<env>/snowflake/<account>/metadata/."
        )
      count = _run_snowflake_translation(
          args, project_root, local_dump, namespace, technology_dir
      )
      source_desc = str(dump.source)

  _write_build_result(
      "snowflake", source_desc, technology_dir, {namespace: count}
  )
  return 0


def build_command(args: argparse.Namespace) -> int:
  """Executes the build command logic.

  Args:
    args: Parsed command-line arguments.

  Returns:
    Exit code (0 on success, 1 on failure).
  """
  try:
    if args.technology == "snowflake":
      return _build_snowflake(args)
    if args.technology != "databricks":
      raise BuildError(
          f"build --technology {args.technology} is not supported yet"
      )
    if args.namespace is not None:
      resolver.validate_namespace(args.namespace)
    paths = _resolve_build_paths(args)
    config_resolver = _resolve_config_source(args, paths)
    by_namespace = _compile_mappings(
        paths.source_dir,
        config_resolver=config_resolver,
        namespace_override=args.namespace,
    )
    if not by_namespace:
      sys.stderr.write(
          "Warning: No tables found in tables-raw.jsonl files under"
          f" '{paths.source_dir}'; no mappings were changed.\n"
      )
    counts = _replace_namespace_dirs(paths.technology_dir, by_namespace)
    _write_build_result(
        args.technology, str(paths.source_dir), paths.technology_dir, counts
    )
  except (
      yaml.YAMLError,
      pydantic.ValidationError,
      ValueError,
      OSError,
      RuntimeError,
  ) as e:
    sys.stderr.write(f"Error executing build: {e}\n")
    return 1

  return 0


def import_snowflake_command(args: argparse.Namespace) -> int:
  """Executes `tablemap import-snowflake <dump> [--env ENV]`."""
  try:
    project_root = project.get_project_root()
    acct, metadata_dir = snowflake_source.import_dump_zip(
        args.dump,
        project_root=project_root,
        env=args.env,
    )
    sys.stdout.write(
        json.dumps({
            "status": "success",
            "message": (
                f"Imported Snowflake dump for '{acct}' into '{metadata_dir}'"
            ),
            "accountId": acct,
            "metadataDir": str(metadata_dir),
        })
        + "\n"
    )
  except (
      environments_config.ConfigError,
      pydantic.ValidationError,
      ValueError,
      OSError,
      RuntimeError,
  ) as e:
    sys.stderr.write(f"Error importing Snowflake dump: {e}\n")
    return 1
  return 0


def check_snowflake_command(args: argparse.Namespace) -> int:
  """Executes `tablemap check-snowflake [--project-root DIR] [--json]`.

  Args:
    args: Parsed command-line arguments.

  Returns:
    0 if no check failed (warnings allowed), 1 otherwise.
  """
  project_root = (
      pathlib.Path(args.project_root).resolve()
      if args.project_root
      else project.get_project_root()
  )
  checks = snowflake_check.run_checks(project_root)
  status = snowflake_check.overall_status(checks)
  if args.json:
    sys.stdout.write(
        json.dumps(
            {
                "status": status.name,
                "projectRoot": str(project_root),
                "checks": [check.to_json() for check in checks],
            },
            indent=2,
        )
        + "\n"
    )
  else:
    for check in checks:
      scope = (
          f" [{check.environment}/{check.namespace}]" if check.namespace else ""
      )
      sys.stdout.write(
          f"{check.status.name:4} {check.name}{scope}: {check.message}\n"
      )
      if check.remediation and check.status != snowflake_check.Status.PASS:
        sys.stdout.write(f"     -> {check.remediation}\n")
    sys.stdout.write(f"Overall: {status.name}\n")
  return 1 if status == snowflake_check.Status.FAIL else 0


# GoogleSQL backtick-quoted identifiers (group 1, kept), comments, and string
# and bytes literals (removed) of a DDL file checked by `apply-ddl`.
_DDL_LEXEME_RE = re.compile(
    "\n".join([
        (
            r"(`(?:[^`\\\r\n]|\\(?:\r\n|.))*`)                # Backtick"
            r" identifier"
        ),
        r"| --[^\r\n]*                                    # Dash line comment",
        r"| \#[^\r\n]*                                    # Hash line comment",
        r"| /\*.*?\*/                                     # Block comment",
        (
            r"| (?:(?<![A-Za-z0-9_])(?:[rR][bB]?|[bB][rR]?))? # Optional r/b"
            r" prefix"
        ),
        (
            r"  (?: '''(?:\\(?:\r\n|.)|[^\\])*?'''            # Triple"
            r" single-quoted"
        ),
        (
            r'    | """(?:\\(?:\r\n|.)|[^\\])*?"""            # Triple'
            r" double-quoted"
        ),
        r"    | '(?:[^'\\\r\n]|\\(?:\r\n|.))*'            # Single-quoted",
        r'    | "(?:[^"\\\r\n]|\\(?:\r\n|.))*"            # Double-quoted',
        r"  )",
    ]),
    re.DOTALL | re.VERBOSE,
)
# Control characters outside tab, CR and LF (including ASCII backspace `\x08`,
# which GoogleSQL treats as whitespace while Python `\s` does not).
_DDL_CONTROL_CHAR_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")
# Single-line backtick-quoted identifier without backslash escapes.
_DDL_BACKTICK_RE = re.compile(r"`[^`\\\r\n]*`")
# Stray quote or block-comment opener left outside matched backtick identifiers.
_DDL_STRAY_DELIM_RE = re.compile(r"['\"`]|/\*")
# A part of a dotted path: a backtick-quoted identifier, which may also hold a
# whole dotted path, or a bare name, which may contain `-` (`my-project`).
_DDL_PATH_PART = r"`[^`\\\r\n]*`|[\w-]+"
_DDL_PATH_PART_RE = re.compile(_DDL_PATH_PART)
_DDL_PATH_RE = re.compile(
    rf"(?:{_DDL_PATH_PART})(?:\s*\.\s*(?:{_DDL_PATH_PART}))*"
)
# The statement kinds that `apply-ddl` runs.
_DDL_STATEMENT_RE = re.compile(
    r"\s*(?:CREATE\s+(?:OR\s+REPLACE\s+)?TABLE|DROP\s+TABLE)\b"
    r"(?!\s+FUNCTION\b)",
    re.IGNORECASE,
)
# Top-level `AS` introduces a CTAS query clause; `AS` inside parentheses (such
# as `CAST(x AS DATE)` or generated columns) stays allowed.
_DDL_TOP_LEVEL_AS_RE = re.compile(r"\bAS\b", re.IGNORECASE)
# Query and external-connection keywords disallowed in schema-only DDL.
_DDL_FORBIDDEN_KEYWORD_RE = re.compile(
    r"\bSELECT\b|\bWITH\s+CONNECTION\b", re.IGNORECASE
)
# Function calls and table options / named arguments that accept cross-project
# resource names inside string literals (which `_DDL_LEXEME_RE` strips).
_DDL_FORBIDDEN_EXTERNAL_REF_RE = re.compile(
    r"(?:`(?:EXTERNAL_QUERY|KEYSET_CHAIN)`"
    r"|\b(?:EXTERNAL_QUERY|KEYSET_CHAIN))\s*\("
    r"|(?:`(?:connection_id|storage_uri|kms_key_name|uris)`"
    r"|\b(?:connection_id|storage_uri|kms_key_name|uris))\s*(?:=>|=)",
    re.IGNORECASE,
)


def _top_level_sql(sql: str) -> str:
  """Returns `sql` with parenthesized sections replaced by spaces."""
  parts: list[str] = []
  depth = 0
  for ch in sql:
    if ch == "(":
      depth += 1
      parts.append(" ")
    elif ch == ")":
      depth = max(0, depth - 1)
      parts.append(" ")
    elif depth == 0:
      parts.append(ch)
  return "".join(parts)


def _development_project(
    project_root: pathlib.Path, gcp_env: str | None
) -> str:
  """Returns the exclusive project of the development environment."""
  config = environments_config.load_gcp_environments(project_root)
  _, project_id = environments_config.resolve_development_gcp_project(
      config, gcp_env, flag_name="--gcp-env"
  )
  return project_id


def _keep_ddl_backtick_or_space(lexeme: re.Match[str]) -> str:
  """Keeps unescaped backtick identifiers and replaces other lexemes."""
  backtick = lexeme[1]
  if backtick is not None:
    if "\\" in backtick:
      raise ValueError(
          f"Backslash escapes in quoted identifier {backtick!r} are not"
          " allowed by apply-ddl."
      )
    return backtick
  return " "


def _check_ddl(ddl: str, project_id: str) -> None:
  """Refuses DDL other than table DDL in the development project.

  Comments and string literals are skipped. Every statement must start with
  `CREATE [OR REPLACE] TABLE` or `DROP TABLE` (not `TABLE FUNCTION`), so
  session variables, dynamic SQL, schema DDL, data exports, DML and scripts
  cannot reach other projects. Every dotted path of three or more parts must
  name `project_id` as its full project prefix, so struct field paths such as
  `t.col.field` are refused too.

  Args:
    ddl: GoogleSQL DDL script.
    project_id: Project of the development environment.

  Raises:
    ValueError: If the script contains disallowed control characters, unclosed
      quotes/comments, backslash escapes inside backticks, a statement of
      another kind, or a path of three or more parts naming another project.
  """
  code = _DDL_LEXEME_RE.sub(_keep_ddl_backtick_or_space, ddl)
  if _DDL_CONTROL_CHAR_RE.search(code):
    raise ValueError(
        "Disallowed control characters in DDL are not allowed by apply-ddl."
    )
  unquoted = _DDL_BACKTICK_RE.sub(" ", code)
  if _DDL_STRAY_DELIM_RE.search(unquoted):
    raise ValueError(
        "Unclosed quote, backtick, or block comment in DDL is not allowed by"
        " apply-ddl."
    )
  statements_code = _DDL_BACKTICK_RE.sub(lambda m: m[0].replace(";", " "), code)
  for statement in statements_code.split(";"):
    words = statement.split()
    if words and not _DDL_STATEMENT_RE.match(statement):
      # Names the leading keywords, such as `CREATE SCHEMA` or
      # `CREATE OR REPLACE TABLE FUNCTION`.
      keywords = (
          " ".join(itertools.takewhile(str.isalpha, words[:5])) or words[0]
      )
      raise ValueError(
          "apply-ddl only runs CREATE [OR REPLACE] TABLE and DROP TABLE"
          f" statements, not {keywords!r}."
      )
  if match := _DDL_FORBIDDEN_KEYWORD_RE.search(unquoted):
    clause = " ".join(match[0].upper().split())
    raise ValueError(
        f"{clause!r} is not allowed by apply-ddl; only schema-only table DDL"
        " without external resource references is permitted."
    )
  if _DDL_TOP_LEVEL_AS_RE.search(_top_level_sql(unquoted)):
    raise ValueError(
        "CREATE TABLE ... AS (CTAS) is not allowed by apply-ddl; only"
        " schema-only table DDL is permitted."
    )
  if match := _DDL_FORBIDDEN_EXTERNAL_REF_RE.search(code):
    token = match[0].rstrip("(=> \t\r\n").strip("`")
    raise ValueError(
        f"{token!r} is not allowed by apply-ddl; only schema-only table DDL"
        " without external resource references is permitted."
    )
  for path in _DDL_PATH_RE.finditer(code):
    parts: list[str] = []
    for part in _DDL_PATH_PART_RE.findall(path[0]):
      parts.extend(part[1:-1].split(".") if part.startswith("`") else [part])
    if len(parts) >= 3:
      named_project = ".".join(parts[:-2])
      if "" in parts or named_project != project_id:
        raise ValueError(
            f"{path[0]!r} names project {named_project!r}, but apply-ddl only"
            f" runs DDL in the development project {project_id!r}; write table"
            " names as dataset.table."
        )


def apply_ddl_command(args: argparse.Namespace) -> int:
  """Executes `tablemap apply-ddl --ddl-file FILE [--gcp-env ENV]`.

  Args:
    args: Parsed command-line arguments.

  Returns:
    The exit code of `bq query`, or 1 if the environment or the DDL file is
    refused, in which case `bq` does not run.
  """
  try:
    project_id = _development_project(project.get_project_root(), args.gcp_env)
    ddl = pathlib.Path(args.ddl_file).read_bytes()
    _check_ddl(ddl.decode("utf-8"), project_id)
    bq_bin = shutil.which("bq") or "bq"
    return subprocess.run(
        [
            bq_bin,
            f"--bigqueryrc={os.devnull}",
            f"--project_id={project_id}",
            "--dataset_id=",
            "query",
            "--session_id=",
            f"--connection_property=dataset_project_id={project_id}",
            "--use_legacy_sql=false",
        ],
        input=ddl,
        check=False,
    ).returncode
  except (environments_config.ConfigError, ValueError, OSError) as e:
    sys.stderr.write(f"Error: {e}\n")
    return 1


def _mappings_dir(args: argparse.Namespace) -> pathlib.Path:
  """Returns `--mappings-dir`, defaulting to `<project root>/mappings`."""
  if args.mappings_dir:
    return pathlib.Path(args.mappings_dir)
  return resolver.default_mappings_dir()


def find_command(args: argparse.Namespace) -> int:
  """Executes the find command logic.

  Args:
    args: Parsed command-line arguments.

  Returns:
    Exit code (0 on success, 1 on failure).
  """
  mappings_dir = _mappings_dir(args)
  try:
    matches = resolver.find_mappings(
        args.pattern,
        mappings_dir=mappings_dir,
        technology=args.technology,
        namespace=args.namespace,
    )
    # `path` is relative to the mappings directory's parent (the project root
    # by default), e.g. `mappings/databricks/<ns>/<db>/<schema>/<table>.yaml`,
    # so it can be used as an Action Ledger artifact key as is.
    base_dir = mappings_dir.resolve().parent
    results = [
        {
            **match.to_json(),
            "path": match.path.resolve().relative_to(base_dir).as_posix(),
        }
        for match in matches
    ]
    sys.stdout.write(json.dumps(results) + "\n")
  except (FileNotFoundError, ValueError) as e:
    sys.stderr.write(f"Error: {e}\n")
    return 1
  except OSError as e:
    sys.stderr.write(f"System error searching mappings: {e}\n")
    return 1

  return 0


def get_command(args: argparse.Namespace) -> int:
  """Executes the get command logic.

  Args:
    args: Parsed command-line arguments.

  Returns:
    Exit code (0 on success, 1 on failure).
  """
  try:
    entry = resolver.resolve_mapping(
        args.fqn,
        mappings_dir=_mappings_dir(args),
        technology=args.technology,
        namespace=args.namespace,
    )
    content = entry.path.read_bytes()
    sys.stdout.flush()
    sys.stdout.buffer.write(content)
    sys.stdout.buffer.flush()
  except (FileNotFoundError, ValueError) as e:
    sys.stderr.write(f"Error: {e}\n")
    return 1
  except OSError as e:
    sys.stderr.write(f"System error reading mapping: {e}\n")
    return 1

  return 0


_CLI_DESCRIPTION = (
    "Table Mapping Framework CLI\n\nCompiles human-authored mapping"
    " configurations (tables.config.yaml)\nagainst Databricks"
    " tables-raw.jsonl metadata dumps to generate tables.yaml\nmapping"
    " files, and resolves them during code and SQL translation.\n\n"
    "Mappings are stored as <mappings-dir>/<technology>/<namespace>/"
    "<db>/<schema>/<table>.yaml\n(BQMS-cleaned names). Paths default to"
    " the project root ($AGENTIC_MIGRATIONS_ROOT\nor the current"
    " directory).\n\nStandard Usage Flow:\n  1. Offline compile: "
    " tablemap build --technology databricks\n  2. Name Search:     "
    " tablemap find raw_orders\n  3. Fetch payload:   "
    " tablemap get catalog.schema.table --technology databricks"
)

_BUILD_DESCRIPTION = (
    "Crawls the source system's dump for tables-raw.jsonl files, matches"
    " them against\nthe --config or --config-dir YAML rules, and writes"
    " tables.yaml mappings to\n<output-dir>/<technology>/<namespace>/<db>/"
    "<schema>/<table>.yaml. Built-in\ninformation_schema records are"
    " skipped.\n\nSource: source/<env>/<technology>/<account>/"
    " from source/environments.yaml (the\nreference environment unless --env"
    " is given), or --source-dir.\n\nNamespace: uc-<metastore_id> for"
    " Unity Catalog tables; hms-ws-<workspace> for Hive\nMetastore tables"
    " in <dump>/workspaces/<workspace>/metadata/. Other Hive Metastore\n"
    "tables need --namespace. --namespace applies to all tables of the"
    " build.\n\nOnly the namespaces found in the dump are replaced; other"
    " technologies and\nnamespaces are left untouched. The build fails if"
    " two tables of a namespace map\nto the same file after BQMS file name"
    " cleaning."
)

_FIND_DESCRIPTION = (
    "Searches the mappings under --mappings-dir by sourceName and"
    " returns a JSON array\nof matching mappings.\n\nMatching Strategy:"
    " Suffix Matching\n  The pattern matches whole name components from"
    " right to left\n  (case-insensitive). Substrings do not match."
    ' Quote parts containing dots\n  ("My.Table").\n\nExamples:\n '
    " tablemap find transactions\n  tablemap find sales_prod.transactions"
    " --technology databricks\n  tablemap find trans\n    -> []"
    "  (substring matches are ignored)\n\nOutput Format:\n "
    ' [{"technology": "databricks", "namespace": "uc-<metastore-id>",\n'
    '    "sourceName": "catalog.schema.relation", "targetName":'
    ' "project.dataset.relation",\n'
    '    "path": "mappings/databricks/uc-<metastore-id>/catalog/schema/'
    'relation.yaml"}, ...]'
)

_GET_DESCRIPTION = (
    "Resolves a Fully Qualified Name (FQN) to its tables.yaml mapping"
    " under\n--mappings-dir and prints the mapping file unmodified.\n\n"
    "The FQN is matched case-insensitively against sourceName (exact"
    " case wins if\nseveral mappings match). Quote parts containing dots"
    ' (db.schema."My.Table").\nThe namespace is inferred when the FQN'
    " exists in a single namespace of the\ntechnology.\n\nError"
    " States:\n  - If no mapping exists, exits with code 1.\n  - If the"
    " FQN exists in several namespaces, exits with code 1 listing them."
    "\n\nOutput Format (tables.yaml):\n  sourceName:"
    ' "catalog.schema.relation"\n  targetName: "project.dataset.relation"'
    '\n  columns:\n    - sourceName: "tx_amt"\n      sourceType:\n       '
    ' genericName: "NUMERIC"\n      targetName: "amount"\n     '
    ' targetType:\n        name: "BIGNUMERIC"'
)

_APPLY_DDL_DESCRIPTION = (
    "Runs a BigQuery DDL file with `bq query --use_legacy_sql=false` in"
    " the\nexclusive project of the development environment in"
    " gcp/environments.yaml:\nthe --gcp-env environment, or the only one with"
    " development: true and not\nreference: true (its project, else"
    " bqms.project). Every non-development\nenvironment must set a different"
    " project.\n\nEvery statement must be schema-only CREATE [OR REPLACE] TABLE"
    " or DROP\nTABLE (no CTAS/SELECT, WITH CONNECTION, EXTERNAL_QUERY,"
    " KEYSET_CHAIN, or\nconnection_id/storage_uri/kms_key_name/uris options),"
    " and every dotted\npath of three or more parts must start with that"
    " project; comments and\nstring literals are ignored. A file that breaks"
    " these rules is refused\n(exit code 1, bq does not run); otherwise"
    " apply-ddl exits with the exit\ncode of bq."
)


def _add_mappings_dir_argument(parser: argparse.ArgumentParser) -> None:
  """Adds the `--mappings-dir` flag shared by `find` and `get`."""
  parser.add_argument(
      "--mappings-dir",
      help=(
          "Root mappings directory (default: <project root>/"
          f"{resolver.MAPPINGS_DIR_NAME})."
      ),
  )


def _add_build_arguments(build_parser: argparse.ArgumentParser) -> None:
  """Adds the flags of the `build` subcommand to `build_parser`."""
  build_parser.add_argument(
      "--technology",
      required=True,
      choices=environments_config.TECHNOLOGIES,
      help="Source technology of the dump (databricks or snowflake).",
  )
  build_parser.add_argument(
      "--env",
      help=(
          "Source environment in source/environments.yaml (default: the"
          " reference environment)."
      ),
  )
  build_parser.add_argument(
      "--account-id",
      help=(
          "Account ID of the source system; required when the environment"
          " lists several systems of the technology."
      ),
  )
  build_parser.add_argument(
      "--source-dir",
      help=(
          "Directory containing metadata dump files; overrides"
          " --env/--account-id (e.g. in CI)."
      ),
  )
  build_parser.add_argument(
      "--dump",
      help=(
          "Snowflake dumper zip, extracted metadata directory, or gs:// zip"
          " URI (used with --technology snowflake)."
      ),
  )
  build_parser.add_argument(
      "--bqms-output",
      help=(
          "Local directory or gs:// URI containing pre-generated BQMS"
          " metadata translation output (used with --technology snowflake)."
      ),
  )
  build_parser.add_argument(
      "--project",
      help="GCP project override for BQMS metadata translation.",
  )
  build_parser.add_argument(
      "--location",
      help="BQMS location override (default: from gcp/environments.yaml).",
  )
  build_parser.add_argument(
      "--gcs-base-path",
      help="GCS base path override for BQMS metadata translation.",
  )
  build_parser.add_argument(
      "--namespace",
      help=(
          "Namespace for all tables of the build, overriding the one derived"
          " from the dump; required for Hive Metastore tables outside"
          " <dump>/workspaces/<workspace>/metadata/."
      ),
  )
  build_parser.add_argument(
      "--config",
      help=(
          "Path to a single tables mapping configuration file or directory"
          f" (fallback default: <project root>/{_DEFAULT_CONFIG_FILE})."
      ),
  )
  build_parser.add_argument(
      "--config-dir",
      help=(
          "Directory containing <technology>/[<namespace>/]*.config.yaml"
          f" mapping files (default: <project root>/{_DEFAULT_CONFIG_DIR})."
      ),
  )
  build_parser.add_argument(
      "--output-dir",
      "--mappings-dir",
      dest="output_dir",
      help=(
          "Root mappings directory (default: <project root>/"
          f"{resolver.MAPPINGS_DIR_NAME})."
      ),
  )
  build_parser.set_defaults(func=build_command)


def _add_find_arguments(find_parser: argparse.ArgumentParser) -> None:
  """Adds the arguments of the `find` subcommand to `find_parser`."""
  find_parser.add_argument(
      "pattern", type=str, help="The table name pattern to search for."
  )
  find_parser.add_argument(
      "--technology",
      choices=environments_config.TECHNOLOGIES,
      help="Only search mappings of this technology.",
  )
  find_parser.add_argument(
      "--namespace", help="Only search mappings of this namespace."
  )
  _add_mappings_dir_argument(find_parser)
  find_parser.set_defaults(func=find_command)


def _add_get_arguments(get_cmd_parser: argparse.ArgumentParser) -> None:
  """Adds the arguments of the `get` subcommand to `get_cmd_parser`."""
  get_cmd_parser.add_argument(
      "fqn", type=str, help="The fully qualified name of the table."
  )
  get_cmd_parser.add_argument(
      "--technology",
      required=True,
      choices=environments_config.TECHNOLOGIES,
      help="Source technology of the table.",
  )
  get_cmd_parser.add_argument(
      "--namespace",
      help="Namespace of the table (inferred when unique).",
  )
  _add_mappings_dir_argument(get_cmd_parser)
  get_cmd_parser.set_defaults(func=get_command)


def _add_import_snowflake_arguments(
    import_parser: argparse.ArgumentParser,
) -> None:
  """Adds the arguments of the `import-snowflake` subcommand."""
  import_parser.add_argument(
      "dump",
      type=str,
      help="Path or gs:// URI of the Snowflake dumper .zip archive.",
  )
  import_parser.add_argument(
      "--env",
      help=(
          "Target environment in source/environments.yaml (default: the"
          " reference environment)."
      ),
  )
  import_parser.set_defaults(func=import_snowflake_command)


def _add_check_snowflake_arguments(
    check_parser: argparse.ArgumentParser,
) -> None:
  """Adds the arguments of the `check-snowflake` subcommand."""
  check_parser.add_argument(
      "--project-root",
      help=(
          "Migration project root (default: $AGENTIC_MIGRATIONS_ROOT or the"
          " current directory)."
      ),
  )
  check_parser.add_argument(
      "--json",
      action="store_true",
      help="Print the check results as a JSON object.",
  )
  check_parser.set_defaults(func=check_snowflake_command)


def _add_apply_ddl_arguments(apply_parser: argparse.ArgumentParser) -> None:
  """Adds the arguments of the `apply-ddl` subcommand."""
  apply_parser.add_argument(
      "--ddl-file",
      required=True,
      help=(
          "BigQuery DDL file (UTF-8) of CREATE [OR REPLACE] TABLE and DROP"
          " TABLE statements to run."
      ),
  )
  apply_parser.add_argument(
      "--gcp-env",
      help=(
          "Development environment in gcp/environments.yaml (default: the"
          " only one with development: true and not reference: true)."
      ),
  )
  apply_parser.set_defaults(func=apply_ddl_command)


def get_parser() -> argparse.ArgumentParser:
  """Returns the configured ArgumentParser for the CLI."""
  parser = argparse.ArgumentParser(
      description=_CLI_DESCRIPTION,
      formatter_class=argparse.RawDescriptionHelpFormatter,
  )
  parser.set_defaults(func=None)
  subparsers = parser.add_subparsers(dest="command", required=True)
  _add_build_arguments(
      subparsers.add_parser(
          "build",
          description=_BUILD_DESCRIPTION,
          help="Compiles the mapping configuration against source schemas.",
          formatter_class=argparse.RawDescriptionHelpFormatter,
      )
  )
  _add_find_arguments(
      subparsers.add_parser(
          "find",
          description=_FIND_DESCRIPTION,
          help="Finds mappings whose sourceName matches a name suffix.",
          formatter_class=argparse.RawDescriptionHelpFormatter,
      )
  )
  _add_get_arguments(
      subparsers.add_parser(
          "get",
          description=_GET_DESCRIPTION,
          help="Returns the tables.yaml mapping of a specific table.",
          formatter_class=argparse.RawDescriptionHelpFormatter,
      )
  )
  _add_import_snowflake_arguments(
      subparsers.add_parser(
          "import-snowflake",
          help=(
              "Extracts a Snowflake dumper zip into"
              " source/<env>/snowflake/<account>/metadata/."
          ),
      )
  )
  _add_check_snowflake_arguments(
      subparsers.add_parser(
          "check-snowflake",
          help=(
              "Checks the mappings and dumps of the reference environment's"
              " Snowflake systems (exit code 1 on failures)."
          ),
      )
  )
  _add_apply_ddl_arguments(
      subparsers.add_parser(
          "apply-ddl",
          description=_APPLY_DDL_DESCRIPTION,
          help=(
              "Runs a DDL file of CREATE TABLE and DROP TABLE statements in"
              " the project of the development environment (exit code 1 on"
              " other statements or projects)."
          ),
          formatter_class=argparse.RawDescriptionHelpFormatter,
      )
  )
  return parser


def main(argv: Sequence[str] | None = None) -> int:
  """Main CLI entry point.

  Args:
    argv: Optional list of CLI arguments (defaults to sys.argv[1:]).

  Returns:
    Exit code (0 on success, 1 on failure).
  """
  parser = get_parser()
  args = parser.parse_args(argv)

  func: Callable[[argparse.Namespace], int] | None = args.func
  if func is None:
    parser.print_help(sys.stderr)
    return 1

  return func(args)


def entrypoint() -> None:
  sys.exit(main())


if __name__ == "__main__":
  entrypoint()
