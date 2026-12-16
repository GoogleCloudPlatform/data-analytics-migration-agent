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

"""Compiled `tables.yaml` mapping discovery and per-table target resolution.

Discovers, parses, deduplicates, and matches compiled table mapping YAML files
under `<project>/mappings/` (produced by `gcp-am-map-tables`) and resolves
each configured `TableConfig` to its Databricks `(catalog, schema, table)` and
BigQuery `(project, dataset, table)` targets plus column renames.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import dataclasses
import logging
import os
import pathlib
import types
from typing import TypeAlias

import yaml

from . import config

logger = logging.getLogger(__name__)

_MAPPING_YAML_SUFFIXES: tuple[str, ...] = (".yaml", ".yml")
_COMBINED_TABLES_YAML_NAME: str = "tables.yaml"
_IGNORED_MAPPING_SUBDIRS: frozenset[str] = frozenset({"config", "snowflake"})
_QUOTE_CHARS: frozenset[str] = frozenset('"`')

_MappingDedupKey: TypeAlias = tuple[
    str, str, str, str, str, str, tuple[tuple[str, str], ...]
]


class TableMappingError(Exception):
  """Raised when a table mapping or identifier is invalid or ambiguous."""


def quote_identifier(name: str) -> str:
  """Returns `name` as a backtick-quoted Databricks identifier.

  Args:
    name: Raw Databricks catalog, schema, table, or column identifier.

  Returns:
    The backtick-quoted identifier with internal backticks doubled.

  Raises:
    TableMappingError: If `name` is empty.
  """
  if not name:
    raise TableMappingError("A Databricks identifier must not be empty.")
  return "`" + name.replace("`", "``") + "`"


@dataclasses.dataclass(frozen=True)
class ResolvedDatabricksTable:
  """Resolved Databricks `(catalog, schema, table)` target for a table.

  Attributes:
    catalog: Target Databricks catalog name.
    schema: Target Databricks schema name.
    table: Target Databricks table name.
  """

  catalog: str
  schema: str
  table: str

  @property
  def fqn(self) -> str:
    """Returns the backtick-quoted `catalog`.`schema`.`table` identifier."""
    return ".".join(
        quote_identifier(part)
        for part in (self.catalog, self.schema, self.table)
    )


@dataclasses.dataclass(frozen=True)
class ResolvedBigQueryTable:
  """Resolved BigQuery `(project, dataset, table)` target for a table.

  Attributes:
    project: Target GCP project ID.
    dataset: Target BigQuery dataset ID.
    table: Target BigQuery table ID.
    column_renames: Immutable mapping of source column name to target BigQuery
      column name.
  """

  project: str
  dataset: str
  table: str
  column_renames: Mapping[str, str] = dataclasses.field(default_factory=dict)

  def __post_init__(self) -> None:
    object.__setattr__(
        self,
        "column_renames",
        types.MappingProxyType(dict(self.column_renames)),
    )

  @property
  def table_id(self) -> str:
    """Returns the `project.dataset.table` identifier."""
    return f"{self.project}.{self.dataset}.{self.table}"


@dataclasses.dataclass(frozen=True)
class CompiledTableMapping:
  """A compiled table mapping loaded from `<project>/mappings/`.

  Attributes:
    source_catalog: Source Databricks catalog name in `tables.yaml`.
    source_schema: Source Databricks schema name in `tables.yaml`.
    source_table: Source Databricks table name in `tables.yaml`.
    target_project: Target GCP project ID in `tables.yaml`.
    target_dataset: Target BigQuery dataset ID in `tables.yaml`.
    target_table: Target BigQuery table ID in `tables.yaml`.
    column_renames: Immutable mapping of source column name to target column
      name.
    path: Filesystem path of the YAML file that defined this mapping.
  """

  source_catalog: str
  source_schema: str
  source_table: str
  target_project: str
  target_dataset: str
  target_table: str
  column_renames: Mapping[str, str] = dataclasses.field(default_factory=dict)
  path: pathlib.Path | None = None

  def __post_init__(self) -> None:
    object.__setattr__(
        self,
        "column_renames",
        types.MappingProxyType(dict(self.column_renames)),
    )

  @property
  def source_fqn(self) -> str:
    """Returns the unquoted `catalog.schema.table` source identifier."""
    return f"{self.source_catalog}.{self.source_schema}.{self.source_table}"

  @property
  def target_fqn(self) -> str:
    """Returns the unquoted `project.dataset.table` target identifier."""
    return f"{self.target_project}.{self.target_dataset}.{self.target_table}"

  @property
  def dedup_key(self) -> _MappingDedupKey:
    """Returns a normalized key to deduplicate identical namespace mappings."""
    return (
        self.source_catalog.casefold(),
        self.source_schema.casefold(),
        self.source_table.casefold(),
        self.target_project.casefold(),
        self.target_dataset.casefold(),
        self.target_table.casefold(),
        tuple(sorted(self.column_renames.items())),
    )


def _read_quoted_part(name: str, start: int) -> tuple[str, int]:
  """Reads the part quoted by the quote character at `name[start]`."""
  quote = name[start]
  pos = start + 1
  while (end := name.find(quote, pos)) != -1:
    if name.startswith(quote, end + 1):
      pos = end + 2
      continue
    return name[start + 1 : end].replace(quote * 2, quote), end + 1
  raise TableMappingError(f"Unterminated quoted identifier in {name!r}.")


def split_identifier(name: str) -> list[str]:
  """Splits a dot-delimited identifier, honoring `"` and backtick quotes.

  Args:
    name: Raw 1-, 2-, or 3-part SQL identifier string.

  Returns:
    The unquoted identifier parts in order.

  Raises:
    TableMappingError: If a quoted part is unterminated or followed by a
      character other than `.`.
  """
  parts: list[str] = []
  pos = 0
  while True:
    if name[pos : pos + 1] in _QUOTE_CHARS:
      part, pos = _read_quoted_part(name, pos)
      if pos < len(name) and name[pos] != ".":
        raise TableMappingError(
            f"Unexpected character {name[pos]!r} after quoted identifier in"
            f" {name!r}."
        )
    else:
      end = name.find(".", pos)
      if end == -1:
        end = len(name)
      part, pos = name[pos:end], end
    parts.append(part)
    if pos >= len(name):
      return parts
    pos += 1


def _extract_column_renames(raw_columns: object) -> dict[str, str]:
  """Extracts `sourceName` -> `targetName` column renames from a YAML list."""
  col_renames: dict[str, str] = {}
  if not isinstance(raw_columns, Sequence) or isinstance(
      raw_columns, (str, bytes)
  ):
    return col_renames
  for col_item in raw_columns:
    if isinstance(col_item, Mapping):
      col_src = col_item.get("sourceName")
      col_tgt = col_item.get("targetName")
      if (
          isinstance(col_src, str)
          and isinstance(col_tgt, str)
          and col_src
          and col_tgt
          and col_src != col_tgt
      ):
        col_renames[col_src] = col_tgt
  return col_renames


def _parse_compiled_mapping(
    data: object, path: pathlib.Path
) -> CompiledTableMapping | None:
  """Parses a single compiled `tables.yaml` payload, logging on failure."""
  if not isinstance(data, Mapping):
    logger.warning(
        "Skipping mapping file %s: root YAML value is not a mapping", path
    )
    return None
  source_name = data.get("sourceName")
  target_name = data.get("targetName")
  if (
      not isinstance(source_name, str)
      or not source_name
      or not isinstance(target_name, str)
      or not target_name
  ):
    logger.warning(
        "Skipping mapping file %s: missing string sourceName or targetName",
        path,
    )
    return None
  try:
    src_parts = split_identifier(source_name)
    tgt_parts = split_identifier(target_name)
  except TableMappingError as e:
    logger.warning("Skipping mapping file %s: %s", path, e)
    return None
  if (
      len(src_parts) != 3
      or not all(src_parts)
      or len(tgt_parts) != 3
      or not all(tgt_parts)
  ):
    logger.warning(
        "Skipping mapping file %s: sourceName=%r and targetName=%r must be"
        " 3-part identifiers",
        path,
        source_name,
        target_name,
    )
    return None
  return CompiledTableMapping(
      source_catalog=src_parts[0],
      source_schema=src_parts[1],
      source_table=src_parts[2],
      target_project=tgt_parts[0],
      target_dataset=tgt_parts[1],
      target_table=tgt_parts[2],
      column_renames=_extract_column_renames(data.get("columns")),
      path=path,
  )


def load_compiled_mappings(
    mappings_dir: str | os.PathLike[str],
) -> list[CompiledTableMapping]:
  """Loads compiled table mapping YAML files from `<mappings_dir>`.

  Args:
    mappings_dir: Directory containing compiled `tables.yaml` mapping files.

  Returns:
    Deduplicated list of `CompiledTableMapping` entries in path order.

  Raises:
    TableMappingError: If `mappings_dir` does not exist.
  """
  root = pathlib.Path(mappings_dir)
  if not root.is_dir():
    raise TableMappingError(f"Mappings directory {root} does not exist.")

  entries: list[CompiledTableMapping] = []
  seen_keys: set[_MappingDedupKey] = set()
  for path in sorted(root.rglob("*")):
    rel_parts = path.relative_to(root).parts
    if (
        not rel_parts
        or rel_parts[0].lower() in _IGNORED_MAPPING_SUBDIRS
        or path.suffix.lower() not in _MAPPING_YAML_SUFFIXES
        or path.name.lower() == _COMBINED_TABLES_YAML_NAME
        or any(part.startswith(".") for part in rel_parts)
        or not path.is_file()
    ):
      continue
    try:
      data = yaml.safe_load(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, yaml.YAMLError) as e:
      logger.warning("Skipping unreadable mapping file %s: %s", path, e)
      continue
    if (mapping := _parse_compiled_mapping(data, path)) is not None:
      dedup_key = mapping.dedup_key
      if dedup_key not in seen_keys:
        seen_keys.add(dedup_key)
        entries.append(mapping)
  return entries


def discover_compiled_mappings(
    environments_file: str | os.PathLike[str],
    mappings_dir: str | os.PathLike[str] | None,
) -> tuple[list[CompiledTableMapping], bool]:
  """Loads compiled mappings from `mappings_dir` or `<project>/mappings/databricks`.

  Args:
    environments_file: Path to `<project>/source/environments.yaml`.
    mappings_dir: Explicit `--mappings-dir` path, or `None` for auto-discovery
      from `<project>/mappings/databricks`.

  Returns:
    A `(compiled_mappings, require_mapping)` tuple where `require_mapping` is
    `True` when an explicit `mappings_dir` was provided.

  Raises:
    TableMappingError: If an explicit `mappings_dir` does not exist.
  """
  if mappings_dir is not None:
    return load_compiled_mappings(mappings_dir), True
  project_root = pathlib.Path(environments_file).absolute().parent.parent
  databricks_dir = project_root / "mappings" / "databricks"
  if databricks_dir.is_dir():
    return load_compiled_mappings(databricks_dir), False
  return [], False


def _strip_catalog_suffix(catalog: str, suffix: str | None) -> str:
  """Strips `suffix` from `catalog` (case-insensitively) when present."""
  if (
      suffix
      and len(catalog) > len(suffix)
      and catalog.casefold().endswith(suffix.casefold())
  ):
    return catalog[: -len(suffix)]
  return catalog


def _disambiguate_mappings(
    candidates: Sequence[CompiledTableMapping],
    destinations: config.Destinations,
    validation_catalog_suffix: str | None,
) -> list[CompiledTableMapping]:
  """Narrows `candidates` using the configured destinations when possible."""
  remaining = list(candidates)
  if len(remaining) > 1 and destinations.databricks:
    dest_cat = destinations.databricks.catalog
    base_cat = _strip_catalog_suffix(dest_cat, validation_catalog_suffix)
    cat_keys = {dest_cat.casefold(), base_cat.casefold()}
    dest_sch = destinations.databricks.schema_.casefold()
    if dest_sch:
      by_schema = [
          m for m in remaining if m.source_schema.casefold() == dest_sch
      ]
      remaining = by_schema or remaining
    if len(remaining) > 1:
      by_cat = [m for m in remaining if m.source_catalog.casefold() in cat_keys]
      remaining = by_cat or remaining

  if len(remaining) > 1 and destinations.bigquery:
    dest_ds = destinations.bigquery.dataset.casefold()
    if dest_ds:
      by_ds = [m for m in remaining if m.target_dataset.casefold() == dest_ds]
      remaining = by_ds or remaining

  return remaining


def _match_source_candidates(
    source_key: str,
    compiled_mappings: Sequence[CompiledTableMapping],
    validation_catalog_suffix: str | None,
) -> list[CompiledTableMapping]:
  """Returns compiled mappings whose source identifier matches `source_key`."""
  match split_identifier(source_key):
    case [cat, sch, rel]:
      base_cat = _strip_catalog_suffix(cat, validation_catalog_suffix)
      cat_keys = {cat.casefold(), base_cat.casefold()}
      return [
          m
          for m in compiled_mappings
          if m.source_catalog.casefold() in cat_keys
          and m.source_schema.casefold() == sch.casefold()
          and m.source_table.casefold() == rel.casefold()
      ]
    case [sch, rel]:
      return [
          m
          for m in compiled_mappings
          if m.source_schema.casefold() == sch.casefold()
          and m.source_table.casefold() == rel.casefold()
      ]
    case [rel]:
      return [
          m
          for m in compiled_mappings
          if m.source_table.casefold() == rel.casefold()
      ]
    case _:
      return []


def _match_target_candidates(
    target_key: str,
    compiled_mappings: Sequence[CompiledTableMapping],
) -> list[CompiledTableMapping]:
  """Returns compiled mappings whose target identifier matches `target_key`."""
  match split_identifier(target_key):
    case [_, ds, rel] | [ds, rel]:
      return [
          m
          for m in compiled_mappings
          if m.target_dataset.casefold() == ds.casefold()
          and m.target_table.casefold() == rel.casefold()
      ]
    case [rel]:
      return [
          m
          for m in compiled_mappings
          if m.target_table.casefold() == rel.casefold()
      ]
    case _:
      return []


def _single_mapping_or_raise(
    table_name: str,
    candidates: Sequence[CompiledTableMapping],
    *,
    fqn: Callable[[CompiledTableMapping], str],
    kind_label: str = "compiled mappings",
) -> CompiledTableMapping | None:
  """Returns the single candidate, None if empty, or raises TableMappingError."""
  if len(candidates) > 1:
    names = ", ".join(sorted(fqn(m) for m in candidates))
    raise TableMappingError(
        f"Table {table_name!r} matches multiple {kind_label}"
        f" ({names}); qualify the table name (e.g. 'schema.table' or"
        " 'catalog.schema.table') or set sourceName/targetName."
    )
  return candidates[0] if candidates else None


def _match_compiled_mapping(
    table_config: config.TableConfig,
    compiled_mappings: Sequence[CompiledTableMapping],
    destinations: config.Destinations,
    validation_catalog_suffix: str | None,
) -> CompiledTableMapping | None:
  """Finds the compiled mapping for `table_config`, or `None` if unmapped."""
  if not compiled_mappings:
    return None

  source_key = table_config.source_name or table_config.name
  src_candidates = _disambiguate_mappings(
      _match_source_candidates(
          source_key, compiled_mappings, validation_catalog_suffix
      ),
      destinations,
      validation_catalog_suffix,
  )
  if len(src_candidates) > 1 and table_config.target_name:
    if narrowed := _match_target_candidates(
        table_config.target_name, src_candidates
    ):
      src_candidates = narrowed
  if matched := _single_mapping_or_raise(
      table_config.name, src_candidates, fqn=lambda m: m.source_fqn
  ):
    return matched

  target_key = table_config.target_name or table_config.name
  tgt_candidates = _disambiguate_mappings(
      _match_target_candidates(target_key, compiled_mappings),
      destinations,
      validation_catalog_suffix,
  )
  return _single_mapping_or_raise(
      table_config.name,
      tgt_candidates,
      fqn=lambda m: m.target_fqn,
      kind_label="compiled target mappings",
  )


def _apply_three_part_override(
    default_first: str,
    default_second: str,
    default_third: str,
    override: str | None,
    *,
    label: str,
    table_name: str,
) -> tuple[str, str, str]:
  """Resolves a 1-, 2-, or 3-part identifier override against defaults."""
  if not override:
    return default_first, default_second, default_third
  match split_identifier(override):
    case [third] if third:
      return default_first, default_second, third
    case [second, third] if second and third:
      return default_first, second, third
    case [first, second, third] if first and second and third:
      return first, second, third
    case _:
      raise TableMappingError(
          f"Invalid {label} {override!r} on table {table_name!r}."
      )


def build_databricks_table_target(
    dest: config.DatabricksDestination,
    table_name: str,
    *,
    source_name: str | None = None,
    matched: CompiledTableMapping | None = None,
) -> ResolvedDatabricksTable:
  """Constructs a `ResolvedDatabricksTable` from mapping and override inputs.

  Args:
    dest: Databricks destination supplying the default catalog and schema.
    table_name: Logical `TableConfig.name`, used as the default table name.
    source_name: Optional 1-, 2-, or 3-part override; a 3-part value replaces
      `dest.catalog`.
    matched: Optional compiled mapping whose schema and table replace defaults.

  Returns:
    The resolved `ResolvedDatabricksTable`.

  Raises:
    TableMappingError: If `source_name` is malformed.
  """
  sch = matched.source_schema if matched is not None else dest.schema_
  tbl = matched.source_table if matched is not None else table_name
  cat, sch, tbl = _apply_three_part_override(
      dest.catalog,
      sch,
      tbl,
      source_name,
      label="Databricks sourceName",
      table_name=table_name,
  )
  return ResolvedDatabricksTable(catalog=cat, schema=sch, table=tbl)


def build_bigquery_table_target(
    dest: config.BigQueryDestination,
    project: str,
    table_config: config.TableConfig,
    *,
    matched: CompiledTableMapping | None = None,
) -> ResolvedBigQueryTable:
  """Constructs a `ResolvedBigQueryTable` from mapping and override inputs.

  Args:
    dest: BigQuery destination supplying the default dataset.
    project: Target GCP project ID from `dest.project` or the verified GCP
      environment.
    table_config: Table configuration supplying `name` and optional `targetName`
      override; a 3-part `targetName` replaces `project`.
    matched: Optional compiled mapping whose dataset, table, and column renames
      replace defaults.

  Returns:
    The resolved `ResolvedBigQueryTable`.

  Raises:
    TableMappingError: If `table_config.target_name` is malformed.
  """
  ds = matched.target_dataset if matched is not None else dest.dataset
  tbl = matched.target_table if matched is not None else table_config.name
  col_renames: Mapping[str, str] = (
      matched.column_renames if matched is not None else {}
  )
  proj, ds, tbl = _apply_three_part_override(
      project,
      ds,
      tbl,
      table_config.target_name,
      label="BigQuery targetName",
      table_name=table_config.name,
  )
  return ResolvedBigQueryTable(
      project=proj,
      dataset=ds,
      table=tbl,
      column_renames=col_renames,
  )


def resolve_table_targets(
    datagen_config: config.DataGenConfig,
    compiled_mappings: Sequence[CompiledTableMapping],
    *,
    validation_catalog_suffix: str | None = None,
    require_mapping: bool = False,
) -> tuple[
    dict[str, ResolvedDatabricksTable], dict[str, ResolvedBigQueryTable]
]:
  """Resolves per-engine table targets from compiled mappings and overrides.

  Args:
    datagen_config: Main configuration model with destinations and tables.
    compiled_mappings: Sequence of compiled `tables.yaml` mappings.
    validation_catalog_suffix: Optional dev catalog suffix (such as `_test`)
      stripped when matching source catalog names against mappings.
    require_mapping: When `True`, raises `TableMappingError` if a table matches
      no compiled mapping and sets neither `sourceName` nor `targetName`.

  Returns:
    A `(databricks_tables, bigquery_tables)` tuple mapping `TableConfig.name`
    to resolved table targets.

  Raises:
    TableMappingError: If a table matches multiple mappings, lacks a required
      mapping, or defines a malformed `sourceName`/`targetName` override.
  """
  destinations = datagen_config.destinations or config.Destinations()
  databricks_tables: dict[str, ResolvedDatabricksTable] = {}
  bigquery_tables: dict[str, ResolvedBigQueryTable] = {}

  for table_config in datagen_config.tables:
    matched = _match_compiled_mapping(
        table_config,
        compiled_mappings,
        destinations,
        validation_catalog_suffix,
    )
    if (
        require_mapping
        and matched is None
        and not table_config.source_name
        and not table_config.target_name
    ):
      raise TableMappingError(
          f"No compiled table mapping found for table {table_config.name!r}."
      )

    if (
        matched is None
        and table_config.source_name is None
        and table_config.target_name is None
    ):
      continue

    if destinations.databricks:
      databricks_tables[table_config.name] = build_databricks_table_target(
          destinations.databricks,
          table_config.name,
          source_name=table_config.source_name,
          matched=matched,
      )
    if destinations.bigquery:
      bigquery_tables[table_config.name] = build_bigquery_table_target(
          destinations.bigquery,
          destinations.bigquery.project,
          table_config,
          matched=matched,
      )

  return databricks_tables, bigquery_tables
