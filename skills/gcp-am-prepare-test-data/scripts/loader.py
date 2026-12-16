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

"""Loaders for pushing generated data to BigQuery and Databricks.

Every load needs the `VerifiedDestinations` returned by `verify_destinations`,
which refuses any target outside the development environment before anything
is written to either system.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import contextlib
import dataclasses
import datetime
import decimal
import io
import logging
import os
import re
import types
from typing import Any, Protocol, TypeAlias

from google.api_core import exceptions as google_exceptions
from google.cloud import bigquery
import pyarrow.parquet as pq

from . import config
from . import env_guard
from . import table_mappings

# pylint: disable=g-import-not-at-top
try:
  from databricks import sql
  from databricks.sdk import WorkspaceClient
except ImportError:
  sql = None
  WorkspaceClient = None
# pylint: enable=g-import-not-at-top

logger = logging.getLogger(__name__)

_DATABRICKS_INSERT_CHUNK_SIZE: int = 1_000
_MAX_SPARK_DECIMAL_PRECISION: int = 38

_BIGQUERY_PROJECT_RE = re.compile(
    r"(?:[a-z][a-z0-9.-]*:)?[a-z][a-z0-9-]{4,28}[a-z0-9]"
)
_BIGQUERY_DATASET_RE = re.compile(r"[A-Za-z0-9_]{1,1024}")
_BIGQUERY_TABLE_RE = re.compile(r"[\w\- ]{1,1024}")

_SPARK_TYPE_BY_LOGICAL_TYPE: Mapping[config.DataType, str] = (
    types.MappingProxyType({
        config.DataType.TINYINT: "TINYINT",
        config.DataType.BYTE: "TINYINT",
        config.DataType.BYTEINT: "TINYINT",
        config.DataType.INT8: "TINYINT",
        config.DataType.SMALLINT: "SMALLINT",
        config.DataType.SHORT: "SMALLINT",
        config.DataType.INT16: "SMALLINT",
        config.DataType.INT: "INT",
        config.DataType.INTEGER: "INT",
        config.DataType.INT32: "INT",
        config.DataType.BIGINT: "BIGINT",
        config.DataType.LONG: "BIGINT",
        config.DataType.INT64: "BIGINT",
        config.DataType.FLOAT: "DOUBLE",
        config.DataType.DOUBLE: "DOUBLE",
        config.DataType.FLOAT64: "DOUBLE",
        config.DataType.STRING: "STRING",
        config.DataType.TEXT: "STRING",
        config.DataType.VARCHAR: "STRING",
        config.DataType.UUID: "STRING",
        config.DataType.BOOLEAN: "BOOLEAN",
        config.DataType.BOOL: "BOOLEAN",
        config.DataType.DATE: "DATE",
        config.DataType.TIMESTAMP: "TIMESTAMP",
    })
)


class LoadError(Exception):
  """Raised when a load is refused or cannot run."""


DatabricksHeaderFactory: TypeAlias = Callable[[], Mapping[str, str]]


class DatabricksClientConfig(Protocol):
  """The part of `databricks.sdk.core.Config` the loader reads."""

  host: str | None

  def authenticate(self) -> Mapping[str, str]:
    """Returns authentication headers for an outgoing request."""
    ...


class DatabricksWorkspaceClient(Protocol):
  """The part of `databricks.sdk.WorkspaceClient` the loader reads."""

  config: DatabricksClientConfig


@dataclasses.dataclass(frozen=True)
class VerifiedDatabricksConnection:
  """A verified Databricks target with what the loader connects with.

  Attributes:
    target: The verified Databricks target.
    http_path: SQL warehouse HTTP path (`DATABRICKS_HTTP_PATH`).
    auth_header_factory: Zero-argument callable returning fresh request auth
      headers for the pinned profile (`Config.authenticate`).
  """

  target: env_guard.VerifiedDatabricksTarget
  http_path: str
  auth_header_factory: DatabricksHeaderFactory = dataclasses.field(repr=False)


@dataclasses.dataclass(frozen=True)
class VerifiedDestinations:
  """Destinations that passed `verify_destinations`.

  Attributes:
    bigquery: The verified BigQuery target, if BigQuery is configured.
    databricks: The verified Databricks connection, if Databricks is configured.
    databricks_tables: Optional mapping of `TableConfig.name` to resolved
      Databricks targets (populated when compiled mappings or per-table target
      overrides are present).
    bigquery_tables: Optional mapping of `TableConfig.name` to resolved BigQuery
      targets (populated when compiled mappings or per-table target overrides
      are present).
  """

  bigquery: env_guard.VerifiedBigQueryTarget | None
  databricks: VerifiedDatabricksConnection | None
  databricks_tables: Mapping[str, table_mappings.ResolvedDatabricksTable] = (
      dataclasses.field(default_factory=dict)
  )
  bigquery_tables: Mapping[str, table_mappings.ResolvedBigQueryTable] = (
      dataclasses.field(default_factory=dict)
  )

  def __post_init__(self) -> None:
    object.__setattr__(
        self,
        "databricks_tables",
        types.MappingProxyType(dict(self.databricks_tables)),
    )
    object.__setattr__(
        self,
        "bigquery_tables",
        types.MappingProxyType(dict(self.bigquery_tables)),
    )


def _quote_identifier(name: str) -> str:
  """Returns `name` as a backtick-quoted Databricks identifier."""
  try:
    return table_mappings.quote_identifier(name)
  except table_mappings.TableMappingError as e:
    raise LoadError(str(e)) from e


def _databricks_table_fqn(
    dest: config.DatabricksDestination,
    table_name: str,
    databricks_tables: (
        Mapping[str, table_mappings.ResolvedDatabricksTable] | None
    ) = None,
    *,
    source_name: str | None = None,
) -> str:
  """Returns the quoted `catalog`.`schema`.`table` name of a table."""
  try:
    if (
        databricks_tables
        and (resolved := databricks_tables.get(table_name)) is not None
    ):
      return resolved.fqn
    return table_mappings.build_databricks_table_target(
        dest, table_name, source_name=source_name
    ).fqn
  except table_mappings.TableMappingError as e:
    raise LoadError(str(e)) from e


def _resolve_bigquery_table_target(
    dest: config.BigQueryDestination,
    project: str,
    table_config: config.TableConfig,
    bigquery_tables: (
        Mapping[str, table_mappings.ResolvedBigQueryTable] | None
    ) = None,
) -> table_mappings.ResolvedBigQueryTable:
  """Returns the resolved BigQuery `(project, dataset, table)` for a table."""
  if (
      bigquery_tables
      and (resolved := bigquery_tables.get(table_config.name)) is not None
  ):
    return resolved
  try:
    return table_mappings.build_bigquery_table_target(
        dest, project, table_config
    )
  except table_mappings.TableMappingError as e:
    raise LoadError(str(e)) from e


def _validate_bigquery_ids(project: str, dataset: str, table: str) -> None:
  """Refuses BigQuery project, dataset or table IDs BigQuery would not accept.

  Args:
    project: GCP project ID, optionally domain-scoped (`example.com:proj`).
    dataset: BigQuery dataset ID.
    table: BigQuery table ID; it must not contain `.`.

  Raises:
    LoadError: If any ID is invalid.
  """
  for kind, value, pattern in (
      ("project", project, _BIGQUERY_PROJECT_RE),
      ("dataset", dataset, _BIGQUERY_DATASET_RE),
      ("table", table, _BIGQUERY_TABLE_RE),
  ):
    if not pattern.fullmatch(value):
      raise LoadError(f"Invalid BigQuery {kind} ID {value!r}.")


def _require_databricks_dependencies() -> None:
  """Refuses when the Databricks SDK or SQL connector is not installed."""
  if WorkspaceClient is None or sql is None:
    raise LoadError(
        "databricks-sdk and databricks-sql-connector are required for"
        " Databricks loading."
    )


def _default_workspace_client(profile: str) -> DatabricksWorkspaceClient:
  """Returns a Databricks workspace client pinned to `profile`."""
  return WorkspaceClient(profile=profile)


def _verify_bigquery(
    dest: config.BigQueryDestination,
    tables: Sequence[config.TableConfig],
    *,
    bigquery_tables: (
        Mapping[str, table_mappings.ResolvedBigQueryTable] | None
    ) = None,
    gcp_environments_file: str | os.PathLike[str],
    gcp_environment: str | None,
    environ: Mapping[str, str],
) -> env_guard.VerifiedBigQueryTarget:
  """Validates the BigQuery IDs and verifies the development project."""
  projects: list[str] = [dest.project]
  for table_config in tables:
    resolved = _resolve_bigquery_table_target(
        dest, dest.project, table_config, bigquery_tables
    )
    _validate_bigquery_ids(resolved.project, resolved.dataset, resolved.table)
    projects.append(resolved.project)
  return env_guard.verify_bigquery_target(
      gcp_environments_file=gcp_environments_file,
      gcp_environment=gcp_environment,
      projects=projects,
      environ=environ,
  )


def _verify_databricks(
    dest: config.DatabricksDestination,
    *,
    extra_catalogs: Sequence[str] = (),
    environments_file: str | os.PathLike[str],
    environment: str,
    environ: Mapping[str, str],
    workspace_client_factory: Callable[[str], DatabricksWorkspaceClient],
) -> VerifiedDatabricksConnection:
  """Verifies the Databricks target and keeps the pinned profile's auth."""
  _require_databricks_dependencies()
  http_path = environ.get("DATABRICKS_HTTP_PATH")
  if not http_path:
    raise LoadError(
        "DATABRICKS_HTTP_PATH environment variable is required for"
        " Databricks loading."
    )
  clients: dict[str, DatabricksWorkspaceClient] = {}

  def lookup_host(profile: str) -> str | None:
    client = workspace_client_factory(profile)
    clients[profile] = client
    return client.config.host

  target = env_guard.verify_databricks_target(
      environments_file=environments_file,
      environment=environment,
      catalogs=[dest.catalog, *extra_catalogs],
      profile_host_lookup=lookup_host,
      environ=environ,
  )
  return VerifiedDatabricksConnection(
      target=target,
      http_path=http_path,
      auth_header_factory=clients[target.profile].config.authenticate,
  )


def _verify_extra_databricks_catalogs(
    dest: config.DatabricksDestination,
    databricks: VerifiedDatabricksConnection,
    databricks_tables: Mapping[str, table_mappings.ResolvedDatabricksTable],
    *,
    environments_file: str | os.PathLike[str],
    environment: str,
    environ: Mapping[str, str],
    workspace_client_factory: Callable[[str], DatabricksWorkspaceClient] | None,
) -> VerifiedDatabricksConnection:
  """Re-verifies Databricks when resolved tables reference extra catalogs."""
  extra_catalogs = [
      t.catalog
      for t in databricks_tables.values()
      if t.catalog.lower() not in databricks.target.catalogs
  ]
  if not extra_catalogs:
    return databricks
  return _verify_databricks(
      dest,
      extra_catalogs=extra_catalogs,
      environments_file=environments_file,
      environment=environment,
      environ=environ,
      workspace_client_factory=workspace_client_factory
      or _default_workspace_client,
  )


def _preflight_databricks_tables(
    dest: config.DatabricksDestination,
    tables: Sequence[config.TableConfig],
    databricks_tables: Mapping[str, table_mappings.ResolvedDatabricksTable],
) -> None:
  """Validates Databricks table FQNs and Spark SQL column types."""
  for table_config in tables:
    _databricks_table_fqn(
        dest,
        table_config.name,
        databricks_tables,
        source_name=table_config.source_name,
    )
    for col in table_config.columns:
      try:
        _spark_type_from_column(col)
      except ValueError as e:
        raise LoadError(
            f"Table {table_config.name!r} column {col.name!r}: {e}"
        ) from e


def _resolve_and_preflight_targets(
    datagen_config: config.DataGenConfig,
    destinations: config.Destinations,
    databricks: VerifiedDatabricksConnection | None,
    *,
    environments_file: str | os.PathLike[str],
    environment: str,
    mappings_dir: str | os.PathLike[str] | None,
    environ: Mapping[str, str],
    workspace_client_factory: Callable[[str], DatabricksWorkspaceClient] | None,
) -> tuple[
    VerifiedDatabricksConnection | None,
    dict[str, table_mappings.ResolvedDatabricksTable],
    dict[str, table_mappings.ResolvedBigQueryTable],
]:
  """Resolves per-table targets and runs Databricks catalog/table preflight."""
  try:
    compiled_mappings, require_mapping = (
        table_mappings.discover_compiled_mappings(
            environments_file, mappings_dir
        )
    )
    databricks_tables, bigquery_tables = table_mappings.resolve_table_targets(
        datagen_config,
        compiled_mappings,
        validation_catalog_suffix=(
            databricks.target.validation_catalog_suffix if databricks else None
        ),
        require_mapping=require_mapping,
    )
  except table_mappings.TableMappingError as e:
    raise LoadError(str(e)) from e

  if destinations.databricks and databricks:
    databricks = _verify_extra_databricks_catalogs(
        destinations.databricks,
        databricks,
        databricks_tables,
        environments_file=environments_file,
        environment=environment,
        environ=environ,
        workspace_client_factory=workspace_client_factory,
    )
    _preflight_databricks_tables(
        destinations.databricks, datagen_config.tables, databricks_tables
    )
  return databricks, databricks_tables, bigquery_tables


def verify_destinations(
    datagen_config: config.DataGenConfig,
    *,
    environments_file: str | os.PathLike[str],
    environment: str,
    gcp_environments_file: str | os.PathLike[str] | None = None,
    gcp_environment: str | None = None,
    mappings_dir: str | os.PathLike[str] | None = None,
    environ: Mapping[str, str] | None = None,
    workspace_client_factory: (
        Callable[[str], DatabricksWorkspaceClient] | None
    ) = None,
) -> VerifiedDestinations:
  """Runs every pre-write check of a load; writes nothing.

  Args:
    datagen_config: Main configuration model with destinations and tables.
    environments_file: Path to `<project>/source/environments.yaml`.
    environment: Development environment name (or its Databricks profile).
    gcp_environments_file: Path to `gcp/environments.yaml`; it must be in the
      same migration project as `environments_file` and defaults to
      `<project>/gcp/environments.yaml`.
    gcp_environment: GCP environment name; defaults to the single writable
      development environment in `gcp/environments.yaml`.
    mappings_dir: Optional path to a directory containing compiled `tables.yaml`
      files; defaults to `<project>/mappings/databricks` when present.
    environ: Process environment; defaults to `os.environ`.
    workspace_client_factory: Builds a Databricks workspace client for a
      profile; defaults to `WorkspaceClient(profile=...)`.

  Returns:
    The verified destinations, to pass to `load_data`.

  Raises:
    env_guard.EnvironmentGuardError: If a destination is outside the
      development environment.
    LoadError: If a BigQuery ID is invalid, the Databricks dependencies are
      missing, or `DATABRICKS_HTTP_PATH` is not set.
  """
  environ = os.environ if environ is None else environ
  destinations = datagen_config.destinations or config.Destinations()
  databricks: VerifiedDatabricksConnection | None = None
  if destinations.databricks:
    databricks = _verify_databricks(
        destinations.databricks,
        environments_file=environments_file,
        environment=environment,
        environ=environ,
        workspace_client_factory=workspace_client_factory
        or _default_workspace_client,
    )
  elif destinations.bigquery:
    env_guard.verify_source_environment(
        environments_file=environments_file,
        environment=environment,
        environ=environ,
    )

  databricks, databricks_tables, bigquery_tables = (
      _resolve_and_preflight_targets(
          datagen_config,
          destinations,
          databricks,
          environments_file=environments_file,
          environment=environment,
          mappings_dir=mappings_dir,
          environ=environ,
          workspace_client_factory=workspace_client_factory,
      )
  )

  bigquery_target: env_guard.VerifiedBigQueryTarget | None = None
  if destinations.bigquery:
    bigquery_target = _verify_bigquery(
        destinations.bigquery,
        datagen_config.tables,
        bigquery_tables=bigquery_tables,
        gcp_environments_file=env_guard.resolve_gcp_environments_file(
            environments_file, gcp_environments_file
        ),
        gcp_environment=gcp_environment,
        environ=environ,
    )
  return VerifiedDestinations(
      bigquery=bigquery_target,
      databricks=databricks,
      databricks_tables=databricks_tables,
      bigquery_tables=bigquery_tables,
  )


def _require_verified(
    destinations: config.Destinations,
    verified: VerifiedDestinations,
    tables: Sequence[config.TableConfig] = (),
) -> None:
  """Refuses a configured destination that `verified` does not cover."""
  if destinations.bigquery and (
      verified.bigquery is None
      or destinations.bigquery.project != verified.bigquery.project
      or any(
          t.project != verified.bigquery.project
          for t in verified.bigquery_tables.values()
      )
      or any(
          (t.source_name or t.target_name)
          and t.name not in verified.bigquery_tables
          for t in tables
      )
  ):
    raise LoadError(
        "The BigQuery destination was not verified; run verify_destinations."
    )
  if destinations.databricks and (
      verified.databricks is None
      or destinations.databricks.catalog.lower()
      not in verified.databricks.target.catalogs
      or any(
          t.catalog.lower() not in verified.databricks.target.catalogs
          for t in verified.databricks_tables.values()
      )
      or any(
          (t.source_name or t.target_name)
          and t.name not in verified.databricks_tables
          for t in tables
      )
  ):
    raise LoadError(
        "The Databricks destination was not verified; run verify_destinations."
    )


def _table_file(output_dir: str | os.PathLike[str], table_name: str) -> str:
  """Returns the Parquet file the loader reads for a table."""
  return os.path.join(output_dir, f"{table_name}.parquet")


def _missing_file(
    table_config: config.TableConfig,
    output_dir: str | os.PathLike[str] | None,
) -> str | None:
  """Returns the table's file if `output_dir` is given and lacks it."""
  if output_dir is None:
    return None
  file_path = _table_file(output_dir, table_config.name)
  return None if os.path.isfile(file_path) else file_path


def _row_count(
    table_config: config.TableConfig,
    output_dir: str | os.PathLike[str] | None,
) -> int:
  """Returns the rows of the table's file, else the configured row count."""
  if output_dir is None:
    return table_config.rows
  file_path = _table_file(output_dir, table_config.name)
  try:
    return pq.read_metadata(file_path).num_rows
  except (OSError, ValueError) as e:
    raise LoadError(f"Cannot read Parquet metadata of {file_path}: {e}") from e


def _databricks_plan_lines(
    dest: config.DatabricksDestination,
    target: env_guard.VerifiedDatabricksTarget,
    tables: Sequence[config.TableConfig],
    output_dir: str | os.PathLike[str] | None,
    databricks_tables: (
        Mapping[str, table_mappings.ResolvedDatabricksTable] | None
    ) = None,
) -> list[str]:
  """Returns the Databricks part of the load plan."""
  lines = [
      f"  Databricks environment: {target.environment}",
      f"  Databricks profile: {target.profile}",
      f"  Profile host: {target.host}",
      f"  Catalog suffix: {target.validation_catalog_suffix}",
  ]
  for table_config in tables:
    fqn = _databricks_table_fqn(
        dest,
        table_config.name,
        databricks_tables,
        source_name=table_config.source_name,
    )
    if missing := _missing_file(table_config, output_dir):
      lines.append(f"    {fqn}: skipped: no file at {missing}")
      continue
    rows = _row_count(table_config, output_dir)
    lines += [
        f"    CREATE TABLE IF NOT EXISTS {fqn}",
        f"    TRUNCATE TABLE {fqn}",
        f"    INSERT INTO {fqn} ({rows} rows)",
    ]
  return lines


def _bigquery_plan_lines(
    dest: config.BigQueryDestination,
    target: env_guard.VerifiedBigQueryTarget,
    tables: Sequence[config.TableConfig],
    output_dir: str | os.PathLike[str] | None,
    bigquery_tables: (
        Mapping[str, table_mappings.ResolvedBigQueryTable] | None
    ) = None,
) -> list[str]:
  """Returns the BigQuery part of the load plan."""
  lines = [
      f"  BigQuery project: {target.project} (GCP environment"
      f" {target.gcp_environment})"
  ]
  for table_config in tables:
    resolved = _resolve_bigquery_table_target(
        dest, target.project, table_config, bigquery_tables
    )
    table_id = resolved.table_id
    if missing := _missing_file(table_config, output_dir):
      lines.append(f"    {table_id}: skipped: no file at {missing}")
      continue
    rows = _row_count(table_config, output_dir)
    lines += [
        f"    TRUNCATE TABLE {table_id}",
        f"    WRITE_APPEND {table_id} ({rows} rows)",
    ]
  return lines


def format_load_plan(
    datagen_config: config.DataGenConfig,
    verified: VerifiedDestinations,
    *,
    output_dir: str | os.PathLike[str] | None = None,
) -> str:
  """Returns the load plan shown by `--dry-run` and before a load.

  Args:
    datagen_config: Main configuration model with destinations and tables.
    verified: The verified destinations.
    output_dir: Directory with the files to load; without it the configured row
      counts are shown (the files are generated later).

  Returns:
    A multi-line summary naming every table that would be created, truncated,
    inserted into or appended to.

  Raises:
    LoadError: If a configured destination was not verified.
  """
  destinations = datagen_config.destinations or config.Destinations()
  _require_verified(destinations, verified, datagen_config.tables)
  lines = ["Load plan:"]
  if destinations.databricks and verified.databricks:
    lines += _databricks_plan_lines(
        destinations.databricks,
        verified.databricks.target,
        datagen_config.tables,
        output_dir,
        verified.databricks_tables,
    )
  if destinations.bigquery and verified.bigquery:
    lines += _bigquery_plan_lines(
        destinations.bigquery,
        verified.bigquery,
        datagen_config.tables,
        output_dir,
        verified.bigquery_tables,
    )
  if not (destinations.databricks or destinations.bigquery):
    lines.append("  No destinations configured; nothing to load.")
  return "\n".join(lines)


def load_data(
    datagen_config: config.DataGenConfig,
    output_dir: str | os.PathLike[str],
    verified: VerifiedDestinations,
) -> None:
  """Loads generated data to configured destinations.

  Args:
    datagen_config: Main configuration model with destinations and tables.
    output_dir: Directory containing exported data files.
    verified: The destinations returned by `verify_destinations`.

  Raises:
    LoadError: If a configured destination was not verified.
  """
  destinations = datagen_config.destinations
  if not destinations:
    logger.info("No destinations configured. Skipping load.")
    return
  _require_verified(destinations, verified, datagen_config.tables)

  format_ = datagen_config.output.format_
  if format_ != "parquet":
    logger.warning(
        "Loading is optimized for 'parquet' format (current: '%s'); "
        "complex types might not be supported.",
        format_,
    )

  if destinations.bigquery and verified.bigquery:
    _load_to_bigquery(
        destinations.bigquery,
        datagen_config.tables,
        output_dir,
        project=verified.bigquery.project,
        bigquery_tables=verified.bigquery_tables or None,
    )

  if destinations.databricks and verified.databricks:
    _load_to_databricks(
        destinations.databricks,
        datagen_config.tables,
        output_dir,
        server_hostname=env_guard.normalize_host(
            verified.databricks.target.host
        ),
        http_path=verified.databricks.http_path,
        auth_header_factory=verified.databricks.auth_header_factory,
        databricks_tables=verified.databricks_tables or None,
    )


def _prepare_parquet_stream_with_renames(
    file_path: str, column_renames: Mapping[str, str]
) -> io.BytesIO | None:
  """Validates `file_path` and returns a renamed Parquet stream when needed."""
  if not column_renames:
    pq.read_metadata(file_path)
    return None
  arrow_table = pq.read_table(file_path)
  col_names = arrow_table.column_names
  new_names = [column_renames.get(name, name) for name in col_names]
  if new_names == col_names:
    return None
  renamed_table = arrow_table.rename_columns(new_names)
  buf = io.BytesIO()
  pq.write_table(renamed_table, buf)
  buf.seek(0)
  return buf


def _load_to_bigquery(
    dest: config.BigQueryDestination,
    tables: Sequence[config.TableConfig],
    output_dir: str | os.PathLike[str],
    *,
    project: str,
    bigquery_tables: (
        Mapping[str, table_mappings.ResolvedBigQueryTable] | None
    ) = None,
) -> None:
  """Loads Parquet files to BigQuery without replacing existing table schemas.

  Args:
    dest: BigQuery destination settings.
    tables: Sequence of TableConfig objects to load.
    output_dir: Directory containing parquet files.
    project: The verified development GCP project.
    bigquery_tables: Optional resolved per-table BigQuery targets.
  """
  logger.info("Starting BigQuery Load to %s.%s", project, dest.dataset)
  client = bigquery.Client(project=project)

  for table_config in tables:
    resolved = _resolve_bigquery_table_target(
        dest, project, table_config, bigquery_tables
    )
    table_id = resolved.table_id

    file_path = _table_file(output_dir, table_config.name)
    if not os.path.isfile(file_path):
      logger.warning(
          "No file found for table %s at %s",
          table_config.name,
          file_path,
      )
      continue

    logger.info("Loading %s to %s...", file_path, table_id)

    # Validate and optionally rename the local Parquet file before truncating
    # the remote table so a corrupted file never leaves the remote table empty.
    # Uses TRUNCATE TABLE (ignoring NotFound) + WRITE_APPEND so existing schemas
    # from gcp/ddl/ are preserved while missing tables are still created.
    renamed_stream = _prepare_parquet_stream_with_renames(
        file_path, resolved.column_renames
    )
    try:
      client.query(f"TRUNCATE TABLE `{table_id}`").result()
    except google_exceptions.NotFound:
      logger.debug(
          "BigQuery table %s does not exist yet; load will create it.",
          table_id,
      )

    parquet_options = bigquery.ParquetOptions()
    parquet_options.enable_list_inference = True
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        decimal_target_types=[
            bigquery.DecimalTargetType.NUMERIC,
            bigquery.DecimalTargetType.BIGNUMERIC,
        ],
        parquet_options=parquet_options,
    )
    if renamed_stream is not None:
      job = client.load_table_from_file(
          renamed_stream, table_id, job_config=job_config
      )
    else:
      with open(file_path, "rb") as source_file:
        job = client.load_table_from_file(
            source_file, table_id, job_config=job_config
        )

    job.result()  # Waits for the job to complete.
    logger.info("Loaded %s successfully.", table_config.name)


def _load_to_databricks(
    dest: config.DatabricksDestination,
    tables: Sequence[config.TableConfig],
    output_dir: str | os.PathLike[str],
    *,
    server_hostname: str,
    http_path: str,
    auth_header_factory: DatabricksHeaderFactory,
    databricks_tables: (
        Mapping[str, table_mappings.ResolvedDatabricksTable] | None
    ) = None,
) -> None:
  """Loads data to Databricks using SQL Connector and chunked inserts.

  Args:
    dest: Databricks destination settings.
    tables: Sequence of TableConfig objects to load.
    output_dir: Directory containing parquet files.
    server_hostname: Verified workspace host, without scheme.
    http_path: SQL warehouse HTTP path.
    auth_header_factory: Zero-argument header factory from the pinned profile's
      SDK config (`Config.authenticate`).
    databricks_tables: Optional resolved per-table Databricks targets.

  Raises:
    LoadError: If databricks-sql-connector is not installed.
  """
  logger.info("Starting Databricks Load to %s.%s", dest.catalog, dest.schema_)
  if sql is None:
    raise LoadError(
        "databricks-sql-connector is required for Databricks loading."
    )

  logger.info(
      "Connecting to Databricks SQL Warehouse at %s...", server_hostname
  )
  with (
      contextlib.closing(
          sql.connect(
              server_hostname=server_hostname,
              http_path=http_path,
              # The connector invokes credentials_provider() once to obtain a
              # zero-argument header factory for outgoing requests.
              credentials_provider=lambda: auth_header_factory,
          )
      ) as connection,
      contextlib.closing(connection.cursor()) as cursor,
  ):
    for table_config in tables:
      _load_single_table_to_databricks(
          cursor,
          table_config,
          dest,
          output_dir,
          databricks_tables=databricks_tables,
      )


def _format_sql_row(
    row: Mapping[str, Any], columns: Sequence[config.ColumnConfig]
) -> str:
  """Formats a single row mapping into a Spark SQL tuple expression."""
  escaped_values = ", ".join(
      _escape_value(row.get(col.name)) for col in columns
  )
  return f"({escaped_values})"


def _load_single_table_to_databricks(
    cursor: Any,
    table_config: config.TableConfig,
    dest: config.DatabricksDestination,
    output_dir: str | os.PathLike[str],
    *,
    databricks_tables: (
        Mapping[str, table_mappings.ResolvedDatabricksTable] | None
    ) = None,
) -> None:
  """Loads a single table to Databricks without replacing an existing schema.

  Args:
    cursor: Open database cursor.
    table_config: Configuration for the table.
    dest: DatabricksDestination settings.
    output_dir: Output directory containing parquet data.
    databricks_tables: Optional resolved per-table Databricks targets.
  """
  target_fqn = _databricks_table_fqn(
      dest,
      table_config.name,
      databricks_tables,
      source_name=table_config.source_name,
  )

  file_path = _table_file(output_dir, table_config.name)
  if not os.path.isfile(file_path):
    logger.warning(
        "No file found for table %s at %s",
        table_config.name,
        file_path,
    )
    return

  logger.info("Loading %s to %s...", file_path, target_fqn)

  # Read Parquet to get schema and data
  arrow_table = pq.read_table(file_path)
  rows = arrow_table.to_pylist()

  # Map types to Spark SQL for table creation when table does not exist yet
  col_defs = [
      f"{_quote_identifier(col.name)} {_spark_type_from_column(col)}"
      for col in table_config.columns
  ]
  col_str = ", ".join(col_defs)

  logger.info("Preparing table %s...", target_fqn)
  cursor.execute(f"CREATE TABLE IF NOT EXISTS {target_fqn} ({col_str})")
  cursor.execute(f"TRUNCATE TABLE {target_fqn}")

  if not rows:
    logger.warning("No data in %s", file_path)
    return

  # Chunked Insert with explicit column list to preserve existing column order
  col_list = ", ".join(
      _quote_identifier(col.name) for col in table_config.columns
  )
  for i in range(0, len(rows), _DATABRICKS_INSERT_CHUNK_SIZE):
    chunk = rows[i : i + _DATABRICKS_INSERT_CHUNK_SIZE]
    values_strs = [_format_sql_row(row, table_config.columns) for row in chunk]
    insert_stmt = (
        f"INSERT INTO {target_fqn} ({col_list}) VALUES {', '.join(values_strs)}"
    )
    cursor.execute(insert_stmt)

  logger.info("Loaded %s successfully.", table_config.name)


def _spark_type_from_column(col: config.ColumnConfig) -> str:
  """Maps a ColumnConfig definition to a Spark SQL type.

  Args:
    col: ColumnConfig to map.

  Returns:
    Spark SQL type string.

  Raises:
    ValueError: If column type is unsupported.
  """
  match str(col.type).strip().lower():
    case config.DataType.ARRAY:
      if not col.element_type:
        raise ValueError(f"Array column '{col.name}' missing 'element_type'")
      config.validate_not_nested_array(col.name, col.element_type)
      if col.element_type.strip().lower() == config.DataType.STRUCT:
        if not col.fields:
          raise ValueError(f"Struct array column '{col.name}' missing 'fields'")
        fields = ", ".join(
            f"{_quote_identifier(field.name)}: {_spark_type_from_column(field)}"
            for field in col.fields
        )
        return f"ARRAY<STRUCT<{fields}>>"
      elem_spark_type = _spark_type_from_logical_type(
          col.element_type, precision=col.precision, scale=col.scale
      )
      return f"ARRAY<{elem_spark_type}>"
    case config.DataType.STRUCT:
      if not col.fields:
        raise ValueError(f"Struct column '{col.name}' missing 'fields'")
      fields = ", ".join(
          f"{_quote_identifier(field.name)}: {_spark_type_from_column(field)}"
          for field in col.fields
      )
      return f"STRUCT<{fields}>"
    case _:
      try:
        return _spark_type_from_logical_type(
            str(col.type), precision=col.precision, scale=col.scale
        )
      except ValueError as e:
        raise ValueError(
            f"Unsupported Spark type mapping: {col.type} ({e})"
        ) from e


def _spark_type_from_logical_type(
    type_str: str,
    *,
    precision: int | None = None,
    scale: int | None = None,
) -> str:
  """Maps a simple or parameterized logical type string to a Spark SQL type.

  Args:
    type_str: Logical type string (e.g. `int`, `smallint`, `decimal(10, 2)`).
    precision: Optional explicit decimal precision.
    scale: Optional explicit decimal scale.

  Returns:
    Spark SQL type string.

  Raises:
    ValueError: If type is unsupported or decimal precision exceeds 38.
  """
  try:
    parsed = config.parse_column_type(
        type_str, precision=precision, scale=scale
    )
  except ValueError as e:
    raise ValueError(f"Unsupported simple Spark type: {type_str}") from e

  if parsed.is_decimal:
    precision, scale = parsed.decimal_params
    if precision > _MAX_SPARK_DECIMAL_PRECISION:
      raise ValueError(
          "Databricks/Spark SQL supports at most"
          f" DECIMAL({_MAX_SPARK_DECIMAL_PRECISION}, s), got"
          f" DECIMAL({precision}, {scale}) for {type_str!r}"
      )
    return f"DECIMAL({precision}, {scale})"

  spark_type = _SPARK_TYPE_BY_LOGICAL_TYPE.get(parsed.base_type)
  if spark_type is None:
    raise ValueError(f"Unsupported simple Spark type: {type_str}")
  return spark_type


def _escape_value(val: Any) -> str:
  """Escapes a single Python value for SQL insertion.

  Args:
    val: Python value to format.

  Returns:
    SQL-formatted string.
  """
  match val:
    case None:
      return "NULL"
    case bool():
      return "true" if val else "false"
    case decimal.Decimal():
      if not val.is_finite():
        return "NULL"
      return format(val, "f")
    case str():
      escaped = val.replace("\\", "\\\\").replace("'", "''")
      return f"'{escaped}'"
    case datetime.date() | datetime.datetime():
      escaped = str(val).replace("'", "''")
      return f"'{escaped}'"
    case list() | tuple():
      escaped_elems = [_escape_value(elem) for elem in val]
      return f"ARRAY({', '.join(escaped_elems)})"
    case Mapping():
      if not val:
        return "NULL"
      fields = ", ".join(
          f"{_escape_value(str(k))}, {_escape_value(v)}" for k, v in val.items()
      )
      return f"NAMED_STRUCT({fields})"
    case _:
      return str(val)
