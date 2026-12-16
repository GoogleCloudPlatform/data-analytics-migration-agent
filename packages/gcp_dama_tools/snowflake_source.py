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

"""Snowflake dumper metadata inspection, packaging, and collision checks."""

# Uses Python standard library modules for standalone portability.
import collections
from collections.abc import Iterable, Iterator
import contextlib
import csv
import io
import pathlib
import re
import shutil
import subprocess
import tempfile
import zipfile

import yaml

from . import environments_config
from . import resolver

SNOWFLAKE_FORMAT_MARKER = "snowflake.dump.zip"
STAGED_DUMP_ZIP_NAME = "snowflake.dump.zip"
_FORMAT_FILE_NAME = "compilerworks-format.txt"
_ARGS_FILE_NAME = "compilerworks-arguments.txt"
_TABLES_AU_CSV = "tables-au.csv"
_TABLES_IS_CSV = "tables.csv"
_FIXED_ZIP_DATE_TIME = (2020, 1, 1, 0, 0, 0)
_HOST_PATTERN = re.compile(r"(?:^|,\s*|\{)host=([^,\}\s]+)")
_CONNECTOR_PATTERN = re.compile(r"(?:^|,\s*|\{)connector=([^,\}\s]+)")


def download_gcs_zip(gcs_uri: str, dest_dir: pathlib.Path) -> pathlib.Path:
  """Downloads a gs:// zip URI into dest_dir and returns its local Path."""
  local_zip = dest_dir / STAGED_DUMP_ZIP_NAME
  result = subprocess.run(
      ["gcloud", "storage", "cp", gcs_uri, str(local_zip)],
      capture_output=True,
      text=True,
      check=False,
  )
  if result.returncode != 0:
    raise RuntimeError(
        f"Failed to download Snowflake dump from '{gcs_uri}': "
        f"{result.stderr.strip()}"
    )
  return local_zip


@contextlib.contextmanager
def local_dump_path(dump: str | pathlib.Path) -> Iterator[pathlib.Path]:
  """Yields a local Path for `dump`, downloading `gs://` URIs once."""
  dump_str = str(dump)
  if dump_str.startswith("gs://"):
    with tempfile.TemporaryDirectory() as tmp_dir:
      yield download_gcs_zip(dump_str, pathlib.Path(tmp_dir))
  else:
    yield pathlib.Path(dump)


def _read_entry_text(local_dump: pathlib.Path, entry_name: str) -> str | None:
  """Reads a top-level text file from a dump zip or extracted directory.

  Args:
    local_dump: Path to a local .zip archive or extracted dump directory.
    entry_name: File name to read (e.g. 'compilerworks-format.txt').

  Returns:
    The UTF-8 text content of the entry, or None if the entry does not exist.
  """
  if local_dump.is_dir():
    candidate = local_dump / entry_name
    if not candidate.is_file():
      return None
    return candidate.read_text(encoding="utf-8")
  if zipfile.is_zipfile(local_dump):
    with zipfile.ZipFile(local_dump, "r") as archive:
      if entry_name not in archive.namelist():
        return None
      return archive.read(entry_name).decode("utf-8")
  raise ValueError(
      f"Snowflake dump '{local_dump}' is neither a directory nor a valid zip"
      " archive."
  )


def _validate_dump_format(local_dump: pathlib.Path) -> str:
  """Verifies compilerworks-format.txt and returns compilerworks-arguments.txt."""
  fmt_text = _read_entry_text(local_dump, _FORMAT_FILE_NAME)
  if fmt_text is None:
    raise ValueError(
        f"Snowflake dump '{local_dump}' is missing '{_FORMAT_FILE_NAME}'."
    )
  if fmt_text.strip() != SNOWFLAKE_FORMAT_MARKER:
    raise ValueError(
        f"Expected '{_FORMAT_FILE_NAME}' in '{local_dump}' to be"
        f" '{SNOWFLAKE_FORMAT_MARKER}', got '{fmt_text.strip()}'."
    )
  args_text = _read_entry_text(local_dump, _ARGS_FILE_NAME)
  if args_text is None:
    raise ValueError(
        f"Snowflake dump '{local_dump}' is missing '{_ARGS_FILE_NAME}'."
    )
  connector_match = _CONNECTOR_PATTERN.search(args_text)
  if connector_match is not None:
    connector_name = connector_match.group(1).strip().lower()
    if not connector_name.startswith("snowflake"):
      raise ValueError(
          f"Expected a Snowflake connector in '{_ARGS_FILE_NAME}', got"
          f" '{connector_name}'."
      )
  return args_text


def normalize_snowflake_host(raw_host: str) -> str:
  """Normalizes a Snowflake host or account ID into the mappings namespace.

  Accepts a dumper `host=` value (`<org>-<account>.snowflakecomputing.com`),
  an `accountId` from `source/environments.yaml` (`MYORG-MYACCT`,
  `xy12345.us-east-1.aws`), or a `--namespace` value, and returns the
  lowercase first host label with `_` replaced by `-` (e.g. `myorg-myacct`).

  Args:
    raw_host: Host, URL, account locator or `<org>-<account>` identifier.

  Returns:
    The normalized account identifier, validated as a namespace.

  Raises:
    ValueError: If no account identifier can be derived from `raw_host`.
  """
  cleaned = raw_host.strip()
  if "://" in cleaned:
    cleaned = cleaned.split("://", 1)[1]
  cleaned = cleaned.split("/", 1)[0].split(":", 1)[0].strip().lower()
  cleaned = cleaned.removesuffix(".snowflakecomputing.com").removesuffix(
      ".privatelink"
  )
  first_label = cleaned.split(".", 1)[0].replace("_", "-")
  if not first_label:
    raise ValueError(
        f"Cannot derive Snowflake account identifier from host '{raw_host}'."
    )
  return resolver.validate_namespace(first_label)


def account_identifier(dump: str | pathlib.Path) -> str:
  """Derives the lowercase `<org>-<account>` identifier from a Snowflake dump.

  Args:
    dump: Path to a local zip, an extracted dump directory, or a `gs://` zip.

  Returns:
    Normalized lowercase account identifier validated as a namespace.

  Raises:
    FileNotFoundError: If the local dump path does not exist.
    ValueError: If the dump format or host argument is missing or invalid.
  """
  with local_dump_path(dump) as local_dump:
    if not local_dump.exists():
      raise FileNotFoundError(f"Snowflake dump '{local_dump}' does not exist.")
    args_text = _validate_dump_format(local_dump)
    host_match = _HOST_PATTERN.search(args_text)
    if host_match is None:
      raise ValueError(
          f"Could not find 'host=...' in '{_ARGS_FILE_NAME}' of '{local_dump}'."
      )
    return normalize_snowflake_host(host_match.group(1))


def deterministic_zip(
    metadata_dir: pathlib.Path, out_zip: pathlib.Path
) -> pathlib.Path:
  """Packages an extracted Snowflake metadata directory into a deterministic zip.

  Args:
    metadata_dir: Directory containing `compilerworks-format.txt` and CSVs.
    out_zip: Destination path for the `.zip` archive.

  Returns:
    `out_zip` after writing all entries in sorted order with fixed mtimes.

  Raises:
    ValueError: If `metadata_dir` is not a valid Snowflake metadata directory.
  """
  if not metadata_dir.is_dir():
    raise ValueError(
        f"Snowflake metadata path '{metadata_dir}' is not a directory."
    )
  _validate_dump_format(metadata_dir)
  out_zip.parent.mkdir(parents=True, exist_ok=True)
  rel_files = sorted(
      file_path.relative_to(metadata_dir)
      for file_path in metadata_dir.rglob("*")
      if file_path.is_file()
  )
  with zipfile.ZipFile(
      out_zip, mode="w", compression=zipfile.ZIP_DEFLATED
  ) as archive:
    for rel_path in rel_files:
      zip_info = zipfile.ZipInfo(
          filename=rel_path.as_posix(),
          date_time=_FIXED_ZIP_DATE_TIME,
      )
      zip_info.compress_type = zipfile.ZIP_DEFLATED
      zip_info.external_attr = 0o644 << 16
      archive.writestr(zip_info, (metadata_dir / rel_path).read_bytes())
  return out_zip


def _parse_tables_csv(csv_text: str | None) -> list[tuple[str, str, str]]:
  """Returns the active user tables of a dumper tables CSV, in file order.

  Skips rows in `INFORMATION_SCHEMA`, rows with a non-empty `Deleted`
  timestamp, and rows without a database, schema or table name. Duplicate rows
  are dropped by exact name: Snowflake identifiers are case-sensitive when
  quoted, so `"Orders"` and `"orders"` are two different tables.

  Args:
    csv_text: Content of `tables-au.csv` or `tables.csv`, or None.

  Returns:
    Deduplicated `(database, schema, table)` tuples.
  """
  if not csv_text:
    return []
  seen: set[tuple[str, str, str]] = set()
  tables: list[tuple[str, str, str]] = []
  for row in csv.DictReader(io.StringIO(csv_text)):
    if (row.get("Deleted") or "").strip():
      continue
    catalog = (row.get("TableCatalog") or "").strip()
    schema = (row.get("TableSchema") or "").strip()
    name = (row.get("TableName") or "").strip()
    if not catalog or not schema or not name:
      continue
    if schema.upper() == "INFORMATION_SCHEMA":
      continue
    key = (catalog, schema, name)
    if key not in seen:
      seen.add(key)
      tables.append(key)
  return tables


def list_source_tables(dump: str | pathlib.Path) -> list[tuple[str, str, str]]:
  """Lists `(database, schema, table)` tuples from a Snowflake metadata dump.

  Reads the active user tables of `tables-au.csv` (ACCOUNT_USAGE connector),
  falling back to `tables.csv` (INFORMATION_SCHEMA connector) when
  `tables-au.csv` is missing or has no active user tables (for example only
  dropped or `INFORMATION_SCHEMA` rows).

  Args:
    dump: Path to a local zip, an extracted dump directory, or a `gs://` zip.

  Returns:
    List of `(database, schema, table)` tuples in dump order, deduplicated by
    exact (case-sensitive) name.
  """
  with local_dump_path(dump) as local_dump:
    _validate_dump_format(local_dump)
    tables = _parse_tables_csv(_read_entry_text(local_dump, _TABLES_AU_CSV))
    if not tables:
      tables = _parse_tables_csv(_read_entry_text(local_dump, _TABLES_IS_CSV))
  return tables


def find_path_collisions(
    tables: Iterable[tuple[str, str, str]],
) -> dict[str, list[str]]:
  """Groups tables that BQMS writes to the same mapping file.

  BQMS metadata translation writes the mapping of each table to
  `<db>/<schema>/<table>.yaml` with every name cleaned by its file name cleaner
  (lowercased, unsupported characters replaced by `_`; see
  `filename_cleaner`), so tables such as `"Orders"` and `"orders"` overwrite
  each other's mapping file.

  Args:
    tables: `(database, schema, table)` tuples, e.g. from `list_source_tables`.

  Returns:
    Mapping of each colliding relative path to the `"database.schema.table"`
    names that clean to it (only paths shared by two or more tables).
  """
  by_path: dict[str, list[str]] = collections.defaultdict(list)
  for catalog, schema, name in tables:
    rel_path = resolver.mapping_relpath(catalog, schema, name).as_posix()
    by_path[rel_path].append(f"{catalog}.{schema}.{name}")
  return {path: fqns for path, fqns in by_path.items() if len(fqns) > 1}


def _mapped_source_names(ns_dir: pathlib.Path) -> set[str]:
  """Returns the stripped `sourceName` of every mapping YAML under `ns_dir`."""
  mapped_sources: set[str] = set()
  if not ns_dir.is_dir():
    return mapped_sources
  for yaml_path in sorted(ns_dir.rglob("*.yaml")):
    if not yaml_path.is_file() or resolver.is_combined_tables_yaml(
        ns_dir, yaml_path
    ):
      continue
    try:
      payload = yaml.safe_load(yaml_path.read_text(encoding="utf-8"))
    except (yaml.YAMLError, OSError):
      continue
    if isinstance(payload, dict) and payload.get("sourceName"):
      mapped_sources.add(str(payload["sourceName"]).strip())
  return mapped_sources


def find_missing_tables(
    dump: str | pathlib.Path, ns_dir: pathlib.Path
) -> list[str]:
  """Compares source tables in `dump` against `sourceName`s under `ns_dir`.

  If two tables in the dump clean to the same output file path or if BQMS
  skipped/overwrote a table, its `sourceName` will be missing from `ns_dir`.
  BQMS writes `sourceName` with the dump's identifier case, but a table is
  matched case-insensitively unless another dump table has the same
  case-folded name (for example `"Orders"` and `"orders"`); such tables need an
  exact `sourceName` match, so an overwritten one is reported as missing.

  Args:
    dump: Path to a local zip, an extracted dump directory, or a `gs://` zip.
    ns_dir: Target namespace mappings directory (`mappings/snowflake/<ns>`).

  Returns:
    List of `"database.schema.table"` source names present in `dump` but
    missing from the YAML files under `ns_dir`.
  """
  expected = [
      f"{catalog}.{schema}.{name}"
      for catalog, schema, name in list_source_tables(dump)
  ]
  if not expected:
    return []

  exact_mapped = _mapped_source_names(ns_dir)
  folded_mapped = {source.casefold() for source in exact_mapped}
  folded_counts = collections.Counter(fqn.casefold() for fqn in expected)
  missing: list[str] = []
  for fqn in expected:
    if folded_counts[fqn.casefold()] > 1:
      is_mapped = fqn in exact_mapped
    else:
      is_mapped = fqn.casefold() in folded_mapped
    if not is_mapped:
      missing.append(fqn)
  return missing


def discover_dump(system_root: pathlib.Path) -> pathlib.Path | None:
  """Finds a Snowflake dump under `system_root` (`source/<env>/snowflake/<id>`).

  Args:
    system_root: System root directory from `environments.yaml`.

  Returns:
    Path to the extracted `metadata/` directory or `.zip` file, or None if no
    dump is present under `system_root`.

  Raises:
    ValueError: If multiple `.zip` archives exist under `metadata/`.
  """
  metadata_dir = system_root / "metadata"
  if (metadata_dir / _FORMAT_FILE_NAME).is_file():
    return metadata_dir
  if metadata_dir.is_dir():
    zips = sorted(
        candidate
        for candidate in metadata_dir.glob("*.zip")
        if candidate.is_file()
    )
    if len(zips) > 1:
      raise ValueError(
          f"Multiple .zip files found in '{metadata_dir}'; keep only one or"
          " pass --dump explicitly."
      )
    if len(zips) == 1:
      return zips[0]
  if (system_root / _FORMAT_FILE_NAME).is_file():
    return system_root
  return None


def _extract_zip_safely(
    zip_path: pathlib.Path, staging_dir: pathlib.Path
) -> None:
  """Extracts `zip_path` into `staging_dir`, rejecting path traversal."""
  with zipfile.ZipFile(zip_path, "r") as archive:
    for member in archive.infolist():
      member_path = pathlib.PurePosixPath(member.filename)
      if member_path.is_absolute() or ".." in member_path.parts:
        raise ValueError(
            f"Unsafe zip entry '{member.filename}' in '{zip_path}'."
        )
      dest_path = staging_dir.joinpath(*member_path.parts)
      if member.is_dir():
        dest_path.mkdir(parents=True, exist_ok=True)
      else:
        dest_path.parent.mkdir(parents=True, exist_ok=True)
        dest_path.write_bytes(archive.read(member.filename))


def swap_directory(staging_dir: pathlib.Path, target_dir: pathlib.Path) -> None:
  """Atomically replaces `target_dir` with `staging_dir` via a backup swap.

  `staging_dir` must be on the same filesystem as `target_dir` (for example a
  hidden sibling created with `tempfile.mkdtemp(dir=target_dir.parent)`). On
  failure the previous `target_dir` is restored and `staging_dir` is removed.

  Args:
    staging_dir: Fully populated directory that becomes `target_dir`.
    target_dir: Directory to replace; it does not need to exist.
  """
  backup: pathlib.Path | None = None
  try:
    if target_dir.exists():
      backup_dir = pathlib.Path(
          tempfile.mkdtemp(
              prefix=f".{target_dir.name}.old-", dir=target_dir.parent
          )
      )
      try:
        backup_dir.rmdir()
        target_dir.rename(backup_dir)
      except BaseException:
        shutil.rmtree(backup_dir, ignore_errors=True)
        raise
      backup = backup_dir
    staging_dir.rename(target_dir)
  except BaseException:
    if backup is not None and backup.exists() and not target_dir.exists():
      backup.rename(target_dir)
    shutil.rmtree(staging_dir, ignore_errors=True)
    raise
  if backup is not None:
    # The new directory is live; a leftover hidden backup is harmless.
    shutil.rmtree(backup, ignore_errors=True)


def _configured_system_root(
    project_root: pathlib.Path, env: str | None, acct: str
) -> pathlib.Path:
  """Returns the system root of the configured Snowflake account `acct`.

  Args:
    project_root: Root directory of the migration project.
    env: Environment name (defaults to the reference environment).
    acct: Normalized account identifier derived from the dump.

  Returns:
    `source/<env>/snowflake/<accountId>` using the `accountId` spelling of
    `source/environments.yaml`, so `build --technology snowflake` resolves the
    same directory.

  Raises:
    environments_config.ConfigError: If `env` is not configured in
      `source/environments.yaml`.
    ValueError: If no Snowflake system of `env` normalizes to `acct`.
  """
  systems = environments_config.list_systems(
      project_root, env, technology="snowflake"
  )
  matching = [
      s for s in systems if normalize_snowflake_host(s.account_id) == acct
  ]
  if not matching:
    configured = ", ".join(s.account_id for s in systems) or "<none>"
    raise ValueError(
        f"Snowflake dump account '{acct}' is not configured in"
        " source/environments.yaml (configured Snowflake accounts:"
        f" {configured}); add it to the environment's systems or pass --env."
    )
  return environments_config.resolve_system_root(
      project_root,
      env,
      technology="snowflake",
      account_id=matching[0].account_id,
  )


def import_dump_zip(
    dump_zip: str | pathlib.Path,
    *,
    project_root: pathlib.Path,
    env: str | None = None,
) -> tuple[str, pathlib.Path]:
  """Extracts a Snowflake dumper zip into `source/<env>/snowflake/<acct>/metadata/`.

  The dump's account (from `compilerworks-arguments.txt`) must match a
  Snowflake system of `env` in `source/environments.yaml` after normalization
  (lowercase, `_` as `-`, first host label), and the dump is extracted under
  that system's configured `accountId` directory.

  Args:
    dump_zip: Path or `gs://` URI of a Snowflake dumper `.zip` archive.
    project_root: Root directory of the migration project.
    env: Optional environment name (defaults to the reference environment).

  Returns:
    A tuple of `(account_id, metadata_dir)`, where `account_id` is the
    normalized account identifier (the mappings namespace).

  Raises:
    environments_config.ConfigError: If `env` is not configured in
      `source/environments.yaml`.
    ValueError: If `dump_zip` is not a valid `.zip`, contains unsafe paths, or
      its account is not configured for `env`.
  """
  with local_dump_path(dump_zip) as zip_path:
    if not zip_path.is_file() or not zipfile.is_zipfile(zip_path):
      raise ValueError(
          f"Snowflake dump '{zip_path}' is not a valid .zip archive."
      )
    acct = account_identifier(zip_path)
    system_dir = _configured_system_root(project_root, env, acct)
    system_dir.mkdir(parents=True, exist_ok=True)
    target_metadata_dir = system_dir / "metadata"
    staging_dir = pathlib.Path(
        tempfile.mkdtemp(prefix=".metadata.new-", dir=system_dir)
    )
    try:
      _extract_zip_safely(zip_path, staging_dir)
    except BaseException:
      shutil.rmtree(staging_dir, ignore_errors=True)
      raise
    swap_directory(staging_dir, target_metadata_dir)
    return acct, target_metadata_dir
