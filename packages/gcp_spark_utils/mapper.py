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

"""Module for mapping Databricks-side filesystem paths to GCP-side paths.

This module provides the `GcpUtilsMapper` class, which holds filesystem
mappings and provides path translation capabilities from Databricks
mount points and URIs to GCP URIs.
"""

from collections.abc import Callable, Mapping, Sequence
import json
import logging
import os
import pathlib
import posixpath
import re
import sys
import threading
from typing import Any, TypeVar

import fsspec
import pydantic.v1 as pydantic

from . import notebook as gcp_notebook

_logger = logging.getLogger(__name__)

ENV_FS_MAPPINGS_URI = 'GCP_SPARK_UTILS_FS_MAPPINGS_URI'
SPARK_CONF_FS_MAPPINGS_URI = 'spark.gcp_spark_utils.fs_mappings_uri'
ENV_REGION = 'GCP_SPARK_UTILS_REGION'
SPARK_CONF_REGION = 'spark.gcp_spark_utils.region'
ENV_WORKSPACE = 'GCP_SPARK_UTILS_WORKSPACE'
SPARK_CONF_WORKSPACE = 'spark.gcp_spark_utils.workspace'
DEFAULT_FS_MAPPINGS_FILE = 'fs-mappings.json'
_ALLOWED_URI_SCHEMES = frozenset(
    {'gs', 'gcs', 'file', 'local', 'gfile', 'memory'}
)
# Source URI schemes that both `FilesystemMapping` and Spark's RouterFS accept.
# `file` is excluded: routing it would replace Hadoop's local filesystem.
ROUTERFS_SOURCE_URI_SCHEMES = frozenset(
    {'abfs', 'abfss', 'adl', 'dbfs', 's3', 'wasb', 'wasbs'}
)
_SOURCE_URI_PREFIXES = (
    *(
        f'{scheme}:/' if scheme == 'dbfs' else f'{scheme}://'
        for scheme in sorted(ROUTERFS_SOURCE_URI_SCHEMES)
    ),
    'file:/',
    '/Volumes/',
    '/Workspace/',
)
_SOURCE_URI_PREFIX_PATTERN = '|'.join(
    re.escape(prefix) for prefix in _SOURCE_URI_PREFIXES
)
_SOURCE_URI_RE = re.compile(f'(?:{_SOURCE_URI_PREFIX_PATTERN}).+')
_CONTROL_CHARS_RE = re.compile(r'[\x00-\x1f\x7f]')

_ModelT = TypeVar('_ModelT', bound=pydantic.BaseModel)


def _spark_conf_keys(spark_key: str, env_key: str) -> tuple[str, ...]:
  """Returns Spark configuration keys to check for a setting."""
  return (
      spark_key,
      f'spark.dataproc.driverEnv.{env_key}',
      f'spark.kubernetes.driverEnv.{env_key}',
      f'spark.executorEnv.{env_key}',
      f'spark.yarn.appMasterEnv.{env_key}',
  )


def _validate_mapping_uri(uri: str) -> None:
  """Validates that `uri` uses an allowed filesystem scheme."""
  if '::' in uri:
    raise ValueError(
        f'Compound fsspec URI chaining is not allowed for mappings: {uri}'
    )
  if '://' in uri:
    scheme = uri.split('://', 1)[0].lower()
    if scheme not in _ALLOWED_URI_SCHEMES:
      raise ValueError(
          f'Unsupported URI scheme for filesystem mappings: {scheme!r}'
      )


def _validate_dbx_path(path: str) -> None:
  """Rejects a path to map that has a `..` segment or `::` chaining.

  Args:
    path: The Databricks path or `gs://` URI to check.

  Raises:
    ValueError: If a segment of `path` is `..`, with both '/' and backslashes
      separating segments, or if `path` contains `::` (compound fsspec URI
      chaining).
  """
  if '::' in path:
    raise ValueError(
        f'Compound fsspec URI chaining (::) is not allowed in paths: {path}'
    )
  # Like `_resolve_local_or_spark_files`, treat backslashes as separators too.
  if '..' in path.replace('\\', '/').split('/'):
    raise ValueError(f"Path segment '..' is not allowed in paths: {path}")


def _get_spark_conf_value(
    spark: Any, spark_key: str, env_key: str
) -> str | None:
  """Reads a setting from the Spark configuration.

  Args:
    spark: The SparkSession to read, or None to read the active one.
    spark_key: The `spark.gcp_spark_utils.*` property name.
    env_key: The environment variable name, also checked as Spark driverEnv.

  Returns:
    The stripped value, or None if the session doesn't set it.
  """
  if spark is None:
    spark = gcp_notebook.get_active_spark()
    if spark is None:
      return None
  try:
    conf = spark.conf
  except Exception:  # pylint: disable=broad-exception-caught
    # Py4J and Spark Connect errors share no base class narrower than this.
    _logger.debug('Failed to access SparkSession.conf', exc_info=True)
    return None
  for key in _spark_conf_keys(spark_key, env_key):
    val: object = None
    try:
      try:
        val = conf.get(key, None)
      except TypeError:
        val = conf.get(key)
    except Exception:  # pylint: disable=broad-exception-caught
      # Missing keys raise Py4J or Spark Connect errors, which share no
      # narrower base class.
      _logger.debug('Failed to read Spark conf key %s', key, exc_info=True)
    if isinstance(val, str) and val.strip():
      return val.strip()
  return None


def _get_setting(env_key: str, spark_key: str, spark: Any) -> str | None:
  """Reads a setting from the environment, else from Spark configuration."""
  return os.environ.get(env_key, '').strip() or _get_spark_conf_value(
      spark, spark_key, env_key
  )


def _resolve_local_or_spark_files(filename: str) -> str | None:
  """Resolves a relative filename against cwd and PySpark SparkFiles."""
  if '://' in filename or os.path.isabs(filename):
    return None
  normalized = filename.replace('\\', '/')
  if '..' in pathlib.PurePosixPath(normalized).parts:
    return None
  if os.path.isfile(filename):
    return filename
  if filename == DEFAULT_FS_MAPPINGS_FILE:
    config_candidate = os.path.join('config', DEFAULT_FS_MAPPINGS_FILE)
    if os.path.isfile(config_candidate):
      return config_candidate
  pyspark_mod = sys.modules.get('pyspark')
  if pyspark_mod is not None:
    for name in dict.fromkeys((filename, os.path.basename(normalized))):
      if not name:
        continue
      try:
        candidate = pyspark_mod.SparkFiles.get(name)
        if isinstance(candidate, str) and os.path.isfile(candidate):
          return candidate
      except Exception:  # pylint: disable=broad-exception-caught
        # SparkFiles raises AttributeError without a SparkContext, and Py4J
        # errors when the JVM call fails.
        _logger.debug(
            'Failed to resolve %s via SparkFiles', name, exc_info=True
        )
  return None


def resolve_mappings_source(
    file_path: str | os.PathLike[str] | None = None,
    *,
    spark: Any = None,
) -> str | None:
  """Resolves the mappings JSON source path or URI, or None if unconfigured.

  Resolution order:
  1. `GCP_SPARK_UTILS_FS_MAPPINGS_URI` environment variable.
  2. Spark configuration (`spark.gcp_spark_utils.fs_mappings_uri` or driverEnv).
  3. Explicit `file_path` argument, if provided.
  4. Staged default `fs-mappings.json` in `cwd`, `config/`, or `SparkFiles`.

  Args:
    file_path: Optional explicit path or URI to the JSON mapping file.
    spark: Optional SparkSession instance used to inspect Spark properties.

  Returns:
    The resolved path or URI string, or None if no source is configured.

  Raises:
    ValueError: If the resolved URI uses an unsupported scheme.
  """
  candidate = _get_setting(
      ENV_FS_MAPPINGS_URI, SPARK_CONF_FS_MAPPINGS_URI, spark
  )
  if not candidate and file_path is not None:
    candidate = os.fspath(file_path).strip()
  if candidate:
    resolved = _resolve_local_or_spark_files(candidate) or candidate
  else:
    resolved = _resolve_local_or_spark_files(DEFAULT_FS_MAPPINGS_FILE)
    if resolved is None:
      return None
  _validate_mapping_uri(resolved)
  return resolved


def _parse_mapping_section(
    path_str: str,
    section: str,
    model: type[_ModelT],
    region: str | None = None,
    workspace: str | None = None,
) -> list[_ModelT]:
  """Reads and validates the `section` entries of a mapping file."""
  try:
    with fsspec.open(path_str, 'r', encoding='utf-8') as f:
      data = json.load(f)
  except OSError as exc:
    raise FileNotFoundError(f'Mapping file not found: {path_str}') from exc

  if not isinstance(data, Mapping):
    raise ValueError('Invalid mapping configuration: root must be a JSON map')

  entries: list[_ModelT] = []
  for r_name, workspaces in data.items():
    if (region and r_name != region) or not isinstance(workspaces, Mapping):
      continue
    for w_name, mapping_config in workspaces.items():
      if (workspace and w_name != workspace) or not isinstance(
          mapping_config, Mapping
      ):
        continue
      raw_entries = mapping_config.get(section, [])
      if not isinstance(raw_entries, list):
        raise ValueError(
            f'Invalid mapping configuration: {section} must be a list'
        )
      for raw_entry in raw_entries:
        if not isinstance(raw_entry, Mapping):
          raise ValueError(
              'Invalid mapping configuration: mapping entry must be a dict'
          )
        try:
          entries.append(model(**raw_entry))
        except (TypeError, ValueError) as e:
          raise ValueError(f'Invalid mapping configuration: {e}') from e
  return entries


def _load_configured_section(
    section: str, model: type[_ModelT], spark: Any
) -> list[_ModelT]:
  """Loads the `section` entries that the runtime configuration points to."""
  if spark is None:
    spark = gcp_notebook.get_active_spark()
  source = resolve_mappings_source(spark=spark)
  if source is None:
    return []
  return _parse_mapping_section(
      source,
      section,
      model,
      _get_setting(ENV_REGION, SPARK_CONF_REGION, spark),
      _get_setting(ENV_WORKSPACE, SPARK_CONF_WORKSPACE, spark),
  )


def _list_mapping_files_in_directory(dir_str: str) -> tuple[str, ...]:
  """Lists sorted, validated mapping JSON file URIs inside `dir_str`."""
  fs: fsspec.AbstractFileSystem
  path: str
  fs, path = fsspec.core.url_to_fs(dir_str)
  if not fs.isdir(path):
    raise NotADirectoryError(f'Directory not found: {dir_str}')

  matched: set[str] = set()
  for suffix in ('*mapping.json', '*mappings.json'):
    pattern = posixpath.join(path, suffix)
    for file_path in fs.glob(pattern):
      if fs.isfile(file_path):
        full_url = fs.unstrip_protocol(file_path)
        _validate_mapping_uri(full_url)
        matched.add(full_url)
  return tuple(sorted(matched))


class FilesystemMapping(pydantic.BaseModel):
  """Represents a single filesystem mapping from Databricks to GCP."""

  source_uri: str
  gcp_uri: str
  source_mount: str = pydantic.Field(default='')
  description: str = pydantic.Field(default='')

  @pydantic.validator('source_mount', 'source_uri', 'gcp_uri')
  @classmethod
  def validate_no_control_characters(cls, v: str) -> str:
    """Rejects path fields that contain control characters."""
    if _CONTROL_CHARS_RE.search(v):
      raise ValueError(f'Path contains a control character: {v!r}')
    return v

  @pydantic.validator('source_mount')
  @classmethod
  def validate_source_mount(cls, v: str) -> str:
    """Validates the source_mount against the allowed regex pattern."""
    if v and not re.fullmatch(r'(/mnt/.*|)', v):
      raise ValueError(f'Invalid source_mount format: {v}')
    return v

  @pydantic.validator('source_uri')
  @classmethod
  def validate_source_uri(cls, v: str) -> str:
    """Validates the source_uri against the allowed regex pattern."""
    if not _SOURCE_URI_RE.fullmatch(v):
      raise ValueError(f'Invalid source_uri format: {v}')
    return v

  @pydantic.validator('gcp_uri')
  @classmethod
  def validate_gcp_uri(cls, v: str) -> str:
    """Validates the gcp_uri against the allowed regex pattern."""
    if not re.fullmatch(r'gs://.+', v):
      raise ValueError(f'Invalid gcp_uri format: {v}')
    _validate_dbx_path(v)
    return v


def _prefix_match_len(path: str, prefix: str) -> int | None:
  """Returns the matched prefix length if `path` is under `prefix` at a '/'."""
  clean = prefix.rstrip('/')
  if not clean or clean.endswith(':'):
    # Roots such as '/' or 'file://' must end in '/'; 'dbfs:' never matches.
    if prefix.endswith('/') and path.startswith(prefix):
      return len(prefix)
    return None
  if path == clean or path.startswith(clean + '/'):
    return len(clean)
  return None


class GcpUtilsMapper:
  """Mapper class for resolving Databricks filesystem paths to GCP URIs."""

  _mappings: list[FilesystemMapping]

  def __init__(self) -> None:
    """Initializes the GcpUtilsMapper with an empty list of mappings."""
    self._lock = threading.Lock()
    self._mappings: list[FilesystemMapping] = []
    self._auto_load: Callable[[], list[FilesystemMapping]] | None = None

  def __getstate__(self) -> dict[str, Any]:
    """Returns a picklable snapshot, loading pending mappings first."""
    self.ensure_auto_loaded()
    return {'_mappings': list(self._mappings)}

  def __setstate__(self, state: dict[str, Any]) -> None:
    """Restores a snapshot that doesn't load mappings automatically."""
    self._lock = threading.Lock()
    self._mappings = state['_mappings']
    self._auto_load = None

  def _enable_auto_load(self, spark: Any) -> None:
    """Makes the first lookup load the mappings that the runtime configures."""
    self._auto_load = lambda: _load_configured_section(
        'filesystem_mappings', FilesystemMapping, spark
    )

  def ensure_auto_loaded(self) -> None:
    """Loads the automatically configured mappings if they are still pending."""
    if self._auto_load is None:
      return
    with self._lock:
      if self._auto_load is not None:
        loaded = self._auto_load()
        # Mappings added before the load keep precedence over loaded ones.
        self._mappings = [*loaded, *self._mappings]
        self._auto_load = None

  def _add_loaded(self, mappings: Sequence[FilesystemMapping]) -> None:
    """Adds explicitly loaded mappings and turns off automatic loading."""
    with self._lock:
      self._auto_load = None
      self._mappings = [*self._mappings, *mappings]

  def add_mapping(self, mapping: FilesystemMapping) -> None:
    """Adds a new filesystem mapping.

    Args:
        mapping: A populated FilesystemMapping object.
    """
    with self._lock:
      self._mappings = [*self._mappings, mapping]

  def remove_mapping(self, source_uri: str, source_mount: str = '') -> None:
    """Removes a filesystem mapping matching source_uri and source_mount.

    Pending automatically configured mappings are loaded first, so they can be
    removed too.

    Args:
        source_uri: The source_uri of the mapping to remove.
        source_mount: The source_mount of the mapping to remove.
    """
    self.ensure_auto_loaded()
    with self._lock:
      self._mappings = [
          m
          for m in self._mappings
          if not (m.source_uri == source_uri and m.source_mount == source_mount)
      ]

  def gcp_from_dbx_path(self, path: str) -> str:
    """Converts a Databricks path to a GCP URI.

    Resolves against source_mounts and source_uris across all mappings.
    A prefix matches only the exact path or at a '/' boundary, so `/mnt/raw`
    does not match `/mnt/raw_sensitive/...`. A path with a `..` segment or
    `::` chaining is rejected, also when it starts with `gs://`.
    If multiple mappings match, selects the one with the longest match (with
    later mappings overriding earlier equal-length entries).

    Args:
        path: The Databricks path to convert.

    Returns:
        The mapped GCP URI.

    Raises:
        ValueError: If `path` has a `..` segment or `::` chaining, or if no
          mapping is found for it.
    """
    # Checked first, so a `gs://` passthrough and the loaded mappings can't
    # skip it.
    _validate_dbx_path(path)
    if path.startswith('gs://'):
      return path

    self.ensure_auto_loaded()
    best_match_len = -1
    best_gcp_path: str | None = None

    m: FilesystemMapping
    for m in self._mappings:
      for prefix in (m.source_mount, m.source_uri):
        match_len = _prefix_match_len(path, prefix)
        if match_len is not None and match_len >= best_match_len:
          best_match_len = match_len
          best_gcp_path = posixpath.join(
              m.gcp_uri, path[match_len:].lstrip('/')
          )

    if best_gcp_path is None:
      raise ValueError(f'No mapping found for path: {path}')

    return best_gcp_path


def load_mappings_from_file(
    mapper: GcpUtilsMapper,
    file_path: str | os.PathLike[str] | None = None,
    region: str | None = None,
    workspace: str | None = None,
    *,
    spark: Any = None,
) -> None:
  """Loads filesystem mappings from a JSON file into the mapper.

  Resolves the mapping file path in priority order from
  `GCP_SPARK_UTILS_FS_MAPPINGS_URI`, Spark configuration
  (`spark.gcp_spark_utils.fs_mappings_uri` or driverEnv), explicit `file_path`,
  or a
  staged `fs-mappings.json`. When `file_path` is omitted and no source is
  configured, this function is a no-op.

  The loaded mappings follow the ones already in `mapper`, so they win ties. A
  load also turns off automatic loading that hasn't happened yet.

  Args:
      mapper: The GcpUtilsMapper instance to populate.
      file_path: Optional path or URI to the JSON mapping file.
      region: If provided, filters mappings to this specific region.
      workspace: If provided, filters mappings to this specific workspace.
      spark: Optional SparkSession instance used to inspect Spark properties.

  Raises:
      FileNotFoundError: If a configured mapping file cannot be resolved or
        read.
      json.JSONDecodeError: If the file is not valid JSON.
      ValueError: If a mapping or URI scheme is invalid.
  """
  resolved = resolve_mappings_source(file_path, spark=spark)
  if resolved is None:
    return
  mapper._add_loaded(  # pylint: disable=protected-access
      _parse_mapping_section(
          resolved, 'filesystem_mappings', FilesystemMapping, region, workspace
      )
  )


def load_mappings_from_directory(
    mapper: GcpUtilsMapper,
    directory_path: str | os.PathLike[str],
    region: str | None = None,
    workspace: str | None = None,
) -> None:
  """Loads all mapping JSON files from the given directory.

  Files must end with 'mapping.json' or 'mappings.json'. The mappings are added
  only if every file is valid, and they follow the ones already in `mapper`. A
  load also turns off automatic loading that hasn't happened yet.

  Args:
      mapper: The GcpUtilsMapper instance to populate.
      directory_path: The directory containing the JSON mapping files.
      region: If provided, filters mappings to this specific region.
      workspace: If provided, filters mappings to this specific workspace.

  Raises:
      NotADirectoryError: If the directory_path is invalid.
      ValueError: If the directory URI scheme is invalid.
  """
  dir_str = os.fspath(directory_path)
  _validate_mapping_uri(dir_str)
  mappings: list[FilesystemMapping] = []
  for file_path in _list_mapping_files_in_directory(dir_str):
    mappings.extend(
        _parse_mapping_section(
            file_path,
            'filesystem_mappings',
            FilesystemMapping,
            region,
            workspace,
        )
    )
  mapper._add_loaded(mappings)  # pylint: disable=protected-access
