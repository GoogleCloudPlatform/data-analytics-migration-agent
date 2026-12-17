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

"""Jobs utility for GCP matching Databricks dbutils.jobs."""

import dataclasses
import json
import os
import pathlib
import posixpath
from typing import Any

import fsspec

_MAX_TASK_VALUE_BYTES: int = 48 * 1024  # 48 KiB limit per Databricks spec
# `memory://` stays inside the process; it serves tests and local runs.
_SUPPORTED_URI_SCHEMES: frozenset[str] = frozenset({"gs", "memory"})
_ENV_TASK_VALUES_BUCKET: str = "TASK_VALUES_BUCKET"
_ENV_MIGRATION_STATE_BUCKET: str = "MIGRATION_STATE_BUCKET"
_ENV_DAG_ID: str = "AIRFLOW_CTX_DAG_ID"
_ENV_RUN_ID: str = "AIRFLOW_CTX_RUN_ID"
_ENV_TASK_ID: str = "AIRFLOW_CTX_TASK_ID"
_DEFAULT: object = object()


def _normalize_bucket_uri(bucket: str) -> str:
  """Normalizes a bucket name or URI, defaulting to gs:// if scheme is missing.

  Args:
    bucket: A bucket name, or a `gs://` or `memory://` base URI.

  Returns:
    The base URI without a trailing '/'. A bare `memory://` stays as is and
    stands for the root of the in-process store.

  Raises:
    ValueError: If `bucket` uses another URI scheme, names no `gs://` bucket,
      contains `::` (compound fsspec URI chaining), or has a path segment that
      starts with '.'.
  """
  if "::" in bucket:
    raise ValueError(
        "Compound fsspec URI chaining (::) is not allowed in the task values"
        f" base URI: {bucket!r}"
    )
  scheme, separator, base_path = bucket.partition("://")
  if not separator:
    scheme, base_path = "gs", bucket
  elif scheme not in _SUPPORTED_URI_SCHEMES:
    raise ValueError(
        f"Unsupported URI scheme {scheme!r} for task values; use gs:// or"
        f" memory://, got: {bucket!r}"
    )
  # Strip slashes only after the scheme, so `memory://` keeps its `://`.
  base_path = base_path.rstrip("/")
  if scheme == "gs" and not base_path:
    raise ValueError(
        f"Task values base URI must name a bucket, got: {bucket!r}"
    )
  if any(segment.startswith(".") for segment in base_path.split("/")):
    raise ValueError(
        "Task values base URI must not have a path segment that starts with"
        f" '.', got: {bucket!r}"
    )
  return f"{scheme}://{base_path}"


@dataclasses.dataclass(frozen=True)
class _JobRunContext:
  """Execution context identifying an Airflow DAG run for task values."""

  bucket: str
  dag_id: str
  run_id: str

  def build_task_value_path(self, task_key: str, key: str) -> str:
    """Builds the storage URI for a task value JSON payload.

    Args:
      task_key: Identifier of the task that owns the value.
      key: Task value key.

    Returns:
      `<base_uri>/<dag_id>/<run_id>/task_values/<task_key>/<key>.json`.

    Raises:
      ValueError: If `dag_id`, `run_id`, `task_key` or `key` is not a single
        path segment (see `_validate_path_segment`), if the bucket URI is not
        allowed (see `_normalize_bucket_uri`), or if the built path escapes the
        base URI.
    """
    for name, value in (
        ("dag_id", self.dag_id),
        ("run_id", self.run_id),
        ("task_key", task_key),
        ("key", key),
    ):
      _validate_path_segment(value, name)
    base_uri = _normalize_bucket_uri(self.bucket)
    subpath = pathlib.PurePosixPath(
        self.dag_id, self.run_id, "task_values", task_key, f"{key}.json"
    )
    _, base_rest = base_uri.split("://", 1)
    # Strip leading slashes so normpath keeps one root for e.g. memory:///tmp.
    base_rest = base_rest.lstrip("/")
    norm_base = posixpath.normpath(f"/{base_rest}").rstrip("/")
    norm_full = posixpath.normpath(f"/{base_rest}/{subpath}")
    if not norm_full.startswith(f"{norm_base}/"):
      raise ValueError(
          f"Task value path escapes base URI {base_uri!r}: {subpath}"
      )
    return f"{base_uri}/{subpath}"


@dataclasses.dataclass(frozen=True)
class _TaskValuesContext(_JobRunContext):
  """Execution context required for task value persistence (writing)."""

  task_id: str

  def build_current_task_value_path(self, key: str) -> str:
    """Builds the storage URI for this task's own output value."""
    return self.build_task_value_path(self.task_id, key)


def _validate_path_segment(value: object, name: str) -> None:
  """Validates that an argument is a non-empty string usable as one segment."""
  if not isinstance(value, str) or not value:
    raise ValueError(f"{name} must be a non-empty string, got: {value!r}")
  # fsspec reads `::` as compound URI chaining and drops what follows it.
  if value.startswith(".") or any(
      forbidden in value for forbidden in ("/", "\\", "::")
  ):
    raise ValueError(
        f"{name} must be a single path segment without '/', '\\' or '::'"
        f" that doesn't start with '.', got: {value!r}"
    )


def _build_task_value_path(
    bucket: str, dag_id: str, run_id: str, task_key: str, key: str
) -> str:
  """Builds the storage URI for a task value JSON payload."""
  return _JobRunContext(
      bucket=bucket, dag_id=dag_id, run_id=run_id
  ).build_task_value_path(task_key, key)


def _serialize_payload(key: str, value: Any) -> str:
  """Serializes a value to JSON and enforces the 48 KiB size limit."""
  try:
    payload = json.dumps(value)
  except (TypeError, ValueError) as e:
    raise ValueError(
        f"Task value for key '{key}' is not JSON serializable: {e}"
    ) from e

  payload_bytes = payload.encode("utf-8")
  if len(payload_bytes) > _MAX_TASK_VALUE_BYTES:
    raise ValueError(
        f"Task value for key '{key}' exceeds maximum allowed size of 48 KiB "
        f"({len(payload_bytes)} bytes > {_MAX_TASK_VALUE_BYTES} bytes)."
    )
  return payload


def _read_task_value(
    path: str, task_key: str, key: str, default: Any = _DEFAULT
) -> Any:
  """Reads and deserializes a task value JSON payload from storage."""
  try:
    with fsspec.open(path, "rb") as f:
      # Read one byte past the limit to detect oversized payloads.
      payload = f.read(_MAX_TASK_VALUE_BYTES + 1)
  except OSError as e:
    if default is not _DEFAULT:
      return default
    raise KeyError(
        f"Task value '{key}' from task '{task_key}' not found at '{path}': {e}"
    ) from e

  if len(payload) > _MAX_TASK_VALUE_BYTES:
    if default is not _DEFAULT:
      return default
    raise ValueError(
        f"Task value '{key}' from task '{task_key}' at '{path}' exceeds the"
        f" maximum allowed size of {_MAX_TASK_VALUE_BYTES} bytes."
    )

  try:
    return json.loads(payload.decode("utf-8"))
  except ValueError as e:  # Includes JSONDecodeError and UnicodeDecodeError.
    if default is not _DEFAULT:
      return default
    raise ValueError(
        f"Failed to decode task value '{key}' from task '{task_key}' at"
        f" '{path}': {e}"
    ) from e


def _resolve_fallback_value(
    task_key: str, key: str, default: Any, debug_value: Any
) -> Any:
  """Returns fallback values when executed outside an Airflow context."""
  if debug_value is not _DEFAULT:
    return debug_value
  if default is not _DEFAULT:
    return default
  raise RuntimeError(
      "Running outside Airflow task execution context and neither "
      f"debugValue nor default was provided for taskKey='{task_key}', "
      f"key='{key}'."
  )


# The pylint disable is needed because method argument and property names
# (taskKey, debugValue, taskValues) are intentionally kept identical to the
# Databricks dbutils.jobs API for ease of migration.
# pylint: disable=invalid-name
class GcpUtilsTaskValues:
  """Emulates Databricks dbutils.jobs.taskValues API using GCS storage."""

  _bucket: str | None
  _dag_id: str | None
  _run_id: str | None
  _task_id: str | None

  def __init__(
      self,
      *,
      bucket: str | None = None,
      dag_id: str | None = None,
      run_id: str | None = None,
      task_id: str | None = None,
  ) -> None:
    """Initializes GcpUtilsTaskValues with optional explicit context.

    If context arguments are omitted, they will be dynamically resolved from
    environment variables during method invocations.

    Args:
      bucket: GCS bucket name or `gs://` base URI for storing task values
        (`memory://` keeps them in the process).
      dag_id: Airflow DAG identifier.
      run_id: Airflow execution Run ID.
      task_id: Airflow task identifier.
    """
    self._bucket = bucket
    self._dag_id = dag_id
    self._run_id = run_id
    self._task_id = task_id

  def _resolve_bucket(self) -> str | None:
    return (
        self._bucket
        or os.environ.get(_ENV_TASK_VALUES_BUCKET)
        or os.environ.get(_ENV_MIGRATION_STATE_BUCKET)
    )

  def _resolve_dag_id(self) -> str | None:
    return self._dag_id or os.environ.get(_ENV_DAG_ID)

  def _resolve_run_id(self) -> str | None:
    return self._run_id or os.environ.get(_ENV_RUN_ID)

  def _resolve_task_id(self) -> str | None:
    return self._task_id or os.environ.get(_ENV_TASK_ID)

  def _resolve_job_run_context(self) -> _JobRunContext | None:
    """Resolves the job execution context for reading task values, if present."""
    bucket = self._resolve_bucket()
    dag_id = self._resolve_dag_id()
    run_id = self._resolve_run_id()

    if not (bucket and dag_id and run_id):
      return None

    return _JobRunContext(bucket=bucket, dag_id=dag_id, run_id=run_id)

  def _require_context(self) -> _TaskValuesContext:
    """Resolves and validates that the full execution context is present."""
    run_context = self._resolve_job_run_context()
    task_id = self._resolve_task_id()

    if run_context is None or not task_id:
      bucket = self._resolve_bucket()
      dag_id = self._resolve_dag_id()
      run_id = self._resolve_run_id()
      missing = [
          env_var
          for env_var, value in (
              (
                  f"{_ENV_TASK_VALUES_BUCKET} / {_ENV_MIGRATION_STATE_BUCKET}",
                  bucket,
              ),
              (_ENV_DAG_ID, dag_id),
              (_ENV_RUN_ID, run_id),
              (_ENV_TASK_ID, task_id),
          )
          if not value
      ]
      raise RuntimeError(
          "Missing required execution context for "
          "dbutils.jobs.taskValues.set(). "
          f"Missing variables: {', '.join(missing)}."
      )

    return _TaskValuesContext(
        bucket=run_context.bucket,
        dag_id=run_context.dag_id,
        run_id=run_context.run_id,
        task_id=task_id,
    )

  def set(self, key: str, value: Any) -> None:
    """Persists a task value to storage.

    Serializes the value to JSON, validates payload size (<= 48 KiB),
    and writes it to GCS at:
    `gs://{TASK_VALUES_BUCKET}/{DAG_ID}/{RUN_ID}/`
    `task_values/{TASK_ID}/{key}.json`

    Args:
      key: Name of the task value key.
      value: JSON-serializable value to persist.

    Raises:
      ValueError: If key or a context id is not a single path segment, the
        bucket URI is not allowed, value is not JSON-serializable, or payload
        exceeds 48 KiB.
      RuntimeError: If running in an incomplete or missing Airflow execution
        context.
    """
    _validate_path_segment(key, "Task value key")
    payload = _serialize_payload(key, value)
    context = self._require_context()

    path = context.build_current_task_value_path(key)
    with fsspec.open(path, "w", encoding="utf-8") as f:
      f.write(payload)

  def get(
      self,
      taskKey: str,
      key: str,
      default: Any = _DEFAULT,
      debugValue: Any = _DEFAULT,
  ) -> Any:
    """Retrieves a task value from storage or fallback.

    In an Airflow job execution context, reads the value from GCS:
    `gs://{TASK_VALUES_BUCKET}/{DAG_ID}/{RUN_ID}/`
    `task_values/{taskKey}/{key}.json`
    When running interactively or outside a job context, returns `debugValue` if
    provided, or `default` if provided.

    Args:
      taskKey: Identifier of the upstream task that set the value.
      key: Task value key to retrieve.
      default: Default fallback value if key does not exist or context missing.
      debugValue: Debug fallback value returned outside a job context.

    Returns:
      The deserialized task value or fallback.

    Raises:
      ValueError: If taskKey, key or a context id is not a single path
        segment, the bucket URI is not allowed, or the stored task value is
        corrupt or larger than 48 KiB.
      KeyError: If the task value does not exist and no default is provided.
      RuntimeError: If executed outside a job context and neither debugValue nor
        default is provided.
    """
    _validate_path_segment(taskKey, "taskKey")
    _validate_path_segment(key, "key")

    context = self._resolve_job_run_context()
    if context is None:
      return _resolve_fallback_value(
          task_key=taskKey,
          key=key,
          default=default,
          debug_value=debugValue,
      )

    path = context.build_task_value_path(taskKey, key)
    return _read_task_value(path, taskKey, key, default)


class GcpUtilsJobs:
  """Jobs utility namespace exposing taskValues."""

  _task_values: GcpUtilsTaskValues

  def __init__(self, task_values: GcpUtilsTaskValues | None = None) -> None:
    """Initializes GcpUtilsJobs.

    Args:
      task_values: Optional GcpUtilsTaskValues instance.
    """
    self._task_values = (
        task_values if task_values is not None else GcpUtilsTaskValues()
    )

  @property
  def taskValues(self) -> GcpUtilsTaskValues:
    """Returns the GcpUtilsTaskValues instance (Databricks camelCase name)."""
    return self._task_values

  @property
  def task_values(self) -> GcpUtilsTaskValues:
    """Returns the GcpUtilsTaskValues instance (PEP8 pythonic alias)."""
    return self._task_values


# pylint: enable=invalid-name
