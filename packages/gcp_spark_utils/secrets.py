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

"""Secrets management utilities for GCP.

Replicates Databricks dbutils.secrets API using Google Cloud Secret Manager.
"""

from collections.abc import Callable, Iterable, Mapping
import logging
import os
import re
import sys
import threading
from typing import Any, NamedTuple, TextIO, cast

from google.api_core import exceptions
from google.cloud import secretmanager
import pydantic.v1 as pydantic

from . import mapper as gcp_mapper

_DATABRICKS_IDENTIFIER_RE = re.compile(r'[a-zA-Z0-9._-]{1,128}')
_GCP_SECRET_ID_RE = re.compile(r'[a-zA-Z0-9_-]{1,255}')
# Matches 'latest', numeric version numbers, and Secret Manager version aliases.
_GCP_SECRET_VERSION_RE = re.compile(r'[a-zA-Z0-9_-]{1,63}')
_GCP_PROJECT_ID_RE = re.compile(r'[a-z][a-z0-9-]{4,28}[a-z0-9]')
_REDACTED = '[REDACTED]'
# Masking shorter values would also mask unrelated text.
_MIN_REDACTED_LENGTH = 4


class SecretMetadata(NamedTuple):
  """Secret metadata.

  Replicates Databricks dbutils.secrets.SecretMetadata.

  Attributes:
    key: The key / identifier of the secret.
  """

  key: str


class SecretMappingKey(NamedTuple):
  """Key for identifying a secret mapping by scope and optional secret key.

  Attributes:
    scope: The Databricks secret scope name.
    key: The Databricks secret key name, or empty string for scope-level
      mappings.
  """

  scope: str
  key: str = ''


class SecretMapping(pydantic.BaseModel):
  """A secret mapping from Databricks scope/key to GCP Secret Manager."""

  scope: str
  key: str = ''
  gcp_secret_id: str = ''
  gcp_project_id: str = ''
  description: str = ''

  @pydantic.validator('scope')
  @classmethod
  def validate_scope(cls, value: str) -> str:
    """Validates the Databricks secret scope name."""
    if not _DATABRICKS_IDENTIFIER_RE.fullmatch(value):
      raise ValueError(f'Invalid scope format: {value}')
    return value

  @pydantic.validator('key')
  @classmethod
  def validate_key(cls, value: str) -> str:
    """Validates the Databricks secret key name if provided."""
    if value and not _DATABRICKS_IDENTIFIER_RE.fullmatch(value):
      raise ValueError(f'Invalid key format: {value}')
    return value

  @pydantic.validator('gcp_secret_id')
  @classmethod
  def validate_gcp_secret_id(cls, value: str) -> str:
    """Validates the GCP Secret Manager secret ID or prefix if provided."""
    if value and not _GCP_SECRET_ID_RE.fullmatch(value):
      raise ValueError(f'Invalid gcp_secret_id format: {value}')
    return value

  @pydantic.validator('gcp_project_id')
  @classmethod
  def validate_gcp_project_id(cls, value: str) -> str:
    """Validates the GCP project ID if provided."""
    if value and not _GCP_PROJECT_ID_RE.fullmatch(value):
      raise ValueError(f'Invalid gcp_project_id format: {value}')
    return value

  @pydantic.root_validator(skip_on_failure=True)
  @classmethod
  def validate_target_specified(cls, values: dict[str, Any]) -> dict[str, Any]:
    """Validates that at least one of gcp_secret_id or gcp_project_id is set."""
    if not values.get('gcp_secret_id') and not values.get('gcp_project_id'):
      raise ValueError(
          'At least one of gcp_secret_id or gcp_project_id must be provided.'
      )
    return values


def _build_secret_version_path(
    project: str, secret_name: str, version: str
) -> str:
  """Builds a Secret Manager secret version resource name."""
  return f'projects/{project}/secrets/{secret_name}/versions/{version}'


def _parse_key_and_version(key: str) -> tuple[str, str]:
  """Parses secret key and optional version suffix."""
  for separator in (':', '/versions/'):
    if separator in key:
      secret_key, _, version = key.partition(separator)
      return secret_key, version or 'latest'
  return key, 'latest'


def _extract_secret_key(
    secret_id: str, prefixes: tuple[str, ...]
) -> str | None:
  """Returns the key that `secret_id` holds under one of `prefixes`, or None.

  An empty prefix matches every secret ID.

  Args:
    secret_id: The Secret Manager secret ID.
    prefixes: The prefixes that `GcpUtilsSecrets.get` puts before keys.

  Returns:
    `secret_id` without the first matching prefix, or None if none matches.
  """
  for prefix in prefixes:
    if secret_id.startswith(prefix):
      return secret_id.removeprefix(prefix)
  return None


def _stream_handlers() -> 'list[logging.StreamHandler[Any]]':
  """Returns the stream handlers of the root logger and all named loggers."""
  # Snapshot the live logging containers so concurrent `getLogger` or handler
  # changes on other threads can't mutate them mid-iteration.
  loggers = [logging.getLogger()] + [
      logger
      for logger in list(logging.root.manager.loggerDict.values())
      if isinstance(logger, logging.Logger)
  ]
  handlers: list[logging.StreamHandler[Any]] = []
  for logger in loggers:
    handlers.extend(
        handler
        for handler in list(logger.handlers)
        if isinstance(handler, logging.StreamHandler)
    )
  return handlers


class _RedactingStream:
  """Text stream that masks registered secret values before writing them."""

  def __init__(self, stream: TextIO, redactor: '_SecretRedactor') -> None:
    """Initializes the instance.

    Args:
      stream: The stream that receives the masked text.
      redactor: Holds the values to mask.
    """
    self._stream = stream
    self._redactor = redactor

  def write(self, text: str) -> int:
    """Writes `text` with registered secret values masked."""
    self._stream.write(self._redactor.redact(text))
    return len(text)

  def writelines(self, lines: Iterable[str]) -> None:
    """Writes `lines` with registered secret values masked."""
    for line in lines:
      self.write(line)

  def __getattr__(self, name: str) -> Any:
    return getattr(self._stream, name)


class _RedactingLogRecordFactory:
  """Log record factory that masks registered secret values on new records."""

  def __init__(
      self,
      previous: Callable[..., logging.LogRecord],
      redactor: '_SecretRedactor',
  ) -> None:
    """Initializes the instance.

    Args:
      previous: The prior logging record factory to delegate creation to.
      redactor: Holds the values to mask.
    """
    self._previous = previous
    self._redactor = redactor

  def __call__(self, *args: Any, **kwargs: Any) -> logging.LogRecord:
    record = self._previous(*args, **kwargs)
    try:
      message = record.getMessage()
    except Exception:  # pylint: disable=broad-exception-caught
      # Standard logging delegates formatting errors (including custom __str__
      # failures such as Py4JError) to Handler.handleError instead of crashing
      # the caller; still mask any secret in raw template, args, or tracebacks.
      if isinstance(record.msg, str):
        record.msg = self._redactor.redact(record.msg)
      if isinstance(record.args, tuple):
        record.args = tuple(
            self._redactor.redact(arg) if isinstance(arg, str) else arg
            for arg in record.args
        )
      elif isinstance(record.args, Mapping):
        record.args = {
            arg_key: (
                self._redactor.redact(arg_value)
                if isinstance(arg_value, str)
                else arg_value
            )
            for arg_key, arg_value in record.args.items()
        }
    else:
      # Records without a secret stay untouched, so handlers still get
      # structured `msg` payloads and formatters still format exceptions.
      masked_message = self._redactor.redact(message)
      if masked_message != message:
        record.msg = masked_message
        record.args = ()
    if record.exc_text:
      record.exc_text = self._redactor.redact(record.exc_text)
    elif record.exc_info:
      exc_text = logging.Formatter().formatException(record.exc_info)
      masked_exc_text = self._redactor.redact(exc_text)
      if masked_exc_text != exc_text:
        record.exc_text = masked_exc_text
    if record.stack_info:
      record.stack_info = self._redactor.redact(record.stack_info)
    return record


class _SecretRedactor:
  """Masks secret values that `GcpUtilsSecrets` returned in process output.

  Like Databricks, it replaces each value with `[REDACTED]`, here in standard
  output, standard error and log records. It's best-effort, not a security
  boundary: transformed values, values split across writes, and output that
  bypasses Python streams and logging (such as JVM logs or subprocesses) keep
  the value.
  """

  def __init__(self) -> None:
    """Initializes the instance with no values to mask."""
    self._lock = threading.Lock()
    self._values: tuple[str, ...] = ()
    self._record_factory: Callable[..., logging.LogRecord] | None = None

  def add(self, value: bytes) -> None:
    """Masks `value` from now on, installing the output hooks if needed."""
    try:
      text = value.decode('utf-8')
    except UnicodeDecodeError:
      return  # Binary values can't appear verbatim in text output.
    if len(text) < _MIN_REDACTED_LENGTH:
      return
    with self._lock:
      if text not in self._values:
        # Longest first, so a value that contains another one is masked whole.
        self._values = tuple(
            sorted((*self._values, text), key=len, reverse=True)
        )
      self._install()

  def redact(self, text: str) -> str:
    """Returns `text` with every registered value replaced by `[REDACTED]`."""
    for value in self._values:
      text = text.replace(value, _REDACTED)
    return text

  def _install(self) -> None:
    """Wraps the standard streams and the log record factory, if not done."""
    sys.stdout = self._wrap(sys.stdout)
    sys.stderr = self._wrap(sys.stderr)
    if logging.getLogRecordFactory() is not self._record_factory:
      self._record_factory = _RedactingLogRecordFactory(
          logging.getLogRecordFactory(), self
      )
      logging.setLogRecordFactory(self._record_factory)

  def _wrap(self, stream: TextIO) -> TextIO:
    """Returns `stream` wrapped in a `_RedactingStream`, wrapping it once."""
    if stream is None or isinstance(stream, _RedactingStream):
      return stream
    wrapper = cast(TextIO, _RedactingStream(stream, self))
    for handler in _stream_handlers():
      if handler.stream is stream:
        handler.setStream(wrapper)
    return wrapper


_REDACTOR = _SecretRedactor()


def _key_secret_mappings(
    mappings: Iterable[SecretMapping],
) -> dict[SecretMappingKey, SecretMapping]:
  """Returns `mappings` keyed by scope and key; later entries win."""
  return {SecretMappingKey(scope=m.scope, key=m.key): m for m in mappings}


class GcpUtilsSecretsMappings:
  """Registry of secret mappings from Databricks to GCP Secret Manager."""

  _secret_mappings: dict[SecretMappingKey, SecretMapping]

  def __init__(self):
    """Initializes the instance with an empty dictionary of mappings."""
    self._lock = threading.Lock()
    self._secret_mappings = {}
    self._auto_load: Callable[[], list[SecretMapping]] | None = None

  def __getstate__(self) -> dict[str, Any]:
    """Returns a picklable snapshot, loading pending mappings first."""
    self.ensure_auto_loaded()
    return {'_secret_mappings': dict(self._secret_mappings)}

  def __setstate__(self, state: dict[str, Any]) -> None:
    """Restores a snapshot that doesn't load mappings automatically."""
    self._lock = threading.Lock()
    self._secret_mappings = state['_secret_mappings']
    self._auto_load = None

  def _enable_auto_load(self, spark: Any) -> None:
    """Makes the first lookup load the mappings that the runtime configures."""
    # pylint: disable-next=protected-access
    self._auto_load = lambda: gcp_mapper._load_configured_section(
        'secret_mappings', SecretMapping, spark
    )

  def ensure_auto_loaded(self) -> None:
    """Loads the automatically configured mappings if they are still pending."""
    if self._auto_load is None:
      return
    with self._lock:
      if self._auto_load is not None:
        loaded = _key_secret_mappings(self._auto_load())
        # Mappings added before the load keep precedence over loaded ones.
        self._secret_mappings = {**loaded, **self._secret_mappings}
        self._auto_load = None

  @property
  def secret_mappings(self) -> list[SecretMapping]:
    """Returns the list of configured secret mappings."""
    self.ensure_auto_loaded()
    return list(self._secret_mappings.values())

  def add_mapping(
      self,
      scope: str,
      key: str,
      gcp_secret_id: str,
      gcp_project_id: str = '',
      description: str = '',
  ) -> None:
    """Adds an explicit secret mapping rule."""
    mapping = SecretMapping(
        scope=scope,
        key=key,
        gcp_secret_id=gcp_secret_id,
        gcp_project_id=gcp_project_id,
        description=description,
    )
    with self._lock:
      self._secret_mappings = {
          **self._secret_mappings,
          SecretMappingKey(scope=scope, key=key): mapping,
      }

  def add_scope_mapping(
      self,
      scope: str,
      target_project: str = '',
      prefix: str = '',
      description: str = '',
  ) -> None:
    """Adds a scope-level mapping rule."""
    mapping = SecretMapping(
        scope=scope,
        key='',
        gcp_secret_id=prefix,
        gcp_project_id=target_project,
        description=description,
    )
    with self._lock:
      self._secret_mappings = {
          **self._secret_mappings,
          SecretMappingKey(scope=scope, key=''): mapping,
      }

  def remove_mapping(self, scope: str, key: str = '') -> None:
    """Removes a key-level mapping, or scope-level mapping if key is empty.

    Pending automatically configured mappings are loaded first, so they can be
    removed too.

    Args:
      scope: The Databricks secret scope.
      key: The Databricks secret key, or empty for the scope-level mapping.
    """
    mapping_key = SecretMappingKey(scope=scope, key=key)
    self.ensure_auto_loaded()
    with self._lock:
      self._secret_mappings = {
          k: v for k, v in self._secret_mappings.items() if k != mapping_key
      }

  def get_mapping(self, scope: str, key: str) -> SecretMapping | None:
    """Returns secret mapping for scope and key, or scope-level fallback.

    Args:
      scope: The Databricks secret scope.
      key: The Databricks secret key.

    Returns:
      The matching key-level or scope-level SecretMapping, or None if no
      mapping is registered for the scope.
    """
    self.ensure_auto_loaded()
    mappings = self._secret_mappings
    return mappings.get(SecretMappingKey(scope=scope, key=key)) or mappings.get(
        SecretMappingKey(scope=scope, key='')
    )

  def load_mappings_from_file(
      self,
      file_path: str | os.PathLike[str] | None = None,
      region: str | None = None,
      workspace: str | None = None,
      *,
      spark: Any = None,
  ) -> None:
    """Loads secret mappings from a JSON file.

    Resolves the mapping file path in priority order from
    `GCP_SPARK_UTILS_FS_MAPPINGS_URI`, Spark configuration
    (`spark.gcp_spark_utils.fs_mappings_uri` or driverEnv), explicit
    `file_path`, or
    a staged `fs-mappings.json`. When `file_path` is omitted and no source is
    configured, this method is a no-op.

    The loaded mappings replace existing ones with the same scope and key. A
    load also turns off automatic loading that hasn't happened yet.

    Args:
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
    path_str = gcp_mapper.resolve_mappings_source(file_path, spark=spark)
    if path_str is None:
      return
    loaded = _key_secret_mappings(
        gcp_mapper._parse_mapping_section(  # pylint: disable=protected-access
            path_str, 'secret_mappings', SecretMapping, region, workspace
        )
    )
    with self._lock:
      self._auto_load = None
      self._secret_mappings = {**self._secret_mappings, **loaded}


class GcpUtilsSecrets:
  """Emulates Databricks dbutils.secrets using GCP Secret Manager."""

  _client: secretmanager.SecretManagerServiceClient | None
  _default_project: str | None
  _secret_mappings: GcpUtilsSecretsMappings

  def __init__(
      self,
      client: secretmanager.SecretManagerServiceClient | None = None,
      default_project: str | None = None,
      secret_mappings: GcpUtilsSecretsMappings | None = None,
  ):
    """Initializes the instance.

    Args:
      client: Optional pre-configured SecretManagerServiceClient. If None, a
        default SecretManagerServiceClient is initialized lazily on first RPC.
      default_project: Default GCP project ID. If None, resolved from
        GOOGLE_CLOUD_PROJECT or GCP_PROJECT environment variables.
      secret_mappings: Optional GcpUtilsSecretsMappings instance. If None, a
        default GcpUtilsSecretsMappings is initialized.
    """
    self._client = client
    self._default_project = (
        os.environ.get('GOOGLE_CLOUD_PROJECT') or os.environ.get('GCP_PROJECT')
        if default_project is None
        else default_project
    )
    self._secret_mappings = (
        GcpUtilsSecretsMappings()
        if secret_mappings is None
        else secret_mappings
    )

  def _get_client(self) -> secretmanager.SecretManagerServiceClient:
    """Returns the Secret Manager client, initializing it lazily if needed."""
    if self._client is None:
      self._client = secretmanager.SecretManagerServiceClient()
    return self._client

  @property
  def secret_mappings(self) -> GcpUtilsSecretsMappings:
    """Returns the secret mappings registry."""
    return self._secret_mappings

  def _resolve_project(self, mapping: SecretMapping | None) -> str | None:
    """Returns the mapping's GCP project, else the default project.

    Args:
      mapping: Optional secret mapping to inspect before falling back.

    Returns:
      The configured GCP project ID, or None (or empty string) if neither
      `mapping` nor the default project specifies one.
    """
    if mapping and mapping.gcp_project_id:
      return mapping.gcp_project_id
    return self._default_project

  def _candidate_resource_names(
      self, scope: str, secret_key: str, version: str
  ) -> list[str]:
    """Returns the Secret Manager versions to try for `scope` and `secret_key`.

    A key-level or scope-level mapping names the only candidate. Without one,
    the default project's `{scope}_{key}` and `{scope}-{key}` secrets are
    tried, or its `{key}` secret when `scope` is empty. Invalid secret IDs and
    invalid version names are skipped.

    Args:
      scope: The Databricks secret scope.
      secret_key: The secret key, without a version suffix.
      version: The secret version to access.

    Returns:
      The deduplicated candidate resource names, possibly none.

    Raises:
      ValueError: If no GCP project can be resolved for the secret.
    """
    mapping = self._secret_mappings.get_mapping(scope, secret_key)
    project = self._resolve_project(mapping)
    if not project:
      raise ValueError(
          f"Cannot resolve secret '{secret_key}' in scope '{scope}': no GCP"
          ' project is configured.'
      )
    if mapping and mapping.key:
      secret_names = [mapping.gcp_secret_id or secret_key]
    elif mapping:
      secret_names = [f'{mapping.gcp_secret_id}{secret_key}']
    elif scope:
      secret_names = [f'{scope}_{secret_key}', f'{scope}-{secret_key}']
    else:
      secret_names = [secret_key]
    if not _GCP_SECRET_VERSION_RE.fullmatch(version):
      return []
    return [
        _build_secret_version_path(project, secret_name, version)
        for secret_name in dict.fromkeys(secret_names)
        if _GCP_SECRET_ID_RE.fullmatch(secret_name)
    ]

  def get(self, scope: str, key: str) -> str:
    """Gets the string value of a secret from Google Cloud Secret Manager.

    Replicates Databricks dbutils.secrets.get.

    Args:
      scope: The secret scope name.
      key: The secret key / name, optionally with version (e.g. "my_key:2").

    Returns:
      The secret value decoded as a UTF-8 string.

    Raises:
      ValueError: If no GCP project can be resolved for the secret.
      KeyError: If the secret is not found in the specified scope.
      exceptions.GoogleAPICallError: If Secret Manager fails with an error
        other than NotFound or PermissionDenied.
    """
    return self.getBytes(scope, key).decode('utf-8')

  # noinspection PyPep8Naming
  # pylint: disable=invalid-name
  def getBytes(self, scope: str, key: str) -> bytes:
    """Gets the raw bytes value of a secret from Google Cloud Secret Manager.

    Replicates Databricks dbutils.secrets.getBytes. Values that are valid UTF-8
    text are masked as `[REDACTED]` in later output (see `_SecretRedactor`).

    Args:
      scope: The secret scope name.
      key: The secret key / name, optionally with version.

    Returns:
      The secret value as raw bytes.

    Raises:
      ValueError: If no GCP project can be resolved for the secret.
      KeyError: If the secret is not found in the specified scope.
      exceptions.GoogleAPICallError: If Secret Manager fails with an error
        other than NotFound or PermissionDenied.
    """
    secret_key, version = _parse_key_and_version(key)
    candidates = self._candidate_resource_names(scope, secret_key, version)
    if not candidates:
      raise KeyError(
          f"Secret '{key}' not found in scope '{scope}': it doesn't map to a"
          ' valid Secret Manager secret ID and version.'
      )

    last_exception: exceptions.GoogleAPICallError | None = None
    client = self._get_client()
    for resource_name in candidates:
      try:
        response = client.access_secret_version(request={'name': resource_name})
      except (exceptions.NotFound, exceptions.PermissionDenied) as e:
        # Secret Manager reports a secret that the caller can't see as
        # PermissionDenied whether it exists or not, so both mean: try the next
        # name of this scope.
        last_exception = e
        logging.debug(
            'Cannot access secret at %s (%r), trying next candidate...',
            resource_name,
            e,
        )
        continue
      _REDACTOR.add(response.payload.data)
      return response.payload.data

    raise KeyError(
        f"Secret '{key}' not found in scope '{scope}'."
    ) from last_exception

  # pylint: enable=invalid-name

  def list(self, scope: str) -> list[SecretMetadata]:
    """Lists secret metadata within a scope.

    Replicates Databricks dbutils.secrets.list.

    Args:
      scope: The secret scope name.

    Returns:
      A list of SecretMetadata objects with the secret keys that `get` can
      find in the scope.

    Raises:
      ValueError: If no GCP project is configured to list secrets.
      exceptions.GoogleAPICallError: If listing secrets fails and no mapped
        secrets are configured for the scope.
    """
    scope_mapping: SecretMapping | None = self._secret_mappings.get_mapping(
        scope, ''
    )
    project: str | None = self._resolve_project(scope_mapping)
    if not project:
      raise ValueError('No GCP project configured to list secrets.')

    results_by_key: dict[str, SecretMetadata] = {
        mapping.key: SecretMetadata(key=mapping.key)
        for mapping in self._secret_mappings.secret_mappings
        if mapping.scope == scope and mapping.key
    }

    # The prefixes that `_candidate_resource_names` puts before keys.
    prefixes: tuple[str, ...]
    if scope_mapping:
      prefixes = (scope_mapping.gcp_secret_id,)
    elif scope:
      prefixes = (f'{scope}_', f'{scope}-')
    else:
      prefixes = ('',)

    try:
      secrets_pager = self._get_client().list_secrets(
          request={'parent': f'projects/{project}'}
      )
      for secret in secrets_pager:
        secret_id = secret.name.split('/')[-1]
        extracted_key = _extract_secret_key(secret_id, prefixes)
        if extracted_key:
          results_by_key.setdefault(
              extracted_key, SecretMetadata(key=extracted_key)
          )
    except exceptions.GoogleAPICallError as e:
      logging.warning('Failed to list secrets in project %s: %r', project, e)
      if not results_by_key:
        raise

    return list(results_by_key.values())
