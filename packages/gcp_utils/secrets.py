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

from collections.abc import Callable, Iterable
import logging
import os
import re
import threading
from typing import Any, NamedTuple

from google.api_core import exceptions
from google.cloud import secretmanager
import pydantic.v1 as pydantic

from . import mapper as gcp_mapper

_DATABRICKS_IDENTIFIER_RE = re.compile(r'[a-zA-Z0-9._-]{1,128}')
_GCP_SECRET_ID_RE = re.compile(r'[a-zA-Z0-9_-]{1,255}')
_GCP_PROJECT_ID_RE = re.compile(r'[a-z][a-z0-9-]{4,28}[a-z0-9]')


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
    secret_id: str,
    scope: str,
    project: str,
    prefixes: tuple[str, ...],
) -> str | None:
  """Extracts the secret key from a GCP secret ID if it matches the scope."""
  if not scope:
    return secret_id
  for prefix in prefixes:
    if prefix and secret_id.startswith(prefix):
      return secret_id.removeprefix(prefix)
  if project == scope:
    return secret_id
  return None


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
    `GCP_UTILS_FS_MAPPINGS_URI`, Spark configuration
    (`spark.gcp_utils.fs_mappings_uri` or driverEnv), explicit `file_path`, or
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

  def _resolve_project(self, scope: str, mapping: SecretMapping | None) -> str:
    """Resolves the target GCP project ID from mapping, default, or scope."""
    if mapping and mapping.gcp_project_id:
      return mapping.gcp_project_id
    if self._default_project:
      return self._default_project
    return scope if _GCP_PROJECT_ID_RE.fullmatch(scope) else ''

  def _candidate_from_mappings(
      self, scope: str, secret_key: str, version: str
  ) -> str | None:
    """Resolves candidate resource name from configured secret mappings."""
    mapping: SecretMapping | None = self._secret_mappings.get_mapping(
        scope, secret_key
    )
    if not mapping:
      return None

    project: str = self._resolve_project(scope, mapping)
    if not project:
      return None

    secret_name: str
    if mapping.key:
      secret_name = mapping.gcp_secret_id or secret_key
    else:
      secret_name = f'{mapping.gcp_secret_id}{secret_key}'
    return _build_secret_version_path(project, secret_name, version)

  def _candidates_from_default_project(
      self, scope: str, secret_key: str, version: str
  ) -> list[str]:
    """Generates candidate resource names using the default GCP project."""
    if not self._default_project:
      return []

    secret_names = (
        [f'{scope}_{secret_key}', f'{scope}-{secret_key}', secret_key]
        if scope
        else [secret_key]
    )
    return [
        _build_secret_version_path(self._default_project, secret_name, version)
        for secret_name in secret_names
    ]

  def _candidate_from_scope_as_project(
      self, scope: str, secret_key: str, version: str
  ) -> str | None:
    """Returns candidate resource name treating scope as GCP project ID."""
    if (
        scope
        and scope != self._default_project
        and _GCP_PROJECT_ID_RE.fullmatch(scope)
    ):
      return _build_secret_version_path(scope, secret_key, version)
    return None

  def _candidate_resource_names(
      self, scope: str, secret_key: str, version: str
  ) -> list[str]:
    """Builds a deduplicated list of candidate Secret Manager resource names."""
    candidates: list[str] = []

    mapped_candidate = self._candidate_from_mappings(scope, secret_key, version)
    if mapped_candidate:
      candidates.append(mapped_candidate)

    candidates.extend(
        self._candidates_from_default_project(scope, secret_key, version)
    )

    scope_project_candidate = self._candidate_from_scope_as_project(
        scope, secret_key, version
    )
    if scope_project_candidate:
      candidates.append(scope_project_candidate)

    return list(dict.fromkeys(candidates))

  def get(self, scope: str, key: str) -> str:
    """Gets the string value of a secret from Google Cloud Secret Manager.

    Replicates Databricks dbutils.secrets.get.

    Args:
      scope: The secret scope name or GCP project ID.
      key: The secret key / name, optionally with version (e.g. "my_key:2").

    Returns:
      The secret value decoded as a UTF-8 string.

    Raises:
      ValueError: If no GCP project can be resolved for the secret.
      KeyError: If the secret is not found in the specified scope.
    """
    return self.getBytes(scope, key).decode('utf-8')

  # noinspection PyPep8Naming
  # pylint: disable=invalid-name
  def getBytes(self, scope: str, key: str) -> bytes:
    """Gets the raw bytes value of a secret from Google Cloud Secret Manager.

    Replicates Databricks dbutils.secrets.getBytes.

    Args:
      scope: The secret scope name or GCP project ID.
      key: The secret key / name, optionally with version.

    Returns:
      The secret value as raw bytes.

    Raises:
      ValueError: If no GCP project can be resolved for the secret.
      KeyError: If the secret is not found in the specified scope.
    """
    secret_key, version = _parse_key_and_version(key)
    candidates = self._candidate_resource_names(scope, secret_key, version)

    if not candidates:
      raise ValueError(
          f"Cannot resolve secret '{key}' in scope '{scope}': no GCP project"
          ' configured and scope is not a valid project.'
      )

    last_exception: exceptions.GoogleAPICallError | None = None
    client = self._get_client()
    for resource_name in candidates:
      try:
        response = client.access_secret_version(request={'name': resource_name})
        return response.payload.data
      except (exceptions.NotFound, exceptions.PermissionDenied) as e:
        last_exception = e
        logging.debug(
            'Cannot access secret at %s (%r), trying next candidate...',
            resource_name,
            e,
        )
      except exceptions.GoogleAPICallError as e:
        last_exception = e
        logging.warning(
            'Error accessing secret version %s: %r', resource_name, e
        )

    raise KeyError(
        f"Secret '{key}' not found in scope '{scope}'."
    ) from last_exception

  # pylint: enable=invalid-name

  def list(self, scope: str) -> list[SecretMetadata]:
    """Lists secret metadata within a scope.

    Replicates Databricks dbutils.secrets.list.

    Args:
      scope: The secret scope name or GCP project ID.

    Returns:
      A list of SecretMetadata objects with the secret keys.

    Raises:
      ValueError: If no GCP project is configured to list secrets.
      exceptions.GoogleAPICallError: If listing secrets fails and no mapped
        secrets are configured for the scope.
    """
    scope_mapping: SecretMapping | None = self._secret_mappings.get_mapping(
        scope, ''
    )
    project: str = self._resolve_project(scope, scope_mapping)
    if not project:
      raise ValueError('No GCP project configured to list secrets.')

    results_by_key: dict[str, SecretMetadata] = {
        mapping.key: SecretMetadata(key=mapping.key)
        for mapping in self._secret_mappings.secret_mappings
        if mapping.scope == scope and mapping.key
    }

    prefixes: tuple[str, ...] = ()
    if scope:
      if scope_mapping and scope_mapping.gcp_secret_id:
        prefixes = (scope_mapping.gcp_secret_id, f'{scope}_', f'{scope}-')
      else:
        prefixes = (f'{scope}_', f'{scope}-')

    try:
      secrets_pager = self._get_client().list_secrets(
          request={'parent': f'projects/{project}'}
      )
      for secret in secrets_pager:
        secret_id = secret.name.split('/')[-1]
        extracted_key = _extract_secret_key(secret_id, scope, project, prefixes)
        if extracted_key:
          results_by_key.setdefault(
              extracted_key, SecretMetadata(key=extracted_key)
          )
    except exceptions.GoogleAPICallError as e:
      logging.warning('Failed to list secrets in project %s: %r', project, e)
      if not results_by_key:
        raise

    return list(results_by_key.values())
