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

"""The only module that imports `databricks.sdk`.

`databricks-sdk` is imported conditionally below and re-raised with an
actionable message so static type checking and unit tests can run in
environments where `databricks-sdk` is not installed. Everything else in the
package talks to `ports.py` and is covered by hermetic tests using
`testing/fakes.py`, so running tests without the SDK installed costs no
coverage.

SDK exceptions are translated into `errors.TransientApiError` /
`errors.PermanentApiError` here, so retry policy lives in ordinary tested code
rather than being scattered around SDK error types.
"""

from __future__ import annotations

import collections
from collections.abc import Iterator
import functools
import inspect
import threading
import time
from typing import Any, Callable, TypeVar

from . import config as config_lib
from . import errors
from . import hive
from . import ports

# These imports are conditional so static type checking and unit tests can run
# in environments where `databricks-sdk` is not installed, while resolving
# normally in an installed-wheel environment. The re-raise keeps `cli.py`'s
# ImportError contract, which is how the missing dependency is reported to the
# user.
# pylint: disable=g-import-not-at-top
try:
  from databricks.sdk import AccountClient  # pyrefly: ignore[missing-import]
  from databricks.sdk import WorkspaceClient  # pyrefly: ignore[missing-import]
  from databricks.sdk.core import Config  # pyrefly: ignore[missing-import]
  from databricks.sdk.errors import DatabricksError  # pyrefly: ignore[missing-import]
  from databricks.sdk.service.sql import Disposition  # pyrefly: ignore[missing-import]
  from databricks.sdk.service.sql import Format  # pyrefly: ignore[missing-import]
  from databricks.sdk.service.workspace import ExportFormat  # pyrefly: ignore[missing-import]
except ImportError as _e:
  raise ImportError(
      "dbx_dumper.client requires databricks-sdk. Install the dbx-dumper wheel"
      " with its dependencies, or inject your own ClientFactory."
  ) from _e
# pylint: enable=g-import-not-at-top

_T = TypeVar("_T")

_JOBS_GET_PATH = "/api/2.1/jobs/get"
_LINEAGE_PATH = "/api/2.0/lineage-tracking/job-table-lineages"
_STATEMENTS_PATH = "/api/2.0/sql/statements"
_WAREHOUSES_PATH = "/api/2.0/sql/warehouses"
_ME_PATH = "/api/2.0/preview/scim/v2/Me"
_LEGACY_ACCESS_PATH = (
    "/api/2.0/settings/types/disable_legacy_access/names/default"
)

# How long the server is asked to hold the connection open before it hands back
# a statement id to poll. Short, because that wait cannot be interrupted, while
# the polling after it sleeps on the run's cancel token; most `DESCRIBE` calls
# still return within it. The API accepts 5s to 50s.
_STATEMENT_WAIT_TIMEOUT = "10s"
# How long the SDK may keep retrying one call on its own (its default is
# 300s). Its sleeps cannot be interrupted, and workspaces are dumped on worker
# threads that a Ctrl-C does not reach, so a long window delays every stop
# request made while a workspace is throttled. Kept above zero -- which the SDK
# reads as "use the default" -- so it still honours `Retry-After` and retries
# the errors only it recognises; past it, `RetryPolicy` takes over with
# backoffs a stop request can cut short.
_SDK_RETRY_TIMEOUT_S = 30
_STATEMENT_POLL_INTERVAL_S = 2.0
# A bound on polling, so a statement wedged in RUNNING fails the table rather
# than the run. Generous: a cold warehouse can take minutes to serve the first
# statement.
_STATEMENT_MAX_WAIT_S = 900.0

_STATEMENT_PENDING = frozenset({"PENDING", "RUNNING"})
_STATEMENT_SUCCEEDED = "SUCCEEDED"


def sdk_version() -> str | None:
  """Returns the installed databricks-sdk version, for the console banner."""
  try:
    import databricks.sdk.version  # pylint: disable=g-import-not-at-top  # pyrefly: ignore[missing-import]

    return databricks.sdk.version.__version__
  except (ImportError, AttributeError):
    return None


def _status_of(error: DatabricksError) -> int | None:
  """Extracts an HTTP status from an SDK error, if it carries one.

  Current SDK versions do not set one, so this is best-effort enrichment for
  the error message rather than the basis for the retry decision.

  Args:
    error: The SDK exception.

  Returns:
    The HTTP status, or None when the SDK did not record one.
  """
  for attribute in ("status_code", "http_status_code"):
    value = getattr(error, attribute, None)
    if isinstance(value, int):
      return value
  return None


def _statement_state(response: ports.JsonDict) -> str:
  """Reads `status.state` out of a statement response."""
  state = (response.get("status") or {}).get("state")
  # The SDK hands back an enum when the field is typed and a plain string
  # when it round-tripped through `as_dict`; normalise both.
  return getattr(state, "value", state) or ""


def translate(error: Exception, *, path: str | None = None) -> errors.ApiError:
  """Converts an SDK or transport error into our own error type.

  Retryability is decided by the SDK's exception class, not by an HTTP status:
  as of databricks-sdk 0.139 a `DatabricksError` carries no `status_code`
  attribute at all, so keying off the status treats *every* API failure as
  transient. That is expensive in exactly the cases that matter -- a 403 on a
  workspace, or a 404 for an endpoint the workspace does not implement, would
  each burn the full backoff budget before reporting the answer it had already
  been given.

  The decision itself lives in `errors.is_transient` so that it is covered by
  tests that run without the SDK present.

  Args:
    error: The exception raised by the SDK or the transport.
    path: API path that failed, when known.

  Returns:
    A `TransientApiError` if the call is worth retrying, else a
    `PermanentApiError`.
  """
  if isinstance(error, DatabricksError):
    status = _status_of(error)
    message = str(error) or error.__class__.__name__
    names = [cls.__name__ for cls in type(error).__mro__]
    denied = errors.is_permission_denied(names, status=status)
    if errors.is_transient(names, status=status):
      return errors.TransientApiError(message, status=status, path=path)
    return errors.PermanentApiError(
        message, status=status, path=path, denied=denied
    )
  # Note the ordering: `DatabricksError` subclasses `OSError`, so this branch
  # must stay below the one above or it would swallow every SDK error.
  if isinstance(error, (ConnectionError, TimeoutError, OSError)):
    return errors.TransientApiError(str(error), path=path)
  return errors.PermanentApiError(str(error), path=path)


def _wrap(path: str) -> Callable[[Callable[..., _T]], Callable[..., _T]]:
  """Decorator translating SDK exceptions for one API surface.

  Generator functions need their own wrapper. Calling a generator function only
  builds the generator object; the body -- and therefore every SDK call in it --
  runs later, during iteration, by which time a plain `try` around the call has
  long since exited. The listing methods here are generators precisely so that
  pagination stays lazy, so without this branch the decorator would be a no-op
  for them and raw SDK exceptions would escape untranslated past every
  `except errors.ApiError` in the package.
  """

  def decorator(fn: Callable[..., _T]) -> Callable[..., _T]:
    if inspect.isgeneratorfunction(fn):

      @functools.wraps(fn)
      def generator_wrapper(*args: Any, **kwargs: Any) -> Any:
        try:
          yield from fn(*args, **kwargs)
        except errors.ApiError:
          raise
        except Exception as e:  # pylint: disable=broad-exception-caught
          raise translate(e, path=path) from e

      return generator_wrapper  # pytype: disable=bad-return-type

    @functools.wraps(fn)
    def wrapper(*args: Any, **kwargs: Any) -> _T:
      try:
        return fn(*args, **kwargs)
      except errors.ApiError:
        raise
      except Exception as e:  # pylint: disable=broad-exception-caught
        raise translate(e, path=path) from e

    return wrapper

  return decorator


class SdkAccountClient:
  """`AccountPort` backed by `databricks.sdk.AccountClient`."""

  def __init__(self, profile: str, *, timeout_s: int):
    try:
      self._client = AccountClient(
          config=Config(
              profile=profile,
              http_timeout_seconds=timeout_s,
              retry_timeout_seconds=_SDK_RETRY_TIMEOUT_S,
              debug_headers=False,
          )
      )
    except Exception as e:  # pylint: disable=broad-exception-caught
      raise errors.ConfigError(
          f"Could not initialise account profile {profile!r}: {e}"
      ) from e

  @property
  def account_id(self) -> str:
    return self._client.config.account_id or ""

  @property
  def host(self) -> str:
    return self._client.config.host or ""

  @_wrap("/api/2.0/accounts/metastores")
  def ping(self) -> None:
    # Cheapest authenticated account-level call available.
    list(self._client.metastores.list())

  @_wrap("/api/2.0/accounts/workspaces")
  def list_workspaces(self) -> list[ports.JsonDict]:
    return [w.as_dict() for w in self._client.workspaces.list()]

  @_wrap("/api/2.0/accounts/metastores")
  def list_metastores(self) -> list[ports.JsonDict]:
    return [m.as_dict() for m in self._client.metastores.list()]

  @_wrap("/api/2.0/accounts/metastores/assignments")
  def list_metastore_assignments(self, metastore_id: str) -> list[str]:
    return [
        str(workspace_id)
        for workspace_id in self._client.metastore_assignments.list(
            metastore_id=metastore_id
        )
    ]

  def close(self) -> None:
    """Closes the underlying HTTP session if supported by the SDK."""
    _close_sdk_client(self._client)


def _close_sdk_client(sdk_client: Any) -> None:
  """Closes the underlying HTTP session on an SDK client if supported."""
  api_client = getattr(sdk_client, "api_client", None)
  for target in (api_client, getattr(api_client, "_session", None)):
    close_fn = getattr(target, "close", None)
    if callable(close_fn):
      try:
        close_fn()
        return
      except Exception:  # pylint: disable=broad-exception-caught
        pass


class SdkWorkspaceClient:
  """`WorkspacePort` backed by `databricks.sdk.WorkspaceClient`."""

  def __init__(self, credential: config_lib.Credential, *, timeout_s: int):
    """Builds a client for one workspace.

    Two constructions, because the credential has two shapes. A profile is
    handed to the SDK by name so that whatever it contains is honoured without
    this tool having to understand it. A borrowed credential is passed
    explicitly, with `auth_type` pinned: the SDK's default resolution order
    would otherwise notice an Azure CLI login or an environment variable and
    authenticate as something other than the principal preflight validated.

    Args:
      credential: Which host to address, and what to authenticate with.
      timeout_s: Per-request timeout.

    Raises:
      errors.ConfigError: If the SDK rejects the configuration.
    """
    self._credential = credential
    try:
      if credential.is_borrowed:
        config = Config(
            host=credential.host,
            client_id=credential.client_id,
            client_secret=credential.client_secret,
            auth_type="oauth-m2m",
            http_timeout_seconds=timeout_s,
            retry_timeout_seconds=_SDK_RETRY_TIMEOUT_S,
            debug_headers=False,
        )
      else:
        config = Config(
            profile=credential.profile,
            http_timeout_seconds=timeout_s,
            retry_timeout_seconds=_SDK_RETRY_TIMEOUT_S,
            debug_headers=False,
        )
      self._client = WorkspaceClient(config=config)
    except Exception as e:  # pylint: disable=broad-exception-caught
      raise errors.ConfigError(
          f"Could not initialise {credential.describe()} for"
          f" {credential.host}: {e}"
      ) from e

  @property
  def host(self) -> str:
    return self._client.config.host or ""

  @_wrap(_ME_PATH)
  def ping(self) -> None:
    self._client.current_user.me()

  @_wrap(_ME_PATH)
  def current_principal(self) -> ports.JsonDict:
    return self._client.current_user.me().as_dict()

  def admin_probe(self) -> bool | None:
    """Reports whether these credentials have workspace-admin rights.

    Probes with the "disable legacy access" setting, which is admin-only and
    free. The distinction that matters is refusal versus absence: a workspace
    that answers 404 because the setting was never configured has still told
    us the caller was allowed to ask, whereas a 403 is the missing grant
    preflight exists to report.

    Returns:
      True if allowed, False if refused, None if the answer is unknown.
    """
    try:
      self._client.api_client.do("GET", _LEGACY_ACCESS_PATH)
    except Exception as e:  # pylint: disable=broad-except
      error = translate(e, path=_LEGACY_ACCESS_PATH)
      if error.denied:
        return False
      # A 404 means the endpoint answered without objecting to the caller.
      if error.status == 404:
        return True
      return None
    return True

  @_wrap("/api/2.1/unity-catalog/current-metastore-assignment")
  def current_metastore_id(self) -> str | None:
    return self._client.metastores.current().metastore_id

  @_wrap(_ME_PATH)
  def workspace_id(self) -> str | None:
    """Returns the workspace's numeric ID, or None if unavailable."""
    raw_id = self._client.get_workspace_id()
    if raw_id is None:
      return None
    return str(raw_id).strip() or None

  def legacy_access_disabled(self) -> bool | None:
    """Reads the workspace's "disable legacy access" setting.

    Called through `api_client.do` rather than the typed
    `settings.disable_legacy_access` accessor, which does not exist in the
    older SDKs this package still supports (`databricks-sdk>=0.20.0`).

    Any failure answers None rather than raising. The caller only uses this
    to *remove* a Hive Metastore it would otherwise assume is there, so
    "could not tell" has to mean "change nothing", and a workspace where the
    setting is missing or unreadable must not lose its Hive Metastore over
    it.
    """
    try:
      response = self._client.api_client.do("GET", _LEGACY_ACCESS_PATH)
    except Exception:  # pylint: disable=broad-except
      return None
    if not isinstance(response, dict):
      return None
    setting = response.get("disable_legacy_access")
    value = setting.get("value") if isinstance(setting, dict) else None
    return value if isinstance(value, bool) else None

  @_wrap("/api/2.1/unity-catalog/catalogs")
  def list_catalog_infos(self) -> list[ports.JsonDict]:
    return [c.as_dict() for c in self._client.catalogs.list()]

  def list_catalogs(self) -> list[str]:
    return [
        name
        for catalog in self.list_catalog_infos()
        if (name := catalog.get("name"))
    ]

  @_wrap(_WAREHOUSES_PATH)
  def list_warehouses(self) -> list[ports.JsonDict]:
    return [w.as_dict() for w in self._client.warehouses.list()]

  # The three below go through `api_client.do` rather than the typed
  # `warehouses.create`/`get`/`delete`. The typed request takes SDK enum
  # classes (`CreateWarehouseRequestWarehouseType`, `EndpointTags`, ...) whose
  # names have changed across the `databricks-sdk>=0.20.0` range this package
  # supports; the REST shape has not.

  @_wrap(_WAREHOUSES_PATH)
  def create_warehouse(self, request: ports.JsonDict) -> str:
    response = self._client.api_client.do(
        "POST", _WAREHOUSES_PATH, body=request
    )
    warehouse_id = (response or {}).get("id")
    if not warehouse_id:
      raise errors.PermanentApiError(
          "warehouse create returned no id", path=_WAREHOUSES_PATH
      )
    return str(warehouse_id)

  @_wrap(_WAREHOUSES_PATH)
  def get_warehouse(self, warehouse_id: str) -> ports.JsonDict:
    return (
        self._client.api_client.do("GET", f"{_WAREHOUSES_PATH}/{warehouse_id}")
        or {}
    )

  @_wrap(_WAREHOUSES_PATH)
  def delete_warehouse(self, warehouse_id: str) -> None:
    self._client.api_client.do("DELETE", f"{_WAREHOUSES_PATH}/{warehouse_id}")

  @_wrap("/api/2.1/unity-catalog/schemas")
  def list_schema_infos(self, catalog: str) -> list[ports.JsonDict]:
    return [
        s.as_dict() for s in self._client.schemas.list(catalog_name=catalog)
    ]

  def list_schemas(self, catalog: str) -> list[str]:
    return [
        name
        for schema in self.list_schema_infos(catalog)
        if (name := schema.get("name"))
    ]

  @_wrap("/api/2.1/unity-catalog/tables")
  def list_tables(self, catalog: str, schema: str) -> Iterator[ports.JsonDict]:
    for table in self._client.tables.list(
        catalog_name=catalog, schema_name=schema
    ):
      yield table.as_dict()

  @_wrap(_STATEMENTS_PATH)
  def execute_statement(
      self,
      statement: str,
      *,
      warehouse_id: str,
      sleep: Callable[[float], None] = time.sleep,
  ) -> list[ports.JsonDict]:
    """Runs one statement to completion and returns every row it produced.

    `INLINE`/`JSON_ARRAY` keeps the result in the response body, which is what
    the row shaping in `hive` expects and avoids having to fetch external
    result chunks from cloud storage. The cost is a hard 25 MiB ceiling on the
    result set: beyond it the API aborts the statement rather than truncating
    it, so the failure is loud and is reported per statement by the caller.

    Note that "inline" is not "in one response". The statement response only
    carries the *first* chunk, so the rest are fetched by index here; a result
    well under the 25 MiB ceiling is still routinely split.

    Args:
      statement: The SQL to run.
      warehouse_id: Warehouse to run it on.
      sleep: Waits between polls while the statement is still running; an
        interruptible one lets a stop request end the wait.

    Returns:
      Rows keyed by column name.

    Raises:
      errors.TransientApiError: If the statement never reaches a terminal
        state within the polling budget.
      errors.PermanentApiError: If the statement fails or is cancelled, which
        includes exceeding the 25 MiB inline result limit.
    """
    response = self._client.statement_execution.execute_statement(
        statement=statement,
        warehouse_id=warehouse_id,
        wait_timeout=_STATEMENT_WAIT_TIMEOUT,
        disposition=Disposition.INLINE,
        format=Format.JSON_ARRAY,
    ).as_dict()

    deadline = time.monotonic() + _STATEMENT_MAX_WAIT_S
    statement_id = response.get("statement_id")
    while _statement_state(response) in _STATEMENT_PENDING:
      if not statement_id:
        break
      if time.monotonic() > deadline:
        raise errors.TransientApiError(
            f"statement {statement_id} still running after"
            f" {_STATEMENT_MAX_WAIT_S:.0f}s",
            path=_STATEMENTS_PATH,
        )
      sleep(_STATEMENT_POLL_INTERVAL_S)
      response = self._client.statement_execution.get_statement(
          statement_id
      ).as_dict()

    state = _statement_state(response)
    if state != _STATEMENT_SUCCEEDED:
      status = response.get("status") or {}
      detail = (status.get("error") or {}).get("message") or state or "unknown"
      raise errors.PermanentApiError(
          f"statement failed ({state}): {detail}", path=_STATEMENTS_PATH
      )

    return self._collect_rows(response)

  def _collect_rows(self, response: ports.JsonDict) -> list[ports.JsonDict]:
    """Gathers every chunk of a succeeded statement's result.

    Args:
      response: The terminal statement response, as returned by `as_dict()`.

    Returns:
      Rows from every chunk, in result order.

    Raises:
      errors.PermanentApiError: If the chunk indices do not advance, which
        would otherwise be an endless fetch loop.
    """
    names = hive.column_names(response)
    chunk = response.get("result") or {}
    rows = hive.chunk_rows(chunk, names)

    statement_id = response.get("statement_id")
    index = hive.next_chunk_index(chunk)
    # A result set is chunked at the server's discretion, so the only thing
    # that says where it ends is the absence of a next index.
    while index is not None:
      if not statement_id:
        # Unreachable against the real API, which only chunks a result it also
        # gave an id to. Losing rows silently is the one outcome not worth
        # risking, so say so instead.
        raise errors.PermanentApiError(
            f"result continues at chunk {index} but the response carries no"
            " statement id",
            path=_STATEMENTS_PATH,
        )
      chunk = self._client.statement_execution.get_statement_result_chunk_n(
          statement_id, index
      ).as_dict()
      rows.extend(hive.chunk_rows(chunk, names))
      following = hive.next_chunk_index(chunk)
      if following is not None and following <= index:
        raise errors.PermanentApiError(
            f"statement {statement_id} chunk {index} points back at chunk"
            f" {following}",
            path=_STATEMENTS_PATH,
        )
      index = following

    return rows

  @_wrap("/api/2.0/workspace/list")
  def list_objects(self, base_path: str) -> Iterator[ports.WorkspaceObject]:
    for item in self._client.workspace.list(base_path, recursive=True):
      object_type = item.object_type.name if item.object_type else ""
      yield ports.WorkspaceObject(
          object_id=str(item.object_id) if item.object_id is not None else None,
          object_type=object_type,
          path=item.path or "",
          modified_at=getattr(item, "modified_at", None),
          language=item.language.name if item.language else None,
      )

  @_wrap("/api/2.0/workspace/export")
  def export_object(self, path: str, *, notebook: bool) -> bytes:
    if notebook:
      with self._client.workspace.download(
          path=path, format=ExportFormat.JUPYTER
      ) as f:
        return f.read()
    with self._client.workspace.download(path=path) as f:
      return f.read()

  @_wrap("/api/2.1/jobs/list")
  def list_jobs(self) -> Iterator[ports.JsonDict]:
    # The SDK iterator follows page tokens; the original raw GET did not, and
    # silently returned only the first page.
    for job in self._client.jobs.list():
      yield job.as_dict()

  @_wrap(_JOBS_GET_PATH)
  def get_job(self, job_id: str) -> ports.JsonDict:
    return self._client.api_client.do(
        method="GET", path=_JOBS_GET_PATH, query={"job_id": job_id}
    )

  @_wrap(_LINEAGE_PATH)
  def get_job_lineage(self, job_id: str) -> ports.JsonDict:
    return self._client.api_client.do(
        method="GET", path=_LINEAGE_PATH, query={"job_id": job_id}
    )

  def close(self) -> None:
    """Closes the underlying HTTP session if supported by the SDK."""
    _close_sdk_client(self._client)


_MAX_CACHED_WORKSPACES = 128


class SdkClientFactory:
  """Creates and caches SDK-backed clients.

  Workspace clients are cached by `Credential.key` rather than by profile
  name: under a single service principal every workspace shares one profile,
  and keying on that would hand the second workspace a client pointed at the
  first one's host.
  """

  def __init__(
      self, *, timeout_s: int, max_workspaces: int = _MAX_CACHED_WORKSPACES
  ):
    self._timeout_s = timeout_s
    self._max_workspaces = max(1, max_workspaces)
    self._lock = threading.Lock()
    self._accounts: dict[str, SdkAccountClient] = {}
    self._workspaces: collections.OrderedDict[str, SdkWorkspaceClient] = (
        collections.OrderedDict()
    )

  def account(self, profile: str) -> ports.AccountPort:
    with self._lock:
      client = self._accounts.get(profile)
      if client is not None:
        return client
    created = SdkAccountClient(profile, timeout_s=self._timeout_s)
    with self._lock:
      client = self._accounts.setdefault(profile, created)
    if client is not created:
      created.close()
    return client

  def workspace(self, credential: config_lib.Credential) -> ports.WorkspacePort:
    key = credential.key
    with self._lock:
      client = self._workspaces.get(key)
      if client is not None:
        self._workspaces.move_to_end(key)
        return client
    created = SdkWorkspaceClient(credential, timeout_s=self._timeout_s)
    evicted: list[SdkWorkspaceClient] = []
    with self._lock:
      client = self._workspaces.get(key)
      if client is not None:
        self._workspaces.move_to_end(key)
        evicted.append(created)
      else:
        client = created
        self._workspaces[key] = client
        while len(self._workspaces) > self._max_workspaces:
          _, old_client = self._workspaces.popitem(last=False)
          evicted.append(old_client)
    for old_client in evicted:
      old_client.close()
    return client
