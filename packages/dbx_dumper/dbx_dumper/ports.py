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

"""Protocols describing everything the dumper needs from Databricks.

No implementation here and, critically, no `databricks.sdk` import. The real
client (`client.py`) and the test fake (`testing/fakes.py`) both satisfy these,
so every dumper is exercisable when `databricks-sdk` is not installed in the
test environment.

Raw API payloads are passed around as plain dicts in the SDK's own snake_case
shape (`as_dict()`), because the reconstruction helpers were written against
exactly that shape.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
import dataclasses
import time
from typing import Any, Protocol

from . import config

JsonDict = dict[str, Any]


@dataclasses.dataclass(frozen=True)
class WorkspaceObject:
  """A notebook, file or directory in a workspace."""

  object_id: str | None
  object_type: str
  path: str
  modified_at: int | None = None
  language: str | None = None


class AccountPort(Protocol):
  """Account-level control plane operations."""

  @property
  def account_id(self) -> str:
    ...

  @property
  def host(self) -> str:
    ...

  def ping(self) -> None:
    """Performs a cheap authenticated call; raises on failure."""

  def list_workspaces(self) -> list[JsonDict]:
    ...

  def list_metastores(self) -> list[JsonDict]:
    ...

  def list_metastore_assignments(self, metastore_id: str) -> list[str]:
    """Returns workspace IDs assigned to a metastore, as strings."""


class WorkspacePort(Protocol):
  """Workspace-level operations."""

  @property
  def host(self) -> str:
    ...

  def ping(self) -> None:
    """Performs a cheap authenticated call; raises on failure."""

  def current_principal(self) -> JsonDict:
    """Returns the identity the workspace sees for these credentials.

    Used by preflight to report *who* a workspace was read as. With one
    service principal covering an account, this is the difference between
    "authentication succeeded" and "authentication succeeded as the principal
    I meant".
    """

  def admin_probe(self) -> bool | None:
    """Reports whether the caller has workspace-admin rights.

    Returns:
      True when an admin-only read succeeded, False when it was refused, and
      None when the answer is genuinely unknown -- a transport failure, or an
      endpoint this workspace does not implement. The three are kept apart
      because only False names a missing grant.
    """

  def current_metastore_id(self) -> str | None:
    ...

  def workspace_id(self) -> str | None:
    """Returns the workspace's numeric ID, or None if unavailable."""

  def legacy_access_disabled(self) -> bool | None:
    """Reports the workspace's "disable legacy access" setting.

    True means legacy access is off, which is the one signal that says a
    workspace has no `hive_metastore`. False means it is allowed. None means
    the setting could not be read, in which case nothing has been learned.
    """

  def list_catalogs(self) -> list[str]:
    ...

  def list_catalog_infos(self) -> list[JsonDict]:
    """Returns the full catalog records, not just their names.

    The bundle writes these verbatim, so the payload cannot be reduced to
    names the way `list_catalogs` does.
    """

  def list_warehouses(self) -> list[JsonDict]:
    ...

  def create_warehouse(self, request: JsonDict) -> str:
    """Creates a SQL warehouse and returns its ID without waiting for it.

    Used only by `ephemeral`, for `--auto_create_warehouse`. Not idempotent:
    callers must not retry it blindly.

    Args:
      request: The `POST /api/2.0/sql/warehouses` body.

    Returns:
      The new warehouse's ID.
    """

  def get_warehouse(self, warehouse_id: str) -> JsonDict:
    """Returns one warehouse's current record, including `state`/`health`."""

  def delete_warehouse(self, warehouse_id: str) -> None:
    """Deletes a SQL warehouse. Only ever called on one this run created."""

  def list_schemas(self, catalog: str) -> list[str]:
    ...

  def list_schema_infos(self, catalog: str) -> list[JsonDict]:
    """Returns the full schema records for one catalog."""

  def list_tables(self, catalog: str, schema: str) -> Iterator[JsonDict]:
    ...

  def execute_statement(
      self,
      statement: str,
      *,
      warehouse_id: str,
      sleep: Callable[[float], None] = time.sleep,
  ) -> list[JsonDict]:
    """Runs SQL on a warehouse and returns the rows.

    Needed only for Hive Metastore, which the Unity Catalog REST API does not
    expose. Rows are keyed by column name, falling back to `column_<index>`
    when the response carries no manifest.

    `sleep` waits between polls of a statement that is still running. A
    caller passes an interruptible one, such as `CancelToken.sleep`, so a
    stop request does not wait for a slow statement to finish.
    """

  def list_objects(self, base_path: str) -> Iterator[WorkspaceObject]:
    """Recursively lists workspace objects under `base_path`."""

  def export_object(self, path: str, *, notebook: bool) -> bytes:
    """Exports one object; notebooks are exported as Jupyter."""

  def list_jobs(self) -> Iterator[JsonDict]:
    """Yields job summaries across all pages."""

  def get_job(self, job_id: str) -> JsonDict:
    ...

  def get_job_lineage(self, job_id: str) -> JsonDict:
    ...


class ClientFactory(Protocol):
  """Creates ports for an account profile or a resolved workspace credential.

  Accounts are still addressed by profile name: the account API is reached
  through exactly one profile, so there is nothing to resolve. Workspaces take
  a `Credential`, because the host being addressed and the profile the secrets
  came from are no longer necessarily the same thing.
  """

  def account(self, profile: str) -> AccountPort:
    ...

  def workspace(self, credential: config.Credential) -> WorkspacePort:
    ...
