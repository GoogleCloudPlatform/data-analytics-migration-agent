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

"""Pydantic models for the files the dumper writes.

The `databricks-account.json` models below started as a verbatim copy of
`databricks_migration/scripts/metadata_files_definitions.py`, which other
tools also consume. They now diverge deliberately, in ways chosen to stay
readable by that copy:

* `WorkspaceInfo.hiveMetastore` is new. `WorkspaceInfo` does not set
  `extra="allow"`, and pydantic v2 defaults to `extra="ignore"`, so the
  other consumer drops it silently rather than failing. When the workspace
  has no Hive Metastore the key is omitted rather than written as null.
* `WorkspaceInfo.httpPath` is gone. It is optional there, and no code in
  this repository reads it, so omitting it changes nothing downstream.
* `WorkspaceInfo.sqlWarehouses` is gone, and with it `SQLWarehouseInfo`.
  It recorded an observation, not a decision, and its `state` field was
  stale as soon as it was written; see `warehouses.py`. It defaults to an
  empty dict in the other copy, so omitting it still validates there. A
  `sqlWarehouses` key left over in an older file is ignored, not rejected.

`DumperMetadata` is new and dumper-owned. It is written as
`dumper-metadata.json` at levels of the output tree whose directory name is not
a durable identifier.
"""

from __future__ import annotations

import datetime
import json
import pathlib
from typing import Literal

import pydantic

from . import bundle
from . import errors
from . import warehouses

_LEGACY_WORKSPACE_KEYS: tuple[str, ...] = (
    "httpPath",
    "http_path",
    "sqlWarehouses",
    "sql_warehouses",
)


# --- databricks-account.json (schema frozen, do not change) -----------------


class Catalog(pydantic.BaseModel):
  """Represents a Unity Catalog catalog, owned by a metastore."""

  model_config = pydantic.ConfigDict(extra="allow")


class Metastore(pydantic.BaseModel):
  """Represents a Databricks Metastore containing catalogs."""

  model_config = pydantic.ConfigDict(extra="forbid")

  catalogs: dict[str, Catalog] = pydantic.Field(default_factory=dict)

  @pydantic.model_validator(mode="after")
  def _validate_catalog_names(self) -> Metastore:
    for name in self.catalogs:
      if not name or not name.strip():
        raise ValueError("catalog name must not be empty")
    return self


class HiveMetastoreInfo(pydantic.BaseModel):
  """The legacy Hive Metastore catalog belonging to one workspace.

  It sits here rather than under `metastores` because it is workspace-local:
  it is not owned by a Unity Catalog metastore, it is not shared between
  workspaces, and it is not "linked" to anything. Two workspaces on the same
  metastore have two unrelated Hive Metastores.

  No API reports it. It is absent from `/api/2.1/unity-catalog/catalogs`
  even with `include_browse`, and asking for it by name answers "does not
  exist" in workspaces where it demonstrably holds tables. Discovery
  therefore writes this block from knowledge, and **deleting the block is
  how you opt a workspace out**.
  """

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")

  name: str = "hive_metastore"
  # Defaults to "auto": the dumper picks a warehouse, preferring a running
  # one. Replace it with a warehouse ID to pin the choice. It is spelled out
  # rather than left null because a null reads as "unset, and who knows what
  # happens"; "auto" states the behaviour. Warehouse IDs are workspace-scoped,
  # which is why the field lives per workspace -- one global --warehouse flag
  # cannot name the right warehouse for every one of them.
  dump_warehouse_id: str | None = pydantic.Field(
      warehouses.AUTO,
      validation_alias=pydantic.AliasChoices(
          "dumpWarehouseId", "dump_warehouse_id"
      ),
      serialization_alias="dumpWarehouseId",
  )

  @pydantic.model_validator(mode="after")
  def _validate_non_empty(self) -> HiveMetastoreInfo:
    if not self.name or not self.name.strip():
      raise ValueError("hiveMetastore.name must not be empty")
    return self


class WorkspaceInfo(pydantic.BaseModel):
  """Represents information about a Databricks Workspace.

  `linkedCatalogs` holds only Unity Catalog catalogs, which really are
  linked: they live in a metastore the workspace is attached to and can be
  shared with other workspaces. The workspace's own Hive Metastore is a
  different kind of thing and gets its own `hiveMetastore` block.

  The file records decisions, not observations. It deliberately carries
  neither a workspace-level `httpPath` nor a `sqlWarehouses` listing: both
  described the workspace's warehouses as they happened to be at discovery
  time, and both were read by nobody. The dumper reads the live listing
  when it needs one. What survives here is the operator's choice,
  `hiveMetastore.dumpWarehouseId`, which says which warehouse they are
  willing to spend Hive Metastore time on.
  """

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")

  host: str
  linked_catalogs: dict[str, list[str]] = pydantic.Field(
      default_factory=dict,
      validation_alias=pydantic.AliasChoices(
          "linkedCatalogs", "linked_catalogs"
      ),
      serialization_alias="linkedCatalogs",
  )
  hive_metastore: HiveMetastoreInfo | None = pydantic.Field(
      None,
      validation_alias=pydantic.AliasChoices("hiveMetastore", "hive_metastore"),
      serialization_alias="hiveMetastore",
  )

  @pydantic.model_validator(mode="before")
  @classmethod
  def _strip_legacy_keys(cls, data: object) -> object:
    if isinstance(data, dict):
      return {k: v for k, v in data.items() if k not in _LEGACY_WORKSPACE_KEYS}
    return data

  @pydantic.model_validator(mode="after")
  def _validate_workspace_fields(self) -> WorkspaceInfo:
    if not self.host or not self.host.strip():
      raise ValueError("workspace host must not be empty")
    for metastore_id, catalog_names in self.linked_catalogs.items():
      if not metastore_id or not metastore_id.strip():
        raise ValueError("linkedCatalogs metastore ID must not be empty")
      for cat_name in catalog_names:
        if not cat_name or not cat_name.strip():
          raise ValueError("linkedCatalogs catalog name must not be empty")
    return self

  @pydantic.model_serializer(mode="wrap")
  def _omit_absent_hive_metastore(
      self, handler: pydantic.SerializerFunctionWrapHandler
  ) -> dict[str, object]:
    """Drops `hiveMetastore` entirely when the workspace has none.

    `"hiveMetastore": null` is worse than silence here. The block is both a
    statement that a Hive Metastore exists and the place to configure it, so
    a null one says "there is a Hive Metastore, and it is nothing" -- when
    what happened is that the workspace has none. Absence says that plainly,
    and matches the opt-out, which is to delete the block.

    This is deliberately narrower than `exclude_none`: `dumpWarehouseId` is
    never null now, but other fields may be, and their nulls are meaningful.

    Args:
      handler: Pydantic's default serializer for this model.

    Returns:
      The serialised workspace, without the key if there is nothing to say.
    """
    data = handler(self)
    if self.hive_metastore is None:
      data.pop("hiveMetastore", None)
      data.pop("hive_metastore", None)
    return data


class Region(pydantic.BaseModel):
  """Represents a Databricks Region containing metastores and workspaces."""

  model_config = pydantic.ConfigDict(extra="forbid")

  metastores: dict[str, Metastore] = pydantic.Field(default_factory=dict)
  workspaces: dict[str, WorkspaceInfo] = pydantic.Field(default_factory=dict)

  @pydantic.model_validator(mode="after")
  def _validate_region_keys(self) -> Region:
    for ms_id in self.metastores:
      if not ms_id or not ms_id.strip():
        raise ValueError("metastore ID must not be empty")
    for ws_name in self.workspaces:
      if not ws_name or not ws_name.strip():
        raise ValueError("workspace name must not be empty")
    return self


class Account(pydantic.RootModel):
  """Represents the root Databricks Account structure.

  Keyed directly by region name. There is no room here for the account ID,
  which is why `DumperMetadata` exists.
  """

  root: dict[str, Region]

  @pydantic.model_validator(mode="after")
  def _validate_account_regions(self) -> Account:
    for region_name in self.root:
      if not region_name or not region_name.strip():
        raise ValueError("region name must not be empty")
    return self

  def workspace(self, region: str, workspace: str) -> WorkspaceInfo | None:
    """Returns the `WorkspaceInfo` for `(region, workspace)`, if present."""
    region_model = self.root.get(region)
    return region_model.workspaces.get(workspace) if region_model else None


def load_account_file(path: pathlib.Path) -> Account:
  """Reads and strongly validates `databricks-account.json`.

  Args:
    path: Path to the account structure file.

  Returns:
    The validated Account model.

  Raises:
    errors.ConfigError: If the file cannot be read, contains invalid JSON
      syntax, or violates the account structure schema.
  """
  try:
    raw_text = bundle.win_long_path(path).read_text(encoding="utf-8-sig")
  except OSError as e:
    raise errors.ConfigError(
        f"Could not read account structure file {path}: {e}"
    ) from e

  try:
    data = json.loads(raw_text)
  except json.JSONDecodeError as e:
    raise errors.ConfigError(
        f"Invalid JSON syntax in account structure file {path}"
        f" (line {e.lineno}, column {e.colno}): {e.msg}"
    ) from e

  try:
    return Account.model_validate(data)
  except pydantic.ValidationError as e:
    details = []
    for err in e.errors():
      loc = ".".join(str(part) for part in err["loc"]) or "<root>"
      details.append(f"  - {loc}: {err['msg']}")
    formatted = "\n".join(details)
    raise errors.ConfigError(
        f"Invalid account structure in {path}:\n{formatted}"
    ) from e


# --- dumper-metadata.json (dumper-owned, additive) --------------------------

MetadataKind = Literal["account", "workspace"]


class DumperMetadata(pydantic.BaseModel):
  """Durable identity and provenance for one level of the output tree.

  Written only where the directory name is not itself a durable identifier.
  Catalogs and schemas no longer get directories -- they are records inside a
  `metadata/` bundle -- so only accounts and workspaces are described here.
  """

  model_config = pydantic.ConfigDict(populate_by_name=True)

  kind: MetadataKind
  id: str
  name: str | None = None
  host: str | None = None
  profile: str | None = None
  # A short, non-secret identifier for the authenticating principal -- the
  # leading digits of a service principal's application id. `profile` alone
  # stopped identifying the reader once one account-level service principal
  # could cover every workspace: several workspaces then share a profile name
  # while being read as the same principal, and the question worth answering
  # later is which principal, not which INI section.
  principal: str | None = None
  region: str | None = None
  account_id: str | None = pydantic.Field(
      None,
      validation_alias=pydantic.AliasChoices("accountId", "account_id"),
      serialization_alias="accountId",
  )
  dumped_at: str = pydantic.Field(
      validation_alias=pydantic.AliasChoices("dumpedAt", "dumped_at"),
      serialization_alias="dumpedAt",
  )
  dumper_version: str = pydantic.Field(
      validation_alias=pydantic.AliasChoices("dumperVersion", "dumper_version"),
      serialization_alias="dumperVersion",
  )
  scopes: list[str] = pydantic.Field(default_factory=list)
  partial: bool = False
  notes: list[str] = pydantic.Field(default_factory=list)


def utc_now_iso() -> str:
  """Returns the current UTC time as a second-precision ISO 8601 string."""
  return (
      datetime.datetime.now(datetime.timezone.utc)
      .replace(microsecond=0)
      .isoformat()
      .replace("+00:00", "Z")
  )
