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

"""Pydantic metadata definitions for Databricks account structures."""

from __future__ import annotations

from typing import Literal

import pydantic


# Account metadata definitions (databricks-account.json)
class Catalog(pydantic.BaseModel):
  """Represents a Databricks Catalog."""

  model_config = pydantic.ConfigDict(extra="allow")


class Metastore(pydantic.BaseModel):
  """Represents a Databricks Metastore containing catalogs."""

  catalogs: dict[str, Catalog] = pydantic.Field(default_factory=dict)


class HiveMetastoreInfo(pydantic.BaseModel):
  """Represents the workspace-local Hive Metastore configuration."""

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")

  name: str = "hive_metastore"
  dump_warehouse_id: str | None = pydantic.Field(
      default="auto", alias="dumpWarehouseId"
  )


class WorkspaceInfo(pydantic.BaseModel):
  """Represents information about a Databricks Workspace."""

  model_config = pydantic.ConfigDict(populate_by_name=True)

  host: str
  linked_catalogs: dict[str, list[str]] = pydantic.Field(
      default_factory=dict, alias="linkedCatalogs"
  )
  hive_metastore: HiveMetastoreInfo | None = pydantic.Field(
      default=None, alias="hiveMetastore"
  )


class Region(pydantic.BaseModel):
  """Represents a Databricks Region containing metastores and workspaces."""

  metastores: dict[str, Metastore] = pydantic.Field(default_factory=dict)
  workspaces: dict[str, WorkspaceInfo] = pydantic.Field(default_factory=dict)


class Account(pydantic.RootModel):
  """Represents the root Databricks Account structure."""

  root: dict[str, Region]


# Workspace mappings metadata definitions (workspaces-migration.json)
class MappingSource(pydantic.BaseModel):
  """Represents the source of a workspace mapping."""

  region: str
  name: str
  path: str = "/"


class MappingGitSources(pydantic.BaseModel):
  """Represents Git sources for mapping."""

  type: Literal["GIT"]
  local_path: str = pydantic.Field(..., alias="localPath")


class MappingDeployment(pydantic.BaseModel):
  """Represents deployment destination for mapping."""

  type: Literal["GCS"]
  bucket_name: str = pydantic.Field(..., alias="bucketName")
  remote_path: str = pydantic.Field(..., alias="remotePath")


class MappingDestination(pydantic.BaseModel):
  """Represents the destination of a workspace mapping."""

  sources: MappingGitSources
  deployment: MappingDeployment


class WorkspaceMapping(pydantic.BaseModel):
  """Represents a single workspace mapping."""

  source: MappingSource
  destination: MappingDestination


class DatabricksWorkspacesMappings(pydantic.BaseModel):
  """Represents a list of workspace mappings."""

  databricks_workspaces_mappings: list[WorkspaceMapping] = pydantic.Field(
      ..., alias="databricksWorkspacesMappings"
  )
