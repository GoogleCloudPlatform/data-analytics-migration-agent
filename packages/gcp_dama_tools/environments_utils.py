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

"""Utilities for detecting Databricks workspaces in databricks-account.json."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import json
import logging
import os
import pathlib
import subprocess
from typing import Any, TypedDict, cast

import pydantic

from . import metadata_files_definitions


def get_profile_host(profile: str) -> str | None:
  """Gets the host URL for a Databricks CLI profile.

  Args:
    profile: The name of the profile.

  Returns:
    The host URL, or None if not found or on error.
  """
  try:
    output = subprocess.check_output(
        ['databricks', 'auth', 'profiles', '-o', 'json'], text=True
    )
    profiles = json.loads(output).get('profiles', [])
    for p in profiles:
      if p.get('name') == profile:
        return p.get('host')
  except (subprocess.CalledProcessError, json.JSONDecodeError, OSError) as e:
    logging.debug('Failed to get profile host for %s: %r', profile, e)
  return None


def _find_workspace_in_region(
    region_workspaces: Mapping[str, Any],
    profile: str | None,
    profile_host: str | None,
    workspace_name: str | None,
) -> str | None:
  """Finds a matching workspace name in a region's workspaces.

  Args:
    region_workspaces: Mapping of workspace names to their data in a region.
    profile: Databricks CLI profile name.
    profile_host: Host URL associated with the profile.
    workspace_name: Optional explicit workspace name to find.

  Returns:
    The matching workspace name, or None if not found.
  """
  if workspace_name:
    return workspace_name if workspace_name in region_workspaces else None

  if profile_host:
    for name, ws_data in region_workspaces.items():
      ws_host = ws_data.get('host', '')
      if ws_host and ws_host.rstrip('/') == profile_host.rstrip('/'):
        return name

  if profile in region_workspaces:
    return profile

  return None


def detect_workspace(
    account_file: str, profile: str | None, workspace_name: str | None = None
) -> tuple[str, str]:
  """Detects the workspace and region matching the profile in databricks-account.json.

  Args:
      account_file: Path to databricks-account.json file.
      profile: Databricks CLI profile name, if any.
      workspace_name: Optional workspace name to match.

  Returns:
      A tuple containing (region, workspace_name).

  Raises:
      FileNotFoundError: If account_file does not exist.
      ValueError: If validation fails or workspace is not found.
  """
  if not os.path.exists(account_file):
    raise FileNotFoundError(
        f'databricks-account.json not found at {account_file}'
    )

  try:
    with open(account_file, 'r', encoding='utf-8') as f:
      account_data = json.load(f)
    metadata_files_definitions.Account.model_validate(account_data)
  except (OSError, json.JSONDecodeError, pydantic.ValidationError) as e:
    raise ValueError('Failed to validate databricks-account.json') from e

  profile_host = get_profile_host(profile) if profile else None

  for region, data in account_data.items():
    workspaces = data.get('workspaces', {})
    matched_name = _find_workspace_in_region(
        workspaces, profile, profile_host, workspace_name
    )
    if matched_name:
      return region, matched_name

  match_type = (
      f'name ({workspace_name})' if workspace_name else f'profile ({profile})'
  )
  raise ValueError(
      f'Workspace matching {match_type} not found in databricks-account.json'
  )


def _read_dumped_workspaces(
    ws_root: pathlib.Path,
) -> dict[str, tuple[pathlib.Path, str]]:
  """Maps workspace display names under `ws_root` to `(ws_dir, ws_id)`."""
  workspaces: dict[str, tuple[pathlib.Path, str]] = {}
  for path in sorted(ws_root.glob('*/dumper-metadata.json')):
    try:
      data = json.loads(path.read_text(encoding='utf-8'))
      ws_id = str(data['id'])
      raw_name = data.get('name')
    except (OSError, ValueError, KeyError, TypeError) as e:
      raise ValueError(
          f'Cannot read the workspace id from {path}: {e!r}'
      ) from e
    name = (
        raw_name if isinstance(raw_name, str) and raw_name else path.parent.name
    )
    workspaces[name] = (path.parent, ws_id)
  return workspaces


def resolve_dumped_workspace(
    account_file: pathlib.Path, region: str, workspace_name: str
) -> tuple[pathlib.Path, str]:
  """Returns `(workspace_dir, workspace_id)` from `dumper-metadata.json`."""
  ws_root = account_file.parent / region / 'workspaces'
  resolved = _read_dumped_workspaces(ws_root).get(workspace_name)
  if resolved is None:
    raise ValueError(
        f'Cannot read the workspace id for {workspace_name!r} in {ws_root}'
    )
  return resolved


def dumped_workspace_id(
    account_file: pathlib.Path, region: str, workspace_name: str
) -> str:
  """Returns the ID in a dumped workspace's `dumper-metadata.json`."""
  return resolve_dumped_workspace(account_file, region, workspace_name)[1]


def dumped_workspace_ids(
    account_file: pathlib.Path,
) -> dict[tuple[str, str], str]:
  """Returns `(region, workspace_name) -> workspace_id` across regions."""
  ids_by_workspace: dict[tuple[str, str], str] = {}
  for ws_root in sorted(account_file.parent.glob('*/workspaces')):
    for name, (_, ws_id) in _read_dumped_workspaces(ws_root).items():
      ids_by_workspace[(ws_root.parent.name, name)] = ws_id
  return ids_by_workspace


class LineageWriter(TypedDict):
  """A writer of a `lineage_graph.json` table (only the fields read here)."""

  workspace_id: str | None
  notebook_path: str | None


class LineageLink(TypedDict):
  """An upstream or downstream link of a `lineage_graph.json` table."""

  table: str


class LineageTable(TypedDict):
  """A table of `lineage_graph.json` (only the fields read here)."""

  catalog: str | None
  schema: str | None
  table: str
  dataset_id: str
  metastore_key: str | None
  upstream_tables: Sequence[LineageLink]
  downstream_tables: Sequence[LineageLink]
  writers: Sequence[LineageWriter]


class LineageTask(TypedDict):
  """A job task of `lineage_graph.json`."""

  notebook_path: str | None
  reads: Sequence[str]
  writes: Sequence[str]


class LineageJob(TypedDict):
  """A job of `lineage_graph.json` (only the fields read here)."""

  workspace_id: str | None
  tasks: Mapping[str, LineageTask]


class LineageGraph(TypedDict):
  """`lineage_graph.json` of `code_lineage` (only the fields read here)."""

  tables: Mapping[str, LineageTable]
  jobs: Mapping[str, LineageJob]


def load_lineage_graph(account_file: pathlib.Path) -> LineageGraph:
  """Builds or reuses an account dump's code lineage; returns its graph.

  Imports the `lineage` extra only here, so that the other CLIs and `--help`
  work without it.

  Args:
    account_file: The dump's `databricks-account.json`.

  Returns:
    The `lineage_graph.json` of the latest lineage stage.

  Raises:
    ValueError: If the dump is malformed or a lineage stage failed.
  """
  # pylint: disable=g-import-not-at-top
  if __package__ == 'gcp_dama_tools':  # The wheel bundles code_lineage.
    from .code_lineage import account_dump  # pyrefly: ignore[missing-import]
  else:  # In the source tree, code_lineage is a sibling package.
    from ..code_lineage import account_dump
  # pylint: enable=g-import-not-at-top
  graph = account_dump.load_or_ensure_lineage_graph(account_file)
  return cast(LineageGraph, graph)


def lineage_table_name(table: LineageTable) -> str:
  """Returns `catalog.schema.table` of a lineage graph table, or a path URI."""
  parts = (table['catalog'], table['schema'], table['table'])
  return '.'.join(part for part in parts if part)
