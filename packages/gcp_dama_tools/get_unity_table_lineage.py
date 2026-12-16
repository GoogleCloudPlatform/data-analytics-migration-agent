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

"""Prints a table's lineage from the code lineage graph of a dbx-dump account.

The graph (`<account_dir>/lineage/`) is built or refreshed first, offline. The
table may be a Unity Catalog `catalog.schema.table`, a Hive Metastore
`[hive_metastore.]db.table` or a storage path (`[path:]<uri>`).
"""

from __future__ import annotations

import argparse
from collections.abc import Mapping, MutableMapping, Sequence
import dataclasses
import json
import os
import pathlib
import posixpath
import sys
from typing import Any, TypedDict

import pydantic

from . import environments_config
from . import environments_utils

_HIVE_METASTORE = "hive_metastore"
_NOTEBOOK_SUFFIXES = frozenset({".py", ".sql", ".scala", ".r", ".ipynb"})


def _extract_workspace_mappings(
    region: str, workspace: str, objects: Mapping[str, Any]
) -> Mapping[str, Mapping[str, str]]:
  """Extracts notebook mappings from a single workspace."""
  mappings = {}
  for obj_id, info in objects.items():
    if isinstance(info, Mapping):
      mappings[obj_id] = {
          "path": info.get("path", ""),
          "workspace": workspace,
          "region": region,
      }
  return mappings


class ProcessedNotebook(TypedDict, total=False):
  """Processed notebook information with resolved paths."""

  id: str
  path: str | None
  workspace: str | None
  region: str | None


class ProcessedEntity(TypedDict, total=False):
  """Processed entity information."""

  table: str | None
  notebooks: Sequence[ProcessedNotebook]


class LineageCompilationResult(TypedDict):
  """Compiled lineage result."""

  table_name: str
  upstreams: Sequence[ProcessedEntity]
  downstreams: Sequence[ProcessedEntity]


def load_notebook_mappings(
    objects_file: str | os.PathLike[str],
) -> Mapping[str, Mapping[str, str]]:
  """Loads central notebook ID mappings from workspace-objects.json.

  Args:
      objects_file: Path to the workspace-objects.json file.

  Returns:
      A dictionary mapping notebook IDs to their info.
  """
  objects_path = pathlib.Path(objects_file)
  if not objects_path.exists():
    print(
        f"WARNING: workspace-objects.json not found at {objects_path}",
        file=sys.stderr,
    )
    return {}

  try:
    with objects_path.open("r") as f:
      data: Mapping[str, Any] = json.load(f)
  except (OSError, json.JSONDecodeError) as e:
    print(
        f"ERROR: Failed to load workspace-objects.json: {e!r}", file=sys.stderr
    )
    return {}

  flat_mappings: MutableMapping[str, Mapping[str, str]] = {}
  for region, workspaces in data.items():
    if not isinstance(workspaces, Mapping):
      continue
    for workspace, objects in workspaces.items():
      if isinstance(objects, Mapping):
        flat_mappings.update(
            _extract_workspace_mappings(region, workspace, objects)
        )
  return flat_mappings


def _normalize_notebook_path(path: str) -> str:
  """Returns `path` without a leading `/Workspace` prefix."""
  return (
      path.removeprefix("/Workspace")
      if path.startswith("/Workspace/")
      else path
  )


def _notebook_stem(normalized_path: str) -> str:
  """Returns `normalized_path` without a notebook suffix, or itself."""
  stem, suffix = posixpath.splitext(normalized_path)
  return stem if suffix.lower() in _NOTEBOOK_SUFFIXES else normalized_path


@dataclasses.dataclass(frozen=True)
class _NotebookIndex:
  """Per-workspace exact and unambiguous-stem notebook lookup."""

  exact: Mapping[tuple[str | None, str], ProcessedNotebook]
  by_stem: Mapping[tuple[str | None, str], ProcessedNotebook | None]

  def resolve(self, workspace_id: str | None, path: str) -> ProcessedNotebook:
    """Resolves `(workspace_id, path)` by exact path, else unambiguous stem."""
    norm = _normalize_notebook_path(path)
    if (matched := self.exact.get((workspace_id, norm))) is not None:
      return matched
    stem = _notebook_stem(norm)
    if (matched := self.by_stem.get((workspace_id, stem))) is not None:
      return matched
    return {"path": path}


def _build_notebook_index(
    objects_paths: Sequence[pathlib.Path],
    workspace_ids: Mapping[tuple[str, str], str],
) -> _NotebookIndex:
  """Indexes `workspace-objects.json` files by workspace ID and path."""
  exact: dict[tuple[str | None, str], ProcessedNotebook] = {}
  for objects_path in objects_paths:
    for nb_id, info in load_notebook_mappings(objects_path).items():
      ws_key = (info["region"], info["workspace"])
      ws_id = workspace_ids.get(ws_key, info["workspace"])
      norm = _normalize_notebook_path(info["path"])
      exact[(ws_id, norm)] = {
          "id": nb_id,
          "path": info["path"],
          "workspace": info["workspace"],
          "region": info["region"],
      }
  by_stem: dict[tuple[str | None, str], ProcessedNotebook | None] = {}
  for (ws_id, norm), notebook in exact.items():
    stem_key = (ws_id, _notebook_stem(norm))
    by_stem[stem_key] = None if stem_key in by_stem else notebook
  return _NotebookIndex(exact=exact, by_stem=by_stem)


def _find_table(
    tables: Mapping[str, environments_utils.LineageTable],
    table: str,
    workspace_id: str | None,
) -> str | None:
  """Returns the key of the graph table that `table` names, or None.

  Args:
    tables: The `tables` of `lineage_graph.json`.
    table: A `catalog.schema.table` (2-part and `spark_catalog` names are
      `hive_metastore` ones; case and backquotes are ignored, as in the graph),
      or a `[path:]<uri>`.
    workspace_id: The selected workspace: Hive Metastore tables of other
      workspaces do not match.

  Raises:
    ValueError: If several tables match.
  """
  name = table.removeprefix("path:").strip()
  if ":/" in name:  # A storage URI; the graph drops its trailing slash.
    qualified = name.rstrip("/")
  else:
    parts = [part.strip().replace("`", "").lower() for part in name.split(".")]
    if len(parts) == 2:
      parts.insert(0, _HIVE_METASTORE)
    elif parts[0] == "spark_catalog":
      parts[0] = _HIVE_METASTORE
    qualified = ".".join(parts)
  matches = sorted(
      key
      for key, entry in tables.items()
      if environments_utils.lineage_table_name(entry) == qualified
  )
  if workspace_id is not None:
    builtin = f"builtin:{workspace_id}"
    matches = [
        key
        for key in matches
        if not (tables[key]["metastore_key"] or "").startswith("builtin:")
        or tables[key]["metastore_key"] == builtin
    ]
  if len(matches) > 1:
    raise ValueError(
        f"{table!r} matches the tables {matches}; pass --workspace-name"
    )
  return matches[0] if matches else None


def _compile_graph_lineage(
    graph: environments_utils.LineageGraph,
    table: str,
    workspace_id: str | None,
    notebooks: _NotebookIndex,
) -> LineageCompilationResult:
  """Projects a table of `lineage_graph.json` onto the API's result.

  The notebooks of a linked table are the writers on the downstream side of
  the link: `table`'s writers for an upstream table, and the downstream
  table's writers for a downstream one.

  Args:
    graph: The `lineage_graph.json` contents.
    table: The table name from the command line.
    workspace_id: The selected workspace, to tell apart Hive Metastore tables.
    notebooks: Per-workspace notebook index.

  Returns:
    The lineage; empty if the graph has no lineage for `table`.
  """
  tables = graph["tables"]
  key = _find_table(tables, table, workspace_id)
  if key is None:
    print(f"WARNING: No lineage found for {table}", file=sys.stderr)
    return {"table_name": table, "upstreams": [], "downstreams": []}

  def entity(linked: str, written: str) -> ProcessedEntity:
    writers = list(
        dict.fromkeys(
            (writer["workspace_id"], path)
            for writer in tables[written]["writers"]
            if (path := writer["notebook_path"])
        )
    )
    processed: ProcessedEntity = {
        "table": environments_utils.lineage_table_name(tables[linked])
    }
    if writers:
      processed["notebooks"] = [
          notebooks.resolve(ws_id, path) for ws_id, path in writers
      ]
    return processed

  entry = tables[key]
  return {
      "table_name": table,
      "upstreams": [
          entity(link["table"], key) for link in entry["upstream_tables"]
      ],
      "downstreams": [
          entity(link["table"], link["table"])
          for link in entry["downstream_tables"]
      ],
  }


def _parse_args() -> argparse.Namespace:
  """Parses command line arguments."""
  parser = argparse.ArgumentParser(description="Print table lineage.")
  parser.add_argument(
      "--account-file",
      type=str,
      help="Path to databricks-account.json file.",
  )
  parser.add_argument(
      "--environment",
      type=str,
      help="Target environment (e.g. production)",
  )
  parser.add_argument(
      "--objects-file",
      type=str,
      help=(
          "Path to workspace-objects.json file (defaults to"
          " workspace-objects.json in the workspace directory)."
      ),
  )
  parser.add_argument(
      "--profile",
      type=str,
      help="Databricks CLI profile whose host selects the workspace.",
  )
  parser.add_argument(
      "--workspace-name",
      type=str,
      help="Workspace name as defined in databricks-account.json.",
  )
  parser.add_argument(
      "--table",
      type=str,
      required=True,
      help=(
          "Table (catalog.schema.table, [hive_metastore.]db.table) or storage"
          " path ([path:]<uri>)."
      ),
  )
  return parser.parse_args()


def main() -> None:
  args = _parse_args()

  try:
    if args.account_file:
      account_path = pathlib.Path(args.account_file)
    else:
      env_root = environments_config.resolve_system_root(
          ".", args.environment, technology="databricks"
      )
      account_path = env_root / "databricks-account.json"
    account_path = account_path.resolve()
    workspace_id: str | None = None
    if args.profile or args.workspace_name:
      region, ws_name = environments_utils.detect_workspace(
          str(account_path), args.profile, args.workspace_name
      )
      workspace_id = environments_utils.dumped_workspace_id(
          account_path, region, ws_name
      )
    graph = environments_utils.load_lineage_graph(account_path)
    if args.objects_file:
      objects_paths = [pathlib.Path(args.objects_file)]
    else:
      objects_paths = sorted(
          account_path.parent.glob("*/workspaces/*/workspace-objects.json")
      )
    notebooks = _build_notebook_index(
        objects_paths, environments_utils.dumped_workspace_ids(account_path)
    )
    result = _compile_graph_lineage(graph, args.table, workspace_id, notebooks)
  except (
      FileNotFoundError,
      environments_config.ConfigError,
      pydantic.ValidationError,
      ValueError,
  ) as e:
    print(f"ERROR: {e!r}", file=sys.stderr)
    sys.exit(1)

  print(json.dumps(result, indent=2))


def entrypoint() -> None:
  """Entrypoint for the CLI."""
  main()


if __name__ == "__main__":
  entrypoint()
