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

"""Skip-if-unchanged tracking for workspace objects.

`workspace-objects.json` already recorded a `modified_at` per object; that
logic lived inline in `dump_workspace_code.py`. It is lifted here so the other
stages can reuse the same rule, and so it can be unit-tested without a client.
"""

from __future__ import annotations

import json
import pathlib
from typing import Any

from . import layout

# {region: {workspace: {object_id: {path, type, modified_at}}}}
TrackingDict = dict[str, dict[str, dict[str, dict[str, Any]]]]


class ObjectTracker:
  """Tracks which workspace objects have already been downloaded."""

  def __init__(self, data: TrackingDict, region: str, workspace: str):
    self._data = data
    self._region = region
    self._workspace = workspace
    self._objects = data.setdefault(region, {}).setdefault(workspace, {})
    self._seen_remote: set[str] = set()
    self._seen_local: set[pathlib.Path] = set()
    self._seen_local_folded: set[str] = set()

  @classmethod
  def load(
      cls, path: pathlib.Path, region: str, workspace: str
  ) -> tuple[ObjectTracker, str | None]:
    """Loads tracking state from disk.

    Args:
      path: Location of `workspace-objects.json`.
      region: Region key.
      workspace: Workspace key.

    Returns:
      A tuple of the tracker and an optional warning describing why existing
      state could not be read. A corrupt file is not fatal; it degrades to a
      full re-download.
    """
    data: TrackingDict = {}
    warning: str | None = None
    target = layout.win_long_path(path)
    if target.exists():
      try:
        data = json.loads(target.read_text(encoding="utf-8-sig"))
      except (OSError, json.JSONDecodeError, UnicodeDecodeError) as e:
        warning = f"Ignoring unreadable {path.name}: {e}"
        data = {}
    return cls(data, region, workspace), warning

  @property
  def data(self) -> TrackingDict:
    """The full tracking structure, including other regions/workspaces."""
    return self._data

  def should_download(
      self,
      *,
      object_id: str | None,
      local_path: pathlib.Path,
      modified_at: int | None,
      force: bool = False,
  ) -> bool:
    """Decides whether an object needs downloading.

    Anything unknown, changed, or missing locally is downloaded. An object with
    no `modified_at` is always downloaded, because there is no evidence it is
    unchanged.
    """
    if force or not object_id:
      return True

    stored = self._objects.get(object_id)
    if stored is None:
      return True

    stored_modified = stored.get("modified_at")
    if stored_modified is None or modified_at is None:
      return True
    if stored_modified != modified_at:
      return True

    return not layout.win_long_path(local_path).exists()

  def record(
      self,
      *,
      object_id: str | None,
      remote_path: str,
      object_type: str,
      modified_at: int | None,
      local_path: pathlib.Path,
  ) -> None:
    """Records an object as present in the workspace."""
    self._seen_remote.add(remote_path)
    self._seen_local.add(local_path)
    self._seen_local_folded.add(local_path.as_posix().lower())
    if not object_id:
      return
    entry: dict[str, Any] = {"path": remote_path, "type": object_type}
    if modified_at is not None:
      entry["modified_at"] = modified_at
    self._objects[object_id] = entry

  def prune_tracking(self) -> list[str]:
    """Drops tracked objects that no longer exist remotely.

    Returns:
      The object IDs that were removed.
    """
    removed = [
        obj_id
        for obj_id, info in self._objects.items()
        if info.get("path") not in self._seen_remote
    ]
    for obj_id in removed:
      del self._objects[obj_id]
    return removed

  def stale_local_files(self, root: pathlib.Path) -> list[pathlib.Path]:
    """Returns local files under `root` that were not seen this run."""
    long_root = layout.win_long_path(root)
    if not long_root.exists():
      return []
    stale: list[pathlib.Path] = []
    for p in sorted(long_root.rglob("*")):
      if not p.is_file():
        continue
      clean_p = root / p.relative_to(long_root)
      if (
          clean_p not in self._seen_local
          and clean_p.as_posix().lower() not in self._seen_local_folded
      ):
        stale.append(clean_p)
    return stale

  def save(self, path: pathlib.Path) -> None:
    """Writes tracking state back to disk."""
    target = layout.win_long_path(path)
    target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Atomic: a torn tracking file would make the next run fetch everything.
    layout.write_bytes_atomic(
        path, (json.dumps(self._data, indent=2) + "\n").encode("utf-8")
    )
