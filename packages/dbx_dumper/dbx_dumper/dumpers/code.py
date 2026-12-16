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

"""The `code` stage: downloads notebooks and files from a workspace.

Ported from `dump_workspace_code.py`. The download loop is now bounded-parallel
and the incremental skip logic moved to `incremental.py`.
"""

from __future__ import annotations

import concurrent.futures
import dataclasses
import pathlib
import time
from typing import ClassVar

from .. import concurrency
from .. import errors
from .. import incremental
from .. import layout as layout_lib
from .. import models
from .. import notebooks
from .. import ports
from .. import selection
from .. import version
from . import base

_NOTEBOOK = "NOTEBOOK"
_FILE = "FILE"
_IPYNB_EXT = ".ipynb"

CODE_FILE_EXTENSIONS: frozenset[str] = frozenset({
    ".py",
    ".sql",
    ".ipynb",
    ".scala",
    ".r",
    ".sh",
})


def is_code_object(obj: ports.WorkspaceObject) -> bool:
  """Returns whether a workspace object is a code file or notebook to dump."""
  if obj.object_type == _NOTEBOOK:
    return True
  if obj.object_type == _FILE:
    return pathlib.Path(obj.path).suffix.lower() in CODE_FILE_EXTENSIONS
  return False


@dataclasses.dataclass(frozen=True)
class _Target:
  """One object queued for download."""

  obj: ports.WorkspaceObject
  local_path: pathlib.Path
  remote_path: str


def local_path_for(
    code_dir: pathlib.Path, obj: ports.WorkspaceObject
) -> tuple[pathlib.Path, str]:
  """Maps a workspace object to its local path and tracked remote path.

  Notebooks are exported as Jupyter and therefore gain an `.ipynb` suffix, both
  on disk and in the tracking file, matching the original behaviour.

  Args:
    code_dir: Root of the workspace's local `code/` tree.
    obj: The remote object being placed.

  Returns:
    A tuple of the local file path and the remote path to record in
    `workspace-objects.json`.

  Raises:
    ValueError: If the path contains traversal segments or is invalid.
  """
  raw_remote = obj.path
  if obj.object_type == _NOTEBOOK and not raw_remote.lower().endswith(
      _IPYNB_EXT
  ):
    remote_path = f"{raw_remote}{_IPYNB_EXT}"
  else:
    remote_path = raw_remote

  parts = [p for p in remote_path.lstrip("/").split("/") if p]
  if not parts:
    raise ValueError(f"Empty workspace object path: {obj.path!r}")

  sanitized_parts = [layout_lib.sanitize_component(part) for part in parts]
  local_path = code_dir.joinpath(*sanitized_parts)
  if not local_path.resolve().is_relative_to(code_dir.resolve()):
    raise ValueError(f"Workspace path escapes code directory: {obj.path!r}")
  return local_path, remote_path


class CodeDumper:
  """Downloads workspace notebooks and files."""

  name: ClassVar[str] = "code"
  granularity: ClassVar[str] = base.WORKSPACE_GRANULARITY
  requires: ClassVar[tuple[str, ...]] = ("accounts",)

  def dump(
      self, ctx: base.DumpContext, ref: selection.WorkspaceRef
  ) -> base.DumpResult:
    """Downloads everything under the configured base path."""
    started = time.monotonic()
    result = base.DumpResult(stage=self.name, ref=str(ref))

    # Deliberately not caught. A workspace with no credential is stopped by
    # the access check, and excluded by the runner when --allow_partial
    # overrides it, so getting here means neither happened. Turning that into
    # a skip is what used to produce a bundle missing a whole workspace with
    # nothing but a warning to say so.
    client = base.workspace_client(ctx, ref)

    code_dir = ctx.layout.workspace_code_dir(
        ref.account.dir_name, ref.region, ref.name
    )
    objects_file = ctx.layout.workspace_objects_file(
        ref.account.dir_name, ref.region, ref.name
    )
    tracker, warning = incremental.ObjectTracker.load(
        objects_file, ref.region, ref.name
    )
    if warning:
      result.warnings.append(warning)

    def list_all() -> list[ports.WorkspaceObject]:
      # Listing walks the whole tree one folder per request, which takes
      # minutes on a large workspace, so it reports progress too -- and checks
      # for a stop request per object, since it is all one `ctx.call`.
      listed: list[ports.WorkspaceObject] = []
      for obj in client.list_objects(ctx.settings.base_path):
        ctx.cancel.check()
        listed.append(obj)
        ctx.console.heartbeat(len(listed), None, "objects", verb="Listed")
      return listed

    try:
      objects = ctx.call(f"{ref.name}: workspace.list", list_all)
    except errors.ApiError as e:
      result.fail(str(e))
      result.duration_s = time.monotonic() - started
      return result
    finally:
      # Listing is over, and downloading may not report for a while yet.
      ctx.console.end_progress()

    code_objects = [o for o in objects if is_code_object(o)]
    targets = self._plan(
        code_objects, code_dir, tracker, ctx.settings.force, result=result
    )
    total = len(code_objects)
    result.items_skipped = total - len(targets)

    if ctx.settings.dry_run:
      result.duration_s = time.monotonic() - started
      ctx.console.debug(
          "%d objects, %d would be downloaded", total, len(targets)
      )
      return result

    unchanged = total - len(targets)
    if not total:
      ctx.console.info("No code objects found under %s", ctx.settings.base_path)
    elif not targets:
      ctx.console.info("All %d objects are unchanged", total)
    elif unchanged:
      ctx.console.info(
          "Dumping %d of %d objects (%d unchanged)...",
          len(targets),
          total,
          unchanged,
      )
    else:
      ctx.console.info("Dumping %d objects...", total)
    self._download_all(ctx, client, targets, result)
    self._cleanup(ctx, code_dir, tracker, result)

    tracker.save(objects_file)
    result.paths.append(objects_file)
    self._write_metadata(ctx, ref, result)
    result.duration_s = time.monotonic() - started
    return result

  def _plan(
      self,
      objects: list[ports.WorkspaceObject],
      code_dir: pathlib.Path,
      tracker: incremental.ObjectTracker,
      force: bool,
      *,
      result: base.DumpResult | None = None,
  ) -> list[_Target]:
    """Records every object and returns those needing download."""
    targets: list[_Target] = []
    seen_casefolded: dict[str, str] = {}
    sorted_objects = sorted(objects, key=lambda o: (o.path, o.object_id or ""))
    for obj in sorted_objects:
      if not is_code_object(obj):
        continue
      try:
        local_path, remote_path = local_path_for(code_dir, obj)
      except ValueError as e:
        if result is not None:
          result.degrade(f"{obj.path}: {e}")
        continue
      rel_folded = local_path.relative_to(code_dir).as_posix().lower()
      if rel_folded in seen_casefolded:
        first_remote = seen_casefolded[rel_folded]
        base_tag = layout_lib.sanitize_component(str(obj.object_id or "dup"))
        parts = local_path.name.split(".", 1)
        counter = 1
        while rel_folded in seen_casefolded:
          suffix_tag = base_tag if counter == 1 else f"{base_tag}_{counter}"
          if len(parts) == 2:
            new_name = f"{parts[0]}_{suffix_tag}.{parts[1]}"
          else:
            new_name = f"{local_path.name}_{suffix_tag}"
          local_path = local_path.with_name(new_name)
          rel_folded = local_path.relative_to(code_dir).as_posix().lower()
          counter += 1
        if result is not None:
          result.warnings.append(
              f"{obj.path}: case-insensitive filename collision with"
              f" {first_remote}; saved as {local_path.name}"
          )
      seen_casefolded[rel_folded] = obj.path
      # Ask before recording: `record` overwrites the stored `modified_at`,
      # which is exactly what `should_download` compares against.
      needed = tracker.should_download(
          object_id=obj.object_id,
          local_path=local_path,
          modified_at=obj.modified_at,
          force=force,
      )
      tracker.record(
          object_id=obj.object_id,
          remote_path=remote_path,
          object_type=obj.object_type,
          modified_at=obj.modified_at,
          local_path=local_path,
      )
      if needed:
        targets.append(_Target(obj, local_path, remote_path))
    return targets

  def _download_all(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      targets: list[_Target],
      result: base.DumpResult,
  ) -> None:
    """Downloads targets with bounded concurrency."""
    if not targets:
      return

    done = 0
    with concurrency.thread_pool(
        ctx.settings.max_concurrency, name="dbx-code"
    ) as pool:
      futures = {
          pool.submit(self._download_one, ctx, client, target): target
          for target in targets
      }
      for future in concurrent.futures.as_completed(futures):
        target = futures[future]
        done += 1
        try:
          # The path is recorded, not just counted: the closing summary reports
          # files written by length of `paths`, and `--json` exposes them.
          result.paths.append(future.result())
          result.items_written += 1
        except (errors.ApiError, OSError) as e:
          # One unreadable notebook must not abandon the other 1,399.
          result.degrade(f"{target.obj.path}: {e}")
        # Out of the objects being downloaded, not of every object listed:
        # unchanged ones are not fetched, so they never count towards `done`.
        ctx.console.heartbeat(done, len(targets), "objects", verb="Dumped")

  def _download_one(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      target: _Target,
  ) -> pathlib.Path:
    """Downloads a single object to disk.

    Notebooks and `.ipynb` files have their cell outputs and run state
    stripped before they are written; see `notebooks.strip_outputs`.

    Returns:
      The path written.
    """
    content = ctx.call(
        f"export {target.obj.path}",
        lambda: client.export_object(
            target.obj.path, notebook=target.obj.object_type == _NOTEBOOK
        ),
    )
    if target.local_path.suffix.lower() == _IPYNB_EXT:
      content = notebooks.strip_outputs(content)
    io_path = layout_lib.win_long_path(target.local_path)
    io_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    # Atomic: an existing file counts as up to date when nothing changed
    # remotely, so a notebook torn by a forced exit would never be repaired.
    layout_lib.write_bytes_atomic(target.local_path, content)
    ctx.console.debug("downloaded %s", target.obj.path)
    return target.local_path

  def _cleanup(
      self,
      ctx: base.DumpContext,
      code_dir: pathlib.Path,
      tracker: incremental.ObjectTracker,
      result: base.DumpResult,
  ) -> None:
    """Removes local files and tracking entries for deleted objects."""
    if result.status == "FAILURE":
      return

    for stale in tracker.stale_local_files(code_dir):
      try:
        layout_lib.win_long_path(stale).unlink()
        ctx.console.debug("removed deleted file %s", stale)
      except OSError as e:
        result.warnings.append(f"could not remove {stale}: {e}")

    removed = tracker.prune_tracking()
    if removed:
      ctx.console.debug("untracked %d deleted objects", len(removed))

  def _write_metadata(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      result: base.DumpResult,
  ) -> None:
    """Writes the workspace-level dumper-metadata.json."""
    workspace_dir = ctx.layout.workspace_dir(
        ref.account.dir_name, ref.region, ref.name
    )
    existing = layout_lib.read_metadata(workspace_dir)
    scopes: list[str] = sorted(
        set(existing.scopes if existing else []) | {self.name}
    )
    profile, principal = base.credential_fields(ref)
    partial, notes = base.merged_status(existing, result)
    path = layout_lib.write_metadata(
        workspace_dir,
        models.DumperMetadata(
            kind="workspace",
            id=existing.id if existing else ref.name,
            name=ref.name,
            host=ref.host,
            profile=profile,
            principal=principal,
            region=ref.region,
            account_id=ref.account.account_id,
            dumped_at=models.utc_now_iso(),
            dumper_version=version.__version__,
            scopes=scopes,
            partial=partial,
            notes=notes,
        ),
    )
    result.paths.append(path)
