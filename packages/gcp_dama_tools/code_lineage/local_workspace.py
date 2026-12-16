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

"""Reads workspace code from a local directory for the S0 code loader.

`LocalWorkspaceApi` serves a folder that holds a Databricks workspace tree as
files (e.g. `<dump>/workspaces/<ws>/code`, rooted at the workspace root without
`/Workspace`) through the `walk`, `list_repos`, `get_repo` and `export_source`
calls that `code_loader` makes on `workspace_api.WorkspaceApi`, so a workspace
loads offline into the same mirror and `code_unit` nodes.

Unreadable folders become walk errors, and unreadable files and malformed
`.ipynb` files become per-file export errors, so one bad entry never stops a
load. A `.ipynb` file that is malformed only because the workspace dumper
replaced secret lines with a marker line is repaired on export (see
`ipynb_repair`), and `redacted_lines` tells how many lines were replaced.
Symlinks and names that are not valid UTF-8 are skipped and reported in
`walk_warnings`.
"""

from collections.abc import Callable, Iterable, Sequence
import http
import os
import pathlib
import stat as stat_lib
import threading
import types

from . import code_mirror
from . import ipynb_repair
from . import rest_retry
from . import workspace_api

# Notebook language by lower-case extension, for files with a header.
_NOTEBOOK_LANGUAGES = types.MappingProxyType(
    {ext: lang for lang, ext in code_mirror.NOTEBOOK_EXTENSIONS.items()}
)
# Bytes read to find a `Databricks notebook source` header; longer than any
# header line with its line break.
_HEADER_PROBE_BYTES = 64
_NS_PER_MS = 1_000_000
_IPYNB = ".ipynb"


class LocalWorkspaceApi:
  """Lists and reads a workspace tree stored as files under a local folder."""

  def __init__(self, root: pathlib.Path, *, max_file_bytes: int):
    """Initializes the API over `root`.

    Args:
      root: The local folder that stands for the workspace root `/`.
      max_file_bytes: Larger files are never treated as notebooks, so the code
        loader's size filter applies to them.
    """
    self._root = root
    self._max_file_bytes = max_file_bytes
    self._walk_warnings: list[str] = []
    # Marker lines repaired by the last `export_source` of each path, if any.
    # The lock guards it: the code loader exports in worker threads.
    self._redacted_lines: dict[str, int] = {}
    self._redacted_lines_lock = threading.Lock()

  @property
  def walk_warnings(self) -> tuple[str, ...]:
    """The entries the last `walk` skipped: symlinks, undecodable names."""
    return tuple(self._walk_warnings)

  def walk(
      self,
      roots: Sequence[str],
      *,
      exclude: Iterable[str] = (),
      max_workers: int = 1,
  ) -> workspace_api.WalkResult:
    """Lists the files under `roots`, like `WorkspaceApi.walk`.

    Folders are walked without following symlinks, and a root reached through
    a symlink is rejected. Paths that `workspace_api.is_path_excluded` skips
    (including `/Users/<u>/.Trash`) are left out, and each folder is visited
    once even when roots overlap. A file whose first line is a `Databricks
    notebook source` header is a `NOTEBOOK` in the language of its extension;
    every other file, including one whose first line cannot be read, is a
    `FILE`. Symlinks, names that are not valid UTF-8, files that vanish
    during the walk and entries that are not regular files (e.g. named pipes)
    are skipped and listed in `walk_warnings`.

    Args:
      roots: The absolute workspace folders to list; `/` is the local root.
      exclude: Workspace path prefixes or globs to skip.
      max_workers: Ignored; the local walk runs in the calling thread.

    Returns:
      The files found and, once each, the folders that could not be listed or
      whose files could not be `lstat`ed (with a 403, or a 404 if the folder
      vanished), each sorted by path, and no Git folders.

    Raises:
      ValueError: If a root is relative or has a `..` segment, or a root that
        is not excluded is not a folder under the local root or is reached
        through a symlink.
    """
    del max_workers  # Unused: listing local folders is fast enough serially.
    self._walk_warnings = []
    is_excluded = workspace_api.path_excluder(exclude)
    resolved_root = self._root.resolve()
    visited: set[str] = set()
    objects: dict[str, workspace_api.WorkspaceObject] = {}
    errors: list[workspace_api.WalkError] = []
    for root in roots:
      parts = _root_parts(root)
      root_path = "/" + "/".join(parts)
      if root_path in visited or is_excluded(root_path):
        continue
      top = self._root.joinpath(*parts)
      if not top.is_dir() or top.resolve() != resolved_root.joinpath(*parts):
        raise ValueError(
            f"Root {root!r} is not a folder under {self._root}, or is a symlink"
        )
      self._walk_root(top, is_excluded, visited, objects, errors)
    return workspace_api.WalkResult(
        objects=tuple(objects[path] for path in sorted(objects)),
        git_folders=(),
        errors=tuple(sorted(errors, key=lambda error: error.path)),
    )

  def export_source(self, path: str) -> bytes:
    """Returns the bytes of the file at workspace path `path`.

    A `.ipynb` file (any case) whose content is not a JSON object only because
    of dumper marker lines is returned repaired, and `redacted_lines(path)`
    then gives the number of repaired lines. Every other file is returned
    unchanged.

    Args:
      path: The absolute workspace path of the file.

    Raises:
      rest_retry.PermanentApiError: If `path` leads outside the local root,
        e.g. through `..` or a symlink, or is a `.ipynb` file whose content is
        not a JSON object and cannot be repaired (status 400); or if the file
        cannot be read (404 if it is missing, else 403). It names `path` and
        is never `credentials_failed`, so the code loader records a per-file
        failure.
    """
    self._set_redacted_lines(path, 0)
    data = self._read(path)
    if (
        not path.lower().endswith(_IPYNB)
        or code_mirror.parse_ipynb_object(data) is not None
    ):
      return data
    repaired = ipynb_repair.repair_redacted_ipynb(data)
    if repaired is None:
      raise rest_retry.PermanentApiError(
          _malformed_ipynb_message(data),
          status=http.HTTPStatus.BAD_REQUEST,
          path=path,
      )
    self._set_redacted_lines(path, repaired.redacted_lines)
    return repaired.content

  def redacted_lines(self, path: str) -> int:
    """Returns how many dumper marker lines the last export of `path` repaired.

    Args:
      path: The absolute workspace path of a file.

    Returns:
      The number of marker lines that the last `export_source(path)` replaced,
      or 0 if it replaced none, failed, or never ran.
    """
    with self._redacted_lines_lock:
      return self._redacted_lines.get(path, 0)

  def _set_redacted_lines(self, path: str, count: int) -> None:
    """Records that the export of `path` repaired `count` marker lines."""
    with self._redacted_lines_lock:
      if count:
        self._redacted_lines[path] = count
      else:
        self._redacted_lines.pop(path, None)

  def _read(self, path: str) -> bytes:
    """Returns the bytes of the file at workspace path `path`.

    Args:
      path: The absolute workspace path of the file.

    Raises:
      rest_retry.PermanentApiError: If `path` leads outside the local root
        (status 400), or the file cannot be read (404 if it is missing, else
        403).
    """
    target = self._root / path.lstrip("/")
    if not target.resolve().is_relative_to(self._root.resolve()):
      raise rest_retry.PermanentApiError(
          f"Path escapes {self._root}",
          status=http.HTTPStatus.BAD_REQUEST,
          path=path,
      )
    try:
      return target.read_bytes()
    except OSError as error:
      raise rest_retry.PermanentApiError(
          f"Cannot read the file: {error.strerror}",
          status=_status(error),
          path=path,
      ) from error

  def list_repos(self) -> list[workspace_api.RepoInfo]:
    """Returns no repos: a local tree carries no Git folder metadata."""
    return []

  def get_repo(self, repo_id: int) -> workspace_api.RepoInfo:
    """Raises, because a local tree has no Git folder metadata.

    Args:
      repo_id: The repo ID.

    Raises:
      rest_retry.PermanentApiError: Always, with status 404.
    """
    raise rest_retry.PermanentApiError(
        f"No Git folder metadata in {self._root}",
        status=http.HTTPStatus.NOT_FOUND,
        path=f"repos/{repo_id}",
    )

  def _walk_root(
      self,
      top: pathlib.Path,
      is_excluded: Callable[[str], bool],
      visited: set[str],
      objects: dict[str, workspace_api.WorkspaceObject],
      errors: list[workspace_api.WalkError],
  ) -> None:
    """Adds the files under folder `top` to `objects`, by workspace path.

    Args:
      top: A local folder under the root.
      is_excluded: Whether a workspace path is skipped.
      visited: The workspace paths of the folders walked so far, or that could
        not be listed; folders in it are not walked again, and the folders
        walked here are added.
      objects: Where the files found are added.
      errors: Where the folders that cannot be listed are added, once each.
    """

    def on_error(error: OSError) -> None:
      path = self._workspace_path(pathlib.Path(error.filename))
      if path not in visited:
        visited.add(path)
        errors.append(_walk_error(path, error))

    for folder, dirnames, filenames in os.walk(
        top, onerror=on_error, followlinks=False
    ):
      folder_path = self._workspace_path(pathlib.Path(folder))
      visited.add(folder_path)
      subfolders = ((name, _join(folder_path, name)) for name in dirnames)
      dirnames[:] = sorted(
          name
          for name, path in subfolders
          if path not in visited
          and not is_excluded(path)
          and self._keep_subfolder_or_warn(path, pathlib.Path(folder, name))
      )
      error = self._add_files(
          pathlib.Path(folder), folder_path, filenames, is_excluded, objects
      )
      if error is not None:
        errors.append(_walk_error(folder_path, error))

  def _add_files(
      self,
      folder: pathlib.Path,
      folder_path: str,
      filenames: Iterable[str],
      is_excluded: Callable[[str], bool],
      objects: dict[str, workspace_api.WorkspaceObject],
  ) -> OSError | None:
    """Adds the files `filenames` of local folder `folder` to `objects`.

    Args:
      folder: A local folder under the root.
      folder_path: Its workspace path.
      filenames: The names of the files in it.
      is_excluded: Whether a workspace path is skipped.
      objects: Where the files found are added, by workspace path.

    Returns:
      The first error that left a file out for a reason other than vanishing
      (e.g. the folder has no search permission), or None. The caller records
      it as a walk error of the folder, so its stored units are kept.
    """
    first_error: OSError | None = None
    for name in filenames:
      path = _join(folder_path, name)
      if is_excluded(path) or not self._keep_utf8_name_or_warn(path):
        continue
      try:
        obj = self._object(path, folder / name)
      except OSError as error:
        first_error = first_error or error
        continue
      if obj is not None:
        objects[path] = obj
    return first_error

  def _keep_utf8_name_or_warn(self, path: str) -> bool:
    """Returns whether `path` came from valid UTF-8; warns if not.

    Args:
      path: A workspace path from `os.walk`, with surrogate escapes for bytes
        that are not valid UTF-8.
    """
    if _is_utf8(path):
      return True
    printable = os.fsencode(path).decode("utf-8", errors="replace")
    self._walk_warnings.append(
        f"Skipped {printable}: its name is not valid UTF-8"
    )
    return False

  def _keep_subfolder_or_warn(self, path: str, local: pathlib.Path) -> bool:
    """Returns whether to walk sub-folder `local`; warns if it is skipped.

    A sub-folder that cannot be `lstat`ed is walked, so that its listing
    fails and is recorded as a walk error.

    Args:
      path: The sub-folder's workspace path.
      local: The sub-folder's local path.
    """
    if not self._keep_utf8_name_or_warn(path):
      return False
    if os.path.islink(local):
      self._walk_warnings.append(f"Skipped symlink {path}")
      return False
    return True

  def _workspace_path(self, local: pathlib.Path) -> str:
    """Returns the workspace path of `local`, a path under the root."""
    relative = local.relative_to(self._root).as_posix()
    return "/" if relative == "." else f"/{relative}"

  def _object(
      self, path: str, local: pathlib.Path
  ) -> workspace_api.WorkspaceObject | None:
    """Returns the `WorkspaceObject` of the local file `local`.

    Args:
      path: The file's workspace path.
      local: The local file.

    Returns:
      The object, or None (with a walk warning) if `local` vanished, is a
      symlink, or is not a regular file (e.g. a named pipe).

    Raises:
      OSError: If `local` cannot be `lstat`ed for another reason, e.g. its
        folder has no search permission.
    """
    try:
      stat = local.lstat()
    except FileNotFoundError as error:
      self._walk_warnings.append(f"Skipped {path}: {error.strerror}")
      return None
    if stat_lib.S_ISLNK(stat.st_mode):
      self._walk_warnings.append(f"Skipped symlink {path}")
      return None
    if not stat_lib.S_ISREG(stat.st_mode):
      self._walk_warnings.append(f"Skipped {path}: not a regular file")
      return None
    object_type, language = self._classify(local, stat.st_size)
    return workspace_api.WorkspaceObject(
        path=path,
        object_type=object_type,
        language=language,
        size=stat.st_size,
        modified_at=stat.st_mtime_ns // _NS_PER_MS,
    )

  def _classify(self, local: pathlib.Path, size: int) -> tuple[str, str | None]:
    """Returns the object type and notebook language of a local file.

    Only the first line of a `.py`, `.sql`, `.scala` or `.r` file (any case)
    of at most `max_file_bytes` is read. `.ipynb` files are `FILE`s; the code
    loader reads their language from the content. A file that cannot be read
    is a `FILE`, so that its export fails and is recorded.

    Args:
      local: The local file.
      size: Its size in bytes.
    """
    language = _NOTEBOOK_LANGUAGES.get(local.suffix.lower())
    if language is None or size > self._max_file_bytes:
      return workspace_api.FILE, None
    try:
      with local.open("rb") as file:
        first_line = file.readline(_HEADER_PROBE_BYTES)
    except OSError:
      return workspace_api.FILE, None
    _, has_header = code_mirror.strip_notebook_header(first_line, language)
    if has_header:
      return workspace_api.NOTEBOOK, language
    return workspace_api.FILE, None


def _root_parts(root: str) -> list[str]:
  """Returns the components of workspace root `root`, without `.` or empty ones.

  Args:
    root: An absolute workspace path, e.g. `/Shared//etl/`.

  Raises:
    ValueError: If `root` is relative or has a `..` segment.
  """
  parts = [part for part in root.split("/") if part not in ("", ".")]
  if not root.startswith("/") or ".." in parts:
    raise ValueError(f"Root {root!r} must be absolute and without '..'")
  return parts


def _join(folder_path: str, name: str) -> str:
  """Returns the workspace path of `name` in workspace folder `folder_path`."""
  return f"{folder_path.rstrip('/')}/{name}"


def _is_utf8(name: str) -> bool:
  """Returns whether `name` came from valid UTF-8 (no surrogate escapes)."""
  try:
    name.encode("utf-8")
  except UnicodeEncodeError:
    return False
  return True


def _malformed_ipynb_message(data: bytes) -> str:
  """Returns the export error of `.ipynb` content `data` that is not JSON."""
  message = "Malformed .ipynb: not a JSON object"
  markers = ipynb_repair.count_marker_lines(data)
  if markers:
    message += f" ({markers} dumper redaction markers; repair failed)"
  return message


def _status(error: OSError) -> http.HTTPStatus:
  """Returns 404 for a missing file or folder, else 403."""
  if isinstance(error, FileNotFoundError):
    return http.HTTPStatus.NOT_FOUND
  return http.HTTPStatus.FORBIDDEN


def _walk_error(path: str, error: OSError) -> workspace_api.WalkError:
  """Returns the `WalkError` of workspace folder `path`, which `error` hit."""
  return workspace_api.WalkError(
      path,
      rest_retry.PermanentApiError(
          f"Cannot read the folder: {error.strerror}",
          status=_status(error),
          path=path,
      ),
  )
