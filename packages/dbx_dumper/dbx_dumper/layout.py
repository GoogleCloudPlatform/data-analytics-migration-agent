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

"""The single place output paths are constructed.

Nothing else in the package may join paths for the dump tree. That constraint
is what makes the golden layout test meaningful, and it is why account identity
is read from `dumper-metadata.json` rather than parsed out of a directory name
the user is free to rename.
"""

from __future__ import annotations

import dataclasses
import datetime
import os
import pathlib
import re
import threading

from . import bundle
from . import models

ACCOUNT_FILE = "databricks-account.json"
METADATA_FILE = "dumper-metadata.json"
WORKSPACE_OBJECTS_FILE = "workspace-objects.json"
JOBS_LINEAGE_FILE = "jobs_lineage.json"
SYSTEM_TABLE_LINEAGE_FILE = "system_table_lineage.jsonl"
# One file per run, named by its start time, directly under the dump root.
LOGS_DIR = "logs"

# The two things a region contains. They are siblings because that is what
# they are in `databricks-account.json`: a metastore is regional and shared by
# the workspaces assigned to it, so its catalogs are not owned by any one of
# them.
WORKSPACES_DIR = "workspaces"
METASTORES_DIR = "metastores"

_WINDOWS_INVALID_CHARS = re.compile(r'[<>:"|?*\x00-\x1f]')
_WINDOWS_RESERVED_NAMES = frozenset({
    "CON",
    "PRN",
    "AUX",
    "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
})


def sanitize_component(name: str) -> str:
  """Validates a single path component against traversal and Windows restrictions."""
  if not name or name in (".", "..") or "/" in name or "\\" in name:
    raise ValueError(f"Unsafe path component: {name!r}")
  sanitized = _WINDOWS_INVALID_CHARS.sub("_", name).rstrip(" .")
  if not sanitized or sanitized in (".", ".."):
    raise ValueError(f"Invalid path component after sanitization: {name!r}")
  stem = sanitized.split(".", 1)[0].rstrip(" .").upper()
  if stem in _WINDOWS_RESERVED_NAMES:
    sanitized = f"_{sanitized}"
  return sanitized


def win_long_path(path: pathlib.Path) -> pathlib.Path:
  """Applies the Win32 extended-length path prefix (\\\\?\\) on Windows if needed.

  On Windows systems where LongPathsEnabled is 0 (the enterprise default),
  standard Win32 file APIs fail with FileNotFoundError when paths exceed
  MAX_PATH (260 characters). Prefixing an absolute resolved path with \\\\?\\
  bypasses MAX_PATH up to 32,767 characters. On POSIX systems, returns path
  unchanged.
  """
  if os.name != "nt":
    return path
  resolved = str(path.resolve())
  if resolved.startswith("\\\\?\\"):
    return path
  if resolved.startswith("\\\\"):
    return pathlib.Path("\\\\?\\UNC\\" + resolved[2:])
  return pathlib.Path("\\\\?\\" + resolved)


def _safe_join(root: pathlib.Path, *parts: str) -> pathlib.Path:
  """Joins path parts beneath root and verifies strict containment."""
  path = root.joinpath(*parts)
  if not path.resolve().is_relative_to(root.resolve()):
    raise ValueError(f"Path escapes output directory: {path}")
  return path


@dataclasses.dataclass(frozen=True)
class Layout:
  """Builds paths beneath a single output root."""

  output_dir: pathlib.Path

  # --- account level --------------------------------------------------------

  def account_dir(self, account_dir_name: str) -> pathlib.Path:
    return _safe_join(self.output_dir, sanitize_component(account_dir_name))

  def account_file(self, account_dir_name: str) -> pathlib.Path:
    return self.account_dir(account_dir_name) / ACCOUNT_FILE

  def metadata_file(self, directory: pathlib.Path) -> pathlib.Path:
    return directory / METADATA_FILE

  # --- run logs ---------------------------------------------------------------

  def log_file(
      self,
      started: datetime.datetime,
      log_dir: pathlib.Path | None = None,
  ) -> pathlib.Path:
    """Returns the log file for a run started at `started`.

    The timestamp is UTC and colon-free, since Windows forbids colons in file
    names. A `logs` directory has no `dumper-metadata.json`, so
    `find_account_dirs` never mistakes it for an account.

    Args:
      started: When the run started.
      log_dir: Optional directory for the log file; defaults to `DIR/logs`.

    Returns:
      For example `DIR/logs/dbx-dumper-20260930T111800Z.log`.
    """
    stamp = started.astimezone(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    filename = f"dbx-dumper-{stamp}.log"
    if log_dir is not None:
      return _safe_join(log_dir, filename)
    return _safe_join(self.output_dir, LOGS_DIR, filename)

  # --- region / workspace ---------------------------------------------------

  def region_dir(self, account_dir_name: str, region: str) -> pathlib.Path:
    return _safe_join(
        self.account_dir(account_dir_name), sanitize_component(region)
    )

  def workspace_dir(
      self, account_dir_name: str, region: str, workspace: str
  ) -> pathlib.Path:
    return _safe_join(
        self.region_dir(account_dir_name, region),
        WORKSPACES_DIR,
        sanitize_component(workspace),
    )

  def workspace_code_dir(
      self, account_dir_name: str, region: str, workspace: str
  ) -> pathlib.Path:
    return self.workspace_dir(account_dir_name, region, workspace) / "code"

  def workspace_objects_file(
      self, account_dir_name: str, region: str, workspace: str
  ) -> pathlib.Path:
    return (
        self.workspace_dir(account_dir_name, region, workspace)
        / WORKSPACE_OBJECTS_FILE
    )

  def jobs_dir(
      self, account_dir_name: str, region: str, workspace: str
  ) -> pathlib.Path:
    return self.workspace_dir(account_dir_name, region, workspace) / "jobs"

  def jobs_lineage_file(
      self, account_dir_name: str, region: str, workspace: str
  ) -> pathlib.Path:
    return (
        self.workspace_dir(account_dir_name, region, workspace)
        / JOBS_LINEAGE_FILE
    )

  def system_table_lineage_file(
      self, account_dir_name: str, region: str, workspace: str
  ) -> pathlib.Path:
    return (
        self.workspace_dir(account_dir_name, region, workspace)
        / SYSTEM_TABLE_LINEAGE_FILE
    )

  def bundle_dir(
      self, account_dir_name: str, region: str, workspace: str
  ) -> pathlib.Path:
    """Returns the directory holding the Java-compatible metadata bundle.

    Its contents are exactly what the Java `databricks` connector writes into
    its zip, which is why it is a subdirectory rather than the workspace
    directory itself -- `code/` and `jobs/` are ours and must not leak into it.
    """
    return (
        self.workspace_dir(account_dir_name, region, workspace)
        / bundle.BUNDLE_DIR_NAME
    )

  # --- metastore ------------------------------------------------------------

  def metastore_dir(
      self, account_dir_name: str, region: str, metastore_id: str
  ) -> pathlib.Path:
    """Returns the directory for one Unity Catalog metastore.

    A sibling of `workspaces/` rather than something beneath it: a metastore
    is shared by every workspace assigned to it, so filing its catalogs under
    one of them would name an owner that does not own them.
    """
    return _safe_join(
        self.region_dir(account_dir_name, region),
        METASTORES_DIR,
        sanitize_component(metastore_id),
    )

  def metastore_bundle_dir(
      self, account_dir_name: str, region: str, metastore_id: str
  ) -> pathlib.Path:
    """Returns the directory holding a metastore's metadata bundle.

    Named and shaped exactly like the workspace one because it holds exactly
    the same thing: a complete, self-contained set of the files the Java
    `databricks` connector writes.
    """
    return (
        self.metastore_dir(account_dir_name, region, metastore_id)
        / bundle.BUNDLE_DIR_NAME
    )


def write_bytes_atomic(path: pathlib.Path, data: bytes) -> None:
  """Writes `data` to `path` so that it is either all there or not changed.

  A second Ctrl-C ends the process with `os._exit`, in the middle of whatever
  the worker threads were writing. For most files a torn write only costs a
  re-download, but a torn notebook would then look up to date, and a torn
  `workspace-objects.json` would force every notebook to be fetched again. The
  data goes to a temporary file beside `path` and is moved over it in one step.

  Args:
    path: The file to write; its directory must exist.
    data: The complete contents.
  """
  target = win_long_path(path)
  temporary = target.with_name(
      f".{target.name}.{os.getpid()}-{threading.get_ident()}.tmp"
  )
  try:
    temporary.write_bytes(data)
    os.replace(temporary, target)
  except BaseException:
    temporary.unlink(missing_ok=True)
    raise


def write_metadata(
    directory: pathlib.Path, metadata: models.DumperMetadata
) -> pathlib.Path:
  """Writes a `dumper-metadata.json` into `directory`.

  Unset optional fields are omitted rather than written as `null`: an account
  file carrying `"region": null` invites the reader to wonder which region was
  meant, when the answer is that regions do not apply at that level.
  """
  win_long_path(directory).mkdir(parents=True, exist_ok=True, mode=0o700)
  path = directory / METADATA_FILE
  win_long_path(path).write_text(
      metadata.model_dump_json(indent=2, by_alias=True, exclude_none=True)
      + "\n",
      encoding="utf-8",
      newline="\n",
  )
  return path


def read_metadata(directory: pathlib.Path) -> models.DumperMetadata | None:
  """Reads a `dumper-metadata.json`, or returns None if absent or invalid."""
  path = win_long_path(directory / METADATA_FILE)
  if not path.exists():
    return None
  try:
    return models.DumperMetadata.model_validate_json(
        path.read_text(encoding="utf-8-sig")
    )
  except (OSError, ValueError, UnicodeDecodeError):
    return None


def find_account_dirs(output_dir: pathlib.Path) -> dict[str, pathlib.Path]:
  """Maps account ID to directory for every account already dumped here.

  Identity comes from `dumper-metadata.json`, never from the directory name, so
  a renamed directory is still recognised on re-run.

  Args:
    output_dir: Root of the dump tree.

  Returns:
    Mapping of account ID to its directory. Directories without readable
    metadata are ignored.

  Raises:
    ValueError: If two directories claim the same account ID.
  """
  found: dict[str, pathlib.Path] = {}
  long_output_dir = win_long_path(output_dir)
  if not long_output_dir.exists():
    return found

  for child in sorted(long_output_dir.iterdir()):
    if not child.is_dir():
      continue
    clean_child = output_dir / child.name
    metadata = read_metadata(clean_child)
    if metadata is None or metadata.kind != "account":
      continue
    if metadata.id in found:
      raise ValueError(
          f"Two directories claim account {metadata.id}: "
          f"{found[metadata.id]} and {clean_child}. Remove or rename one."
      )
    found[metadata.id] = clean_child
  return found
