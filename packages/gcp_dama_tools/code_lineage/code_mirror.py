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

"""Local mirror layout, CodeUnit nodes and incremental state for S0.

The S0 code loader writes each exported notebook or file to
`<output_dir>/code/<ws_id>/workspace/<path>[.<ext>]`, and each referenced
DBFS file (found by `find_dbfs_references`) to
`<output_dir>/code/<ws_id>/dbfs/<path>`, and records it as a `code_unit`
node. On a re-run, `load_previous_units` reads what the store
holds for each code unit, and `needs_export` decides whether an object must be
exported again. Path sanitizing is ported from the `dbx-dumper` tool
(`layout.py` `sanitize_component`, and the escape check and case-collision
handling of `dumpers/code.py`).
"""

from collections.abc import Mapping, MutableSet
import dataclasses
import enum
import hashlib
import json
import os
import pathlib
import re
import tempfile
import types

from . import ids
from . import model
from . import store
from . import workspace_api

S0_STAGE = model.StageName.S0_SKELETON


_CODE_DIR = "code"
_WORKSPACE_DIR = "workspace"
_DBFS_DIR = "dbfs"
# A literal DBFS path. Group 1 keeps template holes such as `{env}` and glob
# classes such as `[0-9]`, so that such paths can be dropped rather than cut
# short. Whitespace and `#` inside the character class are literal.
_DBFS_REFERENCE = re.compile(
    r"""
    (?:
        (?<![\w.+-])dbfs:         # URI form, not inside a word or scheme
      | (?<![\w.})*\]/-])/dbfs    # mount form, not inside another path
    )
    (/[^\s'"`()<>,;:|\\]*)        # group 1: the `/a` part, up to a delimiter
    """,
    re.VERBOSE,
)
# Text that marks a templated (`{env}`, `$ENV`, `%s`, `%(env)s`) or globbed
# (`*`, `?`, `[0-9]`) path, whose files are not known statically.
_NON_LITERAL_MARKERS = ("{", "}", "$", "%", "*", "?", "[", "]")
# Sentence punctuation after a path, e.g. "see dbfs:/a/b.conf.".
_TRAILING_PUNCTUATION = "."
# Closing brackets that can end a list or mapping around a path, mapped to
# their opening brackets.
_CLOSERS = types.MappingProxyType({"]": "[", "}": "{"})
# Hex digits of the DBFS path's SHA-256 in a mirror collision suffix.
_DBFS_COLLISION_TAG_LENGTH = 8
# Keyed by notebook language in upper case, as the Workspace API reports it.
NOTEBOOK_EXTENSIONS = types.MappingProxyType({
    "PYTHON": ".py",
    "SQL": ".sql",
    "SCALA": ".scala",
    "R": ".r",
})
# First line of a notebook exported in SOURCE format, by notebook language.
_NOTEBOOK_HEADERS = types.MappingProxyType({
    "PYTHON": b"# Databricks notebook source",
    "R": b"# Databricks notebook source",
    "SQL": b"-- Databricks notebook source",
    "SCALA": b"// Databricks notebook source",
})
_ALL_NOTEBOOK_HEADERS = frozenset(_NOTEBOOK_HEADERS.values())
_DATABRICKS_NOTEBOOK_METADATA = "application/vnd.databricks.v1+notebook"
_WINDOWS_INVALID_CHARS = re.compile(r'[<>:"|?*\x00-\x1f]')
_WINDOWS_RESERVED_NAMES = frozenset({
    "CON",
    "PRN",
    "AUX",
    "NUL",
    *(f"COM{i}" for i in range(1, 10)),
    *(f"LPT{i}" for i in range(1, 10)),
})


class ExportStatus(enum.StrEnum):
  """Outcome of exporting one object, stored in `attrs["export_status"]`."""

  EXPORTED = "exported"
  FAILED = "failed"


def sanitize_component(name: str) -> str:
  """Returns `name` made safe as one path component on POSIX and Windows.

  Characters Windows rejects become `_`, trailing dots and spaces are removed,
  and reserved device names such as `CON` get a `_` prefix.

  Args:
    name: One component of a workspace path.

  Raises:
    ValueError: If `name` is empty, `.` or `..`, contains a slash or
      backslash, or is empty after sanitizing.
  """
  if not name or name in (".", "..") or "/" in name or "\\" in name:
    raise ValueError(f"Unsafe path component: {name!r}")
  sanitized = _WINDOWS_INVALID_CHARS.sub("_", name).rstrip(" .")
  if not sanitized or sanitized in (".", ".."):
    raise ValueError(f"Invalid path component after sanitizing: {name!r}")
  stem = sanitized.split(".", 1)[0].rstrip(" .").upper()
  if stem in _WINDOWS_RESERVED_NAMES:
    sanitized = f"_{sanitized}"
  return sanitized


def workspace_dir(workspace_id: int | str) -> pathlib.PurePosixPath:
  """Returns `code/<ws_id>`, the mirror folder of one workspace.

  Args:
    workspace_id: The workspace.

  Raises:
    ValueError: If the workspace ID is not a safe path component.
  """
  return pathlib.PurePosixPath(_CODE_DIR, sanitize_component(str(workspace_id)))


def mirror_relpath(
    workspace_id: int | str,
    obj: workspace_api.WorkspaceObject,
    *,
    taken: MutableSet[str],
) -> pathlib.PurePosixPath:
  """Returns where `obj` is mirrored, relative to the output directory.

  The path is `code/<ws_id>/workspace/<sanitized path>`. Notebooks get the
  extension of their language (`.py`, `.sql`, `.scala`, `.r`). A file path
  that collides with an earlier one after sanitizing and adding the extension,
  ignoring case, gets a `_<object_id>` suffix (and a counter if still taken).
  Clashes between a file and a folder that differ only in case are not
  resolved.

  Args:
    workspace_id: The workspace of `obj`.
    obj: The exported notebook or file.
    taken: The lower-cased paths handed out so far; the result is added. Call
      this in a fixed order (e.g. sorted by path) for a deterministic layout.

  Raises:
    ValueError: If the path is not absolute, is empty, or a component is
      unsafe (e.g. `..`).
  """
  if not obj.path.startswith("/"):
    raise ValueError(f"Workspace path must be absolute: {obj.path!r}")
  parts = [sanitize_component(part) for part in obj.path.split("/") if part]
  if not parts:
    raise ValueError(f"Empty workspace path: {obj.path!r}")
  extension = (
      NOTEBOOK_EXTENSIONS.get((obj.language or "").upper(), "")
      if obj.object_type == workspace_api.NOTEBOOK
      else ""
  )
  if extension and not parts[-1].lower().endswith(extension):
    parts[-1] += extension
  relpath = workspace_dir(workspace_id).joinpath(_WORKSPACE_DIR, *parts)
  tag = str(obj.object_id) if obj.object_id is not None else "dup"
  return _claim_unique(relpath, sanitize_component(tag), taken)


def _claim_unique(
    relpath: pathlib.PurePosixPath, tag: str, taken: MutableSet[str]
) -> pathlib.PurePosixPath:
  """Returns `relpath`, with a `_<tag>` suffix if taken, and adds it to `taken`.

  Args:
    relpath: The wanted mirror path.
    tag: The suffix for a taken path; a counter is added if that is taken too.
    taken: The lower-cased mirror paths handed out so far.
  """
  candidate = relpath
  counter = 1
  while candidate.as_posix().lower() in taken:
    suffix = tag if counter == 1 else f"{tag}_{counter}"
    candidate = relpath.with_name(f"{relpath.stem}_{suffix}{relpath.suffix}")
    counter += 1
  taken.add(candidate.as_posix().lower())
  return candidate


def dbfs_mirror_relpath(
    workspace_id: int | str, path: str, *, taken: MutableSet[str]
) -> pathlib.PurePosixPath:
  """Returns where DBFS file `path` is mirrored, relative to the output dir.

  The path is `code/<ws_id>/dbfs/<sanitized path>`. A path that collides with
  an earlier one after sanitizing, ignoring case, gets a suffix of 8 hex
  digits of the SHA-256 of the DBFS path (and a counter if still taken).

  Args:
    workspace_id: The workspace whose DBFS holds the file.
    path: The DBFS path, as `dbfs:/a`, `/dbfs/a` or `/a`.
    taken: The lower-cased mirror paths handed out so far; the result is added.
      Call this in a fixed order for a deterministic layout.

  Raises:
    ValueError: If the path is relative, the DBFS root, or has an unsafe
      component (e.g. `..`).
  """
  normalized = ids.normalize_dbfs_path(path)
  parts = [part for part in normalized.split("/") if part]
  if not parts:
    raise ValueError(f"The DBFS root has no mirror path: {path!r}")
  relpath = workspace_dir(workspace_id).joinpath(
      _DBFS_DIR, *(sanitize_component(part) for part in parts)
  )
  tag = hash_content(normalized.encode("utf-8"))[:_DBFS_COLLISION_TAG_LENGTH]
  return _claim_unique(relpath, tag, taken)


def find_dbfs_references(text: str) -> set[str]:
  """Returns the literal DBFS file paths in `text`, as `dbfs:/a` strings.

  Finds `dbfs:/a` and the local mount form `/dbfs/a`. A path ends at
  whitespace, a quote, a parenthesis, `<`, `>`, `,`, `;` or `|`, and loses
  trailing `.` and `:`, and a trailing `]` or `}` that closes a list or
  mapping around it (one with no opening bracket in the path). These paths
  are left out:

  *   templated paths (with `{`, `}`, `$` or `%`) and globs (with `*`, `?`,
      `[` or `]`), because their files are not known from the code;
  *   paths ending in `/`, which name a directory or the start of a path built
      at run time;
  *   paths with `.` or `..` segments, which are not resolved;
  *   the DBFS root.

  Args:
    text: Source code or configuration text.
  """
  references: set[str] = set()
  for match in _DBFS_REFERENCE.finditer(text):
    path = _strip_unmatched_closers(
        match.group(1).rstrip(_TRAILING_PUNCTUATION)
    )
    if (
        path.endswith("/")
        or any(marker in path for marker in _NON_LITERAL_MARKERS)
        or any(part and not part.strip(".") for part in path.split("/"))
    ):
      continue
    # The scheme makes `/dbfs/...` here a folder named `dbfs`, not the mount.
    normalized = ids.normalize_dbfs_path(f"dbfs:{path}")
    if normalized != "/":
      references.add(f"dbfs:{normalized}")
  return references


def _strip_unmatched_closers(path: str) -> str:
  """Returns `path` without trailing `]`/`}` that have no opener in it.

  For example `/a.sh]` from `[dbfs:/a.sh]` gives `/a.sh`, while the glob
  `/part-[0-9]` is kept whole.

  Args:
    path: A matched DBFS path.
  """
  while path and path[-1] in _CLOSERS:
    closer = path[-1]
    if path.count(_CLOSERS[closer]) >= path.count(closer):
      break
    path = path[:-1].rstrip(_TRAILING_PUNCTUATION)
  return path


def write_mirror_file(
    output_dir: pathlib.Path, relpath: pathlib.PurePosixPath, data: bytes
) -> pathlib.Path:
  """Atomically writes `data` to `output_dir/relpath`, replacing any old file.

  The data goes to a temporary file in the same directory, which is then
  renamed over the target, so readers never see a partial file. The file is
  readable by its owner only (mode 0600), because exported code can hold
  credentials.

  Args:
    output_dir: The loader's output directory.
    relpath: The mirror path, from `mirror_relpath`.
    data: The file content.

  Returns:
    The path of the written file.

  Raises:
    ValueError: If `relpath` is absolute or leads outside `output_dir`.
    OSError: If the file cannot be written.
  """
  target = output_dir / relpath
  if relpath.is_absolute() or not target.resolve().is_relative_to(
      output_dir.resolve()
  ):
    raise ValueError(f"Mirror path escapes {output_dir}: {relpath}")
  target.parent.mkdir(parents=True, exist_ok=True)
  handle, temp_name = tempfile.mkstemp(
      dir=target.parent, prefix=f".{target.name}.", suffix=".tmp"
  )
  try:
    with os.fdopen(handle, "wb") as temp_file:
      temp_file.write(data)
    os.replace(temp_name, target)
  except BaseException:
    pathlib.Path(temp_name).unlink(missing_ok=True)
    raise
  return target


def hash_content(data: bytes) -> str:
  """Returns the SHA-256 hex digest of `data`."""
  return hashlib.sha256(data).hexdigest()


def strip_notebook_header(
    data: bytes, language: str | None
) -> tuple[bytes, bool]:
  """Removes the `Databricks notebook source` line of a SOURCE export.

  The `COMMAND ----------` cell separators are kept for the notebook splitter.

  Args:
    data: The exported notebook.
    language: The notebook language in any case, which selects the comment style
      of the header; None (or an unknown language) accepts any of them.

  Returns:
    The content without the header line, and whether a header was found.
    Content without a header is returned unchanged.
  """
  first_line, newline, rest = data.partition(b"\n")
  expected_header = _NOTEBOOK_HEADERS.get((language or "").upper())
  headers = (
      {expected_header}
      if expected_header is not None
      else _ALL_NOTEBOOK_HEADERS
  )
  if first_line.rstrip(b"\r") in headers:
    return (rest if newline else b""), True
  return data, False


_KERNEL_NAME_LANGUAGES = types.MappingProxyType({
    "python": "PYTHON",
    "python2": "PYTHON",
    "python3": "PYTHON",
    "py": "PYTHON",
    "sql": "SQL",
    "scala": "SCALA",
    "r": "R",
    "ir": "R",
})


def ipynb_notebook_language(notebook: Mapping[str, object]) -> str | None:
  """Returns the language declared in parsed `.ipynb` JSON `notebook`, or None.

  Looks at `metadata.language_info.name`, then `metadata.kernelspec.language`,
  then the Databricks
  `metadata["application/vnd.databricks.v1+notebook"].language`,
  then `metadata.kernelspec.name` (normalizing kernel names like `python3` or
  `ir`).

  Args:
    notebook: The decoded top-level `.ipynb` JSON mapping.

  Returns:
    The first language found, in upper case like `WorkspaceObject.language`
    (e.g. `PYTHON`), or None if there is none.
  """
  metadata = notebook.get("metadata")
  if not isinstance(metadata, Mapping):
    return None
  for section, key in (
      ("language_info", "name"),
      ("kernelspec", "language"),
      (_DATABRICKS_NOTEBOOK_METADATA, "language"),
  ):
    values = metadata.get(section)
    language = values.get(key) if isinstance(values, Mapping) else None
    if isinstance(language, str) and language.strip():
      return language.strip().upper()
  kernelspec = metadata.get("kernelspec")
  kernel_name = (
      kernelspec.get("name") if isinstance(kernelspec, Mapping) else None
  )
  if isinstance(kernel_name, str) and kernel_name.strip():
    normalized = kernel_name.strip().lower()
    return _KERNEL_NAME_LANGUAGES.get(normalized, kernel_name.strip().upper())
  return None


def ipynb_language(data: bytes) -> str | None:
  """Returns the language of a Jupyter notebook, or None if it is unknown.

  Looks at `metadata.language_info.name`, then `metadata.kernelspec.language`,
  then the Databricks
  `metadata["application/vnd.databricks.v1+notebook"].language`, then
  `metadata.kernelspec.name`.

  Args:
    data: The `.ipynb` file content.

  Returns:
    The first language found, in upper case like `WorkspaceObject.language`
    (e.g. `PYTHON`), or None if there is none or `data` is not a JSON
    notebook.
  """
  notebook = parse_ipynb_object(data)
  if notebook is None:
    return None
  return ipynb_notebook_language(notebook)


def parse_ipynb_object(data: bytes) -> Mapping[str, object] | None:
  """Returns `.ipynb` file content parsed as a JSON object, or None.

  Args:
    data: The `.ipynb` file content.

  Returns:
    The parsed object, or None if `data` is not JSON or not a JSON object.
  """
  try:
    notebook = json.loads(data)
  except (ValueError, RecursionError):  # RecursionError: very deep nesting.
    return None
  return notebook if isinstance(notebook, Mapping) else None


def code_unit_node(
    workspace_id: int | str,
    obj: workspace_api.WorkspaceObject,
    *,
    relpath: pathlib.PurePosixPath | None,
    content_hash: str | None,
    repo: workspace_api.RepoInfo | None,
    error: str | None,
    notebook_source: bool,
    redacted_lines: int | None = None,
) -> model.Node:
  """Returns the `code_unit` node of an exported (or failed) object.

  `attrs["source"]` is `repo` only when the Git folder's metadata (`repo`) was
  resolved; an object in a Git folder whose metadata could not be read gets
  `workspace`, like any other workspace object.

  Args:
    workspace_id: The workspace of `obj`.
    obj: The workspace object.
    relpath: The mirror path, relative to the output directory; ignored if the
      export failed.
    content_hash: The SHA-256 of the mirrored bytes; ignored if the export
      failed.
    repo: The Git folder `obj` lives in, if any.
    error: Why the export failed, or None if it succeeded.
    notebook_source: Whether a `Databricks notebook source` header was stripped
      from the export.
    redacted_lines: How many dumper marker lines were repaired in the export
      (see `ipynb_repair`); 0 or None if none, and ignored if the export failed.
      Stored as None rather than 0.

  Raises:
    ValueError: If the export succeeded but `relpath` or `content_hash` is
      None, or the path is not absolute.
  """
  if error is None and (relpath is None or content_hash is None):
    raise ValueError(f"Exported {obj.path!r} needs relpath and content_hash")
  exported = error is None
  # Keys that do not apply are None rather than missing: the store merges
  # attrs as a JSON merge patch, where only None removes a stored value.
  attrs: dict[str, object] = {
      "path": obj.path,
      "source": "workspace" if repo is None else "repo",
      "object_type": obj.object_type,
      "language": obj.language,
      "size": obj.size,
      "modified_at": obj.modified_at,
      "object_id": obj.object_id,
      "local_path": (
          relpath.as_posix() if exported and relpath is not None else None
      ),
      "export_status": (
          ExportStatus.EXPORTED if exported else ExportStatus.FAILED
      ),
      "export_error": error,
      "notebook_source": notebook_source,
      "redacted_lines": (redacted_lines or None) if exported else None,
      "repo": None if repo is None else _repo_attrs(repo),
      "deleted": None,
  }
  return model.Node(
      id=ids.code_unit(workspace_id, obj.path),
      kind=model.NodeKind.CODE_UNIT,
      created_stage=S0_STAGE,
      workspace_id=str(workspace_id),
      name=pathlib.PurePosixPath(obj.path).name,
      attrs=attrs,
      content_hash=content_hash if exported else None,
  )


def _repo_attrs(repo: workspace_api.RepoInfo) -> dict[str, object]:
  """Returns the `repo` attrs of a code unit in Git folder `repo`."""
  return {
      "id": repo.repo_id,
      "url": repo.url,
      "provider": repo.provider,
      "branch": repo.branch,
      "head_commit": repo.head_commit,
      "sparse_checkout": list(repo.sparse_checkout),
  }


@dataclasses.dataclass(frozen=True)
class PreviousUnit:
  """What an earlier run stored for one code unit.

  Attributes:
    node_id: The `code_unit` node ID.
    content_hash: The SHA-256 of the mirrored bytes; None unless the last export
      succeeded (the store keeps an older hash after a failure).
    modified_at: The object's `modified_at` (epoch milliseconds) at export.
    repo_id: The Git folder's repo ID at export, if in a resolved Git folder.
    head_commit: The Git folder's HEAD commit at export, if in a Git folder.
    local_path: The mirror path relative to the output directory, if any.
    export_status: The outcome of the last export; None if unknown.
    deleted: Whether the stored node was marked deleted by an earlier run.
  """

  node_id: str
  content_hash: str | None
  modified_at: int | None
  repo_id: int | None
  head_commit: str | None
  local_path: str | None
  export_status: ExportStatus | None
  deleted: bool = False


def load_previous_units(
    graph: store.GraphStore, workspace_id: int | str
) -> dict[str, PreviousUnit]:
  """Returns the stored `code_unit` nodes of one workspace, by node ID.

  Args:
    graph: The graph store; only read.
    workspace_id: The workspace whose code units to read.
  """
  rows = graph.connection.execute(
      "SELECT id, content_hash, attrs FROM node"
      " WHERE kind = ? AND workspace_id = ?",
      [model.NodeKind.CODE_UNIT.value, str(workspace_id)],
  ).fetchall()
  previous: dict[str, PreviousUnit] = {}
  for node_id, stored_hash, attrs_json in rows:
    attrs = json.loads(attrs_json)
    if not isinstance(attrs, dict):
      attrs = {}
    repo = attrs.get("repo")
    if not isinstance(repo, dict):
      repo = {}
    export_status = _export_status(attrs.get("export_status"))
    deleted_attr = attrs.get("deleted")
    previous[node_id] = PreviousUnit(
        node_id=node_id,
        content_hash=(
            stored_hash if export_status == ExportStatus.EXPORTED else None
        ),
        modified_at=_optional_int(attrs.get("modified_at")),
        repo_id=_optional_int(repo.get("id")),
        head_commit=_optional_str(repo.get("head_commit")),
        local_path=_optional_str(attrs.get("local_path")),
        export_status=export_status,
        deleted=isinstance(deleted_attr, bool) and deleted_attr,
    )
  return previous


def is_mirror_file(output_dir: pathlib.Path, local_path: str | None) -> bool:
  """Returns whether `local_path` is an existing file inside `output_dir`."""
  if not local_path:
    return False
  relpath = pathlib.PurePosixPath(local_path)
  if relpath.is_absolute():
    return False
  target = output_dir / relpath
  return (
      target.resolve().is_relative_to(output_dir.resolve()) and target.is_file()
  )


def needs_export(
    obj: workspace_api.WorkspaceObject,
    previous: PreviousUnit | None,
    *,
    repo: workspace_api.RepoInfo | None,
    output_dir: pathlib.Path,
    relpath: pathlib.PurePosixPath | None = None,
) -> bool:
  """Returns whether `obj` must be exported again.

  An object is exported again if it is new, its last export failed or was
  marked deleted, its `modified_at` changed or is unknown, it moved into, out
  of or between resolved Git folders, its Git folder's HEAD commit changed, or
  its mirror file is missing.

  Args:
    obj: The object as listed now.
    previous: What the last run stored for it, or None if nothing.
    repo: The Git folder `obj` lives in now, if resolved.
    output_dir: The loader's output directory, which holds the mirror.
    relpath: The mirror path assigned now, if known; a changed path triggers a
      re-export.
  """
  if (
      previous is None
      or previous.deleted
      or previous.export_status != ExportStatus.EXPORTED
      or previous.content_hash is None
  ):
    return True
  if obj.modified_at is None or obj.modified_at != previous.modified_at:
    return True
  current_repo = (
      (None, None) if repo is None else (repo.repo_id, repo.head_commit)
  )
  if current_repo != (previous.repo_id, previous.head_commit):
    return True
  if relpath is not None and previous.local_path != relpath.as_posix():
    return True
  return not is_mirror_file(output_dir, previous.local_path)


def _optional_int(value: object) -> int | None:
  """Returns `value` if it is an integer (not a bool), else None."""
  return (
      value if isinstance(value, int) and not isinstance(value, bool) else None
  )


def _export_status(value: object) -> ExportStatus | None:
  """Returns `value` as an `ExportStatus`, or None if it is not one."""
  try:
    return ExportStatus(value) if isinstance(value, str) else None
  except ValueError:
    return None


def _optional_str(value: object) -> str | None:
  """Returns `value` if it is a string, else None."""
  return value if isinstance(value, str) else None
