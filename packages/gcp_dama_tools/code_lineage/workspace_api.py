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

"""Workspace and Repos API wrappers for the S0 code loader.

`WorkspaceApi` lists a Databricks workspace tree (in parallel, breadth first),
exports notebooks and files in SOURCE format, reads Git folder (repo)
metadata, and reads DBFS files. It sends requests through any `JsonClient`,
such as `rest_client.RestClient`. The thread-pool shutdown is ported from
the `dbx-dumper` tool (`concurrency.py`).
"""

import base64
import binascii
import bisect
import collections
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
import concurrent.futures
import contextlib
import dataclasses
import functools
import http
import operator
import re
import types
from typing import NamedTuple, Protocol

from . import ids
from . import rest_retry

_LIST_PATH = "/api/2.0/workspace/list"
_EXPORT_PATH = "/api/2.0/workspace/export"
_REPOS_PATH = "/api/2.0/repos"
_DBFS_GET_STATUS_PATH = "/api/2.0/dbfs/get-status"
_DBFS_READ_PATH = "/api/2.0/dbfs/read"
# The largest `length` that `GET /api/2.0/dbfs/read` accepts (1 MiB).
_DBFS_READ_CHUNK = 1_048_576
# Marks a DBFS file over the caller's limit, so that `ApiError.too_large` is
# set; the same code the API gives for a `length` over its limit.
_DBFS_TOO_LARGE_ERROR_CODE = "MAX_READ_SIZE_EXCEEDED"
_DIRECTORY = "DIRECTORY"
_REPO = "REPO"
# `WorkspaceObject.object_type` of notebooks and of workspace files.
NOTEBOOK = "NOTEBOOK"
FILE = "FILE"
# Deleted objects in user homes; never exported.
_TRASH = re.compile(r"^/Users/[^/]+/\.Trash(/|$)")
# Listing failures that concern only one folder; `walk` records them and goes
# on. Any other failure (401, a token refresh error, ...) stops the walk.
_PER_FOLDER_STATUSES = frozenset(
    {http.HTTPStatus.FORBIDDEN, http.HTTPStatus.NOT_FOUND}
)


class JsonClient(Protocol):
  """Sends a GET request and returns the JSON object it answers."""

  def get_json(
      self, path: str, params: Mapping[str, str] | None = None
  ) -> dict[str, object]:
    """Returns the decoded JSON object of `GET <path>`.

    Args:
      path: The API path.
      params: Query parameters, if any.

    Raises:
      rest_retry.ApiError: If the request fails.
    """
    ...


@dataclasses.dataclass(frozen=True)
class WorkspaceObject:
  """One entry of `GET /api/2.0/workspace/list`.

  Attributes:
    path: The absolute workspace path.
    object_type: `NOTEBOOK`, `FILE`, `DIRECTORY`, `REPO`, `LIBRARY`, ...
    object_id: The workspace object ID, if reported.
    language: The notebook language (`PYTHON`, `SQL`, `SCALA`, `R`), if any.
    size: The size in bytes, if reported (files only).
    modified_at: The last modification time in epoch milliseconds, if reported.
    is_git_folder: Whether this is the root of a Git folder, reported either as
      `REPO` or as a `DIRECTORY` with `directory_info.is_git_folder`.
  """

  path: str
  object_type: str
  object_id: int | None = None
  language: str | None = None
  size: int | None = None
  modified_at: int | None = None
  is_git_folder: bool = False


@dataclasses.dataclass(frozen=True)
class RepoInfo:
  """A Git folder as reported by the Repos API.

  Attributes:
    repo_id: The repo ID (the Git folder's workspace object ID).
    path: The workspace path of the Git folder, if reported.
    url: The remote Git URL, if reported.
    provider: The Git provider, e.g. `gitHub`, if reported.
    branch: The checked-out branch; None for a detached HEAD.
    head_commit: The checked-out commit SHA, if reported.
    sparse_checkout: The sparse checkout patterns; empty for a full checkout.
  """

  repo_id: int
  path: str | None = None
  url: str | None = None
  provider: str | None = None
  branch: str | None = None
  head_commit: str | None = None
  sparse_checkout: tuple[str, ...] = ()


@dataclasses.dataclass(frozen=True)
class WalkError:
  """A folder whose listing failed during `WorkspaceApi.walk`.

  Attributes:
    path: The absolute workspace path of the folder.
    error: The 403 or 404 error of its listing.
  """

  path: str
  error: rest_retry.PermanentApiError


@dataclasses.dataclass(frozen=True)
class WalkResult:
  """The outcome of `WorkspaceApi.walk`, each part sorted by path.

  Attributes:
    objects: Every object that is not a folder (notebooks, files, ...).
    git_folders: The Git folder roots found, in either shape.
    errors: Folders that could not be listed; their contents are missing.
  """

  objects: tuple[WorkspaceObject, ...]
  git_folders: tuple[WorkspaceObject, ...]
  errors: tuple[WalkError, ...]


@dataclasses.dataclass(frozen=True)
class DbfsStatus:
  """The status of a DBFS path, from `GET /api/2.0/dbfs/get-status`.

  Attributes:
    path: The path in the `/a` form.
    size: The file size in bytes, if reported.
    modification_time: The last modification time in epoch milliseconds, if
      reported.
    is_dir: Whether the path is a directory.
  """

  path: str
  size: int | None = None
  modification_time: int | None = None
  is_dir: bool = False


class WorkspaceApi:
  """Reads the workspace tree, exports code, and reads Git folders and DBFS."""

  def __init__(self, client: JsonClient):
    """Initializes the API over `client`, which may be shared by threads.

    Args:
      client: Thread-safe client for Databricks REST `GET` requests.
    """
    self._client = client

  def list_dir(self, path: str) -> list[WorkspaceObject]:
    """Returns the direct children of the workspace folder `path`.

    Args:
      path: The absolute workspace path of the folder.

    Raises:
      rest_retry.ApiError: If the listing fails or is malformed.
    """
    payload = self._client.get_json(_LIST_PATH, {"path": path})
    entries = payload.get("objects", [])
    if not isinstance(entries, list):
      raise rest_retry.PermanentApiError(
          f"Malformed listing of {path}", path=_LIST_PATH
      )
    return [_workspace_object(entry, path) for entry in entries]

  def walk(
      self,
      roots: Sequence[str],
      *,
      exclude: Iterable[str] = (),
      max_workers: int = 1,
  ) -> WalkResult:
    """Lists everything under `roots`, breadth first, in `max_workers` threads.

    Recurses into `DIRECTORY` and `REPO` entries, Git folders included. Paths
    under an `exclude` prefix and under `/Users/<user>/.Trash` are skipped,
    and each folder is listed once even when roots overlap. At most
    `max_workers` listings are in flight at a time.

    Only children are checked for being Git folder roots: a root that is
    itself a Git folder, or lies inside one, is not reported in
    `WalkResult.git_folders`.

    Args:
      roots: The folders to list.
      exclude: Path prefixes or globs to skip, e.g. `/Shared/archive` or
        `/**/.git/**`; empty entries are ignored.
      max_workers: The number of listing threads; must be >= 1.

    Returns:
      The objects, Git folders and failed folders found.

    Raises:
      TypeError: If `roots` or `exclude` is a single string.
      ValueError: If `max_workers` is below 1.
      rest_retry.ApiError: If listing a root fails, or listing any folder
        fails with anything but a 403 or 404. A 403 or 404 on a folder below
        a root goes into `WalkResult.errors` instead.
    """
    if isinstance(roots, str) or isinstance(exclude, str):
      # A str is a Sequence[str] too, but walking its characters is a bug.
      raise TypeError("roots and exclude must be collections of paths, not str")
    if max_workers < 1:
      raise ValueError(f"max_workers must be >= 1, got {max_workers}")
    walk = _Walk(self.list_dir, _PathFilter.from_exclude(exclude))
    return walk.run(roots, max_workers)

  def export_source(self, path: str) -> bytes:
    """Returns the SOURCE export of the notebook or file at `path`.

    Args:
      path: The absolute workspace path of the notebook or file.

    Raises:
      rest_retry.ApiError: If the export fails; `too_large` is set when the
        object is over the 10 MiB export limit. A response without valid
        base64 `content` is a `PermanentApiError` ("corrupt export").
    """
    payload = self._client.get_json(
        _EXPORT_PATH, {"path": path, "format": "SOURCE"}
    )
    content = payload.get("content")
    if not isinstance(content, str):
      raise rest_retry.PermanentApiError(
          f"Corrupt export of {path}: no content", path=_EXPORT_PATH
      )
    return _decode_base64(
        content, error_prefix=f"Corrupt export of {path}", api_path=_EXPORT_PATH
    )

  def list_repos(self) -> list[RepoInfo]:
    """Returns every repo of `GET /api/2.0/repos`, following its pages.

    Without a path prefix the API returns only Git folders under `/Repos`;
    Git folders elsewhere (such as in user homes) or created with the Git CLI
    can be missing. Use `get_repo` for Git folders that `walk` finds but this
    list omits.

    Raises:
      rest_retry.ApiError: If a page fails, is malformed, or repeats a page
        token.
    """
    repos: list[RepoInfo] = []
    params: dict[str, str] = {}
    seen_tokens: set[str] = set()
    while True:
      payload = self._client.get_json(_REPOS_PATH, params)
      entries = payload.get("repos", [])
      if not isinstance(entries, list):
        raise rest_retry.PermanentApiError(
            "Malformed repo list", path=_REPOS_PATH
        )
      repos.extend(_repo_info(entry, _REPOS_PATH) for entry in entries)
      token = payload.get("next_page_token")
      if not isinstance(token, str) or not token:
        return repos
      if token in seen_tokens:
        raise rest_retry.PermanentApiError(
            f"Repo list repeats page token {token!r}", path=_REPOS_PATH
        )
      seen_tokens.add(token)
      params = {"next_page_token": token}

  def get_repo(self, repo_id: int) -> RepoInfo:
    """Returns the repo with ID `repo_id`.

    Args:
      repo_id: The repo ID, which is the Git folder's workspace object ID.

    Raises:
      rest_retry.ApiError: If the request fails, e.g. a `PermanentApiError`
        for an unknown ID (404) or a missing permission (403).
    """
    api_path = f"{_REPOS_PATH}/{repo_id}"
    return _repo_info(self._client.get_json(api_path), api_path)

  def dbfs_get_status(self, path: str) -> DbfsStatus:
    """Returns the status of the DBFS file or directory at `path`.

    Args:
      path: The DBFS path, as `dbfs:/a`, `/dbfs/a` or `/a`; `/a` is sent.

    Raises:
      ValueError: If `path` is relative or empty.
      rest_retry.ApiError: If the request fails, e.g. a `PermanentApiError`
        with `RESOURCE_DOES_NOT_EXIST` (404) for a missing path.
    """
    api_path = ids.normalize_dbfs_path(path)
    payload = self._client.get_json(_DBFS_GET_STATUS_PATH, {"path": api_path})
    return DbfsStatus(
        path=_string(payload, "path") or api_path,
        size=_integer(payload, "file_size"),
        modification_time=_integer(payload, "modification_time"),
        is_dir=_boolean(payload, "is_dir"),
    )

  def dbfs_read(
      self, path: str, *, max_bytes: int, size: int | None = None
  ) -> bytes:
    """Returns the content of the DBFS file at `path`, read in 1 MiB chunks.

    Reading stops at a chunk of 0 bytes or, when `size` is given, once `size`
    bytes have been read.

    Args:
      path: The DBFS path, as `dbfs:/a`, `/dbfs/a` or `/a`; `/a` is sent.
      max_bytes: The largest file to read.
      size: The file size from `dbfs_get_status`, if known; saves the final
        empty read and rejects a file over `max_bytes` before reading.

    Raises:
      ValueError: If `path` is relative or empty.
      rest_retry.ApiError: If a request fails (e.g. 404 for a missing path, or
        400 `INVALID_PARAMETER_VALUE` for a directory), or a response is
        malformed. A file over `max_bytes` raises a `PermanentApiError` with
        `too_large` set.
    """
    api_path = ids.normalize_dbfs_path(path)
    if size is not None and size > max_bytes:
      raise _dbfs_too_large(api_path, max_bytes)
    content = bytearray()
    while size is None or len(content) != size:
      chunk = self._dbfs_read_chunk(api_path, offset=len(content))
      if not chunk:
        break
      content += chunk
      if len(content) > max_bytes:
        raise _dbfs_too_large(api_path, max_bytes)
    return bytes(content)

  def _dbfs_read_chunk(self, api_path: str, *, offset: int) -> bytes:
    """Returns up to `_DBFS_READ_CHUNK` bytes of `api_path` from `offset`."""
    payload = self._client.get_json(
        _DBFS_READ_PATH,
        {
            "path": api_path,
            "offset": str(offset),
            "length": str(_DBFS_READ_CHUNK),
        },
    )
    bytes_read = _integer(payload, "bytes_read")
    data = payload.get("data", "")
    if bytes_read is None or not isinstance(data, str):
      raise rest_retry.PermanentApiError(
          f"Malformed DBFS read of {api_path}", path=_DBFS_READ_PATH
      )
    chunk = _decode_base64(
        data,
        error_prefix=f"Corrupt DBFS read of {api_path}",
        api_path=_DBFS_READ_PATH,
    )
    if len(chunk) != bytes_read:
      raise rest_retry.PermanentApiError(
          f"Corrupt DBFS read of {api_path}: {len(chunk)} bytes, expected"
          f" {bytes_read}",
          path=_DBFS_READ_PATH,
      )
    return chunk


_GLOB_CHARS = frozenset({"*", "?", "["})


class _Step(NamedTuple):
  """One step of a compiled glob.

  Attributes:
    char: The one char that the step consumes: a literal char, `_ANY`,
      `_NOT_SLASH` or a `[...]` class; None if it consumes none.
    repeat: Whether the step consumes any run of `char` chars, as `*` does.
    skip: How many next steps a step that consumes nothing may jump over.
  """

  char: str | re.Pattern[str] | None
  repeat: bool = False
  skip: int = 0


# Wildcards as multi-char strings, so no path char ever equals one.
_ANY = "**"
_NOT_SLASH = "[^/]"
_SLASH = _Step("/")
# `/**/` is the regex `(?:/|/.+/)` and a trailing `/**` is `(?:/.*)?`.
_FIXED_GLOB_TOKENS = types.MappingProxyType({
    "/**/": (
        _SLASH,
        _Step(None, skip=3),
        _Step(_ANY),
        _Step(_ANY, True),
        _SLASH,
    ),
    "/**": (_Step(None, skip=2), _SLASH, _Step(_ANY, True)),
    "**": (_Step(_ANY, True),),
    "*": (_Step(_NOT_SLASH, True),),
    "?": (_Step(_NOT_SLASH),),
})


def _normalize_pattern(raw: str) -> str | None:
  """Returns `raw` stripped and without a trailing slash, or None if empty."""
  cleaned = raw.strip()
  return (cleaned.rstrip("/") or "/") if cleaned else None


class _Glob:
  """A compiled workspace path glob, matched in O(|path| * |glob|) per path.

  A match tracks the set of steps reached (an NFA) instead of backtracking as
  `re` does, so no glob from an untrusted spec takes exponential time; `_glob`
  bounds |glob| by `_MAX_GLOB_CHARS`. The glob's literal runs must appear in
  `path` in order, so most paths are rejected by `str.find` before the NFA.
  """

  def __init__(self, steps: Sequence[_Step], literals: Iterable[str] = ()):
    """Initializes the glob that runs `steps`, with its literal runs in order."""
    self._steps = tuple(steps)
    self._literals = tuple(literals)
    # The char of each step, and None for the end, which consumes nothing.
    self._chars = tuple(step.char for step in self._steps) + (None,)
    # Each step's closure, so a match never walks steps that consume nothing.
    self._reach = tuple(map(self._closure, range(len(steps) + 1)))
    # The steps reached after each step consumes a char.
    self._next = tuple(
        self._reach[index if step.repeat else index + 1]
        for index, step in enumerate(self._steps)
    )

  def _closure(self, start: int) -> frozenset[int]:
    """Returns the end and the steps that consume a char, from `start`."""
    # Steps only lead forward, and the next step of a skip step consumes one
    # char, so the walk ends and never reaches a step twice.
    reached: set[int] = set()
    pending = [start]
    while pending:
      index = pending.pop()
      if index == len(self._steps):
        reached.add(index)
        continue
      step = self._steps[index]
      if step.char is None:
        pending += (index + 1, index + 1 + step.skip)
        continue
      reached.add(index)
      if step.repeat:
        pending.append(index + 1)
    return frozenset(reached)

  def fullmatch(self, path: str) -> bool:
    """Returns whether the whole of `path` matches the glob."""
    start = 0
    for literal in self._literals:
      start = path.find(literal, start)
      if start < 0:
        return False
      start += len(literal)
    states = self._reach[0]
    for char in path:
      advanced: set[int] = set()
      for index in states:
        want = self._chars[index]
        if (
            want == char
            or want == _ANY
            or (want == _NOT_SLASH and char != "/")
            or (isinstance(want, re.Pattern) and want.fullmatch(char))
        ):
          advanced |= self._next[index]
      if not advanced:
        return False
      states = advanced
    return len(self._steps) in states


# The longest glob compiled, so a match costs at most O(|path| * 4096).
_MAX_GLOB_CHARS = 4096
# One step that consumes a char but matches none ("" equals no char), so no
# path matches.
_NO_MATCH = _Glob((_Step(""),))


def _glob_tokens(pattern: str) -> Iterator[str]:
  """Splits a glob into `_token_steps` tokens in one linear pass."""
  # As in `fnmatch`, a `[` or `[!` class ends at the first `]` after its first
  # char, so a leading `]` is a member; with no such `]`, `[` is a literal.
  # `close` caches the next `]` (-1: none), so no `[` rescans `pattern`.
  close = 0
  index = 0
  while index < len(pattern):
    token = pattern[index]
    if pattern.startswith("/**/", index):
      token = "/**/"
    elif pattern.startswith("/**", index) and index + 3 == len(pattern):
      token = "/**"
    elif pattern.startswith("**", index):
      token = "**"
    elif token == "[":
      start = index + 2 if pattern.startswith("[!", index) else index + 1
      if 0 <= close <= start:
        close = pattern.find("]", start + 1)
      if close > start:
        token = pattern[index : close + 1]
    yield token
    index += len(token)


def _token_steps(token: str) -> Iterator[_Step]:
  """Yields the steps of one `_glob_tokens` token."""
  if (fixed := _FIXED_GLOB_TOKENS.get(token)) is not None:
    yield from fixed
    return
  if len(token) == 1:
    yield _Step(token)
    return
  inner = token[1:-1]
  negated = inner.startswith("!")
  # Escapes every char but `-`, so `]`, `^`, `\`, `[` and `&` are plain members
  # and only ranges stay special.
  body = "".join(
      c if c == "-" else re.escape(c) for c in (inner[1:] if negated else inner)
  )
  try:
    char_class = re.compile(f"[{'^' if negated else ''}{body}]")
  except re.error:  # As literal chars, with `*` and `?` still wildcards.
    for ch in token:
      yield from _token_steps(ch)
    return
  yield _Step(char_class)


@functools.lru_cache(maxsize=256)
def _glob(pattern: str) -> _Glob:
  """Compiles a workspace path glob (`*`, `?`, `[...]`, `**`).

  A pattern longer than `_MAX_GLOB_CHARS` gives `_NO_MATCH`, so no path,
  not even `""`, matches it.
  """
  if len(pattern) > _MAX_GLOB_CHARS:
    return _NO_MATCH
  steps: list[_Step] = []
  # The runs of literal tokens; any other token ends a run.
  literals = [""]
  for token in _glob_tokens(pattern):
    if len(token) == 1 and token not in _FIXED_GLOB_TOKENS:
      literals[-1] += token
    elif literals[-1]:
      literals.append("")
    for step in _token_steps(token):
      if step.repeat and steps and steps[-1].repeat:
        # One step for a run of `*`/`**`, so reaching steps stays linear.
        wider = _ANY if _ANY in (step.char, steps[-1].char) else step.char
        steps[-1] = _Step(wider, True)
      else:
        steps.append(step)
  return _Glob(steps, filter(None, literals))


def has_glob_magic(pattern: str) -> bool:
  """Returns whether `pattern` contains any glob wildcard (`*`, `?`, `[`)."""
  return any(ch in pattern for ch in _GLOB_CHARS)


def matches_any_glob(path: str, patterns: Iterable[str]) -> bool:
  """Returns whether `path` matches any workspace glob pattern in `patterns`."""
  for raw in patterns:
    normalized = _normalize_pattern(raw)
    if normalized is not None and _glob(normalized).fullmatch(path):
      return True
  return False


def matching_glob_paths(sorted_paths: Sequence[str], pattern: str) -> list[str]:
  """Returns elements of `sorted_paths` matching workspace glob `pattern`."""
  normalized = _normalize_pattern(pattern)
  if normalized is None:
    return []
  compiled = _glob(normalized)
  first_magic = min(
      (idx for idx, ch in enumerate(normalized) if ch in _GLOB_CHARS),
      default=len(normalized),
  )
  prefix = normalized[:first_magic]
  if (
      prefix.endswith("/")
      and len(prefix) > 1
      and normalized[first_magic:].startswith("**")
  ):
    # `a/**/b` can also match `a/b`, so keep the directory name without `/`.
    prefix = prefix[:-1]
  start = bisect.bisect_left(sorted_paths, prefix) if prefix else 0
  matches: list[str] = []
  for idx in range(start, len(sorted_paths)):
    candidate = sorted_paths[idx]
    if prefix and not candidate.startswith(prefix):
      break
    if compiled.fullmatch(candidate):
      matches.append(candidate)
  return matches


def path_excluder(exclude: Iterable[str]) -> Callable[[str], bool]:
  """Returns `is_path_excluded(path, exclude)` as a predicate on `path`.

  The exclude patterns are parsed once, so the predicate is cheap to call for
  every folder and file of a walk.

  Args:
    exclude: Path prefixes or globs to skip; empty entries are ignored.
  """
  path_filter = _PathFilter.from_exclude(exclude)
  return lambda path: path_filter.skips(path.rstrip("/") or "/")


def is_path_excluded(path: str, exclude: Iterable[str]) -> bool:
  """Returns whether workspace `path` is skipped by `exclude`."""
  return path_excluder(exclude)(path)


@dataclasses.dataclass(frozen=True)
class _PathFilter:
  """Decides which workspace paths `walk` skips.

  Attributes:
    excluded: The excluded literal paths, without a trailing slash.
    prefixes: The excluded literal paths with a trailing slash, for contents.
    globs: Compiled glob patterns from `exclude`.
  """

  excluded: frozenset[str]
  prefixes: tuple[str, ...]
  globs: tuple[_Glob, ...] = ()

  @classmethod
  def from_exclude(cls, exclude: Iterable[str]) -> "_PathFilter":
    """Builds the filter for `exclude`, ignoring empty prefixes."""
    literals: set[str] = set()
    globs: dict[_Glob, None] = {}  # Deduplicated, in order.
    for raw in exclude:
      normalized = _normalize_pattern(raw)
      if normalized is None:
        continue
      if has_glob_magic(normalized):
        globs[_glob(normalized)] = None
        if "*" not in normalized and "?" not in normalized:
          # A literal folder name containing `[` (e.g. `/Shared/archive [old]`)
          # should still skip the folder and its descendants as a prefix.
          literals.add(normalized)
      else:
        literals.add(normalized)
    excluded = frozenset(literals)
    prefixes = tuple(
        "/" if path == "/" else f"{path}/" for path in sorted(excluded)
    )
    return cls(excluded, prefixes, tuple(globs))

  def skips(self, path: str) -> bool:
    """Returns whether `path` is in the trash or excluded."""
    return (
        _TRASH.match(path) is not None
        or path in self.excluded
        or path.startswith(self.prefixes)
        or any(glob.fullmatch(path) for glob in self.globs)
    )


class _Walk:
  """The state of one `WorkspaceApi.walk`."""

  def __init__(
      self,
      list_dir: Callable[[str], list[WorkspaceObject]],
      path_filter: _PathFilter,
  ):
    """Initializes an empty walk that lists folders with `list_dir`."""
    self._list_dir = list_dir
    self._filter = path_filter
    # Folders to list, as (path, is_root), and every folder ever queued.
    self._queue: collections.deque[tuple[str, bool]] = collections.deque()
    self._queued: set[str] = set()
    self._seen: set[str] = set()
    self._objects: list[WorkspaceObject] = []
    self._git_folders: list[WorkspaceObject] = []
    self._errors: list[WalkError] = []

  def run(self, roots: Sequence[str], max_workers: int) -> WalkResult:
    """Lists `roots` and everything below them; see `WorkspaceApi.walk`."""
    for root in roots:
      self._enqueue(root, is_root=True)
    pending: dict[
        concurrent.futures.Future[list[WorkspaceObject]], tuple[str, bool]
    ] = {}
    with _thread_pool(max_workers) as pool:
      while self._queue or pending:
        while self._queue and len(pending) < max_workers:
          path, is_root = self._queue.popleft()
          pending[pool.submit(self._list_dir, path)] = (path, is_root)
        done, _ = concurrent.futures.wait(
            pending, return_when=concurrent.futures.FIRST_COMPLETED
        )
        for future in done:
          path, is_root = pending.pop(future)
          self._collect(path, is_root, future)
    by_path = operator.attrgetter("path")
    return WalkResult(
        objects=tuple(sorted(self._objects, key=by_path)),
        git_folders=tuple(sorted(self._git_folders, key=by_path)),
        errors=tuple(sorted(self._errors, key=by_path)),
    )

  def _enqueue(self, path: str, *, is_root: bool) -> None:
    """Queues folder `path` (trailing slash removed) if new and not skipped."""
    key = path.rstrip("/") or "/"
    if key in self._queued or self._filter.skips(key):
      return
    self._queued.add(key)
    self._queue.append((key, is_root))

  def _collect(
      self,
      path: str,
      is_root: bool,
      future: concurrent.futures.Future[list[WorkspaceObject]],
  ) -> None:
    """Sorts the listing of `path` into objects, Git folders and subfolders."""
    try:
      children = future.result()
    except rest_retry.PermanentApiError as error:
      if is_root or error.status not in _PER_FOLDER_STATUSES:
        raise
      self._errors.append(WalkError(path, error))
      return
    for child in children:
      if child.path in self._seen or self._filter.skips(child.path):
        continue
      self._seen.add(child.path)
      if child.is_git_folder:
        self._git_folders.append(child)
      if child.object_type in (_DIRECTORY, _REPO):
        self._enqueue(child.path, is_root=False)
      else:
        self._objects.append(child)


@contextlib.contextmanager
def _thread_pool(
    max_workers: int,
) -> Iterator[concurrent.futures.ThreadPoolExecutor]:
  """Yields a thread pool that cancels queued work if the body raises.

  Args:
    max_workers: The number of worker threads; must be >= 1.

  Yields:
    The thread pool. On a normal exit it waits for all work; on an exception
    it drops queued work and returns without waiting for running tasks.
  """
  pool = concurrent.futures.ThreadPoolExecutor(
      max_workers=max_workers, thread_name_prefix="workspace_walk"
  )
  try:
    yield pool
  except BaseException:
    pool.shutdown(wait=False, cancel_futures=True)
    raise
  pool.shutdown(wait=True)


def _workspace_object(entry: object, listed_path: str) -> WorkspaceObject:
  """Builds a `WorkspaceObject` from one entry of a listing."""
  if not isinstance(entry, dict):
    entry = {}
  path = _string(entry, "path")
  object_type = _string(entry, "object_type")
  if path is None or object_type is None:
    raise rest_retry.PermanentApiError(
        f"Malformed entry in the listing of {listed_path}", path=_LIST_PATH
    )
  directory_info = entry.get("directory_info")
  git_flag = (
      directory_info.get("is_git_folder")
      if isinstance(directory_info, dict)
      else None
  )
  is_git_folder = object_type == _REPO or (
      isinstance(git_flag, bool) and git_flag
  )
  return WorkspaceObject(
      path=path,
      object_type=object_type,
      object_id=_integer(entry, "object_id"),
      language=_string(entry, "language"),
      size=_integer(entry, "size"),
      modified_at=_integer(entry, "modified_at"),
      is_git_folder=is_git_folder,
  )


def _repo_info(entry: object, api_path: str) -> RepoInfo:
  """Builds a `RepoInfo` from one repo object of the Repos API."""
  if not isinstance(entry, dict):
    raise rest_retry.PermanentApiError(
        f"Malformed repo entry: {entry!r}", path=api_path
    )
  repo_id = _integer(entry, "id")
  if repo_id is None:
    raise rest_retry.PermanentApiError("Repo without an id", path=api_path)
  sparse_checkout = entry.get("sparse_checkout")
  patterns = (
      sparse_checkout.get("patterns")
      if isinstance(sparse_checkout, dict)
      else None
  )
  if isinstance(patterns, list):
    sparse_patterns = tuple(
        pattern for pattern in patterns if isinstance(pattern, str)
    )
  else:
    sparse_patterns = ()
  return RepoInfo(
      repo_id=repo_id,
      path=_string(entry, "path"),
      url=_string(entry, "url"),
      provider=_string(entry, "provider"),
      branch=_string(entry, "branch"),
      head_commit=_string(entry, "head_commit_id"),
      sparse_checkout=sparse_patterns,
  )


def _dbfs_too_large(
    api_path: str, max_bytes: int
) -> rest_retry.PermanentApiError:
  """Returns the error for a DBFS file over `max_bytes`, with `too_large`."""
  return rest_retry.PermanentApiError(
      f"DBFS file {api_path} is larger than {max_bytes} bytes",
      path=_DBFS_READ_PATH,
      error_code=_DBFS_TOO_LARGE_ERROR_CODE,
  )


def _decode_base64(data: str, *, error_prefix: str, api_path: str) -> bytes:
  """Returns `data` base64-decoded.

  Args:
    data: The base64 text from a response.
    error_prefix: Starts the error message, e.g. "Corrupt export of /a".
    api_path: The API path of the response, for the error.

  Raises:
    rest_retry.PermanentApiError: If `data` is not valid base64.
  """
  try:
    return base64.b64decode(data, validate=True)
  except binascii.Error as error:
    raise rest_retry.PermanentApiError(
        f"{error_prefix}: {error}", path=api_path
    ) from error


def _boolean(entry: Mapping[str, object], key: str) -> bool:
  """Returns whether `entry[key]` is the JSON boolean `true`."""
  value = entry.get(key)
  return isinstance(value, bool) and value


def _string(entry: Mapping[str, object], key: str) -> str | None:
  """Returns `entry[key]` if it is a non-empty string, else None."""
  value = entry.get(key)
  return value if isinstance(value, str) and value else None


def _integer(entry: Mapping[str, object], key: str) -> int | None:
  """Returns `entry[key]` if it is an integer (not a bool), else None."""
  value = entry.get(key)
  if isinstance(value, bool) or not isinstance(value, int):
    return None
  return value
