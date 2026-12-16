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

"""The S0 code loader: exports workspace code into `code_unit` nodes.

`load_workspace_code` exports a Databricks workspace's notebooks and files to
a local mirror and records them as `code_unit` nodes, then loads the DBFS
files that code refers to; `load_dbfs_files` loads DBFS files on their own.
`load_local_workspace_code` loads the same nodes offline from a local copy of
the workspace tree (`WorkspaceConfig.local_dir`), without DBFS files.
It writes through a `LoadSink`, which `pipeline.StageContext` satisfies.
"""

import collections
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
import concurrent.futures
import contextlib
import dataclasses
import enum
import json
import math
import pathlib
from typing import Protocol

from . import code_mirror
from . import config
from . import ids
from . import local_workspace
from . import model
from . import rest_client
from . import rest_retry
from . import store
from . import workspace_api

# The SOURCE export limit of `GET /api/2.0/workspace/export`.
_MAX_EXPORT_BYTES = 10 * 1024 * 1024
_DEFAULT_INCLUDE_EXTENSIONS = (
    ".py",
    ".sql",
    ".scala",
    ".r",
    ".sh",
    ".ipynb",
    ".json",
    ".yaml",
    ".yml",
    ".conf",
    ".cfg",
    ".ini",
    ".properties",
    ".txt",
)
_IPYNB = ".ipynb"
_REPORT_NAME = "export_report.json"
# Exports queued per worker thread, which bounds the futures held at a time.
_EXPORTS_IN_FLIGHT_PER_WORKER = 4


class LoadSink(Protocol):
  """Where the loader writes; `pipeline.StageContext` satisfies this."""

  def is_completed(self, unit_id: str) -> bool:
    """Returns whether an earlier attempt of this run already loaded it.

    Units written by `write_batch` in the current attempt do not count.

    Args:
      unit_id: The `code_unit` node ID.
    """
    ...

  def write_batch(
      self,
      units: Iterable[model.CompletedUnit],
      *,
      nodes: Iterable[model.Node],
  ) -> None:
    """Writes `nodes` and marks `units` completed, in one transaction.

    Args:
      units: The code units to mark completed for this run.
      nodes: The `code_unit` (and related) nodes to upsert.
    """
    ...


class CodeSource(Protocol):
  """Where workspace code is read from, e.g. `workspace_api.WorkspaceApi`."""

  def walk(
      self,
      roots: Sequence[str],
      *,
      exclude: Iterable[str] = (),
      max_workers: int = 1,
  ) -> workspace_api.WalkResult:
    """Lists the objects under `roots`; see `WorkspaceApi.walk`."""

  def list_repos(self) -> list[workspace_api.RepoInfo]:
    """Returns the known Git folders; see `WorkspaceApi.list_repos`."""

  def get_repo(self, repo_id: int) -> workspace_api.RepoInfo:
    """Returns one Git folder's metadata; see `WorkspaceApi.get_repo`."""

  def export_source(self, path: str) -> bytes:
    """Returns the source of one object; see `WorkspaceApi.export_source`."""


def _string_tuple(key: str, value: object) -> tuple[str, ...]:
  """Returns `value` as a tuple of strings, or raises ValueError."""
  if (
      isinstance(value, str)
      or not isinstance(value, Sequence)
      or not all(isinstance(item, str) for item in value)
  ):
    raise ValueError(f"Option {key!r} must be a list of strings, got {value!r}")
  return tuple(value)


def _positive_int(key: str, value: object) -> int:
  """Returns `value` if it is a positive int (not a bool), or raises."""
  if isinstance(value, bool) or not isinstance(value, int) or value < 1:
    raise ValueError(
        f"Option {key!r} must be a positive integer, got {value!r}"
    )
  return value


def _positive_number(key: str, value: object) -> float:
  """Returns `value` if it is a positive, finite number, or raises."""
  if (
      isinstance(value, bool)
      or not isinstance(value, (int, float))
      or not math.isfinite(value)
      or value <= 0
  ):
    raise ValueError(f"Option {key!r} must be a positive number, got {value!r}")
  return float(value)


def _absolute_paths(key: str, value: object) -> tuple[str, ...]:
  """Returns `value` as a tuple of absolute paths, or raises ValueError."""
  paths = _string_tuple(key, value)
  for path in paths:
    if not path.startswith("/"):
      raise ValueError(f"Option {key!r} needs absolute paths, got {path!r}")
  return paths


def _roots(key: str, value: object) -> tuple[str, ...]:
  """Returns `value` as a non-empty tuple of absolute paths, or raises."""
  roots = _absolute_paths(key, value)
  if not roots:
    raise ValueError(f"Option {key!r} needs at least one workspace path")
  return roots


def _dbfs_paths(key: str, value: object) -> tuple[str, ...]:
  """Returns `value` as DBFS paths (`dbfs:/a`, `/dbfs/a` or `/a`), or raises."""
  paths = _string_tuple(key, value)
  for path in paths:
    if not path.strip().startswith(("/", "dbfs:/")):
      raise ValueError(
          f"Option {key!r} needs DBFS paths like 'dbfs:/a' or '/a', got"
          f" {path!r}"
      )
  return paths


def _extensions(key: str, value: object) -> tuple[str, ...]:
  """Returns `value` as lower-case `.ext` strings, or raises ValueError."""
  extensions = _string_tuple(key, value)
  for extension in extensions:
    if (
        not extension.startswith(".")
        or len(extension) < 2
        or extension != extension.strip()
        or "." in extension[1:]
        or "/" in extension
        or "\\" in extension
    ):
      raise ValueError(
          f"Option {key!r} needs extensions like '.py', got {extension!r}"
      )
  return tuple(extension.lower() for extension in extensions)


def _bool(key: str, value: object) -> bool:
  """Returns `value` if it is a bool, or raises ValueError."""
  if not isinstance(value, bool):
    raise ValueError(f"Option {key!r} must be a bool, got {value!r}")
  return value


DEFAULT_EXCLUDE: tuple[str, ...] = (
    "/**/.bundle/*/*/state/**",
    "/**/.terraform/**",
    "/**/.assistant/**",
    "/**/.db_internal/**",
    "/**/.conversations/**",
    "/**/.vscode/**",
    "/**/.git/**",
    "/Trash/**",
    "/**/.venv/**",
    "/**/.myvenv/**",
    "/**/venv/**",
    "/**/site-packages/**",
    "/**/node_modules/**",
    "/**/__pycache__/**",
)


@dataclasses.dataclass(frozen=True)
class CodeLoaderOptions:
  """Options of the S0 code loader.

  Attributes:
    roots: Workspace folders to export; `/` covers user homes, `/Shared`,
      `/Repos` and Git folders anywhere.
    exclude: Workspace path prefixes or globs to skip. In `from_mapping`, these
      extend `DEFAULT_EXCLUDE` unless `exclude_defaults` is `False`.
    exclude_defaults: Whether `from_mapping` includes `DEFAULT_EXCLUDE` (which
      skips `.bundle/*/*/state/**`, `.terraform`, `.git`, `.vscode`,
      `.assistant`, `.db_internal`, `.conversations` and `/Trash` folders, and
      the virtualenv, vendor and cache folders `.venv`, `.myvenv`, `venv`,
      `site-packages`, `node_modules` and `__pycache__`).
    include_extensions: Lower-case suffixes of workspace files to export, and of
      fetched DBFS files to scan for more DBFS paths; notebooks are always
      exported.
    max_file_bytes: Larger workspace and DBFS files are skipped (default: the 10
      MiB SOURCE export limit).
    max_workers: Parallel listing and export threads per workspace.
    requests_per_second: REST request limit per workspace.
    batch_size: Objects per `LoadSink.write_batch`.
    dbfs_paths: Extra DBFS files to load (`dbfs:/a`, `/dbfs/a` or `/a`), in
      addition to those referenced by exported code.
  """

  roots: tuple[str, ...] = ("/",)
  exclude: tuple[str, ...] = DEFAULT_EXCLUDE
  exclude_defaults: bool = True
  include_extensions: tuple[str, ...] = _DEFAULT_INCLUDE_EXTENSIONS
  max_file_bytes: int = _MAX_EXPORT_BYTES
  max_workers: int = 8
  requests_per_second: float = 10.0
  batch_size: int = 200
  dbfs_paths: tuple[str, ...] = ()

  @classmethod
  def from_mapping(cls, options: Mapping[str, object]) -> "CodeLoaderOptions":
    """Builds the options from a config mapping; missing keys get defaults.

    Args:
      options: The stage options, e.g. parsed from the pipeline config.

    Returns:
      The validated options, with defaults for missing keys.

    Raises:
      ValueError: If a key is unknown or a value has the wrong type or range.
    """
    known = {field.name for field in dataclasses.fields(cls)}
    unknown = sorted(str(key) for key in options if key not in known)
    if unknown:
      raise ValueError(
          f"Unknown code loader option(s): {', '.join(unknown)}; allowed:"
          f" {', '.join(sorted(known))}"
      )
    defaults = cls()

    def option_or_default(key: str) -> object:
      return options.get(key, getattr(defaults, key))

    exclude_defaults = _bool(
        "exclude_defaults", option_or_default("exclude_defaults")
    )
    user_exclude = (
        _absolute_paths("exclude", options["exclude"])
        if "exclude" in options
        else ()
    )
    exclude = (
        tuple(dict.fromkeys((*DEFAULT_EXCLUDE, *user_exclude)))
        if exclude_defaults
        else user_exclude
    )

    # Every field must be passed here; `test_overrides` checks that.
    return cls(
        roots=_roots("roots", option_or_default("roots")),
        exclude=exclude,
        exclude_defaults=exclude_defaults,
        include_extensions=_extensions(
            "include_extensions", option_or_default("include_extensions")
        ),
        max_file_bytes=_positive_int(
            "max_file_bytes", option_or_default("max_file_bytes")
        ),
        max_workers=_positive_int(
            "max_workers", option_or_default("max_workers")
        ),
        requests_per_second=_positive_number(
            "requests_per_second", option_or_default("requests_per_second")
        ),
        batch_size=_positive_int("batch_size", option_or_default("batch_size")),
        dbfs_paths=_dbfs_paths("dbfs_paths", option_or_default("dbfs_paths")),
    )


class SkipReason(enum.StrEnum):
  """Why a workspace or DBFS file was not exported."""

  EXTENSION = "extension"
  SIZE = "size"


@dataclasses.dataclass(frozen=True)
class ExportFailure:
  """An object whose export failed; it gets a placeholder node.

  Attributes:
    path: The workspace path, or the `dbfs:/` path of a DBFS file, so the two
      never collide.
    error: What went wrong.
    status: The HTTP status, if the failure came from a response.
    error_code: The Databricks `error_code`, if any.
  """

  path: str
  error: str
  status: int | None = None
  error_code: str | None = None


@dataclasses.dataclass(frozen=True)
class SkippedObject:
  """A file left out by the extension or size filter.

  Attributes:
    path: The workspace path, or the `dbfs:/` path of a DBFS file.
    reason: Which filter left it out.
    size: Its size in bytes, if reported.
  """

  path: str
  reason: SkipReason
  size: int | None = None


@dataclasses.dataclass
class ExportReport:
  """What one workspace's code load did; written as `export_report.json`.

  Attributes:
    workspace_id: The workspace.
    exported: Objects exported in this run.
    unchanged: Objects not exported again because nothing changed.
    resumed: Objects already loaded by an earlier attempt of this run.
    failed: Objects whose export failed.
    skipped: Workspace and DBFS files left out by the filters.
    warnings: Other problems, e.g. Git folders without repo metadata.
    repaired_ipynb: `.ipynb` files exported in this run after repairing dumper
      redaction markers.
  """

  workspace_id: str
  exported: int = 0
  unchanged: int = 0
  resumed: int = 0
  failed: list[ExportFailure] = dataclasses.field(default_factory=list)
  skipped: list[SkippedObject] = dataclasses.field(default_factory=list)
  warnings: list[str] = dataclasses.field(default_factory=list)
  repaired_ipynb: int = 0

  def to_json(self) -> str:
    """Returns the report as deterministic JSON, with lists sorted.

    Lists are sorted on all fields, so the output does not depend on the
    order in which worker threads added entries.
    """
    report = {
        "workspace_id": self.workspace_id,
        "counts": {
            "exported": self.exported,
            "unchanged": self.unchanged,
            "resumed": self.resumed,
            "failed": len(self.failed),
            "skipped": len(self.skipped),
            "repaired_ipynb": self.repaired_ipynb,
        },
        "failed": [
            dataclasses.asdict(failure)
            for failure in sorted(self.failed, key=_failure_sort_key)
        ],
        "skipped": [
            dataclasses.asdict(skipped)
            for skipped in sorted(self.skipped, key=_skipped_sort_key)
        ],
        "warnings": sorted(self.warnings),
    }
    return json.dumps(report, indent=2, sort_keys=True) + "\n"

  def write(self, path: pathlib.Path) -> None:
    """Writes the report to `path`, creating its directory if needed."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(self.to_json(), encoding="utf-8")


def _failure_sort_key(failure: ExportFailure) -> tuple[str, str, int, str]:
  """Returns a key that orders failures totally, None fields first."""
  return (
      failure.path,
      failure.error,
      -1 if failure.status is None else failure.status,
      failure.error_code or "",
  )


def _skipped_sort_key(skipped: SkippedObject) -> tuple[str, str, int]:
  """Returns a key that orders skipped objects totally, None sizes first."""
  return (
      skipped.path,
      skipped.reason,
      -1 if skipped.size is None else skipped.size,
  )


@contextlib.contextmanager
def make_rest_client(
    workspace: config.WorkspaceConfig, options: CodeLoaderOptions
) -> Iterator[rest_client.RestClient]:
  """Yields a `RestClient` for `workspace`, closing its connections on exit.

  Requests are authenticated with the workspace's `~/.databrickscfg` profile,
  limited to `options.requests_per_second` and retried with the default
  `rest_retry.RetryPolicy`. The profile is read on the first request.

  Args:
    workspace: The workspace to talk to.
    options: The loader options; sets the rate limit and the connection pool.

  Yields:
    The client, safe to share between `options.max_workers` threads.

  Raises:
    ValueError: If the workspace host does not use https, or the workspace has
      no profile.
  """
  if workspace.profile is None:
    raise ValueError(
        f"Workspace {workspace.id} has no profile; it cannot be read over REST"
    )
  with rest_client.RequestsTransport(
      pool_size=options.max_workers
  ) as transport:
    yield rest_client.RestClient(
        workspace.host,
        rest_client.ProfileTokenProvider(workspace.profile),
        rate_limiter=rest_retry.RateLimiter(options.requests_per_second),
        retry_policy=rest_retry.RetryPolicy(),
        transport=transport,
    )


@contextlib.contextmanager
def make_workspace_api(
    workspace: config.WorkspaceConfig, options: CodeLoaderOptions
) -> Iterator[workspace_api.WorkspaceApi]:
  """Yields a `WorkspaceApi` over `make_rest_client(workspace, options)`.

  Args:
    workspace: The workspace to talk to.
    options: The loader options; sets the rate limit and the connection pool.

  Yields:
    The API, safe to share between `options.max_workers` threads.

  Raises:
    ValueError: If the workspace host does not use https, or the workspace has
      no profile.
  """
  with make_rest_client(workspace, options) as client:
    yield workspace_api.WorkspaceApi(client)


def load_workspace_code(
    graph: store.GraphStore,
    sink: LoadSink,
    workspace: config.WorkspaceConfig,
    api: workspace_api.WorkspaceApi,
    options: CodeLoaderOptions,
    output_dir: pathlib.Path,
) -> ExportReport:
  """Exports one workspace's notebooks and files as `code_unit` nodes.

  Lists `options.roots`, reads Git folder metadata, and keeps notebooks and the
  workspace files that pass the extension and size filters. Objects that an
  earlier attempt of this run completed are left alone; objects that did not
  change since the last run are passed to `sink` with their stored hash and
  keep their stored node, so a Git folder's new remote URL, branch or sparse
  checkout patterns reach their nodes only once the HEAD commit changes too.
  The rest are exported in `options.max_workers` threads to the mirror under
  `output_dir`. A failed export gets a placeholder node and a report entry and
  does not stop the run. Only the calling thread writes through `sink`, in
  batches of `options.batch_size` units; the first batch also holds the
  `workspace` node. Finally, the DBFS files that the workspace code refers to,
  and `options.dbfs_paths`, are loaded as in `load_dbfs_files`, with the
  last-run snapshot read before this run wrote anything.

  Args:
    graph: The graph store; only read, for the last run's code units.
    sink: Where nodes and completed units are written.
    workspace: The workspace to load.
    api: The workspace's REST API, e.g. from `make_workspace_api`.
    options: The loader options.
    output_dir: The loader's output directory, which holds the mirror.

  Returns:
    The report, also written to `code/<ws_id>/export_report.json` under
    `output_dir`.

  Raises:
    ValueError: If the workspace ID is not a safe path component, or an
      `options.dbfs_paths` entry is empty or relative; nothing is requested
      or written then.
    rest_retry.ApiError: If listing a root or `GET /api/2.0/repos` fails, if
      listing a subfolder fails with anything but a 403 or 404 (e.g. a 503
      once the retries are used up), or if `GET /api/2.0/repos/{id}` fails
      with anything but a 403 or 404; all of these happen before any batch of
      this workspace is written. Also if the credentials fail during the
      workspace or DBFS exports (a 401 after the token refresh, or a token
      provider error); the exports that finished before are written first, so
      a resumed run skips them.
  """
  return _WorkspaceLoad(
      sink, workspace, api, options, output_dir, dbfs_api=api
  ).run(graph)


def load_local_workspace_code(
    graph: store.GraphStore,
    sink: LoadSink,
    workspace: config.WorkspaceConfig,
    options: CodeLoaderOptions,
    output_dir: pathlib.Path,
) -> ExportReport:
  """Loads one workspace's code from its `local_dir`, with no REST request.

  Works like `load_workspace_code` over `local_workspace.LocalWorkspaceApi`:
  `options.roots`, `exclude`, `include_extensions`, `max_file_bytes` and
  `batch_size` apply, and unchanged files are not exported again. As with live
  notebooks, a file with a `Databricks notebook source` header (a NOTEBOOK) is
  exported whatever `include_extensions` says. Code unit paths keep the file
  extension (`/Shared/etl.py`). There is no Git folder metadata, and DBFS
  files are not loaded: the report gets one warning with the number of DBFS
  references found. An unreadable file or a `.ipynb` file that is not a JSON
  object is a failed export with a placeholder node, an unreadable folder a
  warning (its stored units are not marked deleted), and a skipped symlink or
  name that is not valid UTF-8 a warning. A `.ipynb` file that is not a JSON
  object only because of workspace dumper marker lines is repaired instead:
  its node gets `redacted_lines`, and the report counts it under
  `repaired_ipynb`.

  Args:
    graph: The graph store; only read, for the last run's code units.
    sink: Where nodes and completed units are written.
    workspace: The workspace to load; its `local_dir` holds the tree.
    options: The loader options.
    output_dir: The loader's output directory, which holds the mirror.

  Returns:
    The report, also written to `code/<ws_id>/export_report.json` under
    `output_dir`.

  Raises:
    ValueError: If `workspace.local_dir` is unset or not an existing folder,
      a root is not a folder under it, or the workspace ID is not a safe path
      component.
  """
  local_dir = workspace.local_dir
  if local_dir is None or not local_dir.is_dir():
    raise ValueError(
        f"Workspace {workspace.id} local_dir {local_dir} is not a folder"
    )
  source = local_workspace.LocalWorkspaceApi(
      local_dir, max_file_bytes=options.max_file_bytes
  )
  return _WorkspaceLoad(
      sink,
      workspace,
      source,
      options,
      output_dir,
      dbfs_api=None,
      walk_warnings=lambda: source.walk_warnings,
      redacted_lines=source.redacted_lines,
  ).run(graph)


def load_dbfs_files(
    graph: store.GraphStore,
    sink: LoadSink,
    workspace: config.WorkspaceConfig,
    api: workspace_api.WorkspaceApi,
    options: CodeLoaderOptions,
    output_dir: pathlib.Path,
    seeds: Iterable[str],
    report: ExportReport,
) -> None:
  """Loads DBFS files, and the DBFS files they refer to, as `code_unit` nodes.

  Starting from `seeds`, each path is loaded once (breadth first):
  `dbfs/get-status`, then `dbfs/read` into `code/<ws_id>/dbfs/<path>` under
  `output_dir`. Every path is fetched whatever its suffix;
  `options.include_extensions` only decides which fetched files are scanned
  with `code_mirror.find_dbfs_references` for more paths. A file whose status
  size is over `options.max_file_bytes` is listed under `report.skipped`, with
  no node. A file whose `modification_time` and mirror file are unchanged
  since the last run is not read again; a file completed by an earlier
  attempt of this run is skipped. A directory or a failed request gets a
  placeholder node and a report entry. Only the calling thread writes through
  `sink`.

  Args:
    graph: The graph store; only read, for the last run's code units.
    sink: Where nodes and completed units are written.
    workspace: The workspace whose DBFS holds the files.
    api: The workspace's REST API.
    options: The loader options.
    output_dir: The loader's output directory, which holds the mirror.
    seeds: DBFS paths to start from, as `dbfs:/a`, `/dbfs/a` or `/a`; the DBFS
      root (`/`, `dbfs:/`, `/dbfs`) is ignored.
    report: Where the exported, unchanged and resumed counts, the oversized
      files and the failures are added.

  Raises:
    ValueError: If the workspace ID is not a safe path component, or a seed
      is empty or relative; nothing is requested or written then.
    rest_retry.ApiError: If the credentials fail (a 401 after the token
      refresh, or a token provider error); the files loaded before are written
      first.
  """
  previous = code_mirror.load_previous_units(graph, workspace.id)
  _DbfsLoad(sink, workspace, api, options, output_dir, report, previous).run(
      seeds
  )


@dataclasses.dataclass(frozen=True)
class _Pending:
  """An object to export, with where it goes and its Git folder."""

  obj: workspace_api.WorkspaceObject
  relpath: pathlib.PurePosixPath
  repo: workspace_api.RepoInfo | None


@dataclasses.dataclass(frozen=True)
class _Fetched:
  """The outcome of one export in a worker thread.

  Attributes:
    obj: The exported object; a `.ipynb` file gets its language.
    content_hash: The SHA-256 of the mirrored bytes, unless the export failed.
    notebook_source: Whether a `Databricks notebook source` header was removed.
    failure: Why the export failed, or None if it succeeded.
    references: The DBFS paths in the mirrored content.
    redacted_lines: The dumper marker lines repaired in the export.
  """

  obj: workspace_api.WorkspaceObject
  content_hash: str | None = None
  notebook_source: bool = False
  failure: ExportFailure | None = None
  references: frozenset[str] = frozenset()
  redacted_lines: int = 0


class _BatchWriter:
  """Collects units and nodes and writes them through a sink in batches."""

  def __init__(
      self,
      sink: LoadSink,
      batch_size: int,
      *,
      first_nodes: Iterable[model.Node] = (),
  ):
    """Initializes the writer; `first_nodes` go into the first batch."""
    self._sink = sink
    self._batch_size = batch_size
    self._units: list[model.CompletedUnit] = []
    self._nodes: list[model.Node] = list(first_nodes)

  def add_node(self, node: model.Node) -> None:
    """Adds a node without a completed unit."""
    self._nodes.append(node)

  def add(
      self, unit: model.CompletedUnit, node: model.Node | None = None
  ) -> None:
    """Adds a unit and its node, writing a batch once it is full."""
    self._units.append(unit)
    if node is not None:
      self._nodes.append(node)
    if len(self._units) >= self._batch_size:
      self.flush()

  def flush(self) -> None:
    """Writes the collected units and nodes, if any."""
    if self._units or self._nodes:
      self._sink.write_batch(self._units, nodes=self._nodes)
      self._units, self._nodes = [], []

  def flush_units(self) -> None:
    """Writes the collected units and nodes, if at least one unit is queued."""
    if self._units:
      self.flush()

  @contextlib.contextmanager
  def flushing(self) -> Iterator[None]:
    """Flushes on exit, and on an `ApiError` (credentials) before re-raising.

    A resumed run then skips the units that finished before the error.

    Yields:
      None.
    """
    try:
      yield
    except rest_retry.ApiError:
      self.flush_units()
      raise
    self.flush()


class _WorkspaceLoad:
  """The state of one `load_workspace_code` or `load_local_workspace_code`."""

  def __init__(
      self,
      sink: LoadSink,
      workspace: config.WorkspaceConfig,
      api: CodeSource,
      options: CodeLoaderOptions,
      output_dir: pathlib.Path,
      *,
      dbfs_api: workspace_api.WorkspaceApi | None,
      walk_warnings: Callable[[], Iterable[str]] | None = None,
      redacted_lines: Callable[[str], int] | None = None,
  ):
    """Initializes the load.

    Args:
      sink: Where nodes and completed units are written.
      workspace: The workspace to load.
      api: Where the workspace code is read from.
      options: The loader options.
      output_dir: The loader's output directory, which holds the mirror.
      dbfs_api: Reads the DBFS files the code refers to; None skips them, and
        the report gets one warning with the number of DBFS paths found.
      walk_warnings: Returns the problems of `api.walk` that are not listing
        errors, called once after the walk; they are added to the report.
      redacted_lines: Returns how many dumper marker lines `api` repaired in its
        last export of a path; called in the worker thread after each successful
        export.
    """
    # Checks the workspace ID before anything is requested or written.
    self._report_path = (
        output_dir / code_mirror.workspace_dir(workspace.id) / _REPORT_NAME
    )
    self._sink = sink
    self._workspace = workspace
    self._api = api
    self._dbfs_api = dbfs_api
    self._walk_warnings = walk_warnings
    self._redacted_lines = redacted_lines
    self._options = options
    self._output_dir = output_dir
    self._report = ExportReport(workspace_id=workspace.id)
    self._writer = _BatchWriter(
        sink, options.batch_size, first_nodes=[_workspace_node(workspace)]
    )
    # DBFS paths to load: `options.dbfs_paths` (checked here, before anything
    # is written) and the references in the mirrored code.
    self._dbfs_seeds = {
        f"dbfs:{ids.normalize_dbfs_path(path)}" for path in options.dbfs_paths
    }
    # Mirror files of resumed and unchanged units, scanned for DBFS paths at
    # the end; exported units are scanned in the worker threads.
    self._mirror_paths: list[str] = []

  def run(self, graph: store.GraphStore) -> ExportReport:
    """Loads the workspace; see `load_workspace_code`."""
    for root in self._options.roots:
      if workspace_api.is_path_excluded(root, self._options.exclude):
        self._report.warnings.append(
            f"Root {root!r} is skipped by exclude patterns"
        )
    walk = self._api.walk(
        self._options.roots,
        exclude=self._options.exclude,
        max_workers=self._options.max_workers,
    )
    self._report.warnings.extend(
        f"Cannot list {error.path}: {error.error}" for error in walk.errors
    )
    if self._walk_warnings is not None:
      self._report.warnings.extend(self._walk_warnings())
    repos = self._resolve_repos(walk.git_folders)
    previous = code_mirror.load_previous_units(graph, self._workspace.id)
    selected = self._select(walk.objects)
    pending = self._plan(selected, repos, previous)
    with self._writer.flushing():
      self._export(pending)
      self._mark_gone_workspace_units_deleted(selected, walk.errors, previous)
    for local_path in self._mirror_paths:
      self._dbfs_seeds |= _scan_mirror(
          self._output_dir, local_path, self._report
      )
    if self._dbfs_api is not None:
      _DbfsLoad(
          sink=self._sink,
          workspace=self._workspace,
          api=self._dbfs_api,
          options=self._options,
          output_dir=self._output_dir,
          report=self._report,
          previous=previous,
      ).run(sorted(self._dbfs_seeds))
    elif self._dbfs_seeds:
      self._report.warnings.append(
          f"{len(self._dbfs_seeds)} DBFS references not loaded (offline"
          " workspace)"
      )
    self._report.write(self._report_path)
    return self._report

  def _mark_gone_workspace_units_deleted(
      self,
      selected: Sequence[workspace_api.WorkspaceObject],
      walk_errors: Sequence[workspace_api.WalkError],
      previous: Mapping[str, code_mirror.PreviousUnit],
  ) -> None:
    """Marks stored workspace units absent from `selected` deleted."""
    nb_prefix = f"{ids.workspace(self._workspace.id)}/nb:"
    selected_ids = {
        ids.code_unit(self._workspace.id, obj.path) for obj in selected
    }
    failed_prefixes = tuple(f"{err.path.rstrip('/')}/" for err in walk_errors)
    for unit_id, prev_unit in sorted(previous.items()):
      if (
          not unit_id.startswith(nb_prefix)
          or prev_unit.deleted
          or unit_id in selected_ids
          or self._sink.is_completed(unit_id)
      ):
        continue
      path = ids.code_unit_path(unit_id)
      if path is not None and path.startswith(failed_prefixes):
        continue
      self._writer.add_node(
          model.Node(
              id=unit_id,
              kind=model.NodeKind.CODE_UNIT,
              created_stage=code_mirror.S0_STAGE,
              workspace_id=self._workspace.id,
              attrs={"deleted": True},
          )
      )

  def _resolve_repos(
      self, git_folders: Iterable[workspace_api.WorkspaceObject]
  ) -> dict[str, workspace_api.RepoInfo]:
    """Returns the Git folders' metadata by path; warns for unknown ones.

    Args:
      git_folders: The Git folder roots found by the walk.

    Raises:
      rest_retry.ApiError: If listing the repos fails, or reading a Git folder
        fails with anything but a 403 or 404.
    """
    repos = {
        repo.path.rstrip("/"): repo
        for repo in self._api.list_repos()
        if repo.path
    }
    for folder in git_folders:
      folder_path = folder.path.rstrip("/") or "/"
      if folder_path in repos:
        continue
      if folder.object_id is None:
        self._report.warnings.append(
            f"Git folder {folder_path} has no object ID; its files get no repo"
            " metadata"
        )
        continue
      try:
        repos[folder_path] = self._api.get_repo(folder.object_id)
      except rest_retry.PermanentApiError as error:
        if error.status not in rest_retry.OBJECT_SCOPED_STATUSES:
          raise
        self._report.warnings.append(
            f"Cannot read Git folder {folder_path}: {error}; its files get no"
            " repo metadata"
        )
    return repos

  def _select(
      self, objects: Iterable[workspace_api.WorkspaceObject]
  ) -> list[workspace_api.WorkspaceObject]:
    """Returns the notebooks, completed units and allowed files; reports skips."""
    selected: list[workspace_api.WorkspaceObject] = []
    for obj in objects:
      if obj.object_type == workspace_api.NOTEBOOK:
        selected.append(obj)
      elif obj.object_type == workspace_api.FILE:
        if self._sink.is_completed(ids.code_unit(self._workspace.id, obj.path)):
          selected.append(obj)
          continue
        reason = _skip_reason(obj, self._options)
        if reason is None:
          selected.append(obj)
        else:
          self._report.skipped.append(SkippedObject(obj.path, reason, obj.size))
    return selected

  def _plan(
      self,
      objects: Sequence[workspace_api.WorkspaceObject],
      repos: Mapping[str, workspace_api.RepoInfo],
      previous: Mapping[str, code_mirror.PreviousUnit],
  ) -> list[_Pending]:
    """Returns the objects to export; records resumed and unchanged ones.

    Units completed by an earlier attempt of this run keep their stored mirror
    path, which no other object can get. The other objects get mirror paths in
    path order. An object whose mirror path changed (a new object took its old
    one) is exported again, so the new object cannot overwrite a mirror file
    that a node still uses.

    Args:
      objects: The selected notebooks and files, sorted by path.
      repos: The Git folders' metadata by path.
      previous: What the last run stored, by code unit ID.
    """
    taken = _mirror_paths_of(
        previous,
        (unit_id for unit_id in previous if self._sink.is_completed(unit_id)),
    )
    pending: list[_Pending] = []
    for obj in objects:
      unit_id = ids.code_unit(self._workspace.id, obj.path)
      previous_unit = previous.get(unit_id)
      if self._sink.is_completed(unit_id):
        self._report.resumed += 1
        if previous_unit is not None and previous_unit.local_path is not None:
          self._mirror_paths.append(previous_unit.local_path)
        continue
      repo = _repo_for(obj.path, repos)
      try:
        relpath = code_mirror.mirror_relpath(
            self._workspace.id, obj, taken=taken
        )
      except ValueError as error:
        self._record_failure(obj, repo, ExportFailure(obj.path, str(error)))
        continue
      if previous_unit is not None and not code_mirror.needs_export(
          obj,
          previous_unit,
          repo=repo,
          output_dir=self._output_dir,
          relpath=relpath,
      ):
        self._report.unchanged += 1
        self._mirror_paths.append(relpath.as_posix())
        self._writer.add(
            model.CompletedUnit(unit_id, previous_unit.content_hash)
        )
      else:
        pending.append(_Pending(obj, relpath, repo))
    return pending

  def _export(self, pending: Sequence[_Pending]) -> None:
    """Exports `pending` in worker threads and records the results in order.

    At most `max_workers * _EXPORTS_IN_FLIGHT_PER_WORKER` exports are queued
    or running at a time; a new one starts as soon as the oldest is recorded.

    Args:
      pending: The objects to export, in path order.

    Raises:
      rest_retry.ApiError: If the credentials fail; see `_fetch`.
    """
    window = self._options.max_workers * _EXPORTS_IN_FLIGHT_PER_WORKER
    in_flight: collections.deque[
        tuple[_Pending, concurrent.futures.Future[_Fetched]]
    ] = collections.deque()
    pool = concurrent.futures.ThreadPoolExecutor(
        max_workers=self._options.max_workers, thread_name_prefix="code_export"
    )
    try:
      for item in pending:
        in_flight.append((item, pool.submit(self._fetch, item)))
        if len(in_flight) >= window:
          oldest, future = in_flight.popleft()
          self._record_export(oldest, future.result())
      while in_flight:
        oldest, future = in_flight.popleft()
        self._record_export(oldest, future.result())
    finally:
      # On an error, queued exports are dropped; running ones still finish.
      pool.shutdown(wait=True, cancel_futures=True)

  def _record_export(self, item: _Pending, fetched: _Fetched) -> None:
    """Writes the node and unit of one export, or its failure placeholder."""
    if fetched.failure is not None:
      self._record_failure(fetched.obj, item.repo, fetched.failure)
      return
    node = code_mirror.code_unit_node(
        self._workspace.id,
        fetched.obj,
        relpath=item.relpath,
        content_hash=fetched.content_hash,
        repo=item.repo,
        error=None,
        notebook_source=fetched.notebook_source,
        redacted_lines=fetched.redacted_lines,
    )
    self._report.exported += 1
    if fetched.redacted_lines:
      self._report.repaired_ipynb += 1
    self._dbfs_seeds |= fetched.references
    self._writer.add(model.CompletedUnit(node.id, fetched.content_hash), node)

  def _fetch(self, item: _Pending) -> _Fetched:
    """Exports one object and writes its mirror file; runs in a worker.

    Args:
      item: The object to export and its mirror path.

    Returns:
      The content hash, or the failure if the export of this object failed.

    Raises:
      rest_retry.ApiError: If the credentials fail (see
        `ApiError.credentials_failed`) rather than the export of this object;
        every other error becomes the returned failure.
    """
    obj = item.obj
    try:
      exported = self._api.export_source(obj.path)
    except rest_retry.ApiError as error:
      if error.credentials_failed:
        raise
      failure = ExportFailure(
          obj.path, str(error), status=error.status, error_code=error.error_code
      )
      return _Fetched(obj, failure=failure)
    redacted_lines = (
        0 if self._redacted_lines is None else self._redacted_lines(obj.path)
    )
    notebook_source = False
    if obj.object_type == workspace_api.NOTEBOOK:
      content, notebook_source = code_mirror.strip_notebook_header(
          exported, obj.language
      )
    else:
      content = exported
      if obj.path.lower().endswith(_IPYNB):
        obj = dataclasses.replace(
            obj, language=code_mirror.ipynb_language(content)
        )
    try:
      code_mirror.write_mirror_file(self._output_dir, item.relpath, content)
    except (OSError, ValueError) as error:
      failure = ExportFailure(
          obj.path, f"Cannot write the mirror file: {error}"
      )
      return _Fetched(obj, failure=failure)
    return _Fetched(
        obj,
        content_hash=code_mirror.hash_content(content),
        notebook_source=notebook_source,
        references=frozenset(_dbfs_references_in(content)),
        redacted_lines=redacted_lines,
    )

  def _record_failure(
      self,
      obj: workspace_api.WorkspaceObject,
      repo: workspace_api.RepoInfo | None,
      failure: ExportFailure,
  ) -> None:
    """Reports a failed export and writes its placeholder node and unit."""
    node = code_mirror.code_unit_node(
        self._workspace.id,
        obj,
        relpath=None,
        content_hash=None,
        repo=repo,
        error=failure.error,
        notebook_source=False,
    )
    self._report.failed.append(failure)
    self._writer.add(model.CompletedUnit(node.id), node)


class _DbfsLoad:
  """The state of one `load_dbfs_files` call."""

  def __init__(
      self,
      sink: LoadSink,
      workspace: config.WorkspaceConfig,
      api: workspace_api.WorkspaceApi,
      options: CodeLoaderOptions,
      output_dir: pathlib.Path,
      report: ExportReport,
      previous: Mapping[str, code_mirror.PreviousUnit],
  ):
    """Initializes the load.

    Args:
      sink: Where nodes and completed units are written.
      workspace: The workspace whose DBFS holds the files.
      api: The workspace's REST API.
      options: The loader options.
      output_dir: The loader's output directory, which holds the mirror.
      report: Where the counts, skipped files and failures are added.
      previous: What the last run stored, by code unit ID, read before this run
        wrote anything (`code_mirror.load_previous_units`).
    """
    # Checks the workspace ID before anything is requested or written.
    code_mirror.workspace_dir(workspace.id)
    self._sink = sink
    self._workspace = workspace
    self._api = api
    self._options = options
    self._output_dir = output_dir
    self._report = report
    self._previous = previous
    self._writer = _BatchWriter(sink, options.batch_size)
    # Mirror paths of DBFS units completed by an earlier attempt are reserved,
    # so that no new file can overwrite them. Workspace units are mirrored
    # elsewhere, so they need no lookup. Every DBFS file ID starts with the ID
    # of the DBFS root.
    dbfs_prefix = ids.dbfs_file(workspace.id, "/")
    self._taken = _mirror_paths_of(
        previous,
        (
            unit_id
            for unit_id in previous
            if unit_id.startswith(dbfs_prefix) and sink.is_completed(unit_id)
        ),
    )

  def run(self, seeds: Iterable[str]) -> None:
    """Loads `seeds` and the files they refer to; see `load_dbfs_files`."""
    queue: collections.deque[str] = collections.deque()
    visited: set[str] = set()

    def enqueue_normalized(normalized: str) -> None:
      if normalized != "/" and normalized not in visited:
        visited.add(normalized)
        queue.append(normalized)

    for normalized in sorted({ids.normalize_dbfs_path(seed) for seed in seeds}):
      enqueue_normalized(normalized)
    with self._writer.flushing():
      while queue:
        for reference in self._load(queue.popleft()):
          enqueue_normalized(ids.normalize_dbfs_path(reference))

  def _load(self, path: str) -> list[str]:
    """Loads the DBFS file `path` and writes its node and unit.

    Args:
      path: The normalized DBFS path (`/a`).

    Returns:
      The DBFS paths the file refers to, if it is a scanned file type.

    Raises:
      rest_retry.ApiError: If the credentials fail.
    """
    dbfs_path = f"dbfs:{path}"
    unit_id = ids.dbfs_file(self._workspace.id, dbfs_path)
    previous_unit = self._previous.get(unit_id)
    if self._sink.is_completed(unit_id):
      self._report.resumed += 1
      if previous_unit is None or previous_unit.local_path is None:
        return []
      return self._references_in_mirror(path, previous_unit.local_path)
    try:
      status = self._api.dbfs_get_status(dbfs_path)
    except rest_retry.ApiError as error:
      self._record_api_failure(path, error, None)
      return []
    if status.is_dir:
      self._record_failure(path, "Is a directory, not a file", status)
      return []
    if status.size is not None and status.size > self._options.max_file_bytes:
      self._report.skipped.append(
          SkippedObject(dbfs_path, SkipReason.SIZE, status.size)
      )
      return []
    try:
      relpath = code_mirror.dbfs_mirror_relpath(
          self._workspace.id, dbfs_path, taken=set(self._taken)
      )
    except ValueError as error:
      self._record_failure(path, str(error), status)
      return []
    if previous_unit is not None and _dbfs_unchanged(
        status, previous_unit, relpath, self._output_dir
    ):
      self._taken.add(relpath.as_posix().lower())
      self._report.unchanged += 1
      self._writer.add(model.CompletedUnit(unit_id, previous_unit.content_hash))
      return self._references_in_mirror(path, relpath.as_posix())
    return self._read_and_mirror(path, status, relpath)

  def _read_and_mirror(
      self,
      path: str,
      status: workspace_api.DbfsStatus,
      relpath: pathlib.PurePosixPath,
  ) -> list[str]:
    """Reads a DBFS file, mirrors it and writes its node and unit.

    Args:
      path: The normalized DBFS path (`/a`).
      status: The file's status.
      relpath: Its mirror path.

    Returns:
      The DBFS paths the file refers to, if it is a scanned file type.

    Raises:
      rest_retry.ApiError: If the credentials fail.
    """
    try:
      content = self._api.dbfs_read(
          f"dbfs:{path}",
          max_bytes=self._options.max_file_bytes,
          size=status.size,
      )
    except rest_retry.ApiError as error:
      self._record_api_failure(path, error, status)
      return []
    try:
      code_mirror.write_mirror_file(self._output_dir, relpath, content)
    except (OSError, ValueError) as error:
      self._record_failure(
          path, f"Cannot write the mirror file: {error}", status
      )
      return []
    self._taken.add(relpath.as_posix().lower())
    node = _dbfs_node(
        self._workspace.id,
        path,
        status=status,
        relpath=relpath,
        content_hash=code_mirror.hash_content(content),
        error=None,
    )
    self._report.exported += 1
    self._writer.add(model.CompletedUnit(node.id, node.content_hash), node)
    return self._references(path, content)

  def _references_in_mirror(self, path: str, local_path: str) -> list[str]:
    """Returns the DBFS paths in the mirror file of `path`, if scanned."""
    if not self._is_scanned(path):
      return []
    return sorted(_scan_mirror(self._output_dir, local_path, self._report))

  def _references(self, path: str, content: bytes) -> list[str]:
    """Returns the DBFS paths in `content` if `path` is a scanned file type."""
    if not self._is_scanned(path):
      return []
    return sorted(_dbfs_references_in(content))

  def _is_scanned(self, path: str) -> bool:
    """Returns whether DBFS file `path` is scanned for references."""
    suffix = pathlib.PurePosixPath(path).suffix.lower()
    return suffix in self._options.include_extensions

  def _record_api_failure(
      self,
      path: str,
      error: rest_retry.ApiError,
      status: workspace_api.DbfsStatus | None,
  ) -> None:
    """Reports a failed request for `path`, or re-raises a credentials error."""
    if error.credentials_failed:
      raise error
    self._record_failure(
        path,
        str(error),
        status,
        http_status=error.status,
        error_code=error.error_code,
    )

  def _record_failure(
      self,
      path: str,
      error: str,
      status: workspace_api.DbfsStatus | None,
      *,
      http_status: int | None = None,
      error_code: str | None = None,
  ) -> None:
    """Reports a failed DBFS file and writes its placeholder node and unit."""
    node = _dbfs_node(
        self._workspace.id,
        path,
        status=status,
        relpath=None,
        content_hash=None,
        error=error,
    )
    self._report.failed.append(
        ExportFailure(
            f"dbfs:{path}", error, status=http_status, error_code=error_code
        )
    )
    self._writer.add(model.CompletedUnit(node.id), node)


def _workspace_node(workspace: config.WorkspaceConfig) -> model.Node:
  """Returns the `workspace` node of `workspace`."""
  return model.Node(
      id=ids.workspace(workspace.id),
      kind=model.NodeKind.WORKSPACE,
      created_stage=code_mirror.S0_STAGE,
      workspace_id=workspace.id,
      attrs={"host": workspace.host},
  )


def _skip_reason(
    obj: workspace_api.WorkspaceObject, options: CodeLoaderOptions
) -> SkipReason | None:
  """Returns why workspace file `obj` is not exported, or None to export it."""
  if pathlib.PurePosixPath(obj.path).suffix.lower() not in (
      options.include_extensions
  ):
    return SkipReason.EXTENSION
  if obj.size is not None and obj.size > options.max_file_bytes:
    return SkipReason.SIZE
  return None


def _repo_for(
    path: str, repos: Mapping[str, workspace_api.RepoInfo]
) -> workspace_api.RepoInfo | None:
  """Returns the innermost Git folder holding `path`, if any."""
  for parent in pathlib.PurePosixPath(path).parents:
    repo = repos.get(str(parent))
    if repo is not None:
      return repo
  return None


def _dbfs_references_in(content: bytes) -> set[str]:
  """Returns the DBFS paths in mirrored `content`, decoded as UTF-8."""
  return code_mirror.find_dbfs_references(
      content.decode("utf-8", errors="replace")
  )


def _scan_mirror(
    output_dir: pathlib.Path, local_path: str, report: ExportReport
) -> set[str]:
  """Returns the DBFS paths in a mirror file; warns if it cannot be read.

  Args:
    output_dir: The loader's output directory.
    local_path: The mirror file, relative to `output_dir`.
    report: Gets a warning if the file cannot be read.
  """
  relpath = pathlib.PurePosixPath(local_path)
  target = output_dir / relpath
  if relpath.is_absolute() or not target.resolve().is_relative_to(
      output_dir.resolve()
  ):
    report.warnings.append(
        f"Cannot scan {local_path} for DBFS paths: path escapes {output_dir}"
    )
    return set()
  try:
    content = target.read_bytes()
  except OSError as error:
    report.warnings.append(f"Cannot scan {local_path} for DBFS paths: {error}")
    return set()
  return _dbfs_references_in(content)


def _mirror_paths_of(
    previous: Mapping[str, code_mirror.PreviousUnit], unit_ids: Iterable[str]
) -> set[str]:
  """Returns the lower-cased stored mirror paths of `unit_ids`, to reserve."""
  units = (previous.get(unit_id) for unit_id in unit_ids)
  return {
      unit.local_path.lower()
      for unit in units
      if unit is not None and unit.local_path is not None
  }


def _dbfs_unchanged(
    status: workspace_api.DbfsStatus,
    previous: code_mirror.PreviousUnit,
    relpath: pathlib.PurePosixPath,
    output_dir: pathlib.Path,
) -> bool:
  """Returns whether a DBFS file need not be read again.

  It must have been exported by the last run with the same known
  `modification_time` and mirror path, and its mirror file must still exist.

  Args:
    status: The file's status now.
    previous: What the last run stored for it.
    relpath: Its mirror path in this run.
    output_dir: The loader's output directory.
  """
  return (
      previous.export_status == code_mirror.ExportStatus.EXPORTED
      and previous.content_hash is not None
      and status.modification_time is not None
      and status.modification_time == previous.modified_at
      and previous.local_path == relpath.as_posix()
      and code_mirror.is_mirror_file(output_dir, relpath.as_posix())
  )


def _dbfs_node(
    workspace_id: str,
    path: str,
    *,
    status: workspace_api.DbfsStatus | None,
    relpath: pathlib.PurePosixPath | None,
    content_hash: str | None,
    error: str | None,
) -> model.Node:
  """Returns the `code_unit` node of a loaded (or failed) DBFS file.

  Keys that do not apply are None, so that the store's merge patch removes a
  stale value.

  Args:
    workspace_id: The workspace whose DBFS holds the file.
    path: The normalized DBFS path (`/a`).
    status: The file's status, if it was read.
    relpath: The mirror path; None if the load failed.
    content_hash: The SHA-256 of the mirrored bytes; None if the load failed.
    error: Why the load failed, or None if it succeeded.
  """
  dbfs_path = f"dbfs:{path}"
  attrs: dict[str, object] = {
      "path": dbfs_path,
      "source": "dbfs",
      "size": None if status is None else status.size,
      "modified_at": None if status is None else status.modification_time,
      "local_path": None if relpath is None else relpath.as_posix(),
      "export_status": (
          code_mirror.ExportStatus.EXPORTED
          if error is None
          else code_mirror.ExportStatus.FAILED
      ),
      "export_error": error,
  }
  return model.Node(
      id=ids.dbfs_file(workspace_id, dbfs_path),
      kind=model.NodeKind.CODE_UNIT,
      created_stage=code_mirror.S0_STAGE,
      workspace_id=workspace_id,
      name=pathlib.PurePosixPath(path).name,
      attrs=attrs,
      content_hash=content_hash,
  )
