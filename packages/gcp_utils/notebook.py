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

"""Notebook orchestration utility for GCP matching Databricks dbutils.notebook."""

import builtins
from collections.abc import Callable, Iterator, Mapping, Sequence
import concurrent.futures
import contextlib
import contextvars
import dataclasses
import logging
import os
import pathlib
import posixpath
import sys
import threading
from typing import Any
import uuid
import zipfile
from . import widgets as gcp_widgets

_logger = logging.getLogger(__name__)
_ACTIVE_DBUTILS: contextvars.ContextVar[Any] = contextvars.ContextVar(
    "gcp_utils_active_dbutils", default=None
)
_CURRENT_NOTEBOOK_DIR: contextvars.ContextVar[pathlib.Path | None] = (
    contextvars.ContextVar("gcp_utils_current_notebook_dir", default=None)
)


@dataclasses.dataclass
class _ImportScopeState:
  """Tracks active `_importable` reference count and cleanup state for a dir."""

  entry: str
  was_on_sys_path: bool
  preexisting_modules: set[str]
  stashed_modules: dict[str, Any] = dataclasses.field(default_factory=dict)
  refcount: int = 1


_IMPORT_LOCK = threading.Lock()
_ACTIVE_IMPORT_SCOPES: dict[pathlib.Path, _ImportScopeState] = {}


def get_active_dbutils() -> Any:
  """Returns the active child dbutils facade in this scope, or None."""
  return _ACTIVE_DBUTILS.get()


def get_active_spark() -> Any:
  """Returns PySpark's active SparkSession, else the live default one.

  Threads that didn't create the session fall back to the first session created
  in the process, unless it was stopped. `newSession()` doesn't make the new
  session active, so code inside `Notebook.run` must use its injected `spark`
  global to reach the child's own session.
  """
  spark_cls = getattr(sys.modules.get("pyspark.sql"), "SparkSession", None)
  if spark_cls is None:
    return None
  try:
    session = spark_cls.getActiveSession()
    if session is None:
      session = getattr(spark_cls, "_instantiatedSession", None)
      if getattr(getattr(session, "_sc", None), "_jsc", None) is None:
        return None
    return session
  except Exception:  # pylint: disable=broad-exception-caught
    # Py4J and Spark Connect errors share no base class narrower than this.
    _logger.debug("Failed to discover the active SparkSession", exc_info=True)
    return None


# pylint: disable=exec-used


# pylint: disable=g-bad-exception-name
class NotebookExitException(SystemExit):
  """Control-flow exception raised by notebook.exit() to terminate execution."""

  def __init__(self, value: Any = "") -> None:
    """Initializes NotebookExitException with the specified exit payload.

    Inherits from SystemExit(0) so that top-level orchestrator scripts calling
    `dbutils.notebook.exit()` on Dataproc Serverless terminate the Python driver
    cleanly with exit code 0 while child invocations inside `notebook.run()`
    intercept `NotebookExitException` and return `self.value`.

    Args:
      value: The exit payload or return value. Normalized to string.
    """
    self.value = "" if value is None else str(value)
    super().__init__(0)

  def __str__(self) -> str:
    return f"Notebook exited with value: {self.value}"


@dataclasses.dataclass(frozen=True)
class _DbutilsFacade:
  """Fallback lightweight dbutils facade when standalone Notebook is used."""

  widgets: gcp_widgets.Widgets
  notebook: "Notebook"


@contextlib.contextmanager
def _execution_scope(
    context: gcp_widgets.WidgetContext,
    run_args: Mapping[str, str],
    child_dbutils: Any,
    spark_context: Any,
    job_group_id: str,
    path: str,
    script_dir: pathlib.Path,
) -> Iterator[None]:
  """Scopes widgets, dbutils, script dir and Spark job group to a child run."""
  context.push(run_args)
  dbutils_token = (
      _ACTIVE_DBUTILS.set(child_dbutils)
      if not isinstance(child_dbutils, _DbutilsFacade)
      else None
  )
  dir_token = _CURRENT_NOTEBOOK_DIR.set(script_dir.resolve())
  if spark_context is not None and hasattr(spark_context, "setJobGroup"):
    try:
      spark_context.setJobGroup(
          job_group_id, f"In-process run: {path}", interruptOnCancel=True
      )
    except Exception:  # pylint: disable=broad-except
      pass
  try:
    yield
  finally:
    if spark_context is not None and hasattr(spark_context, "setJobGroup"):
      try:
        spark_context.setJobGroup("", "")
      except Exception:  # pylint: disable=broad-except
        pass
    _CURRENT_NOTEBOOK_DIR.reset(dir_token)
    if dbutils_token is not None:
      _ACTIVE_DBUTILS.reset(dbutils_token)
    context.pop()


def _module_is_in_dir(module: Any, directory: pathlib.Path) -> bool:
  """Returns True if `module` was loaded from inside `directory`."""
  mod_file = getattr(module, "__file__", None)
  if mod_file:
    try:
      return pathlib.Path(mod_file).resolve().is_relative_to(directory)
    except OSError:
      return False
  mod_path = getattr(module, "__path__", None)
  if mod_path:
    for entry in mod_path:
      try:
        if pathlib.Path(entry).resolve().is_relative_to(directory):
          return True
      except OSError:
        continue
  return False


def _sibling_module_names(directory: pathlib.Path) -> set[str]:
  """Returns top-level module/package names defined directly in `directory`."""
  names: set[str] = set()
  try:
    for item in directory.iterdir():
      if item.is_file() and item.suffix == ".py":
        names.add(item.stem)
      elif item.is_dir() and (item / "__init__.py").is_file():
        names.add(item.name)
  except OSError:
    pass
  return names


def _injected_import_dirs() -> set[str]:
  """Returns `sys.path` entries temporarily injected by `_importable`."""
  with _IMPORT_LOCK:
    return {
        state.entry
        for state in _ACTIVE_IMPORT_SCOPES.values()
        if not state.was_on_sys_path
    }


@contextlib.contextmanager
def _importable(directory: pathlib.Path) -> Iterator[None]:
  """Lets a child notebook import modules beside it and cleans them up on exit."""
  resolved_dir = directory.resolve()
  entry = str(resolved_dir)
  with _IMPORT_LOCK:
    state = _ACTIVE_IMPORT_SCOPES.get(resolved_dir)
    if state is not None:
      state.refcount += 1
    else:
      other_active_dirs = list(_ACTIVE_IMPORT_SCOPES)
      stashed: dict[str, Any] = {}
      if other_active_dirs:
        sibling_names = _sibling_module_names(resolved_dir)
        for mod_name, mod in list(sys.modules.items()):
          top_level = mod_name.split(".", 1)[0]
          if top_level in sibling_names and any(
              _module_is_in_dir(mod, other_dir)
              for other_dir in other_active_dirs
          ):
            stashed[mod_name] = sys.modules.pop(mod_name)
      was_on_sys_path = entry in sys.path
      preexisting = {
          name
          for name, mod in sys.modules.items()
          if _module_is_in_dir(mod, resolved_dir)
      }
      sys.path.insert(0, entry)
      _ACTIVE_IMPORT_SCOPES[resolved_dir] = _ImportScopeState(
          entry=entry,
          was_on_sys_path=was_on_sys_path,
          preexisting_modules=preexisting,
          stashed_modules=stashed,
      )
  try:
    yield
  finally:
    with _IMPORT_LOCK:
      state = _ACTIVE_IMPORT_SCOPES[resolved_dir]
      state.refcount -= 1
      if state.refcount == 0:
        del _ACTIVE_IMPORT_SCOPES[resolved_dir]
        with contextlib.suppress(ValueError):
          sys.path.remove(state.entry)
        if state.entry not in sys.path:
          sys.path_importer_cache.pop(state.entry, None)
        for mod_name, mod in list(sys.modules.items()):
          if mod_name not in state.preexisting_modules and _module_is_in_dir(
              mod, resolved_dir
          ):
            sys.modules.pop(mod_name, None)
        sys.modules.update(state.stashed_modules)


def _find_on_filesystem(candidates: Sequence[str]) -> pathlib.Path | None:
  """Searches for candidates on local filesystem directories and sys.path."""
  injected_dirs = _injected_import_dirs()
  search_dirs = [pathlib.Path.cwd(), pathlib.Path.cwd() / "gcp"] + [
      pathlib.Path(p)
      for p in sys.path
      if p and p not in injected_dirs and os.path.isdir(p)
  ]
  for cand in candidates:
    p = pathlib.Path(cand)
    if p.is_file():
      return p.resolve()
    for sdir in search_dirs:
      target = (sdir / cand).resolve()
      if target.is_file():
        return target
  return None


def _safe_extraction_dest(root: pathlib.Path, member: str) -> pathlib.Path:
  """Returns `member`'s path under `root`; raises ValueError if it escapes."""
  if "\\" in member:
    raise ValueError(
        f"Unsafe archive member {member!r}: backslashes are not allowed"
    )
  rel = pathlib.PurePosixPath(member.lstrip("/"))
  if not rel.parts or ".." in rel.parts:
    raise ValueError(
        f"Unsafe archive member {member!r}: path traversal is not allowed"
    )
  dest = root / rel
  if not dest.resolve().is_relative_to(root.resolve()):
    raise ValueError(
        f"Unsafe archive member {member!r}: resolves outside {root}"
    )
  return dest


def _find_exact_member(
    names: Sequence[str], candidates: Sequence[str]
) -> str | None:
  """Returns the first candidate matching an archive member exactly."""
  name_set = set(names)
  return next((cand for cand in candidates if cand in name_set), None)


def _find_member(names: Sequence[str], candidates: Sequence[str]) -> str | None:
  """Returns the archive member of the first matching candidate, or None.

  An exact name wins over any suffix match. A `.py` candidate also matches a
  member that ends with `/<candidate>`.

  Args:
    names: Member names inside a single zip archive.
    candidates: Candidate paths to look up, in priority order.

  Returns:
    The matched archive member name, or None if no candidate matches.

  Raises:
    ValueError: If a candidate's suffix matches several members.
  """
  exact = _find_exact_member(names, candidates)
  if exact is not None:
    return exact
  for cand in candidates:
    if cand.endswith(".py"):
      suffix = "/" + cand.lstrip("/")
      matches = [name for name in names if name.endswith(suffix)]
      if len(matches) > 1:
        raise ValueError(f"{cand!r} matches several archive members: {matches}")
      if matches:
        return matches[0]
  return None


def _extract_member(
    zf: zipfile.ZipFile, member: str, root: pathlib.Path
) -> pathlib.Path:
  """Extracts `member` under `root` atomically, unless it is already there."""
  dest = _safe_extraction_dest(root, member)
  if not dest.is_file():
    dest.parent.mkdir(parents=True, exist_ok=True)
    temp = dest.with_name(f".{dest.name}.tmp.{uuid.uuid4().hex}")
    temp.write_bytes(zf.read(member))
    os.replace(temp, dest)
  return dest.resolve()


def _extract_member_with_siblings(
    zf: zipfile.ZipFile,
    names: Sequence[str],
    member: str,
    root: pathlib.Path,
) -> pathlib.Path:
  """Extracts `member` and sibling `.py` modules in the same folder."""
  resolved_member = _extract_member(zf, member, root)
  folder = os.path.dirname(member)
  for name in names:
    if (
        name != member
        and name.endswith(".py")
        and os.path.dirname(name) == folder
    ):
      _extract_member(zf, name, root)
  return resolved_member


def _extract_zip_candidate(
    zip_path: str,
    candidates: Sequence[str],
    *,
    allow_suffix: bool = True,
) -> pathlib.Path | None:
  """Extracts the first matching script and the `.py` modules beside it.

  Args:
    zip_path: Path of a `.zip` archive, typically a `sys.path` entry.
    candidates: Archive member names to look for, in priority order.
    allow_suffix: Whether `.py` candidates may match `/<candidate>` suffixes.

  Returns:
    The extracted script, or None if `zip_path` is not a zip archive or no
    candidate matches.

  Raises:
    ValueError: If a member is unsafe to extract (`_safe_extraction_dest`) or
      a candidate is ambiguous.
  """
  if not (zip_path and zip_path.endswith(".zip") and os.path.isfile(zip_path)):
    return None
  root = pathlib.Path.cwd() / ".extracted_notebooks"
  try:
    with zipfile.ZipFile(zip_path) as zf:
      names = zf.namelist()
      member = (
          _find_member(names, candidates)
          if allow_suffix
          else _find_exact_member(names, candidates)
      )
      if member is None:
        return None
      return _extract_member_with_siblings(zf, names, member, root)
  except (zipfile.BadZipFile, OSError, KeyError) as e:
    _logger.debug("Failed to inspect zip archive %s: %r", zip_path, e)
    return None


def _candidate_zip_paths() -> list[str]:
  """Returns existing `.zip` archive paths on `sys.path` and in `cwd`."""
  paths: list[str] = []
  seen: set[str] = set()
  for entry in sys.path:
    if (
        entry
        and entry not in seen
        and entry.endswith(".zip")
        and os.path.isfile(entry)
    ):
      seen.add(entry)
      paths.append(entry)
  try:
    for zf_path in sorted(pathlib.Path.cwd().glob("*.zip")):
      zf_str = str(zf_path)
      if zf_str not in seen and os.path.isfile(zf_str):
        seen.add(zf_str)
        paths.append(zf_str)
  except OSError:
    pass
  return paths


def _resolve_from_zip_archives(
    candidates: Sequence[str],
) -> pathlib.Path | None:
  """Searches for candidates across zip archives, preferring exact matches.

  Tries exact member matches across every zip archive before falling back to
  suffix matches across all archives, raising ValueError if a suffix matches
  more than one archive member.

  Args:
    candidates: Candidate script paths to search for, in priority order.

  Returns:
    The resolved path of the extracted script, or None if no archive matches.

  Raises:
    ValueError: If a matched member is unsafe to extract or a suffix matches
      more than one archive member.
  """
  zip_paths = _candidate_zip_paths()
  if not zip_paths:
    return None
  root = pathlib.Path.cwd() / ".extracted_notebooks"
  archive_names: list[tuple[str, list[str]]] = []

  for zip_path in zip_paths:
    try:
      with zipfile.ZipFile(zip_path) as zf:
        names = zf.namelist()
        exact = _find_exact_member(names, candidates)
        if exact is not None:
          return _extract_member_with_siblings(zf, names, exact, root)
        archive_names.append((zip_path, names))
    except (zipfile.BadZipFile, OSError, KeyError) as e:
      _logger.debug("Failed to inspect zip archive %s: %r", zip_path, e)

  for cand in candidates:
    if not cand.endswith(".py"):
      continue
    suffix = "/" + cand.lstrip("/")
    matches: list[tuple[str, str]] = []
    for zip_path, names in archive_names:
      for name in names:
        if name.endswith(suffix):
          matches.append((zip_path, name))
    if len(matches) > 1:
      matched_members = [member for _, member in matches]
      raise ValueError(
          f"{cand!r} matches several archive members: {matched_members}"
      )
    if matches:
      zip_path, member = matches[0]
      return _extract_zip_candidate(zip_path, [member], allow_suffix=False)
  return None


def _script_variants(paths: Sequence[str]) -> list[str]:
  """Returns deduplicated script candidates with `.py` variants prioritized."""
  py_first: list[str] = []
  raw_after: list[str] = []
  for p in paths:
    if not p:
      continue
    if p.endswith(".py"):
      py_first.append(p)
    else:
      py_first.append(f"{p}.py")
      raw_after.append(p)
  return list(dict.fromkeys(py_first + raw_after))


def _resolve_relative_path(
    clean: str, caller_dir: pathlib.Path
) -> tuple[pathlib.Path | None, list[str]]:
  """Resolves `./` or `../` paths against `caller_dir` on disk or in archives."""
  for cand in _script_variants([clean]):
    target = (caller_dir / cand).resolve()
    if target.is_file():
      return target, []

  archive_candidates: list[str] = []
  extracted_root = (pathlib.Path.cwd() / ".extracted_notebooks").resolve()
  if caller_dir.is_relative_to(extracted_root):
    rel_dir = caller_dir.relative_to(extracted_root).as_posix()
    joined = posixpath.normpath(posixpath.join(rel_dir, clean))
    if joined != ".." and not joined.startswith("../"):
      archive_candidates = _script_variants([joined])
  return None, archive_candidates


def _resolve_path(path: str) -> pathlib.Path:
  """Resolves a Python script path into an absolute pathlib.Path."""
  clean = path.strip().removeprefix("/Workspace/").removeprefix("Workspace/")
  caller_dir = _CURRENT_NOTEBOOK_DIR.get()
  archive_relative_candidates: list[str] = []
  if caller_dir is not None and (
      clean.startswith("./") or clean.startswith("../")
  ):
    rel_fs_result, archive_relative_candidates = _resolve_relative_path(
        clean, caller_dir
    )
    if rel_fs_result is not None:
      return rel_fs_result

  rel = clean
  while rel.startswith("./") or rel.startswith("/"):
    rel = rel[2:] if rel.startswith("./") else rel[1:]

  full_candidates = list(
      dict.fromkeys(
          archive_relative_candidates + _script_variants([clean, rel])
      )
  )
  fs_result = _find_on_filesystem(full_candidates)
  if fs_result is not None:
    return fs_result

  zip_result = _resolve_from_zip_archives(full_candidates)
  if zip_result is not None:
    return zip_result

  base = os.path.basename(rel)
  if base and base != rel:
    base_candidates = _script_variants([base])
    fs_result = _find_on_filesystem(base_candidates)
    if fs_result is not None:
      return fs_result
    zip_result = _resolve_from_zip_archives(base_candidates)
    if zip_result is not None:
      return zip_result

  raise FileNotFoundError(f"Python script not found for path '{path}'.")


def _load_code(path: pathlib.Path) -> str:
  """Loads Python source code from a .py script file."""
  return path.read_text(encoding="utf-8")


class Notebook:
  """Drop-in replacement for Databricks dbutils.notebook."""

  def __init__(
      self,
      *,
      context: gcp_widgets.WidgetContext | None = None,
      spark: Any = None,
      api_factory: (
          Callable[[Any, gcp_widgets.WidgetContext], Any] | None
      ) = None,
  ) -> None:
    """Initializes the Notebook orchestration utility.

    Args:
      context: Optional WidgetContext instance. Defaults to the global default
        context.
      spark: Optional SparkSession instance.
      api_factory: Optional factory callable to create a child dbutils facade.
    """
    self._context: gcp_widgets.WidgetContext = (
        context if context is not None else gcp_widgets.get_default_context()
    )
    self._spark: Any = spark
    self._api_factory: (
        Callable[[Any, gcp_widgets.WidgetContext], Any] | None
    ) = api_factory

  def exit(self, value: Any = "") -> None:
    """Terminates child notebook execution and returns the value to the parent.

    Args:
      value: The return value or payload to send back to the caller.

    Raises:
      NotebookExitException: Always raised to stop execution and pass value.
    """
    raise NotebookExitException(value)

  def run(
      self,
      path: str,
      timeout_seconds: int = 3600,
      arguments: Mapping[str, str] | None = None,
  ) -> str:
    """Executes a child notebook or script in-process with isolated variable and widget scope.

    Args:
      path: The file path or Databricks workspace path to the Python script.
      timeout_seconds: Maximum time in seconds to allow the script to execute.
      arguments: Optional mapping of widget key-value pairs to pass into the
        child scope.

    Returns:
      The exit value returned by `dbutils.notebook.exit()`, or an empty string
      if no exit was called.

    Raises:
      TimeoutError: If execution exceeds `timeout_seconds`.
      FileNotFoundError: If the target script cannot be resolved.
      ValueError: If the target script is found in a zip archive under an
        unsafe member name (path traversal or a symlink escape) or matches
        several archive members ambiguously.
      Exception: Any unhandled exception raised during script execution.
    """
    run_args: Mapping[str, str] = arguments if arguments is not None else {}
    resolved_path: pathlib.Path = _resolve_path(path)
    code_content: str = _load_code(resolved_path)

    # Give the child its own SparkSession for SQL temp view and catalog
    # isolation. Only its `spark` global carries it: PySpark has no public API
    # that makes a session active for a single thread.
    active_spark: Any = self._get_active_spark()
    child_spark: Any = (
        active_spark.newSession()
        if hasattr(active_spark, "newSession")
        else active_spark
    )
    spark_context: Any = getattr(active_spark, "sparkContext", None) or getattr(
        child_spark, "sparkContext", None
    )
    job_group_id: str = f"in_process_nb_{uuid.uuid4().hex}"

    # Instantiate child dbutils facade sharing the widget context and passing
    # child_spark.
    child_dbutils: Any = self._create_child_dbutils(child_spark)

    # Isolated child execution namespace.
    child_namespace: dict[str, Any] = {
        "spark": child_spark,
        "dbutils": child_dbutils,
        "__name__": "__main__",
        "__file__": str(resolved_path),
        "__builtins__": builtins,
    }

    def _execute() -> str:
      with (
          _execution_scope(
              self._context,
              run_args,
              child_dbutils,
              spark_context,
              job_group_id,
              path,
              resolved_path.parent,
          ),
          _importable(resolved_path.parent),
      ):
        try:
          code_obj = compile(code_content, str(resolved_path), "exec")
          exec(code_obj, child_namespace)
          return ""
        except NotebookExitException as exit_exc:
          return exit_exc.value

    if timeout_seconds and timeout_seconds > 0:
      executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
      ctx = contextvars.copy_context()
      try:
        future = executor.submit(ctx.run, _execute)
        return future.result(timeout=timeout_seconds)
      except concurrent.futures.TimeoutError as exc:
        if spark_context is not None and hasattr(
            spark_context, "cancelJobGroup"
        ):
          try:
            spark_context.cancelJobGroup(job_group_id)
          except Exception:  # pylint: disable=broad-except
            pass
        raise TimeoutError(
            f"Notebook execution timed out after {timeout_seconds} seconds:"
            f" {path}"
        ) from exc
      finally:
        executor.shutdown(wait=False, cancel_futures=True)
    return _execute()

  def _get_active_spark(self) -> Any:
    """Returns the explicit SparkSession, else `get_active_spark()`."""
    return self._spark if self._spark is not None else get_active_spark()

  def _create_child_dbutils(self, child_spark: Any) -> Any:
    """Instantiates a child dbutils facade for the child execution scope."""
    if self._api_factory is not None:
      return self._api_factory(child_spark, self._context)
    return _DbutilsFacade(
        widgets=gcp_widgets.Widgets(context=self._context),
        notebook=self,
    )
