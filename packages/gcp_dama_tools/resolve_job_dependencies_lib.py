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

"""Extracts and resolves dependencies in a Databricks workspace."""

from __future__ import annotations

import ast
import collections
from collections.abc import Iterator, Mapping, Sequence
import enum
import json
import pathlib
import posixpath
import re
import subprocess
import sys
import tempfile
from typing import Any, NamedTuple
import urllib.parse

from absl import logging

from . import databricks_cli
from . import databricks_pagination


class ImportType(enum.StrEnum):
  """Type of Python import statement."""

  IMPORT = enum.auto()
  IMPORT_FROM = enum.auto()


class AstImport(NamedTuple):
  """Extracted Python import statement from AST.

  Attributes:
    import_type: Type of import statement (IMPORT or IMPORT_FROM).
    level: Relative import level (0 for absolute, 1 for '.', 2 for '..', etc.).
    module: Base module path for from-imports, or None.
    names: Sequence of imported symbol or submodule names.
  """

  import_type: ImportType
  level: int
  module: str | None
  names: Sequence[str]


# Standard libraries (from sys.stdlib_module_names) and common third-party
# modules.
_THIRD_PARTY_AND_STDLIB: frozenset[str] = sys.stdlib_module_names.union(
    (
        # Databricks / Spark / Orchestration
        """
        airflow dagster databricks dbt dbutils delta dlt great_expectations
        luigi prefect pyspark soda
        """
        # Data Science / ML
        """
        catboost category_encoders dask feature_engine featuretools hyperopt
        imbalanced-learn imblearn keras koalas lightgbm lime mlflow numpy
        optuna pandas pmdarima polars prophet pytorch ray scikit-learn scipy
        shap sklearn statsmodels tensorflow tf torch xgboost
        """
        # NLP / LLM
        """
        accelerate anthropic cohere datasets evaluate gensim langchain litellm
        llama_index mosaic mosaicml nltk openai peft replicate
        sentence_transformers spacy tiktoken together tokenizers transformers
        trl
        """
        # Viz / Dashboard
        """
        altair bokeh dash folium leaflet matplotlib panel plotly seaborn
        streamlit
        """
        # Connectors / Cloud
        """
        azure boto3 elasticsearch gcsfs google psycopg2 pymongo pymysql
        pyodbc redis s3fs snowflake sqlalchemy
        """
        # CV / Geo
        """
        PIL Pillow cv2 detectron2 geopandas h3 rasterio shapely torchvision
        """
    ).split()
)

_RUN_RE: re.Pattern[str] = re.compile(
    r"^\s*(?:#\s*MAGIC\s+)?%run\s+(?P<target_path>\"[^\"]+\"|'[^']+'|[^\s]+)",
    re.MULTILINE,
)
_MAGIC_RE: re.Pattern[str] = re.compile(
    r"^\s*(?:#\s*MAGIC\s+)?%(?:run|sql|md|pip|sh|conda|scala|python|r)\b.*$",
    re.MULTILINE,
)


def _strip_magics(content: str) -> str:
  """Replaces magic command lines with empty lines for safe AST parsing."""
  return _MAGIC_RE.sub("", content)


def extract_run_dependencies(
    *, content: str, current_notebook_path: str
) -> list[str]:
  """Extracts workspace paths from %run commands in notebook content.

  Args:
    content: Raw notebook source content.
    current_notebook_path: Absolute workspace path of the importing notebook.

  Returns:
    List of normalized absolute workspace paths to %run targets.
  """
  curr_dir: str = posixpath.dirname(current_notebook_path)
  return [
      posixpath.normpath(posixpath.join(curr_dir, target))
      for match in _RUN_RE.finditer(content)
      if (target := match.group("target_path").strip("\"'"))
  ]


def extract_imports_from_ast(content: str) -> list[AstImport]:
  """Parses Python code and extracts import statements from AST.

  Args:
    content: Notebook Python code string (may contain magic lines).

  Returns:
    A list of AstImport instances.
  """
  try:
    tree: ast.AST = ast.parse(_strip_magics(content))
  except SyntaxError as err:
    logging.warning("AST parse failed: %r", err)
    return []

  imports: list[AstImport] = []
  for node in ast.walk(tree):
    if isinstance(node, (ast.Import, ast.ImportFrom)):
      names: list[str] = [alias.name for alias in node.names]
      if isinstance(node, ast.Import):
        imports.append(AstImport(ImportType.IMPORT, 0, None, names))
      else:
        imports.append(
            AstImport(ImportType.IMPORT_FROM, node.level, node.module, names)
        )
  return imports


def _is_third_party_or_stdlib(import_name: str) -> bool:
  """Returns True if import root module is in third-party / stdlib set."""
  root_module, _, _ = import_name.partition(".")
  return root_module in _THIRD_PARTY_AND_STDLIB


_MODULE_EXTENSIONS: tuple[str, ...] = ("", ".py", "/__init__", "/__init__.py")
_WORKSPACE_PREFIX: str = "/Workspace"
_EXPORTED_NOTEBOOK_STEM: str = "notebook_source"
_NOTEBOOK_EXTENSIONS: frozenset[str] = frozenset(
    {".py", ".sql", ".scala", ".r", ""}
)


def _find_matching_workspace_file(
    path: str, workspace_files: Mapping[str, Any]
) -> str | None:
  """Checks if a path exists in workspace_files with common extensions."""
  candidates: tuple[str, ...] = (path.removeprefix(_WORKSPACE_PREFIX), path)
  for candidate in dict.fromkeys(candidates):
    if match := next(
        (
            p
            for ext in _MODULE_EXTENSIONS
            if (p := candidate + ext) in workspace_files
        ),
        None,
    ):
      return match
  return None


def _resolve_import_path(
    current_notebook_path: str,
    import_name: str,
    workspace_files: Mapping[str, Any],
) -> str | None:
  """Resolves a dotted import name to an absolute workspace path."""
  module_path: str = import_name.replace(".", "/")
  search_dir: str = posixpath.dirname(current_notebook_path)

  while True:
    candidate: str = posixpath.normpath(posixpath.join(search_dir, module_path))
    if match := _find_matching_workspace_file(candidate, workspace_files):
      return match
    if not search_dir or search_dir == "/":
      return None
    search_dir = posixpath.dirname(search_dir)


def _resolve_standard_import(
    names: Sequence[str],
    current_path: str,
    workspace_files: Mapping[str, Any],
) -> list[str]:
  """Resolves standard 'import X' statements to workspace paths."""
  resolved_paths: list[str] = []
  for name in names:
    if _is_third_party_or_stdlib(name):
      continue
    if path := _resolve_import_path(current_path, name, workspace_files):
      resolved_paths.append(path)
    else:
      logging.warning("Could not resolve import '%s' in %s", name, current_path)
  return resolved_paths


def _resolve_relative_from_import(
    imp: AstImport,
    current_path: str,
    workspace_files: Mapping[str, Any],
) -> list[str]:
  """Resolves relative 'from ..X import Y' statements to workspace paths."""
  base_dir: str = posixpath.dirname(current_path)
  for _ in range(imp.level - 1):
    base_dir = posixpath.dirname(base_dir)

  target_dir: str = (
      posixpath.normpath(posixpath.join(base_dir, imp.module.replace(".", "/")))
      if imp.module
      else base_dir
  )
  base_target: str = (
      target_dir if imp.module else posixpath.join(base_dir, "__init__")
  )
  resolved_paths: list[str] = []
  if base_match := _find_matching_workspace_file(base_target, workspace_files):
    resolved_paths.append(base_match)

  for name in imp.names:
    test_path: str = posixpath.normpath(posixpath.join(target_dir, name))
    if (
        sub := _find_matching_workspace_file(test_path, workspace_files)
    ) and sub not in resolved_paths:
      resolved_paths.append(sub)

  if not resolved_paths:
    dots: str = "." * imp.level
    logging.warning(
        "Could not resolve relative 'from %s%s import ...' in %s",
        dots,
        imp.module or "",
        current_path,
    )
  return resolved_paths


def _resolve_absolute_from_import(
    module: str,
    names: Sequence[str],
    current_path: str,
    workspace_files: Mapping[str, Any],
) -> list[str]:
  """Resolves absolute 'from X import Y' statements to workspace paths."""
  if _is_third_party_or_stdlib(module):
    return []

  resolved_paths: list[str] = []
  if base := _resolve_import_path(current_path, module, workspace_files):
    resolved_paths.append(base)

  for name in names:
    sub_import: str = f"{module}.{name}"
    if (
        sub := _resolve_import_path(current_path, sub_import, workspace_files)
    ) and sub not in resolved_paths:
      resolved_paths.append(sub)

  if not resolved_paths:
    logging.warning(
        "Could not resolve absolute 'from %s import ...' in %s",
        module,
        current_path,
    )
  return resolved_paths


def _resolve_from_import(
    imp: AstImport,
    current_path: str,
    workspace_files: Mapping[str, Any],
) -> list[str]:
  """Resolves 'from X import Y' statements (relative or absolute)."""
  if imp.level > 0:
    return _resolve_relative_from_import(imp, current_path, workspace_files)
  if imp.module:
    return _resolve_absolute_from_import(
        imp.module, imp.names, current_path, workspace_files
    )
  return []


def resolve_ast_imports(
    *,
    imports: Sequence[AstImport],
    current_path: str,
    workspace_files: Mapping[str, Any],
) -> list[str]:
  """Resolves extracted AST imports to workspace paths, filtering 3rd-party.

  Args:
    imports: Sequence of extracted AstImport instances.
    current_path: Absolute workspace path of the importing notebook.
    workspace_files: Map of existing workspace file paths.

  Returns:
    List of resolved absolute workspace paths.
  """
  resolved_paths: list[str] = []
  for imp in imports:
    match imp.import_type:
      case ImportType.IMPORT:
        resolved_paths.extend(
            _resolve_standard_import(imp.names, current_path, workspace_files)
        )
      case ImportType.IMPORT_FROM:
        resolved_paths.extend(
            _resolve_from_import(imp, current_path, workspace_files)
        )
  return resolved_paths


def _run_databricks_cli(
    args: Sequence[str],
    *,
    databricks_profile: str,
    operation: str,
) -> str | None:
  """Executes a Databricks CLI command, returning stdout or None on failure."""
  # Callers put `--` before positional values (job IDs, workspace paths) so
  # leading-dash values are not parsed as flags. `--profile=<name>` keeps the
  # flag and value in one argument without relying on pflag's two-token parsing.
  command: list[str] = [
      "databricks",
      f"--profile={databricks_profile}",
      *args,
  ]
  try:
    result = subprocess.run(command, check=True, capture_output=True, text=True)
    return result.stdout
  except subprocess.CalledProcessError as err:
    logging.warning(
        "%s failed (exit code %d): %s",
        operation,
        err.returncode,
        (err.stderr or "").strip() or repr(err),
    )
    return None
  except (OSError, UnicodeError) as err:
    logging.warning("%s failed: %r", operation, err)
    return None


def list_workspace_recursive(
    *, databricks_profile: str, path: str = "/"
) -> list[dict[str, Any]]:
  """Recursively lists all files and notebooks in the Databricks workspace.

  Args:
    databricks_profile: Databricks CLI authentication profile.
    path: Base workspace path to list.

  Returns:
    A list of workspace object dictionaries.
  """
  normalized_path: str = path.removeprefix(_WORKSPACE_PREFIX) or "/"
  output: str | None = _run_databricks_cli(
      ["workspace", "list", "-o", "json", "--", normalized_path],
      databricks_profile=databricks_profile,
      operation=f"Listing workspace path {normalized_path}",
  )
  if output is None:
    return []

  try:
    workspace_payload: Any = json.loads(output)
  except json.JSONDecodeError as err:
    logging.warning(
        "Failed to parse workspace JSON for %s: %r", normalized_path, err
    )
    return []

  match workspace_payload:
    case {"objects": list() as raw_entries} | (list() as raw_entries):
      pass
    case _:
      return []

  workspace_objects: list[dict[str, Any]] = []
  for entry in raw_entries:
    match entry:
      case {
          "path": str() as raw_path,
          "object_type": "DIRECTORY" | "REPO" | "REPOS",
      } if raw_path:
        workspace_objects.extend(
            list_workspace_recursive(
                databricks_profile=databricks_profile,
                path=raw_path.removeprefix(_WORKSPACE_PREFIX) or "/",
            )
        )
      case {"path": str() as raw_path} if raw_path:
        workspace_objects.append(
            entry | {"path": raw_path.removeprefix(_WORKSPACE_PREFIX)}
        )
  return workspace_objects


def fetch_job_initial_notebooks(
    *, databricks_profile: str, job_id: str
) -> list[str]:
  """Retrieves notebook and Python task file paths for a Databricks job.

  Args:
    databricks_profile: Databricks CLI authentication profile.
    job_id: Databricks job identifier.

  Returns:
    List of initial notebook and Python task workspace paths.
  """
  output: str | None = _run_databricks_cli(
      ["jobs", "get", "-o", "json", "--", job_id],
      databricks_profile=databricks_profile,
      operation=f"Fetching job details for {job_id}",
  )
  if output is None:
    return []

  try:
    job_info: Any = json.loads(output)
  except json.JSONDecodeError as err:
    logging.warning("Failed to parse job JSON for %s: %r", job_id, err)
    return []

  match job_info:
    case {"settings": {"tasks": list() as tasks}} | {"tasks": list() as tasks}:
      pass
    case _:
      return []

  initial_notebooks: list[str] = []
  for task in tasks:
    match task:
      case {"notebook_task": {"notebook_path": str() as raw_path}} | {
          "spark_python_task": {"python_file": str() as raw_path}
      } if raw_path:
        initial_notebooks.append(raw_path.removeprefix(_WORKSPACE_PREFIX))
  return initial_notebooks


def _is_exported_notebook_file(file_path: pathlib.Path) -> bool:
  """Returns True if file_path matches exported notebook stem and extension."""
  return (
      file_path.is_file()
      and file_path.stem == _EXPORTED_NOTEBOOK_STEM
      and file_path.suffix.lower() in _NOTEBOOK_EXTENSIONS
  )


def download_notebook_source(
    *, databricks_profile: str, path: str
) -> str | None:
  """Exports notebook source content from Databricks workspace.

  Supports common Databricks notebook formats (Python, SQL, Scala, R).
  If the notebook cannot be found or export fails, logs a warning and
  returns None.

  Args:
    databricks_profile: Databricks CLI authentication profile.
    path: Workspace path of the notebook to export.

  Returns:
    Notebook source content as a string, or None if export fails.
  """
  with tempfile.TemporaryDirectory() as temp_dir:
    temp_file = pathlib.Path(temp_dir) / _EXPORTED_NOTEBOOK_STEM
    if (
        _run_databricks_cli(
            [
                "workspace",
                "export",
                "--file",
                str(temp_file),
                "--format",
                "SOURCE",
                "--",
                path.removeprefix(_WORKSPACE_PREFIX),
            ],
            databricks_profile=databricks_profile,
            operation=f"Exporting notebook {path}",
        )
        is None
    ):
      return None

    # When exporting with SOURCE format, Databricks CLI appends a language-
    # specific extension (e.g. .py, .sql, .scala, .r) to the target stem
    # based on the notebook's primary language. Find the single exported file
    # matching the expected stem while ignoring hidden checksums or sidecars.
    target_file: pathlib.Path | None = next(
        filter(_is_exported_notebook_file, pathlib.Path(temp_dir).iterdir()),
        None,
    )
    if target_file is None:
      logging.warning("No file exported for notebook %s", path)
      return None
    try:
      return target_file.read_text(encoding="utf-8", errors="replace")
    except OSError as err:
      logging.warning("Failed to read notebook source for %s: %r", path, err)
      return None


def _extract_lineage_targets(item: Any) -> Iterator[str]:
  """Yields table names and file paths from a lineage tracking item."""
  match item:
    case {"tableInfo": {"name": str() as name}} if name:
      yield name
  match item:
    case {"fileInfo": {"path": str() as path}} if path:
      yield path


_LINEAGE_TRACKING_ENDPOINT: str = "/api/2.0/lineage-tracking/job-table-lineages"
_LINEAGE_KEYS: tuple[str, ...] = ("upstreams", "downstreams", "lineages")


def _fetch_lineage_page(
    *, databricks_profile: str, job_id: str, page_token: str | None
) -> Mapping[str, Any]:
  """Fetches one page of job lineage through the Databricks CLI.

  Args:
    databricks_profile: Databricks CLI authentication profile.
    job_id: Databricks job identifier.
    page_token: Token of the page to fetch, or None for the first page.

  Returns:
    The decoded JSON payload of the page.

  Raises:
    databricks_pagination.PaginationError: If the page cannot be fetched or
      is not a valid lineage payload.
  """
  query: dict[str, str] = {"job_id": job_id}
  if page_token:
    query[databricks_pagination.PAGE_TOKEN_PARAM] = page_token
  try:
    return databricks_cli.run_databricks_api(
        "GET",
        f"{_LINEAGE_TRACKING_ENDPOINT}?{urllib.parse.urlencode(query)}",
        databricks_profile=databricks_profile,
    )
  except databricks_cli.Error as err:
    raise databricks_pagination.PaginationError(str(err)) from err


def fetch_data_dependencies_from_lineage(
    *, databricks_profile: str, job_id: str
) -> set[str]:
  """Fetches table and data dependencies for a job via the lineage API.

  Queries every page of the lineage endpoint and extracts only table names
  (`tableInfo.name`) and file paths (`fileInfo.path`) from upstream,
  downstream, and lineage entries. All other lineage metadata (such as
  column lineage, entity types, or pipelines) are ignored and discarded.

  Args:
    databricks_profile: Databricks CLI authentication profile.
    job_id: Databricks job identifier.

  Returns:
    Set of dependency table and file path strings. Empty if any page of the
    lineage could not be read, so that a partial result is never returned.
  """
  try:
    pages = databricks_pagination.fetch_all_pages(
        lambda page_token: _fetch_lineage_page(
            databricks_profile=databricks_profile,
            job_id=job_id,
            page_token=page_token,
        ),
        list_keys=_LINEAGE_KEYS,
    )
  except databricks_pagination.PaginationError as err:
    logging.warning("Failed to fetch lineage for job %s: %s", job_id, err)
    return set()

  dependencies: set[str] = set()
  for items in pages.values():
    for item in items:
      dependencies.update(_extract_lineage_targets(item))
  return dependencies


def _extract_file_dependencies(
    *,
    databricks_profile: str,
    current_path: str,
    workspace_files: Mapping[str, Any],
) -> Iterator[str]:
  """Yields workspace file dependencies found in notebook content.

  Args:
    databricks_profile: Databricks CLI authentication profile.
    current_path: Workspace path of the notebook being analyzed.
    workspace_files: Mapping of known workspace paths to object metadata.

  Yields:
    Resolved workspace paths referenced via %run or Python AST imports.
  """
  content: str | None = download_notebook_source(
      databricks_profile=databricks_profile, path=current_path
  )
  if not content:
    return
  for run_dep in extract_run_dependencies(
      content=content, current_notebook_path=current_path
  ):
    if resolved := _find_matching_workspace_file(run_dep, workspace_files):
      yield resolved
    else:
      logging.warning(
          "Could not resolve %%run target %r in %s", run_dep, current_path
      )
  yield from resolve_ast_imports(
      imports=extract_imports_from_ast(content),
      current_path=current_path,
      workspace_files=workspace_files,
  )


def resolve_job_dependencies(
    *,
    databricks_profile: str,
    job_id: str,
) -> set[str]:
  """Resolves all transitive code and data dependencies for a Databricks job.

  Args:
    databricks_profile: Databricks CLI authentication profile.
    job_id: Databricks job identifier.

  Returns:
    Set of resolved workspace paths, Unity Catalog tables, and file paths.
  """
  logging.info("Mapping workspace files...")
  workspace_objects: list[dict[str, Any]] = list_workspace_recursive(
      databricks_profile=databricks_profile, path="/"
  )
  workspace_files: Mapping[str, Any] = {
      obj["path"]: obj for obj in workspace_objects if "path" in obj
  }
  logging.info("Mapped %d objects in workspace.", len(workspace_files))

  initial_notebooks: list[str] = fetch_job_initial_notebooks(
      databricks_profile=databricks_profile, job_id=job_id
  )
  if not initial_notebooks:
    logging.info("No notebook or python tasks found in job %s.", job_id)

  queue: collections.deque[str] = collections.deque(initial_notebooks)
  visited: set[str] = set()

  logging.info("Fetching data dependencies from lineage...")
  dependencies: set[str] = fetch_data_dependencies_from_lineage(
      databricks_profile=databricks_profile, job_id=job_id
  )

  while queue:
    current_path: str = queue.popleft()
    if current_path in visited:
      continue
    visited.add(current_path)
    dependencies.add(current_path)

    logging.info("Resolving dependencies for %s...", current_path)
    queue.extend(
        _extract_file_dependencies(
            databricks_profile=databricks_profile,
            current_path=current_path,
            workspace_files=workspace_files,
        )
    )

  return dependencies
