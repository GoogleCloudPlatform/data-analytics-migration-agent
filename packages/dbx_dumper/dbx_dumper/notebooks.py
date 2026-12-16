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

"""Strips execution outputs and run state from Jupyter notebooks.

Databricks exports notebooks in Jupyter format with everything the last run
left behind: cell outputs (rendered tables, raw result rows, stdout, error
traces, plots), run timestamps, and Structured Streaming progress. The dump is
about source code, and those outputs routinely hold customer data, dwarf the
code (90% of the bytes in a sampled workspace) and push large notebooks past
the export size limit on the way back in.

What is removed:

*   every cell's `outputs` and `execution_count`;
*   the `application/vnd.databricks.v1+output` cell metadata (raw table rows
    and error payloads);
*   run state inside `application/vnd.databricks.v1+cell`, see
    `_CELL_RUN_STATE_KEYS`;
*   standard Jupyter `execution` timing metadata on cells;
*   `mostRecentlyExecutedCommandWithImplicitDF` from the notebook metadata.

Everything else is left alone: cell sources and types, titles, widgets,
dashboards, language and environment settings. A stripped notebook imports
back into Databricks and exports to the same `SOURCE` as the original.
"""

from __future__ import annotations

import json
from typing import Any

_OUTPUT_KEY = "application/vnd.databricks.v1+output"
_CELL_KEY = "application/vnd.databricks.v1+cell"
_NOTEBOOK_KEY = "application/vnd.databricks.v1+notebook"

# Run state Databricks records per cell. Authoring keys such as `title`,
# `showTitle`, `inputWidgets`, `nuid` and `cellMetadata` are kept.
_CELL_RUN_STATE_KEYS: frozenset[str] = frozenset({
    "commandResult",
    "error",
    "errorSummary",
    "executionStatus",
    "finishTime",
    "outputMetadata",
    "startTime",
    "streamStates",
    "submitTime",
    "tableResultSettingsMap",
})

# Run state Databricks records in `notebookMetadata`.
_NOTEBOOK_RUN_STATE_KEYS: frozenset[str] = frozenset({
    "mostRecentlyExecutedCommandWithImplicitDF",
})


def _strip_cell(cell: dict[str, Any]) -> None:
  """Removes outputs and run state from one cell, in place."""
  if cell.get("cell_type") == "code":
    cell["outputs"] = []
    cell["execution_count"] = None
  else:
    # nbformat 4 allows neither key on markdown or raw cells.
    cell.pop("outputs", None)
    cell.pop("execution_count", None)

  metadata = cell.get("metadata")
  if not isinstance(metadata, dict):
    return
  metadata.pop(_OUTPUT_KEY, None)
  metadata.pop("execution", None)
  dbx_cell = metadata.get(_CELL_KEY)
  if isinstance(dbx_cell, dict):
    for key in _CELL_RUN_STATE_KEYS:
      dbx_cell.pop(key, None)


def _strip_notebook_metadata(notebook: dict[str, Any]) -> None:
  """Removes run state from the notebook-level metadata, in place."""
  metadata = notebook.get("metadata")
  if not isinstance(metadata, dict):
    return
  dbx_notebook = metadata.get(_NOTEBOOK_KEY)
  if not isinstance(dbx_notebook, dict):
    return
  inner = dbx_notebook.get("notebookMetadata")
  if isinstance(inner, dict):
    for key in _NOTEBOOK_RUN_STATE_KEYS:
      inner.pop(key, None)


def strip_outputs(content: bytes) -> bytes:
  """Returns a Jupyter notebook with its outputs and run state removed.

  Content that is not a Jupyter notebook (not UTF-8 JSON, or no `cells` list)
  is returned unchanged: a workspace `.ipynb` file can hold anything, and it is
  better dumped as it is than not at all.

  Args:
    content: The notebook as exported, in Jupyter (`.ipynb`) format.

  Returns:
    The stripped notebook, serialized the way Databricks exports it, or
    `content` itself if it could not be parsed as a notebook.
  """
  try:
    notebook = json.loads(content.decode("utf-8-sig"))
  except (UnicodeDecodeError, json.JSONDecodeError):
    return content
  if not isinstance(notebook, dict) or not isinstance(
      notebook.get("cells"), list
  ):
    return content

  for cell in notebook["cells"]:
    if isinstance(cell, dict):
      _strip_cell(cell)
  _strip_notebook_metadata(notebook)
  return json.dumps(notebook, indent=1, ensure_ascii=False).encode("utf-8")
