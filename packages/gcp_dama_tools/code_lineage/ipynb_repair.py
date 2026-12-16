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

"""Repairs files whose JSON the workspace dumper broke by redaction.

The `dbx-dumper` tool replaces each line that held a secret with the bare line
`THIS LINE CONTAINED A SECRET THAT WAS REMOVED`, keeping its indentation. In a
pretty-printed JSON file that leaves the file invalid JSON.
`repair_redacted_ipynb` puts a JSON string back in place of each such marker
line of an `.ipynb` file, where each `source` line is one array element, so the
notebook can be mirrored and parsed again; every other line is kept byte for
byte. `repair_redacted_json` drops the marker lines of any other JSON file,
such as a dumped job, and says which objects or arrays lost them.
"""

from collections.abc import Mapping, Sequence
import dataclasses
import itertools
import json
import re
import types

from . import code_mirror
from . import json_values

REDACTION_MARKER = "THIS LINE CONTAINED A SECRET THAT WAS REMOVED"
_PLACEHOLDER = "<secret removed by dumper>"
_DEFAULT_LINE_COMMENT = "#"
# Line comment by notebook language, as `code_mirror` reports it.
_LINE_COMMENTS = types.MappingProxyType({
    "PYTHON": "#",
    "R": "#",
    "SQL": "--",
    "SCALA": "//",
})
# A Databricks language magic as the first token of a cell's first non-blank
# line, as `notebook_splitter` routes it.
_LANGUAGE_MAGIC = re.compile(r"%(python|sql|scala|r)(?:\s|$)")
# A JSON string token, escapes included.
_JSON_STRING = re.compile(r'"(?:[^"\\]|\\.)*"', re.DOTALL)


@dataclasses.dataclass(frozen=True)
class Repaired:
  """A repaired `.ipynb` file.

  Attributes:
    content: The repaired file, a valid JSON object.
    redacted_lines: The number of marker lines that were replaced.
  """

  content: bytes
  redacted_lines: int


@dataclasses.dataclass(frozen=True)
class RepairedJson:
  """A JSON file parsed after its dumper marker lines were dropped.

  Attributes:
    value: The parsed JSON value.
    redacted_lines: The number of marker lines dropped.
    redacted_paths: The JSON path (keys and array indices from the root) of the
      innermost object or array that held each marker line; `()` for a marker
      outside the root value.
  """

  value: object
  redacted_lines: int
  redacted_paths: frozenset[json_values.JsonPath]


@dataclasses.dataclass
class _Frame:
  """An object or array open at some point of a JSON text."""

  path: json_values.JsonPath
  is_array: bool
  # The current array index, or the last key or string value of the object;
  # a key always comes last before a nested container opens.
  slot: str | int = 0


def count_marker_lines(data: bytes) -> int:
  """Returns the number of dumper marker lines in `data`.

  A marker line holds `REDACTION_MARKER` and nothing else but whitespace.

  Args:
    data: File content; bytes that are not valid UTF-8 never match.
  """
  lines = data.decode("utf-8", errors="replace").split("\n")
  return len(_marker_indices(lines))


def repair_redacted_ipynb(data: bytes) -> Repaired | None:
  """Returns `.ipynb` content `data` with its dumper marker lines repaired.

  Each marker line becomes a JSON string element with the same indentation
  and line ending: a line comment in the notebook's language (`#` for Python,
  R or an unknown language, `--` for SQL, `//` for Scala), or in the cell's
  language if the cell starts with a `%python`, `%sql`, `%scala` or `%r`
  magic, followed by
  ` <secret removed by dumper>` and a newline. The element gets a trailing
  comma unless the next non-blank line closes an array (`]`).

  Args:
    data: The `.ipynb` file content, which is expected not to parse.

  Returns:
    The repaired content and the number of marker lines, or None if `data` is
    not valid UTF-8, has no marker line, or is still not a JSON object after
    the repair (e.g. a marker replaced an object member, or the file is
    broken for another reason).
  """
  try:
    text = data.decode("utf-8")
  except UnicodeDecodeError:
    return None
  lines = text.split("\n")
  markers = _marker_indices(lines)
  if not markers:
    return None
  content = _replace_markers(
      lines, markers, f"{_DEFAULT_LINE_COMMENT} {_PLACEHOLDER}"
  )
  notebook = code_mirror.parse_ipynb_object(content)
  if notebook is None:
    return None
  language = code_mirror.ipynb_notebook_language(notebook) or ""
  notebook_comment = _LINE_COMMENTS.get(language, _DEFAULT_LINE_COMMENT)
  comments = _marker_comments(notebook, notebook_comment)
  if len(comments) != len(markers):
    # A source line already held the placeholder text, so the markers cannot
    # be matched to cells; fall back to the notebook's language.
    comments = [notebook_comment] * len(markers)
  if any(comment != _DEFAULT_LINE_COMMENT for comment in comments):
    # Only the text inside the JSON strings changes, so this still parses.
    content = _replace_markers(
        lines, markers, [f"{comment} {_PLACEHOLDER}" for comment in comments]
    )
  return Repaired(content=content, redacted_lines=len(markers))


def repair_redacted_json(data: bytes) -> RepairedJson | None:
  """Returns JSON `data` parsed with its dumper marker lines dropped.

  A comma that a dropped run of lines leaves before a closing `}` or `]` is
  removed too. This works line by line, as a JSON string cannot hold a raw
  line break.

  Args:
    data: The file content, which is expected not to parse.

  Returns:
    The value, the number of marker lines and the containers that held them,
    or None if `data` is not valid UTF-8, has no marker line, or is still not
    JSON after the repair (e.g. a marker replaced the line that opened an
    object, or the file is broken for another reason).
  """
  try:
    lines = data.decode("utf-8-sig").split("\n")
  except UnicodeDecodeError:
    return None
  markers = set(_marker_indices(lines))
  if not markers:
    return None
  kept: list[str] = []
  # The index in `kept` of the line after each run of marker lines.
  runs: list[int] = []
  for index, line in enumerate(lines):
    if index not in markers:
      kept.append(line)
    elif index - 1 not in markers:
      runs.append(len(kept))
  for run in runs:
    after = next((line for line in kept[run:] if line.strip()), "")
    before = next((i for i in range(run - 1, -1, -1) if kept[i].strip()), None)
    if before is not None and after.lstrip().startswith(("}", "]")):
      line = kept[before]
      body = line.rstrip()
      if body.endswith(","):
        kept[before] = body[:-1] + line[len(body) :]
  text = "\n".join(kept)
  try:
    value = json.loads(text)
  except (ValueError, RecursionError):  # Still broken, or nested too deeply.
    return None
  starts = list(
      itertools.accumulate((len(line) + 1 for line in kept), initial=0)
  )
  offsets = [starts[run] if run < len(kept) else len(text) for run in runs]
  return RepairedJson(
      value, len(markers), frozenset(_container_paths(text, offsets))
  )


def _container_paths(
    text: str, offsets: Sequence[int]
) -> set[json_values.JsonPath]:
  """Returns the path of the innermost container open at each of `offsets`.

  Args:
    text: Valid JSON.
    offsets: Character offsets into `text`, in ascending order.
  """
  paths: set[json_values.JsonPath] = set()
  stack: list[_Frame] = []
  pending = iter(offsets)
  next_offset = next(pending, None)
  position = 0
  while next_offset is not None:
    if next_offset <= position:  # The run sat before the character here.
      paths.add(stack[-1].path if stack else ())
      next_offset = next(pending, None)
      continue
    char = text[position]
    top = stack[-1] if stack else None
    if char == '"':
      token = _JSON_STRING.match(text, position)
      assert token is not None  # `text` is valid JSON.
      if top is not None and not top.is_array:
        top.slot = json.loads(token.group())
      position = token.end()
      continue
    if char in "{[":
      path = () if top is None else (*top.path, top.slot)
      stack.append(_Frame(path, is_array=char == "["))
    elif char in "}]":
      stack.pop()
    elif char == "," and top is not None and top.is_array:
      top.slot = int(top.slot) + 1
    position += 1
  return paths


def _marker_comments(
    notebook: Mapping[str, object], notebook_comment: str
) -> list[str]:
  """Returns the line comment for each placeholder string, in file order.

  `notebook` is the JSON parsed after the first repair pass, whose placeholder
  strings stand at the marker lines. JSON objects keep their key order when
  decoded, so walking `notebook` in order visits them in file order. A
  placeholder inside a cell that starts with a language magic (e.g. `%python`
  in a SQL notebook) gets that language's comment; any other placeholder gets
  `notebook_comment`.

  Args:
    notebook: The parsed notebook.
    notebook_comment: The line comment of the notebook's language.
  """
  default_text = f"{_DEFAULT_LINE_COMMENT} {_PLACEHOLDER}\n"
  comments: list[str] = []

  def walk(value: object, comment: str) -> None:
    if isinstance(value, str):
      if value == default_text:
        comments.append(comment)
    elif isinstance(value, Mapping):
      for item in value.values():
        walk(item, comment)
    elif isinstance(value, list):
      for item in value:
        walk(item, comment)

  for key, value in notebook.items():
    if key == "cells" and isinstance(value, list):
      for cell in value:
        walk(cell, _cell_comment(cell, notebook_comment))
    else:
      walk(value, notebook_comment)
  return comments


def _cell_comment(cell: object, notebook_comment: str) -> str:
  """Returns the line comment of `cell`'s language magic, if it has one."""
  source = cell.get("source") if isinstance(cell, Mapping) else None
  if isinstance(source, str):
    source = source.splitlines()
  if not isinstance(source, list):
    return notebook_comment
  for line in source:
    if not isinstance(line, str) or not line.strip():
      continue
    match = _LANGUAGE_MAGIC.match(line.strip())
    if match is None:
      return notebook_comment
    return _LINE_COMMENTS[match.group(1).upper()]
  return notebook_comment


def _marker_indices(lines: Sequence[str]) -> list[int]:
  """Returns the indices of the marker lines in `lines`."""
  return [
      index
      for index, line in enumerate(lines)
      if line.strip() == REDACTION_MARKER
  ]


def _replace_markers(
    lines: Sequence[str], markers: Sequence[int], texts: str | Sequence[str]
) -> bytes:
  """Returns `lines` joined by line feeds, with JSON strings for the markers.

  Args:
    lines: The file's lines, split on line feeds; a CRLF line keeps its CR.
    markers: The indices of the marker lines.
    texts: The text of the JSON string element that replaces each marker, either
      one for all markers or one per marker; a newline is added.
  """
  if isinstance(texts, str):
    texts = [texts] * len(markers)
  repaired = list(lines)
  for index, text in zip(markers, texts, strict=True):
    element = json.dumps(text + "\n")
    line = lines[index]
    indent = line[: len(line) - len(line.lstrip())]
    comma = "" if _next_line_closes_array(lines, index) else ","
    ending = "\r" if line.endswith("\r") else ""
    repaired[index] = f"{indent}{element}{comma}{ending}"
  return "\n".join(repaired).encode("utf-8")


def _next_line_closes_array(lines: Sequence[str], index: int) -> bool:
  """Returns whether the first non-blank line after `index` starts with `]`."""
  for line in lines[index + 1 :]:
    stripped = line.strip()
    if stripped:
      return stripped.startswith("]")
  return False
