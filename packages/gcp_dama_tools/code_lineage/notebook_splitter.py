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

"""Splits Databricks notebooks and code units into cells for S1 extractors.

`split_source` splits the text of a notebook exported in SOURCE format, as the
S0 code loader mirrors it, at its `<comment> COMMAND ----------` lines, where
`<comment>` is `#` (Python, R), `--` (SQL) or `//` (Scala). A cell whose
non-blank lines all start with `<comment> MAGIC` loses those prefixes, and a
leading `<comment> DBTITLE <n>,<title>` line becomes `Cell.title`. A cell is
in the notebook language unless its first non-blank line is a `%python`,
`%sql`, `%scala` or `%r` magic. A `%run` cell has `language=None` and a
`RunCommand` record in `Cell.run`. `%md` cells are dropped; `%sh`, `%pip`,
`%fs`, `%conda` and unknown magics go to `SplitNotebook.metadata_cells` only.

`split_code_unit` reads the mirror file of a stored `code_unit` node: a
notebook is split with `split_source`, a `.py`, `.sql`, `.scala` or `.r` file
and a DBSQL query become one cell, and other units give no cells. A file (with
any extension or none) whose first line is a `<comment> Databricks notebook
source` header is a notebook in the header's language, split from line 2.

`Cell.index` is the 1-based position in the notebook, so dropped and empty
cells leave gaps. Line `k` of `Cell.code` is line `Cell.start_line + k - 1` of
the SOURCE export (or Git file). Nothing is stored: extractors call this
in-process.
"""

from collections.abc import Iterable, Mapping, Sequence
import dataclasses
import enum
import json
import pathlib
import posixpath
import re
import shlex
import types
from typing import NamedTuple

from . import code_mirror
from . import ids
from . import model


class Language(enum.StrEnum):
  """A cell language that S1 extractors parse."""

  PYTHON = "PYTHON"
  SQL = "SQL"
  SCALA = "SCALA"
  R = "R"


@dataclasses.dataclass(frozen=True)
class RunCommand:
  """A parsed `%run` line: the notebook it includes and its arguments.

  Attributes:
    raw_target: The target as written, without shell quotes; for a line that
      cannot be tokenized, the whole text after `%run`.
    target_path: The target as an absolute, normalized workspace path without a
      `/Workspace` prefix, or None if it cannot be resolved (see `error`).
    arguments: The `$key=value` arguments, in line order, without quotes; a copy
      of the mapping passed in.
    error: Why `target_path` is None, or None if it was resolved.
  """

  raw_target: str
  target_path: str | None
  # Left out of the hash: a dict is not hashable. The mapping is copied.
  arguments: Mapping[str, str] = dataclasses.field(hash=False)
  error: str | None = None

  def __post_init__(self) -> None:
    object.__setattr__(self, "arguments", dict(self.arguments))


@dataclasses.dataclass(frozen=True)
class Cell:
  """One notebook cell and where it is in the exported file.

  Attributes:
    index: 1-based position of the cell in the notebook, counting dropped and
      empty cells.
    language: The language of `code`, or None for a `%run` or metadata cell.
    code: The cell text without `MAGIC` prefixes, the DBTITLE line, and leading
      or trailing blank lines. A language magic token is removed too (code after
      it on the same line is kept); a metadata cell keeps its magic line, and a
      `%run` cell is its `%run` line.
    start_line: 1-based line of the first line of `code` (in the file for
      `split_source`, or within the cell's `source` for `split_ipynb`).
    end_line: 1-based line of the last line of `code` (in the file for
      `split_source`, or within the cell's `source` for `split_ipynb`).
    file: The notebook's workspace path (a `dbfs:/` path for DBFS files, the
      mirror path for queries), or None if the caller gave none.
    magic: The magic that routed the cell (e.g. `%sql`, `%sh`, `%run`), or None
      for a cell in the notebook language without one.
    title: The cell title from its DBTITLE line or cell metadata, or None if it
      has none.
    run: The parsed `%run` line of a `%run` cell, or None for other cells.
    cell_relative_lines: True when `start_line` and `end_line` are 1-based line
      numbers within the cell's own `source` array (`.ipynb`), or False when
      they are 1-based line numbers within the file (`split_source` and plain
      files).
  """

  index: int
  language: Language | None
  code: str
  start_line: int
  end_line: int
  file: str | None
  _: dataclasses.KW_ONLY
  magic: str | None = None
  title: str | None = None
  run: RunCommand | None = None
  cell_relative_lines: bool = False


@dataclasses.dataclass(frozen=True)
class SplitNotebook:
  """The cells of one notebook or code unit.

  Attributes:
    cells: The code cells and `%run` cells, in notebook order.
    metadata_cells: The `%sh`, `%pip`, `%fs`, `%conda` and unknown-magic cells,
      in notebook order.
    warnings: Data quirks found while splitting, such as unknown magics.
    error: Why a code unit could not be split (then `cells` is empty), or None.
    language: The notebook's resolved default language, or None when splitting
      failed before language resolution.
  """

  cells: tuple[Cell, ...]
  metadata_cells: tuple[Cell, ...] = ()
  warnings: tuple[str, ...] = ()
  error: str | None = None
  language: Language | None = dataclasses.field(default=None, compare=False)


# A file line number and the text of that line.
_NumberedLine = tuple[int, str]


@dataclasses.dataclass(frozen=True)
class _CommentSyntax:
  """The SOURCE export markers of one comment style."""

  separator: re.Pattern[str]
  title: re.Pattern[str]
  magic_prefix: re.Pattern[str]


class _RawCell(NamedTuple):
  """A raw cell before magic and DBTITLE extraction."""

  index: int
  lines: list[_NumberedLine]
  syntax: _CommentSyntax
  metadata_title: str | None = None
  is_markdown: bool = False


COMMENT_PREFIXES = types.MappingProxyType({
    Language.PYTHON: "#",
    Language.R: "#",
    Language.SQL: "--",
    Language.SCALA: "//",
})
_SYNTAX = types.MappingProxyType({
    language: _CommentSyntax(
        separator=re.compile(rf"{re.escape(prefix)} COMMAND -{{10}}\s*"),
        title=re.compile(rf"{re.escape(prefix)} DBTITLE \d+,(.*)"),
        magic_prefix=re.compile(rf"{re.escape(prefix)} MAGIC(?: (.*))?"),
    )
    for language, prefix in COMMENT_PREFIXES.items()
})
_LANGUAGE_MAGICS = types.MappingProxyType({
    "%python": Language.PYTHON,
    "%sql": Language.SQL,
    "%scala": Language.SCALA,
    "%r": Language.R,
})
_DROPPED_MAGICS = frozenset({"%md", "%md-sandbox"})
_METADATA_MAGICS = frozenset({"%sh", "%pip", "%fs", "%conda"})
_RUN_MAGIC = "%run"
# A line magic `%name` or a cell magic `%%name`, as the first token of a line.
_MAGIC = re.compile(r"(%%?[A-Za-z][\w-]*)(?:\s|$)")
# Text that marks a templated `%run` target, whose notebook is not known
# statically.
_TEMPLATE_MARKERS = ("$", "{", "}")
# Keyed by lower-case mirror file extension.
EXTENSION_LANGUAGES = types.MappingProxyType({
    ".py": Language.PYTHON,
    ".sql": Language.SQL,
    ".scala": Language.SCALA,
    ".r": Language.R,
})
IPYNB_EXTENSION = ".ipynb"
# The first line of a notebook exported in SOURCE format, after the comment
# prefix of its language.
_NOTEBOOK_HEADER = "Databricks notebook source"
_HASH_HEADER_LANGUAGES = frozenset({Language.PYTHON, Language.R})
# Enough bytes of a mirror file to hold any notebook header line.
_HEADER_PEEK_BYTES = 256
_DATABRICKS_CELL_METADATA = "application/vnd.databricks.v1+cell"


def split_source(
    text: str,
    *,
    language: str,
    path: str | None = None,
    first_line: int = 1,
    include_markdown: bool = False,
) -> SplitNotebook:
  """Splits a notebook exported in SOURCE format into cells.

  Args:
    text: The notebook text, without the `Databricks notebook source` header if
      `first_line` accounts for it.
    language: The notebook language, in any case (e.g. `PYTHON`, `sql`).
    path: The notebook's workspace path, copied to `Cell.file` and used to
      resolve relative `%run` targets.
    first_line: The file line number of the first line of `text`, e.g. 2 when
      the header line was stripped.
    include_markdown: When True, keep `%md` and `%md-sandbox` cells in
      `metadata_cells` instead of dropping them.

  Returns:
    The code and `%run` cells, the metadata cells and the warnings.

  Raises:
    ValueError: If `language` is not a `Language`, or `first_line` is less
      than 1.
  """
  notebook_language = _parse_language(language)
  if notebook_language is None:
    raise ValueError(f"Unsupported notebook language: {language!r}")
  if first_line < 1:
    raise ValueError(f"first_line must be at least 1: {first_line}")
  syntax = _SYNTAX[notebook_language]
  raw = (
      _RawCell(index, lines, syntax)
      for index, lines in enumerate(
          _raw_cells(text, syntax, first_line), start=1
      )
  )
  return _collect_cells(
      raw,
      notebook_language=notebook_language,
      path=path,
      cell_relative_lines=False,
      include_markdown=include_markdown,
  )


def split_ipynb(
    text: str,
    *,
    language: str | None = None,
    path: str | None = None,
    include_markdown: bool = False,
) -> SplitNotebook:
  """Splits a Jupyter `.ipynb` JSON notebook into cells.

  Args:
    text: The `.ipynb` JSON content.
    language: Explicit notebook language, or None to infer from JSON metadata
      (defaulting to `PYTHON` when no language is declared).
    path: The notebook's workspace path, copied to `Cell.file` and used to
      resolve relative `%run` targets.
    include_markdown: When True, keep `.ipynb` `markdown` cells and `%md` /
      `%md-sandbox` code cells in `metadata_cells` instead of dropping them.

  Returns:
    The code and `%run` cells, the metadata cells, warnings, or an `error` if
    `text` is not valid `.ipynb` JSON with a `"cells"` list or declares an
    unsupported language.
  """
  try:
    notebook = json.loads(text)
  except (ValueError, RecursionError) as err:
    return SplitNotebook(cells=(), error=f"Invalid .ipynb JSON: {err}")
  if not isinstance(notebook, Mapping):
    return SplitNotebook(
        cells=(), error="Invalid .ipynb JSON: top-level value is not an object"
    )
  raw_cells = notebook.get("cells")
  if not isinstance(raw_cells, list):
    return SplitNotebook(
        cells=(), error="Invalid .ipynb JSON: 'cells' is not a list"
    )
  notebook_language, lang_error = _ipynb_notebook_language(notebook, language)
  if notebook_language is None:
    return SplitNotebook(cells=(), error=lang_error)
  syntax = _SYNTAX[notebook_language]
  return _collect_cells(
      _ipynb_raw_cells(raw_cells, syntax, include_markdown=include_markdown),
      notebook_language=notebook_language,
      path=path,
      cell_relative_lines=True,
      include_markdown=include_markdown,
  )


def _collect_cells(
    raw_cells: Iterable[_RawCell],
    *,
    notebook_language: Language,
    path: str | None,
    cell_relative_lines: bool,
    include_markdown: bool = False,
) -> SplitNotebook:
  """Splits `raw_cells` into code and metadata cells."""
  cells: list[Cell] = []
  metadata_cells: list[Cell] = []
  warnings: list[str] = []
  for raw_cell in raw_cells:
    if raw_cell.is_markdown:
      cell = _build_cell(
          raw_cell.index,
          None,
          raw_cell.lines,
          path,
          title=raw_cell.metadata_title,
          magic="%md",
      )
      cell_warnings: tuple[str, ...] = ()
    else:
      cell, cell_warnings = _split_cell(
          raw_cell.index,
          raw_cell.lines,
          raw_cell.syntax,
          notebook_language=notebook_language,
          path=path,
          fallback_title=raw_cell.metadata_title,
          include_markdown=include_markdown,
      )
    warnings.extend(cell_warnings)
    if cell is None:
      continue
    if cell_relative_lines:
      cell = dataclasses.replace(cell, cell_relative_lines=True)
    if cell.language is None and cell.run is None:
      metadata_cells.append(cell)
    else:
      cells.append(cell)
  return SplitNotebook(
      cells=tuple(cells),
      metadata_cells=tuple(metadata_cells),
      warnings=tuple(warnings),
      language=notebook_language,
  )


def _ipynb_raw_cells(
    raw_cells: Sequence[object],
    default_syntax: _CommentSyntax,
    *,
    include_markdown: bool = False,
) -> list[_RawCell]:
  """Extracts `_RawCell` entries for `.ipynb` code (and optionally markdown) cells."""
  extracted: list[_RawCell] = []
  for index, raw_cell in enumerate(raw_cells, start=1):
    if not isinstance(raw_cell, Mapping):
      continue
    cell_type = raw_cell.get("cell_type")
    if cell_type == "code":
      lines = _ipynb_cell_lines(raw_cell.get("source"))
      if lines:
        extracted.append(
            _RawCell(
                index,
                lines,
                _ipynb_cell_syntax(lines, default_syntax),
                _ipynb_cell_title(raw_cell),
            )
        )
    elif include_markdown and cell_type == "markdown":
      lines = _ipynb_cell_lines(raw_cell.get("source"))
      if lines:
        extracted.append(
            _RawCell(
                index,
                lines,
                default_syntax,
                _ipynb_cell_title(raw_cell),
                is_markdown=True,
            )
        )
  return extracted


def _ipynb_cell_title(raw_cell: Mapping[str, object]) -> str | None:
  """Returns the Databricks cell title from `.ipynb` cell `metadata`, if any."""
  metadata = raw_cell.get("metadata")
  if not isinstance(metadata, Mapping):
    return None
  cell_metadata = metadata.get(_DATABRICKS_CELL_METADATA)
  title = (
      cell_metadata.get("title") if isinstance(cell_metadata, Mapping) else None
  )
  return title.strip() or None if isinstance(title, str) else None


def parse_run(line: str, *, notebook_path: str | None) -> RunCommand:
  """Parses a `%run` line into its target and arguments.

  Tokens are split with shell-like quoting. The first token is the target; a
  relative target is resolved against the folder of `notebook_path`. Later
  `$key=value` tokens are the arguments; other tokens are ignored, and a
  repeated key keeps its last value (`split_source` reports both as warnings).

  Args:
    line: The `%run ...` line, without a `MAGIC` prefix.
    notebook_path: The workspace path of the notebook that runs `line`, with or
      without a `/Workspace` prefix, or None if it is unknown.

  Returns:
    The parsed record. A target that is missing, templated (`$`, `{`, `}`),
    above `/`, relative without an absolute `notebook_path`, or a line with
    unbalanced quotes gives `target_path=None` and an `error`.

  Raises:
    ValueError: If `line` does not start with `%run`.
  """
  return _parse_run(line, notebook_path=notebook_path)[0]


def split_code_unit(
    node: model.Node, *, output_dir: pathlib.Path
) -> SplitNotebook:
  """Splits the mirrored code of a stored `code_unit` node into cells.

  Reads the node attrs that S0 writes (`export_status`, `local_path`,
  `object_type`, `language`, `path`, `source`, `notebook_source`):

  -   a `.ipynb` unit (or a notebook whose content is Jupyter JSON) is split
      with `split_ipynb`;
  -   a notebook is split with `split_source` in its `language` (or, if that
      is missing, the language of its mirror extension), counting lines from 2
      when S0 stripped its header (`notebook_source`);
  -   a DBSQL query (`source: query`) is one SQL cell;
  -   any other unit (a file, with any extension or none, or a DBSQL query)
      whose first line is a `Databricks notebook source` header is split with
      `split_source` from line 2, in the language of the header's comment
      prefix: `//` is Scala, `--` SQL, and `#` the language of a `.r` or
      `.py` extension, else Python;
  -   a workspace, repo or DBFS file with a `.py`, `.sql`, `.scala` or `.r`
      extension (in any case) is one cell in that language;
  -   other exported units (`.sh`, config files) and DLT pipelines give no
      cells and no error.

  `Cell.file` is the `path` attr, or `local_path` for units without one.
  Invalid UTF-8 is replaced by U+FFFD, with a warning.

  Args:
    node: The `code_unit` node.
    output_dir: The S0 output directory that `local_path` is relative to.

  Returns:
    The cells. A node that is not a `code_unit` or was not exported, a missing
    or unreadable mirror file (or one outside `output_dir`), and a notebook in
    an unknown language give no cells and an `error`.
  """
  attrs = node.attrs
  if node.kind != model.NodeKind.CODE_UNIT:
    return SplitNotebook(cells=(), error=f"{node.id} is not a code_unit node")
  if attrs.get("source") == "pipeline":
    return SplitNotebook(cells=())
  if attrs.get("export_status") != code_mirror.ExportStatus.EXPORTED:
    export_error = attrs.get("export_error")
    return SplitNotebook(
        cells=(), error=f"{node.id} was not exported: {export_error}"
    )
  local_path = _non_empty_str(attrs.get("local_path"))
  if local_path is None:
    return SplitNotebook(cells=(), error=f"{node.id} has no local_path")
  if (mirror_error := _mirror_error(output_dir, local_path)) is not None:
    return SplitNotebook(cells=(), error=f"{node.id}: {mirror_error}")
  is_ipynb = local_path.lower().endswith(IPYNB_EXTENSION)
  is_notebook = attrs.get("object_type") == "NOTEBOOK"
  language = _unit_language(attrs, local_path, is_notebook=is_notebook)
  is_file = not is_ipynb and not is_notebook
  if is_file and language is None:
    first_line, peek_error = _peek_first_line(output_dir, local_path)
    if peek_error is not None:
      return SplitNotebook(cells=(), error=f"{node.id}: {peek_error}")
    if header_language(first_line, None) is None:
      return SplitNotebook(cells=())
  text, warnings, error = _read_mirror(output_dir, local_path)
  if error is not None:
    return SplitNotebook(cells=(), error=f"{node.id}: {error}")
  file = _non_empty_str(attrs.get("path")) or local_path
  detected_header_language = (
      header_language(text, language) if is_file else None
  )
  if detected_header_language is not None:
    return _split_source_with_warnings(
        text.partition("\n")[2],
        language=detected_header_language,
        path=file,
        first_line=2,
        warnings=warnings,
    )
  if is_ipynb or (
      is_notebook
      and not attrs.get("notebook_source")
      and _looks_like_ipynb_json(text)
  ):
    ipynb_result = _try_split_ipynb(
        node.id,
        attrs,
        text,
        file=file,
        warnings=warnings,
        strict=is_ipynb or language is None,
    )
    if ipynb_result is not None:
      return ipynb_result
  if language is None:
    return SplitNotebook(
        cells=(), error=f"{node.id} is a notebook in an unknown language"
    )
  if is_notebook:
    return _split_source_with_warnings(
        text,
        language=language,
        path=file,
        first_line=2 if attrs.get("notebook_source") else 1,
        warnings=warnings,
    )
  cell = _build_cell(1, language, _numbered_lines(text, 1), file)
  return SplitNotebook(cells=(cell,) if cell else (), warnings=warnings)


def _split_source_with_warnings(
    text: str,
    *,
    language: Language,
    path: str,
    first_line: int,
    warnings: tuple[str, ...],
) -> SplitNotebook:
  """Returns `split_source(text, ...)`, after the mirror file's `warnings`."""
  result = split_source(
      text, language=language, path=path, first_line=first_line
  )
  return dataclasses.replace(result, warnings=warnings + result.warnings)


def _try_split_ipynb(
    node_id: str,
    attrs: Mapping[str, object],
    text: str,
    *,
    file: str,
    warnings: tuple[str, ...],
    strict: bool,
) -> SplitNotebook | None:
  """Splits `.ipynb` JSON; returns None to fall back to `split_source`."""
  result = split_ipynb(
      text, language=_non_empty_str(attrs.get("language")), path=file
  )
  if result.error is None:
    return dataclasses.replace(result, warnings=warnings + result.warnings)
  if strict:
    return SplitNotebook(
        cells=(),
        warnings=warnings + result.warnings,
        error=f"{node_id}: {result.error}",
    )
  return None


def _split_cell(
    index: int,
    lines: list[_NumberedLine],
    syntax: _CommentSyntax,
    *,
    notebook_language: Language,
    path: str | None,
    fallback_title: str | None = None,
    include_markdown: bool = False,
) -> tuple[Cell | None, tuple[str, ...]]:
  """Routes one raw cell by its magic.

  Args:
    index: The 1-based position of the cell.
    lines: The numbered lines between two separators.
    syntax: The notebook's comment style.
    notebook_language: The language of a cell without a language magic.
    path: The notebook's workspace path.
    fallback_title: Cell title from `.ipynb` metadata when there is no DBTITLE.
    include_markdown: When True, keep `%md` and `%md-sandbox` cells as metadata
      cells instead of dropping them.

  Returns:
    The cell (with `language=None` for a `%run` or metadata cell), or None if
    it is dropped or empty; and the cell's warnings.
  """
  dbtitle, lines = _pop_title(lines, syntax)
  title = dbtitle if dbtitle is not None else fallback_title
  lines = _strip_magic_prefixes(lines, syntax)
  first = _first_non_blank(lines)
  magic_match = None if first is None else _MAGIC.match(lines[first][1])
  if first is None or magic_match is None:
    return (
        _build_cell(
            index,
            notebook_language,
            lines,
            path,
            title=title,
        ),
        (),
    )
  magic = magic_match.group(1)
  if magic in _DROPPED_MAGICS:
    if not include_markdown:
      return None, ()
    return (
        _build_cell(
            index,
            None,
            lines,
            path,
            title=title,
            magic=magic,
        ),
        (),
    )
  if magic == _RUN_MAGIC:
    return _run_cell(
        index,
        lines,
        first,
        path=path,
        title=title,
    )
  if magic in _LANGUAGE_MAGICS:
    code_lines = _without_magic(lines, first, magic_match.end(1))
    language = _LANGUAGE_MAGICS[magic]
    cell = _build_cell(
        index,
        language,
        code_lines,
        path,
        title=title,
        magic=magic,
    )
    return cell, ()
  warnings: tuple[str, ...] = ()
  if magic not in _METADATA_MAGICS:
    warnings = (f"Cell {index}: unknown magic {magic!r}, kept as metadata",)
  cell = _build_cell(
      index,
      None,
      lines,
      path,
      title=title,
      magic=magic,
  )
  return cell, warnings


def _numbered_lines(text: str, first_line: int) -> list[_NumberedLine]:
  """Returns the lines of `text` (CRLF or LF) numbered from `first_line`."""
  return list(enumerate(text.replace("\r\n", "\n").split("\n"), first_line))


def _raw_cells(
    text: str, syntax: _CommentSyntax, first_line: int
) -> list[list[_NumberedLine]]:
  """Returns the lines between separators, numbered from `first_line`."""
  raw_cells: list[list[_NumberedLine]] = [[]]
  for number, line in _numbered_lines(text, first_line):
    if syntax.separator.fullmatch(line):
      raw_cells.append([])
    else:
      raw_cells[-1].append((number, line))
  return raw_cells


def _first_non_blank(lines: Sequence[_NumberedLine]) -> int | None:
  return next((i for i, (_, line) in enumerate(lines) if line.strip()), None)


def _pop_title(
    lines: list[_NumberedLine], syntax: _CommentSyntax
) -> tuple[str | None, list[_NumberedLine]]:
  """Removes a DBTITLE first non-blank line and returns its title."""
  first = _first_non_blank(lines)
  if first is None or not (match := syntax.title.fullmatch(lines[first][1])):
    return None, lines
  return match.group(1).strip(), lines[:first] + lines[first + 1 :]


def _strip_magic_prefixes(
    lines: list[_NumberedLine], syntax: _CommentSyntax
) -> list[_NumberedLine]:
  """Removes `MAGIC` prefixes if every non-blank line has one."""
  pattern = syntax.magic_prefix
  if not all(pattern.fullmatch(line) or not line.strip() for _, line in lines):
    return lines
  # An absent group 1 (a bare `MAGIC` line) is replaced by an empty string.
  return [(number, pattern.sub(r"\1", line, count=1)) for number, line in lines]


def _without_magic(
    lines: list[_NumberedLine], magic_index: int, magic_end: int
) -> list[_NumberedLine]:
  """Removes the magic token; the rest of its line stays as code."""
  number, line = lines[magic_index]
  rest = line[magic_end:].strip()
  kept = [(number, rest)] if rest else []
  return lines[:magic_index] + kept + lines[magic_index + 1 :]


def _build_cell(
    index: int,
    language: Language | None,
    lines: Sequence[_NumberedLine],
    file: str | None,
    *,
    title: str | None = None,
    magic: str | None = None,
) -> Cell | None:
  """Returns a cell of `lines` without blank edges, or None if all blank."""
  non_blank = [i for i, (_, line) in enumerate(lines) if line.strip()]
  if not non_blank:
    return None
  first, last = non_blank[0], non_blank[-1]
  return Cell(
      index=index,
      language=language,
      code="\n".join(line for _, line in lines[first : last + 1]),
      start_line=lines[first][0],
      end_line=lines[last][0],
      file=file,
      magic=magic,
      title=title,
  )


def _run_cell(
    index: int,
    lines: list[_NumberedLine],
    run_index: int,
    *,
    path: str | None,
    title: str | None,
) -> tuple[Cell, tuple[str, ...]]:
  """Returns the `%run` cell whose `%run` line is `lines[run_index]`."""
  number, line = lines[run_index]
  run, run_warnings = _parse_run(line, notebook_path=path)
  warnings = [f"Cell {index}: {warning}" for warning in run_warnings]
  if _first_non_blank(lines[run_index + 1 :]) is not None:
    warnings.append(f"Cell {index}: lines after %run are ignored")
  cell = Cell(
      index=index,
      language=None,
      code=line.strip(),
      start_line=number,
      end_line=number,
      file=path,
      magic=_RUN_MAGIC,
      title=title,
      run=run,
  )
  return cell, tuple(warnings)


def _parse_run(
    line: str, *, notebook_path: str | None
) -> tuple[RunCommand, tuple[str, ...]]:
  """Returns `parse_run(line)` and the warnings about ignored tokens."""
  stripped = line.strip()
  magic_match = _MAGIC.match(stripped)
  if magic_match is None or magic_match.group(1) != _RUN_MAGIC:
    raise ValueError(f"Not a %run line: {line!r}")
  body = stripped[magic_match.end(1) :].strip()
  try:
    tokens = shlex.split(body)
  except ValueError as err:
    run = RunCommand(
        raw_target=body,
        target_path=None,
        arguments={},
        error=f"Cannot parse %run line: {err}",
    )
    return run, ()
  if not tokens:
    run = RunCommand(
        raw_target="",
        target_path=None,
        arguments={},
        error="%run has no target",
    )
    return run, ()
  target, *rest = tokens
  arguments: dict[str, str] = {}
  warnings: list[str] = []
  for token in rest:
    key, equals, value = token.partition("=")
    if not (key.startswith("$") and len(key) > 1 and equals):
      warnings.append(f"ignored %run token {token!r}")
      continue
    if key[1:] in arguments:
      warnings.append(f"repeated %run argument {key[1:]!r}, last value kept")
    arguments[key[1:]] = value
  target_path, error = _resolve_target(target, notebook_path)
  run = RunCommand(
      raw_target=target,
      target_path=target_path,
      arguments=arguments,
      error=error,
  )
  return run, tuple(warnings)


def resolve_target(
    target: str, notebook_path: str | None
) -> tuple[str | None, str | None]:
  """Returns the normalized path of a notebook target, or None and why not.

  The rules of `%run` targets: a relative target is joined to the folder of
  `notebook_path`, `/Workspace` is stripped, `.` and `..` are collapsed, and a
  templated target or one above `/` is not resolved.

  Args:
    target: The target path, e.g. `./child` or `/Shared/lib`.
    notebook_path: The workspace path of the calling notebook, or None.

  Returns:
    The resolved path and None, or None and why the target cannot be resolved.
  """
  return _resolve_target(target, notebook_path)


def _resolve_target(
    target: str, notebook_path: str | None
) -> tuple[str | None, str | None]:
  """Returns the normalized path of a `%run` target, or None and why not.

  Each input path is normalized (`/Workspace` stripped) exactly once, before
  `.` and `..` are collapsed, so a `/Workspace` folder inside the path is kept
  and `/Workspace/..` counts as going above `/`.

  Args:
    target: The `%run` target without shell quotes.
    notebook_path: The workspace path of the running notebook, or None.
  """
  if not target:
    return None, "%run target is empty"
  if any(marker in target for marker in _TEMPLATE_MARKERS):
    return None, f"%run target is templated: {target!r}"
  if target.startswith("/"):
    joined = ids.normalize_workspace_path(target)
  else:
    notebook: str | None = None
    if notebook_path is not None and notebook_path.strip().startswith("/"):
      notebook = _collapse_dots(ids.normalize_workspace_path(notebook_path))
    if notebook is None or notebook == "/":
      return None, f"Relative %run target {target!r} needs a notebook path"
    joined = posixpath.join(posixpath.dirname(notebook), target)
  resolved = _collapse_dots(joined)
  if resolved is None:
    return None, f"%run target goes above /: {target!r}"
  return resolved, None


def _collapse_dots(path: str) -> str | None:
  """Returns absolute `path` without `.`/`..`, or None if it goes above `/`."""
  parts: list[str] = []
  for part in path.split("/"):
    if part == "..":
      if not parts:
        return None
      parts.pop()
    elif part and part != ".":
      parts.append(part)
  return "/" + "/".join(parts)


def _non_empty_str(value: object) -> str | None:
  """Returns `value` if it is a non-empty string, else None."""
  return value if isinstance(value, str) and value else None


def _parse_language(text: str) -> Language | None:
  """Returns `text` (in any case) as a `Language`, or None if it is not one."""
  try:
    return Language(text.upper())
  except ValueError:  # Not a supported language; the caller decides.
    return None


def _unit_language(
    attrs: Mapping[str, object], local_path: str, *, is_notebook: bool
) -> Language | None:
  """Returns the language to parse a code unit in, or None if there is none.

  A query is SQL. A notebook is in its declared `language` (None if that is
  not a `Language`), or in the language of its mirror extension when it
  declares none. A file is in the language of its extension.

  Args:
    attrs: The `code_unit` node's attrs.
    local_path: The mirror path.
    is_notebook: Whether the unit is a notebook.
  """
  if attrs.get("source") == "query":
    return Language.SQL
  declared = _non_empty_str(attrs.get("language"))
  if is_notebook and declared is not None:
    return _parse_language(declared)
  extension = pathlib.PurePosixPath(local_path).suffix.lower()
  return EXTENSION_LANGUAGES.get(extension)


def _peek_first_line(
    output_dir: pathlib.Path, local_path: str
) -> tuple[str, str | None]:
  """Returns the start of a mirror file's first line, and an error or None.

  Only `_HEADER_PEEK_BYTES` bytes are read, so a large file that is not a
  notebook is not read in full.

  Args:
    output_dir: The S0 output directory that `local_path` is relative to.
    local_path: The mirror path.
  """
  try:
    with (output_dir / local_path).open("rb") as mirror:
      head = mirror.read(_HEADER_PEEK_BYTES)
  except OSError as err:
    return "", f"cannot read mirror file {local_path!r}: {err}"
  return head.decode("utf-8", errors="replace").partition("\n")[0], None


def header_language(
    text: str, extension_language: Language | None
) -> Language | None:
  """Returns the language of a `Databricks notebook source` first line.

  Args:
    text: The text of a mirror file, or at least its first line.
    extension_language: The language of the file's extension, or None.

  Returns:
    The language of the header's comment prefix (`#` is `extension_language`
    if that is Python or R, else Python), or None if the first line is not a
    header.
  """
  first_line = text.partition("\n")[0].rstrip("\r")
  for language, prefix in COMMENT_PREFIXES.items():
    if first_line != f"{prefix} {_NOTEBOOK_HEADER}":
      continue
    if prefix == COMMENT_PREFIXES[Language.PYTHON]:
      if extension_language in _HASH_HEADER_LANGUAGES:
        return extension_language
      return Language.PYTHON
    return language
  return None


def _mirror_error(output_dir: pathlib.Path, local_path: str) -> str | None:
  """Returns why `local_path` is not a mirror file, or None if it is one."""
  try:
    if code_mirror.is_mirror_file(output_dir, local_path):
      return None
  except OSError as err:
    return f"cannot check mirror file {local_path!r}: {err}"
  return f"mirror file {local_path!r} is missing or outside {output_dir}"


def _read_mirror(
    output_dir: pathlib.Path, local_path: str
) -> tuple[str, tuple[str, ...], str | None]:
  """Returns the text of a mirror file, its warnings, and an error or None."""
  try:
    data = (output_dir / local_path).read_bytes()
  except OSError as err:
    return "", (), f"cannot read mirror file {local_path!r}: {err}"
  try:
    return data.decode("utf-8"), (), None
  except UnicodeDecodeError:
    warning = f"{local_path}: invalid UTF-8 replaced by U+FFFD"
    return data.decode("utf-8", errors="replace"), (warning,), None


def _ipynb_notebook_language(
    notebook: Mapping[str, object], declared_language: str | None
) -> tuple[Language | None, str | None]:
  """Returns `(language, error)` for a `.ipynb` notebook (`PYTHON` fallback)."""
  raw_language = declared_language or code_mirror.ipynb_notebook_language(
      notebook
  )
  if raw_language is None:
    return Language.PYTHON, None
  parsed = _parse_language(raw_language)
  if parsed is None:
    return None, f"Unsupported notebook language: {raw_language!r}"
  return parsed, None


def _ipynb_cell_lines(source: object) -> list[_NumberedLine]:
  """Returns 1-based numbered lines of a `.ipynb` cell's `source`."""
  if isinstance(source, str):
    text = source
  elif isinstance(source, list) and all(
      isinstance(item, str) for item in source
  ):
    text = "".join(source)
  else:
    return []
  return _numbered_lines(text, 1)


def _ipynb_cell_syntax(
    lines: Sequence[_NumberedLine], default_syntax: _CommentSyntax
) -> _CommentSyntax:
  """Returns the comment syntax matching a `.ipynb` cell's magic prefixes."""
  if any(default_syntax.magic_prefix.fullmatch(line) for _, line in lines):
    return default_syntax
  for syntax in _SYNTAX.values():
    if any(syntax.magic_prefix.fullmatch(line) for _, line in lines):
      return syntax
  return default_syntax


def _looks_like_ipynb_json(text: str) -> bool:
  """Returns whether `text` starts with `{` and contains `"cells"`."""
  stripped = text.lstrip()
  return stripped.startswith("{") and '"cells"' in stripped
