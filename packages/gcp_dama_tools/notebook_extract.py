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

"""Extracts Databricks notebooks into clean per-language source files.

Reuses `code_lineage.notebook_splitter`, `code_lineage.ipynb_repair`, and
`code_lineage.code_mirror` so `.ipynb` redaction repair, `MAGIC`/`DBTITLE`
stripping, `%run` parsing, and cell ordering stay consistent across tools.
"""

import collections
from collections.abc import Mapping, Sequence
import dataclasses
import json
import os
import pathlib
import stat
import sys
import types
from typing import TYPE_CHECKING

from absl import app
from absl import flags

# pylint: disable=g-import-not-at-top
if TYPE_CHECKING:
  from ..code_lineage import code_mirror
  from ..code_lineage import ipynb_repair
  from ..code_lineage import notebook_splitter
elif __package__ == 'gcp_dama_tools':  # The wheel bundles code_lineage.
  from .code_lineage import code_mirror  # pyrefly: ignore[missing-import]
  from .code_lineage import ipynb_repair  # pyrefly: ignore[missing-import]
  from .code_lineage import notebook_splitter  # pyrefly: ignore[missing-import]
else:  # In the source tree, code_lineage is a sibling package.
  from ..code_lineage import code_mirror
  from ..code_lineage import ipynb_repair
  from ..code_lineage import notebook_splitter
# pylint: enable=g-import-not-at-top

_INPUT_PATH: flags.FlagHolder[str] = flags.DEFINE_string(
    'input_path',
    '',
    help='Path to a notebook file or directory of notebooks to extract.',
)
_OUTPUT_DIR: flags.FlagHolder[str] = flags.DEFINE_string(
    'output_dir',
    '',
    help='Directory where extracted per-language source files are written.',
)
_INCLUDE_MARKDOWN: flags.FlagHolder[bool] = flags.DEFINE_bool(
    'include_markdown',
    False,
    help=(
        'When true, include .ipynb markdown and %md/%md-sandbox cells as '
        'comments in the extracted output.'
    ),
)

_DEFAULT_LANGUAGE = notebook_splitter.Language.PYTHON
_IPYNB_EXTENSION = notebook_splitter.IPYNB_EXTENSION
_EXTENSION_LANGUAGES = notebook_splitter.EXTENSION_LANGUAGES
_LANGUAGE_EXTENSIONS = types.MappingProxyType(
    {lang: ext for ext, lang in _EXTENSION_LANGUAGES.items()}
)
_COMMENT_PREFIXES = notebook_splitter.COMMENT_PREFIXES
_SUPPORTED_EXTENSIONS = frozenset({_IPYNB_EXTENSION, *_EXTENSION_LANGUAGES})


@dataclasses.dataclass(frozen=True)
class ExtractedNotebook:
  """Extraction result for one source file.

  Attributes:
    source_path: Input file path (relative to base_dir when provided).
    outputs: Mapping of language name (e.g. `PYTHON`, `SQL`) to written file
      path.
    run_targets: Resolved `%run` target paths (relative to the input root,
      without a leading `/`) encountered in cell order. Unresolved or rejected
      `%run` directives are reported in `warnings` instead.
    repaired_redacted_lines: Number of dumper redaction marker lines repaired in
      a `.ipynb` input.
    warnings: Non-fatal splitter warnings emitted while parsing the notebook.
  """

  source_path: str
  outputs: dict[str, str]
  run_targets: tuple[str, ...] = ()
  repaired_redacted_lines: int = 0
  warnings: tuple[str, ...] = ()


@dataclasses.dataclass(frozen=True)
class _PlannedWrite:
  """One staged output file waiting to be written after collision checks."""

  input_file: pathlib.Path
  rel_dest: pathlib.PurePosixPath
  dest: pathlib.Path
  content: bytes | str


def _decode_utf8(
    raw_bytes: bytes, input_file: pathlib.Path
) -> tuple[str, tuple[str, ...]]:
  """Decodes bytes as UTF-8, falling back with replacement and a warning."""
  try:
    return raw_bytes.decode('utf-8'), ()
  except UnicodeDecodeError:
    return (
        raw_bytes.decode('utf-8', errors='replace'),
        (f'{input_file.name}: invalid UTF-8 bytes replaced with U+FFFD',),
    )


def _format_cell_block(
    *,
    index: int,
    title: str | None,
    code: str,
    comment_prefix: str,
    is_comment: bool,
) -> str:
  """Formats one cell with its index/title comment header."""
  clean_title = ' '.join(title.splitlines()).strip() if title else ''
  header = (
      f'{comment_prefix} Cell {index}: {clean_title}'
      if clean_title
      else f'{comment_prefix} Cell {index}'
  )
  if is_comment:
    body = '\n'.join(
        f'{comment_prefix} {line}' if line else comment_prefix
        for line in code.splitlines()
    )
  else:
    body = code
  return f'{header}\n{body}'


def _split_input(
    raw_bytes: bytes,
    suffix: str,
    splitter_path: str,
    input_file: pathlib.Path,
    *,
    include_markdown: bool,
) -> tuple[
    notebook_splitter.SplitNotebook | None,
    notebook_splitter.Language,
    int,
    tuple[str, ...],
]:
  """Splits `.ipynb` or Databricks SOURCE input into cells.

  Args:
    raw_bytes: Raw input file contents.
    suffix: Lowercase file extension.
    splitter_path: POSIX path passed to the splitter (leading `/` when
      `base_dir` is known so relative `%run` targets resolve cleanly).
    input_file: Full path to the input file for error reporting.
    include_markdown: Whether to retain markdown / `%md` cells as metadata
      cells.

  Returns:
    `(split, default_language, repaired_lines, decode_warnings)`. `split` is
    `None` when a non-`.ipynb` file has no Databricks SOURCE header and should
    be copied verbatim.

  Raises:
    ValueError: If `.ipynb` JSON or SOURCE splitting fails.
  """
  if suffix == _IPYNB_EXTENSION:
    repaired_lines = 0
    repaired = ipynb_repair.repair_redacted_ipynb(raw_bytes)
    if repaired is not None:
      raw_bytes = repaired.content
      repaired_lines = repaired.redacted_lines
    text, decode_warnings = _decode_utf8(raw_bytes, input_file)
    split = notebook_splitter.split_ipynb(
        text, path=splitter_path, include_markdown=include_markdown
    )
    if split.error:
      raise ValueError(f'{input_file}: {split.error}')
    default_language = split.language or _DEFAULT_LANGUAGE
    return split, default_language, repaired_lines, decode_warnings

  ext_language = _EXTENSION_LANGUAGES[suffix]
  first_line, sep, _ = raw_bytes.partition(b'\n')
  header_lang = notebook_splitter.header_language(
      first_line.decode('utf-8', errors='replace'), ext_language
  )
  if header_lang is None:
    return None, ext_language, 0, ()

  text, decode_warnings = _decode_utf8(raw_bytes, input_file)
  body = text.partition('\n')[2] if sep else ''
  split = notebook_splitter.split_source(
      body,
      language=header_lang,
      path=splitter_path,
      first_line=2,
      include_markdown=include_markdown,
  )
  if split.error:
    raise ValueError(f'{input_file}: {split.error}')
  return split, header_lang, 0, decode_warnings


def _group_cell_blocks(
    split: notebook_splitter.SplitNotebook,
    default_language: notebook_splitter.Language,
) -> tuple[
    Mapping[notebook_splitter.Language, list[str]],
    tuple[str, ...],
    tuple[str, ...],
]:
  """Groups code, `%run`, and metadata cell blocks by output language."""
  has_default_code = any(
      cell.language == default_language for cell in split.cells
  )
  first_code_lang = next(
      (cell.language for cell in split.cells if cell.language is not None),
      default_language,
  )
  fallback_lang = default_language if has_default_code else first_code_lang

  blocks_by_lang: collections.defaultdict[
      notebook_splitter.Language, list[str]
  ] = collections.defaultdict(list)
  run_targets: list[str] = []
  run_warnings: list[str] = []
  ordered_cells = sorted(
      (*split.cells, *split.metadata_cells), key=lambda cell: cell.index
  )
  for cell in ordered_cells:
    if cell.run is not None:
      if cell.run.target_path:
        target = (
            cell.run.target_path
            if cell.run.raw_target.startswith('/')
            else cell.run.target_path.lstrip('/')
        )
        if target:
          run_targets.append(target)
      if cell.run.error:
        run_warnings.append(f'Cell {cell.index}: {cell.run.error}')
    if cell.run is not None or cell.language is None:
      lang_key = fallback_lang
      is_comment = True
    else:
      lang_key = cell.language
      is_comment = False
    code = cell.code
    if lang_key == notebook_splitter.Language.SQL and not is_comment:
      stripped = code.rstrip()
      if stripped and not stripped.endswith(';'):
        code = f'{stripped}\n;'
    blocks_by_lang[lang_key].append(
        _format_cell_block(
            index=cell.index,
            title=cell.title,
            code=code,
            comment_prefix=_COMMENT_PREFIXES[lang_key],
            is_comment=is_comment,
        )
    )
  return blocks_by_lang, tuple(run_targets), tuple(run_warnings)


def _raise_walk_error(err: OSError) -> None:
  """Re-raises `os.walk` traversal errors instead of silently skipping dirs."""
  raise err


def _plan_file(
    input_file: pathlib.Path,
    output_dir: pathlib.Path,
    *,
    base_dir: pathlib.Path | None,
    include_markdown: bool,
) -> tuple[ExtractedNotebook, tuple[_PlannedWrite, ...]]:
  """Parses one file and stages its output writes without touching disk."""
  if not input_file.is_file():
    raise FileNotFoundError(f'Input file not found: {input_file}')
  if base_dir is not None:
    resolved_input = input_file.resolve()
    resolved_base = base_dir.resolve()
    if input_file.is_symlink() or not resolved_input.is_relative_to(
        resolved_base
    ):
      raise ValueError(f'Input file must stay within {base_dir}: {input_file}')
    rel_path = resolved_input.relative_to(resolved_base)
  else:
    rel_path = pathlib.Path(input_file.name)
  suffix = input_file.suffix.lower()
  if suffix not in _SUPPORTED_EXTENSIONS:
    raise ValueError(f'Unsupported file extension: {input_file}')

  rel_posix = rel_path.as_posix()
  splitter_path = f'/{rel_posix}' if base_dir is not None else rel_posix
  raw_bytes = input_file.read_bytes()

  split, default_language, repaired_lines, decode_warnings = _split_input(
      raw_bytes,
      suffix,
      splitter_path,
      input_file,
      include_markdown=include_markdown,
  )
  if split is None:
    rel_dest = pathlib.PurePosixPath(rel_posix)
    dest = output_dir / rel_dest
    return (
        ExtractedNotebook(
            source_path=rel_posix,
            outputs={default_language.value: str(dest)},
        ),
        (
            _PlannedWrite(
                input_file=input_file,
                rel_dest=rel_dest,
                dest=dest,
                content=raw_bytes,
            ),
        ),
    )

  blocks_by_lang, run_targets, run_warnings = _group_cell_blocks(
      split, default_language
  )
  outputs: dict[str, str] = {}
  planned_writes: list[_PlannedWrite] = []
  for lang_key, blocks in blocks_by_lang.items():
    rel_dest = pathlib.PurePosixPath(rel_posix).with_suffix(
        _LANGUAGE_EXTENSIONS[lang_key]
    )
    dest = output_dir / rel_dest
    outputs[lang_key.value] = str(dest)
    content = '\n\n'.join(blocks) + '\n'
    if lang_key == notebook_splitter.Language.PYTHON:
      content = f'# -*- coding: utf-8 -*-\n{content}'
    planned_writes.append(
        _PlannedWrite(
            input_file=input_file,
            rel_dest=rel_dest,
            dest=dest,
            content=content,
        )
    )
  return (
      ExtractedNotebook(
          source_path=rel_posix,
          outputs=outputs,
          run_targets=run_targets,
          repaired_redacted_lines=repaired_lines,
          warnings=(*decode_warnings, *split.warnings, *run_warnings),
      ),
      tuple(planned_writes),
  )


def _commit_writes(
    planned_writes: Sequence[_PlannedWrite], output_dir: pathlib.Path
) -> None:
  """Validates containment, input overlap, and collisions, then writes."""
  resolved_out = output_dir.resolve()
  input_keys = {
      str(write.input_file.resolve()).casefold() for write in planned_writes
  }
  seen_paths: set[str] = set()
  seen_dirs: set[str] = set()
  for write in planned_writes:
    current = output_dir
    for part in write.rel_dest.parts[:-1]:
      current = current / part
      if current.is_symlink():
        raise ValueError(
            f'{write.input_file}: output path escapes {output_dir}: '
            f'{write.dest}'
        )
      if current.exists() and not current.is_dir():
        raise ValueError(
            f'{write.input_file}: output parent path is not a directory: '
            f'{current}'
        )
    resolved_dest = write.dest.resolve()
    if write.dest.is_symlink() or not resolved_dest.is_relative_to(
        resolved_out
    ):
      raise ValueError(
          f'{write.input_file}: output path escapes {output_dir}: {write.dest}'
      )
    key = str(resolved_dest).casefold()
    if key in input_keys:
      raise ValueError(
          f'{write.input_file}: output path overwrites input file: {write.dest}'
      )
    if key in seen_paths or key in seen_dirs:
      raise ValueError(
          f'{write.input_file}: output path collision at {write.dest}'
      )
    if resolved_dest.exists():
      raise ValueError(
          f'{write.input_file}: output path already exists: {write.dest}'
      )
    parent = resolved_dest.parent
    while parent != resolved_out and parent != parent.parent:
      parent_key = str(parent).casefold()
      if parent_key in seen_paths:
        raise ValueError(
            f'{write.input_file}: output path collision at {write.dest}'
        )
      seen_dirs.add(parent_key)
      parent = parent.parent
    seen_paths.add(key)

  for write in planned_writes:
    data = (
        write.content
        if isinstance(write.content, bytes)
        else write.content.encode('utf-8')
    )
    code_mirror.write_mirror_file(output_dir, write.rel_dest, data)


def extract_file(
    input_file: pathlib.Path,
    output_dir: pathlib.Path,
    *,
    base_dir: pathlib.Path | None = None,
    include_markdown: bool = False,
) -> ExtractedNotebook:
  """Extracts a single notebook or source file into per-language output files.

  Args:
    input_file: Path to a `.ipynb`, `.py`, `.sql`, `.scala`, or `.r` file.
    output_dir: Destination root directory for extracted files (pass a fresh
      directory per batch; existing output destinations are rejected).
    base_dir: Optional root directory used to compute the relative output path
      and resolve relative `%run` targets. When `None`, outputs are written
      under `output_dir` using `input_file`'s basename only.
    include_markdown: When `True`, keep `.ipynb` markdown cells and `%md` /
      `%md-sandbox` cells as comments in the extracted output.

  Returns:
    An `ExtractedNotebook` describing the written files, `%run` targets,
    redaction repairs, and warnings.

  Raises:
    FileNotFoundError: If `input_file` does not exist.
    ValueError: If `input_file` has an unsupported extension or invalid `.ipynb`
      JSON.
  """
  result, planned_writes = _plan_file(
      input_file,
      output_dir,
      base_dir=base_dir,
      include_markdown=include_markdown,
  )
  _commit_writes(planned_writes, output_dir)
  return result


def extract_path(
    input_path: pathlib.Path,
    output_dir: pathlib.Path,
    *,
    include_markdown: bool = False,
) -> tuple[ExtractedNotebook, ...]:
  """Extracts a single file or all supported notebooks under a directory.

  Stages all planned writes in memory and validates there are no parse failures
  or output-path collisions before writing any file to `output_dir`.

  Args:
    input_path: File or directory path to extract.
    output_dir: Destination root directory for extracted files (pass a fresh
      directory per batch; existing output destinations are rejected).
    include_markdown: When `True`, keep `.ipynb` markdown cells and `%md` /
      `%md-sandbox` cells as comments in the extracted output.

  Returns:
    Tuple of `ExtractedNotebook` records in deterministic path order.

  Raises:
    FileNotFoundError: If `input_path` does not exist.
    ValueError: If any file fails extraction or two inputs collide on the same
      output destination path.
  """
  if not input_path.exists():
    raise FileNotFoundError(f'Input path not found: {input_path}')
  if input_path.is_file():
    return (
        extract_file(input_path, output_dir, include_markdown=include_markdown),
    )

  if output_dir.resolve().is_relative_to(input_path.resolve()):
    raise ValueError(
        f'output_dir ({output_dir}) must not be equal to or inside '
        f'input_path ({input_path})'
    )

  files: list[pathlib.Path] = []
  for dirpath, dirnames, filenames in os.walk(
      input_path, onerror=_raise_walk_error, followlinks=False
  ):
    root_path = pathlib.Path(dirpath)
    dirnames[:] = sorted(
        d for d in dirnames if not (root_path / d).is_symlink()
    )
    for filename in sorted(filenames):
      candidate = root_path / filename
      if candidate.suffix.lower() in _SUPPORTED_EXTENSIONS and stat.S_ISREG(
          candidate.lstat().st_mode
      ):
        files.append(candidate)
  files.sort()
  results: list[ExtractedNotebook] = []
  all_writes: list[_PlannedWrite] = []
  for path in files:
    result, writes = _plan_file(
        path,
        output_dir,
        base_dir=input_path,
        include_markdown=include_markdown,
    )
    results.append(result)
    all_writes.extend(writes)
  _commit_writes(all_writes, output_dir)
  return tuple(results)


def main(argv: Sequence[str]) -> None:
  """CLI entrypoint for extracting Databricks notebooks."""
  if len(argv) > 1:
    raise app.UsageError(f'Unexpected positional arguments: {argv[1:]}')
  if not _INPUT_PATH.value or not _OUTPUT_DIR.value:
    raise app.UsageError('Both --input_path and --output_dir are required.')
  try:
    results = extract_path(
        pathlib.Path(_INPUT_PATH.value),
        pathlib.Path(_OUTPUT_DIR.value),
        include_markdown=_INCLUDE_MARKDOWN.value,
    )
  except (OSError, ValueError) as err:
    raise app.UsageError(str(err)) from err
  payload = {'extracted': [dataclasses.asdict(item) for item in results]}
  sys.stdout.write(json.dumps(payload, indent=2) + '\n')


def entrypoint() -> None:
  """Console script entrypoint for `gcp-dama-extract-notebook`."""
  app.run(main)


if __name__ == '__main__':
  entrypoint()
