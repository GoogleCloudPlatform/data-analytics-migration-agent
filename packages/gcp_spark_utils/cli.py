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

"""Command-line entry point: `gcp-spark-utils <command> ...`.

Uses only the Python standard library so `gcp-spark-utils bundle-zip` works
without
installing the optional `[cli]` extra (`absl-py`).
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
import contextlib
import os
import pathlib
import sys
import zipfile

# Earliest ZIP timestamp (1980-01-01) so consecutive builds are byte-identical.
_ZIP_DATE_TIME = (1980, 1, 1, 0, 0, 0)
_DEFAULT_OUTPUT = 'gcp_spark_utils.zip'


def build_bundle_zip(
    output_path: pathlib.Path,
    *,
    package_dir: pathlib.Path | None = None,
) -> tuple[str, ...]:
  """Builds a deterministic `gcp_spark_utils.zip` archive for Dataproc `--py-files`.

  Args:
    output_path: Destination file path for the generated ZIP archive.
    package_dir: Directory containing `gcp_spark_utils` Python modules. When
      `None`, uses the directory holding this module without resolving symlinks
      so packaged and installed directories stay self-contained.

  Returns:
    Sorted tuple of archive member paths written to `output_path`.

  Raises:
    ValueError: If `output_path` points to an existing non-regular file (such as
      a directory or device node).
    FileNotFoundError: If `package_dir` is missing `__init__.py` or
      `zip_sitecustomize.py`, or contains a broken `.py` symlink.
  """
  if output_path.exists() and not output_path.is_file():
    raise ValueError(f'Output path must be a regular file: {output_path}')

  pkg_dir = (
      package_dir if package_dir is not None else pathlib.Path(__file__).parent
  )
  if not (pkg_dir / '__init__.py').is_file():
    raise FileNotFoundError(
        f'Package directory is missing __init__.py: {pkg_dir}'
    )

  entries: dict[str, bytes] = {}
  for module_path in sorted(pkg_dir.glob('*.py')):
    if module_path.is_dir():
      continue
    if module_path.name.endswith('_test.py') or module_path.name == 'setup.py':
      continue
    entries[f'gcp_spark_utils/{module_path.name}'] = module_path.read_bytes()

  if 'gcp_spark_utils/zip_sitecustomize.py' not in entries:
    raise FileNotFoundError(
        f'Package directory is missing zip_sitecustomize.py: {pkg_dir}'
    )
  entries['sitecustomize.py'] = entries['gcp_spark_utils/zip_sitecustomize.py']

  ordered_names = tuple(sorted(entries))
  output_path.parent.mkdir(parents=True, exist_ok=True)
  tmp_path: pathlib.Path | None = None
  try:
    for _ in range(16):
      candidate = (
          output_path.parent / f'.gcp_spark_utils_{os.urandom(8).hex()}.zip'
      )
      try:
        with open(candidate, 'xb') as raw_file:
          tmp_path = candidate
          with zipfile.ZipFile(raw_file, 'w') as archive:
            for name in ordered_names:
              entry = zipfile.ZipInfo(name, date_time=_ZIP_DATE_TIME)
              entry.compress_type = zipfile.ZIP_STORED
              entry.external_attr = 0o644 << 16
              archive.writestr(entry, entries[name])
        break
      except FileExistsError:
        if tmp_path is not None:
          raise
        continue
    else:
      raise FileExistsError(
          f'Failed to create temporary archive in {output_path.parent}'
      )
    assert tmp_path is not None
    tmp_path.replace(output_path)
  except BaseException:
    if tmp_path is not None:
      with contextlib.suppress(OSError):
        tmp_path.unlink(missing_ok=True)
    raise
  return ordered_names


def build_parser() -> argparse.ArgumentParser:
  """Builds the `gcp-spark-utils` command-line argument parser."""
  parser = argparse.ArgumentParser(prog='gcp-spark-utils')
  commands = parser.add_subparsers(dest='command', required=True)
  bundle_parser = commands.add_parser(
      'bundle-zip',
      help='Build a deterministic gcp_spark_utils.zip for Dataproc --py-files.',
  )
  bundle_parser.add_argument(
      '--output',
      default=_DEFAULT_OUTPUT,
      help=f'Destination path for the archive (default: {_DEFAULT_OUTPUT}).',
  )
  return parser


def entrypoint(argv: Sequence[str] | None = None) -> int:
  """Runs the `gcp-spark-utils` CLI and returns the process exit code.

  Args:
    argv: Command-line arguments excluding program name; uses `sys.argv[1:]`
      when `None`.

  Returns:
    `0` on success, or `1` when archive creation fails with a path or package
    error.
  """
  args = build_parser().parse_args(argv)
  try:
    if args.command == 'bundle-zip':
      raw_output: str = args.output
      separators = tuple(sep for sep in (os.sep, os.altsep) if sep)
      if not raw_output or raw_output.endswith(separators):
        raise ValueError(
            'Output path must be a file path, not empty or a directory:'
            f' {raw_output!r}'
        )
      build_bundle_zip(pathlib.Path(raw_output))
  except (ValueError, OSError) as err:
    print(f'gcp-spark-utils: error: {err}', file=sys.stderr)
    return 1
  return 0


if __name__ == '__main__':
  sys.exit(entrypoint())
