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

# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "pyarrow",
# ]
# ///
"""Utility script to inspect Parquet datasets without full memory loading."""

from __future__ import annotations

import argparse
import os
import sys
from typing import Sequence

import pyarrow as pa
import pyarrow.parquet as pq


def _format_size(size_bytes: int) -> str:
  """Formats byte count to human-readable string."""
  size = float(size_bytes)
  for unit in ("B", "KB", "MB", "GB", "TB", "PB"):
    if size < 1024.0 or unit == "PB":
      return f"{int(size)} B" if unit == "B" else f"{size:.2f} {unit}"
    size /= 1024.0
  return f"{size:.2f} PB"


def display_parquet_summary(file_path: str, sample_rows: int = 5) -> None:
  """Prints a diagnostic summary report of a Parquet dataset to stdout.

  Purpose:
    When synthetic data is generated or exported, developers and agent workflows
    need to quickly verify that the output dataset is valid, non-empty, and has
    the expected schema and sample rows without reading the entire dataset into
    memory.

  Outcome of running this function:
    Outputs a formatted diagnostic summary to stdout containing:
    1. File metadata: Absolute file path and human-readable file size
       (B, KB, MB, GB, etc.).
    2. Dataset scale: Total row count and row group count retrieved directly
       from the Parquet file footer metadata (zero data deserialization cost).
    3. Schema definition: Column names, PyArrow data types, and nullability.
    4. Row sample preview: The first `sample_rows` records formatted as
       Python dictionaries, sliced from the first row group without loading
       subsequent blocks.

    This avoids Out-Of-Memory (OOM) failures on large datasets and prevents
    excessive token usage or context window bloat in agentic workflows.

  Args:
    file_path: Path to the .parquet file to inspect.
    sample_rows: Number of sample rows to display from the first row group
      (default: 5). If <= 0, sample row display is skipped.
  """
  if not os.path.exists(file_path):
    print(f"ERROR: File not found: {file_path}", file=sys.stderr)
    return

  size_bytes = os.path.getsize(file_path)
  print(f"\n{'=' * 60}")
  print(f"File: {file_path}")
  print(f"Size: {_format_size(size_bytes)} ({size_bytes} bytes)")
  print(f"{'=' * 60}")

  if size_bytes == 0:
    print("WARNING: File is empty (0 bytes)!", file=sys.stderr)
    return

  try:
    parquet_file = pq.ParquetFile(file_path)
  except (pa.ArrowException, OSError, ValueError) as e:
    print(f"ERROR: Failed to read Parquet file: {e}", file=sys.stderr)
    return

  # 1. Total row count from Parquet metadata (does not load data)
  num_rows = parquet_file.metadata.num_rows
  num_row_groups = parquet_file.num_row_groups
  print(f"Total Rows: {num_rows}")
  print(f"Row Groups: {num_row_groups}")

  # 2. Schema and column types
  print("\nSchema:")
  for field in parquet_file.schema_arrow:
    print(f"  - {field.name}: {field.type} (nullable={field.nullable})")

  # 3. Sample rows (reads only a small slice, NOT all rows)
  if num_rows > 0 and sample_rows > 0:
    print(f"\nSample Rows (first {min(sample_rows, num_rows)}):")
    sample_batch = parquet_file.read_row_group(0).slice(0, sample_rows)
    for idx, row in enumerate(sample_batch.to_pylist(), start=1):
      print(f"  [{idx}] {row}")


def main(argv: Sequence[str] | None = None) -> None:
  parser = argparse.ArgumentParser(
      description=(
          "Inspect generated Parquet files (metadata, schema, and sample rows)."
      )
  )
  parser.add_argument(
      "target",
      nargs="?",
      default="./output/test_data",
      help=(
          "Path to a .parquet file or directory containing .parquet files"
          " (default: ./output/test_data)"
      ),
  )
  parser.add_argument(
      "--sample-rows",
      type=int,
      default=5,
      help=(
          "Number of sample rows to print per table (default: 5). Set to 0 to"
          " skip sample rows."
      ),
  )

  args = parser.parse_args(argv)
  target_path = args.target

  if not os.path.exists(target_path):
    print(f"Target path does not exist: {target_path}", file=sys.stderr)
    sys.exit(1)

  if os.path.isdir(target_path):
    parquet_files = sorted([
        os.path.join(target_path, f)
        for f in os.listdir(target_path)
        if f.endswith(".parquet")
    ])
    if not parquet_files:
      print(
          f"No .parquet files found in directory: {target_path}",
          file=sys.stderr,
      )
      sys.exit(1)
    for pf in parquet_files:
      display_parquet_summary(pf, sample_rows=args.sample_rows)
  else:
    display_parquet_summary(target_path, sample_rows=args.sample_rows)


# Alias for backward compatibility
inspect_parquet_file = display_parquet_summary


if __name__ == "__main__":
  main()
