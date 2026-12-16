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

"""Writes the dump bundle in the format the Java `databricks` connector emits.

The Java OSS dumper (`dwh-migration-dumper`, connector `databricks`) produces a
flat zip per workspace. Downstream tooling reads that layout, so this module
reproduces its entries exactly. It is the single place the format is defined;
nothing else in the package writes bundle files.

What compatibility means here is deliberately scoped. Java builds each table
record with `new HashMap<>(table)`, so its JSON key order is Java hash-bucket
order -- not insertion order, and not reproducible outside the JVM. The
contract is therefore *per-record* equality (same records, same order, same
keys, same values), not byte equality. `compilerworks-format.txt` is the one
file promised byte-for-byte, because it is a fixed 10-byte string.

`compilerworks-version.txt` and `compilerworks-arguments.txt` carry Python
values rather than a transcription of the Java originals: the point of those
files is provenance, and claiming a JVM dependency list this tool never had
would defeat it.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import dataclasses
import json
import os
import pathlib
import sys
import time
from typing import Any

import yaml

JsonDict = dict[str, Any]


def win_long_path(path: pathlib.Path) -> pathlib.Path:
  """Applies the Win32 extended-length path prefix (\\\\?\\) on Windows if needed."""
  if os.name != "nt":
    return path
  resolved = str(path.resolve())
  if resolved.startswith("\\\\?\\"):
    return path
  if resolved.startswith("\\\\"):
    return pathlib.Path("\\\\?\\UNC\\" + resolved[2:])
  return pathlib.Path("\\\\?\\" + resolved)


# The directory holding the bundle inside a workspace directory. Its contents
# are exactly the Java zip's contents and nothing else, which is why it is a
# subdirectory rather than the workspace directory itself.
BUNDLE_DIR_NAME = "metadata"

CATALOGS_FILE = "catalogs.jsonl"
DATABASES_FILE = "databases.jsonl"
TABLES_FILE = "tables-raw.jsonl"
FORMAT_FILE = "compilerworks-format.txt"
METADATA_FILE = "compilerworks-metadata.yaml"
VERSION_FILE = "compilerworks-version.txt"
ARGUMENTS_FILE = "compilerworks-arguments.txt"

# The value Java's `FormatTask` writes, which is the connector name. Consumers
# switch on it, so it is not ours to change.
FORMAT_NAME = "databricks"


@dataclasses.dataclass
class Bundle:
  """The records that make up one bundle, at either level of the tree."""

  catalogs: list[JsonDict] = dataclasses.field(default_factory=list)
  schemas: list[JsonDict] = dataclasses.field(default_factory=list)
  tables: list[JsonDict] = dataclasses.field(default_factory=list)


def encode_record(record: Mapping[str, Any]) -> str:
  """Serialises one JSONL record the way Jackson's default mapper does.

  No spaces after separators, non-ASCII written through rather than escaped,
  and nulls retained -- Jackson includes them unless told otherwise.

  Args:
    record: The record to encode.

  Returns:
    A single line of JSON, without the trailing newline.
  """
  return json.dumps(record, ensure_ascii=False, separators=(",", ":"))


def write_jsonl(
    path: pathlib.Path, records: Sequence[Mapping[str, Any]]
) -> pathlib.Path:
  """Writes records as JSON Lines.

  Every record is newline-terminated, including the last, so an empty sequence
  produces an empty file rather than a file containing a blank line. That is
  what the Java writer does and what makes `wc -l` meaningful.

  Args:
    path: Destination file.
    records: Records to write, in order.

  Returns:
    `path`, for convenience.
  """
  io_path = win_long_path(path)
  io_path.parent.mkdir(parents=True, exist_ok=True)
  with io_path.open("w", encoding="utf-8", newline="\n") as out:
    for record in records:
      out.write(encode_record(record))
      out.write("\n")
  return path


# --- compilerworks-metadata.yaml ---------------------------------------------


class _YamlStr(str):
  """Marker subclass so mapping keys stay unquoted while values get styled."""


class _MetadataDumper(yaml.SafeDumper):
  """SafeDumper subclass with an isolated _YamlStr representer."""


def _represent_metadata_str(
    dumper: yaml.SafeDumper, value: _YamlStr
) -> yaml.ScalarNode:
  """Serialises string values as YAML literal blocks when multi-line."""
  text = str(value)
  style = "|" if "\n" in text else '"'
  return dumper.represent_scalar("tag:yaml.org,2002:str", text, style=style)


_MetadataDumper.add_representer(_YamlStr, _represent_metadata_str)


def render_metadata_yaml(
    *, version: str, arguments: str, timestamp_ms: int
) -> str:
  """Renders `compilerworks-metadata.yaml`.

  Field order follows the declaration order of Java's `Root`/`Product`, which
  is what Jackson serialises by. Multi-line string values use literal block
  style matching Jackson's `LITERAL_BLOCK_STYLE`, while PyYAML's `SafeDumper`
  handles escaping, chomping indicators, and control characters per YAML spec.

  Args:
    version: Product version block.
    arguments: The invocation summary.
    timestamp_ms: Dump time in epoch milliseconds.

  Returns:
    The file contents, newline-terminated.
  """
  payload = {
      "format": _YamlStr(FORMAT_NAME),
      "timestamp": timestamp_ms,
      "product": {
          "version": _YamlStr(version),
          "arguments": _YamlStr(arguments),
      },
  }
  return yaml.dump(
      payload,
      Dumper=_MetadataDumper,
      sort_keys=False,
      allow_unicode=True,
      width=sys.maxsize,
  )


def render_version(versions: Mapping[str, str]) -> str:
  """Renders `compilerworks-version.txt` as `Name:Version` lines.

  Args:
    versions: Component name to version.

  Returns:
    The file contents, newline-terminated, sorted for reproducibility.
  """
  return "".join(f"{name}:{versions[name]}\n" for name in sorted(versions))


def render_arguments(fields: Mapping[str, Any]) -> str:
  """Renders `compilerworks-arguments.txt`.

  The shape mirrors Java's Guava `toStringHelper` output, but the type name is
  ours: a consumer that sees `DbxDumperArguments{...}` should be in no doubt
  which tool produced the dump.

  Args:
    fields: Argument name to value, in the order to render.

  Returns:
    The file contents, without a trailing newline, as Java writes it.
  """
  rendered = ", ".join(f"{k}={_argument_value(v)}" for k, v in fields.items())
  return f"DbxDumperArguments{{{rendered}}}"


def _argument_value(value: Any) -> str:
  """Formats one argument value Java-style: `null`, `[a, b]`, or bare."""
  if value is None:
    return "null"
  if isinstance(value, bool):
    return "true" if value else "false"
  if isinstance(value, (list, tuple)):
    return "[" + ", ".join(str(v) for v in value) + "]"
  return str(value)


# --- assembly ----------------------------------------------------------------


def write(
    directory: pathlib.Path,
    bundle: Bundle,
    *,
    versions: Mapping[str, str],
    arguments: Mapping[str, Any],
    timestamp_ms: int | None = None,
) -> list[pathlib.Path]:
  """Writes a complete bundle into `directory`.

  Args:
    directory: The bundle directory; created if absent.
    bundle: The records to write.
    versions: Component versions for `compilerworks-version.txt`.
    arguments: Invocation summary for `compilerworks-arguments.txt`.
    timestamp_ms: Dump time; defaults to now.

  Returns:
    Every path written, in write order.
  """
  win_long_path(directory).mkdir(parents=True, exist_ok=True)
  if timestamp_ms is None:
    timestamp_ms = int(time.time() * 1000)

  version_text = render_version(versions)
  arguments_text = render_arguments(arguments)

  paths = [
      write_jsonl(directory / CATALOGS_FILE, bundle.catalogs),
      write_jsonl(directory / DATABASES_FILE, bundle.schemas),
      write_jsonl(directory / TABLES_FILE, bundle.tables),
  ]

  for name, text in (
      # No trailing newline on either: Java writes the raw string.
      (FORMAT_FILE, FORMAT_NAME),
      (ARGUMENTS_FILE, arguments_text),
      (VERSION_FILE, version_text),
      (
          METADATA_FILE,
          render_metadata_yaml(
              version=version_text.rstrip("\n"),
              arguments=arguments_text,
              timestamp_ms=timestamp_ms,
          ),
      ),
  ):
    path = directory / name
    win_long_path(path).write_text(text, encoding="utf-8", newline="\n")
    paths.append(path)

  return paths
