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

"""Lookup of compiled `tables.yaml` table mappings.

Mappings live under `<mappings-dir>/<technology>/<namespace>/` (for example
`mappings/databricks/uc-<metastore-id>/<db>/<schema>/<table>.yaml`), alongside a
combined `<mappings-dir>/<technology>/<namespace>/tables.yaml` file (`tables:`
list) consumed by tools such as BQMS Validation `run discover --tables-yaml`.
File and directory names are BQMS-cleaned (see `filename_cleaner`) and are only
used to store the mappings: a mapping's identity is its `sourceName` field, so
lookups read the per-table YAML files and never parse table names out of paths.
"""

import collections
from collections.abc import Iterator, Mapping, Sequence
import dataclasses
import pathlib
import re
import sys
from typing import NamedTuple

import yaml

from . import environments_config
from . import filename_cleaner
from . import project

MAPPINGS_DIR_NAME = "mappings"
MAPPING_FILE_SUFFIX = ".yaml"
COMBINED_TABLES_YAML_NAME = "tables.yaml"
_READ_SUFFIXES: tuple[str, ...] = (".yaml", ".yml")
_QUOTE_CHARS = frozenset('"`')
# Top-level `sourceName:` / `targetName:` lines (column 0, so column entries,
# which are indented, never match).
_TOP_LEVEL_NAME_RE = re.compile(
    r"^(sourceName|targetName)[ \t]*:(.*)$", re.MULTILINE
)


class AmbiguousMappingError(ValueError):
  """Raised when a table name matches more than one mapping."""


def _read_quoted_part(name: str, start: int) -> tuple[str, int]:
  """Reads the part quoted by the quote character at `name[start]`.

  Args:
    name: The identifier being split.
    start: Index of the opening quote character.

  Returns:
    The unescaped part and the index just after the closing quote.

  Raises:
    ValueError: If the quoted part is not terminated.
  """
  quote = name[start]
  pos = start + 1
  while (end := name.find(quote, pos)) != -1:
    if name.startswith(quote, end + 1):  # A doubled quote is an escaped quote.
      pos = end + 2
      continue
    return name[start + 1 : end].replace(quote * 2, quote), end + 1
  raise ValueError(f"Unterminated quoted identifier in {name!r}")


def split_identifier(name: str) -> list[str]:
  """Splits a dot-delimited identifier, honoring quoted parts.

  Parts may be quoted with `"` or backticks; a doubled quote character inside a
  quoted part is an escaped quote. Quotes are removed from the returned parts,
  so `a."My.Table"` yields `["a", "My.Table"]`.

  Args:
    name: Dot-delimited identifier such as `catalog.schema."My.Table"`.

  Returns:
    The unquoted parts (possibly empty strings for empty parts).

  Raises:
    ValueError: If a quoted part is not terminated or is followed by text other
      than `.`.
  """
  parts: list[str] = []
  pos = 0
  while True:
    if name[pos : pos + 1] in _QUOTE_CHARS:
      part, pos = _read_quoted_part(name, pos)
      if pos < len(name) and name[pos] != ".":
        raise ValueError(
            f"Unexpected character {name[pos]!r} after quoted identifier in"
            f" {name!r}"
        )
    else:
      end = name.find(".", pos)
      if end == -1:
        end = len(name)
      part, pos = name[pos:end], end
    parts.append(part)
    if pos >= len(name):
      return parts
    pos += 1  # Skip the "." separator.


class TableFqn(NamedTuple):
  """Structured representation of a 3-part Fully Qualified Name."""

  catalog: str
  schema: str
  relation: str

  @classmethod
  def parse(cls, fqn: str) -> "TableFqn":
    """Parses and validates a dot-delimited FQN string.

    Args:
      fqn: The Fully Qualified Name in `<catalog>.<schema>.<relation>` format.
        Parts containing dots or other special characters can be quoted with `"`
        or backticks (for example `db.schema."My.Table"`).

    Returns:
      A validated TableFqn instance.

    Raises:
      ValueError: If the FQN does not contain exactly 3 non-empty parts.
    """
    match split_identifier(fqn):
      case [catalog, schema, relation] if catalog and schema and relation:
        return cls(catalog=catalog, schema=schema, relation=relation)
      case _:
        raise ValueError(
            f"FQN must be in format <catalog>.<schema>.<relation>, got: {fqn!r}"
        )

  def __str__(self) -> str:
    """Returns the dot-delimited (unquoted) string representation."""
    return f"{self.catalog}.{self.schema}.{self.relation}"

  def to_str(self) -> str:
    """Returns the dot-delimited string representation."""
    return str(self)


@dataclasses.dataclass(frozen=True)
class MappingEntry:
  """A compiled table mapping found under the mappings directory.

  Attributes:
    technology: Source technology directory (e.g. `databricks`).
    namespace: Namespace directory (e.g. `uc-<metastore-id>`).
    source_name: The mapping's `sourceName`.
    target_name: The mapping's `targetName` (empty if missing).
    path: Path of the mapping file.
  """

  technology: str
  namespace: str
  source_name: str
  target_name: str
  path: pathlib.Path

  def to_json(self) -> dict[str, str]:
    """Returns the JSON representation printed by `tablemap find`."""
    return {
        "technology": self.technology,
        "namespace": self.namespace,
        "sourceName": self.source_name,
        "targetName": self.target_name,
    }


def default_mappings_dir() -> pathlib.Path:
  """Returns `<project root>/mappings`."""
  return project.get_project_root() / MAPPINGS_DIR_NAME


def validate_namespace(namespace: str) -> str:
  """Validates that `namespace` can be used as a mappings directory name.

  Args:
    namespace: Namespace such as `uc-<metastore-id>` or `hms-ws-<workspace>`.

  Returns:
    The namespace, unchanged.

  Raises:
    ValueError: If the namespace is empty, starts with `.`, or contains a path
      separator or whitespace.
  """
  if (
      not namespace
      or namespace.startswith(".")
      or any(c in namespace for c in "/\\")
      or any(c.isspace() for c in namespace)
  ):
    raise ValueError(
        "Namespace must be a non-empty single path segment without '/', '\\',"
        f" whitespace or a leading '.', got {namespace!r}"
    )
  return namespace


def _storage_name(name: str) -> str:
  """Returns the BQMS-cleaned `name`, with leading dots replaced by `_`.

  `iter_mappings` skips hidden (dot-prefixed) paths, and `.` / `..` are not
  usable as directory names, so each leading `.` of the cleaned name becomes
  `_`. This cannot collide with other names: cleaned names never start with
  `_`.

  Args:
    name: Source database, schema or table name.

  Returns:
    A cleaned path segment that does not start with `.`.
  """
  cleaned = filename_cleaner.clean(name)
  unhidden = cleaned.lstrip(".")
  return "_" * (len(cleaned) - len(unhidden)) + unhidden


def catalog_storage_dir(cleaned_catalog: str) -> str:
  """Returns `cleaned_catalog`, prefixed with `_` if it is `tables.yaml`."""
  if cleaned_catalog == COMBINED_TABLES_YAML_NAME:
    return f"_{cleaned_catalog}"
  return cleaned_catalog


def mapping_relpath(
    catalog: str, schema: str, relation: str
) -> pathlib.PurePosixPath:
  """Returns the BQMS-cleaned `<db>/<schema>/<table>.yaml` path of a table.

  Names are cleaned with `filename_cleaner`; leading dots of a cleaned name are
  replaced by `_` so that the path is never hidden from `iter_mappings` (for
  example, table `.tmp` is stored as `_tmp.yaml`). A catalog whose cleaned name
  matches `COMBINED_TABLES_YAML_NAME` is prefixed with `_` so its directory
  never collides with `<namespace>/tables.yaml`.

  Args:
    catalog: Source database / catalog name.
    schema: Source schema name.
    relation: Source table name.

  Returns:
    The path relative to `<mappings-dir>/<technology>/<namespace>/`.
  """
  return pathlib.PurePosixPath(
      catalog_storage_dir(_storage_name(catalog)),
      _storage_name(schema),
      _storage_name(relation) + MAPPING_FILE_SUFFIX,
  )


def is_combined_tables_yaml(ns_dir: pathlib.Path, path: pathlib.Path) -> bool:
  """Returns whether `path` is `<ns_dir>/tables.yaml`."""
  return path.parent == ns_dir and path.name == COMBINED_TABLES_YAML_NAME


class _NoAliasSafeDumper(yaml.SafeDumper):
  """SafeDumper that never emits YAML anchors or aliases."""

  def ignore_aliases(self, data: object) -> bool:
    return True


def write_combined_tables_yaml(
    ns_dir: pathlib.Path,
    tables: Sequence[Mapping[str, object]],
) -> pathlib.Path:
  """Writes `<ns_dir>/tables.yaml` with a top-level `tables:` mapping list.

  BQMS Validation `run discover --tables-yaml` expects a YAML document whose
  top-level key is `tables:` (a list of table mappings), whereas per-table
  mapping files under `<ns_dir>/<db>/<schema>/<table>.yaml` store flat
  `sourceName` and `targetName` keys at the top level.

  Args:
    ns_dir: Target or staging namespace directory.
    tables: Ordered per-table mapping payloads to include under `tables:`.

  Returns:
    Path to the written `<ns_dir>/tables.yaml` file.

  Raises:
    ValueError: If `<ns_dir>/tables.yaml` already exists as a directory.
  """
  combined_path = ns_dir / COMBINED_TABLES_YAML_NAME
  if combined_path.is_dir():
    raise ValueError(
        f"Cannot write combined {COMBINED_TABLES_YAML_NAME!r}: directory"
        f" already exists at '{combined_path}'."
    )
  combined_payload = {"tables": [dict(table) for table in tables]}
  combined_path.write_text(
      yaml.dump(
          combined_payload,
          Dumper=_NoAliasSafeDumper,
          sort_keys=False,
          default_flow_style=False,
      ),
      encoding="utf-8",
  )
  return combined_path


def _validate_mappings_dir(mappings_dir: str | pathlib.Path) -> pathlib.Path:
  """Validates mappings directory exists and provides actionable UX feedback."""
  path = pathlib.Path(mappings_dir).resolve()
  if not path.is_dir():
    raise FileNotFoundError(
        f"Mappings directory {str(path)!r} does not exist. Did you run"
        " 'gcp-dama-tablemap build' first?"
    )
  return path


def _read_top_level_names(text: str) -> dict[str, str] | None:
  """Reads top-level `sourceName`/`targetName` without parsing the whole file.

  Mapping files hold one table with many columns, so fully parsing every file
  makes `find`/`get` slow on large projects. Top-level keys start at column 0
  (column entries are indented), so only those lines are parsed.

  Args:
    text: The mapping file content.

  Returns:
    The two keys' values, or None if the file's layout is not simple enough
    (missing or non-scalar top-level `sourceName`, multi-document files, ...),
    in which case the caller must parse the whole file.
  """
  if text.startswith(("%", "---")) or "\n---" in text:
    return None
  values: dict[str, str] = {}
  for match in _TOP_LEVEL_NAME_RE.finditer(text):
    key, raw_value = match.group(1), match.group(2).strip()
    if key in values or not raw_value or raw_value[0] in "|>&*!{[":
      return None
    next_line_start = match.end() + 1
    if text[next_line_start : next_line_start + 1] in (" ", "\t"):
      # The scalar continues on the next line (e.g. folded by `safe_dump`).
      return None
    try:
      parsed = yaml.safe_load(f"v: {raw_value}")
    except yaml.YAMLError:
      return None
    if not isinstance(parsed, dict):
      return None
    scalar = parsed.get("v")
    if not isinstance(scalar, str):
      return None
    values[key] = scalar
  return values if "sourceName" in values else None


def _read_entry(
    path: pathlib.Path, technology: str, namespace: str
) -> MappingEntry | None:
  """Reads `sourceName`/`targetName` of a mapping file, or warns and skips.

  Args:
    path: Mapping YAML file to read.
    technology: Source technology the mapping belongs to.
    namespace: Namespace directory name the mapping belongs to.

  Returns:
    The mapping entry, or `None` if the file cannot be read or parsed or has
    no non-empty `sourceName` (a warning is written to stderr in that case).
  """
  try:
    raw = path.read_bytes()
    data: object = _read_top_level_names(raw.decode("utf-8"))
    if data is None:
      data = yaml.safe_load(raw)
  except (OSError, UnicodeDecodeError, yaml.YAMLError) as e:
    sys.stderr.write(f"Warning: Skipping unreadable mapping '{path}': {e}\n")
    return None
  if not isinstance(data, dict):
    sys.stderr.write(f"Warning: Skipping mapping without sourceName '{path}'\n")
    return None
  source_name = data.get("sourceName")
  if not isinstance(source_name, str) or not source_name:
    sys.stderr.write(f"Warning: Skipping mapping without sourceName '{path}'\n")
    return None
  target_name = data.get("targetName")
  return MappingEntry(
      technology=technology,
      namespace=namespace,
      source_name=source_name,
      target_name=target_name if isinstance(target_name, str) else "",
      path=path,
  )


def iter_mappings(
    mappings_dir: str | pathlib.Path,
    *,
    technology: str | None = None,
    namespace: str | None = None,
) -> Iterator[MappingEntry]:
  """Yields all mappings under `mappings_dir`, optionally filtered.

  Only `<mappings-dir>/<technology>/<namespace>/**/*.yaml` (or `.yml`) per-table
  files of supported technologies are read; hidden files, directories, and the
  combined `<namespace>/tables.yaml` bundle are skipped.

  Args:
    mappings_dir: The root mappings directory.
    technology: If set, only mappings of this technology are returned.
    namespace: If set, only mappings of this namespace are returned.

  Yields:
    `MappingEntry` objects, ordered by technology, namespace and path.

  Raises:
    FileNotFoundError: If `mappings_dir` does not exist.
  """
  root = _validate_mappings_dir(mappings_dir)
  technologies: Sequence[str] = (
      [technology] if technology else environments_config.TECHNOLOGIES
  )
  for tech in technologies:
    tech_dir = root / tech
    if not tech_dir.is_dir():
      continue
    for ns_dir in sorted(tech_dir.iterdir()):
      if (
          not ns_dir.is_dir()
          or ns_dir.name.startswith(".")
          or (namespace is not None and ns_dir.name != namespace)
      ):
        continue
      for path in sorted(ns_dir.rglob("*")):
        rel_parts = path.relative_to(ns_dir).parts
        if (
            path.suffix.lower() not in _READ_SUFFIXES
            or any(part.startswith(".") for part in rel_parts)
            or not path.is_file()
            or is_combined_tables_yaml(ns_dir, path)
        ):
          continue
        entry = _read_entry(path, tech, ns_dir.name)
        if entry is not None:
          yield entry


def _name_parts(name: str) -> list[str]:
  """Splits a `sourceName`, falling back to a plain split if quoting is bad."""
  try:
    return split_identifier(name)
  except ValueError:
    return name.split(".")


def find_mappings(
    pattern: str,
    *,
    mappings_dir: str | pathlib.Path,
    technology: str | None = None,
    namespace: str | None = None,
) -> list[MappingEntry]:
  """Finds mappings whose `sourceName` ends with the name components of pattern.

  Matching is case-insensitive and compares whole name components from the
  right, so `orders` matches `db.sales.orders` but not `db.sales.raw_orders`.

  Args:
    pattern: Partial name such as `orders`, `sales.orders` or `db.sales.orders`
      (parts may be quoted).
    mappings_dir: The root mappings directory.
    technology: If set, only mappings of this technology are searched.
    namespace: If set, only mappings of this namespace are searched.

  Returns:
    The matching mappings, ordered by technology, namespace and source name.

  Raises:
    FileNotFoundError: If `mappings_dir` does not exist.
    ValueError: If the pattern is malformed.
  """
  pattern_parts = split_identifier(pattern)
  if not all(pattern_parts):
    raise ValueError(f"Pattern must not contain empty parts, got {pattern!r}")
  # Compare joined names so that a quoted pattern part containing dots
  # ("My.Table") also matches an unquoted sourceName (db.schema.My.Table).
  suffix = ".".join(pattern_parts).casefold()
  matches: list[MappingEntry] = []
  for entry in iter_mappings(
      mappings_dir, technology=technology, namespace=namespace
  ):
    name = ".".join(_name_parts(entry.source_name)).casefold()
    if name == suffix or name.endswith("." + suffix):
      matches.append(entry)
  return sorted(
      matches, key=lambda e: (e.technology, e.namespace, e.source_name, e.path)
  )


def _matches_fqn(
    source_name: str, table_fqn: TableFqn, *, casefold: bool
) -> bool:
  """Returns whether a mapping's `sourceName` names `table_fqn`.

  A 3-part `sourceName` is compared part by part, so that quoted dots keep
  their component boundaries (`db.sales."q1.orders"` does not match
  `db."sales.q1".orders`). Other `sourceName`s (e.g. an unquoted
  `c.s.My.Table`) are compared as dot-joined strings.

  Args:
    source_name: The mapping's `sourceName`.
    table_fqn: The table to compare with.
    casefold: Whether to compare case-insensitively.

  Returns:
    True if `source_name` names `table_fqn`.
  """
  parts = _name_parts(source_name)
  wanted: list[str] = list(table_fqn)
  if len(parts) != len(wanted):
    parts = [".".join(parts)]
    wanted = [str(table_fqn)]
  if casefold:
    return [p.casefold() for p in parts] == [w.casefold() for w in wanted]
  return parts == wanted


def resolve_mapping(
    fqn: str | TableFqn,
    *,
    mappings_dir: str | pathlib.Path,
    technology: str,
    namespace: str | None = None,
) -> MappingEntry:
  """Resolves a table FQN to its mapping.

  The FQN is compared case-insensitively with each mapping's `sourceName`. If
  `namespace` is not given, the FQN must match mappings of a single namespace of
  `technology`. If several mappings of that namespace match, the one whose
  `sourceName` has the exact case of the FQN wins.

  Args:
    fqn: `<catalog>.<schema>.<relation>` (parts may be quoted) or a `TableFqn`.
    mappings_dir: The root mappings directory.
    technology: Source technology of the table.
    namespace: Namespace of the table; inferred when `None`.

  Returns:
    The matching `MappingEntry`.

  Raises:
    ValueError: If the FQN is malformed.
    AmbiguousMappingError: If the FQN matches several namespaces, or several
      mappings without an exact-case match.
    FileNotFoundError: If no mapping matches or `mappings_dir` does not exist.
  """
  table_fqn = fqn if isinstance(fqn, TableFqn) else TableFqn.parse(fqn)
  if not all(table_fqn):
    raise ValueError(f"FQN components must all be non-empty, got {table_fqn}")
  wanted = str(table_fqn)

  by_namespace: collections.defaultdict[str, list[MappingEntry]] = (
      collections.defaultdict(list)
  )
  for entry in iter_mappings(
      mappings_dir, technology=technology, namespace=namespace
  ):
    if _matches_fqn(entry.source_name, table_fqn, casefold=True):
      by_namespace[entry.namespace].append(entry)

  scope = f"{technology}/{namespace}" if namespace else technology
  if not by_namespace:
    raise FileNotFoundError(
        f"No mapping found for {wanted!r} ({scope}) in {str(mappings_dir)!r}"
    )
  if len(by_namespace) > 1:
    raise AmbiguousMappingError(
        f"{wanted!r} matches mappings in several {technology} namespaces; pass"
        f" --namespace with one of: {', '.join(sorted(by_namespace))}"
    )
  matches = next(iter(by_namespace.values()))
  if len(matches) == 1:
    return matches[0]
  exact = [
      e
      for e in matches
      if _matches_fqn(e.source_name, table_fqn, casefold=False)
  ]
  if len(exact) == 1:
    return exact[0]
  listing = "\n".join(f"  - {e.source_name}: {e.path}" for e in matches)
  raise AmbiguousMappingError(
      f"{wanted!r} matches several mappings ({scope}):\n{listing}"
  )
