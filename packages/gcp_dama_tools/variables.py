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

"""Dotenv loading and `${NAME}` variable interpolation for `environments.yaml`.

String values in `environments.yaml` configuration files may reference variables
using `${NAME}` or `${NAME:-default}` placeholders (the default is used when the
variable is unset or empty) and `$$` escapes a literal `$`. Variables are
resolved, from highest to lowest precedence, from:

1.  The process environment (`os.environ`).
2.  `<project>/.env.local` - personal overrides; must not be committed.
3.  `<project>/.env` - shared defaults.

Referencing a variable that is not set (and has no default) raises
`UndefinedVariableError`.
"""

from __future__ import annotations

from collections.abc import Mapping
import os
import pathlib
import re
from typing import Any

import immutabledict

# Dotenv files ordered from lowest to highest precedence.
DOTENV_FILE_NAMES: tuple[str, ...] = (".env", ".env.local")

_VARIABLE_NAME = r"[A-Za-z_][A-Za-z0-9_]*"
_PLACEHOLDER_RE = re.compile(
    rf"""
    \$\$
    |
    \$\{{
      (?P<name>{_VARIABLE_NAME})
      (?::-(?P<default>[^}}]*))?
    \}}
    """,
    re.VERBOSE,
)
_DOTENV_KEY_RE = re.compile(_VARIABLE_NAME)
_INLINE_COMMENT_RE = re.compile(r"\s+#")
_DOUBLE_QUOTED_ESCAPES: Mapping[str, str] = immutabledict.immutabledict({
    "n": "\n",
    "r": "\r",
    "t": "\t",
    '"': '"',
    "\\": "\\",
    "$": "$",
})


class ConfigError(Exception):
  """Base exception for configuration loading, syntax, or variable errors."""


class ConfigReadError(ConfigError):
  """Raised when a configuration or dotenv file cannot be read from disk."""


class ConfigSyntaxError(ConfigError):
  """Raised when a dotenv or YAML configuration file has invalid syntax."""


class UndefinedVariableError(ConfigError):
  """Raised when a referenced `${NAME}` variable is unset with no default."""


def _parse_double_quoted(raw: str, location: str) -> tuple[str, str]:
  """Parses a double-quoted dotenv value; returns `(value, remainder)`."""
  chars: list[str] = []
  i = 1
  while i < len(raw):
    char = raw[i]
    if char == "\\" and i + 1 < len(raw):
      escaped = raw[i + 1]
      chars.append(_DOUBLE_QUOTED_ESCAPES.get(escaped, "\\" + escaped))
      i += 2
      continue
    if char == '"':
      return "".join(chars), raw[i + 1 :]
    chars.append(char)
    i += 1
  raise ConfigSyntaxError(f"{location}: unterminated double quote")


def _parse_dotenv_value(raw: str, location: str) -> str:
  """Parses the value part of a dotenv `KEY=VALUE` line."""
  raw = raw.strip()
  if raw.startswith('"'):
    value, remainder = _parse_double_quoted(raw, location)
  elif raw.startswith("'"):
    end = raw.find("'", 1)
    if end < 0:
      raise ConfigSyntaxError(f"{location}: unterminated single quote")
    value, remainder = raw[1:end], raw[end + 1 :]
  else:
    # Unquoted: an inline comment starts with whitespace followed by `#`.
    if raw.startswith("#"):
      return ""
    return _INLINE_COMMENT_RE.split(raw, maxsplit=1)[0].strip()
  remainder = remainder.strip()
  if remainder and not remainder.startswith("#"):
    # The text itself is left out: it can be the rest of a secret.
    raise ConfigSyntaxError(
        f"{location}: unexpected characters after the closing quote"
    )
  return value


def parse_dotenv(text: str, *, source: str = "<string>") -> dict[str, str]:
  r"""Parses dotenv file contents.

  Supported syntax: `KEY=VALUE` lines with an optional `export ` prefix, blank
  lines, `#` comments (full line, or after whitespace in unquoted values),
  single-quoted literal values, and double-quoted values with `\n`, `\t`,
  `\"` and `\\` escapes. Values are not expanded. Later keys override earlier
  ones.

  Args:
    text: The dotenv file contents.
    source: Name of the parsed file, used in error messages.

  Returns:
    Mapping of variable names to values.

  Raises:
    ConfigSyntaxError: If a line cannot be parsed.
  """
  resolved: dict[str, str] = {}
  for line_number, line in enumerate(text.splitlines(), start=1):
    location = f"{source}:{line_number}"
    stripped = line.strip()
    if not stripped or stripped.startswith("#"):
      continue
    stripped = stripped.removeprefix("export ").lstrip()
    key, separator, raw_value = stripped.partition("=")
    key = key.strip()
    if not separator or not _DOTENV_KEY_RE.fullmatch(key):
      # The line itself is left out: it can hold a secret.
      raise ConfigSyntaxError(
          f"{location}: expected KEY=VALUE, where KEY matches {_VARIABLE_NAME}"
      )
    resolved[key] = _parse_dotenv_value(raw_value, location)
  return resolved


def load_dotenv_files(root: pathlib.Path | str) -> dict[str, str]:
  """Loads and merges `.env` and `.env.local` from the project root.

  Args:
    root: Migration project root directory.

  Returns:
    Merged variables; values from `.env.local` override values from `.env`.
    Missing files are skipped.

  Raises:
    ConfigReadError: If a dotenv file cannot be read.
    ConfigSyntaxError: If a dotenv file cannot be parsed.
  """
  resolved: dict[str, str] = {}
  for file_name in DOTENV_FILE_NAMES:
    path = pathlib.Path(root) / file_name
    if not path.is_file():
      continue
    try:
      text = path.read_text(encoding="utf-8-sig")
    except UnicodeDecodeError as e:
      # `str(e)` and `from None`: `repr(e)` and `e.object` hold the entire raw
      # `.env` file buffer.
      raise ConfigReadError(f"{path} is not valid UTF-8: {e}") from None
    except OSError as e:
      raise ConfigReadError(f"Failed to read {path}") from e
    resolved.update(parse_dotenv(text, source=str(path)))
  return resolved


def resolve_variables(
    root: pathlib.Path | str,
    environ: Mapping[str, str] | None = None,
) -> dict[str, str]:
  """Returns variables available for interpolation in `environments.yaml`.

  Args:
    root: Migration project root directory containing the dotenv files.
    environ: Process environment mapping; defaults to `os.environ` when `None`.
      Takes precedence over dotenv files.

  Returns:
    Merged variable mapping from `.env`, `.env.local`, and `environ`.
  """
  resolved = load_dotenv_files(root)
  resolved.update(os.environ if environ is None else environ)
  return resolved


def _replace_placeholder(
    match: re.Match[str],
    variables: Mapping[str, str],
    missing: set[str],
) -> str:
  """Replaces a single regex match of `$$` or `${NAME[:-default]}`."""
  name = match.group("name")
  if name is None:
    return "$"
  resolved = variables.get(name)
  default = match.group("default")
  if default is not None and not resolved:
    return default
  if resolved is None:
    missing.add(name)
    return match.group(0)
  return resolved


def _interpolate_node(
    node: Any,
    variables: Mapping[str, str],
    missing: set[str],
) -> Any:
  """Recursively interpolates string scalars inside `node`."""
  if isinstance(node, str):
    return _PLACEHOLDER_RE.sub(
        lambda match: _replace_placeholder(match, variables, missing), node
    )
  if isinstance(node, Mapping):
    return {
        key: _interpolate_node(item, variables, missing)
        for key, item in node.items()
    }
  if isinstance(node, list):
    return [_interpolate_node(item, variables, missing) for item in node]
  return node


def interpolate(
    value: Any,
    variables: Mapping[str, str],
    *,
    source: str = "<config>",
    root: pathlib.Path | str | None = None,
) -> Any:
  """Replaces `${NAME}` placeholders in all string values of a structure.

  Mapping keys are not interpolated. `$$` is replaced with a literal `$`.

  Args:
    value: A value parsed from `environments.yaml` (mappings, lists, and
      scalars).
    variables: Variables available for interpolation.
    source: Name of the interpolated file, used in error messages.
    root: Optional migration project root directory searched for dotenv files,
      included in error messages when provided.

  Returns:
    A copy of `value` with placeholders replaced.

  Raises:
    UndefinedVariableError: If any referenced variable is not set and has no
      default.
  """
  missing: set[str] = set()
  result = _interpolate_node(value, variables, missing)
  if missing:
    root_desc = (
        f"in {pathlib.Path(root)}"
        if root is not None
        else "in the migration project root"
    )
    raise UndefinedVariableError(
        f"{source}: undefined variable(s) {', '.join(sorted(missing))}; set"
        f" them in the environment or in {' / '.join(DOTENV_FILE_NAMES)}"
        f" {root_desc}"
    )
  return result
