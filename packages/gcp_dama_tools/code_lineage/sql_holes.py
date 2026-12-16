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

"""Replaces the holes in SQL text with placeholders, and maps them back.

S1 parses SQL text that is not complete yet: Python f-string holes in
`spark.sql(f"...")` and the parameter syntaxes of Databricks. `substitute`
replaces each hole with a placeholder `__h<n>__` (unique in the text, never
with a newline, so lines do not move) that parses as a name or as part of a
string; `restore` splits a parsed name, path or text on the placeholders
again, into literal text and typed holes:

-   a Python hole (a `python_values.Hole`) keeps its type, e.g. `{var:db}`;
-   `${x}` is `{conf:x}` when `x` is a Spark conf key set earlier, else
    `{widget:x}`; `${env:X}` is `{env:X}`; `${hiveconf:x}`, `${hivevar:x}`,
    `${spark:x}` and `${sparkconf:x}` are `{conf:x}`. Databricks substitutes
    them as text, so they are replaced anywhere;
-   `{{p}}` (legacy DBSQL query parameters) is `{widget:p}`, in queries only;
-   `:p` (named parameter markers) and `$p` (legacy widget references) are
    `{widget:p}`, outside strings and comments; `:p` not after a name, a `:`,
    `)`, `]` or a quoted name (so not `a::int`, `col:field` or `` `c`:f ``),
    and `$p` only when `p` starts with a letter or `_`;
-   `IDENTIFIER(...)` whose argument is string literals, markers and names
    joined by `||` is folded into the name it builds; a name in it is a
    session variable, `{sql_var:v}`. Each `.`-separated part of the name that
    is not a plain name (a hyphen, a space, ...) or is a SQL keyword is
    backtick-quoted, as Databricks reads it as one identifier part. Any other
    argument is left to the parser.

A marker or name that runs into a Python hole or a `${...}` (`:{p}`,
`${db}_x`, `${{{k}}}`, `{{${p}}}`, `IDENTIFIER(v_${e})`) names something only
known at run time, so it is left as text around the hole; so is a parameter
with a blank name (`${ }`, `${env:}`, `{{ }}`).
"""

from collections.abc import Mapping, Set
import dataclasses
import enum
import re
import types

import sqlglot

from . import python_values

_DOLLAR_BRACE = re.compile(r"\$\{([^{}\n]+)\}")
_DOUBLE_BRACE = re.compile(r"\{\{([^{}\n]+)\}\}")
_NAME = re.compile(r"[A-Za-z_]\w*")
_PLACEHOLDER = re.compile(r"__h\d+__")
_LEADING_PLACEHOLDERS = re.compile(r"(?:__h\d+__)+")
_IDENTIFIER_CALL = re.compile(r"IDENTIFIER\s*\(", re.IGNORECASE)
# `${<prefix>:<key>}` prefixes that name a Spark conf key.
_CONF_PREFIXES = frozenset({"hiveconf", "hivevar", "spark", "sparkconf"})
# Characters after which `:` is not a parameter marker.
_NOT_BEFORE_MARKER = frozenset(":)]`")
# One-word keywords of the `databricks` dialect: a name part that is one is
# backtick-quoted when `IDENTIFIER(...)` is folded.
_KEYWORDS = frozenset(
    keyword
    for keyword in sqlglot.Dialect.get_or_raise(
        "databricks"
    ).tokenizer_class.KEYWORDS
    if _NAME.fullmatch(keyword)
)


class SqlSource(enum.StrEnum):
  """Where SQL text comes from; only DBSQL queries have `{{p}}` parameters."""

  NOTEBOOK = "notebook"
  QUERY = "query"
  PYTHON = "python"


@dataclasses.dataclass(frozen=True)
class Substituted:
  """SQL text with placeholders, and the hole each placeholder stands for.

  Attributes:
    text: The text, with the same number of lines as the original.
    holes: The hole of each placeholder. A read-only copy.
    dollar_keys: The key of each placeholder of an unprefixed `${k}` that is a
      `widget:` hole, which a `SET k = v` earlier in the text makes `conf:k`
      (see `promoted`). A read-only copy.
  """

  text: str
  holes: Mapping[str, python_values.Hole] = dataclasses.field(
      default_factory=dict, hash=False
  )
  dollar_keys: Mapping[str, str] = dataclasses.field(
      default_factory=dict, hash=False
  )

  def __post_init__(self) -> None:
    object.__setattr__(self, "holes", types.MappingProxyType(dict(self.holes)))
    object.__setattr__(
        self, "dollar_keys", types.MappingProxyType(dict(self.dollar_keys))
    )

  def promoted(self, conf_keys: Set[str]) -> Mapping[str, python_values.Hole]:
    """Returns `holes`, an unprefixed `${k}` of a `conf_keys` key as `conf:k`."""
    promoted = {
        name: python_values.Hole(python_values.ParamSource.CONF, key)
        for name, key in self.dollar_keys.items()
        if key in conf_keys
    }
    return {**self.holes, **promoted} if promoted else self.holes


def substitute(
    sql: python_values.StrValue,
    *,
    source: SqlSource,
    conf_keys: Set[str] = frozenset(),
) -> Substituted:
  """Replaces the holes of `sql` with placeholders; see the module docstring.

  Args:
    sql: The SQL text, maybe with Python holes.
    source: Where the text comes from.
    conf_keys: The Spark conf keys set before the text.

  Returns:
    The text with placeholders, and the hole of each placeholder.
  """
  scanner = _Scanner(sql, conf_keys)
  text = _DOLLAR_BRACE.sub(scanner.dollar_brace, scanner.joined)
  if source == SqlSource.QUERY:
    text = _DOUBLE_BRACE.sub(scanner.double_brace, text)
  return Substituted(scanner.scan(text), scanner.holes, scanner.dollar_keys)


def restore(
    text: str, holes: Mapping[str, python_values.Hole]
) -> python_values.StrValue:
  """Returns `text` with each placeholder of `holes` back as its hole."""
  if not holes:
    return python_values.StrValue((text,))
  parts: list[str | python_values.Hole] = []
  position = 0
  for match in _PLACEHOLDER.finditer(text):
    hole = holes.get(match.group())
    if hole is None:
      continue
    parts += [text[position : match.start()], hole]
    position = match.end()
  parts.append(text[position:])
  return python_values.StrValue(tuple(parts))


def has_placeholder(text: str) -> bool:
  """Returns whether `text`, taken from substituted text, has a placeholder."""
  return _PLACEHOLDER.search(text) is not None


def strip_leading_placeholders(text: str) -> str:
  """Returns `text` without the placeholders it starts with."""
  leading = _LEADING_PLACEHOLDERS.match(text)
  return text if leading is None else text[leading.end() :]


def conf_key(raw: str) -> str:
  """Returns the Spark conf key that `raw` names, as `${<raw>}` would.

  A leading `hiveconf:`, `hivevar:`, `spark:` or `sparkconf:` prefix (any case)
  is dropped, so `SET hivevar:k = v` sets the key that `${k}` reads.

  Args:
    raw: The key text, maybe with a prefix.

  Returns:
    The trimmed key; blank if nothing follows the prefix.
  """
  prefix, separator, key = raw.partition(":")
  if separator and prefix.strip().lower() in _CONF_PREFIXES:
    return key.strip()
  return raw.strip()


def _widget(name: str) -> python_values.Hole:
  """Returns the `widget:` hole of a parameter name."""
  return python_values.Hole(python_values.ParamSource.WIDGET, name.strip())


class _Scanner:
  """Assigns placeholders and replaces the markers outside strings/comments."""

  def __init__(self, sql: python_values.StrValue, conf_keys: Set[str]) -> None:
    """Initializes the scanner; Python holes get the first placeholders.

    Args:
      sql: The SQL text, maybe with Python holes.
      conf_keys: The Spark conf keys set before the text.
    """
    self._conf_keys = conf_keys
    self._literal = "".join(p for p in sql.parts if isinstance(p, str))
    self._next = 0
    self.holes: dict[str, python_values.Hole] = {}
    self.dollar_keys: dict[str, str] = {}
    self.joined = "".join(
        part if isinstance(part, str) else self.placeholder(part)
        for part in sql.parts
    )

  def placeholder(self, hole: python_values.Hole) -> str:
    """Returns a new placeholder for `hole`, not found in the original text."""
    while (name := f"__h{self._next}__") in self._literal:
      self._next += 1
    self._next += 1
    self.holes[name] = hole
    return name

  def dollar_brace(self, match: re.Match[str]) -> str:
    """Returns the replacement of a `${<content>}` match of `_DOLLAR_BRACE`.

    Args:
      match: The match.

    Returns:
      A placeholder for its hole; the match's own text if the content holds a
      Python hole (the name it refers to is only known at run time) or names
      nothing (`${ }`, `${env:}`).
    """
    content = match.group(1).strip()
    if has_placeholder(content):
      return match.group()
    hole = self._dollar_hole(content)
    if hole is None:
      return match.group()
    name = self.placeholder(hole)
    if hole.source == python_values.ParamSource.WIDGET:
      self.dollar_keys[name] = hole.key
    return name

  def double_brace(self, match: re.Match[str]) -> str:
    """Returns the replacement of a `{{<p>}}` match of `_DOUBLE_BRACE`.

    Args:
      match: The match.

    Returns:
      A placeholder for `{widget:<p>}`; the match's own text if `<p>` is blank
      or holds a placeholder.
    """
    content = match.group(1).strip()
    if not content or has_placeholder(content):
      return match.group()
    return self.placeholder(_widget(content))

  def _dollar_hole(self, content: str) -> python_values.Hole | None:
    """Returns the hole of `${<content>}`, `content` stripped; None if blank."""
    prefix, separator, key = content.partition(":")
    source: str | None = None
    if separator and prefix.lower() == "env":
      source = python_values.ParamSource.ENV
    elif separator and prefix.lower() in _CONF_PREFIXES:
      source = python_values.ParamSource.CONF
    if source is not None:
      key = key.strip()
      return python_values.Hole(source, key) if key else None
    if not content:
      return None
    if content in self._conf_keys:
      return python_values.Hole(python_values.ParamSource.CONF, content)
    return _widget(content)

  def scan(self, text: str) -> str:
    """Returns `text` with the markers outside strings and comments replaced."""
    out: list[str] = []
    index = 0
    while index < len(text):
      end = _skipped_end(text, index)
      if end is not None:
        out.append(text[index:end])
        index = end
        continue
      replacement, end = self._marker(text, index)
      out.append(replacement)
      index = end
    return "".join(out)

  def _marker(self, text: str, index: int) -> tuple[str, int]:
    """Returns the replacement of the marker at `index` and its end.

    Not at a marker, the character itself is returned.

    Args:
      text: The text.
      index: A position outside strings and comments.
    """
    char = text[index]
    previous = text[index - 1] if index > 0 else ""
    after_name = previous.isalnum() or previous == "_"
    if not after_name and (call := _IDENTIFIER_CALL.match(text, index)):
      folded = self._identifier(text, call.end())
      if folded is not None:
        return folded
    is_marker_position = not after_name and (
        char == "$" or previous not in _NOT_BEFORE_MARKER
    )
    if char in ":$" and is_marker_position:
      name = _NAME.match(text, index + 1)
      if name and not has_placeholder(name.group()):
        return self.placeholder(_widget(name.group())), name.end()
    return char, index + 1

  def _identifier(self, text: str, index: int) -> tuple[str, int] | None:
    """Folds the argument of `IDENTIFIER(` that starts at `index`.

    Args:
      text: The text.
      index: The position after the `(`.

    Returns:
      The name the argument builds (with placeholders, then the newlines of the
      call, so lines do not move) and the end of the call; None if the argument
      is not literals, markers and names joined by `||`.
    """
    operands: list[str | python_values.Hole] = []
    position, expect_operand = index, True
    while True:
      while position < len(text) and text[position].isspace():
        position += 1
      if position >= len(text):
        return None
      if expect_operand:
        operand = _operand(text, position)
        if operand is None:
          return None
        value, position = operand
        operands.append(value)
        expect_operand = False
      elif text.startswith("||", position):
        position, expect_operand = position + 2, True
      elif text[position] == ")":
        break
      else:
        return None
    folded = _quoted_parts(
        "".join(
            part if isinstance(part, str) else self.placeholder(part)
            for part in operands
        )
    )
    end = position + 1
    return folded + "\n" * text.count("\n", index, end), end


def _operand(
    text: str, index: int
) -> tuple[str | python_values.Hole, int] | None:
  """Returns an `IDENTIFIER(...)` operand and its end, or None.

  Args:
    text: The text.
    index: Where the operand starts.

  Returns:
    The content of a string literal or a placeholder as text, a marker or a
    session variable name as a hole, with the operand's end; None for anything
    else, including a marker or name that runs into a placeholder.
  """
  char = text[index]
  if char in "'\"":
    end = _quoted_end(text, index)
    return _unquoted(text[index:end]), end
  if placeholder := _PLACEHOLDER.match(text, index):
    return placeholder.group(), placeholder.end()
  is_marker = char in ":$"
  name = _NAME.match(text, index + 1 if is_marker else index)
  if name is None or has_placeholder(name.group()):
    return None
  if is_marker:
    return _widget(name.group()), name.end()
  return (
      python_values.Hole(python_values.ParamSource.SQL_VAR, name.group()),
      name.end(),
  )


def _quoted_parts(name: str) -> str:
  """Returns a folded `IDENTIFIER(...)` name with its odd parts quoted.

  A `.`-separated part that is not a plain name, or is a keyword, is
  backtick-quoted; a part already in backticks is kept. A name with an empty
  part or a stray backtick is returned as it is, for the parser.

  Args:
    name: The folded name, maybe with placeholders.
  """
  parts: list[str] = []
  position = 0
  while True:
    if name.startswith("`", position):
      end = _quoted_end(name, position)
      if not name.endswith("`", 0, end) or end - position < 2:
        return name
      part = name[position:end]
    else:
      end = name.find(".", position)
      end = len(name) if end < 0 else end
      part = name[position:end]
      if not part or "`" in part:
        return name
      if not _NAME.fullmatch(part) or part.upper() in _KEYWORDS:
        part = "`" + part + "`"
    parts.append(part)
    if end == len(name):
      return ".".join(parts)
    if name[end] != ".":
      return name
    position = end + 1


def _skipped_end(text: str, index: int) -> int | None:
  """Returns the end of a string, quoted name or comment at `index`, or None."""
  if text.startswith("--", index):
    newline = text.find("\n", index)
    return len(text) if newline < 0 else newline
  if text.startswith("/*", index):
    close = text.find("*/", index + 2)
    return len(text) if close < 0 else close + 2
  if text[index] in "'\"`":
    return _quoted_end(text, index)
  return None


def _quoted_end(text: str, index: int) -> int:
  """Returns the end of the quoted text at `index` (or the end of `text`).

  A doubled quote stays inside; in `'...'` and `"..."` a backslash escapes the
  next character.

  Args:
    text: The text.
    index: The position of the opening quote.
  """
  quote = text[index]
  position = index + 1
  while position < len(text):
    char = text[position]
    if char == "\\" and quote != "`":
      position += 2
    elif char == quote and text.startswith(quote, position + 1):
      position += 2
    elif char == quote:
      return position + 1
    else:
      position += 1
  return len(text)


def _unquoted(literal: str) -> str:
  """Returns the content of a string literal, without quotes or escapes."""
  quote = literal[0]
  body = (
      literal[1:-1]
      if literal.endswith(quote) and len(literal) > 1
      else literal[1:]
  )
  body = body.replace(quote * 2, quote)
  return re.sub(r"\\(.)", r"\1", body)
