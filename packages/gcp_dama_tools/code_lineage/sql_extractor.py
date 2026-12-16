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

"""Finds the tables and paths that SQL statements read and write.

`extract_sql` replaces the holes of SQL text (a `%sql` cell, a SQL notebook, a
`.sql` file, a DBSQL query or `spark.sql` text) with placeholders (see
`sql_holes`), splits it into statements at the `;` tokens of sqlglot's
`databricks` tokenizer, so a `;` inside a string or a comment does not split,
and parses each statement on its own with the `databricks` dialect:

-   `SELECT ... FROM/JOIN` (and set operations) reads every table it names;
-   `INSERT INTO/OVERWRITE`, `MERGE INTO`, `COPY INTO`, `UPDATE`, `DELETE FROM`
    and `CREATE TABLE` (also `OR REPLACE` and `STREAMING`) write their target;
    `COPY INTO` reads its files as paths;
-   `INSERT OVERWRITE [LOCAL] DIRECTORY '<p>'` writes the path `<p>`, with the
    `format` of its `USING` clause;
-   `CREATE VIEW` gives a `view` whose `sources` are the tables it reads; its
    `view_type` is `temp`, `global_temp` or `persistent`; a `MATERIALIZED`
    view is a write with `materialized`;
-   `CREATE TABLE ... LOCATION '<p>'` records the location, and a `CREATE
    TABLE` without `AS` or `CLONE` is a `ddl` write (`LIKE` reads nothing);
-   DLT: `CREATE OR REFRESH` is read as `CREATE OR REPLACE`, `CREATE LIVE TABLE`
    (or `VIEW`) as `CREATE TABLE` with `dlt`, and `STREAM(t)` or `STREAM t` as
    a read of `t` with `streaming`;
-   a path qualified by a file format (``delta.`/mnt/x` ``) is a path with that
    `format`, and the table functions `read_files('<p>', format => '<f>')` and
    `cloud_files('<p>', '<f>')` read the path `<p>` (in `STREAM(...)` too);
-   a name that refers to a CTE in scope (single or chained) is never a
    table; inside a CTE's own definition the name is the table, unless the
    `WITH` is `RECURSIVE`;
-   admin and metadata statements (`GRANT`, `SHOW`, `DROP`, ...) are ignored,
    and `OPTIMIZE`, `VACUUM` and `ANALYZE` give no tables (`maintenance`);
-   `USE CATALOG c`, `USE [SCHEMA|DATABASE] s` and `USE c.s` give the
    statement's `session` changes; `SET k = v` gives a `conf` param,
    `DECLARE` and `SET VAR` give `sql_var` params, and `CREATE WIDGET` gives
    a `widget` param with its `DEFAULT` (see `_context_statement`);
-   a statement that does not tokenize, parse, or have a supported shape, or
    on which sqlglot fails internally (e.g. an `IndexError`), keeps its text
    and an `error`; the other statements are still extracted.

Table names keep their case; their parts are joined with `.`, and a part that
holds a `.` or a space is backtick-quoted. A one-part quoted name that looks
like a path (`/...` or `<scheme>:...`, maybe after holes) is a path read; a
bare name as the path of `read_files`/`cloud_files` is a session variable,
`{sql_var:v}`. Names, paths, locations, formats and statement texts get their
holes back.
"""

from collections.abc import Iterator, Mapping, Sequence, Set
import contextlib
import dataclasses
import enum
import functools
import logging
import re
import types
from typing import NamedTuple

import sqlglot
from sqlglot import expressions as exp
from sqlglot import tokens

from . import python_values
from . import sql_holes

_DIALECT = sqlglot.Dialect.get_or_raise("databricks")
# Longest error text kept on a failed statement.
_ERROR_LIMIT = 200
# Leading keywords that the classification looks at.
_KEYWORD_LIMIT = 6
# Statements that change metadata, grants or caches, not data.
_IGNORED_KEYWORDS = frozenset({
    "ADD",
    "ALTER",
    "CACHE",
    "CLEAR",
    "COMMENT",
    "DESC",
    "DESCRIBE",
    "DROP",
    "EXPLAIN",
    "FSCK",
    "GRANT",
    "LIST",
    "MSCK",
    "REFRESH",
    "RESET",
    "REVOKE",
    "SHOW",
    "TRUNCATE",
    "UNCACHE",
})
# Objects whose `CREATE` gives no table.
_IGNORED_CREATE_OBJECTS = frozenset(
    {"CATALOG", "DATABASE", "FUNCTION", "SCHEMA"}
)
_REMOVE_WIDGET = ("REMOVE", "WIDGET")
# Words between `CREATE` and the kind of object it creates.
_CREATE_MODIFIERS = frozenset({"GLOBAL", "OR", "REPLACE", "TEMP", "TEMPORARY"})
# The arg keys of a `WITH` clause: `with_` in current sqlglot, `with` before.
_WITH_KEYS = frozenset({"with_", "with"})
# Table maintenance: rewrites files of a table, but not its data.
_MAINTENANCE_KEYWORDS = frozenset({"ANALYZE", "OPTIMIZE", "VACUUM"})
# The session keys that `USE` sets.
CURRENT_CATALOG = "current_catalog"
CURRENT_DATABASE = "current_database"
# The schema that setting the catalog makes current.
DEFAULT_DATABASE = "default"
# The words after `USE` that name what the name is.
_USE_DATABASE_WORDS = frozenset({"DATABASE", "SCHEMA"})
_USE_CATALOG_WORD = "CATALOG"
# `SET VAR v = ...` / `SET VARIABLE v = ...`.
_VARIABLE_WORDS = frozenset({"VAR", "VARIABLE"})
# The qualifiers a SQL session variable may have: `session.v`,
# `system.session.v`, lower-cased.
_VARIABLE_QUALIFIERS = frozenset({(), ("session",), ("system", "session")})
# The widget types of `CREATE WIDGET <type> <name>`.
_WIDGET_TYPES = frozenset({"COMBOBOX", "DROPDOWN", "MULTISELECT", "TEXT"})
# A quoted one-part name that is a path: `/...` or `<scheme>:...`.
_PATH_NAME = re.compile(r"/|[A-Za-z][A-Za-z0-9+.-]*:")
# A token text that can be a name part.
_WORD = re.compile(r"[A-Za-z_]\w*")
# Token types that sqlglot already reads as names or literals.
_NAME_TOKEN_TYPES = frozenset({
    tokens.TokenType.IDENTIFIER,
    tokens.TokenType.NUMBER,
    tokens.TokenType.STRING,
    tokens.TokenType.VAR,
})
# Token types of a plain or quoted name part.
_NAME_PART_TYPES = frozenset(
    {tokens.TokenType.VAR, tokens.TokenType.IDENTIFIER}
)
# Spark file formats; one can qualify a path, as in ``delta.`/mnt/x` ``.
FILE_FORMATS = frozenset(
    {"avro", "csv", "delta", "json", "orc", "parquet", "text"}
)
# Table functions that read the path given as their first argument.
_PATH_FUNCTIONS = frozenset({"read_files", "cloud_files"})
# The DLT function `STREAM(t)`: a streaming read of `t`.
_STREAM = "STREAM"
# Tokens after which `STREAM <name>` is a streaming read.
_BEFORE_TABLE = frozenset(
    {tokens.TokenType.FROM, tokens.TokenType.JOIN, tokens.TokenType.COMMA}
)
# Text attrs that can hold placeholders.
_HOLE_ATTRS = frozenset({"format", "location"})


class SqlOp(enum.StrEnum):
  """What a statement does with a table or path."""

  READ = "read"
  WRITE = "write"
  VIEW = "view"


class SqlKind(enum.StrEnum):
  """What a table record names."""

  TABLE = "table"
  PATH = "path"


class StatementKind(enum.StrEnum):
  """The kind of a SQL statement."""

  SELECT = "select"
  INSERT = "insert"
  INSERT_DIRECTORY = "insert_directory"
  MERGE = "merge"
  UPDATE = "update"
  DELETE = "delete"
  CREATE_TABLE = "create_table"
  CREATE_VIEW = "create_view"
  COPY_INTO = "copy_into"
  USE = "use"
  SET = "set"
  DECLARE = "declare"
  CREATE_WIDGET = "create_widget"
  IGNORED = "ignored"
  MAINTENANCE = "maintenance"
  UNPARSED = "unparsed"


# Statements that write the table in their `this`, by sqlglot class.
_WRITE_STATEMENTS: Mapping[type[exp.Expression], StatementKind] = (
    types.MappingProxyType({
        exp.Insert: StatementKind.INSERT,
        exp.Merge: StatementKind.MERGE,
        exp.Update: StatementKind.UPDATE,
        exp.Delete: StatementKind.DELETE,
        exp.Copy: StatementKind.COPY_INTO,
    })
)


class SqlParamRole(enum.StrEnum):
  """What a statement does with a value source."""

  DEFINE = "define"
  SET = "set"


@dataclasses.dataclass(frozen=True)
class SqlTable:
  """A table or path that one statement reads, writes or defines as a view.

  Attributes:
    op: What the statement does with it.
    kind: Whether `name` is a table name or a path.
    name: The table name or path.
    attrs: Extra template attributes, when they apply: `streaming`,
      `materialized`, `location`, `ddl`, `view_type`, `dlt` and `format`. A
      read-only copy, left out of the hash.
    sources: For a view, the indexes in `SqlStatement.tables` of the tables it
      reads; they always come before the view.
  """

  op: SqlOp
  kind: SqlKind
  name: python_values.StrValue
  attrs: Mapping[str, object] = dataclasses.field(
      default_factory=dict, hash=False
  )
  sources: tuple[int, ...] = ()

  def __post_init__(self) -> None:
    object.__setattr__(self, "attrs", types.MappingProxyType(dict(self.attrs)))


@dataclasses.dataclass(frozen=True)
class SqlParam:
  """A value source that one statement defines or sets.

  Attributes:
    source: `conf` for `SET k = v`, `sql_var` for `DECLARE` and `SET VAR`,
      `widget` for `CREATE WIDGET`.
    key: The conf key, variable name or widget name.
    role: `define` for `DECLARE` and `CREATE WIDGET`, else `set`.
    value: The default or the value set: the text after `=` for `SET k = v`;
      else the text of a string or number literal, the hole of a parameter, or
      an `unknown:` hole of the expression. None if there is none.
  """

  source: python_values.ParamSource
  key: str
  role: SqlParamRole
  value: python_values.StrValue | None


@dataclasses.dataclass(frozen=True)
class SqlStatement:
  """One statement of SQL text and what it reads, writes and sets.

  Attributes:
    line_offset: The number of lines before the statement in the text.
    text: The statement's text, without the `;`.
    kind: The kind of statement; `unparsed` if it failed.
    tables: The tables and paths it reads, in source order, then the one it
      writes or defines.
    error: Why the statement could not be extracted, or None.
    session: The `current_catalog` and `current_database` that a `USE` sets. A
      read-only copy, left out of the hash.
    params: The value sources that it defines or sets.
  """

  line_offset: int
  text: python_values.StrValue
  kind: StatementKind
  tables: tuple[SqlTable, ...] = ()
  error: str | None = None
  session: Mapping[str, python_values.StrValue] = dataclasses.field(
      default_factory=dict, hash=False
  )
  params: tuple[SqlParam, ...] = ()

  def __post_init__(self) -> None:
    object.__setattr__(
        self, "session", types.MappingProxyType(dict(self.session))
    )

  @property
  def is_ignored(self) -> bool:
    """Whether this is an admin or maintenance statement: no tables."""
    return self.kind in (StatementKind.IGNORED, StatementKind.MAINTENANCE)


class _Chunk(NamedTuple):
  """The source span of one statement, its line offset, and its tokens."""

  start: int
  end: int
  line_offset: int
  statement_tokens: tuple[tokens.Token, ...]
  error: str | None = None


def extract_sql(
    sql: python_values.StrValue,
    *,
    source: sql_holes.SqlSource = sql_holes.SqlSource.NOTEBOOK,
    conf_keys: Set[str] = frozenset(),
) -> tuple[SqlStatement, ...]:
  """Extracts the tables and paths that each statement of `sql` uses.

  Args:
    sql: The SQL text, maybe with Python holes.
    source: Where the text comes from; see `sql_holes.substitute`.
    conf_keys: The Spark conf keys set before the text.

  Returns:
    The statements in text order, with their holes back; blank or
    comment-only text gives `()`. A `SET k = v` makes a later unprefixed
    `${k}` of the same text a `conf:k` hole.
  """
  substituted = sql_holes.substitute(sql, source=source, conf_keys=conf_keys)
  text = substituted.text
  keys_set = set(conf_keys)
  statements: list[SqlStatement] = []
  for chunk in _split(text):
    holes = substituted.promoted(keys_set)
    statement = _restored(_statement(text, chunk), holes)
    statements.append(statement)
    keys_set.update(
        param.key
        for param in statement.params
        if param.source == python_values.ParamSource.CONF
        and param.role == SqlParamRole.SET
    )
  return tuple(statements)


def _restored(
    statement: SqlStatement, holes: Mapping[str, python_values.Hole]
) -> SqlStatement:
  """Returns `statement` with its placeholders back as their holes.

  Text attrs become patterns even without holes, so their literal braces are
  always doubled.

  Args:
    statement: A statement extracted from text with placeholders.
    holes: The hole of each placeholder.
  """
  tables = tuple(
      dataclasses.replace(
          table,
          name=_restored_value(table.name, holes),
          attrs=_restored_attrs(table.attrs, holes),
      )
      for table in statement.tables
  )
  session = {
      key: _restored_value(value, holes)
      for key, value in statement.session.items()
  }
  params = tuple(
      dataclasses.replace(param, value=_restored_param_value(param, holes))
      for param in statement.params
  )
  text = _restored_value(statement.text, holes)
  return dataclasses.replace(
      statement, text=text, tables=tables, session=session, params=params
  )


def _restored_value(
    value: python_values.StrValue, holes: Mapping[str, python_values.Hole]
) -> python_values.StrValue:
  """Returns a literal value with its placeholders back as their holes."""
  text = value.literal_text
  return value if text is None else sql_holes.restore(text, holes)


def _restored_param_value(
    param: SqlParam, holes: Mapping[str, python_values.Hole]
) -> python_values.StrValue | None:
  """Returns a param's value with its holes back; see `_expression_value`.

  The expression of an `unknown:` hole gets its holes back as their patterns.

  Args:
    param: A param extracted from text with placeholders.
    holes: The hole of each placeholder.
  """
  match param.value:
    case python_values.StrValue(
        parts=(python_values.Hole(source="unknown", key=expression),)
    ):
      return python_values.unknown_text(
          sql_holes.restore(expression, holes).pattern
      )
    case python_values.StrValue() as value:
      return _restored_value(value, holes)
  return None


def _restored_attrs(
    attrs: Mapping[str, object], holes: Mapping[str, python_values.Hole]
) -> dict[str, object]:
  """Returns `attrs` with the placeholders of text attrs back, as patterns."""
  restored = dict(attrs)
  for key in _HOLE_ATTRS & restored.keys():
    value = restored[key]
    if isinstance(value, str):
      restored[key] = sql_holes.restore(value, holes).pattern
  return restored


def _split(text: str) -> Iterator[_Chunk]:
  """Yields the chunks of `_spans` with their line offsets set."""
  line_offset, counted_to = 0, 0
  for chunk in _spans(text):
    line_offset += text.count("\n", counted_to, chunk.start)
    counted_to = chunk.start
    yield chunk._replace(line_offset=line_offset)


def _spans(text: str) -> Iterator[_Chunk]:
  """Yields each statement's chunk, split at `;` tokens, with line offset 0.

  A tokenizer error (e.g. an unterminated string) makes the rest of the text,
  from the end of the last complete statement, one failed chunk without tokens.

  Args:
    text: The SQL text.
  """
  tokenizer = _DIALECT.tokenizer_class(dialect=_DIALECT)
  error: str | None = None
  try:
    token_list = tokenizer.tokenize(text)
  except sqlglot.TokenError as err:
    token_list, error = tokenizer.tokens, _error_text(err)
  current: list[tokens.Token] = []
  rest_start = 0
  for token in token_list:
    if token.token_type != tokens.TokenType.SEMICOLON:
      current.append(token)
      continue
    if current:
      yield _Chunk(current[0].start, current[-1].end + 1, 0, tuple(current))
    current, rest_start = [], token.end + 1
  if error is not None:
    rest = text[rest_start:]
    start = rest_start + len(rest) - len(rest.lstrip())
    yield _Chunk(start, len(text.rstrip()), 0, (), error)
  elif current:
    yield _Chunk(current[0].start, current[-1].end + 1, 0, tuple(current))


def _statement(text: str, chunk: _Chunk) -> SqlStatement:
  """Classifies, parses and extracts the statement in `chunk` of `text`."""
  value = python_values.StrValue((text[chunk.start : chunk.end],))
  line_offset = chunk.line_offset
  if chunk.error is not None:
    return _failed(line_offset, value, chunk.error)
  context = _context_statement(text, chunk.statement_tokens)
  if isinstance(context, str):
    return _failed(line_offset, value, context)
  if context is not None:
    kind, session, params = context
    return SqlStatement(
        line_offset, value, kind, session=session, params=params
    )
  leading = chunk.statement_tokens[:_KEYWORD_LIMIT]
  keywords = [token.text.upper() for token in leading]
  kind = _classify(keywords)
  if kind is not None:
    return SqlStatement(line_offset, value, kind)
  normalized, target_attrs = _normalized(chunk.statement_tokens)
  tree = _parse(normalized, text)
  if isinstance(tree, str):
    return _failed(line_offset, value, tree)
  try:
    extracted = _extract(tree, target_attrs)
  # sqlglot's tree accessors can fail on trees it built from odd input.
  except Exception as err:  # pylint: disable=broad-exception-caught
    return _failed(line_offset, value, _internal_error_text(err))
  if isinstance(extracted, str):
    return _failed(line_offset, value, extracted)
  kind, tables = extracted
  return SqlStatement(line_offset, value, kind, tables)


def _failed(
    line_offset: int, text: python_values.StrValue, error: str
) -> SqlStatement:
  """Returns a statement that could not be extracted."""
  return SqlStatement(line_offset, text, StatementKind.UNPARSED, error=error)


class _Context(NamedTuple):
  """What a `USE`, `SET`, `DECLARE` or `CREATE WIDGET` statement sets."""

  kind: StatementKind
  session: Mapping[str, python_values.StrValue] = types.MappingProxyType({})
  params: tuple[SqlParam, ...] = ()


def _context_statement(
    text: str, statement_tokens: Sequence[tokens.Token]
) -> _Context | str | None:
  """Reads a `USE`, `SET`, `DECLARE` or `CREATE WIDGET` statement.

  sqlglot reads these differently from Databricks, so keyword rules over the
  tokens read them:

  -   `USE CATALOG c` sets `current_catalog`, and resets `current_database`
      to `default` as Databricks does; `USE [SCHEMA|DATABASE] s` sets
      `current_database`, and a two-part `c.s` sets both;
  -   `SET VAR|VARIABLE v = expr` sets the `sql_var` param `v` (also
      `(a, b) = expr`, and several assignments joined by `,`);
  -   `SET k = v` sets the `conf` param `k` to the text after `=`; a `SET`
      without `=` (`SET`, `SET k`, `SET TIME ZONE ...`) is ignored;
  -   `DECLARE [OR REPLACE] [VAR|VARIABLE] v [type] [DEFAULT|= expr]` defines
      the `sql_var` param `v`;
  -   `CREATE WIDGET <type> <name> [DEFAULT 'v'] [CHOICES ...]` defines a
      `widget` param.

  Args:
    text: The whole SQL text, with placeholders.
    statement_tokens: The statement's tokens.

  Returns:
    What the statement sets; why it is not supported (a malformed statement,
    or a param name with a hole); None for any other statement.
  """
  first, second = _word(statement_tokens, 0), _word(statement_tokens, 1)
  params: tuple[SqlParam, ...] | None
  if first == "USE":
    session = _use_session(statement_tokens[1:])
    if session is None:
      return "unsupported statement"
    return _Context(StatementKind.USE, session=session)
  if first == "SET" and _is_variable_keyword(statement_tokens, 1):
    kind, params = StatementKind.SET, _set_variables(text, statement_tokens[2:])
  elif first == "SET":
    return _set_conf(text, statement_tokens)
  elif first == "DECLARE":
    kind, params = StatementKind.DECLARE, _declare(text, statement_tokens[1:])
  elif (first, second) == ("CREATE", "WIDGET"):
    kind = StatementKind.CREATE_WIDGET
    params = _create_widget(text, statement_tokens[2:])
  else:
    return None
  if params is None:
    return "unsupported statement"
  return _Context(kind, params=params)


def _use_session(
    statement_tokens: Sequence[tokens.Token],
) -> dict[str, python_values.StrValue] | None:
  """Returns what `USE` sets, from the tokens after it; None if malformed.

  `CATALOG`, `SCHEMA` or `DATABASE` is a name, not a keyword, when quoted or
  followed by `.` (`USE catalog.s`).

  Args:
    statement_tokens: The tokens after `USE`.
  """
  word = _word(statement_tokens, 0)
  if _is_type(statement_tokens, 1, tokens.TokenType.DOT):
    word = ""
  is_catalog = word == _USE_CATALOG_WORD
  if is_catalog or word in _USE_DATABASE_WORDS:
    statement_tokens = statement_tokens[1:]
  parts = [
      python_values.StrValue((part,))
      for part in _name_parts(statement_tokens) or ()
  ]
  match parts:
    case [catalog] if is_catalog:
      # Databricks: setting the catalog resets the current schema to
      # `default`.
      default = python_values.StrValue((DEFAULT_DATABASE,))
      return {CURRENT_CATALOG: catalog, CURRENT_DATABASE: default}
    case [database] if not is_catalog:
      return {CURRENT_DATABASE: database}
    case [catalog, database] if not is_catalog:
      return {CURRENT_CATALOG: catalog, CURRENT_DATABASE: database}
  return None


def _is_variable_keyword(
    statement_tokens: Sequence[tokens.Token], index: int
) -> bool:
  """Returns whether the token at `index` is the keyword `VAR`/`VARIABLE`.

  It is a name instead when quoted, last, or followed by `=`, `.` or
  `DEFAULT` (`SET var = 1`, `DECLARE var = 'a'`).

  Args:
    statement_tokens: The tokens.
    index: The token's position.
  """
  following = index + 1
  return (
      _word(statement_tokens, index) in _VARIABLE_WORDS
      and following < len(statement_tokens)
      and not _is_type(statement_tokens, following, tokens.TokenType.EQ)
      and not _is_type(statement_tokens, following, tokens.TokenType.DOT)
      and _word(statement_tokens, following) != "DEFAULT"
  )


def _set_conf(
    text: str, statement_tokens: Sequence[tokens.Token]
) -> _Context | str:
  """Reads `SET k = v`; the value is the trimmed text after `=`.

  The key is the conf key that `k` names; see `sql_holes.conf_key`.

  Args:
    text: The whole SQL text, with placeholders.
    statement_tokens: The statement's tokens, `SET` first.

  Returns:
    A `set` context with the `conf` param; an `ignored` context for a `SET`
    without `k = v`; `"unsupported statement"` for a key that is not plain.
  """
  equals = _first_index(statement_tokens, tokens.TokenType.EQ)
  if equals is None or equals < 2 or equals == len(statement_tokens) - 1:
    return _Context(StatementKind.IGNORED)
  key = sql_holes.conf_key(_source_text(text, statement_tokens[1:equals]))
  value = _source_text(text, statement_tokens[equals + 1 :])
  param = _param(
      python_values.ParamSource.CONF,
      key,
      SqlParamRole.SET,
      python_values.StrValue((value,)),
  )
  if param is None:
    return "unsupported statement"
  return _Context(StatementKind.SET, params=(param,))


def _set_variables(
    text: str, statement_tokens: Sequence[tokens.Token]
) -> tuple[SqlParam, ...] | None:
  """Reads the assignments after `SET VAR`; None if one is malformed."""
  params: list[SqlParam] = []
  for assignment in _split_at_commas(statement_tokens):
    equals = _first_index(assignment, tokens.TokenType.EQ)
    if equals is None:
      return None
    names = _assigned_names(assignment[:equals])
    value = _expression_value(text, assignment[equals + 1 :])
    if names is None or value is None:
      return None
    for name in names:
      param = _param(
          python_values.ParamSource.SQL_VAR, name, SqlParamRole.SET, value
      )
      if param is None:
        return None
      params.append(param)
  return tuple(params) or None


def _assigned_names(
    statement_tokens: Sequence[tokens.Token],
) -> list[str] | None:
  """Returns the variables of `v` or `(a, b, ...)`; None for anything else.

  Each variable may be qualified; see `_variable_name`.

  Args:
    statement_tokens: The tokens before `=`.
  """
  is_tuple = (
      len(statement_tokens) >= 3
      and statement_tokens[0].token_type == tokens.TokenType.L_PAREN
      and statement_tokens[-1].token_type == tokens.TokenType.R_PAREN
  )
  if not is_tuple:
    name = _variable_name(statement_tokens)
    return None if name is None else [name]
  names: list[str] = []
  for item in _split_at_commas(statement_tokens[1:-1]):
    name = _variable_name(item)
    if name is None:
      return None
    names.append(name)
  return names


def _variable_name(statement_tokens: Sequence[tokens.Token]) -> str | None:
  """Returns `v` of `v`, `session.v` or `system.session.v`; else None."""
  parts = _name_parts(statement_tokens)
  if parts is None:
    return None
  *qualifier, name = parts
  if tuple(part.lower() for part in qualifier) not in _VARIABLE_QUALIFIERS:
    return None
  return name


def _declare(
    text: str, statement_tokens: Sequence[tokens.Token]
) -> tuple[SqlParam, ...] | None:
  """Reads the tokens after `DECLARE`; None if malformed.

  A bare `DEFAULT` or `=` (no expression after it) is malformed.

  Args:
    text: The whole SQL text, with placeholders.
    statement_tokens: The tokens after `DECLARE`.

  Returns:
    The `sql_var` definition, or None.
  """
  head = (_word(statement_tokens, 0), _word(statement_tokens, 1))
  index = 2 if head == ("OR", "REPLACE") else 0
  if _is_variable_keyword(statement_tokens, index):
    index += 1
  end = index + 1
  while _is_type(statement_tokens, end, tokens.TokenType.DOT):
    end += 2
  rest = statement_tokens[end:]
  default = _default_index(rest)
  value: python_values.StrValue | None = None
  if default is not None:
    value = _expression_value(text, rest[default + 1 :])
    if value is None:
      return None
  param = _param(
      python_values.ParamSource.SQL_VAR,
      _variable_name(statement_tokens[index:end]),
      SqlParamRole.DEFINE,
      value,
  )
  return None if param is None else (param,)


def _create_widget(
    text: str, statement_tokens: Sequence[tokens.Token]
) -> tuple[SqlParam, ...] | None:
  """Reads the tokens after `CREATE WIDGET`; None if malformed.

  The default is the literal right after a `DEFAULT` that follows the name;
  only a `CHOICES ...` clause may follow. A bare `DEFAULT`, or any other token
  after the name or default, is malformed.

  Args:
    text: The whole SQL text, with placeholders.
    statement_tokens: The tokens after `CREATE WIDGET`.

  Returns:
    The `widget` definition, or None.
  """
  if len(statement_tokens) < 2:
    return None
  if _word(statement_tokens, 0) not in _WIDGET_TYPES:
    return None
  value: python_values.StrValue | None = None
  rest = 2
  if _word(statement_tokens, rest) == "DEFAULT":
    value = _expression_value(text, statement_tokens[3:4])
    if value is None:
      return None
    rest = 4
  is_choices = _word(statement_tokens, rest) == "CHOICES"
  if rest < len(statement_tokens) and not is_choices:
    return None
  param = _param(
      python_values.ParamSource.WIDGET,
      _name_text(statement_tokens[1]),
      SqlParamRole.DEFINE,
      value,
  )
  return None if param is None else (param,)


def _param(
    source: python_values.ParamSource,
    key: str | None,
    role: SqlParamRole,
    value: python_values.StrValue | None,
) -> SqlParam | None:
  """Returns a param; None if `key` is missing or not a plain key.

  A key is not plain if it is blank, has a placeholder, a brace or whitespace.

  Args:
    source: The param source.
    key: The param key.
    role: What the statement does with it.
    value: Its default or value.
  """
  if not key or sql_holes.has_placeholder(key):
    return None
  if any(char in "{}" or char.isspace() for char in key):
    return None
  return SqlParam(source, key, role, value)


def _expression_value(
    text: str, statement_tokens: Sequence[tokens.Token]
) -> python_values.StrValue | None:
  """Returns the value of an expression; None if there are no tokens.

  A string or number literal gives its text, and a parameter (a placeholder)
  gives its hole; any other expression gives an `unknown:` hole of its text,
  which `_restored_param_value` finishes.

  Args:
    text: The whole SQL text, with placeholders.
    statement_tokens: The expression's tokens.
  """
  if not statement_tokens:
    return None
  if len(statement_tokens) == 1:
    token = statement_tokens[0]
    is_literal = token.token_type in (
        tokens.TokenType.STRING,
        tokens.TokenType.NUMBER,
    )
    is_parameter = sql_holes.has_placeholder(token.text) and not (
        sql_holes.strip_leading_placeholders(token.text)
    )
    if is_literal or is_parameter:
      return python_values.StrValue((token.text,))
  expression = _source_text(text, statement_tokens)
  return python_values.StrValue((python_values.Hole("unknown", expression),))


def _name_parts(statement_tokens: Sequence[tokens.Token]) -> list[str] | None:
  """Returns the parts of a dotted name that is all of the tokens, or None."""
  parts: list[str] = []
  for index, token in enumerate(statement_tokens):
    if index % 2:
      if token.token_type != tokens.TokenType.DOT:
        return None
      continue
    part = _name_text(token)
    if part is None:
      return None
    parts.append(part)
  return parts if parts and len(statement_tokens) % 2 else None


def _name_text(token: tokens.Token) -> str | None:
  """Returns the text of a plain (even a keyword) or quoted name, or None."""
  is_quoted = token.token_type == tokens.TokenType.IDENTIFIER
  is_word = token.token_type != tokens.TokenType.STRING and bool(
      _WORD.fullmatch(token.text)
  )
  if (is_quoted or is_word) and token.text.strip():
    return token.text
  return None


def _split_at_commas(
    statement_tokens: Sequence[tokens.Token],
) -> list[Sequence[tokens.Token]]:
  """Returns the token runs between the commas outside parentheses."""
  runs: list[Sequence[tokens.Token]] = []
  depth = start = 0
  for index, token in enumerate(statement_tokens):
    if token.token_type == tokens.TokenType.L_PAREN:
      depth += 1
    elif token.token_type == tokens.TokenType.R_PAREN:
      depth -= 1
    elif token.token_type == tokens.TokenType.COMMA and not depth:
      runs.append(statement_tokens[start:index])
      start = index + 1
  runs.append(statement_tokens[start:])
  return runs


def _first_index(
    statement_tokens: Sequence[tokens.Token], token_type: tokens.TokenType
) -> int | None:
  """Returns the position of the first token of `token_type`, or None."""
  return next(
      (
          index
          for index, token in enumerate(statement_tokens)
          if token.token_type == token_type
      ),
      None,
  )


def _default_index(statement_tokens: Sequence[tokens.Token]) -> int | None:
  """Returns the position of the first `DEFAULT` or `=` token, or None."""
  return next(
      (
          index
          for index, token in enumerate(statement_tokens)
          if token.token_type == tokens.TokenType.EQ
          or token.text.upper() == "DEFAULT"
      ),
      None,
  )


def _source_text(text: str, statement_tokens: Sequence[tokens.Token]) -> str:
  """Returns the source text that `statement_tokens` span, stripped."""
  return text[statement_tokens[0].start : statement_tokens[-1].end + 1].strip()


def _classify(keywords: Sequence[str]) -> StatementKind | None:
  """Returns `ignored` or `maintenance` by leading keywords, else None."""
  first = keywords[0]
  if first in _MAINTENANCE_KEYWORDS:
    return StatementKind.MAINTENANCE
  if first in _IGNORED_KEYWORDS or tuple(keywords[:2]) == _REMOVE_WIDGET:
    return StatementKind.IGNORED
  if first == "CREATE":
    created = (k for k in keywords[1:] if k not in _CREATE_MODIFIERS)
    if next(created, "") in _IGNORED_CREATE_OBJECTS:
      return StatementKind.IGNORED
  return None


def _parse(
    statement_tokens: Sequence[tokens.Token], text: str
) -> exp.Expression | str:
  """Returns a statement parsed from its tokens, or why it cannot be parsed.

  Args:
    statement_tokens: The statement's tokens, without `;`, as `_normalized`
      returns them.
    text: The whole SQL text, which error messages quote.
  """
  parser = _DIALECT.parser(error_level=sqlglot.ErrorLevel.RAISE)
  try:
    with _quiet_sqlglot():
      trees = parser.parse(list(statement_tokens), text)
  except (sqlglot.ParseError, sqlglot.TokenError) as err:
    return _error_text(err)
  except RecursionError:
    return "SQL is nested too deeply"
  # sqlglot raises more than its own errors on some input (e.g. `IndexError`
  # for `map(a)`); one bad statement must not stop the rest.
  except Exception as err:  # pylint: disable=broad-exception-caught
    return _internal_error_text(err)
  tree = trees[0] if len(trees) == 1 else None
  return "unsupported statement" if tree is None else tree


def _normalized(
    statement_tokens: Sequence[tokens.Token],
) -> tuple[list[tokens.Token], dict[str, object]]:
  """Returns a statement's tokens rewritten for sqlglot, and target attrs.

  -   A keyword after `.` is a name part (`t2_1.in`, `db.select`).
  -   `CREATE OR REFRESH` is `CREATE OR REPLACE`, and a `LIVE` before `TABLE`
      or `VIEW` is dropped, which gives the target `dlt`.
  -   `STREAM <name>` after `FROM`, `JOIN` or `,` is `STREAM(<name>)`.
  -   `INSERT OVERWRITE [LOCAL] DIRECTORY '<p>'` loses its `USING <format>`
      (which gives the target `format`) and `OPTIONS (...)`.

  Args:
    statement_tokens: The statement's tokens, without `;`.
  """
  fixed = _names_after_dots(statement_tokens)
  attrs: dict[str, object] = {}
  if _word(fixed, 0) == "CREATE":
    fixed, is_dlt = _dlt_create(fixed)
    if is_dlt:
      attrs["dlt"] = True
  fixed = _stream_calls(fixed)
  fixed, file_format = _directory_format(fixed)
  if file_format is not None:
    attrs["format"] = file_format
  return fixed, attrs


def _word(statement_tokens: Sequence[tokens.Token], index: int) -> str:
  """Returns the upper-cased text of an unquoted token, else `""`.

  `""` past the end and for a backtick-quoted name, which is never a keyword.

  Args:
    statement_tokens: The tokens.
    index: The token's position.
  """
  if index >= len(statement_tokens):
    return ""
  token = statement_tokens[index]
  if token.token_type == tokens.TokenType.IDENTIFIER:
    return ""
  return token.text.upper()


def _retyped(
    token: tokens.Token, token_type: tokens.TokenType, text: str
) -> tokens.Token:
  """Returns a token of `token_type` and `text` at the place of `token`."""
  return tokens.Token(
      token_type, text, token.line, token.col, token.start, token.end
  )


def _names_after_dots(
    statement_tokens: Sequence[tokens.Token],
) -> list[tokens.Token]:
  """Returns the tokens with each keyword after a `.` read as a name.

  Spark accepts a keyword as a part of a qualified name (`t2_1.in`,
  `db.select`); sqlglot does not.

  Args:
    statement_tokens: The statement's tokens.
  """
  fixed = list(statement_tokens)
  for index in range(1, len(fixed)):
    token = fixed[index]
    is_keyword = token.token_type not in _NAME_TOKEN_TYPES
    is_after_dot = fixed[index - 1].token_type == tokens.TokenType.DOT
    if is_after_dot and is_keyword and _WORD.fullmatch(token.text):
      fixed[index] = tokens.Token(
          tokens.TokenType.VAR,
          token.text,
          token.line,
          token.col,
          token.start,
          token.end,
          token.comments,
      )
  return fixed


def _dlt_create(
    statement_tokens: Sequence[tokens.Token],
) -> tuple[list[tokens.Token], bool]:
  """Rewrites the DLT forms of a `CREATE` head; see `_normalized`.

  Args:
    statement_tokens: The tokens of a `CREATE` statement.

  Returns:
    The tokens, and whether the head had `LIVE`.
  """
  kinds = (tokens.TokenType.TABLE, tokens.TokenType.VIEW)
  head_end = next(
      (i for i, t in enumerate(statement_tokens) if t.token_type in kinds),
      len(statement_tokens),
  )
  fixed: list[tokens.Token] = []
  is_dlt = False
  for index, token in enumerate(statement_tokens):
    word = token.text.upper()
    if index < head_end and word == "LIVE":
      is_dlt = True
    elif index < head_end and word == "REFRESH":
      fixed.append(_retyped(token, tokens.TokenType.REPLACE, "REPLACE"))
    else:
      fixed.append(token)
  return fixed, is_dlt


def _stream_calls(
    statement_tokens: Sequence[tokens.Token],
) -> list[tokens.Token]:
  """Returns the tokens with `STREAM <name>` as `STREAM(<name>)`.

  A table function call after `STREAM` (`STREAM read_files(...)`) is wrapped
  whole, with its arguments. A `STREAM` after `FROM`, `JOIN` or `,` is a name
  token, so that sqlglot (whose `databricks` dialect has a `STREAM` keyword)
  parses `STREAM(...)` as a table function.

  Args:
    statement_tokens: The statement's tokens.
  """
  fixed: list[tokens.Token] = []
  index = 0
  while index < len(statement_tokens):
    token = statement_tokens[index]
    fixed.append(token)
    index += 1
    is_stream = token.text.upper() == _STREAM and len(fixed) >= 2
    if not is_stream or fixed[-2].token_type not in _BEFORE_TABLE:
      continue
    fixed[-1] = _retyped(token, tokens.TokenType.VAR, token.text)
    end = _dotted_name_end(statement_tokens, index)
    if end == index:
      continue
    if _is_type(statement_tokens, end, tokens.TokenType.L_PAREN):
      end = _parenthesized_end(statement_tokens, end)
    wrapped = statement_tokens[index:end]
    fixed += [
        _retyped(wrapped[0], tokens.TokenType.L_PAREN, "("),
        *wrapped,
        _retyped(wrapped[-1], tokens.TokenType.R_PAREN, ")"),
    ]
    index = end
  return fixed


def _dotted_name_end(
    statement_tokens: Sequence[tokens.Token], start: int
) -> int:
  """Returns the end of the dotted name at `start`, or `start` if none."""
  end = start
  while _is_name_part(statement_tokens, end):
    end += 1
    if not _is_type(statement_tokens, end, tokens.TokenType.DOT):
      break
    if not _is_name_part(statement_tokens, end + 1):
      break
    end += 1
  return end


def _is_name_part(statement_tokens: Sequence[tokens.Token], index: int) -> bool:
  """Returns whether the token at `index` is a plain or quoted name."""
  if index >= len(statement_tokens):
    return False
  return statement_tokens[index].token_type in _NAME_PART_TYPES


def _is_type(
    statement_tokens: Sequence[tokens.Token],
    index: int,
    token_type: tokens.TokenType,
) -> bool:
  """Returns whether there is a token of `token_type` at `index`."""
  if index >= len(statement_tokens):
    return False
  return statement_tokens[index].token_type == token_type


def _parenthesized_end(
    statement_tokens: Sequence[tokens.Token], start: int
) -> int:
  """Returns the end of the parenthesized tokens whose `(` is at `start`.

  Args:
    statement_tokens: The statement's tokens.
    start: The position of a `(` token.

  Returns:
    The position after the matching `)`, or the end of the tokens.
  """
  depth = 0
  end = start
  while end < len(statement_tokens):
    token_type = statement_tokens[end].token_type
    end += 1
    if token_type == tokens.TokenType.L_PAREN:
      depth += 1
    elif token_type == tokens.TokenType.R_PAREN:
      depth -= 1
      if not depth:
        break
  return end


def _directory_format(
    statement_tokens: Sequence[tokens.Token],
) -> tuple[list[tokens.Token], str | None]:
  """Drops `USING <format>` and `OPTIONS (...)` after a directory path.

  The path is a string or a placeholder (`DIRECTORY :p`).

  Args:
    statement_tokens: The statement's tokens.

  Returns:
    The tokens, and the format of `INSERT OVERWRITE [LOCAL] DIRECTORY '<p>'
    USING <format>`, or None.
  """
  fixed = list(statement_tokens)
  if [_word(fixed, 0), _word(fixed, 1)] != ["INSERT", "OVERWRITE"]:
    return fixed, None
  index = 3 if _word(fixed, 2) == "LOCAL" else 2
  is_path = index + 1 < len(fixed) and (
      fixed[index + 1].token_type == tokens.TokenType.STRING
      or sql_holes.has_placeholder(fixed[index + 1].text)
  )
  if _word(fixed, index) != "DIRECTORY" or not is_path:
    return fixed, None
  start = end = index + 2
  file_format: str | None = None
  if _word(fixed, end) == "USING" and end + 1 < len(fixed):
    file_format = fixed[end + 1].text.lower()
    end += 2
  is_options = _word(fixed, end) == "OPTIONS" and _is_type(
      fixed, end + 1, tokens.TokenType.L_PAREN
  )
  if is_options:
    end = _parenthesized_end(fixed, end + 1)
  return [*fixed[:start], *fixed[end:]], file_format


@contextlib.contextmanager
def _quiet_sqlglot() -> Iterator[None]:
  """Hides sqlglot's warnings (e.g. a fallback to `Command`) while active."""
  logger = logging.getLogger("sqlglot")
  level = logger.level
  logger.setLevel(logging.ERROR)
  try:
    yield
  finally:
    logger.setLevel(level)


def _error_text(err: Exception) -> str:
  """Returns the first line of an error, cut to `_ERROR_LIMIT` characters."""
  lines = str(err).splitlines()
  return (lines[0] if lines else type(err).__name__)[:_ERROR_LIMIT]


def _internal_error_text(err: Exception) -> str:
  """Returns `<type>: <first line>` of a non-sqlglot error, cut to the limit.

  Args:
    err: An unexpected error from sqlglot; with an empty message, the text is
      just its type name.
  """
  first_line = next(iter(str(err).splitlines()), "")
  name = type(err).__name__
  return (f"{name}: {first_line}" if first_line else name)[:_ERROR_LIMIT]


def _extract(
    tree: exp.Expression, target_attrs: Mapping[str, object]
) -> tuple[StatementKind, tuple[SqlTable, ...]] | str:
  """Returns a parsed statement's kind and tables, or why it is unsupported.

  Args:
    tree: The parsed statement.
    target_attrs: Attrs for the table it writes, from `_normalized`.
  """
  if isinstance(tree, exp.Insert) and isinstance(tree.this, exp.Directory):
    return _directory_insert(tree, tree.this, target_attrs)
  attrs: dict[str, object] = {}
  op = SqlOp.WRITE
  kind = _WRITE_STATEMENTS.get(type(tree))
  if kind is not None:
    target = tree.this
  elif isinstance(tree, exp.Create) and tree.kind in ("TABLE", "VIEW"):
    target = tree.this
    kind, op, attrs = _create(tree)
  elif isinstance(tree, exp.Query):
    kind, target = StatementKind.SELECT, None
  else:
    return "unsupported statement"
  if isinstance(target, exp.Schema):
    target = target.this
  if target is not None and not isinstance(target, exp.Table):
    return "unsupported statement"
  reads = tuple(_reads(tree, target))
  if target is None:
    return kind, reads
  ref = _table_ref(target)
  if ref is None:
    return "unsupported statement"
  sources = tuple(range(len(reads))) if op == SqlOp.VIEW else ()
  written_attrs = {**ref.attrs, **attrs, **target_attrs}
  written = SqlTable(op, ref.kind, ref.name, written_attrs, sources)
  return kind, (*reads, written)


def _directory_insert(
    tree: exp.Insert,
    directory: exp.Directory,
    target_attrs: Mapping[str, object],
) -> tuple[StatementKind, tuple[SqlTable, ...]] | str:
  """Returns the reads and the path write of `INSERT OVERWRITE DIRECTORY`.

  The path is a string or a placeholder (`DIRECTORY :p`).

  Args:
    tree: The statement.
    directory: Its target directory.
    target_attrs: Attrs for the path it writes, from `_normalized`.
  """
  path = directory.this
  is_path = isinstance(path, exp.Literal) or (
      isinstance(path, exp.Var) and sql_holes.has_placeholder(path.name)
  )
  if not is_path or not path.name.strip():
    return "unsupported statement"
  name = python_values.StrValue((path.name,))
  written = SqlTable(SqlOp.WRITE, SqlKind.PATH, name, target_attrs)
  return StatementKind.INSERT_DIRECTORY, (*_reads(tree, None), written)


def _create(
    tree: exp.Create,
) -> tuple[StatementKind, SqlOp, dict[str, object]]:
  """Returns the kind, op and attrs of a `CREATE TABLE` or `CREATE VIEW`."""
  properties = tree.args.get("properties")
  found = properties.expressions if properties is not None else []
  attrs: dict[str, object] = {}
  if any(isinstance(p, exp.StreamingTableProperty) for p in found):
    attrs["streaming"] = True
  for prop in found:
    if isinstance(prop, exp.LocationProperty):
      attrs["location"] = prop.this.name
  if tree.kind == "TABLE":
    if tree.expression is None and tree.args.get("clone") is None:
      attrs["ddl"] = True
    return StatementKind.CREATE_TABLE, SqlOp.WRITE, attrs
  if any(isinstance(p, exp.MaterializedProperty) for p in found):
    attrs["materialized"] = True
    return StatementKind.CREATE_VIEW, SqlOp.WRITE, attrs
  if not any(isinstance(p, exp.TemporaryProperty) for p in found):
    attrs["view_type"] = "persistent"
  elif any(isinstance(p, exp.GlobalProperty) for p in found):
    # Lives in the `global_temp` schema, not under its bare name.
    attrs["view_type"] = "global_temp"
  else:
    attrs["view_type"] = "temp"
  return StatementKind.CREATE_VIEW, SqlOp.VIEW, attrs


def _reads(
    tree: exp.Expression, target: exp.Table | None
) -> Iterator[SqlTable]:
  """Yields the tables and paths that a statement reads, in source order.

  Every table other than `target`, a CTE in scope and the source of `CREATE
  TABLE ... LIKE` (only its schema is copied) is read once per occurrence; so
  is each non-blank file of `COPY INTO`.

  Args:
    tree: The parsed statement.
    target: The table it writes, or None.
  """
  files: list[exp.Expression] = []
  if isinstance(tree, exp.Copy):
    files = tree.args.get("files") or []
  for node in _source_order(tree):
    if isinstance(node, exp.Literal) and any(node is f for f in files):
      if node.name.strip():
        name = python_values.StrValue((node.name,))
        yield SqlTable(SqlOp.READ, SqlKind.PATH, name)
    elif isinstance(node, exp.Table) and node is not target:
      if isinstance(node.parent, exp.LikeProperty) or _is_cte_ref(node):
        continue
      ref = _table_ref(node)
      if ref is not None:
        yield SqlTable(SqlOp.READ, ref.kind, ref.name, ref.attrs)


def _is_cte_ref(table: exp.Table) -> bool:
  """Returns whether a one-part table name refers to a CTE in its scope.

  A CTE is in scope in the query whose `WITH` defines it, and in the CTEs
  defined after it in the same `WITH`. In its own definition it is in scope
  only if the `WITH` is `RECURSIVE`; otherwise the name refers to the table.
  In `STREAM(<name>)` the name inside is checked; other table functions are
  never CTEs.

  Args:
    table: A table reference.
  """
  parts = table.parts
  call = table.this
  if isinstance(call, exp.Anonymous) and call.name.lower() == _STREAM.lower():
    arguments = call.expressions
    is_name = len(arguments) == 1 and isinstance(arguments[0], exp.Column)
    parts = arguments[0].parts if is_name else []
  if len(parts) != 1 or not isinstance(parts[0], exp.Identifier):
    return False
  name = parts[0].name.lower()
  parent = table.parent
  while parent is not None:
    with_clause = _with_clause(parent)
    if with_clause is not None:
      ctes = with_clause.expressions
      # Inside the CTE at `inside`, only the CTEs before it are in scope, and
      # itself if the `WITH` is recursive.
      inside = next(
          (i for i, cte in enumerate(ctes) if _contains(cte, table)),
          len(ctes),
      )
      in_scope = inside + 1 if with_clause.recursive else inside
      if any(cte.alias_or_name.lower() == name for cte in ctes[:in_scope]):
        return True
    parent = parent.parent
  return False


def _with_clause(node: exp.Expression) -> exp.With | None:
  """Returns the `WITH` clause of `node`, or None."""
  for key in _WITH_KEYS:
    with_clause = node.args.get(key)
    if isinstance(with_clause, exp.With):
      return with_clause
  return None


def _contains(ancestor: exp.Expression, node: exp.Expression) -> bool:
  """Returns whether `node` is `ancestor` or one of its descendants."""
  current: exp.Expression | None = node
  while current is not None:
    if current is ancestor:
      return True
    current = current.parent
  return False


def _source_order(tree: exp.Expression) -> Iterator[exp.Expression]:
  """Yields `tree` and its descendants depth first, in source order.

  The children of a node are visited in the order of its `arg_types`, which
  sqlglot declares in source order, with a `WITH` clause first. No recursion,
  so deep trees do not overflow the stack.

  Args:
    tree: The parsed statement.
  """
  stack = [tree]
  while stack:
    node = stack.pop()
    yield node
    stack.extend(reversed(_children(node)))


def _children(node: exp.Expression) -> list[exp.Expression]:
  """Returns the child expressions of `node`, `WITH` first, then as declared."""
  declared = _arg_order(type(node))
  keys = sorted(
      node.args,
      key=lambda key: (
          key not in _WITH_KEYS,
          declared.get(key, len(declared)),
      ),
  )
  children: list[exp.Expression] = []
  for key in keys:
    value = node.args[key]
    for child in value if isinstance(value, list) else [value]:
      if isinstance(child, exp.Expression):
        children.append(child)
  return children


@functools.cache
def _arg_order(cls: type[exp.Expression]) -> Mapping[str, int]:
  """Returns the position of each arg key that `cls` declares, read-only."""
  order = {key: index for index, key in enumerate(cls.arg_types)}
  return types.MappingProxyType(order)


class _Ref(NamedTuple):
  """What a table reference names, and the attrs it implies."""

  kind: SqlKind
  name: python_values.StrValue
  attrs: Mapping[str, object] = types.MappingProxyType({})


def _table_ref(table: exp.Table) -> _Ref | None:
  """Returns what a table reference names; None if it names nothing known.

  `STREAM(...)`, `read_files(...)` and `cloud_files(...)` go to
  `_function_ref`, names to `_parts_ref`.

  Args:
    table: A table reference.
  """
  if isinstance(table.this, exp.Anonymous):
    return _function_ref(table.this)
  return _parts_ref(table.parts)


def _parts_ref(parts: Sequence[exp.Expression]) -> _Ref | None:
  """Returns what a name refers to; None if a part is not a non-blank name.

  A quoted one-part path, or a quoted path qualified by a file format (with
  `format`), is a path (see `_is_path`); any other name is a table.

  Args:
    parts: The parts of a table or column name.
  """
  match parts:
    case [exp.Identifier(quoted=True, name=text)] if _is_path(text):
      return _Ref(SqlKind.PATH, python_values.StrValue((text,)))
    case [
        exp.Identifier(name=prefix),
        exp.Identifier(quoted=True, name=text),
    ] if prefix.lower() in FILE_FORMATS and _is_path(text, qualified=True):
      path = python_values.StrValue((text,))
      return _Ref(SqlKind.PATH, path, {"format": prefix.lower()})
  name = _dotted_name(parts)
  return None if name is None else _Ref(SqlKind.TABLE, name)


def _is_path(text: str, *, qualified: bool = False) -> bool:
  """Returns whether a quoted name part, maybe with placeholders, is a path.

  It is a path if it looks like one (`/...` or `<scheme>:...`) after the
  placeholders it starts with (`${root}/x`). Qualified by a file format, a part
  that starts with a placeholder (``delta.`{p}` ``) is a path too.

  Args:
    text: The name part.
    qualified: Whether a file format qualifies it.
  """
  rest = sql_holes.strip_leading_placeholders(text)
  if qualified and rest != text:
    return True
  return _PATH_NAME.match(rest) is not None


def _function_ref(call: exp.Anonymous) -> _Ref | None:
  """Returns what a table function reads, or None for other functions.

  `STREAM(t)` reads `t` (or the path of a table function in it) with
  `streaming`; `read_files(p, ...)` and `cloud_files(p, ...)` read the path
  `p`, with the `format` of a `format => f` argument or the second argument.

  Args:
    call: The table function call.
  """
  function = call.name.lower()
  arguments = call.expressions
  if function == _STREAM.lower() and len(arguments) == 1:
    match arguments[0]:
      case exp.Column() as column:
        inner = _parts_ref(column.parts)
      case exp.Anonymous() as nested:
        inner = _function_ref(nested)
      case _:
        inner = None
    if inner is None:
      return None
    return inner._replace(attrs={**inner.attrs, "streaming": True})
  if function not in _PATH_FUNCTIONS or not arguments:
    return None
  path = _path_argument(arguments[0])
  if path is None:
    return None
  file_format = _format_argument(arguments[1:])
  attrs = {} if file_format is None else {"format": file_format}
  return _Ref(SqlKind.PATH, path, attrs)


def _path_argument(argument: exp.Expression) -> python_values.StrValue | None:
  """Returns the path that a table function's argument gives, or None.

  A string literal or a name with a placeholder (`read_files(:p)`) is the
  path's text; any other bare name is a session variable, `{sql_var:v}`.

  Args:
    argument: The path argument.
  """
  match argument:
    case exp.Column(
        parts=[exp.Identifier(name=text)]
    ) if text.strip() and not sql_holes.has_placeholder(text):
      source = python_values.ParamSource.SQL_VAR
      return python_values.StrValue((python_values.Hole(source, text.strip()),))
  text = _text_argument(argument)
  return None if text is None else python_values.StrValue((text,))


def _text_argument(argument: exp.Expression) -> str | None:
  """Returns a non-blank string literal or a bare name argument, or None."""
  match argument:
    case exp.Literal(is_string=True, name=text) if text.strip():
      return text
    case exp.Column(parts=[exp.Identifier(name=text)]) if text.strip():
      return text
  return None


def _format_argument(arguments: Sequence[exp.Expression]) -> str | None:
  """Returns the `format => f` argument, else the first positional one."""
  for argument in arguments:
    if (
        isinstance(argument, exp.Kwarg)
        and argument.this.name.lower() == "format"
    ):
      return _text_argument(argument.expression)
  positional = [a for a in arguments if not isinstance(a, exp.Kwarg)]
  return _text_argument(positional[0]) if positional else None


def _dotted_name(
    parts: Sequence[exp.Expression],
) -> python_values.StrValue | None:
  """Returns a name from its parts; None if one is not a non-blank identifier."""
  if not parts or not all(
      isinstance(p, exp.Identifier) and p.name.strip() for p in parts
  ):
    return None
  return python_values.StrValue((".".join(_quoted(p.name) for p in parts),))


def _quoted(part: str) -> str:
  """Returns a name part, backtick-quoted if it holds a `.` or a space."""
  if "." in part or any(char.isspace() for char in part):
    return f"`{part}`"
  return part
