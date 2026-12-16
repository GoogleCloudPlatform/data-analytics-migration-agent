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

"""Folds Python expressions into string templates with typed holes.

The S1 Python extractor evaluates table names, paths and SQL text with
`evaluate`. Literals, f-strings, `+`, positional `%s`/`%d`, `str.format`,
dict and list/tuple literals, their items (`d["k"]`, `d.get("k"[, default])`)
and names bound in an environment are folded.
What cannot be folded becomes a `Hole`: `var:<name>` for a name the
environment does not bind, `unknown:<expr>` for an unsupported expression, and
whatever an optional source hook returns. `source_hole` is that hook for
values passed in by a job, the cluster or the OS (`widget:`, `conf:`, `env:`,
`argv:` and `task_value:` holes). The Scala evaluator (`scala_values`) reuses
these types and adds two such sources that Python has no getters for:
`sysprop:` (a JVM system property) and `config:` (a Typesafe config path).
Databricks `notebookPath()` getters give `context:notebook_path`, also on a
name bound to `getContext()` (a `NotebookContext`). String methods (case, trim,
`replace`, `split(..)[i]`, slices), `int()` and `re.sub` with a literal pattern
and replacement fold on literal text; on a value with bindable holes they give
an `fn:` hole that holds the value's pattern and the ops, which S2 applies
(`apply_ops`) once the pattern is filled. `a or b` picks a side when `a` is
known, else gives an `or:` hole that S2 fills. `str()`, `sep.join([..])` and
`os.path.join(..)` keep holes. `json.loads` of one Param hole gives a
`JsonValue` whose literal lookups become `json:` holes filled in S2.
"""

import ast
from collections.abc import Callable, Mapping, Sequence
import dataclasses
import enum
import json
import re
import string
import types
from typing import TypeGuard

# Longest expression text kept in an `unknown:` hole key.
_UNKNOWN_TEXT_LIMIT = 80
# Keeps `{`/`}` out of hole keys; patterns use them to delimit holes.
_BRACES_TO_PARENS = str.maketrans("{}", "()")
# A `%` conversion: optional `(key)`, then the character after `%`.
_PERCENT = re.compile(r"%(?:\(([^)]*)\))?(.?)", re.DOTALL)
_PERCENT_CONVERSIONS = frozenset({"s", "d"})
_UNRESOLVED_SOURCES = frozenset({"unknown", "arg"})
# `!r` and `!a` quote the value, so its text is not known. f-strings store
# the conversion as a character code, `str.format` fields as a string.
_QUOTING_CODES = frozenset({ord("r"), ord("a")})
_QUOTING_FIELD_CONVERSIONS = frozenset({"r", "a"})


class ParamSource(enum.StrEnum):
  """Where a value that S1 writes a Param node for comes from."""

  WIDGET = "widget"
  CONF = "conf"
  ENV = "env"
  ARGV = "argv"
  TASK_VALUE = "task_value"
  SESSION = "session"
  VAR = "var"
  # A SQL session variable (`DECLARE`, `SET VAR`, `IDENTIFIER(v)`).
  SQL_VAR = "sql_var"
  # A JVM system property (`System.getProperty`, `sys.props`) in Scala.
  SYSPROP = "sysprop"
  # A Typesafe (HOCON) config path, e.g. `conf.getString("db")` in Scala.
  CONFIG = "config"
  # A `dbutils.fs.mount` mount point, set to the storage URI it mounts.
  MOUNT = "mount"


# Hole sources for values passed in by a job, the cluster or the environment.
EXTERNAL_SOURCES = frozenset({
    ParamSource.WIDGET,
    ParamSource.CONF,
    ParamSource.ENV,
    ParamSource.ARGV,
    ParamSource.TASK_VALUE,
    ParamSource.SYSPROP,
    ParamSource.CONFIG,
})
_WIDGET_GETTERS = frozenset(
    {"dbutils.widgets.get", "dbutils.widgets.getArgument", "getArgument"}
)
_ENV_GETTERS = frozenset({"os.environ.get", "os.getenv"})
_SUBSCRIPT_SOURCES = types.MappingProxyType(
    {"os.environ": ParamSource.ENV, "sys.argv": ParamSource.ARGV}
)


@dataclasses.dataclass(frozen=True)
class Hole:
  """A part of a string whose value is not known statically.

  Attributes:
    source: Where the value comes from, e.g. `var`, `arg` or `unknown`.
    key: What identifies the value within `source`, e.g. a variable name.
  """

  source: str
  key: str

  @property
  def name(self) -> str:
    """The hole as written in a pattern, without braces: `<source>:<key>`."""
    return f"{self.source}:{self.key}"


@dataclasses.dataclass(frozen=True)
class StrValue:
  """A string made of literal text and holes.

  Attributes:
    parts: The literal texts and holes in order. Adjacent texts are merged and
      empty texts dropped on construction.
    numeric: Whether the value is an int constant written as text; `+` does not
      concatenate it.
  """

  parts: tuple[str | Hole, ...]
  numeric: bool = dataclasses.field(default=False, kw_only=True)

  def __post_init__(self) -> None:
    merged: list[str | Hole] = []
    for part in self.parts:
      if isinstance(part, str) and merged and isinstance(merged[-1], str):
        merged[-1] += part
      elif part:  # Drops empty texts; a `Hole` is always true.
        merged.append(part)
    object.__setattr__(self, "parts", tuple(merged))

  @property
  def pattern(self) -> str:
    """The text with each hole as `{<name>}` and literal braces doubled."""
    return "".join(
        "{" + part.name + "}"
        if isinstance(part, Hole)
        else part.replace("{", "{{").replace("}", "}}")
        for part in self.parts
    )

  @property
  def holes(self) -> tuple[str, ...]:
    """The distinct hole names, in order of first appearance."""
    names = (part.name for part in self.parts if isinstance(part, Hole))
    return tuple(dict.fromkeys(names))

  @property
  def resolved(self) -> bool:
    """Whether every hole has a bindable source (none is `unknown:` or `arg:`)."""
    return not any(
        isinstance(part, Hole) and part.source in _UNRESOLVED_SOURCES
        for part in self.parts
    )

  @property
  def literal_text(self) -> str | None:
    """The text of the value, or None if it has holes."""
    texts = [part for part in self.parts if isinstance(part, str)]
    return "".join(texts) if len(texts) == len(self.parts) else None


@dataclasses.dataclass(frozen=True)
class DictValue:
  """A dict literal with constant string keys.

  Attributes:
    items: The `(key, value)` pairs; a repeated key keeps its last value.
  """

  items: tuple[tuple[str, "Value"], ...]

  def get(self, key: str) -> "Value | None":
    """Returns the value of `key`, or None if the dict has no such key."""
    return dict(self.items).get(key)


@dataclasses.dataclass(frozen=True)
class SeqValue:
  """A list or tuple literal.

  Attributes:
    items: The element values in order.
    is_tuple: Whether the literal is a tuple; only a tuple gives `%` several
      arguments.
  """

  items: tuple["Value", ...]
  is_tuple: bool = dataclasses.field(default=False, kw_only=True)


@dataclasses.dataclass(frozen=True)
class ParsedArgs:
  """The result of `<parser>.parse_args()`; its attributes are `argv:` holes."""


@dataclasses.dataclass(frozen=True)
class NotebookContext:
  """The result of Databricks' `getContext()`; see `NOTEBOOK_PATH`."""


@dataclasses.dataclass(frozen=True)
class TableHandle:
  """An object bound to one table or path, e.g. a `DeltaTable`.

  Attributes:
    kind: `table` or `path`.
    name: The folded table name or path.
  """

  kind: str
  name: StrValue


JSON_SOURCE = "json"
_JSON_BASES = EXTERNAL_SOURCES | {ParamSource.VAR}


@dataclasses.dataclass(frozen=True)
class JsonValue:
  """A JSON payload parsed from one Param hole (`base`), at key `path`."""

  base: str
  path: tuple[str | int, ...] = ()

  @classmethod
  def parse(cls, payload: object) -> "JsonValue | None":
    """Returns a root `JsonValue` if `payload` is one Param hole, else None."""
    match payload:
      case StrValue(parts=(Hole(source=s) as h,), numeric=False):
        return cls(h.name) if s in _JSON_BASES else None
    return None

  def hole(self, fallback: str | None = None) -> StrValue:
    """Returns the `json:` hole for `path` with optional `fallback`."""
    key = _escaped_json([self.base, list(self.path), fallback])
    return StrValue((Hole(JSON_SOURCE, key),))


@dataclasses.dataclass(frozen=True)
class WidgetMap:
  """The result of `dbutils.widgets.getAll()`; its items are `widget:` holes."""


def decode_json_hole(key: str) -> tuple[str, tuple[str | int, ...], str | None]:
  """Decodes a `json:` hole key into `(base, path, fallback)`."""
  match json.loads(key):
    case [str() as base, [_, *_] as path, (str() | None) as fallback]:
      source, _, bkey = base.partition(":")
      if source in _JSON_BASES and key_text(StrValue((bkey,))) is not None:
        if all(_is_json_key(item) for item in path):
          return base, tuple(path), fallback
  raise ValueError(f"Malformed json hole key: {key!r}")


def is_json_hole(value: object) -> bool:
  """Returns whether `value` is a `StrValue` of one `json:` hole."""
  match value:
    case StrValue(parts=(Hole(source=s),)):
      return s == JSON_SOURCE
  return False


def json_step(value: object, key: str | int) -> JsonValue | None:
  """Extends `value` with `key` unless `value` is non-JSON or has a fallback."""
  match value:
    case JsonValue(base=base, path=path):
      return JsonValue(base, (*path, key))
    case StrValue(parts=(Hole() as h,)) if h.source == JSON_SOURCE:
      base, path, fallback = decode_json_hole(h.key)
      return None if fallback is not None else JsonValue(base, (*path, key))
  return None


def _is_json_key(item: object) -> TypeGuard[str | int]:
  idx = isinstance(item, int) and not isinstance(item, bool) and item >= 0
  return isinstance(item, str) or idx


def _escaped_json(items: object) -> str:
  key = json.dumps(items, separators=(",", ":"))
  return key.replace("{", "\\u007b").replace("}", "\\u007d")


Container = DictValue | SeqValue | JsonValue | WidgetMap
Value = StrValue | Container | ParsedArgs | TableHandle | NotebookContext
# Called on each expression before the built-in rules; a non-None result wins.
SourceHook = Callable[[ast.expr, Mapping[str, Value]], Value | None]

CONTEXT_SOURCE = "context"
# Databricks' `notebookPath()`; S2 binds it from the CodeUnit's path.
NOTEBOOK_PATH = Hole(CONTEXT_SOURCE, "notebook_path")
# The source of a hole whose key holds a pattern and string ops to apply to it.
TRANSFORM_SOURCE = "fn"
# The source of a hole whose key holds two or more patterns, like Python's
# `a or b ...`: S2 uses the first one that fills to non-empty text, else the
# last one.
OR_SOURCE = "or"
# A string op: its name, then its arguments; see `_OPS`.
Op = tuple[str, *tuple[str | int | None, ...]]
_STR_METHODS = frozenset(
    {"lower", "upper", "strip", "lstrip", "rstrip", "replace"}
)
_PATH_JOINS = frozenset({"os.path.join", "posixpath.join"})
# The characters Java's `String.trim` treats as blanks.
_JVM_BLANKS = "".join(map(chr, range(0x21)))
_OPTIONAL_STR = (str, types.NoneType)
_OPTIONAL_INT = (int, types.NoneType)
# Longest text a `re_sub` op runs on, capping work on large bound values.
_RE_SUB_MAX_TEXT = 4096


@dataclasses.dataclass(frozen=True)
class _StrOp:
  """The argument types of a string op, and its function (None on failure)."""

  arg_types: tuple[tuple[type[object], ...], ...]
  apply: Callable[..., str | None]


def _split_item(
    text: str, sep: str | None, maxsplit: int, index: int
) -> str | None:
  """Returns `text.split(sep, maxsplit)[index]`, or None if that fails."""
  if sep is not None and not sep:  # `str.split` rejects an empty separator.
    return None
  parts = text.split(sep, maxsplit)
  return parts[index] if -len(parts) <= index < len(parts) else None


def _java_split_item(text: str, sep: str, index: int) -> str | None:
  """Returns item `index` of Java's `text.split(sep)` for a literal `sep`."""
  if not sep:
    return None
  parts = text.split(sep)
  if len(parts) > 1:  # Java drops trailing empty strings if `sep` matched.
    while parts and not parts[-1]:
      parts.pop()
  return parts[index] if 0 <= index < len(parts) else None


def _int_text(text: str) -> str | None:
  """Returns `str(int(text))`, or None if `int` rejects the text."""
  try:
    return str(int(text))
  except ValueError:
    return None


def _re_sub(text: str, pattern: str, repl: str) -> str | None:
  """Applies `re.sub(pattern, repl, text)` with literal `repl`.

  Args:
    text: The text to substitute into.
    pattern: The regular expression pattern.
    repl: The literal replacement string.

  Returns:
    The substituted text, or None if `text` exceeds `_RE_SUB_MAX_TEXT` or
    `pattern` raises `re.error`.
  """
  if len(text) > _RE_SUB_MAX_TEXT:
    return None
  try:
    return re.sub(pattern, lambda _: repl, text)
  except re.error:
    return None


# The string ops, with Python's semantics; `j*` ops have Java's (Scala).
_OPS: Mapping[str, _StrOp] = types.MappingProxyType({
    "lower": _StrOp((), str.lower),
    "upper": _StrOp((), str.upper),
    "strip": _StrOp((_OPTIONAL_STR,), str.strip),
    "lstrip": _StrOp((_OPTIONAL_STR,), str.lstrip),
    "rstrip": _StrOp((_OPTIONAL_STR,), str.rstrip),
    "replace": _StrOp(((str,), (str,), (int,)), str.replace),
    "split": _StrOp((_OPTIONAL_STR, (int,), (int,)), _split_item),
    "slice": _StrOp(
        (_OPTIONAL_INT, _OPTIONAL_INT),
        lambda text, start, stop: text[start:stop],
    ),
    "remove_prefix": _StrOp(((str,),), str.removeprefix),
    "remove_suffix": _StrOp(((str,),), str.removesuffix),
    "int": _StrOp((), _int_text),
    "re_sub": _StrOp(((str,), (str,)), _re_sub),
    "jtrim": _StrOp((), lambda text: text.strip(_JVM_BLANKS)),
    "jsplit": _StrOp(((str,), (int,)), _java_split_item),
})


def unknown(node: ast.AST) -> StrValue:
  """Returns an `unknown:<expr>` hole for `node`; see `unknown_text`.

  Args:
    node: The expression or statement that cannot be folded.
  """
  return unknown_text(ast.unparse(node))


def unknown_text(text: str) -> StrValue:
  """Returns an `unknown:<text>` hole, its text cut to 80 chars.

  Braces in the text become parentheses, so a hole never contains `{` or `}`
  and `StrValue.pattern` stays unambiguous.

  Args:
    text: The source text of what cannot be folded.
  """
  key = text[:_UNKNOWN_TEXT_LIMIT].translate(_BRACES_TO_PARENS)
  return StrValue((Hole("unknown", key),))


def substitute(value: StrValue, bindings: Mapping[str, StrValue]) -> StrValue:
  """Returns `value` with each hole named in `bindings` replaced by its value.

  Args:
    value: The value, e.g. a helper's return value with `arg:` holes.
    bindings: The values by hole name, e.g. `arg:t`.
  """
  parts: list[str | Hole] = []
  for part in value.parts:
    bound = bindings.get(part.name) if isinstance(part, Hole) else None
    parts.extend((part,) if bound is None else bound.parts)
  return StrValue(tuple(parts))


def apply_ops(text: str, ops: Sequence[Op]) -> str | None:
  """Applies string ops to `text`, in order.

  Args:
    text: The text, e.g. a bound notebook path.
    ops: Valid ops, as `decode_transform` checks.

  Returns:
    The result, or None if an op fails on the text (a `split` index out of
    range, `int` of non-numeric text, or `re_sub` on overlong text or with a
    bad pattern).
  """
  for name, *args in ops:
    result = _OPS[name].apply(text, *args)
    if result is None:
      return None
    text = result
  return text


def transformed(value: Value, op: Op) -> StrValue | None:
  """Returns `value` with string op `op` applied, now or after binding.

  Literal text is transformed now. A value with bindable holes becomes an
  `fn:` hole over its pattern, or gets `op` appended if it is one already.

  Args:
    value: The receiver.
    op: The op.

  Returns:
    The value; None if `value` is not text, is numeric, has `unknown:` or
    `arg:` holes, or `op` fails on its literal text.
  """
  if not isinstance(value, StrValue) or value.numeric or not value.resolved:
    return None
  text = value.literal_text
  if text is not None:
    result = apply_ops(text, (op,))
    return None if result is None else StrValue((result,))
  base, ops = value.pattern, (op,)
  match value.parts:
    case (Hole(source=source, key=key),) if source == TRANSFORM_SOURCE:
      base, earlier = decode_transform(key)
      ops = (*earlier, op)
  return StrValue((Hole(TRANSFORM_SOURCE, encode_transform(base, ops)),))


def encode_transform(pattern: str, ops: Sequence[Op]) -> str:
  """Returns the key of an `fn:` hole that applies `ops` to `pattern`.

  The key is compact JSON `[pattern, op, ...]` with `{` and `}` escaped, so it
  never ends the hole in an enclosing pattern.

  Args:
    pattern: The pattern that the ops apply to once it is filled.
    ops: The ops, in order.
  """
  return _escaped_json([pattern, *ops])


def decode_transform(key: str) -> tuple[str, tuple[Op, ...]]:
  """Returns the pattern and ops of an `fn:` hole key.

  Args:
    key: A key from `encode_transform`.

  Raises:
    ValueError: If `key` is not JSON of a pattern and one or more ops, each
      with a known name and arguments of its types.
  """
  match json.loads(key):
    case [str() as pattern, *ops] if ops and all(map(_is_op, ops)):
      return pattern, tuple(tuple(op) for op in ops)
  raise ValueError(f"Malformed transform hole key: {key!r}")


def _is_op(op: object) -> bool:
  """Returns whether a decoded JSON value is a valid string op."""
  match op:
    case [str() as name, *args] if name in _OPS:
      arg_types = _OPS[name].arg_types
      return len(args) == len(arg_types) and all(
          isinstance(arg, allowed) and not isinstance(arg, bool)
          for arg, allowed in zip(args, arg_types)
      )
  return False


def encode_or(operands: Sequence[str]) -> str:
  """Returns the key of an `or:` hole over two or more patterns."""
  if len(operands) < 2:
    raise ValueError(f"Expected at least two operands, got {len(operands)}")
  return _escaped_json(list(operands))


def decode_or(key: str) -> tuple[str, ...]:
  """Returns the operand patterns of an `or:` hole key.

  Args:
    key: A key from `encode_or`.

  Raises:
    ValueError: If `key` is not JSON of two or more strings.
  """
  match json.loads(key):
    case [str(), str(), *_] as items if all(
        isinstance(item, str) for item in items
    ):
      return tuple(items)
  raise ValueError(f"Malformed or hole key: {key!r}")


def _or_operands(value: StrValue) -> tuple[str, ...]:
  """Returns `value`'s patterns as an `or:` operand, flattening an `or:` hole."""
  match value.parts:
    case (Hole(source=source, key=key),) if source == OR_SOURCE:
      return decode_or(key)
  return (value.pattern,)


def evaluate(
    node: ast.expr,
    env: Mapping[str, Value],
    *,
    source_hook: SourceHook | None = None,
) -> Value:
  """Folds `node` into a value, using `env` for names.

  Args:
    node: The expression.
    env: The values of names bound earlier.
    source_hook: Called first on `node` and on each subexpression; a non-None
      result is used as is. None to use the built-in rules only.

  Returns:
    The folded value. An unbound name gives a `var:<name>` hole, and an
    unsupported expression an `unknown:<expr>` hole.
  """
  return _Evaluator(env, source_hook).value(node)


def evaluate_str(
    node: ast.expr,
    env: Mapping[str, Value],
    *,
    source_hook: SourceHook | None = None,
) -> StrValue:
  """Like `evaluate`, but a dict or list value gives an `unknown:` hole."""
  return _Evaluator(env, source_hook).text(node)


def source_hole(node: ast.expr, env: Mapping[str, Value]) -> Value | None:
  """Returns the hole of a value passed in by a job, the cluster or the OS.

  A `SourceHook` for `evaluate`. It maps:

  -   `dbutils.widgets.get(k)`, `dbutils.widgets.getArgument(k[, d])` and
      `getArgument(k[, d])` to `widget:k`;
  -   `spark.conf.get(k[, d])` to `conf:k`;
  -   `os.environ[k]`, `os.environ.get(k[, d])` and `os.getenv(k[, d])` to
      `env:k`;
  -   `sys.argv[i]` to `argv:i`, and `<args>.x` to `argv:x` when `<args>` is
      bound to the `ParsedArgs` of a `<parser>.parse_args()` call;
  -   `dbutils.jobs.taskValues.get(taskKey, key, ...)` (positional or keyword)
      to `task_value:<taskKey>.<key>`;
  -   `dbutils.widgets.getAll()` (`WidgetMap`) `[k]` / `.get(k[, d])` to
      `widget:k`.

  Keys are folded with `env`; a key that is not a literal key (see
  `key_text`) gives `unknown:`.

  Args:
    node: The expression.
    env: The values of names bound earlier.

  Returns:
    The value, or None if `node` is none of the above.
  """
  match node:
    case ast.Subscript(value=container, slice=key):
      if _is_widget_map(container, env):
        return _source_value(ParamSource.WIDGET, (key,), node, env)
      source = _SUBSCRIPT_SOURCES.get(dotted_name(container) or "")
      if source is not None:
        numeric = source == ParamSource.ARGV
        return _source_value(source, (key,), node, env, numeric=numeric)
    case ast.Attribute(value=ast.Name(id=name), attr=attr) if isinstance(
        env.get(name), ParsedArgs
    ):
      return StrValue((Hole(ParamSource.ARGV, attr),))
    case ast.Call():
      return _call_source(node, env)
  return None


def _is_widget_map(node: ast.expr, env: Mapping[str, Value]) -> bool:
  """Returns whether `node` is `dbutils.widgets.getAll()` or a name for it."""
  match node:
    case ast.Name(id=name):
      return isinstance(env.get(name), WidgetMap)
    case ast.Call(args=[], keywords=[]):
      return dotted_name(node.func) == "dbutils.widgets.getAll"
  return False


def _call_source(node: ast.Call, env: Mapping[str, Value]) -> Value | None:
  """Returns `source_hole` for a call."""
  func = dotted_name(node.func)
  if func in _WIDGET_GETTERS:
    key = call_arg(node, 0, "name")
    return _source_value(ParamSource.WIDGET, (key,), node, env)
  if func == "spark.conf.get":
    key = call_arg(node, 0, "key")
    return _source_value(ParamSource.CONF, (key,), node, env)
  if func in _ENV_GETTERS:
    key = call_arg(node, 0, "key")
    return _source_value(ParamSource.ENV, (key,), node, env)
  if func == "dbutils.jobs.taskValues.get":
    keys = (call_arg(node, 0, "taskKey"), call_arg(node, 1, "key"))
    return _source_value(ParamSource.TASK_VALUE, keys, node, env)
  if _is_widget_map(node, env):
    return WidgetMap()
  match node.func, [kw.arg for kw in node.keywords]:
    case ast.Attribute(attr="parse_args"), _:
      return ParsedArgs()
    case ast.Attribute(value=recv, attr="get"), [] | ["default"] if len(
        node.args
    ) + len(node.keywords) <= 2 and _is_widget_map(recv, env):
      return _source_value(ParamSource.WIDGET, (call_arg(node, 0),), node, env)
  return None


def _source_value(
    source: ParamSource,
    key_nodes: Sequence[ast.expr | None],
    node: ast.expr,
    env: Mapping[str, Value],
    *,
    numeric: bool = False,
) -> StrValue:
  """Returns a `<source>:<key>` hole, its key parts joined by `.`.

  Args:
    source: The hole source.
    key_nodes: The key parts; a missing one is None.
    node: The whole expression, for an `unknown:` hole.
    env: The values of names bound earlier.
    numeric: Whether the key is an int (a `sys.argv` index), not a string.

  Returns:
    The hole, or `unknown:<node>` if a key part is missing or not a literal
    key.
  """
  texts: list[str] = []
  for key_node in key_nodes:
    if key_node is None:
      return unknown(node)
    text = key_text(evaluate_str(key_node, env), numeric=numeric)
    if text is None:
      return unknown(node)
    texts.append(text)
  return StrValue((Hole(source, ".".join(texts)),))


def key_text(value: StrValue, *, numeric: bool = False) -> str | None:
  """Returns the text of a folded key, or None if it is not a literal key.

  Args:
    value: The folded key.
    numeric: Whether the key must be an int constant rather than a string.

  Returns:
    The text; None if `value` has holes, is blank, contains `{` or `}`
    (patterns delimit holes with them), or is an int where a string is
    wanted or the reverse.
  """
  text = value.literal_text
  if (
      text is None
      or value.numeric != numeric
      or not text.strip()
      or "{" in text
      or "}" in text
  ):
    return None
  return text


def call_arg(node: ast.Call, index: int, *keywords: str) -> ast.expr | None:
  """Returns argument `index` of a call, or a `keywords` argument, or None.

  After an unpacked argument (`*a`) positions are not known, so a later
  positional argument is not returned; an unpacked argument at `index` is (it
  folds to an `unknown:` hole).

  Args:
    node: The call.
    index: The position of the argument.
    *keywords: The names the argument can be passed by.
  """
  before = node.args[:index]
  if index < len(node.args) and not any(
      isinstance(arg, ast.Starred) for arg in before
  ):
    return node.args[index]
  return next((kw.value for kw in node.keywords if kw.arg in keywords), None)


def dotted_name(node: ast.expr) -> str | None:
  """Returns `a.b.c` for a name or attribute chain, or None for others."""
  match node:
    case ast.Name(id=name):
      return name
    case ast.Attribute(value=value, attr=attr):
      prefix = dotted_name(value)
      return None if prefix is None else f"{prefix}.{attr}"
  return None


def _int_literal(node: ast.expr) -> int | None:
  """Returns the value of an int literal such as `3` or `-1`, else None."""
  match node:
    case ast.Constant(value=int() as number) if not isinstance(number, bool):
      return number
    case ast.UnaryOp(
        op=ast.USub(), operand=ast.Constant(value=int() as number)
    ) if not isinstance(number, bool):
      return -number
  return None


class _Evaluator:
  """Evaluates expressions against one environment."""

  def __init__(
      self, env: Mapping[str, Value], source_hook: SourceHook | None
  ) -> None:
    self._env = env
    self._source_hook = source_hook

  def value(self, node: ast.expr) -> Value:
    """Returns the value of `node`; see `evaluate`."""
    if self._source_hook is not None:
      hooked = self._source_hook(node, self._env)
      if hooked is not None:
        return hooked
    match node:
      case ast.Constant(value=str() as text):
        return StrValue((text,))
      case ast.Constant(value=int() as number) if not isinstance(number, bool):
        return StrValue((str(number),), numeric=True)
      case ast.Name(id=name):
        bound = self._env.get(name)
        return StrValue((Hole("var", name),)) if bound is None else bound
      case ast.JoinedStr(values=values):
        return self._joined_str(values)
      case ast.BinOp(op=ast.Add()):
        return self._concat(node)
      case ast.BinOp(op=ast.Mod()):
        return self._percent(node)
      case ast.BoolOp(op=ast.Or(), values=operands):
        return self._or(node, operands)
      case ast.Call(func=ast.Attribute(value=template, attr="format")):
        return self._format(node, template)
      case ast.Call(
          func=ast.Attribute(attr="getContext"), args=[], keywords=[]
      ):
        return NotebookContext()
      case ast.Call() if self._is_notebook_path_getter(node):
        return StrValue((NOTEBOOK_PATH,))
      case ast.Call(func=ast.Name(id="str"), args=[arg], keywords=[]):
        folded = self.value(arg)
        if isinstance(folded, StrValue):
          return StrValue(folded.parts)
        return unknown(node)
      case ast.Call(func=ast.Name(id="int"), args=[arg], keywords=[]):
        folded = self.value(arg)
        if isinstance(folded, StrValue) and folded.numeric:
          return folded
        result = transformed(folded, ("int",))
        if result is None:
          return unknown(node)
        return StrValue(result.parts, numeric=True)
      case ast.Call(args=[_, *_] as args, keywords=[]) if (
          dotted_name(node.func) in _PATH_JOINS
      ):
        return self._path_join(node, args)
      case ast.Call(
          func=ast.Attribute(value=sep, attr="join"),
          args=[items],
          keywords=[],
      ):
        return self._join(node, sep, items)
      case ast.Call(args=[arg], keywords=[]) if (
          dotted_name(node.func) == "json.loads"
      ):
        return JsonValue.parse(self.value(arg)) or unknown(node)
      case ast.Call(args=[pattern, repl, text], keywords=[]) if (
          dotted_name(node.func) == "re.sub"
      ):
        return self._fold_re_sub(node, (pattern, repl), text)
      case ast.Call(
          func=ast.Attribute(value=container, attr="get"),
          args=[key, *default],
          keywords=[],
      ) if len(default) <= 1 and not any(
          isinstance(arg, ast.Starred) for arg in node.args
      ):
        return self._get(node, self.value(container), key, default)
      case ast.Call(
          func=ast.Attribute(value=receiver, attr="split"),
          args=args,
          keywords=[],
      ):
        return self._split(node, receiver, args, None)
      case ast.Call(
          func=ast.Attribute(value=receiver, attr=method),
          args=args,
          keywords=[],
      ) if method in _STR_METHODS:
        return self._str_method(node, receiver, method, args)
      case ast.Dict():
        return self._dict(node)
      case ast.List(elts=elements) | ast.Tuple(elts=elements):
        if any(isinstance(element, ast.Starred) for element in elements):
          return unknown(node)
        items = tuple(self.value(element) for element in elements)
        return SeqValue(items, is_tuple=isinstance(node, ast.Tuple))
      case ast.Subscript(
          value=ast.Call(
              func=ast.Attribute(value=receiver, attr="split"),
              args=args,
              keywords=[],
          ),
          slice=index,
      ) if (number := _int_literal(index)) is not None:
        return self._split(node, receiver, args, number)
      case ast.Subscript(
          value=receiver, slice=ast.Slice(lower=lower, upper=upper, step=None)
      ):
        return self._slice(node, receiver, lower, upper)
      case ast.Subscript(value=container, slice=ast.Constant(value=key)):
        return self._item(node, self.value(container), key)
      case _:
        return unknown(node)

  def text(self, node: ast.expr) -> StrValue:
    """Returns the value of `node` as a string; see `evaluate_str`."""
    value = self.value(node)
    return value if isinstance(value, StrValue) else unknown(node)

  def _is_notebook_path_getter(self, node: ast.expr) -> bool:
    """Returns whether `node` is `<context>.notebookPath().get[OrElse]()`."""
    # The context is a chain with `getContext` in it, or a `NotebookContext`.
    match node:
      case ast.Call(
          func=ast.Attribute(
              value=ast.Call(
                  func=ast.Attribute(value=receiver, attr="notebookPath"),
                  args=[],
                  keywords=[],
              ),
              attr="get" | "getOrElse" as getter,
          ),
          args=args,
          keywords=[],
      ) if len(args) == (1 if getter == "getOrElse" else 0):
        return any(
            isinstance(part, ast.Attribute) and part.attr == "getContext"
            for part in ast.walk(receiver)
        ) or isinstance(self.value(receiver), NotebookContext)
    return False

  def _or(self, node: ast.BoolOp, operands: Sequence[ast.expr]) -> StrValue:
    """Folds `a or b ...` on strings, left to right; `operands` is not empty."""
    patterns: list[str] = []
    last_item: StrValue | None = None
    for index, operand in enumerate(operands):
      item = self.value(operand)
      if not isinstance(item, StrValue) or item.numeric or not item.resolved:
        return unknown(node)
      # Empty texts are dropped from `parts`, so any text part is non-empty: a
      # known non-empty operand (with or without holes) short-circuits the rest.
      if any(isinstance(p, str) for p in item.parts):
        if not patterns:
          return item
        patterns.append(item.pattern)
        break
      is_last = index == len(operands) - 1
      if not item.parts:  # Known empty string: skipped unless it is the last.
        if is_last:
          if not patterns:
            return item
          patterns.append("")
        continue
      sub = _or_operands(item)
      # Drop trailing `""` from a flattened `or:` when another operand follows.
      if not is_last and not sub[-1]:
        sub = sub[:-1]
      patterns.extend(sub)
      last_item = item
    if len(patterns) == 1:
      assert last_item is not None
      return last_item
    return StrValue((Hole(OR_SOURCE, encode_or(patterns)),))

  def _fold_re_sub(
      self, node: ast.Call, pattern_nodes: Sequence[ast.expr], text: ast.expr
  ) -> StrValue:
    """Folds `re.sub(pattern, repl, text)` with a literal pattern and repl."""
    # A backslash in `repl` (escapes, group references) is general regex.
    match self._literal_args(pattern_nodes):
      case [str() as pattern, str() as repl] if "\\" not in repl:
        try:
          re.compile(pattern)
        except re.error:
          return unknown(node)
        result = transformed(self.value(text), ("re_sub", pattern, repl))
        return unknown(node) if result is None else result
    return unknown(node)

  def _joined_str(self, values: Sequence[ast.expr]) -> StrValue:
    """Folds the parts of an f-string."""
    parts: list[str | Hole] = []
    for part in values:
      if isinstance(part, ast.FormattedValue):
        parts.extend(self._formatted_value(part).parts)
      elif isinstance(part, ast.Constant) and isinstance(part.value, str):
        parts.append(part.value)
    return StrValue(tuple(parts))

  def _formatted_value(self, part: ast.FormattedValue) -> StrValue:
    """Folds one `{value!conversion:spec}` field of an f-string."""
    if part.conversion in _QUOTING_CODES:
      return unknown(part.value)
    value = self.text(part.value)
    if part.format_spec is None:
      return value
    spec = self.text(part.format_spec).literal_text
    as_text = part.conversion == ord("s")
    formatted = _apply_format_spec(value, spec, as_text=as_text)
    return unknown(part.value) if formatted is None else formatted

  def _concat(self, node: ast.BinOp) -> StrValue:
    """Folds `<str> + <str>`; a number or container gives an `unknown:` hole."""
    left, right = self.value(node.left), self.value(node.right)
    if (
        isinstance(left, StrValue)
        and isinstance(right, StrValue)
        and not (left.numeric or right.numeric)
    ):
      return StrValue(left.parts + right.parts)
    return unknown(node)

  def _percent(self, node: ast.BinOp) -> StrValue:
    """Folds `<literal> % args` with positional or `%(key)` `%s`/`%d`."""
    template = self.text(node.left).literal_text
    if template is None:
      return unknown(node)
    args = self.value(node.right)
    if isinstance(args, DictValue):
      formatted = _percent_dict_format(template, args)
      return unknown(node) if formatted is None else formatted
    if isinstance(args, SeqValue) and not args.is_tuple:  # A list is printed.
      return unknown(node)
    items = args.items if isinstance(args, SeqValue) else (args,)
    texts = [item for item in items if isinstance(item, StrValue)]
    if len(texts) != len(items):
      return unknown(node)
    formatted = percent_format(template, texts)
    return unknown(node) if formatted is None else formatted

  def _format(self, node: ast.Call, template_node: ast.expr) -> StrValue:
    """Folds `<literal>.format(...)` with plain fields."""
    template = self.text(template_node).literal_text
    has_unpacking = any(
        isinstance(arg, ast.Starred) for arg in node.args
    ) or any(keyword.arg is None for keyword in node.keywords)
    if template is None or has_unpacking:
      return unknown(node)
    positional = [self.text(arg) for arg in node.args]
    named = {kw.arg: self.text(kw.value) for kw in node.keywords if kw.arg}
    formatted = _str_format(template, positional, named)
    return unknown(node) if formatted is None else formatted

  def _dict(self, node: ast.Dict) -> Value:
    """Folds a dict literal whose keys are all string constants."""
    items: list[tuple[str, Value]] = []
    for key, value in zip(node.keys, node.values, strict=True):
      if not (isinstance(key, ast.Constant) and isinstance(key.value, str)):
        return unknown(node)
      items.append((key.value, self.value(value)))
    return DictValue(tuple(items))

  def _get(
      self,
      node: ast.Call,
      container: Value,
      key: ast.expr,
      default: Sequence[ast.expr],
  ) -> Value:
    """Folds `.get(key[, default])` on a dict or JSON with a literal key."""
    text = key_text(self.text(key))
    if text is not None and (step := json_step(container, text)) is not None:
      dval = self.text(default[0]) if default else None
      fb = None if dval is None or dval.numeric else dval.literal_text
      return unknown(node) if default and fb is None else step.hole(fb)
    if not isinstance(container, DictValue) or text is None:
      return unknown(node)
    item = container.get(text)
    if item is not None:
      return item
    return self.value(default[0]) if default else unknown(node)

  def _item(self, node: ast.Subscript, container: Value, key: object) -> Value:
    """Returns `container[key]` for a constant key, else an `unknown:` hole."""
    if _is_json_key(key) and (step := json_step(container, key)) is not None:
      return step.hole()
    if isinstance(container, DictValue) and isinstance(key, str):
      item = container.get(key)
      return unknown(node) if item is None else item
    if (
        isinstance(container, SeqValue)
        and isinstance(key, int)
        and not isinstance(key, bool)
        and 0 <= key < len(container.items)
    ):
      return container.items[key]
    return unknown(node)

  def _literal_args(self, nodes: Sequence[ast.expr]) -> list[str | int] | None:
    """Returns the literal texts and ints that `nodes` fold to, or None."""
    args: list[str | int] = []
    for node in nodes:
      match self.value(node):
        case StrValue(literal_text=str() as text, numeric=numeric):
          args.append(int(text) if numeric else text)
        case _:
          return None
    return args

  def _str_method(
      self,
      node: ast.Call,
      receiver: ast.expr,
      method: str,
      arg_nodes: Sequence[ast.expr],
  ) -> Value:
    """Folds a case, trim or `replace` call with literal arguments."""
    op: Op
    match method, self._literal_args(arg_nodes):
      case ("lower" | "upper"), []:
        op = (method,)
      case ("strip" | "lstrip" | "rstrip"), []:
        op = (method, None)
      case ("strip" | "lstrip" | "rstrip"), [str() as chars]:
        op = (method, chars)
      case "replace", [str() as old, str() as new]:
        op = (method, old, new, -1)
      case "replace", [str() as old, str() as new, int() as count]:
        op = (method, old, new, count)
      case _:
        return unknown(node)
    result = transformed(self.value(receiver), op)
    return unknown(node) if result is None else result

  def _split(
      self,
      node: ast.expr,
      receiver: ast.expr,
      arg_nodes: Sequence[ast.expr],
      index: int | None,
  ) -> Value:
    """Folds `s.split(..)[index]`, or a literal `s.split(..)` into a list."""
    sep: str | None = None
    maxsplit = -1
    match self._literal_args(arg_nodes):
      case []:
        pass
      case [str() as sep] if sep:  # `str.split` rejects an empty separator.
        pass
      case [str() as sep, int() as maxsplit] if sep:
        pass
      case _:
        return unknown(node)
    value = self.value(receiver)
    if index is not None:
      result = transformed(value, ("split", sep, maxsplit, index))
      return unknown(node) if result is None else result
    match value:
      case StrValue(literal_text=str() as text, numeric=False):
        parts = text.split(sep, maxsplit)
        return SeqValue(tuple(StrValue((part,)) for part in parts))
    return unknown(node)

  def _slice(
      self,
      node: ast.Subscript,
      receiver: ast.expr,
      lower: ast.expr | None,
      upper: ast.expr | None,
  ) -> Value:
    """Folds `<str>[start:stop]` with int literal bounds."""
    start = None if lower is None else _int_literal(lower)
    stop = None if upper is None else _int_literal(upper)
    if (start is None) != (lower is None) or (stop is None) != (upper is None):
      return unknown(node)
    result = transformed(self.value(receiver), ("slice", start, stop))
    return unknown(node) if result is None else result

  def _join(
      self, node: ast.Call, sep_node: ast.expr, items: ast.expr
  ) -> StrValue:
    """Folds `<literal>.join(<list or tuple of strings>)`; holes are kept."""
    sep = self.text(sep_node)
    seq = self.value(items)
    if sep.literal_text is None or sep.numeric or not isinstance(seq, SeqValue):
      return unknown(node)
    parts: list[str | Hole] = []
    for index, item in enumerate(seq.items):
      if not isinstance(item, StrValue) or item.numeric:
        return unknown(node)
      parts.extend((sep.literal_text, *item.parts) if index else item.parts)
    return StrValue(tuple(parts))

  def _path_join(
      self, node: ast.Call, arg_nodes: Sequence[ast.expr]
  ) -> StrValue:
    """Folds `os.path.join(a, *rest)` like `posixpath.join`.

    Whether a hole's value starts with `/` is not known, so a part that starts
    with a hole is joined as a relative one.

    Args:
      node: The call, for an `unknown:` hole.
      arg_nodes: The path parts.

    Returns:
      The joined path, or `unknown:` if a part is unpacked (`*p`) or is not a
      string.
    """
    parts: list[str | Hole] = []
    for arg in arg_nodes:
      value = None if isinstance(arg, ast.Starred) else self.value(arg)
      if not isinstance(value, StrValue) or value.numeric:
        return unknown(node)
      head = value.parts[0] if value.parts else ""
      if isinstance(head, str) and head.startswith("/"):
        parts = list(value.parts)  # An absolute part starts the path again.
        continue
      tail = parts[-1] if parts else "/"
      if not (isinstance(tail, str) and tail.endswith("/")):
        parts.append("/")
      parts.extend(value.parts)
    return StrValue(tuple(parts))


def percent_format(template: str, args: Sequence[StrValue]) -> StrValue | None:
  """Applies positional `%s`/`%d`/`%%` conversions to `template`.

  Python's `template % args` and Scala's `template.format(args)` both use it.

  Args:
    template: The literal format string.
    args: The folded arguments, one per `%s`/`%d`.

  Returns:
    The formatted value, or None if `template` has another conversion or a
    `%(key)` field, or the number of arguments does not match.
  """
  parts: list[str | Hole] = []
  position = 0
  used = 0
  for match in _PERCENT.finditer(template):
    parts.append(template[position : match.start()])
    position = match.end()
    key, conversion = match.group(1), match.group(2)
    if key is not None:
      return None
    if conversion == "%":
      parts.append("%")
    elif conversion in _PERCENT_CONVERSIONS and used < len(args):
      parts.extend(args[used].parts)
      used += 1
    else:
      return None
  if used != len(args):
    return None
  parts.append(template[position:])
  return StrValue(tuple(parts))


def _percent_dict_format(template: str, mapping: DictValue) -> StrValue | None:
  """Applies `%(key)s`/`%(key)d`/`%%` to `template`; None if unsupported."""
  parts: list[str | Hole] = []
  position = 0
  for match in _PERCENT.finditer(template):
    parts.append(template[position : match.start()])
    position = match.end()
    key, conversion = match.group(1), match.group(2)
    if key is None and conversion == "%":
      parts.append("%")
      continue
    if key is None or conversion not in _PERCENT_CONVERSIONS:
      return None
    item = mapping.get(key)
    if not isinstance(item, StrValue):
      return None
    parts.extend(item.parts)
  parts.append(template[position:])
  return StrValue(tuple(parts))


def _str_format(
    template: str,
    positional: Sequence[StrValue],
    named: Mapping[str, StrValue],
) -> StrValue | None:
  """Applies `str.format` fields to `template`; None if unsupported."""
  try:
    fields = list(string.Formatter().parse(template))
  except ValueError:  # Unbalanced braces; `str.format` raises too.
    return None
  parts: list[str | Hole] = []
  auto_index = 0
  for literal, field_name, spec, conversion in fields:
    parts.append(literal)
    if field_name is None:
      continue
    if conversion in _QUOTING_FIELD_CONVERSIONS:
      return None
    if not field_name:
      field_name = str(auto_index)
      auto_index += 1
    if field_name.isascii() and field_name.isdecimal():
      index = int(field_name)
      value = positional[index] if index < len(positional) else None
    else:
      value = named.get(field_name)
    if value is not None and spec:
      literal_spec = None if "{" in spec else spec  # A nested field.
      value = _apply_format_spec(value, literal_spec, as_text=conversion == "s")
    if value is None:
      return None
    parts.extend(value.parts)
  return StrValue(tuple(parts))


def _apply_format_spec(
    value: StrValue, spec: str | None, *, as_text: bool
) -> StrValue | None:
  """Formats `value` with a non-empty format spec, like `format()`.

  A single hole with a known source (e.g. `{var:n}`) is kept as is: it stands
  for the formatted text.

  Args:
    value: The field's value.
    spec: The format spec, or None if it is not a literal.
    as_text: Whether to format the value as a string even if it is numeric (the
      `!s` conversion).

  Returns:
    The formatted value, or None if `value` or `spec` is not literal, or
    `format()` rejects them.
  """
  match value.parts:
    case (Hole(source=source),) if source != "unknown":
      return value
  text = value.literal_text
  if spec is None or text is None:
    return None
  raw = int(text) if value.numeric and not as_text else text
  try:
    return StrValue((format(raw, spec),))
  except (ValueError, TypeError):  # Python raises these for this pair too.
    return None
