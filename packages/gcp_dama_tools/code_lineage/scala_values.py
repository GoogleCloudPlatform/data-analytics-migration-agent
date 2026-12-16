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

"""Folds Scala expressions into string templates with typed holes.

The S1 Scala extractor evaluates table names, paths and SQL text in Scala
cells with `evaluate`, over the expressions that `scala_syntax.parse` returns.
It folds string and int literals, `s`/`f`/`raw` interpolation, `+`,
`.stripMargin`, `"..%s..".format(..)`, `Map(k -> v)` and `Seq`/`List`/`Array`
literals and lookups in them, and names bound in an environment, also dotted
`Obj.member` names. Values are the `python_values` types, so Scala records look
like Python ones: what cannot be folded becomes a hole, `var:<name>` for an
unbound name and `unknown:<expr>` for anything else.

Getters of values passed in by a job, the cluster or the JVM give
external-source holes: `widget:`, `conf:`, `env:`, `task_value:`, `argv:` (for
`args(i)` in `main`), `sysprop:` (`System.getProperty`, `sys.props`) and
`config:` (Typesafe config getters). A Typesafe `Config` object folds to a
`ConfigHandle`; only a getter on one is a config read, so `row.getString(0)` on
a Spark `Row` is not. `dbutils.notebook.getContext.notebookPath.get` gives
`context:notebook_path`. String methods (case, `trim`, `replace`,
`stripPrefix`/`stripSuffix`, `split(sep)(i)`) are `python_values` string ops,
so they fold on literal text and give an `fn:` hole on bindable holes. Play,
`ujson` and Jackson lookups on a Param hole give `json:` holes.
"""

from collections.abc import Collection, Mapping, Sequence
import dataclasses
import itertools
import re
import types

from . import python_values
from . import scala_syntax


@dataclasses.dataclass(frozen=True)
class ConfigHandle:
  """A Typesafe `Config` object, e.g. the result of `ConfigFactory.load()`.

  Attributes:
    prefix: The object's path in the root config with a trailing `.`, e.g.
      `etl.` for `root.getConfig("etl")`; empty for the root.
  """

  prefix: str


ScalaValue = python_values.Value | ConfigHandle


@dataclasses.dataclass(frozen=True)
class _Arg:
  """Where a call argument is.

  Attributes:
    index: Its position among the positional arguments.
    name: The parameter name it can be passed by as `name = value`.
  """

  index: int
  name: str


@dataclasses.dataclass(frozen=True)
class _Getter:
  """A call that reads a value passed in from outside the code.

  Attributes:
    source: The hole source.
    keys: The key arguments; their texts are joined by `.` in the hole key.
    default: The fallback default argument, or None if the call has none.
  """

  source: python_values.ParamSource
  keys: tuple[_Arg, ...]
  default: _Arg | None = None


_KEY = _Arg(0, "key")
_DEFAULT = _Arg(1, "default")
_WIDGET_KEY = _Arg(0, "name")
_WIDGET_DEFAULT = _Arg(1, "defaultValue")
_WIDGET = python_values.ParamSource.WIDGET
_CONF = python_values.ParamSource.CONF
_ENV = python_values.ParamSource.ENV
_SYSPROP = python_values.ParamSource.SYSPROP
_GETTERS: Mapping[str, _Getter] = types.MappingProxyType({
    "dbutils.widgets.get": _Getter(_WIDGET, (_WIDGET_KEY,)),
    "dbutils.widgets.getArgument": _Getter(
        _WIDGET, (_WIDGET_KEY,), _WIDGET_DEFAULT
    ),
    "getArgument": _Getter(_WIDGET, (_WIDGET_KEY,), _WIDGET_DEFAULT),
    "spark.conf.get": _Getter(_CONF, (_KEY,), _DEFAULT),
    "spark.conf.getOption": _Getter(_CONF, (_KEY,)),
    "sys.env": _Getter(_ENV, (_KEY,)),
    "sys.env.get": _Getter(_ENV, (_KEY,)),
    "sys.env.getOrElse": _Getter(_ENV, (_KEY,), _DEFAULT),
    "System.getenv": _Getter(_ENV, (_KEY,)),
    "System.getProperty": _Getter(_SYSPROP, (_KEY,), _DEFAULT),
    "sys.props": _Getter(_SYSPROP, (_KEY,)),
    "sys.props.get": _Getter(_SYSPROP, (_KEY,)),
    "sys.props.getOrElse": _Getter(_SYSPROP, (_KEY,), _DEFAULT),
    "dbutils.jobs.taskValues.get": _Getter(
        python_values.ParamSource.TASK_VALUE,
        (_Arg(0, "taskKey"), _Arg(1, "key")),
        _Arg(2, "default"),
    ),
})
# Getters that return an `Option`; `.getOrElse(d)` on one reads the same value.
_OPTION_GETTERS = frozenset(
    {"spark.conf.getOption", "sys.env.get", "sys.props.get"}
)
_OPTION_DEFAULT = _Arg(0, "default")
# Calls that create a Typesafe `Config`, with or without the package.
_CONFIG_FACTORIES = frozenset(
    f"{package}ConfigFactory.{method}"
    for package, method in itertools.product(
        ("", "com.typesafe.config."),
        ("load", "parseFile", "parseResources", "parseString"),
    )
)
# `Config` methods that return a config with the same paths.
_CONFIG_PASSTHROUGH = frozenset({"resolve", "withFallback"})
_CONFIG_GETTERS = frozenset({
    "getAnyRef",
    "getBoolean",
    "getDouble",
    "getInt",
    "getLong",
    "getString",
    "getStringList",
})
# `DeltaTable` openers: the handle kind, and the name parameter of the
# one-argument overload and of the `(spark, name)` overload.
_DELTA_OPENERS: Mapping[str, tuple[str, tuple[str, str]]] = (
    types.MappingProxyType({
        "DeltaTable.forName": ("table", ("tableOrViewName", "tableName")),
        "DeltaTable.forPath": ("path", ("path", "path")),
    })
)
_TABLE_ALIASES = frozenset({"as", "alias"})
_SEQ_FACTORIES = frozenset({"Seq", "List", "Array"})
# Literal values that parse as names; they are not variables.
_LITERAL_NAMES = frozenset({"true", "false", "null"})
# An escape or `$$` in the literal text of an `s` or `f` string.
_INTERP_ESCAPE = re.compile(r"\$\$|\\(?:u[\da-fA-F]{4}|.)", re.DOTALL)
# A `%%` or `%n` in the literal text of an `f` string.
_F_PERCENT = re.compile(r"%[%n]")
# The format spec after an `f` string hole:
# `%[index$][flags][width][.precision]conversion`. A date/time conversion has
# two letters (`%tY`); `%n` is a line separator, not a spec.
_FORMAT_SPEC = re.compile(
    r"%(?!n)(?:\d+\$)?[-#+ 0,(<]*\d*(?:\.\d+)?(?:[tT][a-zA-Z]|[a-zA-Z])"
)
_FOLDED_SPECS = frozenset({"%s", "%d"})
_WHITESPACE = re.compile(r"\s+")
# The characters with a meaning in a Java regex, e.g. a `split` separator.
_REGEX_META = frozenset("\\^$.|?*+()[]{}")


def evaluate(
    expr: scala_syntax.Expr,
    env: Mapping[str, ScalaValue],
    *,
    args_names: Collection[str] = (),
) -> ScalaValue:
  """Folds `expr` into a value, using `env` for names.

  Args:
    expr: The expression.
    env: The values of names bound earlier; an object member is bound as
      `<Obj>.<member>`.
    args_names: The names of the `main` method's `args` parameter; `args(i)` on
      one is `argv:<i+1>`.

  Returns:
    The folded value. An unbound name gives a `var:<name>` hole, and an
    unsupported expression an `unknown:<expr>` hole, as does an expression
    nested too deeply to evaluate (e.g. a chain of thousands of calls).
  """
  try:
    return _Evaluator(env, args_names).value(expr)
  except RecursionError:  # The parser builds long chains without recursion.
    return _unknown(expr)


def evaluate_str(
    expr: scala_syntax.Expr,
    env: Mapping[str, ScalaValue],
    *,
    args_names: Collection[str] = (),
) -> python_values.StrValue:
  """Like `evaluate`, but anything other than a string gives `unknown:`."""
  try:
    return _Evaluator(env, args_names).text(expr)
  except RecursionError:  # The parser builds long chains without recursion.
    return _unknown(expr)


def source_hole(
    expr: scala_syntax.Expr,
    env: Mapping[str, ScalaValue],
    *,
    args_names: Collection[str] = (),
) -> python_values.StrValue | None:
  """Returns the hole of a value passed in by a job, the cluster or the JVM.

  It maps:

  -   `dbutils.widgets.get(k)`, `dbutils.widgets.getArgument(k[, d])` and
      `getArgument(k[, d])` to `widget:k`;
  -   `spark.conf.get(k[, d])` and `spark.conf.getOption(k)` to `conf:k`;
  -   `sys.env(k)`, `sys.env.get(k)`, `sys.env.getOrElse(k, d)` and
      `System.getenv(k)` to `env:k`;
  -   `System.getProperty(k[, d])`, `sys.props(k)`, `sys.props.get(k)` and
      `sys.props.getOrElse(k, d)` to `sysprop:k`;
  -   `dbutils.jobs.taskValues.get(taskKey, key, ...)` to
      `task_value:<taskKey>.<key>`;
  -   `<args>(i)` for a name in `args_names` to `argv:<i+1>`, so `args(0)` is
      `argv:1` like Python's `sys.argv[1]`;
  -   `<config>.getString(p)` (and the other typed getters) on a `Config` to
      `config:<prefix><p>`.

  `.getOrElse(d)` on a getter that returns an `Option` reads the same value.
  A key that does not fold to literal text gives `unknown:`.

  Args:
    expr: The expression.
    env: The values of names bound earlier.
    args_names: The names of the `main` method's `args` parameter.

  Returns:
    The hole, or None if `expr` is none of the above or is nested too deeply
    to evaluate.
  """
  try:
    return _Evaluator(env, args_names).source(expr)
  except RecursionError:  # The parser builds long chains without recursion.
    return None


def getter_default(expr: scala_syntax.Expr) -> scala_syntax.Expr | None:
  """Returns the fallback default argument of a getter call, or None.

  Args:
    expr: The expression, e.g. `sys.env.getOrElse("DB", "dev")`, whose default
      is `"dev"`.

  Returns:
    The default of `getArgument`, `spark.conf.get`, `sys.env.getOrElse`,
    `System.getProperty`, `sys.props.getOrElse`, `taskValues.get` or of
    `.getOrElse(d)` on an `Option` getter; None if `expr` is no such call or
    has no default.
  """
  if not isinstance(expr, scala_syntax.Apply):
    return None
  if option_getter(expr) is not None:
    return _arg(expr, _OPTION_DEFAULT)
  getter = _GETTERS.get(dotted_name(expr.fun) or "")
  if getter is None or getter.default is None:
    return None
  return _arg(expr, getter.default)


_JSON_PARSERS = frozenset(
    {"Json.parse", "play.api.libs.json.Json.parse", "ujson.read"}
)
_JSON_TERMINALS = frozenset({"as", "str", "asText", "textValue"})


class _Evaluator:
  """Evaluates Scala expressions against one environment."""

  def __init__(
      self, env: Mapping[str, ScalaValue], args_names: Collection[str]
  ) -> None:
    self._env = env
    self._args_names = args_names

  def value(self, expr: scala_syntax.Expr) -> ScalaValue:
    """Returns the value of `expr`; see `evaluate`."""
    if _is_notebook_path_getter(expr):
      return python_values.StrValue((python_values.NOTEBOOK_PATH,))
    hole = self._getter(expr)
    if hole is not None:
      return hole
    match expr:
      case scala_syntax.Literal(value=str() as text):
        return python_values.StrValue((text,))
      case scala_syntax.Literal(value=int() as number):
        return python_values.StrValue((str(number),), numeric=True)
      case scala_syntax.Interp():
        return self._interp(expr)
      case scala_syntax.Name(name=name) if name not in _LITERAL_NAMES:
        bound = self._env.get(name)
        if bound is None:
          var = python_values.Hole(python_values.ParamSource.VAR, name)
          return python_values.StrValue((var,))
        return bound
      case scala_syntax.Select():
        return self._select(expr)
      case scala_syntax.Apply():
        return self._apply(expr)
      case scala_syntax.Infix(op="+"):
        return self._concat(expr)
      case scala_syntax.Infix(op="\\", left=left, right=right):
        return self._json_step(expr, self.value(left), right)
    return _unknown(expr)

  def text(self, expr: scala_syntax.Expr) -> python_values.StrValue:
    """Returns the value of `expr` as a string; see `evaluate_str`."""
    value = self.value(expr)
    return (
        value if isinstance(value, python_values.StrValue) else _unknown(expr)
    )

  def source(self, expr: scala_syntax.Expr) -> python_values.StrValue | None:
    """Returns the external-source hole of `expr`; see `source_hole`."""
    hole = self._getter(expr)
    if hole is not None:
      return hole
    match expr:
      case scala_syntax.Apply(
          fun=scala_syntax.Select(qual=qual, name=name), args=(path,)
      ) if name in _CONFIG_GETTERS:
        handle = self.value(qual)
        if isinstance(handle, ConfigHandle):
          return self._config_read(expr, handle, path)
    return None

  def _python_value(self, expr: scala_syntax.Expr) -> python_values.Value:
    """Returns the value of `expr`; a `ConfigHandle` gives `unknown:`."""
    value = self.value(expr)
    return _unknown(expr) if isinstance(value, ConfigHandle) else value

  def _getter(self, expr: scala_syntax.Expr) -> python_values.StrValue | None:
    """Returns the hole of a getter call other than a config read, or None."""
    if not isinstance(expr, scala_syntax.Apply):
      return None
    fun = expr.fun
    if isinstance(fun, scala_syntax.Name) and fun.name in self._args_names:
      return self._argv(expr)
    call = option_getter(expr) or expr
    getter = _GETTERS.get(dotted_name(call.fun) or "")
    if getter is None:
      return None
    keys = tuple(_arg(call, key) for key in getter.keys)
    return self._source_value(getter.source, keys, expr)

  def _argv(self, expr: scala_syntax.Apply) -> python_values.StrValue:
    """Returns `argv:<i+1>` for `args(i)` with a literal int `i`."""
    if len(expr.args) == 1:
      index = python_values.key_text(self.text(expr.args[0]), numeric=True)
      if index is not None:
        argv = python_values.Hole(
            python_values.ParamSource.ARGV, str(int(index) + 1)
        )
        return python_values.StrValue((argv,))
    return _unknown(expr)

  def _source_value(
      self,
      source: python_values.ParamSource,
      key_exprs: Sequence[scala_syntax.Expr | None],
      expr: scala_syntax.Expr,
  ) -> python_values.StrValue:
    """Returns a `<source>:<key>` hole, its key parts joined by `.`.

    Args:
      source: The hole source.
      key_exprs: The key parts; a missing one is None.
      expr: The whole expression, for an `unknown:` hole.

    Returns:
      The hole, or `unknown:<expr>` if a key part is missing or does not fold
      to a literal key.
    """
    texts: list[str] = []
    for key_expr in key_exprs:
      if key_expr is None:
        return _unknown(expr)
      text = python_values.key_text(self.text(key_expr))
      if text is None:
        return _unknown(expr)
      texts.append(text)
    hole = python_values.Hole(source, ".".join(texts))
    return python_values.StrValue((hole,))

  def _select(self, expr: scala_syntax.Select) -> ScalaValue:
    """Folds `Obj.member`, or a method called without parentheses."""
    name = dotted_name(expr) or ""
    bound = self._env.get(name)
    if bound is not None:
      return bound
    if name in _CONFIG_FACTORIES:
      return ConfigHandle("")
    return self._method(expr, expr.qual, expr.name, ())

  def _apply(self, expr: scala_syntax.Apply) -> ScalaValue:
    """Folds a call: a factory, a lookup or a method call."""
    fun, args = expr.fun, expr.args
    name = dotted_name(fun) or ""
    if name in self._env:
      return self._lookup(expr, self._env[name], args)
    if name in _JSON_PARSERS and len(args) == 1:
      parsed = python_values.JsonValue.parse(self.value(args[0]))
      return parsed or _unknown(expr)
    if name in _CONFIG_FACTORIES:
      return ConfigHandle("")
    if name in _DELTA_OPENERS:
      return self._delta_table(expr, *_DELTA_OPENERS[name])
    if name == "Map":
      return self._map(expr)
    if name in _SEQ_FACTORIES:
      if any(isinstance(arg, scala_syntax.NamedArg) for arg in args):
        return _unknown(expr)
      return python_values.SeqValue(
          tuple(self._python_value(arg) for arg in args)
      )
    if isinstance(fun, scala_syntax.Select):
      return self._method(expr, fun.qual, fun.name, args)
    match fun, args:
      case scala_syntax.Apply(
          fun=scala_syntax.Select(qual=qual, name="split"), args=(sep,)
      ), (index,):
        return self._split(expr, qual, sep, index)
    if len(args) == 1:
      return self._json_step(expr, self.value(fun), args[0])
    return _unknown(expr)

  def _method(
      self,
      expr: scala_syntax.Expr,
      qual: scala_syntax.Expr,
      name: str,
      args: Sequence[scala_syntax.Expr],
  ) -> ScalaValue:
    """Folds `qual.name(args)` by the value of `qual`.

    Args:
      expr: The whole call, for an `unknown:` hole.
      qual: The receiver.
      name: The method name.
      args: The arguments; empty when the method is called without them.

    Returns:
      The value, or an `unknown:` hole if the method is not supported on the
      receiver's value.
    """
    if name == "readTree" and len(args) == 1:
      parsed = python_values.JsonValue.parse(self.value(args[0]))
      return parsed or _unknown(expr)
    match name, qual, args:
      case "getOrElse", scala_syntax.Select(qual=recv, name="asOpt"), (d,):
        target, dval = self.value(recv), self.text(d)
        if isinstance(target, python_values.JsonValue) and target.path:
          if not dval.numeric and dval.literal_text is not None:
            return target.hole(dval.literal_text)
        return _unknown(expr)
    receiver = self.value(qual)
    match receiver:
      case ConfigHandle():
        return self._config_method(expr, receiver, name, args)
      case python_values.JsonValue(path=path):
        if name in ("get", "path") and len(args) == 1:
          return self._json_step(expr, receiver, args[0])
        if path and name in _JSON_TERMINALS and not args:
          return receiver.hole()
      case python_values.TableHandle() if name in _TABLE_ALIASES:
        return receiver
      case python_values.DictValue() if name == "getOrElse" and len(args) == 2:
        return self._lookup(expr, receiver, args[:1], default=args[1])
      case python_values.StrValue(numeric=False):
        return self._str_method(expr, receiver, name, args)
    return _unknown(expr)

  def _json_step(
      self,
      expr: scala_syntax.Expr,
      val: ScalaValue,
      key_expr: scala_syntax.Expr,
  ) -> ScalaValue:
    """Extends a `JsonValue` with a literal str key or int index >= 0."""
    if not isinstance(val, python_values.JsonValue):
      return _unknown(expr)
    key = self.text(key_expr)
    text = key.literal_text
    if text is None or (key.numeric and int(text) < 0):
      return _unknown(expr)
    step_key: str | int = int(text) if key.numeric else text
    return python_values.json_step(val, step_key) or _unknown(expr)

  def _str_method(
      self,
      expr: scala_syntax.Expr,
      receiver: python_values.StrValue,
      name: str,
      args: Sequence[scala_syntax.Expr],
  ) -> python_values.StrValue:
    """Folds `.stripMargin`, `.format(..)` and the string-op methods."""
    if name == "stripMargin":
      margin = _margin_char(args)
      return (
          _unknown(expr) if margin is None else _strip_margin(receiver, margin)
      )
    if name == "format":
      return self._format(expr, receiver, args)
    op: python_values.Op
    match name, [self.text(arg).literal_text for arg in args]:
      case "toLowerCase", []:
        op = ("lower",)
      case "toUpperCase", []:
        op = ("upper",)
      case "trim", []:
        op = ("jtrim",)
      case "replace", [str() as old, str() as new]:
        op = ("replace", old, new, -1)
      case "stripPrefix", [str() as prefix]:
        op = ("remove_prefix", prefix)
      case "stripSuffix", [str() as suffix]:
        op = ("remove_suffix", suffix)
      case _:
        return _unknown(expr)
    result = python_values.transformed(receiver, op)
    return _unknown(expr) if result is None else result

  def _split(
      self,
      expr: scala_syntax.Apply,
      qual: scala_syntax.Expr,
      sep_expr: scala_syntax.Expr,
      index_expr: scala_syntax.Expr,
  ) -> python_values.StrValue:
    """Folds `qual.split(sep)(i)` with a literal separator and `i >= 0`."""
    sep = self.text(sep_expr)
    sep_text = None if sep.numeric else _literal_separator(sep.literal_text)
    index = python_values.key_text(self.text(index_expr), numeric=True)
    if sep_text is None or index is None or int(index) < 0:
      return _unknown(expr)
    op = ("jsplit", sep_text, int(index))
    result = python_values.transformed(self._python_value(qual), op)
    return _unknown(expr) if result is None else result

  def _format(
      self,
      expr: scala_syntax.Expr,
      template: python_values.StrValue,
      args: Sequence[scala_syntax.Expr],
  ) -> python_values.StrValue:
    """Folds `<literal>.format(args)` with positional `%s`/`%d`/`%%`."""
    text = template.literal_text
    if text is None or any(isinstance(a, scala_syntax.NamedArg) for a in args):
      return _unknown(expr)
    formatted = python_values.percent_format(
        text, [self.text(arg) for arg in args]
    )
    return _unknown(expr) if formatted is None else formatted

  def _lookup(
      self,
      expr: scala_syntax.Expr,
      container: ScalaValue,
      args: Sequence[scala_syntax.Expr],
      *,
      default: scala_syntax.Expr | None = None,
  ) -> ScalaValue:
    """Folds `m(k)` or `m.getOrElse(k, default)` on a Map, or `xs(i)` on a Seq.

    Args:
      expr: The whole call, for an `unknown:` hole.
      container: The value of the receiver.
      args: The arguments: the key or index.
      default: The value for a key the Map does not have, if any.

    Returns:
      The item, or an `unknown:` hole if the receiver is not a container, or
      the key does not fold to literal text or is not in it.
    """
    if len(args) != 1:
      return _unknown(expr)
    if isinstance(container, python_values.JsonValue) and default is None:
      return self._json_step(expr, container, args[0])
    key = self.text(args[0])
    text = key.literal_text
    if text is None:
      return _unknown(expr)
    if isinstance(container, python_values.DictValue) and not key.numeric:
      item = container.get(text)
      if item is not None:
        return item
      return _unknown(expr) if default is None else self.value(default)
    if (
        isinstance(container, python_values.SeqValue)
        and key.numeric
        and int(text) < len(container.items)
    ):
      return container.items[int(text)]
    return _unknown(expr)

  def _map(self, expr: scala_syntax.Apply) -> python_values.Value:
    """Folds `Map(k -> v, (k, v))` with keys that fold to literal text."""
    items: list[tuple[str, python_values.Value]] = []
    for arg in expr.args:
      pair = _pair(arg)
      if pair is None:
        return _unknown(expr)
      key = self.text(pair[0])
      text = key.literal_text
      if text is None or key.numeric:
        return _unknown(expr)
      items.append((text, self._python_value(pair[1])))
    return python_values.DictValue(tuple(items))

  def _concat(self, expr: scala_syntax.Infix) -> python_values.StrValue:
    """Folds `<str> + <str> + ...`; a number or container gives `unknown:`.

    The left-deep chain of `+` is walked in a loop, so a long concatenation
    does not recurse once per operand.

    Args:
      expr: The outermost `+`.

    Returns:
      The concatenated string.
    """
    operands: list[scala_syntax.Expr] = []
    node: scala_syntax.Expr = expr
    while isinstance(node, scala_syntax.Infix) and node.op == "+":
      operands.append(node.right)
      node = node.left
    operands.append(node)
    parts: list[str | python_values.Hole] = []
    for operand in reversed(operands):
      value = self.value(operand)
      if not isinstance(value, python_values.StrValue) or value.numeric:
        return _unknown(expr)
      parts.extend(value.parts)
    return python_values.StrValue(tuple(parts))

  def _interp(self, expr: scala_syntax.Interp) -> python_values.StrValue:
    """Folds an `s`, `raw` or `f` string; another interpolator is unknown."""
    if expr.prefix == "f":
      return self._f_interp(expr)
    if expr.prefix not in ("s", "raw"):
      return _unknown(expr)
    decode = _decode_s_text if expr.prefix == "s" else _decode_raw_text
    parts: list[str | python_values.Hole] = []
    for part in expr.parts:
      if isinstance(part, str):
        parts.append(decode(part))
      else:
        parts.extend(self.text(part).parts)
    return python_values.StrValue(tuple(parts))

  def _f_interp(self, expr: scala_syntax.Interp) -> python_values.StrValue:
    """Folds an `f` string; a hole with a spec other than `%s`/`%d` is unknown.

    A hole's format spec is at the start of the literal text after it; a hole
    without one is formatted as `%s`.

    Args:
      expr: The `f` string.

    Returns:
      The folded string.
    """
    parts: list[str | python_values.Hole] = []
    spec_end = 0  # The length of the spec at the start of the next text.
    for index, part in enumerate(expr.parts):
      if isinstance(part, str):
        parts.append(_decode_f_text(part[spec_end:]))
        spec_end = 0
        continue
      following = expr.parts[index + 1 : index + 2]
      spec = None
      if following and isinstance(following[0], str):
        spec = _FORMAT_SPEC.match(following[0])
      spec_end = spec.end() if spec else 0
      if spec is None or spec.group() in _FOLDED_SPECS:
        parts.extend(self.text(part).parts)
      else:
        parts.extend(_unknown(part).parts)
    return python_values.StrValue(tuple(parts))

  def _delta_table(
      self, expr: scala_syntax.Apply, kind: str, params: tuple[str, str]
  ) -> python_values.TableHandle:
    """Folds `DeltaTable.forName/forPath([spark, ]name)` into a handle.

    Args:
      expr: The opener call.
      kind: `table` or `path`.
      params: The name of the table name or path parameter in the one-argument
        overload and in the `(spark, name)` overload.

    Returns:
      The handle; its name is `unknown:` if the call has no name argument.
    """
    index = 0 if len(expr.args) == 1 else 1
    argument = _arg(expr, _Arg(index, params[index]))
    name = _unknown(expr) if argument is None else self.text(argument)
    return python_values.TableHandle(kind, name)

  def _config_method(
      self,
      expr: scala_syntax.Expr,
      handle: ConfigHandle,
      name: str,
      args: Sequence[scala_syntax.Expr],
  ) -> ScalaValue:
    """Folds a method call on a Typesafe `Config`.

    Args:
      expr: The whole call, for an `unknown:` hole.
      handle: The receiver.
      name: The method name.
      args: The arguments.

    Returns:
      The same handle for `resolve`/`withFallback`, a nested handle for
      `getConfig(p)`, a `config:` hole for a typed getter, else `unknown:`.
    """
    if name in _CONFIG_PASSTHROUGH:
      return handle
    if name == "getConfig" and len(args) == 1:
      path = python_values.key_text(self.text(args[0]))
      if path is not None:
        return ConfigHandle(f"{handle.prefix}{path}.")
    if name in _CONFIG_GETTERS and len(args) == 1:
      return self._config_read(expr, handle, args[0])
    return _unknown(expr)

  def _config_read(
      self,
      expr: scala_syntax.Expr,
      handle: ConfigHandle,
      path_expr: scala_syntax.Expr,
  ) -> python_values.StrValue:
    """Returns the `config:<prefix><path>` hole of a typed getter call."""
    path = python_values.key_text(self.text(path_expr))
    if path is None:
      return _unknown(expr)
    hole = python_values.Hole(
        python_values.ParamSource.CONFIG, handle.prefix + path
    )
    return python_values.StrValue((hole,))


def _unknown(expr: scala_syntax.Expr) -> python_values.StrValue:
  """Returns an `unknown:` hole for `expr`, its whitespace runs collapsed."""
  return python_values.unknown_text(_WHITESPACE.sub(" ", expr.text.strip()))


def dotted_name(expr: scala_syntax.Expr) -> str | None:
  """Returns `a.b.c` for a name or selection chain, or None for others.

  Args:
    expr: The expression, e.g. `Select(Select(Name(a), b), c)`.
  """
  names: list[str] = []
  current = expr
  while isinstance(current, scala_syntax.Select):
    names.append(current.name)
    current = current.qual
  if not isinstance(current, scala_syntax.Name):
    return None
  return ".".join((current.name, *reversed(names)))


def _arg(apply: scala_syntax.Apply, arg: _Arg) -> scala_syntax.Expr | None:
  """Returns the argument named `arg.name`, else the one at `arg.index`.

  Positions count only the positional arguments before the first named one.

  Args:
    apply: The call.
    arg: Where the argument is.

  Returns:
    The argument's value, or None if the call does not pass it.
  """
  for item in apply.args:
    if isinstance(item, scala_syntax.NamedArg) and item.name == arg.name:
      return item.value
  positional = list(
      itertools.takewhile(
          lambda item: not isinstance(item, scala_syntax.NamedArg), apply.args
      )
  )
  return positional[arg.index] if arg.index < len(positional) else None


def option_getter(expr: scala_syntax.Apply) -> scala_syntax.Apply | None:
  """Returns `<getter>(k)` of `<getter>(k).getOrElse(d)` on an Option getter.

  Args:
    expr: A call, e.g. `sys.env.get("K").getOrElse("d")`.

  Returns:
    The getter call, e.g. `sys.env.get("K")`, or None if `expr` is not
    `.getOrElse(d)` on `spark.conf.getOption`, `sys.env.get` or
    `sys.props.get`.
  """
  match expr:
    case scala_syntax.Apply(
        fun=scala_syntax.Select(
            qual=scala_syntax.Apply(fun=getter) as option, name="getOrElse"
        ),
        args=(_,),
    ) if dotted_name(getter) in _OPTION_GETTERS:
      return option
  return None


def _is_notebook_path_getter(expr: scala_syntax.Expr) -> bool:
  """Returns whether `expr` is `..getContext..notebookPath.get[OrElse(d)]`."""
  match expr:
    case (
        scala_syntax.Select(qual=option, name="get")
        | scala_syntax.Apply(
            fun=scala_syntax.Select(qual=option, name="get"), args=()
        )
        | scala_syntax.Apply(
            fun=scala_syntax.Select(qual=option, name="getOrElse"), args=(_,)
        )
    ):
      node = option
    case _:
      return False
  names: list[str] = []  # The selected names, last first; `()` is skipped.
  while True:
    match node:
      case scala_syntax.Select(qual=qual, name=name):
        names.append(name)
        node = qual
      case scala_syntax.Apply(fun=fun, args=()):
        node = fun
      case _:
        return names[:1] == ["notebookPath"] and "getContext" in names


def _literal_separator(text: str | None) -> str | None:
  """Returns the text that Java regex `text` matches, if it is literal."""
  if not text:
    return None
  if len(text) == 2 and text[0] == "\\" and not text[1].isalnum():
    return text[1]  # An escaped character, e.g. Scala "\\.".
  return None if _REGEX_META.intersection(text) else text


def _pair(
    expr: scala_syntax.Expr,
) -> tuple[scala_syntax.Expr, scala_syntax.Expr] | None:
  """Returns the key and value of a Map entry `k -> v` or `(k, v)`, or None."""
  match expr:
    case scala_syntax.Infix(op="->", left=key, right=value):
      return (key, value)
    case scala_syntax.Tuple(items=(key, value)):
      return (key, value)
  return None


def _margin_char(args: Sequence[scala_syntax.Expr]) -> str | None:
  """Returns the margin of `stripMargin()` or `stripMargin('c')`, or None."""
  match args:
    case ():
      return "|"
    case (scala_syntax.Literal(value=str() as char),) if len(char) == 1:
      return char
  return None


def _strip_margin(
    value: python_values.StrValue, margin: str
) -> python_values.StrValue:
  """Applies `stripMargin` to each line of `value` that starts in its text.

  A line that starts with a hole is kept as is: the hole stands for the
  stripped text.

  Args:
    value: The string.
    margin: The margin character.

  Returns:
    The string with each line's leading blanks and margin removed.
  """
  prefix = re.compile(rf"[\x00-\x09\x0b-\x20]*{re.escape(margin)}")
  parts: list[str | python_values.Hole] = []
  at_line_start = True
  for part in value.parts:
    if isinstance(part, python_values.Hole):
      parts.append(part)
      at_line_start = False
      continue
    lines = part.split("\n")
    parts.append(
        "\n".join(
            _strip_prefix(prefix, line) if index or at_line_start else line
            for index, line in enumerate(lines)
        )
    )
    at_line_start = part.endswith("\n")
  return python_values.StrValue(tuple(parts))


def _strip_prefix(prefix: re.Pattern[str], line: str) -> str:
  match = prefix.match(line)
  return line[match.end() :] if match else line


def _decode_s_text(text: str) -> str:
  """Decodes the escapes and `$$` in the literal text of an `s` string."""
  return _INTERP_ESCAPE.sub(_decode_interp_escape, text)


def _decode_interp_escape(match: re.Match[str]) -> str:
  escape = match.group()
  return "$" if escape == "$$" else scala_syntax.decode_escapes(escape)


def _decode_raw_text(text: str) -> str:
  """Decodes `$$` in the literal text of a `raw` string; escapes are kept."""
  return text.replace("$$", "$")


def _decode_f_text(text: str) -> str:
  """Decodes the literal text of an `f` string: escapes, `$$`, `%%`, `%n`."""
  decoded = _decode_s_text(text)
  return _F_PERCENT.sub(
      lambda match: "%" if match.group() == "%%" else "\n", decoded
  )
