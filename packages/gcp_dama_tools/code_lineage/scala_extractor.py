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

"""Finds table and path I/O, temp views and SQL text in Scala cells.

`ScalaExtractor` is the `python_extractor.CellExtractor` of Scala cells, that
is `%scala` cells, Scala notebooks and `.scala` files.
`python_extractor.extract_python` gives it each Scala cell of a unit in
notebook order, with a `CellContext` over the session, temp views and conf
keys that the unit's Python and SQL cells share. A cell is parsed with
`scala_syntax.parse`, and table names, paths and SQL text are folded with
`scala_values` in one Scala environment per unit, separate from the Python one
as in the Databricks REPLs: a `val` or `var` bound in an earlier cell is
folded into a later name, and the last assignment wins.

Calls are matched by their chain with `python_extractor.match_spark_call`, so
their records get Python's `api` names:

-   reads: `spark.table(x)`, `.table(x)` after `read` or `readStream`,
    `.load(p)` or `.<format>(p)` after `read` or `readStream`, and
    `DeltaTable.forName/forPath([spark, ]x)`;
-   writes: `.saveAsTable(x)` and `.insertInto(x)` after `write`, `.save(p)`
    or `.<format>(p)` after `write`, `.writeTo(x)`, `.table(x)` or
    `.toTable(x)` after `writeStream`, and `.merge`, `.update` or `.delete` on
    a `DeltaTable` (chained, after `.as` or `.alias`, or through a `val`);
-   SQL text: `spark.sql(q)` and `<x>.sparkSession.sql(q)`; the folded text,
    with its Scala holes, goes through `sql_extractor`;
-   temp views: `createOrReplaceTempView`, `createTempView`,
    `createGlobalTempView`, `createOrReplaceGlobalTempView` and
    `registerTempTable` give a `view` record whose sources are the reads and
    SQL text its DataFrame came from; a global view has `view_type`
    `global_temp` and is read only as `global_temp.<v>`, as in Python and SQL.

The name argument is the positional one or a named one such as
`tableName = x` or `path = p`; a path's `format` attr is the method's name or
the argument of a `.format(f)` in the chain.

`dbutils.notebook.run(path, timeoutSeconds, arguments)` gives a `CallRecord`
with the folded path, timeout and arguments (usually a `Map`), so a path or
`Map` bound to a `val` in an earlier cell is followed. Value sources become
`ParamRecord`s with the rules of Python cells: widgets defined with
`dbutils.widgets.text/dropdown/combobox/multiselect` (with their default),
`spark.conf.set`, `dbutils.jobs.taskValues.set`, the session catalog and
database that `spark.catalog.setCurrentCatalog/Database` set (for the later
cells in every language), and each read of a value passed in from outside
(`scala_values.source_hole`: widgets, Spark conf, `sys.env`, task values,
`args(i)` in `main`, JVM system properties and Typesafe config), with the
getter's fallback default. At the end, each top-level `val` or `var` bound to
a string, `Map` or `Seq` becomes a `var` definition.

Code in `object`, `class` and `trait` bodies, `def` bodies and blocks is
walked where it is defined, in a nested scope: its `val`s stay local, an
assignment to an outer `var` changes it, and parameters are `arg:` holes,
except that `args: Array[String]` of a `main` method makes `args(i)` an
`argv:` hole and a `Config` parameter is a Typesafe config. The members of an
`object`, `class` or `trait` are also bound as `<Name>.<member>` after it. A
cell that does not tokenize (an unterminated string or comment) or is nested
too deeply to walk is failed, with a warning.
"""

import collections
from collections.abc import Iterator, Sequence
import dataclasses
import itertools
from typing import NamedTuple

from . import notebook_splitter
from . import python_extractor
from . import python_values
from . import scala_syntax
from . import scala_values
from . import sql_extractor

_TemplateRecord = python_extractor.TemplateRecord
_TemplateOp = python_extractor.TemplateOp
_TemplateKind = python_extractor.TemplateKind
_ParamRecord = python_extractor.ParamRecord
_ParamRole = python_extractor.ParamRole
_ParamSource = python_values.ParamSource
# The read and SQL records that a DataFrame came from.
_Frame = tuple[_TemplateRecord, ...]

_DELTA_WRITES = frozenset({"merge", "update", "delete"})
_TEMP_VIEW_METHODS = frozenset({
    "createGlobalTempView",
    "createOrReplaceGlobalTempView",
    "createOrReplaceTempView",
    "createTempView",
    "registerTempTable",
})
_GLOBAL_TEMP_VIEW_METHODS = frozenset(
    {"createGlobalTempView", "createOrReplaceGlobalTempView"}
)
_VIEW_NAME_KEYWORDS = frozenset({"viewName"})
_FORMAT_KEYWORDS = frozenset({"source"})
# Reader and writer members; a `.format(f)` after one gives a path's format.
_READERS_AND_WRITERS = frozenset({"read", "readStream", "write"})
_FILE_FORMATS = sql_extractor.FILE_FORMATS
# Dataset actions that return rows or a value rather than a DataFrame.
_SCALAR_METHODS = frozenset({
    "collect",
    "collectAsList",
    "count",
    "first",
    "head",
    "isEmpty",
    "tail",
    "take",
    "takeAsList",
    "toLocalIterator",
})
# Methods that group a Dataset; `count` after one returns a DataFrame.
_GROUPINGS = frozenset({"cube", "groupBy", "groupByKey", "pivot", "rollup"})
# Assignments `x = e` and `x += e` that rebind a name to a folded value.
_ASSIGNMENTS = frozenset({"=", "+="})
# The parameter names of the arguments of the value source calls.
_WIDGET_NAME_KEYWORDS = frozenset({"name"})
_WIDGET_DEFAULT_KEYWORDS = frozenset({"defaultValue"})
_SETTER_KEY_KEYWORDS = frozenset({"key"})
_SETTER_VALUE_KEYWORDS = frozenset({"value"})
_RUN_PATH_KEYWORDS = frozenset({"path"})
_RUN_TIMEOUT_KEYWORDS = frozenset({"timeoutSeconds"})
_RUN_ARGUMENTS_KEYWORDS = frozenset({"arguments"})
# The method, and its parameter type, whose `args(i)` are `argv:` holes.
_MAIN = "main"
_MAIN_ARGS_TYPE = "Array[String]"
_CONFIG_TYPES = frozenset({"Config", "com.typesafe.config.Config"})


class _Location(NamedTuple):
  """Where a top-level name was last bound."""

  cell: int
  line: int
  file: str | None


@dataclasses.dataclass(frozen=True)
class _Scope:
  """The names of a Scala scope, over those of the enclosing scopes.

  Attributes:
    env: The value of each name.
    frames: The read and SQL records each name's DataFrame came from.
    args_names: The names of the `args` parameter of an enclosing `main`.
  """

  env: collections.ChainMap[str, scala_values.ScalaValue]
  frames: collections.ChainMap[str, _Frame]
  args_names: frozenset[str] = frozenset()

  @property
  def is_top_level(self) -> bool:
    """Whether this is the scope of the unit's top-level names."""
    return len(self.env.maps) == 1

  def child(self, args_names: frozenset[str] | None = None) -> "_Scope":
    """Returns a nested scope that sees this scope's names.

    Args:
      args_names: The `main` `args` names in the nested scope, or None to keep
        this scope's.
    """
    return _Scope(
        self.env.new_child(),
        self.frames.new_child(),
        self.args_names if args_names is None else args_names,
    )

  def define(
      self, name: str, value: scala_values.ScalaValue, frame: _Frame = ()
  ) -> None:
    """Binds `name` in this scope; it hides the name of an enclosing one."""
    self.env[name] = value
    self.frames[name] = frame

  def assign(
      self, name: str, value: scala_values.ScalaValue, frame: _Frame
  ) -> bool:
    """Rebinds `name` in the innermost scope that binds it, else here.

    Args:
      name: The name.
      value: Its new value.
      frame: The records its DataFrame came from.

    Returns:
      Whether the name is bound in the top-level scope.
    """
    for env, frames in zip(self.env.maps, self.frames.maps):
      if name in env:
        env[name] = value
        frames[name] = frame
        return env is self.env.maps[-1]
    self.define(name, value, frame)
    return self.is_top_level


class ScalaExtractor:
  """The `python_extractor.CellExtractor` of the Scala cells of one unit.

  It keeps the unit's top-level Scala names across cells, so make one per
  unit.
  """

  def __init__(self) -> None:
    self._scope = _Scope(collections.ChainMap(), collections.ChainMap())
    self._bound_at: dict[str, _Location] = {}

  def extract_cell(
      self,
      cell: notebook_splitter.Cell,
      context: python_extractor.CellContext,
  ) -> python_extractor.CellRecords:
    """Returns the records of a Scala cell, and binds its top-level names.

    Args:
      cell: The Scala cell.
      context: The unit state the cell shares with the other cells.

    Returns:
      The records. A cell that does not tokenize or is nested too deeply to
      walk is `failed`, with a warning; the names that a partly walked cell
      bound are kept, without the records their DataFrames came from.
    """
    try:
      stmts = scala_syntax.parse(cell.code)
    except scala_syntax.Error as err:
      return _failed(f"Cell {cell.index}: cannot parse Scala: {err}")
    env_before, frames_before = dict(self._scope.env), dict(self._scope.frames)
    walker = _Walker(cell, context, self._bound_at)
    try:
      walker.statements(stmts, self._scope)
    except RecursionError:
      for name, value in self._scope.env.items():
        unchanged = value is env_before.get(name)
        self._scope.frames[name] = (
            frames_before.get(name, ()) if unchanged else ()
        )
      return _failed(f"Cell {cell.index}: Scala code is nested too deeply")
    return walker.records()

  def finish(self) -> Sequence[_ParamRecord]:
    """Returns a `var` definition per exported top-level `val` or `var`.

    A name is exported with the rules of Python's top-level variables
    (`python_extractor.is_exported`): its value is a string that is not a
    number and not only an `unknown:` hole (e.g. a DataFrame), or a `Map` or
    `Seq` that holds one. A Typesafe `Config`, an object member
    (`<Name>.<member>`) and a name bound otherwise than by a `val`, a `var` or
    an assignment are not exported.

    Returns:
      The params, in the order the names were first bound, each at the place
      where its name was last bound at the top level.
    """
    records: list[_ParamRecord] = []
    for name, value in self._scope.env.items():
      location = self._bound_at.get(name)
      if (
          location is None
          or isinstance(value, scala_values.ConfigHandle)
          or not python_extractor.is_exported(value)
      ):
        continue
      records.append(
          _ParamRecord(
              source=_ParamSource.VAR,
              key=name,
              role=_ParamRole.DEFINE,
              value=value,
              cell=location.cell,
              line=location.line,
              file=location.file,
          )
      )
    return records


def _failed(warning: str) -> python_extractor.CellRecords:
  return python_extractor.CellRecords(warnings=(warning,), failed=True)


class _Walker:
  """Walks the statements of one Scala cell and keeps their records."""

  def __init__(
      self,
      cell: notebook_splitter.Cell,
      context: python_extractor.CellContext,
      bound_at: dict[str, _Location],
  ) -> None:
    """Initializes the walker.

    Args:
      cell: The cell being walked.
      context: The unit state the cell shares with the other cells.
      bound_at: Where each top-level name was last bound; updated in place.
    """
    self._cell = cell
    self._context = context
    self._bound_at = bound_at
    self._templates: list[_TemplateRecord] = []
    self._params: list[_ParamRecord] = []
    self._calls: list[python_extractor.CallRecord] = []
    self._warnings: list[str] = []
    # The index in `_params` of the `use` param of each getter call, by `id`.
    self._uses: dict[int, int] = {}

  def records(self) -> python_extractor.CellRecords:
    """Returns the records found so far."""
    return python_extractor.CellRecords(
        templates=tuple(self._templates),
        params=tuple(self._params),
        calls=tuple(self._calls),
        warnings=tuple(self._warnings),
    )

  def statements(
      self, stmts: Sequence[scala_syntax.Stmt], scope: _Scope
  ) -> None:
    """Walks `stmts` in order in `scope`."""
    for stmt in stmts:
      match stmt:
        case scala_syntax.ValDef():
          self._val_def(stmt, scope)
        case scala_syntax.DefDef(name=name, params=params, body=body):
          if body is not None:
            nested = _parameter_scope(scope, params, main=name == _MAIN)
            self._walk(body, nested)
          scope.define(name, _unknown_name(name))
        case scala_syntax.TemplateDef(name=name, params=params, body=body):
          self._template_def(name, params, body, scope)
        case scala_syntax.ExprStmt(expr=expr):
          self._walk(expr, scope)

  def _template_def(
      self,
      name: str,
      params: Sequence[scala_syntax.Param],
      body: Sequence[scala_syntax.Stmt],
      scope: _Scope,
  ) -> None:
    """Walks an `object`, `class` or `trait`, then binds its members.

    Each name bound in the body is also bound as `<name>.<member>` in
    `scope`; the class parameters are not members.

    Args:
      name: The name of the object, class or trait.
      params: Its class parameters.
      body: Its statements.
      scope: The enclosing scope.
    """
    members = _parameter_scope(scope, params).child()
    self.statements(body, members)
    scope.define(name, _unknown_name(name))
    frames = members.frames.maps[0]
    for member, value in members.env.maps[0].items():
      scope.define(f"{name}.{member}", value, frames.get(member, ()))

  def _val_def(self, stmt: scala_syntax.ValDef, scope: _Scope) -> None:
    """Walks the value of a `val` or `var`, then binds its names."""
    if stmt.expr is None:
      return
    start = len(self._templates)
    self._walk(stmt.expr, scope)
    if len(stmt.names) == 1:
      value = self._evaluate(stmt.expr, scope)
      frame = self._frame(stmt.expr, start, scope)
    else:  # A tuple pattern, e.g. `val (a, b) = f()`.
      value, frame = _unknown(stmt.expr), ()
    for name in stmt.names:
      scope.define(name, value, frame)
      if scope.is_top_level:
        self._bind_top_level(name, stmt.line)

  def _walk(self, expr: scala_syntax.Expr, scope: _Scope) -> None:
    """Walks `expr`, inner calls first, and records the calls it matches."""
    match expr:
      case scala_syntax.Apply(fun=fun, args=args):
        start = len(self._templates)
        for child in (fun, *args):
          self._walk(child, scope)
        self._source_use(expr, scope)
        self._call(expr, scope, start)
        self._param_call(expr, scope)
      case scala_syntax.Infix(
          op=op, left=scala_syntax.Name(name=name), right=right
      ) if op in _ASSIGNMENTS:
        start = len(self._templates)
        self._walk(right, scope)
        value_expr = right if op == "=" else dataclasses.replace(expr, op="+")
        value = self._evaluate(value_expr, scope)
        if scope.assign(name, value, self._frame(right, start, scope)):
          self._bind_top_level(name, expr.line)
      case scala_syntax.Block(stmts=stmts):
        self.statements(stmts, scope.child())
      case scala_syntax.New(constructor=constructor, body=body):
        self._walk(constructor, scope)
        self.statements(body, scope.child())
      case _:
        for child in _children(expr):
          self._walk(child, scope)

  def _line(self, expr: scala_syntax.Expr) -> int:
    """Returns the line of `expr`, numbered like `Cell.start_line`."""
    return self._cell_line(expr.line)

  def _cell_line(self, line: int) -> int:
    """Returns line `line` of the cell's code, numbered like `start_line`."""
    return self._cell.start_line + line - 1

  def _bind_top_level(self, name: str, line: int) -> None:
    """Records that top-level `name` was bound at line `line` of the code."""
    cell = self._cell
    self._bound_at[name] = _Location(
        cell.index, self._cell_line(line), cell.file
    )

  def _evaluate(
      self, expr: scala_syntax.Expr, scope: _Scope
  ) -> scala_values.ScalaValue:
    """Folds `expr` in `scope`; see `scala_values.evaluate`."""
    return scala_values.evaluate(expr, scope.env, args_names=scope.args_names)

  def _evaluate_str(
      self, expr: scala_syntax.Expr, scope: _Scope
  ) -> python_values.StrValue:
    """Folds `expr` in `scope` as a string; see `scala_values.evaluate_str`."""
    return scala_values.evaluate_str(
        expr, scope.env, args_names=scope.args_names
    )

  def _record_value(
      self, expr: scala_syntax.Expr, scope: _Scope
  ) -> python_values.Value:
    """Folds `expr` for a record; a Typesafe `Config` gives `unknown:`."""
    value = self._evaluate(expr, scope)
    if isinstance(value, scala_values.ConfigHandle):
      return _unknown(expr)
    return value

  def _param(
      self,
      source: _ParamSource,
      key: str,
      role: _ParamRole,
      value: python_values.Value | None,
      expr: scala_syntax.Expr,
  ) -> _ParamRecord:
    """Returns a param record at the line of `expr`."""
    return _ParamRecord(
        source=source,
        key=key,
        role=role,
        value=value,
        cell=self._cell.index,
        line=self._line(expr),
        file=self._cell.file,
    )

  def _source_use(self, expr: scala_syntax.Apply, scope: _Scope) -> None:
    """Records a `use` param if `expr` reads a value passed in from outside.

    The param has the getter's folded fallback default. Called once per call
    as the walk reaches it; `.getOrElse(d)` on an `Option` getter replaces
    the getter's own `use` with one that has the default `d`, so the read is
    counted once.

    Args:
      expr: A call, just walked.
      scope: The scope of the call.
    """
    hole = scala_values.source_hole(
        expr, scope.env, args_names=scope.args_names
    )
    match hole:
      case python_values.StrValue(
          parts=(python_values.Hole(source=source, key=key),)
      ) if source in python_values.EXTERNAL_SOURCES:
        default_expr = scala_values.getter_default(expr)
        default = (
            None
            if default_expr is None
            else self._record_value(default_expr, scope)
        )
        record = self._param(
            _ParamSource(source), key, _ParamRole.USE, default, expr
        )
        getter = scala_values.option_getter(expr)
        index = None if getter is None else self._uses.get(id(getter))
        if index is not None and self._params[index].key == key:
          self._params[index] = record
          return
        self._uses[id(expr)] = len(self._params)
        self._params.append(record)

  def _add(self, record: _TemplateRecord | None) -> None:
    if record is not None:
      self._templates.append(record)

  def _call(self, expr: scala_syntax.Apply, scope: _Scope, start: int) -> None:
    """Records a matched Spark call, a notebook run, a Delta write or a view.

    Args:
      expr: The call, just walked.
      scope: The scope of the call.
      start: The index in `_templates` of the first record found in `expr`.
    """
    spark_call = python_extractor.match_spark_call(*_call_chain(expr.fun))
    if spark_call is not None:
      self._spark_call(expr, spark_call, scope)
    if scala_values.dotted_name(expr.fun) == python_extractor.NOTEBOOK_RUN:
      self._notebook_run(expr, scope)
    match expr.fun:
      case scala_syntax.Select(qual=receiver, name=method) if (
          method in _DELTA_WRITES
      ):
        self._delta_write(expr, receiver, method, scope)
      case scala_syntax.Select(qual=receiver, name=method) if (
          method in _TEMP_VIEW_METHODS
      ):
        self._temp_view(expr, receiver, method, scope, start)

  def _spark_call(
      self,
      expr: scala_syntax.Apply,
      call: python_extractor.SparkCall,
      scope: _Scope,
  ) -> None:
    """Records a table or path read or write, or the tables of SQL text.

    A `DeltaTable` opener with one argument takes the name first, without
    the session.

    Args:
      expr: The call.
      call: What it matched.
      scope: The scope of the call.
    """
    index = 0 if len(expr.args) == 1 else call.arg_index
    argument = _call_arg(expr, index, call.keywords)
    if argument is None:
      return
    value = self._evaluate_str(argument, scope)
    line = self._line(expr)
    if call.kind == _TemplateKind.SQL:
      records = self._context.sql_text(value, call.api, line)
      self._templates += records.templates
      self._params += records.params
      return
    attrs: dict[str, object] = {}
    if call.kind == _TemplateKind.PATH:
      attrs["format"] = self._path_format(expr, call, scope)
    self._add(
        self._context.template(
            call.op,
            call.kind,
            value,
            call.api,
            line,
            streaming=call.streaming,
            attrs=attrs,
        )
    )

  def _path_format(
      self,
      expr: scala_syntax.Apply,
      call: python_extractor.SparkCall,
      scope: _Scope,
  ) -> str | None:
    """Returns the format of a path read or write, as a pattern, or None.

    The format is the method's name for `.<format>(path)`, else the argument
    of a `.format(f)` between the reader or writer and the call.

    Args:
      expr: The call.
      call: What it matched.
      scope: The scope of the call.
    """
    method = call.api.rpartition(".")[2]
    if method in _FILE_FORMATS:
      return method
    current = expr.fun
    while True:
      match current:
        case scala_syntax.Apply(fun=scala_syntax.Select(name="format")):
          source = _call_arg(current, 0, _FORMAT_KEYWORDS)
          if source is None:
            return None
          return self._evaluate_str(source, scope).pattern
        case scala_syntax.Select(name=name) if name in _READERS_AND_WRITERS:
          return None
        case scala_syntax.Apply(fun=fun):
          current = fun
        case scala_syntax.Select(qual=qual):
          current = qual
        case _:
          return None

  def _delta_write(
      self,
      expr: scala_syntax.Apply,
      receiver: scala_syntax.Expr,
      method: str,
      scope: _Scope,
  ) -> None:
    """Records `merge`, `update` or `delete` on a `DeltaTable` as a write."""
    handle = self._evaluate(receiver, scope)
    if isinstance(handle, python_values.TableHandle):
      self._add(
          self._context.template(
              _TemplateOp.WRITE,
              _TemplateKind(handle.kind),
              handle.name,
              f"DeltaTable.{method}",
              self._line(expr),
          )
      )

  def _temp_view(
      self,
      expr: scala_syntax.Apply,
      receiver: scala_syntax.Expr,
      method: str,
      scope: _Scope,
      start: int,
  ) -> None:
    """Records a temp view over the DataFrame `receiver`, and registers it.

    Args:
      expr: The call.
      receiver: The DataFrame expression.
      method: The temp view method, e.g. `createOrReplaceTempView`.
      scope: The scope of the call.
      start: The index in `_templates` of the first record found in `expr`.
    """
    name_expr = _call_arg(expr, 0, _VIEW_NAME_KEYWORDS)
    if name_expr is None:
      return
    is_global = method in _GLOBAL_TEMP_VIEW_METHODS
    record = self._context.template(
        _TemplateOp.VIEW,
        _TemplateKind.TABLE,
        self._evaluate_str(name_expr, scope),
        method,
        self._line(expr),
        attrs={"view_type": "global_temp" if is_global else "temp"},
        sources=self._frame(receiver, start, scope),
    )
    if record is None:
      return
    self._templates.append(record)
    self._context.register_temp_view(record, is_global=is_global)

  def _notebook_run(self, expr: scala_syntax.Apply, scope: _Scope) -> None:
    """Records `dbutils.notebook.run(path, timeoutSeconds, arguments)`.

    The arguments are positional or named; a blank path gives a warning.

    Args:
      expr: The call.
      scope: The scope of the call.
    """
    path_expr = _call_arg(expr, 0, _RUN_PATH_KEYWORDS)
    if path_expr is None:
      return
    path = self._evaluate_str(path_expr, scope)
    line = self._line(expr)
    if not path.pattern.strip():
      self._warnings.append(
          f"Line {line}: {python_extractor.NOTEBOOK_RUN} with a blank path"
      )
      return
    timeout = _call_arg(expr, 1, _RUN_TIMEOUT_KEYWORDS)
    arguments = _call_arg(expr, 2, _RUN_ARGUMENTS_KEYWORDS)
    self._calls.append(
        python_extractor.CallRecord(
            path=path,
            timeout=(
                None if timeout is None else self._evaluate_str(timeout, scope)
            ),
            arguments=(
                None
                if arguments is None
                else self._record_value(arguments, scope)
            ),
            api=python_extractor.NOTEBOOK_RUN,
            cell=self._cell.index,
            line=line,
            file=self._cell.file,
        )
    )

  def _param_call(self, expr: scala_syntax.Apply, scope: _Scope) -> None:
    """Records a call that defines or sets a value source as a param."""
    func = scala_values.dotted_name(expr.fun) or ""
    if func in python_extractor.WIDGET_DEFINERS:
      self._param_definition(
          _ParamSource.WIDGET,
          key_expr=_call_arg(expr, 0, _WIDGET_NAME_KEYWORDS),
          role=_ParamRole.DEFINE,
          value_expr=_call_arg(expr, 1, _WIDGET_DEFAULT_KEYWORDS),
          expr=expr,
          scope=scope,
      )
    elif (source := python_extractor.VALUE_SETTERS.get(func)) is not None:
      self._param_definition(
          source,
          key_expr=_call_arg(expr, 0, _SETTER_KEY_KEYWORDS),
          role=_ParamRole.SET,
          value_expr=_call_arg(expr, 1, _SETTER_VALUE_KEYWORDS),
          expr=expr,
          scope=scope,
      )
    elif func in python_extractor.SESSION_SETTERS:
      key, keyword = python_extractor.SESSION_SETTERS[func]
      self._session_setter(expr, key, keyword, scope)

  def _param_definition(
      self,
      source: _ParamSource,
      *,
      key_expr: scala_syntax.Expr | None,
      role: _ParamRole,
      value_expr: scala_syntax.Expr | None,
      expr: scala_syntax.Apply,
      scope: _Scope,
  ) -> None:
    """Records a param defined or set by a call.

    A Spark conf key that is set is added to the unit's conf keys.

    Args:
      source: The param source.
      key_expr: The key argument, or None if the call passes none.
      role: `define` or `set`.
      value_expr: The default or value argument, or None if there is none.
      expr: The call.
      scope: The scope of the call.
    """
    key = (
        None
        if key_expr is None
        else python_values.key_text(self._evaluate_str(key_expr, scope))
    )
    if key is None:
      self._warnings.append(
          f"Line {self._line(expr)}: {source} {role} with a non-literal key"
      )
      return
    if source == _ParamSource.CONF and role == _ParamRole.SET:
      self._context.add_conf_key(key)
    value = (
        None if value_expr is None else self._record_value(value_expr, scope)
    )
    self._params.append(self._param(source, key, role, value, expr))

  def _session_setter(
      self, expr: scala_syntax.Apply, key: str, keyword: str, scope: _Scope
  ) -> None:
    """Applies `spark.catalog.setCurrentDatabase/Catalog`; skips a blank name.

    Like `USE CATALOG`, `setCurrentCatalog` also resets the current database to
    `default`.

    Args:
      expr: The call.
      key: `current_database` or `current_catalog`.
      keyword: The parameter name the name can be passed by.
      scope: The scope of the call.
    """
    argument = _call_arg(expr, 0, frozenset({keyword}))
    if argument is None:
      return
    value = self._evaluate_str(argument, scope)
    if not value.pattern.strip():
      self._warnings.append(
          f"Line {self._line(expr)}: {key} set to a blank name"
      )
      return
    self._set_session(key, value, expr)
    if key == sql_extractor.CURRENT_CATALOG:
      default = python_values.StrValue((sql_extractor.DEFAULT_DATABASE,))
      self._set_session(sql_extractor.CURRENT_DATABASE, default, expr)

  def _set_session(
      self, key: str, value: python_values.StrValue, expr: scala_syntax.Expr
  ) -> None:
    """Sets the session's current catalog or database, and records it."""
    self._context.set_session(key, value)
    self._params.append(
        self._param(_ParamSource.SESSION, key, _ParamRole.SET, value, expr)
    )

  def _frame(
      self, expr: scala_syntax.Expr, start: int, scope: _Scope
  ) -> _Frame:
    """Returns the read and SQL records that the DataFrame of `expr` uses.

    Args:
      expr: An expression just walked.
      start: The index in `_templates` of the first record found in `expr`.
      scope: The scope of `expr`.

    Returns:
      See `python_extractor.frame_sources`; `()` when `expr` calls an action
      that returns rows or a value.
    """
    if _is_scalar(expr):
      return ()
    return python_extractor.frame_sources(
        self._templates[start:], _names(expr), scope.frames
    )


def _parameter_scope(
    scope: _Scope, params: Sequence[scala_syntax.Param], *, main: bool = False
) -> _Scope:
  """Returns a nested scope where each parameter is bound.

  A parameter typed `Config` is a root Typesafe config, and any other is an
  `arg:` hole. The `args: Array[String]` parameter of a `main` method makes
  `args(i)` an `argv:` hole; a parameter hides an outer `args` of that kind.

  Args:
    scope: The enclosing scope.
    params: The parameters.
    main: Whether they are the parameters of a `main` method.
  """
  names = frozenset(param.name for param in params)
  main_args = frozenset(
      param.name
      for param in params
      if main and _type_text(param) == _MAIN_ARGS_TYPE
  )
  nested = scope.child(args_names=(scope.args_names - names) | main_args)
  for param in params:
    value: scala_values.ScalaValue
    if _type_text(param) in _CONFIG_TYPES:
      value = scala_values.ConfigHandle("")
    else:
      value = python_values.StrValue((python_values.Hole("arg", param.name),))
    nested.define(param.name, value)
  return nested


def _type_text(param: scala_syntax.Param) -> str:
  """Returns the type of `param` as written, without whitespace."""
  return "".join(param.type_text.split())


def _call_chain(
    fun: scala_syntax.Expr,
) -> tuple[str | None, tuple[str, ...]]:
  """Returns the root name and the member names of a call chain.

  For example `df.write.mode("overwrite").saveAsTable` gives
  `("df", ("write", "mode", "saveAsTable"))`.

  Args:
    fun: The `fun` of a `scala_syntax.Apply`.

  Returns:
    The name the chain starts from, or None if it starts from another
    expression; and the member names in source order.
  """
  methods: list[str] = []
  current = fun
  while True:
    match current:
      case scala_syntax.Select(qual=qual, name=name):
        methods.append(name)
        current = qual
      case scala_syntax.Apply(fun=inner):
        current = inner
      case scala_syntax.Name(name=name):
        return name, tuple(reversed(methods))
      case _:
        return None, tuple(reversed(methods))


def _call_arg(
    apply: scala_syntax.Apply, index: int, keywords: frozenset[str]
) -> scala_syntax.Expr | None:
  """Returns a `name = value` argument with a name in `keywords`, else one.

  Args:
    apply: The call.
    index: The position of the argument among the positional arguments before
      the first named one.
    keywords: The parameter names the argument can be passed by.

  Returns:
    The argument's value, or None if the call does not pass it.
  """
  for arg in apply.args:
    if isinstance(arg, scala_syntax.NamedArg) and arg.name in keywords:
      return arg.value
  positional = list(
      itertools.takewhile(
          lambda arg: not isinstance(arg, scala_syntax.NamedArg), apply.args
      )
  )
  return positional[index] if index < len(positional) else None


def _is_scalar(expr: scala_syntax.Expr) -> bool:
  """Returns whether `expr` calls an action that returns rows or a value.

  The action may be anywhere in the call chain, e.g. `df.first().getString(0)`
  or `df.collect()(0)`. `count` after a grouping such as `groupBy` returns a
  DataFrame, so it is not one.

  Args:
    expr: The expression.
  """
  _, methods = _call_chain(expr)
  return any(
      method in _SCALAR_METHODS
      and not (method == "count" and index and methods[index - 1] in _GROUPINGS)
      for index, method in enumerate(methods)
  )


def _children(expr: scala_syntax.Expr) -> tuple[scala_syntax.Expr, ...]:
  """Returns the sub-expressions of `expr`, also those of its statements."""
  match expr:
    case scala_syntax.Select(qual=qual):
      return (qual,)
    case scala_syntax.Apply(fun=fun, args=args):
      return (fun, *args)
    case scala_syntax.NamedArg(value=value):
      return (value,)
    case scala_syntax.Infix(left=left, right=right):
      return (left, right)
    case scala_syntax.Interp(parts=parts):
      return tuple(part for part in parts if not isinstance(part, str))
    case scala_syntax.Tuple(items=items):
      return items
    case scala_syntax.Unknown(children=children):
      return children
    case scala_syntax.New(constructor=constructor, body=body):
      return (constructor, *_statement_exprs(body))
    case scala_syntax.Block(stmts=stmts):
      return tuple(_statement_exprs(stmts))
  return ()


def _statement_exprs(
    stmts: Sequence[scala_syntax.Stmt],
) -> Iterator[scala_syntax.Expr]:
  """Yields the expressions of `stmts`, also of nested definitions."""
  for stmt in stmts:
    match stmt:
      case scala_syntax.ValDef(expr=expr) | scala_syntax.DefDef(body=expr):
        if expr is not None:
          yield expr
      case scala_syntax.ExprStmt(expr=expr):
        yield expr
      case scala_syntax.TemplateDef(body=body):
        yield from _statement_exprs(body)


def _names(expr: scala_syntax.Expr) -> Iterator[str]:
  """Yields the names used anywhere in `expr`, left to right.

  A selection chain such as `Obj.df` gives its dotted name before the names
  inside it, so the frame of an object member is found.

  Args:
    expr: The expression.
  """
  pending = [expr]  # A stack, so recursion depth does not limit the walk.
  while pending:
    current = pending.pop()
    if (dotted := scala_values.dotted_name(current)) is not None:
      yield dotted
    pending.extend(reversed(_children(current)))


def _unknown(expr: scala_syntax.Expr) -> python_values.StrValue:
  """Returns an `unknown:` hole for `expr`, its whitespace runs collapsed."""
  return python_values.unknown_text(" ".join(expr.text.split()))


def _unknown_name(name: str) -> python_values.StrValue:
  """Returns `unknown:<name>`, for a name that a `def` or an `object` binds."""
  return python_values.StrValue((python_values.Hole("unknown", name),))
