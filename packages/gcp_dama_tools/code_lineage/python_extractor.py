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

"""Finds table and path I/O, views and SQL text in the cells of a unit.

`extract_python` walks the `PYTHON` and `SQL` cells of one code unit in
notebook order with one environment, session and set of temp views, so a
variable assigned in an earlier cell is folded into a later table name, a `USE`
in either language applies to the later cells, and a temp view created in
either language stands for its sources in later reads. Each SQL cell (a
`%sql` cell, a SQL notebook, a `.sql` file or a DBSQL query) goes through
`sql_extractor.extract_sql`: its table and path reads and writes become
template records with `api` `sql.<statement>` (e.g. `sql.insert`) and the line
of their statement, and a statement that cannot be extracted becomes an
`op: sql` record with its `error`. `USE` sets the session, and `SET k = v`,
`DECLARE`, `SET VAR` and `CREATE WIDGET` give `conf`, `sql_var` and `widget`
params; the conf keys set so far (also by `spark.conf.set`) make `${k}` a
`conf:` hole. SQL records get the session values set before them. A DBSQL
query starts with its own catalog and schema as the session. In Python cells,
statements are walked in straight-line order,
including the bodies of `if`, `for`, `while`, `try` and `with`: the last
assignment wins, whichever branch it is in. Function and lambda bodies are
walked where they are defined, with their arguments as `arg:` holes; they,
class bodies and comprehensions keep their assignments local. A `def` whose
records have an `arg:` hole, or that calls another `def` of the unit, is walked
again at each call of it by name outside such a body: its parameters are bound
to the call's folded positional arguments, then keywords, then its defaults,
and its records go to the outermost call site with the helper's name as the
`function` attr. Calls are followed 3 deep, and a unit specialises at most 256
calls (one warning past that). The records walked at the `def` are then
dropped, unless a call of it was not specialised (`*a` or `**k`, too deep, or
past the budget); an uncalled `def` keeps them. A call of a `def` whose
returns all fold to one string (e.g. `return f"{root}/{t}"`) folds to it, with
its parameters bound the same way. Before each cell, the helpers that the
`%run` targets before it define (`run_functions`) are bound like `def`s of the
unit. A name bound to a value that cannot be folded (tuple unpacking, `for`,
`with ... as`, `except ... as`, comprehension and `case` targets, imports, `def`
and `class` names) becomes an `unknown:` hole. `d["k"] = v`, `d.update({...})`
and `d.update(k=v)` set items of a dict bound to a name that no other name
(here or in an enclosing scope) holds; any other mutation, e.g. through
`d[k] += v`, `del d[k]`, an alias or `d.append(...)`, makes the container
unknown, including on `json.loads` or `widgets.getAll()` values.

Matched calls:

-   reads: `spark.table(x)`, and `.table(x)` after `read` or `readStream`;
-   writes: `.saveAsTable(x)` and `.insertInto(x)` after `write`,
    `.writeTo(x)`, and `.table(x)` or `.toTable(x)` after `writeStream`;
-   SQL text: `spark.sql(q)` and `<x>.sparkSession.sql(q)`; the folded text
    goes through `sql_extractor.extract_sql` (its Python holes kept as typed
    holes), and each table or path gives a record with `api`
    `<call>.<statement>` (e.g. `spark.sql.insert`) at the call's line; a
    statement that cannot be extracted gives an `op: sql` record with `error`;
-   paths: `.load(p)` or `.<format>(p)` after `read` or `readStream`, and
    `.save(p)` or `.<format>(p)` after `write`, for the formats in
    `_FILE_FORMATS`;
-   Delta: `DeltaTable.forName(spark, x)` and `forPath(spark, p)` read, and
    `.merge`, `.update` or `.delete` on such a table (chained, after `.alias`,
    or through a variable) writes it;
-   temp views: `.createOrReplaceTempView(v)` and `.createTempView(v)` give a
    `view` record whose `sources` are the reads and SQL text the DataFrame came
    from; a later read of `v` points to those sources instead;
-   DLT and Lakeflow: `@dlt.table`, `@dp.table` and `@dp.materialized_view`
    write, and `@dlt.view` views, the table named by `name=` (else the
    function's name); `dlt.read`, `dlt.read_stream`, `dp.read` and
    `dp.read_stream` read. Import aliases of `dlt` and `pyspark.pipelines` are
    followed.

The table, path, view or SQL argument (first positional, or a keyword such as
`tableName=`, `path=` or `sqlQuery=`) is folded with
`python_values.evaluate_str`. A `for` loop over a list or tuple of literal
strings walks its body once per string, with the loop variable bound to it
(`loop_var` attr); other loops are walked once. Records inside a `def` that is
passed to `.foreachBatch(...)` anywhere in the unit get `foreach_batch` and
`streaming` attrs.

`dbutils.notebook.run(path, timeout_seconds, arguments)` gives a `CallRecord`
with the folded path, timeout and arguments, so a path or argument dict built
in an earlier cell is followed.

Value sources become `ParamRecord`s: widgets defined with
`dbutils.widgets.text/dropdown/combobox/multiselect` (with their default),
`spark.conf.set`, `dbutils.jobs.taskValues.set`, `dbutils.fs.mount(source,
mount_point)` (a `mount` param keyed by the literal mount point and set to the
folded source), argparse `add_argument`, each
read of a source that `python_values.source_hole` maps (a `use`, wherever the
expression is), the params of SQL statements, and the session catalog and
database that `USE` (in a SQL cell or `spark.sql` text),
`spark.catalog.setCurrentDatabase` and `setCurrentCatalog` set. Later
templates get the session values as `current_database`/`current_catalog`
attrs; a function body starts from them and keeps its own changes. At the end,
each top-level string, dict or list variable becomes a `var` definition.

Cells in another language (e.g. Scala) go, in the same notebook order, to the
`CellExtractor` that `extractors` gives for their language. Each such cell
gets a `CellContext` over the unit's session, temp views and conf keys, so a
`USE`, a temp view or a conf key set in any language applies to the later
cells in every language, as in one Spark session. `match_spark_call` matches
its call chains with the rules above, so its records get the same `api` names.
"""

import ast
import collections
from collections.abc import Callable, Iterable, Mapping, MutableMapping, Sequence
import dataclasses
import enum
import itertools
import types
from typing import NamedTuple, Protocol

from . import notebook_splitter
from . import python_values
from . import sql_extractor
from . import sql_holes

# The `api` of a record from a SQL cell, and the prefix of `sql.<statement>`.
SQL_CELL_API = "sql"
_TABLE_KEYWORDS = frozenset({"tableName", "name", "table", "tableOrViewName"})
_SQL_KEYWORDS = frozenset({"sqlQuery"})
_PATH_KEYWORDS = frozenset({"path"})
# Reader and writer methods named after a file format; they take a path.
_FILE_FORMATS = sql_extractor.FILE_FORMATS
_DELTA_WRITES = frozenset({"merge", "update", "delete"})
# The `api` of a notebook call record.
NOTEBOOK_RUN = "dbutils.notebook.run"
# The schema that holds global temp views (`global_temp.<view>`).
_GLOBAL_TEMP_SCHEMA = "global_temp"
_GLOBAL_TEMP_VIEW_METHOD = "createOrReplaceGlobalTempView"
_TEMP_VIEW_METHODS = frozenset({
    _GLOBAL_TEMP_VIEW_METHOD,
    "createOrReplaceTempView",
    "createTempView",
    "registerTempTable",
})
# DataFrame actions and conversions that return a scalar, Row, list or pandas
# object rather than a Spark DataFrame.
_SCALAR_FRAME_METHODS = frozenset({
    "collect",
    "count",
    "first",
    "head",
    "isEmpty",
    "tail",
    "take",
    "toLocalIterator",
    "toPandas",
})
# Names taken as the DLT or Lakeflow module, mapped to the name used in `api`;
# an import alias of either module adds its name.
_DLT_ROOTS = types.MappingProxyType({"dlt": "dlt", "dp": "dp"})
_DLT_WRITE_DECORATORS = frozenset({"table", "materialized_view"})
_DLT_VIEW_DECORATORS = frozenset({"view"})
# DLT read functions, and whether they read a stream.
_DLT_READS = types.MappingProxyType(
    {"read": False, "readStream": True, "read_stream": True}
)
# Dict and list methods that change the container they are called on.
_MUTATING_METHODS = frozenset({
    "append",
    "clear",
    "extend",
    "insert",
    "pop",
    "popitem",
    "remove",
    "reverse",
    "setdefault",
    "sort",
    "update",
})
# Calls `<definer>(name, defaultValue, ...)` that define a widget.
WIDGET_DEFINERS = frozenset({
    "dbutils.widgets.combobox",
    "dbutils.widgets.dropdown",
    "dbutils.widgets.multiselect",
    "dbutils.widgets.text",
})
_CURRENT_DATABASE = sql_extractor.CURRENT_DATABASE
_CURRENT_CATALOG = sql_extractor.CURRENT_CATALOG
# Calls that set the session catalog or database: the key and the keyword.
SESSION_SETTERS = types.MappingProxyType({
    "spark.catalog.setCurrentDatabase": (_CURRENT_DATABASE, "dbName"),
    "spark.catalog.setCurrentCatalog": (_CURRENT_CATALOG, "catalogName"),
})
# Calls `<setter>(key, value)` that set a value source.
VALUE_SETTERS = types.MappingProxyType({
    "spark.conf.set": python_values.ParamSource.CONF,
    "dbutils.jobs.taskValues.set": python_values.ParamSource.TASK_VALUE,
})
# The call `dbutils.fs.mount(source, mount_point, ...)` that mounts storage.
_MOUNT = "dbutils.fs.mount"
# Getter calls that take an optional fallback default: `(index, keyword)`.
_GETTER_DEFAULTS = types.MappingProxyType({
    "dbutils.widgets.getArgument": (1, "defaultValue"),
    "getArgument": (1, "defaultValue"),
    "spark.conf.get": (1, "default"),
    "os.getenv": (1, "default"),
    "os.environ.get": (1, "default"),
    "dbutils.jobs.taskValues.get": (2, "default"),
})


class _Location(NamedTuple):
  """Where a top-level variable was last assigned, or a SQL statement is."""

  cell: int
  line: int
  file: str | None


class TemplateOp(enum.StrEnum):
  """What a template's code does with the table, path or text."""

  READ = "read"
  WRITE = "write"
  SQL = "sql"
  VIEW = "view"
  CALL = "call"


class TemplateKind(enum.StrEnum):
  """What a template's pattern names."""

  TABLE = "table"
  PATH = "path"
  SQL = "sql"


class ParamRole(enum.StrEnum):
  """What a cell does with a value source."""

  DEFINE = "define"
  SET = "set"
  USE = "use"


# The keywords that can pass the name argument, by template kind.
_API_KEYWORDS = types.MappingProxyType({
    TemplateKind.TABLE: _TABLE_KEYWORDS,
    TemplateKind.PATH: _PATH_KEYWORDS,
    TemplateKind.SQL: _SQL_KEYWORDS,
})
# Path I/O, by reader or writer attribute: what it does, and the method that
# takes a path in any format.
_PATH_SOURCES = types.MappingProxyType({
    "readStream": (TemplateOp.READ, "load"),
    "read": (TemplateOp.READ, "load"),
    "write": (TemplateOp.WRITE, "save"),
})
_PATH_VERBS = frozenset(verb for _, verb in _PATH_SOURCES.values())
# `DeltaTable` openers and the kind of name they take (after the session).
_DELTA_OPENERS = types.MappingProxyType({
    "DeltaTable.forName": TemplateKind.TABLE,
    "DeltaTable.forPath": TemplateKind.PATH,
})
# Template attrs that only some records have.
OPTIONAL_TEMPLATE_ATTRS = frozenset({
    "format",
    "foreach_batch",
    "loop_var",
    "dlt",
    "view_type",
    "via_temp_view",
    "error",
    "location",
    "ddl",
    "materialized",
    "function",
})
# How many nested helper calls are specialised (`f1` -> `f2` -> `f3`).
_MAX_CALL_DEPTH = 3
# How many helper calls a unit specialises; later ones keep generic records.
_MAX_SPECIALIZED_CALLS = 256


@dataclasses.dataclass(frozen=True)
class TemplateRecord:
  """A table or path read or write, a view, or SQL text, in a cell.

  Attributes:
    op: What the call or SQL statement does.
    kind: What `value` names.
    value: The folded table name, path, view name or SQL text.
    api: The matched call, e.g. `spark.table` or `write.saveAsTable`; for SQL,
      `<call>.<statement>` (e.g. `sql.insert` in a SQL cell, `spark.sql.insert`
      for `spark.sql` text), or the call alone (`sql`, `spark.sql`) for a
      statement that could not be extracted.
    cell: The `Cell.index` of the cell.
    line: The line of the call or SQL statement, numbered like
      `Cell.start_line`.
    file: The `Cell.file` of the cell.
    attrs: Extra template attributes: `streaming` (a bool), the
      `current_database` and `current_catalog` patterns set by an earlier `USE`
      (None if none was), and, when they apply, `format`, `foreach_batch`,
      `loop_var`, `dlt`, `view_type`, `via_temp_view`, `function` (the helper a
      record of a specialised call comes from), and for SQL `error`, `location`,
      `ddl` and `materialized`. A read-only copy, left out of the hash.
    sources: For a `view`, the read and SQL records its DataFrame (or SQL query)
      came from. For a read of a temp view, the view's sources: the read stands
      for them and gets no Template node of its own. Left out of comparisons.
  """

  op: TemplateOp
  kind: TemplateKind
  value: python_values.StrValue
  api: str
  cell: int
  line: int
  file: str | None
  attrs: Mapping[str, object] = dataclasses.field(
      default_factory=dict, hash=False
  )
  sources: tuple["TemplateRecord", ...] = dataclasses.field(
      default=(), compare=False
  )

  def __post_init__(self) -> None:
    object.__setattr__(self, "attrs", types.MappingProxyType(dict(self.attrs)))

  @property
  def is_view_alias(self) -> bool:
    """Whether this is a read of a temp view that stands for its sources."""
    return self.op == TemplateOp.READ and bool(self.sources)


@dataclasses.dataclass(frozen=True)
class ParamRecord:
  """A value source that a Python or SQL cell defines, sets or reads.

  Attributes:
    source: Where the value comes from.
    key: The key within `source`, e.g. a widget name or `current_database`.
    role: Whether the cell defines the source (maybe with a default), sets it,
      or reads it.
    value: The default (from a definition or a getter's fallback argument) or
      the value set; None when there is none.
    cell: The `Cell.index` of the cell.
    line: The line, numbered like `Cell.start_line`.
    file: The `Cell.file` of the cell.
  """

  source: python_values.ParamSource
  key: str
  role: ParamRole
  value: python_values.Value | None
  cell: int
  line: int
  file: str | None


@dataclasses.dataclass(frozen=True)
class CallRecord:
  """A `dbutils.notebook.run(path, timeout_seconds, arguments)` call.

  Attributes:
    path: The folded notebook path.
    timeout: The folded timeout, or None if the call passes none.
    arguments: The folded arguments (usually a dict), or None if none.
    api: The matched call, `dbutils.notebook.run`.
    cell: The `Cell.index` of the cell.
    line: The line of the call, numbered like `Cell.start_line`.
    file: The `Cell.file` of the cell: the calling notebook's path.
  """

  path: python_values.StrValue
  timeout: python_values.StrValue | None
  arguments: python_values.Value | None
  api: str
  cell: int
  line: int
  file: str | None


@dataclasses.dataclass(frozen=True, eq=False)
class HelperFunction:
  """A `def` whose body is walked again at each call of it, with its arguments.

  Compared by identity: each walk of a `def` statement gives its own.

  Attributes:
    node: The `def`.
    marker: The `unknown:<name>` value the `def` binds its name to; a call
      `<name>(...)` calls this helper only while its scope binds the name to
      this very object.
    cell: The cell of the `def`.
    defaults: Each parameter's folded default, or its `arg:<name>` hole when it
      has none, by parameter name.
    env: The variables that an enclosing function binds at the `def` (none at
      the top level); at a call they win over the module's variables. A
      read-only copy.
    callees: The names it calls, e.g. `f` for `f(x)`.
    generic_records: The records of its body walked at the `def`, with its
      parameters as `arg:` holes.
    warnings: The warnings of that walk; the walk of a call adds only others
      (e.g. for an argument that folds to a blank name).
    parameterized: Whether a record in `generic_records` has an `arg:` hole.
    returns: The value that every `return` of its body folds to, with its
      parameters as `arg:` holes; None if they differ, a `return` gives no
      string (e.g. a DataFrame) or there is none.
    outer_reads: The values, at the `def`, of the enclosing scope's names that
      its body reads; `returns` folded them. A read-only copy.
  """

  node: ast.FunctionDef | ast.AsyncFunctionDef
  marker: python_values.StrValue
  cell: notebook_splitter.Cell
  defaults: Mapping[str, python_values.Value]
  env: Mapping[str, python_values.Value]
  callees: frozenset[str]
  generic_records: tuple[TemplateRecord, ...]
  warnings: tuple[str, ...]
  parameterized: bool
  returns: python_values.StrValue | None
  outer_reads: Mapping[str, python_values.Value]

  def __post_init__(self) -> None:
    for name in ("defaults", "env", "outer_reads"):
      copy = types.MappingProxyType(dict(getattr(self, name)))
      object.__setattr__(self, name, copy)


@dataclasses.dataclass(frozen=True)
class PythonExtraction:
  """What `extract_python` found in one code unit.

  Attributes:
    templates: The records, in cell order and, within a cell, in the order the
      walk finishes their calls (inner calls first).
    params: The value sources: widgets, Spark conf, environment variables,
      arguments, task values, SQL session variables and the session
      catalog/database, in walk order, then a `var` definition per exported
      top-level variable.
    env: The top-level variables bound at the end of the last cell. A read-only
      copy, left out of the hash.
    warnings: Why cells were skipped, and why calls gave no record.
    cells_failed: The number of Python cells that could not be parsed.
    temp_views: The last `view` record of each temp view (created in Python or
      SQL), by lower-case name; a global temp view as `global_temp.<name>`. A
      read-only copy, left out of the hash.
    calls: The `dbutils.notebook.run` calls, in walk order.
    sql_statements: The number of statements in the SQL cells, in the
      `spark.sql` texts and in the SQL texts of `CellContext.sql_text`. A
      helper's texts count once, as walked at its `def`, however often it is
      called.
    sql_statements_failed: How many of them could not be extracted.
    sql_statements_ignored: How many of them are admin or maintenance
      statements, which give no records.
    cells_failed_by_language: The number of cells that a `CellExtractor` failed,
      by `Language` value (e.g. `SCALA`). A read-only copy, left out of the
      hash.
    functions: The helpers that the top-level names bind at the end, by name,
      for the units that `%run` this one (see `run_functions`). A read-only
      copy, left out of the hash.
  """

  templates: tuple[TemplateRecord, ...]
  params: tuple[ParamRecord, ...]
  env: Mapping[str, python_values.Value] = dataclasses.field(hash=False)
  warnings: tuple[str, ...]
  cells_failed: int
  temp_views: Mapping[str, TemplateRecord] = dataclasses.field(
      default_factory=dict, hash=False
  )
  calls: tuple[CallRecord, ...] = ()
  sql_statements: int = 0
  sql_statements_failed: int = 0
  sql_statements_ignored: int = 0
  cells_failed_by_language: Mapping[str, int] = dataclasses.field(
      default_factory=dict, hash=False
  )
  functions: Mapping[str, HelperFunction] = dataclasses.field(
      default_factory=dict, hash=False
  )

  def __post_init__(self) -> None:
    for name in ("env", "temp_views", "cells_failed_by_language", "functions"):
      copy = types.MappingProxyType(dict(getattr(self, name)))
      object.__setattr__(self, name, copy)


@dataclasses.dataclass(frozen=True)
class CellRecords:
  """What a `CellExtractor` found in one cell.

  Attributes:
    templates: The template records, in walk order.
    params: The param records, in walk order.
    calls: The `dbutils.notebook.run` call records, in walk order.
    warnings: Why the cell, or a call in it, gave no record.
    failed: Whether the cell could not be extracted (e.g. it does not parse).
      Its records, temp views, conf keys, session changes and SQL statement
      counts are dropped, and it is counted in
      `PythonExtraction.cells_failed_by_language`.
  """

  templates: tuple[TemplateRecord, ...] = ()
  params: tuple[ParamRecord, ...] = ()
  calls: tuple[CallRecord, ...] = ()
  warnings: tuple[str, ...] = ()
  failed: bool = False


class SparkCall(NamedTuple):
  """A Spark call that a call chain makes; see `match_spark_call`.

  Attributes:
    op: What the call does.
    kind: What the name argument names.
    api: The `api` attr, e.g. `read.load` or `DeltaTable.forName`.
    streaming: Whether the call reads or writes a stream.
    arg_index: The position of the name argument (1 for the `DeltaTable`
      openers, which take the session first).
    keywords: The parameter names the name argument can be passed by.
  """

  op: TemplateOp
  kind: TemplateKind
  api: str
  streaming: bool
  arg_index: int
  keywords: frozenset[str]


def match_spark_call(
    root: str | None, methods: Sequence[str]
) -> SparkCall | None:
  """Returns the Spark call that a call chain makes, or None.

  The rules are those of Python cells, without DLT. For example
  `spark.read.format(f).load(p)` is root `spark` and methods
  `("read", "format", "load")`: a path read with `api` `read.load`.

  Args:
    root: The name the chain starts from, or None if it starts from another
      expression.
    methods: The member names of the chain, in source order.
  """
  api = _match_api(root, tuple(methods), {})
  if api is None:
    return None
  return SparkCall(
      op=api.op,
      kind=api.kind,
      api=api.name,
      streaming=api.streaming,
      arg_index=api.arg_index,
      keywords=_API_KEYWORDS[api.kind],
  )


class _Api(NamedTuple):
  """A matched Spark call: what it does, and where its name argument is.

  Attributes:
    op: What the call does.
    kind: What the name argument names.
    name: The `api` attr, e.g. `read.load`.
    streaming: Whether the call reads or writes a stream.
    arg_index: The position of the name argument (1 for `DeltaTable` openers,
      which take the session first).
    dlt: Whether the call is a DLT or Lakeflow read.
  """

  op: TemplateOp
  kind: TemplateKind
  name: str
  streaming: bool = False
  arg_index: int = 0
  dlt: bool = False


@dataclasses.dataclass
class _SqlCounts:
  """The statement counts of the SQL texts of a unit.

  Attributes:
    statements: All statements.
    failed: Statements that could not be extracted.
    ignored: Admin and maintenance statements, which give no records.
  """

  statements: int = 0
  failed: int = 0
  ignored: int = 0

  def add(self, statements: Sequence[sql_extractor.SqlStatement]) -> None:
    """Counts `statements`."""
    self.statements += len(statements)
    self.failed += sum(s.error is not None for s in statements)
    self.ignored += sum(s.is_ignored for s in statements)


@dataclasses.dataclass
class _Specializations:
  """The helper calls of a unit so far.

  Attributes:
    called: The helpers with a specialised call.
    unspecialized: The helpers with a call that was not specialised; they keep
      their generic records.
    calls: How many calls were to be specialised; those past
      `_MAX_SPECIALIZED_CALLS` were not.
  """

  called: set[HelperFunction] = dataclasses.field(default_factory=set)
  unspecialized: set[HelperFunction] = dataclasses.field(default_factory=set)
  calls: int = 0

  def copy(self) -> "_Specializations":
    return _Specializations(
        set(self.called), set(self.unspecialized), self.calls
    )


@dataclasses.dataclass
class _UnitState:
  """What the walkers of one unit share, across cells and scopes.

  Attributes:
    foreach_batch: The names passed to `.foreachBatch(...)` in the unit.
    bound_at: Where each top-level variable was last assigned.
    temp_views: The last `view` record of each temp view, by lower-case name; a
      global temp view as `global_temp.<name>`.
    dlt_roots: The names bound to the DLT or Lakeflow module, mapped to the name
      used in `api`.
    sql_counts: The statement counts of the SQL cells and `spark.sql` texts.
    conf_keys: The Spark conf keys set so far, by `spark.conf.set` or SQL `SET k
      = v`.
    functions: The helpers defined so far, by `id()` of their `marker`.
    specializations: The helper calls so far.
  """

  foreach_batch: frozenset[str] = frozenset()
  bound_at: dict[str, _Location] = dataclasses.field(default_factory=dict)
  temp_views: dict[str, TemplateRecord] = dataclasses.field(
      default_factory=dict
  )
  dlt_roots: dict[str, str] = dataclasses.field(
      default_factory=lambda: dict(_DLT_ROOTS)
  )
  sql_counts: _SqlCounts = dataclasses.field(default_factory=_SqlCounts)
  conf_keys: set[str] = dataclasses.field(default_factory=set)
  functions: dict[int, HelperFunction] = dataclasses.field(default_factory=dict)
  specializations: _Specializations = dataclasses.field(
      default_factory=_Specializations
  )


def _temp_view_alias(
    unit: _UnitState,
    op: TemplateOp,
    kind: TemplateKind,
    name: python_values.StrValue,
) -> TemplateRecord | None:
  """Returns the temp view that a table read of `name` stands for, or None."""
  if op != TemplateOp.READ or kind != TemplateKind.TABLE:
    return None
  return unit.temp_views.get(name.pattern.lower())


def _register_temp_view(
    unit: _UnitState, record: TemplateRecord, *, is_global: bool = False
) -> None:
  """Registers `record` as the latest definition of its temp view.

  Args:
    unit: The unit's state.
    record: The `view` record.
    is_global: Whether it is a global temp view, which reads name only as
      `global_temp.<name>`.
  """
  name = record.value.pattern.lower()
  if is_global:
    name = f"{_GLOBAL_TEMP_SCHEMA}.{name}"
  unit.temp_views[name] = record


def frame_sources(
    records: Iterable[TemplateRecord],
    names: Iterable[str],
    frames: Mapping[str, tuple[TemplateRecord, ...]],
) -> tuple[TemplateRecord, ...]:
  """Returns the read and SQL records that a DataFrame expression uses.

  Args:
    records: The records found while walking the expression.
    names: The names the expression uses.
    frames: The read and SQL records each name's DataFrame came from.

  Returns:
    The read and SQL records in `records` (a read of a temp view as the view's
    sources), then the frames of `names`, without repeats.
  """
  sources: list[TemplateRecord] = []
  for record in records:
    if record.is_view_alias:
      sources += record.sources
    elif record.op in (TemplateOp.READ, TemplateOp.SQL):
      sources.append(record)
  for name in names:
    sources += frames.get(name, ())
  # By `id()`: equal records (e.g. from an unrolled loop) are distinct.
  return tuple({id(source): source for source in sources}.values())


def _new_template(
    op: TemplateOp,
    kind: TemplateKind,
    value: python_values.StrValue,
    api: str,
    location: _Location,
    session: Mapping[str, str],
    unit: _UnitState,
    *,
    streaming: bool = False,
    attrs: Mapping[str, object] | None = None,
    context: Mapping[str, object] | None = None,
    sources: tuple[TemplateRecord, ...] = (),
) -> TemplateRecord | None:
  """Returns a template record with the session attrs, or None if blank.

  A table read of a registered temp view gets `via_temp_view` and stands for
  the view's sources.

  Args:
    op: What the code does.
    kind: What `value` names.
    value: The folded name, path or text.
    api: The matched call.
    location: Where the record goes.
    session: The current catalog and database patterns.
    unit: The unit's shared state; its temp views are read.
    streaming: Whether the call reads or writes a stream.
    attrs: Extra attrs.
    context: The attrs of the enclosing scope, e.g. `loop_var`; they win over
      `attrs`.
    sources: For a view, the records its DataFrame came from.

  Returns:
    The record, or None if `value` is blank.
  """
  if not value.pattern.strip():
    return None
  all_attrs = {
      "streaming": streaming,
      _CURRENT_DATABASE: session.get(_CURRENT_DATABASE),
      _CURRENT_CATALOG: session.get(_CURRENT_CATALOG),
      **(attrs or {}),
      **(context or {}),
  }
  view = _temp_view_alias(unit, op, kind, value)
  if view is not None:
    all_attrs["via_temp_view"] = view.value.pattern
    sources = view.sources
  return TemplateRecord(
      op=op,
      kind=kind,
      value=value,
      api=api,
      cell=location.cell,
      line=location.line,
      file=location.file,
      attrs=all_attrs,
      sources=sources,
  )


def _blank_name_warning(line: int, api: str) -> str:
  return f"Line {line}: {api} with a blank name"


class CellContext:
  """The unit state that a `CellExtractor` shares with the other cells.

  `extract_python` makes one per cell; extractors only use its properties and
  methods. They read and update the session (current catalog and database),
  temp views and conf keys that the cells of every language share, as in one
  Spark session.
  """

  def __init__(
      self,
      cell: notebook_splitter.Cell,
      unit: _UnitState,
      session: MutableMapping[str, str],
  ) -> None:
    """Initializes the context.

    Args:
      cell: The cell being extracted.
      unit: The unit's shared state (also its SQL statement counts); updated in
        place.
      session: The current catalog and database patterns; updated in place.
    """
    self._cell = cell
    self._unit = unit
    self._session = session
    self._warnings: list[str] = []

  @property
  def session(self) -> Mapping[str, str]:
    """The current `current_catalog` and `current_database` patterns."""
    return types.MappingProxyType(self._session)

  @property
  def warnings(self) -> tuple[str, ...]:
    """Why the helpers gave no record, e.g. for a blank name."""
    return tuple(self._warnings)

  def template(
      self,
      op: TemplateOp,
      kind: TemplateKind,
      value: python_values.StrValue,
      api: str,
      line: int,
      *,
      streaming: bool = False,
      attrs: Mapping[str, object] | None = None,
      sources: tuple[TemplateRecord, ...] = (),
  ) -> TemplateRecord | None:
    """Returns a template record of the cell, with the session attrs.

    A table read of a registered temp view gets `via_temp_view` and stands for
    the view's sources.

    Args:
      op: What the code does.
      kind: What `value` names.
      value: The folded name, path or text.
      api: The matched call, e.g. `spark.table`.
      line: The line of the call, numbered like `Cell.start_line`.
      streaming: Whether the call reads or writes a stream.
      attrs: Extra attrs, e.g. `format`.
      sources: For a view, the records its DataFrame came from.

    Returns:
      The record, or None (with a warning) if `value` is blank.
    """
    location = _Location(self._cell.index, line, self._cell.file)
    record = _new_template(
        op,
        kind,
        value,
        api,
        location,
        self._session,
        self._unit,
        streaming=streaming,
        attrs=attrs,
        sources=sources,
    )
    if record is None:
      self._warnings.append(_blank_name_warning(line, api))
    return record

  def register_temp_view(
      self, record: TemplateRecord, *, is_global: bool = False
  ) -> None:
    """Registers a `view` record as the latest definition of its temp view.

    Later reads of the view, in any language, stand for its sources.

    Args:
      record: The `view` record.
      is_global: Whether it is a global temp view, which is read only as
        `global_temp.<name>`.
    """
    _register_temp_view(self._unit, record, is_global=is_global)

  def sql_text(
      self, sql: python_values.StrValue, api: str, line: int
  ) -> CellRecords:
    """Returns the records of SQL text run by a call, e.g. `spark.sql`.

    The text goes through `sql_extractor.extract_sql` with its holes kept, as
    the text of a Python `spark.sql` call does, and its statements are
    counted. Each table or path gives a record with `api` `<api>.<statement>`
    at `line`; a statement that cannot be extracted gives an `op: sql` record
    with its `error`. `USE` changes the session.

    Args:
      sql: The folded SQL text.
      api: The matched call, e.g. `spark.sql`.
      line: The line of the call, numbered like `Cell.start_line`.

    Returns:
      The template and param records; none (with a warning) for blank text.
    """
    if not sql.pattern.strip():
      self._warnings.append(_blank_name_warning(line, api))
      return CellRecords()
    statements = sql_extractor.extract_sql(
        sql,
        source=sql_holes.SqlSource.PYTHON,
        conf_keys=frozenset(self._unit.conf_keys),
    )
    self._unit.sql_counts.add(statements)
    records = _sql_records(
        statements, self._cell, self._session, self._unit, api=api, line=line
    )
    return CellRecords(
        templates=tuple(records.templates), params=tuple(records.params)
    )

  def set_session(self, key: str, value: python_values.StrValue) -> None:
    """Sets the current catalog or database for the later cells.

    Args:
      key: `current_catalog` or `current_database`.
      value: The catalog or database name.
    """
    self._session[key] = value.pattern

  def add_conf_key(self, key: str) -> None:
    """Adds a Spark conf key that is set, so a later `${key}` is `conf:`."""
    self._unit.conf_keys.add(key)


class CellExtractor(Protocol):
  """Extracts the cells of one language; see `extract_python`.

  `extract_python` calls `extract_cell` for each cell of the language in
  notebook order, then `finish` once. An instance serves one unit.
  """

  def extract_cell(
      self, cell: notebook_splitter.Cell, context: CellContext
  ) -> CellRecords:
    """Returns the records of one cell.

    Args:
      cell: The cell.
      context: The unit state the cell shares with the other cells.
    """
    ...

  def finish(self) -> Sequence[ParamRecord]:
    """Returns the params known only at the end, e.g. exported variables."""
    ...


def extract_python(
    cells: Sequence[notebook_splitter.Cell],
    *,
    sql_source: sql_holes.SqlSource = sql_holes.SqlSource.NOTEBOOK,
    session: Mapping[str, str] | None = None,
    extractors: (
        Mapping[notebook_splitter.Language, CellExtractor] | None
    ) = None,
    run_functions: Mapping[int, Mapping[str, HelperFunction]] | None = None,
) -> PythonExtraction:
  """Extracts the template and param records of the cells of a unit.

  Args:
    cells: The cells of one code unit, in notebook order. Cells in a language
      without an extractor and `%run` cells are ignored.
    sql_source: Where the SQL cells come from: `query` for a DBSQL query, whose
      `{{p}}` parameters are holes.
    session: The `current_catalog` and `current_database` patterns that the unit
      starts with (a DBSQL query's own catalog and schema), or None.
    extractors: The extractor of each language other than `PYTHON` and `SQL`,
      which are always extracted here; None for none. Its `finish` params come
      after the exported Python variables.
    run_functions: The `PythonExtraction.functions` of each `%run` target, by
      the `Cell.index` of its `%run` cell; the cells after it can call them.
      None for none.

  Returns:
    The records, the final environment, and the warnings. A Python cell that
    fails to parse (e.g. a `!pip` line) or is nested too deeply to walk is
    skipped and counted in `cells_failed`; the later cells are still walked,
    and the variables a partly walked cell bound are kept. A cell that its
    extractor fails is counted in `cells_failed_by_language`.
  """
  extractors = extractors or {}
  parsed = _parse_cells(cells, extractors)
  trees = [tree for _, tree in parsed if isinstance(tree, ast.Module)]
  unit = _UnitState(foreach_batch=_foreach_batch_names(trees))
  env: dict[str, python_values.Value] = {}
  current_session = dict(session or {})
  frames: dict[str, tuple[TemplateRecord, ...]] = {}
  templates: list[TemplateRecord] = []
  params: list[ParamRecord] = []
  calls: list[CallRecord] = []
  warnings: list[str] = []
  cells_failed = 0
  failed_by_language: collections.Counter[str] = collections.Counter()
  pending_runs = collections.deque(sorted((run_functions or {}).items()))
  for cell, tree in parsed:
    while pending_runs and pending_runs[0][0] < cell.index:
      _, helpers = pending_runs.popleft()
      for name, helper in helpers.items():
        env[name] = helper.marker
        frames.pop(name, None)
        unit.functions[id(helper.marker)] = helper
    if tree is None:  # A SQL cell.
      sql = _sql_cell(cell, current_session, unit, sql_source)
      templates += sql.templates
      params += sql.params
      continue
    if isinstance(tree, str):
      warnings.append(f"Cell {cell.index}: cannot parse Python: {tree}")
      cells_failed += 1
      continue
    if isinstance(tree, ast.Module):
      records, frames = _python_cell(
          cell, tree, env, current_session, unit, frames
      )
      if records.failed:
        cells_failed += 1
    else:  # The extractor of the cell's language.
      records = _extension_cell(cell, tree, unit, current_session)
      if records.failed:
        failed_by_language[str(cell.language)] += 1
    warnings += records.warnings
    if not records.failed:
      templates += records.templates
      params += records.params
      calls += records.calls
  finished = itertools.chain.from_iterable(
      extractor.finish() for extractor in extractors.values()
  )
  specs = unit.specializations
  # By `id()`: equal records (e.g. from an unrolled loop) are distinct.
  dropped = {
      id(record)
      for record in itertools.chain.from_iterable(
          helper.generic_records
          for helper in specs.called - specs.unspecialized
      )
  }
  if specs.calls > _MAX_SPECIALIZED_CALLS:
    warnings.append(
        f"Specialised-call budget of {_MAX_SPECIALIZED_CALLS} reached; later"
        " helper calls keep generic templates"
    )
  return PythonExtraction(
      templates=tuple(r for r in templates if id(r) not in dropped),
      params=(*params, *_exported_variables(env, unit.bound_at), *finished),
      env=env,
      warnings=tuple(warnings),
      cells_failed=cells_failed,
      temp_views=unit.temp_views,
      calls=tuple(calls),
      sql_statements=unit.sql_counts.statements,
      sql_statements_failed=unit.sql_counts.failed,
      sql_statements_ignored=unit.sql_counts.ignored,
      cells_failed_by_language=failed_by_language,
      functions={
          name: unit.functions[id(value)]
          for name, value in env.items()
          if id(value) in unit.functions
      },
  )


def _python_cell(
    cell: notebook_splitter.Cell,
    tree: ast.Module,
    env: MutableMapping[str, python_values.Value],
    session: MutableMapping[str, str],
    unit: _UnitState,
    frames: dict[str, tuple[TemplateRecord, ...]],
) -> tuple[CellRecords, dict[str, tuple[TemplateRecord, ...]]]:
  """Walks a parsed Python cell.

  A cell nested too deeply to walk fails: its records, temp views, conf keys,
  SQL statement counts, specialised helper calls and session changes are
  dropped, and so are the frames of the names it rebound (it keeps its
  variables).

  Args:
    cell: The Python cell.
    tree: Its tree.
    env: The unit's top-level variables; updated in place.
    session: The current catalog and database patterns; updated in place.
    unit: The unit's shared state; updated in place.
    frames: The read and SQL records each variable's DataFrame came from;
      updated in place.

  Returns:
    The cell's records, and the frames to use from now on.
  """
  env_before, views_before = dict(env), dict(unit.temp_views)
  frames_before, conf_keys_before = dict(frames), set(unit.conf_keys)
  counts_before = dataclasses.replace(unit.sql_counts)
  session_before = dict(session)
  calls_before = unit.specializations.copy()
  walker = _Walker(cell, env, session, unit, frames=frames)
  try:
    walker.visit(tree)
  except RecursionError:
    unit.specializations = calls_before
    unit.temp_views = views_before
    unit.sql_counts = counts_before
    unit.conf_keys = conf_keys_before
    session.clear()
    session.update(session_before)
    warning = f"Cell {cell.index}: Python code is nested too deeply"
    failed = CellRecords(warnings=(warning,), failed=True)
    return failed, _kept_frames(frames_before, env_before, env)
  records = CellRecords(
      templates=tuple(walker.templates),
      params=tuple(walker.params),
      calls=tuple(walker.calls),
      warnings=tuple(walker.warnings),
  )
  return records, frames


def _extension_cell(
    cell: notebook_splitter.Cell,
    extractor: CellExtractor,
    unit: _UnitState,
    session: MutableMapping[str, str],
) -> CellRecords:
  """Returns what `extractor` found in `cell`, with its context's warnings.

  The temp views, conf keys, session changes and SQL statement counts of a
  cell that the extractor fails are dropped.

  Args:
    cell: A cell in the extractor's language.
    extractor: The extractor.
    unit: The unit's shared state (also its SQL statement counts); updated in
      place.
    session: The current catalog and database patterns; updated in place.
  """
  views_before, conf_keys_before = dict(unit.temp_views), set(unit.conf_keys)
  session_before = dict(session)
  counts_before = dataclasses.replace(unit.sql_counts)
  context = CellContext(cell, unit, session)
  records = extractor.extract_cell(cell, context)
  if records.failed:
    unit.temp_views, unit.conf_keys = views_before, conf_keys_before
    unit.sql_counts = counts_before
    session.clear()
    session.update(session_before)
  return dataclasses.replace(
      records, warnings=(*records.warnings, *context.warnings)
  )


class _SqlRecords(NamedTuple):
  """The template and param records of SQL text."""

  templates: list[TemplateRecord]
  params: list[ParamRecord]


def _sql_cell(
    cell: notebook_splitter.Cell,
    session: MutableMapping[str, str],
    unit: _UnitState,
    source: sql_holes.SqlSource,
) -> _SqlRecords:
  """Returns the records of a SQL cell; adds its statements to the counts.

  Args:
    cell: The SQL cell.
    session: The current catalog and database patterns; updated by `USE`.
    unit: The unit's shared state (see `_sql_records`); its SQL statement counts
      are updated.
    source: Where the unit's SQL comes from (a DBSQL query or a notebook).
  """
  code = python_values.StrValue((cell.code,))
  statements = sql_extractor.extract_sql(
      code, source=source, conf_keys=frozenset(unit.conf_keys)
  )
  unit.sql_counts.add(statements)
  return _sql_records(statements, cell, session, unit, api=SQL_CELL_API)


def _kept_frames(
    frames: Mapping[str, tuple[TemplateRecord, ...]],
    env_before: Mapping[str, python_values.Value],
    env: Mapping[str, python_values.Value],
) -> dict[str, tuple[TemplateRecord, ...]]:
  """Returns the frames of names that `env` still binds to the same value."""
  return {
      name: frame
      for name, frame in frames.items()
      if env.get(name) is env_before.get(name)
  }


_ParsedCell = tuple[
    notebook_splitter.Cell, ast.Module | str | CellExtractor | None
]


def _parse_cells(
    cells: Sequence[notebook_splitter.Cell],
    extractors: Mapping[notebook_splitter.Language, CellExtractor],
) -> list[_ParsedCell]:
  """Returns the cells to extract, with each Python cell's tree or error.

  Args:
    cells: The cells of one code unit.
    extractors: The extractor of each other language to extract.

  Returns:
    Each Python cell with its tree or why it cannot be parsed, each SQL cell
    with None, and each cell in a language of `extractors` with its extractor,
    in order.
  """
  parsed: list[_ParsedCell] = []
  for cell in cells:
    language = cell.language
    if language == notebook_splitter.Language.SQL:
      parsed.append((cell, None))
      continue
    if language != notebook_splitter.Language.PYTHON:
      if language is not None and language in extractors:
        parsed.append((cell, extractors[language]))
      continue
    try:
      parsed.append((cell, ast.parse(cell.code)))
    except (SyntaxError, ValueError, RecursionError) as err:
      # ValueError: a null byte; RecursionError: code nested too deeply.
      parsed.append((cell, str(err)))
  return parsed


def _sql_records(
    statements: Sequence[sql_extractor.SqlStatement],
    cell: notebook_splitter.Cell,
    session: MutableMapping[str, str],
    unit: _UnitState,
    *,
    api: str,
    line: int | None = None,
    context: Mapping[str, object] | None = None,
) -> _SqlRecords:
  """Returns the template and param records of extracted SQL statements.

  Each table or path gives a record with `api` `<api>.<statement>` at the line
  of its statement, with the session set before the statement (see
  `_table_records`). A statement that could not be extracted gives an
  `op: sql` record of its text with `api` and its `error`. A statement's
  session changes and params give param records (see
  `_apply_statement_params`).

  Args:
    statements: The statements of one SQL text.
    cell: The cell the text is in.
    session: The current catalog and database patterns; updated by `USE`.
    unit: The unit's temp views (read and registered) and conf keys (added by
      `SET k = v`).
    api: The `api` of a failed statement, and the prefix of the others.
    line: The line of every record (the call of `spark.sql`), or None for the
      line of each statement in the cell.
    context: Attrs that every record gets, e.g. `foreach_batch`.
  """
  context = context or {}
  records = _SqlRecords([], [])
  for statement in statements:
    record_line = (
        cell.start_line + statement.line_offset if line is None else line
    )
    location = _Location(cell.index, record_line, cell.file)
    records.params.extend(
        _apply_statement_params(statement, location, session, unit)
    )
    attrs: dict[str, object] = {
        "streaming": False,
        _CURRENT_DATABASE: session.get(_CURRENT_DATABASE),
        _CURRENT_CATALOG: session.get(_CURRENT_CATALOG),
    }
    if statement.error is None:
      records.templates.extend(
          _table_records(
              statement,
              location,
              unit,
              api=f"{api}.{statement.kind}",
              attrs=attrs,
              context=context,
          )
      )
      continue
    failed = TemplateRecord(
        op=TemplateOp.SQL,
        kind=TemplateKind.SQL,
        value=statement.text,
        api=api,
        cell=location.cell,
        line=location.line,
        file=location.file,
        attrs={**attrs, "error": statement.error, **context},
    )
    records.templates.append(failed)
  return records


def _apply_statement_params(
    statement: sql_extractor.SqlStatement,
    location: _Location,
    session: MutableMapping[str, str],
    unit: _UnitState,
) -> list[ParamRecord]:
  """Applies a statement's changes to the session and the conf keys.

  `USE` updates `session`; a conf key that the statement sets is added to
  `unit.conf_keys`.

  Args:
    statement: The statement.
    location: Where its records go.
    session: The current catalog and database patterns; updated.
    unit: The unit's shared state; its conf keys are updated.

  Returns:
    A `session` param with role `set` per session change, then a param per
    param of the statement.
  """
  params: list[ParamRecord] = []
  for key, value in statement.session.items():
    session[key] = value.pattern
    params.append(
        ParamRecord(
            source=python_values.ParamSource.SESSION,
            key=key,
            role=ParamRole.SET,
            value=value,
            cell=location.cell,
            line=location.line,
            file=location.file,
        )
    )
  for param in statement.params:
    role = ParamRole(param.role)
    if param.source == python_values.ParamSource.CONF and role == ParamRole.SET:
      unit.conf_keys.add(param.key)
    params.append(
        ParamRecord(
            source=param.source,
            key=param.key,
            role=role,
            value=param.value,
            cell=location.cell,
            line=location.line,
            file=location.file,
        )
    )
  return params


def _table_records(
    statement: sql_extractor.SqlStatement,
    location: _Location,
    unit: _UnitState,
    *,
    api: str,
    attrs: Mapping[str, object],
    context: Mapping[str, object],
) -> list[TemplateRecord]:
  """Returns the records of a statement's tables; registers its temp view.

  A table read of a registered temp view gets `via_temp_view` and stands for
  the view's sources, as in `_Walker._add_template`. A view's sources are the
  records of the tables it reads (a temp view read as that view's sources).

  Args:
    statement: An extracted statement.
    location: Where its records go.
    unit: The unit's shared state; its temp views are read and updated.
    api: The records' `api`.
    attrs: The attrs that every record gets before the table's own.
    context: The attrs that every record gets after the table's own.
  """
  records: list[TemplateRecord] = []
  for table in statement.tables:
    op, kind = TemplateOp(table.op), TemplateKind(table.kind)
    record_attrs = {**attrs, **table.attrs, **context}
    sources = _view_sources(records, table.sources)
    view = _temp_view_alias(unit, op, kind, table.name)
    if view is not None:
      record_attrs["via_temp_view"] = view.value.pattern
      sources = view.sources
    record = TemplateRecord(
        op=op,
        kind=kind,
        value=table.name,
        api=api,
        cell=location.cell,
        line=location.line,
        file=location.file,
        attrs=record_attrs,
        sources=sources,
    )
    records.append(record)
    view_type = table.attrs.get("view_type")
    if op == TemplateOp.VIEW and view_type in ("temp", "global_temp"):
      _register_temp_view(unit, record, is_global=view_type == "global_temp")
  return records


def _view_sources(
    records: Sequence[TemplateRecord], indexes: Sequence[int]
) -> tuple[TemplateRecord, ...]:
  """Returns the records at `indexes`, a temp view read as its sources.

  By `id()`, without repeats: two reads of one temp view give its sources once.

  Args:
    records: The statement's records so far.
    indexes: The positions of a view's sources in `records`.
  """
  sources: list[TemplateRecord] = []
  for index in indexes:
    source = records[index]
    sources += source.sources if source.is_view_alias else (source,)
  return tuple({id(source): source for source in sources}.values())


def _foreach_batch_names(trees: Iterable[ast.Module]) -> frozenset[str]:
  """Returns the names passed to `.foreachBatch(<name>)` in `trees`."""
  names: set[str] = set()
  for tree in trees:
    for node in ast.walk(tree):
      match node:
        case ast.Call(func=ast.Attribute(attr="foreachBatch")):
          callback = python_values.call_arg(node, 0, "func")
          if isinstance(callback, ast.Name):
            names.add(callback.id)
  return frozenset(names)


def _exported_variables(
    env: Mapping[str, python_values.Value],
    bound_at: Mapping[str, _Location],
) -> list[ParamRecord]:
  """Returns a `var` definition per top-level string, dict or list variable.

  Only a string that is not a number and not only an `unknown:` hole (e.g. a
  DataFrame or a function) is exported, and a dict or list only if it holds
  such a string (at any depth). A name bound otherwise than by assignment is
  not exported.

  Args:
    env: The top-level variables at the end of the notebook.
    bound_at: Where each variable was last assigned at the top level.
  """
  records: list[ParamRecord] = []
  for name, value in env.items():
    location = bound_at.get(name)
    if location is not None and is_exported(value):
      var = ParamRecord(
          source=python_values.ParamSource.VAR,
          key=name,
          role=ParamRole.DEFINE,
          value=value,
          cell=location.cell,
          line=location.line,
          file=location.file,
      )
      records.append(var)
  return records


def is_exported(value: python_values.Value) -> bool:
  """Returns whether a top-level variable's value becomes a `var` Param.

  Args:
    value: The variable's value.

  Returns:
    True for a string that is not a number and not only an `unknown:` hole,
    and for a dict or list that holds one at any depth.
  """
  match value:
    case python_values.DictValue(items=items):
      return any(is_exported(item) for _, item in items)
    case python_values.SeqValue(items=items):
      return any(is_exported(item) for item in items)
    case python_values.StrValue(parts=(python_values.Hole(source="unknown"),)):
      return False
    case python_values.StrValue(numeric=numeric):
      return not numeric
  return False


class _Walker(ast.NodeVisitor):
  """Walks one scope in straight-line order: a cell or a nested body."""

  def __init__(
      self,
      cell: notebook_splitter.Cell,
      env: MutableMapping[str, python_values.Value],
      session: MutableMapping[str, str],
      unit: _UnitState,
      parent: "_Walker | None" = None,
      *,
      comprehension: bool = False,
      frames: MutableMapping[str, tuple[TemplateRecord, ...]] | None = None,
      context: Mapping[str, object] | None = None,
      site: tuple[notebook_splitter.Cell, int] | None = None,
      depth: int = 0,
      generic: bool = False,
  ) -> None:
    """Initializes the walker.

    Args:
      cell: The cell being walked.
      env: The scope's variables; updated in place.
      session: The current catalog and database patterns; updated in place.
      unit: What the walkers of the unit share; updated in place.
      parent: The walker of the enclosing scope, or None at the top level.
      comprehension: Whether the scope is a comprehension.
      frames: The read and SQL records each variable's DataFrame came from;
        updated in place. None for none.
      context: Attrs that every record of the scope gets, e.g. `loop_var`.
      site: In a specialised helper body, the cell and line of the outermost
        call, where its records go; None elsewhere.
      depth: How many specialised helper calls the scope is in.
      generic: Whether the scope is in a function or lambda body walked with its
        arguments as holes; its helper calls are not specialised.
    """
    self._cell = cell
    self._env = env
    self._session = session
    self._unit = unit
    self._parent = parent
    self._comprehension = comprehension
    self._frames = {} if frames is None else frames
    self._context = dict(context or {})
    self._site = site
    self._depth = depth
    self._generic = generic
    self.templates: list[TemplateRecord] = []
    self.params: list[ParamRecord] = []
    self.calls: list[CallRecord] = []
    self.warnings: list[str] = []
    # The folded value of each `return` of the scope; None for a bare one.
    self.returns: list[python_values.Value | None] = []

  def visit(self, node: ast.AST) -> None:
    """Walks `node`: bindings, scopes, sources and Spark calls are handled."""
    match node:
      case ast.Assign(targets=targets, value=value):
        self._assignment(targets, value)
      case ast.AnnAssign(target=target, value=ast.expr() as value):
        self._assignment((target,), value)
      case ast.NamedExpr(target=target, value=value):
        self._assignment((target,), value)
        if self._comprehension and self._parent is not None:  # PEP 572.
          self._parent.mark_rebound((target.id,))
      case ast.Global(names=names) | ast.Nonlocal(names=names):
        if self._parent is not None:
          self._parent.mark_rebound(names)
      case ast.AugAssign():
        self._aug_assign(node)
      case ast.For() | ast.AsyncFor():
        self._for(node)
      case ast.withitem(context_expr=context, optional_vars=ast.expr() as as_):
        self.visit(context)
        self.bind_unknown(as_, context)
      case ast.ExceptHandler():
        self._except_handler(node)
      case ast.Delete(targets=targets):
        self._delete(targets)
      case ast.Import() | ast.ImportFrom():
        self._import(node)
      case ast.MatchAs(name=str() as name) | ast.MatchStar(name=str() as name):
        self.generic_visit(node)
        self._rebind(name, _unknown_name(name))
      case ast.MatchMapping(rest=str() as rest):
        self.generic_visit(node)
        self._rebind(rest, _unknown_name(rest))
      case ast.FunctionDef() | ast.AsyncFunctionDef() | ast.Lambda():
        self._function(node)
      case ast.ClassDef():
        self._class(node)
      case ast.ListComp() | ast.SetComp() | ast.GeneratorExp() | ast.DictComp():
        self._comprehension_scope(node)
      case ast.Call():
        start = len(self.templates)
        self.generic_visit(node)
        self._source_use(node)
        self._mutation(node)
        self._call(node, start)
        self._param_call(node)
      case ast.Subscript(ctx=ast.Load()) | ast.Attribute(ctx=ast.Load()):
        self.generic_visit(node)
        self._source_use(node)
      case ast.Return(value=value):
        self.generic_visit(node)
        self.returns.append(None if value is None else self._evaluate(value))
      case _:
        self.generic_visit(node)

  def visit_all(self, nodes: Iterable[ast.AST]) -> None:
    """Walks `nodes` in order in this walker's scope."""
    for child in nodes:
      self.visit(child)

  def mark_rebound(self, names: Sequence[str]) -> None:
    """Binds `names` to `unknown:<name>` here and in every enclosing scope."""
    for name in names:
      self._rebind(name, _unknown_name(name))
    if self._parent is not None:
      self._parent.mark_rebound(names)

  def mark_mutated(self, root: str, target: python_values.Value) -> None:
    """Makes a mutated container unknown here and in every enclosing scope.

    Args:
      root: The name the mutated expression starts from, e.g. `d` for
        `d["t"].update(...)`.
      target: The value of the mutated expression; every name whose value is or
        holds this same container (an alias) becomes unknown too.
    """
    for name, value in list(self._env.items()):
      if name == root or _holds(value, target):
        self._env[name] = _unknown_name(name)
    if self._parent is not None:
      self._parent.mark_mutated(root, target)

  def bind_unknown(self, target: ast.expr, source: ast.expr) -> None:
    """Binds the names `target` assigns to `unknown:<source>`.

    A subscript or attribute target (`d[k] = v`, `o.a = v`) mutates its
    container instead (see `mark_mutated`). The container and the index are
    walked first, as reads; names in the index (and in the container other
    than its root name) keep their values.

    Args:
      target: An assignment, `for`, `with` or `del` target.
      source: The expression whose value `target` takes.
    """
    match target:
      case ast.Name(id=name):
        self._rebind(name, python_values.unknown(source))
      case ast.Tuple(elts=elements) | ast.List(elts=elements):
        for element in elements:
          self.bind_unknown(element, source)
      case ast.Starred(value=value):
        self.bind_unknown(value, source)
      case ast.Subscript(value=container, slice=index):
        self.visit_all((container, index))
        self._mutated(container)
      case ast.Attribute(value=container):
        self.visit(container)
        self._mutated(container)

  def _mutated(
      self, receiver: ast.expr, *, containers_only: bool = False
  ) -> None:
    """Calls `mark_mutated` for a mutated expression that starts from a name.

    Args:
      receiver: The mutated expression, e.g. `d["t"]` in `d["t"]["k"] = v`.
      containers_only: Whether to skip a receiver that is not a known container
        or `json:` hole (a method call may not mutate anything).
    """
    root = _root_name(receiver)
    if root is None:
      return
    target = self._evaluate(receiver)
    if python_values.is_json_hole(target):
      target = self._env.get(root, target)
    is_container = isinstance(
        target, python_values.Container
    ) or python_values.is_json_hole(target)
    if is_container or not containers_only:
      self.mark_mutated(root, target)

  def _evaluate(self, node: ast.expr) -> python_values.Value:
    """Folds `node`, with value sources as holes and Delta tables as handles."""
    return python_values.evaluate(node, self._env, source_hook=self._hook)

  def _evaluate_str(self, node: ast.expr) -> python_values.StrValue:
    """Folds `node` as a string, with value sources as their holes."""
    return python_values.evaluate_str(node, self._env, source_hook=self._hook)

  def _hook(
      self, node: ast.expr, env: Mapping[str, python_values.Value]
  ) -> python_values.Value | None:
    """The walker's `SourceHook`: value sources, Delta tables, helper calls.

    `DeltaTable.forName/forPath(...)` gives a handle, and so does `.alias(...)`
    on a handle. A call `f(...)` of a helper that `env` binds `f` to and whose
    `returns` is known folds to it, its `arg:` holes replaced by the call's
    folded string arguments (see `_bind_arguments`). It does not fold when
    `env` binds a name of `outer_reads` to another value, or a parameter in
    `returns` to no string.

    Args:
      node: The expression being folded.
      env: The walker's variables.

    Returns:
      The value, or None to fold `node` with the built-in rules.
    """
    value = python_values.source_hole(node, env)
    if value is not None or not isinstance(node, ast.Call):
      return value
    if isinstance(node.func, ast.Attribute) and node.func.attr == "alias":
      receiver = self._evaluate(node.func.value)
      return (
          receiver if isinstance(receiver, python_values.TableHandle) else None
      )
    kind = _DELTA_OPENERS.get(python_values.dotted_name(node.func) or "")
    if kind is not None:
      argument = python_values.call_arg(node, 1, *_API_KEYWORDS[kind])
      name = (
          python_values.unknown(node)
          if argument is None
          else self._evaluate_str(argument)
      )
      return python_values.TableHandle(kind, name)
    if not isinstance(node.func, ast.Name):
      return None
    helper = self._unit.functions.get(id(env.get(node.func.id)))
    if (
        helper is None
        or helper.returns is None
        or any(
            name in env and env[name] != read
            for name, read in helper.outer_reads.items()
        )
    ):
      return None
    bindings = _bind_arguments(helper, node, self._evaluate)
    if bindings is None:
      return None
    strings = {
        f"arg:{name}": bound
        for name, bound in bindings.items()
        if isinstance(bound, python_values.StrValue)
    }
    if any(
        hole.startswith("arg:") and hole not in strings
        for hole in helper.returns.holes
    ):
      return None
    return python_values.substitute(helper.returns, strings)

  def _source_use(self, node: ast.Call | ast.Subscript | ast.Attribute) -> None:
    """Records a `use` param if `node` reads a value source.

    Called once per expression as the walk reaches it, so a read inside an
    expression that does not fold (e.g. `.strip()` on an `unknown:` value)
    still counts, and folding an expression again does not count it twice.

    Args:
      node: A call, subscript or attribute read.
    """
    match python_values.source_hole(node, self._env):
      case python_values.StrValue(
          parts=(python_values.Hole(source=source, key=key),)
      ) if source in python_values.EXTERNAL_SOURCES:
        param_source = python_values.ParamSource(source)
        default = self._getter_default(node)
        self._add_param(param_source, key, ParamRole.USE, default, node)

  def _getter_default(
      self, node: ast.Call | ast.Subscript | ast.Attribute
  ) -> python_values.Value | None:
    """Returns the folded fallback default of a getter call, or None."""
    if not isinstance(node, ast.Call):
      return None
    func = python_values.dotted_name(node.func) or ""
    spec = _GETTER_DEFAULTS.get(func)
    if spec is None and func != "dbutils.widgets.get":
      spec = (1, "default")
    if spec is None:
      return None
    default_node = python_values.call_arg(node, *spec)
    return None if default_node is None else self._evaluate(default_node)

  def _line(self, node: ast.expr) -> int:
    """Returns the line of `node`, numbered like `Cell.start_line`."""
    return self._cell.start_line + node.lineno - 1

  def _add_param(
      self,
      source: python_values.ParamSource,
      key: str,
      role: ParamRole,
      value: python_values.Value | None,
      node: ast.expr,
  ) -> None:
    """Records a param at the line of `node`."""
    record = ParamRecord(
        source=source,
        key=key,
        role=role,
        value=value,
        cell=self._cell.index,
        line=self._line(node),
        file=self._cell.file,
    )
    self.params.append(record)

  def _visit_scope(
      self,
      nodes: Iterable[ast.AST],
      env: MutableMapping[str, python_values.Value],
      context: Mapping[str, object] | None = None,
      *,
      generic: bool = False,
  ) -> "_Walker":
    """Walks `nodes` with `env`, keeping their records but not their names.

    Args:
      nodes: The statements or expression of the nested scope.
      env: The nested scope's variables.
      context: Attrs that the scope's records get on top of this scope's.
      generic: Whether the scope is a function or lambda body walked with its
        arguments as holes.

    Returns:
      The nested scope's walker, after its records were adopted.
    """
    scope = self._child(env, context=context, generic=generic)
    scope.visit_all(nodes)
    self._adopt(scope)
    return scope

  def _child(
      self,
      env: MutableMapping[str, python_values.Value],
      *,
      comprehension: bool = False,
      context: Mapping[str, object] | None = None,
      generic: bool = False,
  ) -> "_Walker":
    """Returns the walker of a nested scope, starting from this scope's state.

    The nested scope keeps the frame of a name only while `env` binds it to
    the same value as this scope (a parameter shadowing it drops it), and this
    scope's call site, depth and generic mode.

    Args:
      env: The nested scope's variables.
      comprehension: Whether the scope is a comprehension.
      context: Attrs that the scope's records get on top of this scope's.
      generic: Whether the scope is a function or lambda body walked with its
        arguments as holes.
    """
    return _Walker(
        self._cell,
        env,
        dict(self._session),
        self._unit,
        self,
        comprehension=comprehension,
        frames=_kept_frames(self._frames, self._env, env),
        context={**self._context, **(context or {})},
        site=self._site,
        depth=self._depth,
        generic=self._generic or generic,
    )

  def _adopt(self, scope: "_Walker") -> None:
    """Appends the records and warnings of a nested scope's walker."""
    self.templates += scope.templates
    self.params += scope.params
    self.calls += scope.calls
    self.warnings += scope.warnings

  def _assignment(self, targets: Sequence[ast.expr], value: ast.expr) -> None:
    """Walks `value`, then binds each target and keeps a name's frame."""
    start = len(self.templates)
    self.visit(value)
    frame = self._frame(value, start)
    for target in targets:
      self._bind(target, value)  # Drops the target's old frame.
      if isinstance(target, ast.Name) and frame:
        self._frames[target.id] = frame

  def _frame(self, expr: ast.expr, start: int) -> tuple[TemplateRecord, ...]:
    """Returns the read and SQL records that the DataFrame of `expr` uses.

    Args:
      expr: An expression just walked.
      start: The index in `templates` of the first record found in `expr`.

    Returns:
      The read and SQL records found in `expr` (a read of a temp view as the
      view's sources), then the frames of the names it uses, without repeats;
      `()` when `expr` ends in a scalar action or subscripting.
    """
    if _is_scalar_or_subscript(expr):
      return ()
    names = (node.id for node in ast.walk(expr) if isinstance(node, ast.Name))
    return frame_sources(self.templates[start:], names, self._frames)

  def _aug_assign(self, node: ast.AugAssign) -> None:
    """Walks the value, then rebinds a name target to `<name> <op> <value>`."""
    self.visit(node.value)
    if isinstance(node.target, ast.Name):
      current = ast.Name(id=node.target.id, ctx=ast.Load())
      combined = ast.BinOp(left=current, op=node.op, right=node.value)
      self._assign(node.target, self._evaluate(combined))
    else:
      self.bind_unknown(node.target, node.target)

  def _for(self, node: ast.For | ast.AsyncFor) -> None:
    """Walks the iterable, then the body, unrolled over literal strings.

    The body of a loop whose target is a name and whose iterable folds to a
    list or tuple of literal strings is walked once per string, with the name
    bound to it and a `loop_var` attr; afterwards the name keeps the last
    string. Any other loop binds its target to unknown and is walked once.

    Args:
      node: The loop.
    """
    self.visit(node.iter)
    target = node.target
    items = self._literal_items(node.iter)
    if not isinstance(target, ast.Name) or not items:
      self.bind_unknown(target, node.iter)
      self.visit_all((*node.body, *node.orelse))
      return
    context = self._context
    self._context = {**context, "loop_var": target.id}
    for item in items:
      self._rebind(target.id, item)
      self.visit_all(node.body)
    self._context = context
    if self._parent is None:  # Bound by a loop, not an assignment: not a var.
      self._unit.bound_at.pop(target.id, None)
    self.visit_all(node.orelse)

  def _literal_items(
      self, iterable: ast.expr
  ) -> tuple[python_values.StrValue, ...]:
    """Returns the strings of a literal string list or tuple, else `()`."""
    value = self._evaluate(iterable)
    if not isinstance(value, python_values.SeqValue):
      return ()
    items = tuple(
        item
        for item in value.items
        if isinstance(item, python_values.StrValue)
        and item.literal_text is not None
        and not item.numeric
    )
    return items if len(items) == len(value.items) else ()

  def _except_handler(self, node: ast.ExceptHandler) -> None:
    """Walks a named handler; its name is unknown inside, unbound after."""
    if node.type is None or node.name is None:
      self.generic_visit(node)
      return
    self.visit(node.type)
    self._rebind(node.name, python_values.unknown(node.type))
    self.visit_all(node.body)
    self._env.pop(node.name, None)  # Python deletes it after the handler.
    self._frames.pop(node.name, None)

  def _delete(self, targets: Sequence[ast.expr]) -> None:
    """Unbinds deleted names; a deleted item makes its container unknown."""
    for target in targets:
      if isinstance(target, ast.Name):
        self._env.pop(target.id, None)
        self._frames.pop(target.id, None)
      else:
        self.bind_unknown(target, target)

  def _import(self, node: ast.Import | ast.ImportFrom) -> None:
    """Binds each imported name to `unknown:<import statement>`.

    A name bound to the DLT or Lakeflow module becomes a DLT root; any other
    import of that name stops it being one.

    Args:
      node: The import statement.
    """
    for alias in node.names:
      if alias.name == "*":
        continue
      bound = alias.asname or alias.name.partition(".")[0]
      self._rebind(bound, python_values.unknown(node))
      module = _dlt_module(node, alias)
      if module is not None:
        self._unit.dlt_roots[bound] = module
      else:
        self._unit.dlt_roots.pop(bound, None)

  def _function(
      self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda
  ) -> None:
    """Walks the body with a copy of the env where arguments are holes.

    Decorators and argument defaults are walked in the enclosing scope, where
    Python evaluates them; a `def` binds its name there to `unknown:<name>`.
    The records of a `def` passed to `.foreachBatch(...)` get its name as
    `foreach_batch`, and `streaming`. The body is generic: its helper calls are
    not specialised. Outside a generic scope, a `def` is registered as a
    `HelperFunction`, which `_specialize` walks again at each call and whose
    `returns` (all its `return`s fold to one string) `_hook` folds at a call.

    Args:
      node: The function or lambda.
    """
    arguments = node.args
    if not isinstance(node, ast.Lambda):
      self.visit_all(node.decorator_list)
      self._dlt_decorators(node)
    self.visit_all((*arguments.defaults, *filter(None, arguments.kw_defaults)))
    holes = _parameter_holes(arguments)
    local_env = {**self._env, **holes}
    if isinstance(node, ast.Lambda):
      self._visit_scope((node.body,), local_env, generic=True)
      return
    positional = (*arguments.posonlyargs, *arguments.args)
    with_default = positional[len(positional) - len(arguments.defaults) :]
    defaults = {
        **holes,
        **{
            argument.arg: self._evaluate(default)
            for argument, default in (
                *zip(with_default, arguments.defaults),
                *zip(arguments.kwonlyargs, arguments.kw_defaults),
            )
            if default is not None
        },
    }
    context: dict[str, object] = {}
    if node.name in self._unit.foreach_batch:
      context = {"foreach_batch": node.name, "streaming": True}
    scope = self._visit_scope(node.body, local_env, context, generic=True)
    marker = _unknown_name(node.name)
    self._rebind(node.name, marker)
    if self._generic:
      return
    module_env = self.module_env()
    records = tuple(scope.templates)
    parts = itertools.chain.from_iterable(r.value.parts for r in records)
    first = scope.returns[0] if scope.returns else None
    is_string_return = (
        isinstance(first, python_values.StrValue)
        and is_exported(first)
        and all(value == first for value in scope.returns)
    )
    outer_reads = {
        name.id: self._env[name.id]
        for name in ast.walk(node)
        if isinstance(name, ast.Name)
        and name.id in self._env
        and name.id not in holes
    }
    for value in list(outer_reads.values()):
      if (callee := self._unit.functions.get(id(value))) is not None:
        outer_reads = {**callee.outer_reads, **outer_reads}
    self._unit.functions[id(marker)] = HelperFunction(
        node=node,
        marker=marker,
        cell=self._cell,
        defaults=defaults,
        env={
            name: value
            for name, value in self._env.items()
            if module_env.get(name) is not value
        },
        callees=frozenset(
            call.func.id
            for call in ast.walk(node)
            if isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
        ),
        generic_records=records,
        warnings=tuple(scope.warnings),
        parameterized=any(
            isinstance(part, python_values.Hole) and part.source == "arg"
            for part in parts
        ),
        returns=first if is_string_return else None,
        outer_reads=outer_reads,
    )

  def _dlt_decorators(
      self, node: ast.FunctionDef | ast.AsyncFunctionDef
  ) -> None:
    """Records the table or view that a DLT or Lakeflow decorator defines.

    The name is the decorator's `name=` argument, else the function's name.

    Args:
      node: The decorated function.
    """
    for decorator in node.decorator_list:
      func = decorator.func if isinstance(decorator, ast.Call) else decorator
      match func:
        case ast.Attribute(value=ast.Name(id=root), attr=attr) if (
            root in self._unit.dlt_roots
        ):
          api = f"{self._unit.dlt_roots[root]}.{attr}"
        case _:
          continue
      if attr in _DLT_WRITE_DECORATORS:
        op, attrs = TemplateOp.WRITE, {"dlt": True}
      elif attr in _DLT_VIEW_DECORATORS:
        op, attrs = TemplateOp.VIEW, {"dlt": True, "view_type": "dlt"}
      else:
        continue
      name_node = _keyword(decorator, "name")
      name = (
          python_values.StrValue((node.name,))
          if name_node is None
          else self._evaluate_str(name_node)
      )
      self._add_template(
          op, TemplateKind.TABLE, name, api, decorator, attrs=attrs
      )

  def _class(self, node: ast.ClassDef) -> None:
    """Walks a class body in its own scope; binds its name to unknown."""
    self.visit_all((*node.decorator_list, *node.bases, *node.keywords))
    self._visit_scope(node.body, dict(self._env))
    self._rebind(node.name, _unknown_name(node.name))

  def _comprehension_scope(
      self, node: ast.ListComp | ast.SetComp | ast.GeneratorExp | ast.DictComp
  ) -> None:
    """Walks a comprehension; its targets are unknown and stay local."""
    scope = self._child(dict(self._env), comprehension=True)
    for generator in node.generators:
      scope.visit(generator.iter)
      scope.bind_unknown(generator.target, generator.iter)
      scope.visit_all(generator.ifs)
    if isinstance(node, ast.DictComp):
      scope.visit_all((node.key, node.value))
    else:
      scope.visit(node.elt)
    self._adopt(scope)

  def _mutation(self, node: ast.Call) -> None:
    """Folds `d.update(...)`, else makes a mutated dict or list unknown."""
    if not (
        isinstance(node.func, ast.Attribute)
        and node.func.attr in _MUTATING_METHODS
    ):
      return
    receiver = node.func.value
    if (
        node.func.attr == "update"
        and len(node.args) <= 1
        and all(kw.arg is not None for kw in node.keywords)
    ):
      update = (
          self._evaluate(node.args[0])
          if node.args
          else python_values.DictValue(())
      )
      named = {
          kw.arg: self._evaluate(kw.value) for kw in node.keywords if kw.arg
      }
      if isinstance(update, python_values.DictValue) and self._update_dict(
          receiver, dict(update.items) | named
      ):
        return
    self._mutated(receiver, containers_only=True)

  def _call(self, node: ast.Call, start: int) -> None:
    """Records a matched Spark call, a Delta write, a temp view or a run.

    A call of a helper of the unit is specialised (see `_specialize`).

    Args:
      node: The call, just walked.
      start: The index in `templates` of the first record found in `node`.
    """
    self._specialize(node)
    api = _match_api(*_call_chain(node.func), self._unit.dlt_roots)
    if api is not None:
      self._api_call(node, api)
    match node.func:
      case ast.Attribute(attr="run") if (
          python_values.dotted_name(node.func) == NOTEBOOK_RUN
      ):
        self._notebook_run(node)
      case ast.Attribute(value=receiver, attr=method) if (
          method in _DELTA_WRITES
      ):
        self._delta_write(node, receiver, method)
      case ast.Attribute(value=receiver, attr=method) if (
          method in _TEMP_VIEW_METHODS
      ):
        self._temp_view(node, receiver, method, start)

  def _specialize(self, node: ast.Call) -> None:
    """Walks the body of the helper that `node` calls again, with its arguments.

    Only a helper that has an `arg:` hole or calls one is specialised. The body
    sees the module's current variables, the helper's `env`, then the arguments
    (see `_bind_arguments`). Its records and new warnings are kept: the walk at
    the `def` gave its params, calls, other warnings, SQL statement counts and
    conf keys. A call that is not specialised makes the helper keep its generic
    records.

    Args:
      node: The call, just walked.
    """
    if self._generic or not isinstance(node.func, ast.Name):
      return
    name = node.func.id
    helper = self._unit.functions.get(id(self._env.get(name)))
    if helper is None:
      return
    module_env = self.module_env()
    if not _reaches_parameterized(helper, module_env, self._unit.functions):
      return
    specs = self._unit.specializations
    bindings = _bind_arguments(helper, node, self._evaluate)
    if bindings is None or self._depth >= _MAX_CALL_DEPTH:
      specs.unspecialized.add(helper)
      return
    specs.calls += 1
    if specs.calls > _MAX_SPECIALIZED_CALLS:
      specs.unspecialized.add(helper)
      return
    env = {**module_env, **helper.env, **bindings}
    scope = _Walker(
        helper.cell,
        env,
        dict(self._session),
        self._unit,
        self,
        frames=_kept_frames(self._frames, self._env, env),
        context={**self._context, "function": name},
        site=self._site or (self._cell, self._line(node)),
        depth=self._depth + 1,
    )
    counts = dataclasses.replace(self._unit.sql_counts)
    conf_keys = set(self._unit.conf_keys)
    scope.visit_all(helper.node.body)
    self._unit.sql_counts, self._unit.conf_keys = counts, conf_keys
    self.templates += scope.templates
    self.warnings += [w for w in scope.warnings if w not in helper.warnings]
    specs.called.add(helper)

  def module_env(self) -> Mapping[str, python_values.Value]:
    """Returns the top-level variables: the env of the outermost walker."""
    return self._env if self._parent is None else self._parent.module_env()

  def _notebook_run(self, node: ast.Call) -> None:
    """Records `dbutils.notebook.run(path, timeout_seconds, arguments)`.

    The arguments are positional or keywords; a blank path gives a warning.

    Args:
      node: The call.
    """
    path_node = python_values.call_arg(node, 0, "path")
    if path_node is None:
      return
    path = self._evaluate_str(path_node)
    line = self._line(node)
    if not path.pattern.strip():
      self.warnings.append(f"Line {line}: {NOTEBOOK_RUN} with a blank path")
      return
    timeout = python_values.call_arg(node, 1, "timeout_seconds")
    arguments = python_values.call_arg(node, 2, "arguments")
    self.calls.append(
        CallRecord(
            path=path,
            timeout=None if timeout is None else self._evaluate_str(timeout),
            arguments=None if arguments is None else self._evaluate(arguments),
            api=NOTEBOOK_RUN,
            cell=self._cell.index,
            line=line,
            file=self._cell.file,
        )
    )

  def _api_call(self, node: ast.Call, api: _Api) -> None:
    """Records a matched Spark call; parses SQL text and applies a `USE`."""
    keywords = _API_KEYWORDS[api.kind]
    argument = python_values.call_arg(node, api.arg_index, *keywords)
    if argument is None:
      return
    value = self._evaluate_str(argument)
    if api.kind == TemplateKind.SQL:
      self._sql_text(node, api, value)
      return
    attrs: dict[str, object] = {}
    if api.kind == TemplateKind.PATH:
      attrs["format"] = self._path_format(node, api)
    if api.dlt:
      attrs["dlt"] = True
    self._add_template(
        api.op,
        api.kind,
        value,
        api.name,
        node,
        streaming=api.streaming,
        attrs=attrs,
    )

  def _sql_text(
      self, node: ast.Call, api: _Api, sql: python_values.StrValue
  ) -> None:
    """Records the tables and params of `spark.sql` text at the call's line.

    In a specialised helper body the records go to the outermost call site.
    A statement that cannot be extracted gives an `op: sql` record with its
    `error`; blank text gives a warning. `USE` changes the scope's session.
    The statements are added to the unit's SQL statement counts.

    Args:
      node: The call.
      api: Its matched API.
      sql: The folded SQL text.
    """
    line = self._line(node)
    if not sql.pattern.strip():
      self.warnings.append(f"Line {line}: {api.name} with a blank name")
      return
    statements = sql_extractor.extract_sql(
        sql,
        source=sql_holes.SqlSource.PYTHON,
        conf_keys=frozenset(self._unit.conf_keys),
    )
    self._unit.sql_counts.add(statements)
    cell, record_line = self._site or (self._cell, line)
    records = _sql_records(
        statements,
        cell,
        self._session,
        self._unit,
        api=api.name,
        line=record_line,
        context=self._context,
    )
    self.templates += records.templates
    self.params += records.params

  def _path_format(self, node: ast.Call, api: _Api) -> str | None:
    """Returns the format of a path read or write, as a pattern, or None.

    The format is the method's name for `.<format>(path)`, else the argument
    of a `.format(x)` between the reader or writer attribute and the call.

    Args:
      node: The call.
      api: Its matched API.
    """
    method = api.name.rpartition(".")[2]
    if method in _FILE_FORMATS:
      return method
    current: ast.expr = node.func
    while isinstance(current, (ast.Attribute, ast.Call)):
      match current:
        case ast.Call(func=ast.Attribute(attr="format")):
          source = python_values.call_arg(current, 0, "source")
          return None if source is None else self._evaluate_str(source).pattern
        case ast.Attribute(attr=attr) if attr in _PATH_SOURCES:
          return None
        case ast.Call(func=func):
          current = func
        case ast.Attribute(value=value):
          current = value
    return None

  def _delta_write(
      self, node: ast.Call, receiver: ast.expr, method: str
  ) -> None:
    """Records `merge`, `update` or `delete` on a Delta table as a write.

    Args:
      node: The call.
      receiver: What the method is called on.
      method: The method.
    """
    handle = self._evaluate(receiver)
    if isinstance(handle, python_values.TableHandle):
      kind = TemplateKind(handle.kind)
      api = f"DeltaTable.{method}"
      self._add_template(TemplateOp.WRITE, kind, handle.name, api, node)

  def _temp_view(
      self, node: ast.Call, receiver: ast.expr, method: str, start: int
  ) -> None:
    """Records a temp view over the DataFrame `receiver`, and registers it.

    Args:
      node: The call.
      receiver: The DataFrame expression.
      method: One of `_TEMP_VIEW_METHODS`; `createOrReplaceGlobalTempView` gives
        a `global_temp` view.
      start: The index in `templates` of the first record found in `node`.
    """
    name_node = python_values.call_arg(node, 0, "name")
    if name_node is None:
      return
    is_global = method == _GLOBAL_TEMP_VIEW_METHOD
    record = self._add_template(
        TemplateOp.VIEW,
        TemplateKind.TABLE,
        self._evaluate_str(name_node),
        method,
        node,
        attrs={"view_type": "global_temp" if is_global else "temp"},
        sources=self._frame(receiver, start),
    )
    if record is not None:
      _register_temp_view(self._unit, record, is_global=is_global)

  def _add_template(
      self,
      op: TemplateOp,
      kind: TemplateKind,
      value: python_values.StrValue,
      api: str,
      node: ast.expr,
      *,
      streaming: bool = False,
      attrs: Mapping[str, object] | None = None,
      sources: tuple[TemplateRecord, ...] = (),
  ) -> TemplateRecord | None:
    """Records a template at the line of `node`, with the scope's attrs.

    In a specialised helper body the record goes to the outermost call site.
    A table read of a registered temp view gets `via_temp_view` and stands for
    the view's sources.

    Args:
      op: What the code does.
      kind: What `value` names.
      value: The folded name, path or text.
      api: The matched call.
      node: The call or decorator.
      streaming: Whether the call reads or writes a stream.
      attrs: Extra attrs.
      sources: For a view, the records its DataFrame came from.

    Returns:
      The record, or None (with a warning) if `value` is blank.
    """
    line = self._line(node)
    cell, record_line = self._site or (self._cell, line)
    record = _new_template(
        op,
        kind,
        value,
        api,
        _Location(cell.index, record_line, cell.file),
        self._session,
        self._unit,
        streaming=streaming,
        attrs=attrs,
        context=self._context,
        sources=sources,
    )
    if record is None:
      self.warnings.append(_blank_name_warning(line, api))
    else:
      self.templates.append(record)
    return record

  def _set_session(
      self, key: str, value: python_values.StrValue, node: ast.expr
  ) -> None:
    """Sets the session's current catalog or database, and records it."""
    self._session[key] = value.pattern
    self._add_param(
        python_values.ParamSource.SESSION, key, ParamRole.SET, value, node
    )

  def _param_call(self, node: ast.Call) -> None:
    """Records a call that defines or sets a value source as a param."""
    func = python_values.dotted_name(node.func) or ""
    if func in WIDGET_DEFINERS:
      name = self._literal(python_values.call_arg(node, 0, "name"))
      default = python_values.call_arg(node, 1, "defaultValue")
      self._param_definition(
          python_values.ParamSource.WIDGET,
          name,
          ParamRole.DEFINE,
          default,
          node,
      )
    elif (source := VALUE_SETTERS.get(func)) is not None:
      key = self._literal(python_values.call_arg(node, 0, "key"))
      value = python_values.call_arg(node, 1, "value")
      self._param_definition(source, key, ParamRole.SET, value, node)
    elif func == _MOUNT:
      mount_point = python_values.call_arg(node, 1, "mount_point")
      self._param_definition(
          python_values.ParamSource.MOUNT,
          self._literal(mount_point),
          ParamRole.SET,
          python_values.call_arg(node, 0, "source"),
          node,
      )
    elif func in SESSION_SETTERS:
      self._session_setter(node, *SESSION_SETTERS[func])
    elif (
        isinstance(node.func, ast.Attribute)
        and node.func.attr == "add_argument"
    ):
      self._argparse_definition(node)

  def _session_setter(self, node: ast.Call, key: str, keyword: str) -> None:
    """Applies `spark.catalog.setCurrentDatabase/Catalog`; skips a blank name.

    Like `USE CATALOG`, `setCurrentCatalog` also resets the current database to
    `default`.

    Args:
      node: The call.
      key: `current_database` or `current_catalog`.
      keyword: The keyword the name can be passed by.
    """
    argument = python_values.call_arg(node, 0, keyword)
    if argument is None:
      return
    value = self._evaluate_str(argument)
    if value.pattern.strip():
      self._set_session(key, value, node)
      if key == _CURRENT_CATALOG:
        default = python_values.StrValue((sql_extractor.DEFAULT_DATABASE,))
        self._set_session(_CURRENT_DATABASE, default, node)
    else:
      self.warnings.append(
          f"Line {self._line(node)}: {key} set to a blank name"
      )

  def _literal(self, node: ast.expr | None) -> str | None:
    """Returns the text of a literal key, or None; see `key_text`."""
    if node is None:
      return None
    return python_values.key_text(self._evaluate_str(node))

  def _param_definition(
      self,
      source: python_values.ParamSource,
      key: str | None,
      role: ParamRole,
      value_node: ast.expr | None,
      node: ast.Call,
  ) -> None:
    """Records a param defined or set by a call.

    A conf key that is set is added to the unit's conf keys.

    Args:
      source: The param source.
      key: The param key; a missing (non-literal) key gives a warning instead of
        a record.
      role: `define` or `set`.
      value_node: The default or value argument, or None if there is none.
      node: The call.
    """
    if not key:
      self.warnings.append(
          f"Line {self._line(node)}: {source} {role} with a non-literal key"
      )
      return
    if source == python_values.ParamSource.CONF and role == ParamRole.SET:
      self._unit.conf_keys.add(key)
    value = None if value_node is None else self._evaluate(value_node)
    self._add_param(source, key, role, value, node)

  def _argparse_definition(self, node: ast.Call) -> None:
    """Records `<parser>.add_argument(...)` as an `argv` definition.

    The key is the argument's `dest`: the `dest=` keyword, or the first long
    option (else the first option or name) without dashes, `-` read as `_`.

    Args:
      node: The `add_argument` call.
    """
    keywords = {kw.arg: kw.value for kw in node.keywords if kw.arg}
    flags = [text for flag in node.args if (text := self._literal(flag))]
    if (dest_node := keywords.get("dest")) is not None:
      dest = self._literal(dest_node)
    elif flags and len(flags) == len(node.args):
      long = next((flag for flag in flags if flag.startswith("--")), flags[0])
      dest = long.lstrip("-").replace("-", "_")
    else:
      dest = None
    self._param_definition(
        python_values.ParamSource.ARGV,
        dest,
        ParamRole.DEFINE,
        keywords.get("default"),
        node,
    )

  def _bind(self, target: ast.expr, value: ast.expr) -> None:
    """Binds a name or folds `d["k"]`; other targets go to `bind_unknown`."""
    if isinstance(target, ast.Name):
      self._assign(target, self._evaluate(value))
      return
    if isinstance(target, ast.Subscript):
      key = self._literal(target.slice)
      if key is not None and self._update_dict(
          target.value, {key: self._evaluate(value)}
      ):
        self.visit(target.slice)  # A read, as in `bind_unknown`.
        return
    self.bind_unknown(target, value)

  def _update_dict(
      self, receiver: ast.expr, items: Mapping[str, python_values.Value]
  ) -> bool:
    """Sets `items` in the dict that the name `receiver` binds, if it can.

    It cannot when `receiver` is not a name bound to a dict, or another name of
    this scope, or any name of an enclosing scope, holds that dict (an alias, a
    dict nesting it, or the enclosing scope's own binding): their view of it
    would go stale.

    Args:
      receiver: The mutated expression, e.g. `d` in `d["k"] = v`.
      items: The new values, by key.

    Returns:
      Whether the items were set.
    """
    if not isinstance(receiver, ast.Name):
      return False
    target = self._env.get(receiver.id)
    if not isinstance(target, python_values.DictValue) or self.is_shared(
        target, skip=receiver.id
    ):
      return False
    merged = {**dict(target.items), **items}
    self._env[receiver.id] = python_values.DictValue(tuple(merged.items()))
    return True

  def is_shared(
      self, target: python_values.Value, skip: str | None = None
  ) -> bool:
    """Returns whether a name (not `skip`) here or outside holds `target`."""
    return any(
        name != skip and _holds(value, target)
        for name, value in self._env.items()
    ) or (self._parent is not None and self._parent.is_shared(target))

  def _assign(self, target: ast.Name, value: python_values.Value) -> None:
    """Binds `target` to `value`; at the top level, records where."""
    self._rebind(target.id, value)
    if self._parent is None:
      cell = self._cell
      location = _Location(cell.index, self._line(target), cell.file)
      self._unit.bound_at[target.id] = location

  def _rebind(self, name: str, value: python_values.Value) -> None:
    """Binds `name` to `value` and drops its frame."""
    self._env[name] = value
    self._frames.pop(name, None)


def _is_scalar_or_subscript(expr: ast.expr) -> bool:
  """Returns whether `expr` ends in a scalar action or subscripting."""
  match expr:
    case ast.Subscript():
      return True
    case ast.Call(func=ast.Attribute(attr=method)):
      return method in _SCALAR_FRAME_METHODS
  return False


def _root_name(node: ast.expr) -> str | None:
  """Returns the name a subscript/attribute chain starts from, or None."""
  while isinstance(node, (ast.Subscript, ast.Attribute)):
    node = node.value
  return node.id if isinstance(node, ast.Name) else None


def _holds(value: python_values.Value, target: python_values.Value) -> bool:
  """Returns whether `value` is, or contains, the same container `target`."""
  if not isinstance(target, python_values.Container):
    return False
  if value is target:
    return True
  match value:
    case python_values.DictValue(items=items):
      return any(_holds(item, target) for _, item in items)
    case python_values.SeqValue(items=items):
      return any(_holds(item, target) for item in items)
  return False


def _call_chain(func: ast.expr) -> tuple[str | None, tuple[str, ...]]:
  """Returns the root name and the attribute names of a call chain.

  For example `df.write.mode("overwrite").saveAsTable` gives
  `("df", ("write", "mode", "saveAsTable"))`.

  Args:
    func: The `func` of an `ast.Call`.

  Returns:
    The name the chain starts from, or None if it starts from another
    expression; and the attribute names in source order.
  """
  methods: list[str] = []
  current = func
  while isinstance(current, (ast.Attribute, ast.Call)):
    if isinstance(current, ast.Attribute):
      methods.append(current.attr)
      current = current.value
    else:
      current = current.func
  root = current.id if isinstance(current, ast.Name) else None
  return root, tuple(reversed(methods))


def _unknown_name(name: str) -> python_values.StrValue:
  """Returns `unknown:<name>`, for a name a `def`, `class` or `case` binds."""
  return python_values.StrValue((python_values.Hole("unknown", name),))


def _bind_arguments(
    helper: HelperFunction,
    call: ast.Call,
    evaluate: Callable[[ast.expr], python_values.Value],
) -> dict[str, python_values.Value] | None:
  """Returns the value of each parameter of `helper` in `call`, or None.

  Positional arguments bind first, then keywords, then the helper's defaults;
  a parameter left unbound (also `*args` and `**kwargs`) keeps its `arg:`
  hole.

  Args:
    helper: The called helper.
    call: The call.
    evaluate: Folds an argument in the caller's scope.

  Returns:
    The values by parameter name; None for a call that passes `*a` or `**k`,
    too many positional arguments, an unknown keyword or a parameter twice.
  """
  arguments = helper.node.args
  positional = [a.arg for a in (*arguments.posonlyargs, *arguments.args)]
  if any(isinstance(argument, ast.Starred) for argument in call.args) or (
      len(call.args) > len(positional) and arguments.vararg is None
  ):
    return None
  bound = {name: evaluate(a) for name, a in zip(positional, call.args)}
  keywords = {a.arg for a in (*arguments.args, *arguments.kwonlyargs)}
  for keyword in call.keywords:
    if keyword.arg is None or keyword.arg in bound:
      return None
    if keyword.arg in keywords:
      bound[keyword.arg] = evaluate(keyword.value)
    elif arguments.kwarg is None:
      return None
  return {**helper.defaults, **bound}


def _reaches_parameterized(
    helper: HelperFunction,
    module_env: Mapping[str, python_values.Value],
    functions: Mapping[int, HelperFunction],
    seen: frozenset[HelperFunction] = frozenset(),
) -> bool:
  """Returns whether `helper` has an `arg:` hole or calls a helper that does."""
  if helper.parameterized:
    return True
  seen |= {helper}
  callees = (
      functions.get(id(helper.env.get(name, module_env.get(name))))
      for name in helper.callees
  )
  return any(
      callee is not None
      and callee not in seen
      and _reaches_parameterized(callee, module_env, functions, seen)
      for callee in callees
  )


def _parameter_holes(
    arguments: ast.arguments,
) -> dict[str, python_values.StrValue]:
  """Returns an `arg:<name>` hole for each parameter, by name."""
  return {
      argument.arg: python_values.StrValue((
          python_values.Hole("arg", argument.arg),
      ))
      for argument in (
          *arguments.posonlyargs,
          *arguments.args,
          *arguments.kwonlyargs,
          *filter(None, (arguments.vararg, arguments.kwarg)),
      )
  }


def _keyword(node: ast.expr, name: str) -> ast.expr | None:
  """Returns the `name=` argument of a call, or None (also for a non-call)."""
  if not isinstance(node, ast.Call):
    return None
  return next((kw.value for kw in node.keywords if kw.arg == name), None)


def _dlt_module(
    node: ast.Import | ast.ImportFrom, alias: ast.alias
) -> str | None:
  """Returns `dlt` or `dp` if `alias` imports the DLT or Lakeflow module."""
  match node:
    case ast.Import() if alias.name == "dlt":
      return "dlt"
    case ast.Import() if alias.name == "pyspark.pipelines" and alias.asname:
      return "dp"
    case ast.ImportFrom(module="pyspark") if alias.name == "pipelines":
      return "dp"
  return None


def _match_api(
    root: str | None, methods: tuple[str, ...], dlt_roots: Mapping[str, str]
) -> _Api | None:
  """Returns the call that a call chain makes, or None.

  Args:
    root: The name the chain starts from, or None.
    methods: The attribute names of the chain, in source order.
    dlt_roots: The names bound to the DLT or Lakeflow module.
  """
  if not methods:
    return None
  *before, last = methods
  if root is not None and not before:
    api = _match_module_api(root, last, dlt_roots)
    if api is not None:
      return api
  if last in _FILE_FORMATS or last in _PATH_VERBS:
    return _match_path_api(before, last)
  return _match_table_api(root, before, last)


def _match_module_api(
    root: str, function: str, dlt_roots: Mapping[str, str]
) -> _Api | None:
  """Returns a `DeltaTable` opener or a DLT read, `<root>.<function>(...)`."""
  kind = _DELTA_OPENERS.get(f"{root}.{function}")
  if kind is not None:
    api = f"{root}.{function}"
    return _Api(TemplateOp.READ, kind, api, arg_index=1)
  if root in dlt_roots and function in _DLT_READS:
    return _Api(
        TemplateOp.READ,
        TemplateKind.TABLE,
        f"{dlt_roots[root]}.{function}",
        streaming=_DLT_READS[function],
        dlt=True,
    )
  return None


def _match_path_api(before: Sequence[str], last: str) -> _Api | None:
  """Returns a path read or write, or None.

  The closest reader or writer attribute decides, so in
  `spark.read.csv(a).write.parquet(b)` the outer call writes `b`.

  Args:
    before: The attribute names of the chain before the method.
    last: The method.
  """
  source = next((s for s in reversed(before) if s in _PATH_SOURCES), None)
  if source is None:
    return None
  op, verb = _PATH_SOURCES[source]
  if last not in _FILE_FORMATS and last != verb:
    return None
  streaming = source == "readStream"
  return _Api(op, TemplateKind.PATH, f"{source}.{last}", streaming=streaming)


def _match_table_api(
    root: str | None, before: Sequence[str], last: str
) -> _Api | None:
  """Returns a table read or write, or SQL text, or None."""
  if last == "table":
    if "writeStream" in before:
      return _Api(
          TemplateOp.WRITE,
          TemplateKind.TABLE,
          "writeStream.table",
          streaming=True,
      )
    if "readStream" in before:
      return _Api(
          TemplateOp.READ,
          TemplateKind.TABLE,
          "readStream.table",
          streaming=True,
      )
    if "read" in before:
      return _Api(TemplateOp.READ, TemplateKind.TABLE, "read.table")
    if root == "spark" and not before:
      return _Api(TemplateOp.READ, TemplateKind.TABLE, "spark.table")
  elif last in ("saveAsTable", "insertInto") and "write" in before:
    return _Api(TemplateOp.WRITE, TemplateKind.TABLE, f"write.{last}")
  elif last == "writeTo":
    return _Api(TemplateOp.WRITE, TemplateKind.TABLE, "writeTo")
  elif last == "toTable" and "writeStream" in before:
    return _Api(
        TemplateOp.WRITE,
        TemplateKind.TABLE,
        "writeStream.toTable",
        streaming=True,
    )
  elif last == "sql":
    if root == "spark" and not before:
      return _Api(TemplateOp.SQL, TemplateKind.SQL, "spark.sql")
    if before[-1:] == ["sparkSession"]:
      return _Api(TemplateOp.SQL, TemplateKind.SQL, "sparkSession.sql")
  return None
