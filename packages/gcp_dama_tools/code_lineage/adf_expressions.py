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

"""Evaluates Azure Data Factory (ADF) expressions from pipeline definitions.

`evaluate` folds an ADF value (`@expr`, `@{...}` interpolation, an
`{"type": "Expression"}` object, or a literal) to the value ADF would compute
from what the definitions fix: parameter defaults, global parameters, variables,
`item()`, linked-service parameters and system values. Anything only a run
knows (activity outputs, run IDs, trigger data) becomes a `Hole` with a reason,
and text keeps a `pattern` with `{<reason>:<detail>}` placeholders. Functions
follow ADF's own rules (case-insensitive names, `equals` with case,
`startsWith`/`endsWith`/`contains`/`indexOf` without, basic ISO `formatDateTime`
formats). A run's time (`utcNow()`, trigger times) is a `run_time` hole whose
detail is the format a date function gives it, e.g. `{run_time:yyyyMMdd}`. The
module uses only the standard library and never touches the store, so other ADF
tools can reuse it.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence
import dataclasses
import datetime
import enum
import json
import math
import operator
import re
import types


class HoleReason(enum.StrEnum):
  """Why part of a value is unknown; equal to `binding.UnresolvedReason`."""

  ACTIVITY_OUTPUT = "activity_output"
  RUN_VALUE = "run_value"
  RUN_TIME = "run_time"
  NO_BINDING = "no_binding"
  UNKNOWN_EXPRESSION = "unknown_expression"
  # A run's value that holds the dump reader's secret marker.
  REDACTED_SECRET = "redacted_secret"


@dataclasses.dataclass(frozen=True)
class Hole:
  """An unknown part of a value, e.g. `run_value` / `RunId`."""

  reason: HoleReason
  detail: str

  def __str__(self) -> str:
    return f"{{{self.reason}:{self.detail}}}"


@dataclasses.dataclass(frozen=True)
class Result:
  """The value of an expression.

  Attributes:
    value: The JSON value; None when there are holes.
    holes: The unknown parts, in order.
    pattern: With holes, the text with a placeholder per hole; text functions
      (`concat`, `string`, interpolation) keep the known text around them, any
      other function gives its first hole's placeholder. None when known.
  """

  value: object = None
  holes: tuple[Hole, ...] = ()
  pattern: str | None = None

  @property
  def known(self) -> bool:
    """Whether the value has no holes."""
    return not self.holes


@dataclasses.dataclass(frozen=True, kw_only=True)
class Context:
  """What the definitions fix for one evaluation.

  `global_parameters` and `linked_service` hold plain JSON values.

  Attributes:
    parameters: `pipeline().parameters` values: JSON values, or a `Result` with
      holes for a value that only a run knows (e.g. from a trigger).
    global_parameters: `pipeline().globalParameters` values.
    variables: `variables(name)` values.
    item: The `item()` of the enclosing `ForEach`; None outside one, which makes
      `item()` a `no_binding` hole.
    system: Values of `pipeline().<name>` fixed by the definition, e.g.
      `DataFactory` and `Pipeline`.
    linked_service: `linkedService()` parameter values.
  """

  parameters: Mapping[str, object] = dataclasses.field(default_factory=dict)
  global_parameters: Mapping[str, object] = dataclasses.field(
      default_factory=dict
  )
  variables: Mapping[str, Result] = dataclasses.field(default_factory=dict)
  item: Result | None = None
  system: Mapping[str, str] = dataclasses.field(default_factory=dict)
  linked_service: Mapping[str, object] = dataclasses.field(default_factory=dict)


_MAX_VALUE_CHARS = 65_536
_MAX_VALUE_ELEMENTS = 10_000
_MAX_PARSE_DEPTH = 64
_INT64_MIN = -(1 << 63)
_INT64_MAX = (1 << 63) - 1
_VALUE_SIZE_HOLE = Hole(HoleReason.UNKNOWN_EXPRESSION, "value_size")


def _valid_number(value: int | float) -> bool:
  """Returns whether a number fits ADF's 64-bit signed int or finite float."""
  if isinstance(value, bool):
    return True
  if isinstance(value, int):
    return _INT64_MIN <= value <= _INT64_MAX
  return math.isfinite(value)


def _check_num(value: int | float) -> int | float:
  """Returns `value` if it fits ADF's numeric bounds, else raises OverflowError."""
  if not _valid_number(value):
    raise OverflowError(f"number out of range: {value!r}")
  return value


def _exceeds_budget(value: object) -> bool:
  """Returns True if `value` exceeds size, element or numeric bounds."""
  chars = 0
  elements = 0
  stack: list[object] = [value]
  while stack:
    item = stack.pop()
    elements += 1
    if elements > _MAX_VALUE_ELEMENTS:
      return True
    if isinstance(item, str):
      chars += len(item)
      if chars > _MAX_VALUE_CHARS:
        return True
    elif isinstance(item, (int, float)) and not isinstance(item, bool):
      if not _valid_number(item):
        return True
    elif isinstance(item, list):
      if len(item) > _MAX_VALUE_ELEMENTS - elements:
        return True
      stack.extend(item)
    elif isinstance(item, Mapping):
      if len(item) * 2 > _MAX_VALUE_ELEMENTS - elements:
        return True
      for k, v in item.items():
        stack.append(k)
        stack.append(v)
  return False


def _merge_holes(results: Iterable[Result]) -> tuple[Hole, ...] | None:
  """Deduplicates holes across `results`; returns None if size cap is hit."""
  seen: dict[Hole, None] = {}
  for part in results:
    for hole in part.holes:
      if hole == _VALUE_SIZE_HOLE:
        return None
      seen[hole] = None
      if len(seen) > _MAX_VALUE_ELEMENTS:
        return None
  return tuple(seen)


def evaluate(raw: object, context: Context) -> Result:
  """Returns the value of an ADF definition value in `context`.

  Args:
    raw: A string starting with `@` (an expression; `@@` is a literal `@`), a
      string with `@{...}` parts, an `{"type": "Expression", "value": ...}`
      object, or any other JSON value, which is a literal.
    context: The values the definitions fix.

  Returns:
    The value, or holes with a pattern; text that does not parse gives one
    `unknown_expression` hole with the text as detail.
  """
  if isinstance(raw, Mapping) and raw.get("type") == "Expression":
    raw = raw.get("value")
    if not isinstance(raw, str):
      return _hole(HoleReason.UNKNOWN_EXPRESSION, "Expression")
  if not isinstance(raw, str):
    if _exceeds_budget(raw):
      return _hole(HoleReason.UNKNOWN_EXPRESSION, "value_size")
    return Result(raw)
  if len(raw) > _MAX_VALUE_CHARS:
    return _hole(HoleReason.UNKNOWN_EXPRESSION, "value_size")
  evaluator = _Evaluator(context)
  try:
    if raw.startswith("@") and not raw.startswith(("@{", "@@")):
      parser = _Parser(raw, 1)
      node = parser.expression()
      if raw[parser.pos :].strip():
        raise _ParseError(f"unexpected text at {parser.pos}")
      result = evaluator.eval(node)
    elif "@{" in raw:
      result = evaluator.interpolate(raw)
    else:
      result = Result(raw[1:] if raw.startswith("@@") else raw)
  except _ParseError:
    result = _hole(HoleReason.UNKNOWN_EXPRESSION, raw)
  if result.known:
    if _exceeds_budget(result.value):
      return _hole(HoleReason.UNKNOWN_EXPRESSION, "value_size")
  elif (
      len(result.holes) > _MAX_VALUE_ELEMENTS
      or (result.pattern is not None and len(result.pattern) > _MAX_VALUE_CHARS)
      or any(len(h.detail) > _MAX_VALUE_CHARS for h in result.holes)
  ):
    return _hole(HoleReason.UNKNOWN_EXPRESSION, "value_size")
  return result


def _hole(reason: HoleReason, detail: str) -> Result:
  hole = Hole(reason, detail)
  return Result(None, (hole,), str(hole))


# Parsing: literals, function calls, `.name`, `?.name` and `[expr]`.


class _ParseError(ValueError):
  pass


@dataclasses.dataclass(frozen=True)
class _Literal:
  value: object


@dataclasses.dataclass(frozen=True)
class _Call:
  name: str
  args: tuple["_Node", ...]


@dataclasses.dataclass(frozen=True)
class _Access:
  target: "_Node"
  key: "_Node"
  safe: bool


_Node = _Literal | _Call | _Access

_TOKEN = re.compile(
    r"""
    \s*(?:
      (?P<str>'(?:[^']|'')*')     # A quoted string; '' is a quote.
      | (?P<num>-?\d+(?:\.\d+)?)  # An integer or decimal number.
      | (?P<name>[A-Za-z_]\w*)    # A function, member or constant name.
      | (?P<op>\?\.|[(),.\[\]}])  # Safe navigation or a delimiter.
    )
    """,
    re.VERBOSE,
)
_CONSTANTS: Mapping[str, object] = types.MappingProxyType(
    {"true": True, "false": False, "null": None}
)


class _Parser:
  """A recursive-descent parser of one expression starting at `pos`."""

  def __init__(self, text: str, pos: int) -> None:
    self.text = text
    self.pos = pos
    self._depth = 0

  def _next(self) -> re.Match[str]:
    match = _TOKEN.match(self.text, self.pos)
    if match is None:
      raise _ParseError(f"unexpected text at {self.pos}")
    self.pos = match.end()
    return match

  def accept(self, op: str) -> bool:
    match = _TOKEN.match(self.text, self.pos)
    if match is None or match["op"] != op:
      return False
    self.pos = match.end()
    return True

  def expression(self) -> _Node:
    """Parses a primary expression and its member and index accesses."""
    saved_depth = self._depth
    self._depth += 1
    if self._depth > _MAX_PARSE_DEPTH:
      raise _ParseError("expression nesting exceeds depth limit")
    try:
      token = self._next()
      if token["str"]:
        node = _Literal(token["str"][1:-1].replace("''", "'"))
      elif token["num"]:
        num = token["num"]
        try:
          parsed: int | float = float(num) if "." in num else int(num)
        except ValueError as exc:
          raise _ParseError(f"invalid number at {token.start()}") from exc
        if not _valid_number(parsed):
          raise _ParseError(f"number out of range at {token.start()}")
        node = _Literal(parsed)
      elif token["name"] and self.accept("("):
        args: list[_Node] = []
        if not self.accept(")"):
          args.append(self.expression())
          while self.accept(","):
            args.append(self.expression())
          if not self.accept(")"):
            raise _ParseError(f"missing ')' at {self.pos}")
        node = _Call(token["name"], tuple(args))
      elif token["name"] in _CONSTANTS:
        node = _Literal(_CONSTANTS[token["name"]])
      else:
        raise _ParseError(f"unexpected {token[0].strip()!r} at {token.start()}")
      while True:
        if self.accept("["):
          self._depth += 1
          if self._depth > _MAX_PARSE_DEPTH:
            raise _ParseError("expression nesting exceeds depth limit")
          node = _Access(node, self.expression(), safe=False)
          if not self.accept("]"):
            raise _ParseError(f"missing ']' at {self.pos}")
        elif (safe := self.accept("?.")) or self.accept("."):
          self._depth += 1
          if self._depth > _MAX_PARSE_DEPTH:
            raise _ParseError("expression nesting exceeds depth limit")
          name = self._next()["name"]
          if not name:
            raise _ParseError(f"missing member name at {self.pos}")
          node = _Access(node, _Literal(name), safe)
        else:
          return node
    finally:
      self._depth = saved_depth


# Evaluation.

_MISSING = object()
_SCOPES = ("parameters", "globalParameters")
_TRIGGER_FUNCTIONS = ("trigger", "triggerbody", "triggeroutputs")


def _lookup(container: object, key: object) -> object:
  """Returns a member (exact name, else any case) or item, or `_MISSING`."""
  if isinstance(container, Mapping) and isinstance(key, str):
    if (exact := container.get(key, _MISSING)) is not _MISSING:
      return exact
    folded = key.lower()
    return next(
        (v for k, v in container.items() if k.lower() == folded), _MISSING
    )
  if (
      isinstance(container, list)
      and isinstance(key, int)
      and not isinstance(key, bool)
      and 0 <= key < len(container)
  ):
    return container[key]
  return _MISSING


def _scope_name(node: _Node) -> str | None:
  """Names the definition scope `node` reads, whose missing members are holes."""
  if isinstance(node, _Call) and node.name.lower() == "linkedservice":
    return "linkedService"
  if (
      isinstance(node, _Access)
      and isinstance(node.target, _Call)
      and node.target.name.lower() == "pipeline"
      and isinstance(node.key, _Literal)
  ):
    member = str(node.key.value).lower()
    return next((s for s in _SCOPES if s.lower() == member), None)
  return None


def _joined(parts: Sequence[Result]) -> Result:
  """Concatenates parts as text, keeping a pattern when some have holes."""
  holes = _merge_holes(parts)
  if holes is None:
    return _hole(HoleReason.UNKNOWN_EXPRESSION, "value_size")
  texts: list[str] = []
  total = 0
  for part in parts:
    try:
      piece = _to_text(part.value) if part.pattern is None else part.pattern
    except ValueError:
      return _hole(HoleReason.UNKNOWN_EXPRESSION, "value_size")
    total += len(piece)
    if total > _MAX_VALUE_CHARS:
      return _hole(HoleReason.UNKNOWN_EXPRESSION, "value_size")
    texts.append(piece)
  joined = "".join(texts)
  return Result(None, holes, joined) if holes else Result(joined)


class _Evaluator:
  """Evaluates parsed expressions in one context."""

  def __init__(self, context: Context) -> None:
    self.context = context

  def interpolate(self, text: str) -> Result:
    """Evaluates a string with `@{...}` parts and `@@` escapes."""
    parts: list[Result] = []
    literal: list[str] = []
    pos = 0
    while pos < len(text):
      if text.startswith("@@", pos):
        literal.append("@")
        pos += 2
      elif text.startswith("@{", pos):
        parser = _Parser(text, pos + 2)
        node = parser.expression()
        if not parser.accept("}"):
          raise _ParseError(f"missing '}}' at {parser.pos}")
        parts += [Result("".join(literal)), self.eval(node)]
        literal, pos = [], parser.pos
      else:
        literal.append(text[pos])
        pos += 1
    return _joined([*parts, Result("".join(literal))])

  def eval(self, node: _Node) -> Result:
    if isinstance(node, _Literal):
      return Result(node.value)
    if isinstance(node, _Access):
      return self._access(node)
    return self._call(node)

  def _access(self, node: _Access) -> Result:
    """Evaluates `target.key`, `target?.key` or `target[key]`."""
    key = self.eval(node.key)
    if key.holes:
      return key
    if (
        isinstance(node.target, _Call)
        and node.target.name.lower() == "pipeline"
    ):
      return self._pipeline_member(key.value)
    if _scope_name(node.target) == "parameters":  # Siblings of holes too.
      found = _lookup(self.context.parameters, key.value)
      if isinstance(found, Result):  # A parameter that only a run knows.
        return found
      if found is not _MISSING:
        return Result(found)
      return _hole(HoleReason.NO_BINDING, f"parameters.{key.value}")
    target = self.eval(node.target)
    if target.holes:
      # A trigger's time members (`scheduledTime`, `windowStartTime`, ...).
      if (
          target.holes[0].reason == HoleReason.RUN_VALUE
          and isinstance(key.value, str)
          and key.value.lower().endswith("time")
      ):
        return _hole(HoleReason.RUN_TIME, key.value)
      return target
    found = _lookup(target.value, key.value)
    if found is not _MISSING:
      return Result(found)
    if scope := _scope_name(node.target):
      return _hole(HoleReason.NO_BINDING, f"{scope}.{key.value}")
    if node.safe:
      return Result(None)
    return _hole(HoleReason.UNKNOWN_EXPRESSION, str(key.value))

  def _pipeline_member(self, name: object) -> Result:
    """Evaluates `pipeline().<name>`."""
    if not isinstance(name, str):
      return _hole(HoleReason.UNKNOWN_EXPRESSION, "pipeline")
    lowered = name.lower()
    if lowered == "parameters":  # Unknown as a whole if one value is.
      holes = _merge_holes(
          v for v in self.context.parameters.values() if isinstance(v, Result)
      )
      if holes is None:
        return _hole(HoleReason.UNKNOWN_EXPRESSION, "value_size")
      if holes:
        return Result(None, holes, str(holes[0]))
      return Result(dict(self.context.parameters))
    if lowered == "globalparameters":
      return Result(dict(self.context.global_parameters))
    value = _lookup(self.context.system, name)
    if value is not _MISSING:
      return Result(value)
    if lowered.startswith("trigger") and lowered.endswith("time"):
      return _hole(HoleReason.RUN_TIME, name)
    if lowered in ("runid", "groupid") or lowered.startswith("trigger"):
      return _hole(HoleReason.RUN_VALUE, name)
    return _hole(HoleReason.NO_BINDING, f"pipeline.{name}")

  def _call(self, node: _Call) -> Result:
    """Evaluates a root (`item()`, `variables()`, ...) or function call."""
    name = node.name.lower()
    if name == "if" and len(node.args) == 3:
      condition = self.eval(node.args[0])
      if condition.holes:
        return Result(None, condition.holes, str(condition.holes[0]))
      if isinstance(condition.value, bool):
        return self.eval(node.args[1 if condition.value else 2])
      return _hole(HoleReason.UNKNOWN_EXPRESSION, node.name)
    if name == "item":
      if self.context.item is None:
        return _hole(HoleReason.NO_BINDING, "item")
      return self.context.item
    if name == "linkedservice":
      return Result(dict(self.context.linked_service))
    if name in _TRIGGER_FUNCTIONS:
      return _hole(HoleReason.RUN_VALUE, node.name)
    args = [self.eval(arg) for arg in node.args]
    sole_arg = args[0].value if len(args) == 1 else None
    if name in ("activity", "variables") and len(args) == 1 and args[0].holes:
      return args[0]
    if name == "activity" and isinstance(sole_arg, str):
      return _hole(HoleReason.ACTIVITY_OUTPUT, sole_arg)
    if name == "variables" and isinstance(sole_arg, str):
      found = _lookup(self.context.variables, sole_arg)
      if isinstance(found, Result):
        return found
      return _hole(HoleReason.NO_BINDING, f"variables.{sole_arg}")
    if name == "concat":
      return _joined(args)
    if name == "utcnow":
      return _hole(HoleReason.RUN_TIME, str(sole_arg or node.name))
    function = _FUNCTIONS.get(name)
    if function is None and name not in _FORMAT_ARG:
      return _hole(HoleReason.UNKNOWN_EXPRESSION, node.name)
    holes = _merge_holes(args)
    if holes is None:
      return _hole(HoleReason.UNKNOWN_EXPRESSION, "value_size")
    if holes:
      if name == "string" and len(args) == 1:
        return args[0]
      # A date function of a run's time: its format, else the time's detail.
      first = args[0].holes[0] if args[0].holes else None
      if name in _FORMAT_ARG and first and first.reason in _TIME_REASONS:
        index = _FORMAT_ARG[name]
        fmt = args[index].value if index < len(args) else None
        detail = fmt if isinstance(fmt, str) else first.detail
        return _hole(HoleReason.RUN_TIME, detail)
      return Result(None, holes, str(holes[0]))
    if function is None:
      return _hole(HoleReason.UNKNOWN_EXPRESSION, node.name)
    try:
      value = function(*(arg.value for arg in args))
      if _exceeds_budget(value):
        return _hole(HoleReason.UNKNOWN_EXPRESSION, node.name)
      return Result(value)
    except (
        ArithmeticError,
        AttributeError,
        LookupError,
        RecursionError,  # `json()` of too deeply nested text.
        TypeError,
        ValueError,
    ):
      return _hole(HoleReason.UNKNOWN_EXPRESSION, node.name)


# Functions. Python errors on wrong types or ranges become
# `unknown_expression` holes, as ADF fails the activity.


def _to_text(value: object) -> str:
  """Converts like ADF's `string()`: `True`, compact JSON, `""` for null."""
  if isinstance(value, str):
    return value
  if isinstance(value, bool):
    return str(value)
  if value is None:
    return ""
  if isinstance(value, float) and value.is_integer():
    return str(int(value))
  if isinstance(value, (int, float)):
    return str(value)
  if isinstance(value, (list, Mapping)) and _exceeds_budget(value):
    raise ValueError("value exceeds size budget")
  return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def _num(value: object) -> int | float:
  if isinstance(value, (int, float)) and not isinstance(value, bool):
    return _check_num(value)
  raise TypeError(f"not a number: {value!r}")


def _count(value: object) -> int:
  if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
    return value
  raise ValueError(f"not a count: {value!r}")


def _list(value: object) -> list[object]:
  if isinstance(value, list):
    return value
  raise TypeError(f"not an array: {value!r}")


def _seq(value: object) -> str | list[object]:
  if isinstance(value, (str, list)):
    return value
  raise TypeError(f"not a string or array: {value!r}")


def _bools(values: Sequence[object]) -> list[bool]:
  if all(isinstance(v, bool) for v in values):
    return [bool(v) for v in values]
  raise TypeError(f"not booleans: {values!r}")


def _nums(values: Sequence[object]) -> list[int | float]:
  """Returns the numbers of `min`/`max`: the arguments, or one array of them."""
  if len(values) == 1 and isinstance(values[0], list):
    values = values[0]
  return [_num(v) for v in values]


def _same(a: object, b: object) -> bool:
  """Compares like `equals`: with case, and a boolean never equals a number."""
  return isinstance(a, bool) == isinstance(b, bool) and a == b


def _to_int(value: object) -> int:
  if isinstance(value, str):
    return int(_check_num(int(value.strip())))
  num = _num(value)
  if isinstance(num, float) and (num < _INT64_MIN or num >= (1 << 63)):
    raise OverflowError(f"integer out of range: {num!r}")
  return int(_check_num(int(num)))


def _to_bool(value: object) -> bool:
  if isinstance(value, bool):
    return value
  if isinstance(value, str) and value.lower() in ("true", "false"):
    return value.lower() == "true"
  return _num(value) != 0


def _substring(text: object, start: object, length: object = None) -> str:
  if not isinstance(text, str):
    raise TypeError(f"not a string: {text!r}")
  begin = _count(start)
  end = len(text) if length is None else begin + _count(length)
  if begin > len(text) or end > len(text):
    raise IndexError(f"substring [{begin}:{end}] is past {len(text)}")
  return text[begin:end]


def _replace(text: object, old: object, new: object) -> str:
  """Replaces `old` with `new`, checking output size before allocating."""
  if (
      not isinstance(text, str)
      or not isinstance(old, str)
      or not isinstance(new, str)
  ):
    raise TypeError("replace expects strings")
  delta = len(new) - len(old)
  if delta > 0:
    count = len(text) + 1 if not old else text.count(old)
    if len(text) + count * delta > _MAX_VALUE_CHARS:
      raise ValueError("replace result exceeds size budget")
  return text.replace(old, new)


def _join(collection: object, sep: object) -> str:
  """Joins array items with `sep`, checking output size before allocating."""
  if not isinstance(sep, str):
    raise TypeError(f"not a string: {sep!r}")
  items = _list(collection)
  parts: list[str] = []
  total = 0
  for index, item in enumerate(items):
    piece = _to_text(item)
    total += len(piece) + (len(sep) if index else 0)
    if total > _MAX_VALUE_CHARS:
      raise ValueError("join result exceeds size budget")
    parts.append(piece)
  return sep.join(parts)


def _add(a: object, b: object) -> int | float:
  return _check_num(_num(a) + _num(b))


def _sub(a: object, b: object) -> int | float:
  return _check_num(_num(a) - _num(b))


def _mul(a: object, b: object) -> int | float:
  return _check_num(_num(a) * _num(b))


def _contains(collection: object, value: object) -> bool:
  if isinstance(collection, str) and isinstance(value, str):
    return value.lower() in collection.lower()
  if isinstance(collection, list):
    return any(_same(x, value) for x in collection)
  if isinstance(collection, Mapping):
    return _lookup(collection, value) is not _MISSING
  raise TypeError(f"cannot search {collection!r}")


# Minimal ISO date formatting for static `formatDateTime(...)` calls; dynamic
# times (`utcNow`, trigger times) bypass static evaluation via `_FORMAT_ARG`.
_ISO_FORMAT_TOKEN = re.compile(r"yyyy|yy|MM|M|dd|d|HH|H|mm|m|ss|s|K|.")
_TIME_REASONS = (HoleReason.RUN_VALUE, HoleReason.RUN_TIME)
# The index of each date function's optional format argument; past the end
# for functions that return a number so dynamic times keep their detail.
_FORMAT_ARG: Mapping[str, int] = types.MappingProxyType({
    **dict.fromkeys(
        ("formatdatetime", "startofday", "startofhour", "startofmonth"), 1
    ),
    **dict.fromkeys(("dayofweek", "dayofmonth", "dayofyear", "ticks"), 1),
    **dict.fromkeys(
        ("adddays", "addhours", "addminutes", "addseconds", "convertfromutc"), 2
    ),
    **dict.fromkeys(("addtotime", "subtractfromtime", "converttimezone"), 3),
})


def _format_datetime(value: object, fmt: object = None) -> str:
  """Formats an ISO 8601 timestamp (UTC) using basic ISO date/time tokens."""
  if not isinstance(value, str):
    raise TypeError(f"not a timestamp: {value!r}")
  if fmt is not None and not isinstance(fmt, str):
    raise TypeError(f"not a date format: {fmt!r}")
  moment = datetime.datetime.fromisoformat(value.strip())
  if moment.tzinfo is not None:
    moment = moment.astimezone(datetime.UTC).replace(tzinfo=None)
  if fmt is None:
    base = moment.strftime("%Y-%m-%dT%H:%M:%S")
    if moment.microsecond:
      frac = f"{moment.microsecond:06d}".rstrip("0")
      return f"{base}.{frac}Z"
    return f"{base}Z"
  if len(fmt) == 1:
    raise ValueError(f"unsupported date format: {fmt!r}")
  fields = {
      "yyyy": f"{moment.year:04d}",
      "yy": f"{moment.year % 100:02d}",
      "MM": f"{moment.month:02d}",
      "M": str(moment.month),
      "dd": f"{moment.day:02d}",
      "d": str(moment.day),
      "HH": f"{moment.hour:02d}",
      "H": str(moment.hour),
      "mm": f"{moment.minute:02d}",
      "m": str(moment.minute),
      "ss": f"{moment.second:02d}",
      "s": str(moment.second),
      "K": "Z",
  }
  return "".join(fields.get(t, t) for t in _ISO_FORMAT_TOKEN.findall(fmt))


_FUNCTIONS: Mapping[str, Callable[..., object]] = types.MappingProxyType({
    # Text.
    "substring": _substring,
    "indexof": lambda s, t: s.lower().find(t.lower()),
    "lastindexof": lambda s, t: s.lower().rfind(t.lower()),
    "startswith": lambda s, t: s.lower().startswith(t.lower()),
    "endswith": lambda s, t: s.lower().endswith(t.lower()),
    "tolower": str.lower,
    "toupper": str.upper,
    "trim": str.strip,
    "replace": _replace,
    "split": str.split,
    # Conversion.
    "string": _to_text,
    "int": _to_int,
    "bool": _to_bool,
    "json": json.loads,
    "array": lambda x: [x],
    "createarray": lambda *xs: list(xs),
    # Math.
    "add": _add,
    "sub": _sub,
    "mul": _mul,
    "min": lambda *xs: min(_nums(xs)),
    "max": lambda *xs: max(_nums(xs)),
    # Logic and comparison.
    "equals": _same,
    "greater": operator.gt,
    "greaterorequals": operator.ge,
    "less": operator.lt,
    "lessorequals": operator.le,
    "and": lambda *xs: all(_bools(xs)),
    "or": lambda *xs: any(_bools(xs)),
    "not": lambda x: not _bools([x])[0],
    "coalesce": lambda *xs: next((x for x in xs if x is not None), None),
    # Collections.
    "empty": lambda c: c is None or len(c) == 0,
    "length": len,
    "first": lambda c: seq[0] if (seq := _seq(c)) else None,
    "last": lambda c: seq[-1] if (seq := _seq(c)) else None,
    "skip": lambda c, n: c[_count(n) :],
    "take": lambda c, n: c[: _count(n)],
    "join": _join,
    "contains": _contains,
    # Dates (minimal ISO formatting; dynamic times propagate via `_FORMAT_ARG`).
    "formatdatetime": _format_datetime,
})
