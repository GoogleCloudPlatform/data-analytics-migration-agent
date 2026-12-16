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

"""Fills template holes from layered bindings and qualifies table names (S2).

`parse_pattern` reads a Template pattern back into text and holes. `resolve`
fills each hole from a `Scope` (highest-precedence layer first), following
bindings whose values have holes of their own, applies the string ops of `fn:`
holes, picks a side of `or:` holes, and says why a hole stays unresolved.
`qualify_table` applies the session catalog and database to a resolved table
name and returns its Dataset ID. `resolve` also walks `json:` key paths.
"""

from collections.abc import Mapping
import dataclasses
import enum
import json
import re

from . import ids
from . import model
from . import python_values

# A Databricks dynamic value reference, e.g. `{{job.id}}`.
_DYNAMIC_REFERENCE = re.compile(r"\{\{.*?\}\}", re.DOTALL)
_DEFAULT_DATABASE = "default"
_MISSING = object()
_UNSUPPORTED_SOURCES = frozenset({
    python_values.ParamSource.ARGV,
    python_values.ParamSource.TASK_VALUE,
    python_values.ParamSource.ENV,
    python_values.ParamSource.SYSPROP,
    python_values.ParamSource.CONFIG,
})


class Origin(enum.StrEnum):
  """Where the value bound to a hole comes from."""

  JOB_DEF = "job_def"
  ADF_DEF = "adf_def"
  # A parameter set that ADF pipeline runs received.
  RUN_OBSERVED = "run_observed"
  CALLER_ARGUMENT = "caller_argument"
  CODE_DEFAULT = "code_default"
  PATH_CONFIG = "path_config"
  # The CodeUnit's own workspace path, for `notebookPath()`.
  NOTEBOOK_CONTEXT = "notebook_context"

  @property
  def evidence_kind(self) -> model.EvidenceKind:
    """The kind of the evidence that a value of this origin supports."""
    if self == Origin.JOB_DEF:
      return model.EvidenceKind.JOB_DEF
    if self == Origin.ADF_DEF:
      return model.EvidenceKind.ADF_DEF
    if self == Origin.RUN_OBSERVED:
      return model.EvidenceKind.RUN_OBSERVED
    return model.EvidenceKind.LITERAL

  @property
  def level(self) -> model.Level:
    """The level of the evidence that a value of this origin supports."""
    return model.Level.B if self == Origin.RUN_OBSERVED else model.Level.A


class UnresolvedReason(enum.StrEnum):
  """Why a hole or a template could not be resolved."""

  NO_BINDING = "no_binding"
  UNKNOWN_EXPRESSION = "unknown_expression"
  FUNCTION_ARGUMENT = "function_argument"
  UNSUPPORTED_SOURCE = "unsupported_source"
  CYCLE = "cycle"
  DYNAMIC_REFERENCE = "dynamic_reference"
  SQL_STATEMENT_FAILED = "sql_statement_failed"
  MALFORMED_NAME = "malformed_name"
  # A string op of an `fn:` hole fails on the bound text.
  TRANSFORM_FAILED = "transform_failed"
  # ADF values that only a run knows (`adf_expressions.HoleReason`).
  ACTIVITY_OUTPUT = "activity_output"
  RUN_VALUE = "run_value"
  RUN_TIME = "run_time"
  REDACTED_SECRET = "redacted_secret"
  # A job's parameter map lost entries to the workspace dumper's redaction, so
  # a widget it does not list may still be set by the job.
  INCOMPLETE_PARAMETERS = "incomplete_parameters"


@dataclasses.dataclass(frozen=True)
class Binding:
  """A value bound to a hole.

  Attributes:
    value: The value as a pattern; it may have holes of its own.
    origin: Where the value comes from.
    param_id: The Param node that defines the value, if any.
    unresolved: Why the value is not known statically, e.g. `dynamic_reference`
      for a `{{...}}` reference that only Databricks fills at run time; None if
      it is known.
    placeholder: Whether the value is an empty or blank widget default, which
      stands for an orchestrator value: `Scope.lookup` skips it, and only an
      empty (`""`) placeholder selects the next operand of an `or:` hole.
  """

  value: str
  origin: Origin
  param_id: str | None = None
  unresolved: UnresolvedReason | None = None
  placeholder: bool = False


@dataclasses.dataclass(frozen=True)
class BoundHole:
  """A hole that `resolve` filled.

  Attributes:
    hole: The hole name, e.g. `widget:db`.
    value: The text it was filled with.
    origin: Where the value comes from.
    param_id: The Param node that defines the value, if any.
  """

  hole: str
  value: str
  origin: Origin
  param_id: str | None


@dataclasses.dataclass(frozen=True)
class UnresolvedHole:
  """A hole that `resolve` could not fill, and why."""

  hole: str
  reason: UnresolvedReason


@dataclasses.dataclass(frozen=True)
class Resolution:
  """The result of `resolve`.

  Attributes:
    text: The filled text, or None if a hole stayed unresolved.
    bound: The holes filled, nested ones included, without repeats.
    unresolved: The holes that stayed unresolved, without repeats.
  """

  text: str | None
  bound: tuple[BoundHole, ...]
  unresolved: tuple[UnresolvedHole, ...]


@dataclasses.dataclass(frozen=True)
class Scope:
  """Bindings by hole name, in layers from highest precedence to lowest.

  Attributes:
    layers: The bindings, highest precedence first.
    missing_reasons: The reason of a hole without a binding, by hole source,
      instead of the source's usual one (e.g. `no_binding` for `widget`).
  """

  layers: tuple[Mapping[str, Binding], ...]
  missing_reasons: Mapping[str, UnresolvedReason] = dataclasses.field(
      default_factory=dict
  )

  def lookup(self, hole_name: str) -> Binding | None:
    """Returns the first binding of `hole_name` that is not a placeholder."""
    return next(
        (
            layer[hole_name]
            for layer in self.layers
            if hole_name in layer and not layer[hole_name].placeholder
        ),
        None,
    )

  def placeholder(self, hole_name: str) -> Binding | None:
    """Returns the first placeholder binding of `hole_name`, if any."""
    return next(
        (
            layer[hole_name]
            for layer in self.layers
            if hole_name in layer and layer[hole_name].placeholder
        ),
        None,
    )


def parse_pattern(pattern: str) -> python_values.StrValue:
  """Parses a pattern written by `StrValue.pattern` back into a value.

  Args:
    pattern: Text with holes as `{<source>:<key>}` and literal braces doubled.

  Returns:
    The value; `parse_pattern(v.pattern) == v` for any value without empty
    hole sources.

  Raises:
    ValueError: If a brace is unbalanced or a hole has no `:`.
  """
  parts: list[str | python_values.Hole] = []
  position = 0
  while position < len(pattern):
    char = pattern[position]
    if pattern.startswith(("{{", "}}"), position):
      parts.append(char)
      position += 2
    elif char == "{":
      end = pattern.find("}", position)
      hole = pattern[position + 1 : end] if end >= 0 else ""
      source, colon, key = hole.partition(":")
      if not colon or "{" in hole:
        raise ValueError(f"Malformed hole at {position} in {pattern!r}")
      parts.append(python_values.Hole(source, key))
      position = end + 1
    elif char == "}":
      raise ValueError(f"Unbalanced '}}' at {position} in {pattern!r}")
    else:
      parts.append(char)
      position += 1
  return python_values.StrValue(tuple(parts))


def raw_binding(
    value: object, origin: Origin, param_id: str | None = None
) -> Binding | None:
  """Returns the binding of a raw JSON value, e.g. a task parameter.

  Args:
    value: The value; a str, int, float or bool is bound as its `str()`.
    origin: Where the value comes from.
    param_id: The Param node that defines the value, if any.

  Returns:
    The binding, with braces escaped and `unresolved` set to
    `dynamic_reference` for a `{{...}}` reference; None for any other type.
  """
  if not isinstance(value, (str, int, float, bool)):
    return None
  text = str(value)
  is_dynamic = _DYNAMIC_REFERENCE.search(text) is not None
  return Binding(
      value=text.replace("{", "{{").replace("}", "}}"),
      origin=origin,
      param_id=param_id,
      unresolved=UnresolvedReason.DYNAMIC_REFERENCE if is_dynamic else None,
  )


def resolve(pattern: str, scope: Scope, *, max_depth: int = 8) -> Resolution:
  """Fills the holes of `pattern` from `scope`, recursively.

  A bound value with holes (e.g. `var:db` = `sales_{widget:env}`) is filled
  the same way. A hole bound to a value that is not known statically is
  unresolved with the binding's `unresolved` reason. A hole that refers back to
  itself, or a chain deeper than `max_depth`, is unresolved with reason
  `cycle`. A hole without a binding is unresolved with a reason that depends
  on its source: `unknown` gives `unknown_expression`, `arg` gives
  `function_argument`, `argv`, `task_value`, `env`, `sysprop` and `config`
  give `unsupported_source`, others give `no_binding`. An `fn:` hole is its
  base pattern filled the same way with its string ops applied; an op that
  fails on the filled text gives `transform_failed`, as do invalid JSON or
  container mismatches in `json:` holes (missing or null keys use fallback or
  `no_binding`). An `or:` hole returns its first operand that fills to
  non-empty text, or its last operand if every earlier one fills to `""`.
  Non-final operands allow placeholder bindings (`Binding.placeholder`) while
  testing for `""`, and any non-empty operand is re-filled without placeholders,
  so only an empty (`""`) default triggers fallback (blank defaults and empty
  defaults inside composite text stay unresolved); an operand that stays
  unfilled stops evaluation and leaves the hole unfilled.

  Args:
    pattern: The pattern to fill.
    scope: The bindings.
    max_depth: The longest chain of nested bindings followed.

  Returns:
    The resolution.

  Raises:
    ValueError: If `pattern` or a bound value is not a valid pattern, or an
      `fn:`, `json:` or `or:` hole key is malformed.
  """
  resolver = _Resolver(scope, max_depth)
  text = resolver.fill(pattern, ())
  return Resolution(
      text=None if resolver.unresolved else text,
      bound=tuple(dict.fromkeys(resolver.bound)),
      unresolved=tuple(dict.fromkeys(resolver.unresolved)),
  )


class _Resolver:
  """Fills holes against one scope, collecting what it bound and missed."""

  def __init__(
      self,
      scope: Scope,
      max_depth: int,
      *,
      allow_dynamic: bool = False,
      allow_placeholder: bool = False,
  ) -> None:
    self._scope = scope
    self._max_depth = max_depth
    self._allow_dynamic = allow_dynamic
    self._allow_placeholder = allow_placeholder
    self.bound: list[BoundHole] = []
    self.unresolved: list[UnresolvedHole] = []

  def fill(self, pattern: str, chain: tuple[str, ...]) -> str | None:
    """Returns `pattern` filled, or None; `chain` holds the enclosing holes."""
    texts: list[str] = []
    complete = True
    for part in parse_pattern(pattern).parts:
      text = part if isinstance(part, str) else self._hole_text(part, chain)
      if text is None:
        complete = False
      else:
        texts.append(text)
    return "".join(texts) if complete else None

  def _hole_text(
      self, hole: python_values.Hole, chain: tuple[str, ...]
  ) -> str | None:
    """Returns the text of one hole, or None after recording why not."""
    name = hole.name
    if hole.source == python_values.TRANSFORM_SOURCE:
      base, ops = python_values.decode_transform(hole.key)
      text = self.fill(base, (*chain, name))
      if text is None:  # The base's holes are recorded.
        return None
      result = python_values.apply_ops(text, ops)
      if result is None:
        reason = UnresolvedReason.TRANSFORM_FAILED
        self.unresolved.append(UnresolvedHole(name, reason))
      return result
    if hole.source == python_values.OR_SOURCE:
      operands = python_values.decode_or(hole.key)
      next_chain = (*chain, name)
      for branch in operands[:-1]:
        scratch = _Resolver(
            self._scope,
            self._max_depth,
            allow_dynamic=self._allow_dynamic,
            allow_placeholder=True,
        )
        text = scratch.fill(branch, next_chain)
        if text is None:  # Unknown stays unknown: later operands are not used.
          self.unresolved += scratch.unresolved
          return None
        if text:  # Re-fill without placeholders so only `""` triggers fallback.
          return self.fill(branch, next_chain)
        # Keep the empty default that selects the next operand for traceability.
        self.bound += scratch.bound
      return self.fill(operands[-1], next_chain)
    found = self._scope.lookup(name)
    if found is None and self._allow_placeholder:
      found = self._scope.placeholder(name)
    if hole.source == python_values.JSON_SOURCE and found is None:
      return self._json_hole(name, hole.key, chain)
    if found is None:
      reason = self._scope.missing_reasons.get(hole.source) or _missing_reason(
          hole.source
      )
    elif found.unresolved is not None and not (
        self._allow_dynamic
        and found.unresolved == UnresolvedReason.DYNAMIC_REFERENCE
    ):
      reason = found.unresolved
    elif name in chain or len(chain) >= self._max_depth:
      reason = UnresolvedReason.CYCLE
    else:
      text = self.fill(found.value, (*chain, name))
      if text is not None:
        self.bound.append(BoundHole(name, text, found.origin, found.param_id))
      return text
    self.unresolved.append(UnresolvedHole(name, reason))
    return None

  def _json_hole(
      self, name: str, key: str, chain: tuple[str, ...]
  ) -> str | None:
    """Fills a `json:` hole by resolving its base and walking its path."""
    base, path, fallback = python_values.decode_json_hole(key)
    scratch = _Resolver(self._scope, self._max_depth, allow_dynamic=True)
    raw = scratch.fill("{" + base + "}", (*chain, name))
    if raw is None:
      text, reason = None, scratch.unresolved[0].reason
    else:
      text, reason = _json_lookup(raw, path, fallback)
    if text is None:
      self.unresolved.append(UnresolvedHole(name, reason))
      return None
    lit, last = model.EvidenceKind.LITERAL, scratch.bound[-1]
    origin = next(
        (b.origin for b in scratch.bound if b.origin.evidence_kind != lit),
        last.origin,
    )
    self.bound.append(BoundHole(name, text, origin, last.param_id))
    return text


def _json_lookup(
    raw: str, path: tuple[str | int, ...], fallback: str | None
) -> tuple[str | None, UnresolvedReason]:
  """Walks `path` in `raw` JSON, returning `(text, reason_if_none)`."""
  try:
    cur: object = json.loads(raw)
  except (ValueError, RecursionError):  # Bad, too long or too deep JSON.
    is_dyn = _DYNAMIC_REFERENCE.search(raw) is not None
    reason = (
        UnresolvedReason.DYNAMIC_REFERENCE
        if is_dyn
        else UnresolvedReason.TRANSFORM_FAILED
    )
    return None, reason
  for step in path:
    if isinstance(step, str) and isinstance(cur, dict):
      cur = cur.get(step, _MISSING)
    elif isinstance(step, int) and isinstance(cur, list):
      cur = cur[step] if step < len(cur) else _MISSING
    else:
      return None, UnresolvedReason.TRANSFORM_FAILED
    if cur is _MISSING:
      return fallback, UnresolvedReason.NO_BINDING
  if cur is None:
    return fallback, UnresolvedReason.NO_BINDING
  if isinstance(cur, bool):
    text = str(cur).lower()
  elif isinstance(cur, (str, int, float)):
    text = str(cur)
  else:
    return None, UnresolvedReason.TRANSFORM_FAILED
  if _DYNAMIC_REFERENCE.search(text) is not None:
    return None, UnresolvedReason.DYNAMIC_REFERENCE
  return text, UnresolvedReason.NO_BINDING


def _missing_reason(source: str) -> UnresolvedReason:
  """Returns why a hole of `source` without a binding stays unresolved."""
  if source == "unknown":
    return UnresolvedReason.UNKNOWN_EXPRESSION
  if source == "arg":
    return UnresolvedReason.FUNCTION_ARGUMENT
  if source in _UNSUPPORTED_SOURCES:
    return UnresolvedReason.UNSUPPORTED_SOURCE
  return UnresolvedReason.NO_BINDING


def qualify_table(
    name: str,
    *,
    current_catalog: str | None,
    current_database: str | None,
    metastore_key: str,
    uc_metastore_key: str | None = None,
) -> str:
  """Returns the Dataset ID of a resolved table name in a session.

  A 1-part name gets the current database (`default` if none), and a 2-part
  name (also one qualified that way) gets the current catalog if one is set.
  `ids.dataset_table` then normalizes the name, dropping `hive_metastore.` and
  `spark_catalog.`; a name still in 3 parts is a Unity Catalog name.

  Args:
    name: The table name, e.g. `t`, `db.t` or `` cat.db.`t.x` ``.
    current_catalog: The catalog set by `USE CATALOG`, or None.
    current_database: The database set by `USE`, or None.
    metastore_key: The metastore the name resolves against.
    uc_metastore_key: The Unity Catalog metastore that 3-part names resolve
      against instead, or None.

  Raises:
    ValueError: If the name is malformed or has more than three parts.
  """
  part_count = table_part_count(name)
  qualified = name
  if part_count == 1:
    qualified = f"{current_database or _DEFAULT_DATABASE}.{name}"
    part_count = 2
  if part_count == 2 and current_catalog:
    qualified = f"{current_catalog}.{qualified}"
  normalized = ids.normalize_table_name(qualified)
  if uc_metastore_key and table_part_count(normalized) == 3:
    return ids.dataset_table(uc_metastore_key, normalized)
  return ids.dataset_table(metastore_key, normalized)


def dataset_node(
    name: str,
    *,
    is_path: bool,
    stage: model.StageName,
    current_catalog: str | None,
    current_database: str | None,
    metastore_key: str,
    uc_metastore_key: str | None,
) -> model.Node:
  """Returns the Dataset node of a path, or of a table via `qualify_table`.

  Args:
    name: The table name or path URI.
    is_path: Whether `name` is a path rather than a table.
    stage: The stage creating the node.
    current_catalog: As in `qualify_table`.
    current_database: As in `qualify_table`.
    metastore_key: As in `qualify_table`.
    uc_metastore_key: As in `qualify_table`; the node's `metastore_key` attr is
      whichever key the table resolved against.

  Raises:
    ValueError: If the table name or path is malformed.
  """
  if is_path:
    dataset_id = ids.dataset_path(name)
    resolved_name, key = dataset_id.removeprefix("path:"), None
  else:
    dataset_id = qualify_table(
        name,
        current_catalog=current_catalog,
        current_database=current_database,
        metastore_key=metastore_key,
        uc_metastore_key=uc_metastore_key,
    )
    is_uc = uc_metastore_key is not None and dataset_id.startswith(
        f"hms:{uc_metastore_key}/"
    )
    key = uc_metastore_key if is_uc else metastore_key
    resolved_name = dataset_id.removeprefix(f"hms:{key}/")
  return model.Node(
      id=dataset_id,
      kind=model.NodeKind.DATASET,
      created_stage=stage,
      name=resolved_name,
      attrs={
          "type": "path" if is_path else "table",
          "name": resolved_name,
          "metastore_key": key,
      },
  )


def table_part_count(name: str) -> int:
  """Returns the number of dot-separated parts of a table name.

  Args:
    name: The table name, e.g. `` db.`t.x` `` (2 parts).

  Raises:
    ValueError: If `name` is not a string, a backtick is unbalanced, or a part
      is empty.
  """
  return len(ids.split_identifier(name))
