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

"""Reads the ADF Web activities that call the Databricks REST API.

`classify` sorts a call by method, host and API path; `dlt_spec` rebuilds the
DLT pipeline spec that a create or edit call sends, for `adf_graph` to pass to
`pipelines_queries.pipeline_graph`, and `run_now_job_id` reads the fixed job ID
of a `jobs/run-now` call. A body with holes keeps its known fields: its JSON
text is parsed with a sentinel in place of each hole. A body that gives no spec
returns the reason. The module uses only the standard library and
`adf_expressions`.
"""

from collections.abc import Mapping, Sequence
import dataclasses
import enum
import json
import math
import re
from typing import NoReturn
import urllib.parse

from . import adf_expressions  # Relative imports for standalone packaging.

# Stands for each hole of an evaluated URL, so a hole never splits the URL.
_HOLE = "{hole}"
# A job ID as digit text, and the bound of a job ID (an int64).
_JOB_ID = re.compile(r"[1-9][0-9]{0,18}")
_MAX_JOB_ID = 2**63 - 1
# Library fields that name workspace code, as `pipelines_queries` reads them;
# a Unity Catalog volume path is storage, not code.
_LIBRARY_PATHS = (("notebook", "path"), ("file", "path"), ("glob", "include"))
_VOLUMES_PREFIX = "/Volumes/"
# Bounds of a body: nesting, and values plus key and text chars.
_MAX_BODY_DEPTH = 64
_MAX_BODY_SIZE = 65_536
# Private-use characters around a hole's index in body text; `json.loads`
# keeps them as they are.
_SENTINEL_START, _SENTINEL_END = "\ue000", "\ue001"
_SENTINEL = re.compile(rf"{_SENTINEL_START}(\d+){_SENTINEL_END}")
# `@json(<text>)`, whose text keeps a pattern when it has holes.
_JSON_CALL = re.compile(r"@\s*json\s*\((.*)\)\s*", re.DOTALL | re.IGNORECASE)


class _UnreadableError(Exception):
  """The body is not JSON, holds NaN or infinity, or is out of bounds."""


@dataclasses.dataclass(frozen=True)
class _Unknown:
  """A body value with holes: its first hole's reason, and its text pattern."""

  reason: str
  pattern: str | None


class WebKind(enum.StrEnum):
  """What a Web activity's call does."""

  DLT_CREATE = "dlt_create"
  DLT_EDIT = "dlt_edit"
  DLT_START = "dlt_start"
  DLT_POLL = "dlt_poll"
  RUN_NOW = "run_now"
  PERMISSIONS = "permissions"
  OTHER = "other"


# The method (None for any) and URL path of each kind, in match order; an empty
# pipeline ID (e.g. from a variable whose default is "") still matches.
_KIND_PATHS = (
    ("POST", re.compile(r"/api/2\.0/pipelines/?"), WebKind.DLT_CREATE),
    ("PUT", re.compile(r"/api/2\.0/pipelines/[^/]*/?"), WebKind.DLT_EDIT),
    (
        "POST",
        re.compile(r"/api/2\.0/pipelines/[^/]*/updates/?"),
        WebKind.DLT_START,
    ),
    ("GET", re.compile(r"/api/2\.0/pipelines(/.*)?"), WebKind.DLT_POLL),
    ("POST", re.compile(r"/api/2\.[0-9]+/jobs/run-now/?"), WebKind.RUN_NOW),
    (None, re.compile(r"/api/2\.0/permissions/.+"), WebKind.PERMISSIONS),
)


class DltUnlinked(enum.StrEnum):
  """Why a DLT create or edit call gives no pipeline spec."""

  BODY_UNREADABLE = "dlt_body_unreadable"
  NAME_UNKNOWN = "dlt_name_unknown"
  NO_LIBRARY = "dlt_no_library"


@dataclasses.dataclass(frozen=True)
class WebCall:
  """A Web activity's call through one chain.

  Attributes:
    kind: What the call does.
    host: The lower-case host of the URL; None if a hole hides it or the URL
      does not parse.
  """

  kind: WebKind
  host: str | None


@dataclasses.dataclass(frozen=True)
class DltSpec:
  """The DLT pipeline spec that a create or edit call sends.

  Attributes:
    name: The pipeline name.
    spec: The body's known fields as a `pipelines/get` spec, without `id`.
  """

  name: str
  spec: Mapping[str, object]


def classify(method: object, url: adf_expressions.Result) -> WebCall:
  """Returns what a call does, from its method and evaluated URL.

  Args:
    method: The activity's `method`, as written.
    url: The evaluated `url`; a hole in the pipeline ID segment still gives an
      edit call.
  """
  text = url.value if url.known else url.pattern
  if not isinstance(text, str):
    return WebCall(WebKind.OTHER, None)
  for hole in url.holes:
    text = text.replace(str(hole), _HOLE)
  try:
    text = text.strip()
    # A host from a hole leaves no `//`; as `adf_graph.host_name` does.
    parts = urllib.parse.urlsplit(text if "//" in text else f"//{text}")
    host = parts.hostname
  except ValueError:  # E.g. an unmatched `[` in the host.
    return WebCall(WebKind.OTHER, None)
  if host is not None and "{" in host:
    host = None
  verb = method.upper() if isinstance(method, str) else None
  # Extra leading slashes name the same API path; inner `//` are kept.
  path = re.sub(r"^/+", "/", parts.path)
  for kind_method, pattern, kind in _KIND_PATHS:
    if kind_method in (None, verb) and pattern.fullmatch(path):
      return WebCall(kind, host)
  return WebCall(WebKind.OTHER, host)


def dlt_spec(
    body: object, context: adf_expressions.Context
) -> DltSpec | DltUnlinked:
  """Returns the DLT spec a create or edit call sends, else why there is none.

  Args:
    body: The activity's `body`, as written: an expression such as
      `@json(concat(...))`, JSON text, or a JSON object whose values may be
      expressions.
    context: The values of the call chain.

  Returns:
    The spec, if the body is in bounds, holds no NaN or infinity and is a JSON
    object with a hole-free text `name` that names at least one notebook, file
    or glob library by a hole-free absolute workspace path (not under
    `/Volumes/`); else the reason. Fields, library entries and `configuration`
    values with holes are left out.
  """
  value = _read_body(body, context)
  if not isinstance(value, Mapping):
    return DltUnlinked.BODY_UNREADABLE
  name = value.get("name")
  if not isinstance(name, str) or not name.strip():
    return DltUnlinked.NAME_UNKNOWN
  spec = _known_fields(value)
  libraries = spec.get("libraries")
  if not isinstance(libraries, list) or not any(map(_names_code, libraries)):
    return DltUnlinked.NO_LIBRARY
  return DltSpec(name, spec)


def _known_fields(body: Mapping[str, object]) -> dict[str, object]:
  """Returns a folded body's hole-free fields but `id`."""
  # A library entry that is not an object or has a hole, and a `configuration`
  # value with a hole, are left out alone.
  spec: dict[str, object] = {}
  for key, item in body.items():
    if key == "libraries" and isinstance(item, list):
      item = [
          library
          for library in item
          if isinstance(library, Mapping) and _first_hole(library) is None
      ]
    elif key == "configuration" and isinstance(item, Mapping):
      item = {k: v for k, v in item.items() if _first_hole(v) is None}
    if key != "id" and _first_hole(item) is None:
      spec[key] = item
  return spec


def run_now_job_id(
    body: object, context: adf_expressions.Context
) -> int | None:
  """Returns the fixed `job_id` that a `jobs/run-now` call sends.

  Args:
    body: The activity's `body`, as `dlt_spec` takes it.
    context: The values of the call chain.

  Returns:
    The ID if the body is a JSON object whose `job_id` is a positive int64 or
    its digit text; None otherwise, e.g. for a job ID from an activity output.
  """
  value = _read_body(body, context)
  job_id = value.get("job_id") if isinstance(value, Mapping) else None
  if isinstance(job_id, str) and _JOB_ID.fullmatch(job_id):
    job_id = int(job_id)
  if isinstance(job_id, bool) or not isinstance(job_id, int):
    return None
  return job_id if 0 < job_id <= _MAX_JOB_ID else None


def _read_body(body: object, context: adf_expressions.Context) -> object:
  """Returns a body's JSON value, `_Unknown` for holes; None if unreadable."""
  try:
    value = _BodyFolder().fold(body, 0, context)
    if isinstance(value, (str, _Unknown)):  # JSON text, maybe with holes.
      value = _parse_text(body, context)
  except (_UnreadableError, ValueError, RecursionError):  # Also bad JSON.
    return None
  return value


def _parse_text(body: object, context: adf_expressions.Context) -> object:
  """Returns the JSON value of a text body, with `_Unknown` for its holes."""
  # `json()` of text with holes gives no pattern, so its text is evaluated.
  raw = body.get("value") if isinstance(body, Mapping) else body
  call = _JSON_CALL.fullmatch(raw) if isinstance(raw, str) else None
  result = adf_expressions.evaluate(f"@{call[1]}" if call else body, context)
  text = result.value if result.known else result.pattern
  if not isinstance(text, str) or _SENTINEL_START in text:
    raise _UnreadableError()
  text = _with_sentinels(text, result.holes)
  value = json.loads(text, parse_constant=_reject_constant)
  return _BodyFolder(result.holes).fold(value, 0, None)


def _reject_constant(name: str) -> NoReturn:
  """Raises `_UnreadableError` for a NaN or an infinity in JSON text."""
  # Also under a duplicate key that a later one shadows.
  raise _UnreadableError(name)


def _with_sentinels(text: str, holes: Sequence[adf_expressions.Hole]) -> str:
  """Returns JSON text with a sentinel for each hole placeholder in it."""
  # A sentinel is inside the string the placeholder is in, else a string.
  if not holes:
    return text
  index = {str(hole): i for i, hole in enumerate(holes)}
  finder = re.compile(
      "|".join(map(re.escape, sorted(index, key=len, reverse=True)))
  )
  pieces: list[str] = []
  in_string, escaped, last = False, False, 0
  for match in finder.finditer(text):
    for char in text[last : match.start()]:
      if escaped:
        escaped = False
      elif char == "\\":  # Outside a string, the JSON is not valid anyway.
        escaped = True
      elif char == '"':
        in_string = not in_string
    sentinel = f"{_SENTINEL_START}{index[match[0]]}{_SENTINEL_END}"
    pieces.append(text[last : match.start()])
    pieces.append(sentinel if in_string else f'"{sentinel}"')
    escaped, last = False, match.end()
  return "".join(pieces) + text[last:]


class _BodyFolder:
  """Folds the values of one body within one size bound."""

  def __init__(self, holes: Sequence[adf_expressions.Hole] = ()) -> None:
    self._holes = holes  # The holes whose sentinels the body's text has.
    self._size = 0

  def fold(
      self, value: object, depth: int, scope: adf_expressions.Context | None
  ) -> object:
    """Returns `value` with `_Unknown` for its values with holes.

    Args:
      value: A JSON value of the body.
      depth: The nesting depth of `value` in the body.
      scope: The values to evaluate the text and `Expression` objects of `value`
        in, as ADF does inside JSON objects and lists; None for JSON that an
        expression gave, which is not evaluated again.

    Raises:
      _UnreadableError: If the body or a value it evaluates to is deeper or
        larger than the bounds (values plus the chars of keys, text and the
        patterns of values with holes), or holds a NaN or an infinity, which
        the store would write as JSON that DuckDB cannot read.
    """
    if scope is not None and (
        isinstance(value, str)
        or (isinstance(value, Mapping) and value.get("type") == "Expression")
    ):
      result = adf_expressions.evaluate(value, scope)
      if result.known:
        return self.fold(result.value, depth, None)  # Not evaluated again.
      value = _Unknown(result.holes[0].reason, result.pattern)
    else:
      value = _restore(value, self._holes)
    keys = (
        [_restore(key, self._holes) for key in value]
        if isinstance(value, Mapping)
        else []
    )
    self._size += _size(value, keys)
    if (
        (isinstance(value, float) and not math.isfinite(value))
        or depth > _MAX_BODY_DEPTH
        or self._size > _MAX_BODY_SIZE
    ):
      raise _UnreadableError()
    if isinstance(value, Mapping):
      folded: dict[object, object] = {}
      for name, item in zip(keys, value.values()):
        item = self.fold(item, depth + 1, scope)  # Checked even if hidden.
        if isinstance(name, _Unknown):  # A key with a hole hides its value.
          folded[name.pattern] = name
        else:
          folded[name] = item
      return folded
    if isinstance(value, list):
      return [self.fold(item, depth + 1, scope) for item in value]
    return value


def _size(value: object, keys: Sequence[object]) -> int:
  """Returns 1 plus the chars of a folded value's keys and text or pattern."""
  # Counts what a value folds to (a hole's pattern), never expression text.
  texts = (
      each.pattern if isinstance(each, _Unknown) else each
      for each in (*keys, value)
  )
  return 1 + sum(len(text) for text in texts if isinstance(text, str))


def _restore(value: object, holes: Sequence[adf_expressions.Hole]) -> object:
  """Returns text with sentinels of `holes` as `_Unknown`, else `value`."""
  # A sentinel without a hole (e.g. from a JSON escape) makes it unreadable.
  if not holes or not isinstance(value, str):
    return value
  found = [int(match[1]) for match in _SENTINEL.finditer(value)]
  if not found:
    return value
  if max(found) >= len(holes):
    raise _UnreadableError()
  pattern = _SENTINEL.sub(lambda match: str(holes[int(match[1])]), value)
  return _Unknown(holes[found[0]].reason, pattern)


def _first_hole(value: object) -> _Unknown | None:
  """Returns the first `_Unknown` in a folded value; None if there is none."""
  if isinstance(value, _Unknown):
    return value
  if isinstance(value, Mapping):
    value = list(value.values())
  if not isinstance(value, list):
    return None
  return next(filter(None, map(_first_hole, value)), None)


def _names_code(library: object) -> bool:
  """Returns whether a library names workspace code by an absolute path."""
  if not isinstance(library, Mapping):
    return False
  for field, key in _LIBRARY_PATHS:
    entry = library.get(field)
    path = entry.get(key) if isinstance(entry, Mapping) else None
    if (
        isinstance(path, str)
        and path.startswith("/")
        and not path.startswith(_VOLUMES_PREFIX)
    ):
      return True
  return False
