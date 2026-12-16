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

"""Widgets utility for GCP matching Databricks dbutils.widgets."""

from collections.abc import Mapping, Sequence
import contextvars
import itertools
import os
import re
import sys
import threading
import types
from typing import Any

# pylint: disable=invalid-name

_EMPTY_FRAME: Mapping[str, str] = types.MappingProxyType({})
_FRAME_ID_COUNTER = itertools.count(1)
_LONG_OPT_RE = re.compile(
    r"^--([A-Za-z0-9_][A-Za-z0-9_.-]*)(?:=(.*))?$", re.DOTALL
)
_TEST_RUNNER_BASENAMES = frozenset({"pytest", "py.test", "unittest"})


def _is_test_runner_argv0(argv0: str) -> bool:
  """Returns True if `argv0` is an unpatched test-runner executable."""
  if not argv0:
    return False
  normalized = argv0.replace("\\", "/")
  basename = os.path.basename(normalized).lower()
  if basename.endswith(".py"):
    basename = basename[:-3]
  if basename in _TEST_RUNNER_BASENAMES:
    return True
  return normalized.endswith(("unittest/__main__.py", "pytest/__main__.py"))


def parse_cli_args(argv: Sequence[str] | None = None) -> dict[str, str]:
  """Parses `--key value` and `--key=value` CLI arguments into a widget map.

  Supports:
  - `--key=value` (splits on the first `=`, preserving `=`, spaces, or hyphens
    in `value`).
  - `--key value` (when `value` is not another `--<identifier>` option flag or
    the `--` end-of-options marker, allowing values such as `-7`, `-0.25`,
    `-- SQL comment`, or `---`).
  - Standalone `--flag` without a value (when followed by another `--<id>` flag
    or at the end of `argv`) is skipped without consuming the next `--flag`.
  - Non-widget positional arguments and single-dash short flags (e.g. `-v`) at
    the top level are ignored.
  - `--` by itself stops option parsing (standard POSIX end-of-options marker).

  Args:
    argv: Optional sequence of CLI argument strings (excluding the program
      name). If None, reads `sys.argv[1:]`.

  Returns:
    Dictionary mapping parsed parameter names (with leading `--` removed) to
    their string values. Later occurrences of the same `--key` override earlier
    ones.
  """
  if argv is None:
    if sys.argv and _is_test_runner_argv0(sys.argv[0]):
      return {}
    tokens: Sequence[str] = sys.argv[1:]
  else:
    tokens = argv

  parsed: dict[str, str] = {}
  i = 0
  n = len(tokens)
  while i < n:
    token = tokens[i]
    if token == "--":
      break
    match = _LONG_OPT_RE.match(token)
    if match is not None:
      key, eq_val = match.group(1), match.group(2)
      if eq_val is not None:
        parsed[key] = eq_val
        i += 1
        continue
      if (
          i + 1 < n
          and tokens[i + 1] != "--"
          and _LONG_OPT_RE.match(tokens[i + 1]) is None
      ):
        parsed[key] = tokens[i + 1]
        i += 2
        continue
    i += 1
  return parsed


class WidgetContext:
  """ContextVar-backed execution frame stack for runtime widget parameters.

  Each execution frame represents the isolated parameter environment for a
  currently running script. The baseline frame (depth 1) automatically resolves
  CLI arguments passed via `sys.argv[1:]` (or an explicit `argv` sequence), so
  Dataproc batch arguments (`--key value` / `--key=value`) override widget
  defaults out of the box.

  When dbutils.notebook.run executes a child script, a new isolated frame is
  pushed onto the stack containing strictly the arguments explicitly passed to
  that child script. In accordance with Databricks clean-room execution
  semantics, child frames do NOT inherit un-passed parameters from parent frames
  or the root script's CLI arguments, preventing silent parameter pollution
  across execution boundaries.
  """

  def __init__(
      self,
      argv: Sequence[str] | None = None,
      *,
      use_cli_args: bool = True,
  ) -> None:
    """Initializes the instance.

    Args:
      argv: Optional sequence of CLI argument strings. If None, `sys.argv[1:]`
        is parsed.
      use_cli_args: Whether CLI arguments should be parsed into the baseline
        frame.
    """
    self._var: contextvars.ContextVar[
        tuple[tuple[int, dict[str, str]], ...]
    ] = contextvars.ContextVar(
        f"widget_stack_{id(self)}",
        default=((next(_FRAME_ID_COUNTER), {}),),
    )
    self._use_cli_args: bool = use_cli_args
    self._static_cli_args: dict[str, str] | None = (
        parse_cli_args(argv) if argv is not None else None
    )

  def _get_cli_args(self) -> Mapping[str, str]:
    """Returns CLI arguments for the baseline frame."""
    if not self._use_cli_args:
      return _EMPTY_FRAME
    if self._static_cli_args is not None:
      return self._static_cli_args
    return parse_cli_args()

  def frame_token(self) -> int:
    """Returns a unique identity token for the currently active stack frame.

    Returns:
      Monotonically increasing integer token identifying the active frame.
    """
    return self._var.get()[-1][0]

  def get(self, name: str) -> str | None:
    """Fast-path lookup of a widget argument in the active execution scope.

    Args:
      name: Widget parameter identifier to look up.

    Returns:
      The widget string value, or None if the parameter is not defined in the
      active execution scope.
    """
    stack = self._var.get()
    if len(stack) == 1:
      return self._get_cli_args().get(name)
    return stack[-1][1].get(name)

  def push(self, args: Mapping[str, Any]) -> None:
    """Pushes an isolated frame of widget arguments for a child execution scope.

    Args:
      args: Mapping of widget argument names to values explicitly passed to the
        child scope.
    """
    stack = self._var.get()
    frame: dict[str, str] = {str(key): str(val) for key, val in args.items()}
    self._var.set(stack + ((next(_FRAME_ID_COUNTER), frame),))

  def pop(self) -> None:
    """Pops the active execution frame upon child script completion."""
    stack = self._var.get()
    if len(stack) > 1:
      self._var.set(stack[:-1])

  def current(self) -> Mapping[str, str]:
    """Returns the isolated parameter frame for the active execution scope.

    In the baseline frame (root script scope), CLI arguments from `sys.argv[1:]`
    are returned. In pushed child frames, only the explicitly pushed frame
    arguments are returned.

    Returns:
      Read-only mapping of widget names to string values in the active frame.
    """
    stack = self._var.get()
    if len(stack) == 1:
      cli_args = self._get_cli_args()
      if not cli_args:
        return _EMPTY_FRAME
      return types.MappingProxyType(cli_args)
    return types.MappingProxyType(stack[-1][1])

  def clear(self) -> None:
    """Clears the stack back to the baseline frame."""
    self._var.set(((next(_FRAME_ID_COUNTER), {}),))


_GLOBAL_WIDGET_CONTEXT = WidgetContext()


def get_default_context() -> WidgetContext:
  """Returns the shared contextvar default widget context.

  Returns:
    The default global WidgetContext instance.
  """
  return _GLOBAL_WIDGET_CONTEXT


class Widgets:
  """Drop-in replacement for Databricks dbutils.widgets."""

  def __init__(self, *, context: WidgetContext | None = None) -> None:
    """Initializes the Widgets utility.

    Args:
      context: Optional WidgetContext backing this instance. If None, uses the
        default global context.
    """
    self._context: WidgetContext = (
        context if context is not None else _GLOBAL_WIDGET_CONTEXT
    )
    self._defaults: dict[str, str] = {}
    self._removed: set[tuple[int, str]] = set()
    self._removed_all_tokens: set[int] = set()
    self._lock: threading.Lock = threading.Lock()

  def text(self, name: str, defaultValue: str = "", label: str = "") -> None:
    """Creates a text widget with a default value.

    Args:
      name: Widget identifier.
      defaultValue: Initial default string value.
      label: Optional UI display label (unused in batch mode).
    """
    del label  # Unused in headless batch mode.
    key = str(name)
    val = str(defaultValue)
    token = self._context.frame_token()
    with self._lock:
      self._defaults[key] = val
      self._removed.discard((token, key))

  def dropdown(
      self,
      name: str,
      defaultValue: str,
      choices: Sequence[str] | None = None,
      label: str = "",
  ) -> None:
    """Creates a dropdown widget with choices and a default value.

    Args:
      name: Widget identifier.
      defaultValue: Initial default string value.
      choices: Optional sequence of valid choices (unused in batch mode).
      label: Optional UI display label (unused in batch mode).
    """
    del choices
    self.text(name, defaultValue=defaultValue, label=label)

  def combobox(
      self,
      name: str,
      defaultValue: str,
      choices: Sequence[str] | None = None,
      label: str = "",
  ) -> None:
    """Creates a combobox widget with choices and a default value.

    Args:
      name: Widget identifier.
      defaultValue: Initial default string value.
      choices: Optional sequence of valid choices (unused in batch mode).
      label: Optional UI display label (unused in batch mode).
    """
    del choices
    self.text(name, defaultValue=defaultValue, label=label)

  def multiselect(
      self,
      name: str,
      defaultValue: str,
      choices: Sequence[str] | None = None,
      label: str = "",
  ) -> None:
    """Creates a multiselect widget with choices and a default value.

    Args:
      name: Widget identifier.
      defaultValue: Initial default string value.
      choices: Optional sequence of valid choices (unused in batch mode).
      label: Optional UI display label (unused in batch mode).
    """
    del choices
    self.text(name, defaultValue=defaultValue, label=label)

  def get(self, name: str) -> str:
    """Retrieves the value of a widget argument or default.

    Args:
      name: Widget identifier.

    Returns:
      The string value of the widget from the active context or defaults.

    Raises:
      KeyError: If the widget is not defined in active context or defaults.
    """
    token = self._context.frame_token()
    with self._lock:
      is_removed = (token, name) in self._removed or (
          token in self._removed_all_tokens and name not in self._defaults
      )
      default_val = self._defaults.get(name)
    if is_removed:
      raise KeyError(f"Input widget '{name}' is not defined.")
    ctx_val = self._context.get(name)
    if ctx_val is not None:
      return ctx_val
    if default_val is not None:
      return default_val
    raise KeyError(f"Input widget '{name}' is not defined.")

  def getArgument(
      self,
      name: str,
      defaultValue: str | None = None,
      optional: str | None = None,
  ) -> str:
    """Retrieves a widget argument value with an optional fallback default.

    Args:
      name: Widget identifier.
      defaultValue: Fallback value returned if the widget is not defined, or
        None to defer to `optional`.
      optional: Databricks keyword alias for `defaultValue`, or None if no
        fallback default is provided.

    Returns:
      The widget value or fallback default if specified.

    Raises:
      KeyError: If the widget is not defined and both `defaultValue` and
        `optional` are None.
    """
    fallback = defaultValue if defaultValue is not None else optional
    try:
      return self.get(name)
    except KeyError:
      if fallback is not None:
        return str(fallback)
      raise

  def remove(self, name: str) -> None:
    """Removes a defined widget from the active scope.

    Args:
      name: Widget identifier to remove.
    """
    key = str(name)
    token = self._context.frame_token()
    with self._lock:
      self._defaults.pop(key, None)
      self._removed.add((token, key))

  def removeAll(self) -> None:
    """Removes all defined widgets from the active scope."""
    token = self._context.frame_token()
    with self._lock:
      self._defaults.clear()
      self._removed = {item for item in self._removed if item[0] != token}
      self._removed_all_tokens.add(token)

  def getAll(self) -> dict[str, str]:
    """Returns all active widget values merged with defaults.

    Returns:
      Dictionary of all active widget values and registered defaults.
    """
    token = self._context.frame_token()
    with self._lock:
      result: dict[str, str] = dict(self._defaults)
      removed_all = token in self._removed_all_tokens
      removed_keys = {
          key for frame_id, key in self._removed if frame_id == token
      }
    for key, val in self._context.current().items():
      if key in removed_keys:
        continue
      if removed_all and key not in result:
        continue
      result[key] = val
    return result
