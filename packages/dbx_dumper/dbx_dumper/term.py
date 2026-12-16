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

"""Terminal colour: whether a stream can show it, and how to apply it.

Follows the conventions most command-line tools share: `--color=auto|always|
never`, spelled the way `ls`, `grep` and `git` spell it; `NO_COLOR`
(https://no-color.org) and `FORCE_COLOR`; and `TERM=dumb`. In `auto` mode
colour is only written to a terminal, never to a pipe or a file, and the log
file never gets any.

Windows 10 and later understand the same ANSI escape codes as Linux and macOS,
but a classic console window (cmd.exe, or PowerShell outside Windows Terminal)
only interprets them once asked to, through
`ENABLE_VIRTUAL_TERMINAL_PROCESSING`. That is done here with ctypes, so no
third-party package is needed. Where it cannot be done -- an older Windows, or
output that is not a console -- colour is left off rather than printed as
escape-code garbage.
"""

from __future__ import annotations

import ctypes
import os
import sys

AUTO = "auto"
ALWAYS = "always"
NEVER = "never"
MODES = (AUTO, ALWAYS, NEVER)

RESET = "\033[0m"
BOLD = "1"
DIM = "2"
RED = "31"
GREEN = "32"
YELLOW = "33"
BLUE = "34"
CYAN = "36"

_ENABLE_VIRTUAL_TERMINAL_PROCESSING = 0x0004
# File descriptor to the `nStdHandle` argument of the Win32 `GetStdHandle`.
_STD_HANDLES = {1: -11, 2: -12}  # STD_OUTPUT_HANDLE, STD_ERROR_HANDLE
# `(HANDLE)-1` as a `c_void_p` result: `GetStdHandle` failed.
_INVALID_HANDLE_VALUE = (1 << (8 * ctypes.sizeof(ctypes.c_void_p))) - 1


def paint(text: str, *codes: str) -> str:
  """Wraps `text` in the SGR escape `codes`, e.g. `paint("x", BOLD, RED)`."""
  if not codes or not text:
    return text
  return f"\033[{';'.join(codes)}m{text}{RESET}"


def _is_tty(stream: object) -> bool:
  try:
    return bool(stream.isatty())  # type: ignore[attr-defined]
  except (AttributeError, ValueError):
    return False


def _enable_windows_vt(stream: object) -> bool:
  """Turns on ANSI escape processing for `stream`'s Windows console.

  Args:
    stream: The stream about to receive coloured output.

  Returns:
    Whether the stream will interpret escape codes. Always True off Windows.
  """
  if sys.platform != "win32":
    return True
  return _set_console_vt_mode(stream)


def _set_console_vt_mode(stream: object) -> bool:
  """Sets `ENABLE_VIRTUAL_TERMINAL_PROCESSING` on the console behind `stream`.

  Kept apart from `_enable_windows_vt` so that type checkers, which narrow on
  `sys.platform`, still check it when run on Linux.

  Args:
    stream: stdout or stderr; anything else is not a console we can set up.

  Returns:
    Whether the console now interprets escape codes.
  """
  try:
    std = _STD_HANDLES.get(stream.fileno())  # type: ignore[attr-defined]
  except (AttributeError, OSError, ValueError):
    return False
  if std is None:
    return False
  try:
    # `getattr` because `ctypes.windll` only exists on Windows.
    kernel32 = getattr(ctypes, "windll").kernel32
    # Without prototypes ctypes passes Python ints as a 32-bit `int`, which a
    # 64-bit HANDLE does not fit into.
    kernel32.GetStdHandle.argtypes = [ctypes.c_uint32]
    kernel32.GetStdHandle.restype = ctypes.c_void_p
    kernel32.GetConsoleMode.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_uint32),
    ]
    kernel32.SetConsoleMode.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
    handle = kernel32.GetStdHandle(std & 0xFFFFFFFF)
    if handle in (None, 0, _INVALID_HANDLE_VALUE):
      return False
    mode = ctypes.c_uint32()
    if not kernel32.GetConsoleMode(handle, ctypes.byref(mode)):
      return False  # Redirected to a file or a pipe: not a console.
    if mode.value & _ENABLE_VIRTUAL_TERMINAL_PROCESSING:
      return True
    return bool(
        kernel32.SetConsoleMode(
            handle, mode.value | _ENABLE_VIRTUAL_TERMINAL_PROCESSING
        )
    )
  except (AttributeError, OSError, ctypes.ArgumentError):
    return False


def supports_color(stream: object, mode: str = AUTO) -> bool:
  """Decides whether to colour output written to `stream`.

  An explicit `--color` wins, then `NO_COLOR`, then `FORCE_COLOR`, then
  detection.

  Args:
    stream: The stream the output goes to.
    mode: `auto`, `always` or `never`.

  Returns:
    Whether to write ANSI colour codes to `stream`.
  """
  if mode == NEVER:
    return False
  if mode == ALWAYS:
    _enable_windows_vt(stream)
    return True
  if os.environ.get("NO_COLOR"):
    return False
  if os.environ.get("FORCE_COLOR"):
    _enable_windows_vt(stream)
    return True
  if os.environ.get("TERM") == "dumb" or not _is_tty(stream):
    return False
  return _enable_windows_vt(stream)
