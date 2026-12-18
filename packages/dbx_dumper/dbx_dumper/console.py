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

"""Console output: one line per unit of work, not per item.

The output reads as a log file, because that is what it ends up as: a customer
runs the tool somewhere we cannot reach and mails back what it printed. It is
split into sections the way `makepkg` and Homebrew split theirs, each opened by
a `==> Title` line: a summary of the environment, the options, the execution
plan, the execution log and the results. Every line of the execution log has
the same shape,

    2026-09-30T11:18:00.123Z INFO  [account / region / workspace] message

so a line lifted out of context still says when, how bad and where, and
`grep`, `awk` and `sort` work on the file without special cases.

Five rules drive this module.

1. A workspace with 1,400 notebooks emits a handful of lines at default
   verbosity, not 1,400. Per-item detail is available at `--verbosity=1`.
2. Redaction is applied centrally, on every string that leaves this class, so a
   newly added log line cannot leak a token by omission.
3. In `--json` mode all human output goes to stderr and only the result array
   goes to stdout, so `dbx-dump --json | jq` is safe.
4. Callers pass the message only. The timestamp, level and `[context]` are
   added here, so every line is formatted the same way.
5. Colour is decoration only: it goes to terminals that can show it (see
   `term`), never to the log file, and no information is carried by colour
   alone.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
import contextvars
import dataclasses
import datetime
import os
import pathlib
import platform
import re
import sys
import threading
import time
from typing import Any, TextIO

from . import layout as layout_lib
from . import settings as settings_lib
from . import term

# Databricks PATs start `dapi` and OAuth secrets `dose`. The lookbehind blocks
# words like `cloudapi...` while still matching after `_` (`my_dapi...`), URL
# percent escapes (`%3D`, `%22`), and repr-escaped `\n`/`\r`/`\t`. Each branch
# is fixed-width so Python 3.10 accepts it. The jobs stage scrubs the same
# tokens from the job definitions it writes.
DATABRICKS_TOKEN_PATTERN = re.compile(
    r"""
    (?:
      (?<![A-Za-z0-9])       # start or non-alphanumeric (allows `_`)
      | (?<=%[0-9A-Fa-f]{2}) # right after a URL percent escape
      | (?<=\\[nrt])         # right after a repr-escaped newline or tab
    )
    (dapi|dose)[0-9a-f]{16,}
    """,
    re.IGNORECASE | re.VERBOSE,
)
# Azure AD and OAuth tokens are long opaque strings. The `key = value` pattern
# covers config files and the `'key': 'value'` form of a dict or JSON payload in
# an exception, for any key ending in one of the words: `azure_client_secret`,
# `access_token`...
_REDACTIONS: tuple[
    tuple[re.Pattern[str], str | Callable[[re.Match[str]], str]], ...
] = (
    (DATABRICKS_TOKEN_PATTERN, lambda m: f"{m.group(1).lower()}<redacted>"),
    (re.compile(r"(?i)\bbearer\s+[\w\-.=+/]{12,}"), "Bearer <redacted>"),
    (
        re.compile(
            r"(?i)(\b\w*(?:token|secret|password|authorization)['\"]?)"
            r"(\s*[=:]\s*)(['\"]?)[^\s'\"]+"
        ),
        r"\1\2\3<redacted>",
    ),
    (re.compile(r"eyJ[\w\-]{10,}\.[\w\-]{10,}\.[\w\-]{10,}"), "<redacted-jwt>"),
)
# C0 and C1 control characters, except tab and newline. Names read from a
# workspace -- notebooks, tables, warehouses -- are not ours, and one holding
# an escape sequence must not be able to drive the terminal.
_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b-\x1f\x7f-\x9f]")
# A continuation line that does not start with whitespace.
_UNINDENTED_CONTINUATION = re.compile(r"\n(?=\S)")

# How often a running stage reports how far it has got. Long enough that a
# 1,400-object workspace does not bury the log in progress lines, short enough
# that a stalled request is noticed.
PROGRESS_INTERVAL_S = 30.0
# How often the reporting thread wakes to see whether a report is due.
_PROGRESS_POLL_S = 1.0

DEBUG = "DEBUG"
INFO = "INFO"
WARN = "WARN"
ERROR = "ERROR"
# Padded to one width so messages line up in a column.
_LEVEL_WIDTH = 5
_LEVEL_STYLES: dict[str, tuple[str, ...]] = {
    DEBUG: (term.DIM,),
    INFO: (term.GREEN,),
    WARN: (term.BOLD, term.YELLOW),
    ERROR: (term.BOLD, term.RED),
}
# How the message itself is shown; progress stays in the default colour.
_MESSAGE_STYLES: dict[str, tuple[str, ...]] = {
    DEBUG: (term.DIM,),
    WARN: (term.YELLOW,),
    ERROR: (term.RED,),
}
SECTION_MARKER = "==>"
PROMPT_MARKER = "::"
_FIELD_WIDTH = 10


def redact(message: str) -> str:
  """Removes anything that looks like a credential from `message`."""
  for pattern, replacement in _REDACTIONS:
    message = pattern.sub(replacement, message)
  return message


def sanitize(text: str, *, multiline: bool = True) -> str:
  r"""Makes `text` safe to print as part of a log line.

  Control characters are shown as `\xNN` rather than sent to the terminal.
  Newlines are kept in a multi-line message, but every continuation line is
  indented, so a name holding `\n2026-...Z ERROR` cannot pass for a line of
  its own.

  Args:
    text: The text, possibly holding names read from a workspace.
    multiline: Whether newlines are allowed; if not, they are escaped too.

  Returns:
    The text with no escape sequences and no unindented continuation lines.
  """
  if not multiline:
    text = text.replace("\n", "\\x0a")
  text = _CONTROL_CHARS.sub(lambda m: f"\\x{ord(m.group()):02x}", text)
  return _UNINDENTED_CONTINUATION.sub("\n  ", text)


def format_duration(seconds: float) -> str:
  """Formats a duration compactly: `1.2s`, `48.3s`, `2m11.0s`."""
  if seconds < 60:
    return f"{seconds:.1f}s"
  minutes, rest = divmod(seconds, 60)
  return f"{int(minutes)}m{rest:04.1f}s"


def format_timestamp(moment: datetime.datetime) -> str:
  """Formats a moment as UTC ISO 8601 with milliseconds: `...T11:18:00.000Z`."""
  utc = moment.astimezone(datetime.timezone.utc)
  return utc.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def utc_now() -> datetime.datetime:
  """Returns the current time as an aware UTC datetime."""
  return datetime.datetime.now(datetime.timezone.utc)


def describe_system() -> str:
  """Describes the operating system, like `uname -srvm`, on any platform.

  The host name is left out on purpose: the log is meant to be sent to us, and
  the name of the customer's machine is not ours to collect.

  Returns:
    For example `Linux 6.1.0-18-amd64 #1 SMP Debian 6.1.76-1 x86_64` or
    `Windows 10 10.0.19045 AMD64`.
  """
  uname = platform.uname()
  parts = [uname.system, uname.release, uname.version, uname.machine]
  return " ".join(p for p in parts if p) or platform.platform()


@dataclasses.dataclass(frozen=True)
class _Progress:
  """The latest progress figures of the running stage."""

  done: int
  total: int | None
  unit: str
  verb: str
  ref: str | None

  def describe(self) -> str:
    """Renders the figures as the progress line shows them."""
    if self.total:
      pct = int(100 * self.done / self.total)
      return f"{self.verb} {self.done} of {self.total} {self.unit} ({pct}%)"
    return f"{self.verb} {self.done} {self.unit} so far"


class Console:
  """Renders progress and results for one run."""

  def __init__(
      self,
      settings: settings_lib.RunSettings,
      *,
      stdout: TextIO | None = None,
      stderr: TextIO | None = None,
      clock: Any = time.monotonic,
      wall_clock: Callable[[], datetime.datetime] = utc_now,
      progress_interval_s: float = PROGRESS_INTERVAL_S,
      progress_ticker: bool = True,
      log_file: pathlib.Path | None = None,
  ):
    """Initializes the console.

    Args:
      settings: The run settings.
      stdout: Where human output goes; `sys.stdout` by default.
      stderr: Where warnings and errors go; `sys.stderr` by default.
      clock: Monotonic clock for progress reporting.
      wall_clock: Source of the timestamps printed on log lines.
      progress_interval_s: How often progress is reported.
      progress_ticker: Whether a thread reports progress; tests turn it off.
      log_file: Where to keep a copy of the output once the run starts, if
        anywhere; see `for_run` and `begin_log`.
    """
    self._settings = settings
    self._stdout = stdout if stdout is not None else sys.stdout
    self._stderr = stderr if stderr is not None else sys.stderr
    self._clock = clock
    self._wall_clock = wall_clock
    # Reentrant so a line can be formatted and written under one hold of it:
    # the timestamp is taken inside, so lines appear in timestamp order.
    self._lock = threading.RLock()
    # Progress of each running workspace, keyed by log context, reported every
    # `progress_interval_s` by a background thread -- by time, not by
    # completion, so a stage stuck on one slow request still shows it is
    # alive and how far it got.
    self._progress_interval_s = progress_interval_s
    # Tests turn the thread off and call `report_progress` themselves.
    self._progress_ticker = progress_ticker
    self._progress: dict[str | None, _Progress] = {}
    self._last_progress: dict[str | None, float] = {}
    self._ticker: threading.Thread | None = None
    self._stop_ticker = threading.Event()
    # What the execution log is currently about: an account, a workspace or a
    # metastore. Several workspaces are dumped at once, each on its own thread
    # and each fanning its items out over a pool of its own, so this is a
    # context variable: `concurrency.thread_pool` hands every task a copy of
    # the context it was queued from, so a download logs under its workspace.
    # One variable per console, so that two consoles -- in tests -- do not
    # share it.
    self._context: contextvars.ContextVar[str | None] = contextvars.ContextVar(
        f"dbx_console_context_{id(self)}", default=None
    )
    # Human output moves to stderr in JSON mode so stdout stays machine-clean.
    self._human = self._stderr if settings.json_output else self._stdout
    # A copy of every human-readable line, when `open_log_file` succeeded.
    self._log_file: TextIO | None = None
    self.log_path: pathlib.Path | None = log_file
    # Lines printed before the log file exists. It is only created once the
    # run starts, so a run that stops at a bad flag or a `n` at the prompt
    # leaves nothing on disk -- but the file still opens with the summary and
    # the plan.
    self._log_buffer: list[str] | None = [] if log_file is not None else None
    # Why writing the log file stopped part way, if it did.
    self._log_error: str | None = None
    # Whether each stream gets colour, decided on first use: stdout and stderr
    # can differ, e.g. `dbx-dump ... 2>errors.txt`.
    self._color_by_stream: dict[int, bool] = {}
    # The first section is not preceded by a blank line.
    self._sections = 0

  @classmethod
  def for_run(cls, settings: settings_lib.RunSettings) -> Console:
    """Returns the console for a run, with its log file if it keeps one.

    Args:
      settings: The run settings; `writes_log_file` decides about the log.

    Returns:
      A console that creates `DIR/logs/dbx-dumper-<time>.log` (or under
      `settings.log_dir` when set) when the execution log begins.
    """
    log_file = None
    if settings.writes_log_file:
      log_file = layout_lib.Layout(settings.output_dir).log_file(
          utc_now(), log_dir=settings.log_dir
      )
    return cls(settings, log_file=log_file)

  def __enter__(self) -> Console:
    return self

  def __exit__(self, *exc_info: object) -> None:
    self.close()

  # --- log file -------------------------------------------------------------

  def open_log_file(self, path: pathlib.Path) -> bool:
    """Starts copying the output to `path`, creating its directory.

    Anything printed while the log file was pending is written first. A log
    file that cannot be written is not a reason to abandon the dump, so
    failure is a warning, not an error.

    Args:
      path: The file to write. If it exists, a numeric suffix is added.

    Returns:
      Whether the log file is open.
    """
    self.close_log_file()
    try:
      layout_lib.win_long_path(path.parent).mkdir(
          parents=True, exist_ok=True, mode=0o700
      )
      candidate, counter = path, 2
      while True:
        try:
          # Owner-only, like the SDK's own token cache: redaction is a safety
          # net, not a reason to hand the file to every user of the machine.
          fd = os.open(
              layout_lib.win_long_path(candidate),
              os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
              0o600,
          )
          break
        except FileExistsError:
          candidate = path.with_name(f"{path.stem}-{counter}{path.suffix}")
          counter += 1
      # Line-buffered, so an interrupted or crashed run still leaves a
      # complete log up to the last line printed.
      handle = os.fdopen(fd, "w", encoding="utf-8", buffering=1)
    except OSError as e:
      with self._lock:
        self._log_buffer = None
        self.log_path = None
      self.warn("Cannot write log file %s: %s. Continuing without it.", path, e)
      return False
    with self._lock:
      self._log_file = handle
      self.log_path = candidate
      self._log_error = None
      buffered, self._log_buffer = self._log_buffer or [], None
      for text in buffered:
        self._write_log_locked(text)
    return True

  def close_log_file(self) -> None:
    """Stops copying the output and closes the log file."""
    with self._lock:
      handle, self._log_file = self._log_file, None
    if handle is not None:
      try:
        handle.close()
      except OSError:
        pass

  def _write_log_locked(self, text: str) -> str | None:
    """Copies one line to the log file, or holds it until the file exists.

    Must be called with `self._lock` held.

    Args:
      text: The plain line.

    Returns:
      Why the log file had to be abandoned, if this write failed. The caller
      reports it once it has released the lock.
    """
    if self._log_buffer is not None:
      self._log_buffer.append(text)
      return None
    if self._log_file is None:
      return None
    try:
      print(text, file=self._log_file)
      return None
    except OSError as e:
      # A full disk must not take the run down with it; stop copying.
      handle, self._log_file = self._log_file, None
      self._log_error = str(e)
      try:
        handle.close()
      except OSError:
        pass
      return self._log_error

  def _describe_log_path(self) -> str:
    if self._log_error is not None:
      return f"{self.log_path} (incomplete: {self._log_error})"
    return str(self.log_path)

  def _warn_log_stopped(self, reason: str) -> None:
    self.warn(
        "Stopped writing log file %s: %s. The run continues.",
        self.log_path,
        reason,
    )

  # --- primitives -----------------------------------------------------------

  def _colors(self, stream: TextIO) -> bool:
    """Reports whether `stream` gets colour, deciding on first use."""
    with self._lock:
      key = id(stream)
      if key not in self._color_by_stream:
        self._color_by_stream[key] = term.supports_color(
            stream, self._settings.color
        )
      return self._color_by_stream[key]

  def _emit(
      self,
      stream: TextIO,
      message: str,
      *,
      styled: str | None = None,
      to_log: bool = True,
  ) -> None:
    """Writes one line to `stream` and, unless `to_log` is off, the log file.

    Args:
      stream: Where the line goes.
      message: The plain line. Redacted and sanitized here.
      styled: The same line with colour codes, shown instead of `message` on a
        terminal that supports colour. Built by the caller from text that has
        already been redacted and sanitized, because a redaction pattern run
        over escape codes could swallow a reset code along with a secret.
      to_log: Whether to copy the line into the log file.
    """
    text = sanitize(redact(message))
    with self._lock:
      shown = styled if styled is not None and self._colors(stream) else text
      try:
        print(shown, file=stream, flush=True)
      except UnicodeEncodeError:
        enc = getattr(stream, "encoding", None) or "utf-8"
        safe = shown.encode(enc, errors="replace").decode(enc, errors="replace")
        print(safe, file=stream, flush=True)
      failure = self._write_log_locked(text) if to_log else None
    if failure is not None:
      self._warn_log_stopped(failure)

  def _raw(self, message: str = "", styled: str | None = None) -> None:
    """Prints an unprefixed line of structured output. Quiet at -1."""
    if self._settings.verbosity >= 0:
      self._emit(self._human, message, styled=styled)

  def _field(self, name: str, value: object) -> None:
    """Prints an aligned `name  value` line of a section."""
    value = sanitize(redact(str(value)), multiline=False)
    padded = name.ljust(_FIELD_WIDTH)
    self._raw(
        f"  {padded} {value}", f"  {term.paint(padded, term.BOLD)} {value}"
    )

  def now(self) -> str:
    """Returns the current time, formatted as log lines show it."""
    return format_timestamp(self._wall_clock())

  def _format(
      self, message: str, ref: str | None, level: str
  ) -> tuple[str, str]:
    """Builds a log line: timestamp, level, context, then the message.

    Continuation lines of a multi-line message are kept, indented, so an
    indented block -- a list of findings, an example command -- stays
    readable instead of being chopped into separately stamped lines.

    Args:
      message: The text to log.
      ref: What the line is about; the current context when None.
      level: One of `DEBUG`, `INFO`, `WARN` or `ERROR`.

    Returns:
      The line plain, and the same line with colour codes.
    """
    message = sanitize(redact(message))
    context = ref if ref is not None else self._context.get()
    stamp = self.now()
    label = level.ljust(_LEVEL_WIDTH)
    plain = f"{stamp} {label} "
    styled = (
        f"{term.paint(stamp, term.DIM)} "
        f"{term.paint(label, *_LEVEL_STYLES[level])} "
    )
    if context:
      context = sanitize(redact(context), multiline=False)
      plain += f"[{context}] "
      styled += term.paint(f"[{context}]", term.CYAN) + " "
    plain += message
    styled += term.paint(message, *_MESSAGE_STYLES.get(level, ()))
    return plain, styled

  def _log(
      self, stream: TextIO, level: str, message: str, ref: str | None
  ) -> None:
    with self._lock:
      plain, styled = self._format(message, ref, level)
      self._emit(stream, plain, styled=styled)

  def set_context(self, ref: str | None) -> None:
    """Sets what this thread's subsequent log lines are about.

    Args:
      ref: The account, workspace or metastore; None for the run itself.
    """
    self._context.set(ref)

  def debug(self, message: str, *args: object, ref: str | None = None) -> None:
    """Per-item detail. Suppressed unless `--verbosity=1`."""
    if self._settings.verbosity >= 1:
      if args:
        message = message % args
      self._log(self._human, DEBUG, message, ref)

  def info(self, message: str, *args: object, ref: str | None = None) -> None:
    """Normal progress. Suppressed at `--verbosity=-1`."""
    if self._settings.verbosity >= 0:
      if args:
        message = message % args
      self._log(self._human, INFO, message, ref)

  def warn(self, message: str, *args: object, ref: str | None = None) -> None:
    """Always shown."""
    if args:
      message = message % args
    self._log(self._stderr, WARN, message, ref)

  def error(self, message: str, *args: object, ref: str | None = None) -> None:
    """Always shown."""
    if args:
      message = message % args
    self._log(self._stderr, ERROR, message, ref)

  def result_json(self, payload: str) -> None:
    """Writes the machine-readable payload to real stdout, not the log file."""
    self._emit(self._stdout, payload, to_log=False)

  # --- structured output ----------------------------------------------------

  def section(self, title: str) -> None:
    """Starts a top-level section of the output with a `==> Title` line."""
    if self._settings.verbosity < 0:
      return
    if self._sections:
      self._raw()
    self._sections += 1
    self._raw(
        f"{SECTION_MARKER} {title}",
        f"{term.paint(SECTION_MARKER, term.BOLD, term.BLUE)}"
        f" {term.paint(title, term.BOLD)}",
    )

  def banner(self, version: str, sdk_version: str | None = None) -> None:
    """Prints the run summary: time, system, versions and effective options."""
    if self._settings.verbosity < 0:
      return
    python = ".".join(str(p) for p in sys.version_info[:3])
    versions = [f"dbx-dump {version}", f"python {python}"]
    if sdk_version:
      versions.append(f"databricks-sdk {sdk_version}")

    self.section("Summary")
    self._field("started", self.now())
    self._field("system", describe_system())
    self._field("versions", ", ".join(versions))
    if self.log_path is not None:
      self._field("log file", self.log_path)
    self.section("Options")
    for line in self._settings.banner_lines():
      self._raw(f"  {line}")

  def plan(self, lines: list[str]) -> None:
    """Prints the resolved plan, indented under its section.

    Args:
      lines: The plan as `Plan.describe` renders it. Unindented lines are
        headings (`Scope:`, `Account: ...`) and are emphasised.
    """
    self.section("Execution plan")
    for line in lines:
      if not line:
        self._raw()
      elif line[0].isspace():
        self._raw(f"  {line}")
      else:
        heading = sanitize(redact(line), multiline=False)
        self._raw(f"  {line}", f"  {term.paint(heading, term.BOLD)}")

  def begin_log(self) -> None:
    """Starts the execution log section, and the log file with it.

    This is the point of no return: whatever went before -- the summary, the
    options, the plan and the confirmation -- is written to the log file now,
    and everything after as it is printed.
    """
    if self._log_buffer is not None and self.log_path is not None:
      self.open_log_file(self.log_path)
    self.section("Execution log")

  def stage_start(self, message: str, ref: str) -> None:
    """Announces one stage x target and makes `ref` the log context."""
    self.end_progress()
    self.set_context(ref)
    self.info("%s...", message)

  # --- progress -------------------------------------------------------------

  def heartbeat(
      self,
      done: int,
      total: int | None,
      unit: str,
      *,
      verb: str = "Processed",
  ) -> None:
    """Records how far the running stage has got.

    Nothing is printed here. Every `progress_interval_s` a background thread
    logs the latest figures, e.g. `Dumped 120 of 332 objects (36%)`, so the
    log shows steady progress however fast or slowly items complete.

    Args:
      done: Items completed so far.
      total: Items expected, or None when the total is not known yet, as while a
        workspace is still being listed.
      unit: Plural noun for the items, e.g. `objects`.
      verb: Past tense of what is done to each item, e.g. `Dumped`.
    """
    if self._settings.verbosity < 0:
      return
    ref = self._context.get()
    with self._lock:
      current = self._progress.get(ref)
      if (
          current is None
          or (current.verb, current.unit) != (verb, unit)
          or done < current.done
      ):
        # A new phase, or the same one started over (a retried listing, the
        # next catalog): its first report is one full interval from now.
        self._last_progress[ref] = self._clock()
      self._progress[ref] = _Progress(done, total, unit, verb, ref)
    self._start_ticker()

  def end_progress(self) -> None:
    """Stops reporting this thread's progress until its next `heartbeat`."""
    ref = self._context.get()
    with self._lock:
      self._progress.pop(ref, None)
      self._last_progress.pop(ref, None)

  def _end_all_progress(self) -> None:
    """Stops reporting progress for every workspace."""
    with self._lock:
      self._progress.clear()
      self._last_progress.clear()

  def report_progress(self) -> None:
    """Logs the latest progress of each workspace due one. Run by the ticker.

    One line per workspace that is running, in a stable order, so several
    workspaces dumped at once each show how far they have got.
    """
    with self._lock:
      now = self._clock()
      due: list[_Progress] = []
      for ref in sorted(self._progress, key=lambda r: r or ""):
        if now - self._last_progress.get(ref, now) >= self._progress_interval_s:
          self._last_progress[ref] = now
          due.append(self._progress[ref])
    for progress in due:
      self.info(progress.describe(), ref=progress.ref)

  def _start_ticker(self) -> None:
    if not self._progress_ticker or self._progress_interval_s <= 0:
      return
    with self._lock:
      if self._ticker is not None or self._stop_ticker.is_set():
        return
      # Started under the lock, so `close` never sees a thread that exists
      # but has not been started, which `join` refuses.
      self._ticker = threading.Thread(
          target=self._tick, name="dbx-progress", daemon=True
      )
      self._ticker.start()

  def _tick(self) -> None:
    poll = min(_PROGRESS_POLL_S, self._progress_interval_s)
    while not self._stop_ticker.wait(poll):
      self.report_progress()

  def close(self) -> None:
    """Stops progress reporting and closes the log file."""
    self._end_all_progress()
    with self._lock:
      self._stop_ticker.set()
      ticker = self._ticker
    if ticker is not None:
      ticker.join(timeout=2 * _PROGRESS_POLL_S)
    self.close_log_file()

  # --- stage outcomes -------------------------------------------------------

  def stage_ok(self, label: str, detail: str, duration_s: float) -> None:
    """Reports a successful stage."""
    self.end_progress()
    self.info(
        "Finished %s: %s (%s)", label, detail, format_duration(duration_s)
    )

  def stage_skipped(self, label: str, reason: str) -> None:
    """Reports a skipped stage."""
    self.end_progress()
    self.info("Skipped %s: %s", label, reason)

  def stage_warned(self, detail: str) -> None:
    """Reports that a stage succeeded but lost something along the way."""
    self.end_progress()
    self.warn(detail)

  def stage_failed(self, detail: str) -> None:
    """Reports a failed stage without aborting the run."""
    self.end_progress()
    self.error(detail)

  def summary(
      self,
      rows: list[tuple[str, int, int, int, int, float]],
      failures: list[str],
      *,
      warnings: Sequence[str] = (),
      files_written: int,
      total_duration_s: float,
      retries: int,
  ) -> None:
    """Prints the closing results section.

    Args:
      rows: `(stage, ok, skipped, failed, items, seconds)` per stage.
      failures: Pre-formatted failure descriptions.
      warnings: Pre-formatted warning descriptions surfaced from stage runs.
      files_written: Total files written across all stages.
      total_duration_s: Wall-clock duration of the run.
      retries: How many transient failures were retried.
    """
    self._end_all_progress()
    self.set_context(None)
    self.section("Results")
    header = (
        f"  {'STAGE':<24}{'OK':>6}{'SKIP':>6}{'FAIL':>6}{'ITEMS':>8}"
        f"{'TIME*':>9}"
    )
    self._raw(header, term.paint(header, term.BOLD))
    for stage, ok, skipped, failed, items, seconds in rows:
      self._raw(
          f"  {stage:<24}{ok:>6}{skipped:>6}{failed:>6}"
          f"{items:>8}{format_duration(seconds):>9}"
      )
    if rows:
      # Workspaces run in parallel, so a stage's time summed over them can
      # exceed the run's; without this a reader takes the larger figure as
      # the wall time.
      self._raw(
          "  * summed over workspaces, which run in parallel; the run's"
          " elapsed time is on the `wrote` line"
      )

    self._emit_summary_list("failure", failures, term.RED)
    self._emit_summary_list("warning", warnings, term.YELLOW)

    self._raw()
    tail = f", {retries} retries" if retries else ""
    self._field(
        "wrote",
        f"{files_written} files to {self._settings.output_dir}"
        f" ({format_duration(total_duration_s)}{tail})",
    )
    self._field("finished", self.now())
    if self.log_path is not None:
      self._field("log file", self._describe_log_path())

  def _emit_summary_list(
      self, noun: str, items: Sequence[str], color: str
  ) -> None:
    """Prints a titled stderr list (`N failure(s):` or `N warning(s):`)."""
    if not items:
      return
    self._emit(self._stderr, "")
    plural = "s" if len(items) > 1 else ""
    heading = f"{len(items)} {noun}{plural}:"
    self._emit(
        self._stderr,
        heading,
        styled=term.paint(heading, term.BOLD, color),
    )
    for item in items:
      self._emit(self._stderr, f"  {item}")

  def confirm(self, prompt: str) -> bool:
    """Asks the user to confirm; returns True when not interactive."""
    if not self._settings.interactive:
      return True
    self._emit(self._human, "")
    prompt = sanitize(redact(prompt), multiline=False)
    question = f"{PROMPT_MARKER} {prompt} [y/N] "
    shown = question
    if self._colors(self._stdout):
      shown = (
          f"{term.paint(PROMPT_MARKER, term.BOLD, term.BLUE)}"
          f" {term.paint(prompt, term.BOLD)} [y/N] "
      )
    try:
      answer = input(shown)
    except EOFError:
      answer = ""
    # `input` writes the question to the terminal itself, so only the log
    # file still needs the exchange.
    with self._lock:
      failure = self._write_log_locked(
          sanitize(redact(question + answer), multiline=False)
      )
    if failure is not None:
      self._warn_log_stopped(failure)
    return answer.strip().lower() in ("y", "yes")
