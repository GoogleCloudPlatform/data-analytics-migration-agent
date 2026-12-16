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

"""Command line entry point."""

from __future__ import annotations

from collections.abc import Iterator, Sequence
import contextlib
import logging as std_logging
import os
import pathlib
import signal
import sys
from typing import Any, cast

from absl import app
from absl import flags
from absl import logging

from . import config as config_lib
from . import console as console_lib
from . import ephemeral
from . import errors
from . import flag_types
from . import retry
from . import runner as runner_lib
from . import settings as settings_lib
from . import term
from . import version

# Exits without running `atexit` handlers or joining threads; a test replaces
# it to observe the forced exit without ending the test process.
_hard_exit = os._exit  # pylint: disable=protected-access

_ACCOUNT = flag_types.define_csv_flag(
    "account",
    "Account to dump, matched against ~/.databrickscfg.",
    default=None,
)
_CHECK = flags.DEFINE_bool(
    "check", False, "Only verify that the configured credentials work."
)
_CODE = flags.DEFINE_bool(
    "code", False, "Dump notebooks, queries and workspace code files."
)
_METADATA = flags.DEFINE_bool(
    "metadata", False, "Dump table DDL and column metadata."
)
_JOBS = flags.DEFINE_bool(
    "jobs", False, "Dump job definitions and table lineage."
)
_WORKSPACE = flag_types.define_csv_flag(
    "workspace", "Workspace names to dump, or all."
)
_REGION = flag_types.define_csv_flag("region", "Regions to dump, or all.")
_BASE_PATH = flags.DEFINE_string(
    "base_path", "/", "Workspace path to start the code dump from."
)
_CONFIG_FILE = flags.DEFINE_string(
    "config_file", None, "Path to the Databricks config file."
)
_WAREHOUSE = flags.DEFINE_string(
    "warehouse",
    None,
    'SQL warehouse ID for Hive Metastore and job lineage queries, or "auto" to'
    " choose one. IDs are scoped to a workspace, so naming one only makes sense"
    " when dumping one; for several, set each workspace's"
    ' "hiveMetastore": {"dumpWarehouseId": ...} in databricks-account.json.'
    ' Automatic selection ("auto") only selects an already-RUNNING warehouse'
    " and will never start a stopped one.",
)
_HIVE_METASTORE = flags.DEFINE_bool(
    "hive_metastore",
    True,
    "Dump the legacy hive_metastore catalog. Needs a SQL warehouse.",
)
_AUTO_CREATE_WAREHOUSE = flags.DEFINE_bool(
    "auto_create_warehouse",
    False,
    "When a workspace is set to automatic warehouse selection and has no"
    " RUNNING SQL warehouse, create a temporary one for Hive Metastore and job"
    " lineage SQL reads and delete it afterwards. Needs permission to create"
    " SQL warehouses.",
)
_AUTO_WAREHOUSE_TYPE = flags.DEFINE_enum(
    "auto_warehouse_type",
    ephemeral.DEFAULT_KIND,
    list(ephemeral.KINDS),
    "Type of temporary warehouse. A defaulted serverless falls back to PRO"
    " where serverless is not available. Requires --auto_create_warehouse.",
)
_AUTO_WAREHOUSE_SIZE = flags.DEFINE_enum(
    "auto_warehouse_size",
    ephemeral.DEFAULT_SIZE,
    list(ephemeral.SIZES),
    "Cluster size of the temporary warehouse. Requires"
    " --auto_create_warehouse.",
)
_AUTO_WAREHOUSE_AUTO_STOP_MINS = flags.DEFINE_integer(
    "auto_warehouse_auto_stop_mins",
    ephemeral.DEFAULT_AUTO_STOP_MINS,
    "Idle minutes before the temporary warehouse stops itself, which bounds"
    " its cost if it cannot be deleted. At least"
    f" {ephemeral.MIN_AUTO_STOP_MINS}. Requires --auto_create_warehouse.",
)
_AUTO_WAREHOUSE_START_TIMEOUT_S = flags.DEFINE_integer(
    "auto_warehouse_start_timeout_s",
    ephemeral.DEFAULT_START_TIMEOUT_S,
    "How long to wait for the temporary warehouse to start. Requires"
    " --auto_create_warehouse.",
)
# The tuning flags only mean something with the flag they tune. Accepting them
# alone would let a typo'd or forgotten --auto_create_warehouse pass silently.
_AUTO_WAREHOUSE_MAX_CONCURRENT = flags.DEFINE_integer(
    "auto_warehouse_max_concurrent",
    ephemeral.DEFAULT_MAX_CONCURRENT,
    "How many temporary warehouses the run may hold at once, across the"
    " workspaces dumped in parallel. Requires --auto_create_warehouse.",
)
_AUTO_WAREHOUSE_TUNING: tuple[flags.FlagHolder[Any], ...] = (
    _AUTO_WAREHOUSE_TYPE,
    _AUTO_WAREHOUSE_SIZE,
    _AUTO_WAREHOUSE_AUTO_STOP_MINS,
    _AUTO_WAREHOUSE_START_TIMEOUT_S,
    _AUTO_WAREHOUSE_MAX_CONCURRENT,
)
_DEDUPE = flags.DEFINE_bool(
    "dedupe",
    True,
    "Fetch a catalog once per run even when several workspaces share it.",
)
_DRY_RUN = flags.DEFINE_bool(
    "dry_run", False, "Print the plan and exit without writing anything."
)
_FORCE = flags.DEFINE_bool(
    "force", False, "Re-download everything, ignoring incremental state."
)
_ALLOW_PARTIAL = flags.DEFINE_bool(
    "allow_partial",
    False,
    "Continue past the access check and dump whatever is reachable, accepting"
    " an incomplete result. Without it, a workspace in scope that cannot be"
    " fully read stops the run before anything is written.",
)
_NON_INTERACTIVE = flags.DEFINE_bool(
    "non_interactive", False, "Never prompt, even on a terminal."
)
_JSON = flags.DEFINE_bool(
    "json", False, "Emit results as JSON on stdout; implies --non_interactive."
)
_LOG_FILE = flags.DEFINE_bool(
    "log_file",
    True,
    "Also write the output to DIR/logs/dbx-dumper-<time>.log. Turn off with"
    " --nolog_file, e.g. when a scheduler already captures the output.",
)
_COLOR = flags.DEFINE_enum(
    "color",
    term.AUTO,
    term.MODES,
    "Colour the output: auto (on a terminal, unless NO_COLOR is set), always"
    " or never. The log file is never coloured.",
)
# --verbosity and --log_dir are absl.logging's own flags, with the exact
# semantics we want. Defining them again raises DuplicateFlagError at import
# time, so we read theirs.
_MAX_CONCURRENCY = flags.DEFINE_integer(
    "max_concurrency",
    settings_lib.DEFAULT_MAX_CONCURRENCY,
    "Parallel API calls per workspace.",
)
_MAX_PARALLEL_WORKSPACES = flags.DEFINE_integer(
    "max_parallel_workspaces",
    settings_lib.DEFAULT_MAX_PARALLEL_WORKSPACES,
    "Workspaces dumped at the same time.",
)
_RETRIES = flags.DEFINE_integer(
    "retries", retry.DEFAULT_RETRIES, "Retries per request on 429/5xx."
)
_BACKOFF_BASE_S = flags.DEFINE_float(
    "backoff_base_s", retry.DEFAULT_BASE_DELAY_S, "Initial backoff delay."
)
_BACKOFF_MAX_S = flags.DEFINE_float(
    "backoff_max_s", retry.DEFAULT_MAX_DELAY_S, "Maximum backoff delay."
)
_TIMEOUT_S = flags.DEFINE_integer(
    "timeout_s", settings_lib.DEFAULT_TIMEOUT_S, "Per-request timeout."
)

# Each thing a user can ask for in dump mode, paired with the dumper that does
# it, in execution order. The dumper names are an implementation detail: the
# flag is what the tool documents and what the user types.
_ACTIONS: tuple[tuple[flags.FlagHolder[bool], str], ...] = (
    (_CHECK, "access"),
    (_CODE, "code"),
    (_METADATA, "metadata"),
    (_JOBS, "jobs"),
)


def requested_actions() -> list[str]:
  """Returns the dumpers the user explicitly asked for, in execution order.

  Returns:
    The selected dumper names, or an empty list.
  """
  return [name for holder, name in _ACTIONS if holder.value]


def _resolve_interactive() -> tuple[bool, str]:
  """Decides whether to prompt, and records why.

  A pipe, a CI job or an agent must never block on a hidden prompt, so the
  default is auto-detection; a human at a terminal still gets one chance to
  notice they are about to sweep production.

  Returns:
    Whether to prompt, and whether that was decided by a flag or by detection.
  """
  if _JSON.value or _NON_INTERACTIVE.value or _DRY_RUN.value:
    return False, "flag"
  try:
    return sys.stdout.isatty(), "auto"
  except (AttributeError, ValueError):
    return False, "auto"


def build_settings(mode: str, output_dir: str) -> settings_lib.RunSettings:
  """Converts mode, positional directory, and flags into resolved settings.

  Args:
    mode: Operation mode ('init' or 'dump').
    output_dir: Root directory for the dump tree.

  Returns:
    The settings for this invocation.

  Raises:
    errors.ConfigError: On an invalid mode or flag combination.
  """
  if mode not in ("init", "dump"):
    raise errors.ConfigError(
        f"Unknown mode {mode!r}. Expected 'init' or 'dump'."
    )

  accounts = flag_types.split_csv(_ACCOUNT.value or [])
  if not accounts:
    raise errors.ConfigError(
        "--account is required. Name the account to dump, for example"
        " --account=00000000-0000-0000-0000-000000000000. It is matched"
        " against the profile names and account_id values in"
        " ~/.databrickscfg."
    )

  if mode == "init":
    if _CODE.value or _METADATA.value or _JOBS.value:
      raise errors.ConfigError(
          "--code, --metadata, and --jobs cannot be used with 'init'."
          " Use 'dbx-dump dump' to dump workspace contents."
      )
    scopes = ["access"] if _CHECK.value else ["accounts"]
  else:
    scopes = requested_actions() or ["code", "metadata", "jobs"]

  interactive, source = _resolve_interactive()
  spec = _ephemeral_spec()

  return settings_lib.RunSettings(
      output_dir=pathlib.Path(output_dir).expanduser(),
      mode=mode,
      scopes=scopes,
      accounts=accounts,
      workspaces=flag_types.split_csv(_WORKSPACE.value or [])
      or [flag_types.ALL],
      regions=flag_types.split_csv(_REGION.value or []) or [flag_types.ALL],
      base_path=_BASE_PATH.value,
      max_concurrency=min(
          settings_lib.MAX_MAX_CONCURRENCY, max(1, _MAX_CONCURRENCY.value)
      ),
      max_parallel_workspaces=min(
          settings_lib.MAX_MAX_PARALLEL_WORKSPACES,
          max(1, _MAX_PARALLEL_WORKSPACES.value),
      ),
      timeout_s=_TIMEOUT_S.value,
      retry_policy=retry.RetryPolicy(
          retries=max(0, _RETRIES.value),
          base_delay_s=_BACKOFF_BASE_S.value,
          max_delay_s=_BACKOFF_MAX_S.value,
      ),
      force=_FORCE.value,
      dry_run=_DRY_RUN.value,
      json_output=_JSON.value,
      verbosity=logging.get_verbosity(),
      interactive=interactive,
      interactive_source=source,
      config_file=_CONFIG_FILE.value,
      warehouse=_WAREHOUSE.value,
      hive_metastore=_HIVE_METASTORE.value,
      dedupe=_DEDUPE.value,
      allow_partial=_ALLOW_PARTIAL.value,
      auto_create_warehouse=_AUTO_CREATE_WAREHOUSE.value,
      ephemeral=spec,
      log_file=_LOG_FILE.value,
      log_dir=pathlib.Path(flags.FLAGS.log_dir).expanduser()
      if flags.FLAGS["log_dir"].present and flags.FLAGS.log_dir
      else None,
      color=_COLOR.value,
  )


def _ephemeral_spec() -> ephemeral.Spec:
  """Builds the temporary-warehouse spec from the `--auto_warehouse_*` flags.

  Returns:
    The validated spec. It is built, and therefore validated, even without
    `--auto_create_warehouse`, where it is simply unused.

  Raises:
    errors.ConfigError: If a tuning flag is given without
      `--auto_create_warehouse`, or a value is out of range.
  """
  if not _AUTO_CREATE_WAREHOUSE.value:
    given = [
        f"--{holder.name}"
        for holder in _AUTO_WAREHOUSE_TUNING
        if holder.present
    ]
    if given:
      raise errors.ConfigError(
          f"{', '.join(given)} only take effect with --auto_create_warehouse."
          " Add it, or drop them."
      )
  spec = ephemeral.Spec(
      # DEFINE_enum has already restricted the value to `ephemeral.KINDS`.
      kind=cast(ephemeral.Kind, _AUTO_WAREHOUSE_TYPE.value),
      kind_explicit=bool(_AUTO_WAREHOUSE_TYPE.present),
      cluster_size=_AUTO_WAREHOUSE_SIZE.value,
      auto_stop_mins=_AUTO_WAREHOUSE_AUTO_STOP_MINS.value,
      start_timeout_s=_AUTO_WAREHOUSE_START_TIMEOUT_S.value,
      max_concurrent=_AUTO_WAREHOUSE_MAX_CONCURRENT.value,
  )
  ephemeral.validate(spec)
  return spec


def _raise_interrupt(signum: int, frame: object) -> None:
  """Signal handler that turns SIGTERM into `KeyboardInterrupt`."""
  del signum, frame  # Unused.
  raise KeyboardInterrupt


@contextlib.contextmanager
def _sigterm_as_interrupt() -> Iterator[None]:
  """Makes SIGTERM unwind the stack the way Ctrl-C does.

  Python's default for SIGTERM is to die on the spot, skipping every `finally`.
  A scheduler, a container runtime or `timeout` all stop a process that way,
  and a temporary SQL warehouse whose deletion lives in a `finally` would then
  be left running. Raising `KeyboardInterrupt` instead gives SIGTERM the same
  cleanup and the same "partial output kept" exit as an interactive Ctrl-C.

  Yields:
    Nothing; the previous handler is restored on exit.
  """
  try:
    previous = signal.signal(signal.SIGTERM, _raise_interrupt)
  except (ValueError, OSError):
    # Not the main thread, or a platform without SIGTERM: keep the default.
    yield
    return
  try:
    yield
  finally:
    signal.signal(signal.SIGTERM, previous)


def _quiet_sdk_logging(verbosity: int) -> None:
  """Keeps the SDK's own logging out of the progress output.

  `databricks.sdk` logs an INFO line per profile it loads. That is useful when
  diagnosing a config problem and pure noise otherwise, so it is tied to the
  debug verbosity level rather than shown by default.

  Args:
    verbosity: -1 warnings only, 0 normal, 1 debug.
  """
  level = std_logging.DEBUG if verbosity >= 1 else std_logging.WARNING
  std_logging.getLogger("databricks").setLevel(level)


def main(argv: Sequence[str]) -> int:
  """Runs the dump.

  Args:
    argv: The program name, mode ('init' or 'dump'), and output directory.

  Returns:
    The process exit code.
  """
  try:
    if len(argv) < 2:
      raise errors.ConfigError(
          "A mode ('init' or 'dump') and destination directory are required,"
          " for example 'dbx-dump init ./dump --account=ACCOUNT'."
      )
    mode = argv[1]
    if mode not in ("init", "dump"):
      raise errors.ConfigError(
          f"Unknown mode {mode!r}. Expected 'init' or 'dump', for example"
          " 'dbx-dump init ./dump --account=ACCOUNT'."
      )
    if len(argv) < 3:
      raise errors.ConfigError(
          "The destination directory is required, for example"
          f" 'dbx-dump {mode} ./dump --account=ACCOUNT'."
      )
    if len(argv) > 3:
      raise errors.ConfigError(
          f"Unexpected arguments: {' '.join(argv[3:])}. Only the mode and"
          " destination directory are positional; everything else is a flag."
      )
    settings = build_settings(mode, argv[2])
  except errors.ConfigError as e:
    # Before there is a Console to print through. absl's own usage block is
    # empty here -- the tool renders its own help rather than registering key
    # flags with absl -- so point at that instead of showing an empty one.
    print(f"ERROR: {e}", file=sys.stderr)
    print("Try 'dbx-dump --help' for the list of flags.", file=sys.stderr)
    return 2

  _quiet_sdk_logging(settings.verbosity)
  with console_lib.Console.for_run(settings) as console:
    return _run(settings, console)


def _run(
    settings: settings_lib.RunSettings, console: console_lib.Console
) -> int:
  """Runs the dump once settings and the console exist.

  Args:
    settings: The resolved settings.
    console: Where output goes, including the log file if one is open.

  Returns:
    The process exit code.
  """
  try:
    from . import client as client_lib  # pylint: disable=g-import-not-at-top

    sdk_version = client_lib.sdk_version()
    clients = client_lib.SdkClientFactory(timeout_s=settings.timeout_s)
  except ImportError as e:
    detail = f"{e}: {e.__cause__}" if e.__cause__ is not None else str(e)
    console.error(
        "databricks-sdk is not installed. Install the dbx-dumper wheel with its"
        " dependencies. (%s)",
        detail,
    )
    return 2

  console.banner(version.__version__, sdk_version)

  try:
    profiles = config_lib.load_profiles(settings.config_file)
    runner = runner_lib.Runner(
        settings, clients=clients, console=console, profiles=profiles
    )
    plan = runner.build_plan()
  except errors.ConfigError as e:
    console.error(str(e))
    return 2

  console.plan(plan.describe())

  if settings.dry_run:
    return 0

  if not console.confirm("Proceed?"):
    console.info("Aborted.")
    return 130

  try:
    with _sigterm_as_interrupt():
      results = runner.run(plan)
  except errors.ForcedExit:
    # A second Ctrl-C while workers were still unwinding. The runner has
    # already said what may be left behind. Exiting normally would hang:
    # the interpreter joins every pool thread on the way out, and those are
    # exactly the threads the operator has given up waiting for.
    console.close()
    _hard_exit(130)
    return 130
  except KeyboardInterrupt:
    # Dumping a large account takes minutes, so interrupting one is a normal
    # thing to do rather than a crash. Whatever reached disk stays valid and a
    # re-run picks up where this left off, so say that instead of unwinding a
    # urllib3 traceback over the user's terminal.
    console.warn("Interrupted. Partial output kept; re-run to resume.")
    return 130
  except Exception as e:  # pylint: disable=broad-exception-caught
    # The runner now contains its own failures, so reaching this means a bug
    # rather than a bad workspace. Still better to name it than to hand the
    # customer a stack trace: they cannot act on one, and it is the last place
    # a credential could surface in output we did not compose ourselves.
    console.error("Unexpected error: %r", e)
    return 1

  # PARTIAL counts as failure on purpose. The exit code is the only signal a
  # customer's script sees, and a dump that is missing a metastore is not a
  # dump they should ship to us as if it were whole. `--allow_partial` is how
  # someone who knows their run is incomplete says so; it does not make the
  # result complete.
  return 1 if any(r.status in ("FAILURE", "PARTIAL") for r in results) else 0


# --- help ---------------------------------------------------------------------

_HELP_TOKENS = frozenset({"-h", "-help", "--help", "-helpshort", "--helpshort"})


def _supports_bold(stream: object | None = None) -> bool:
  """Reports whether headings can be emphasised on `stream`.

  `--help` is answered before absl parses flags, so `--color` is not known
  yet and this is always the automatic decision.

  Args:
    stream: Where the help goes; stdout when None.

  Returns:
    Whether to emphasise headings.
  """
  return term.supports_color(stream if stream is not None else sys.stdout)


def render_help(*, bold: bool = False) -> str:
  """Builds the `--help` text.

  absl's own help is one flat alphabetical list with the type annotations of
  every flag, which buries the four flags that decide what a run does among
  the twelve that tune it. This groups them the way `ls --help` does, leads
  with the two-step flow the tool is built around, and keeps the defaults in
  sync by interpolating them from the same constants the flags use.

  Args:
    bold: Whether to emphasise section headings with ANSI codes.

  Returns:
    The complete help text, without a trailing newline.
  """

  def heading(text: str) -> str:
    return term.paint(text, term.BOLD) if bold else text

  return "\n".join([
      (
          f"dbx-dump {version.__version__} -- dump a Databricks account's"
          " structure, code, metadata and jobs."
      ),
      "",
      heading("USAGE"),
      "  dbx-dump [global options] init [init options] DIR",
      "  dbx-dump [global options] dump [dump options] DIR",
      "",
      heading("TYPICAL RUN"),
      (
          "  1. Discover account structure (account discovery). Writes"
          " DIR/<account>/databricks-account.json."
      ),
      "       dbx-dump init DIR --account=ID",
      "",
      "  2. Optionally edit that file, deleting the regions, workspaces or",
      "     catalogs you do not want dumped.",
      "",
      "  3. Dump the contents. Validates and reads the file from step 1.",
      "       dbx-dump dump DIR --account=ID",
      "",
      heading("MODES & REQUIRED ARGUMENTS"),
      "  init                  Dumps account structure: regions, workspaces,",
      "                        metastores, and catalogs.",
      "  dump                  Dumps actual workspace code, metadata, and",
      "                        jobs.",
      "  DIR                   Destination directory for the dump tree.",
      "  --account=ID          Account to dump, matched against the profile",
      "                        names and account_id values in",
      "                        ~/.databrickscfg. Repeatable.",
      "",
      heading("WHAT TO DUMP (dump mode)"),
      "                        Default: code, metadata and jobs.",
      "  --code                Notebooks, queries and workspace code files.",
      "  --metadata            Catalog, schema and table metadata.",
      "  --jobs                Job definitions and table lineage.",
      "  --check               Only verify that the configured credentials",
      "                        work. Writes nothing.",
      "",
      heading("WHEN ACCESS IS INCOMPLETE"),
      "  --allow_partial       Dump what the credentials can reach instead of",
      "                        stopping. Off by default: a bundle missing a",
      "                        workspace or a catalog looks exactly like a",
      "                        customer who does not have one.",
      "",
      heading("NARROWING"),
      "  --workspace=NAME      Limit to these workspaces. Repeatable.",
      "  --region=NAME         Limit to these regions. Repeatable.",
      "  --base_path=PATH      Workspace path to start the code dump from.",
      "  --hive_metastore      Dump the legacy hive_metastore catalog. Needs",
      "                        a SQL warehouse. Default: on. Turn off with",
      "                        --nohive_metastore, or by deleting the catalog",
      "                        from the account file.",
      "",
      heading("OUTPUT"),
      "  --dry_run             Print what would happen, then exit.",
      "  --force               Re-download everything, ignoring what is",
      "                        already on disk.",
      "  --json                Machine-readable results on stdout.",
      "  --non_interactive     Never prompt, even on a terminal.",
      "  --log_file            Also write the output to",
      "                        DIR/logs/dbx-dumper-<time>.log. Default: on.",
      "                        Turn off with --nolog_file.",
      "  --log_dir=DIR         Directory for log files. Default: DIR/logs/.",
      "  --color=WHEN          auto, always or never. Default auto: colour",
      "                        on a terminal unless NO_COLOR is set.",
      "  --verbosity=N         -1 quiet, 0 normal, 1 per-item detail.",
      "",
      heading("CONNECTION"),
      (
          "  --config_file=PATH    Databricks config file. Default"
          " ~/.databrickscfg."
      ),
      "  --warehouse=ID        SQL warehouse for hive_metastore and job",
      "                        lineage queries. Default: a running one from",
      "                        the workspace.",
      "  --auto_create_warehouse",
      "                        Where no warehouse is running, create a",
      "                        temporary one for hive_metastore and job",
      "                        lineage reads and delete it afterwards. Needs",
      "                        permission to create SQL warehouses. Default:",
      "                        off.",
      "  --auto_warehouse_type=T",
      (
          "                        serverless, pro or classic. Default"
          f" {ephemeral.DEFAULT_KIND}."
      ),
      "  --auto_warehouse_size=S",
      (
          "                        2X-Small to Large. Default"
          f" {ephemeral.DEFAULT_SIZE}."
      ),
      "  --auto_warehouse_auto_stop_mins=N",
      (
          "                        Idle minutes before it stops itself. Default"
          f" {ephemeral.DEFAULT_AUTO_STOP_MINS}."
      ),
      "  --auto_warehouse_start_timeout_s=N",
      (
          "                        How long to wait for it to start. Default"
          f" {ephemeral.DEFAULT_START_TIMEOUT_S}."
      ),
      "  --auto_warehouse_max_concurrent=N",
      (
          "                        How many may exist at once across parallel"
          f" workspaces. Default {ephemeral.DEFAULT_MAX_CONCURRENT}."
      ),
      "  --dedupe              Fetch a catalog shared by several workspaces",
      "                        once and reuse it. Default: on. Turn off with",
      "                        --nodedupe.",
      (
          "  --max_concurrency=N   Parallel API calls per workspace. Default"
          f" {settings_lib.DEFAULT_MAX_CONCURRENCY}."
      ),
      "  --max_parallel_workspaces=M",
      (
          "                        Workspaces dumped at the same time. Default"
          f" {settings_lib.DEFAULT_MAX_PARALLEL_WORKSPACES}."
      ),
      (
          "  --timeout_s=N         Per-request timeout. Default"
          f" {settings_lib.DEFAULT_TIMEOUT_S}."
      ),
      (
          "  --retries=N           Retries per request on 429/5xx. Default"
          f" {retry.DEFAULT_RETRIES}."
      ),
      (
          "  --backoff_base_s=F    Initial backoff delay. Default"
          f" {retry.DEFAULT_BASE_DELAY_S}."
      ),
      (
          "  --backoff_max_s=F     Maximum backoff delay. Default"
          f" {retry.DEFAULT_MAX_DELAY_S}."
      ),
      "",
      heading("HELP"),
      "  --help                This message.",
      "  --helpfull            Every flag, including absl's own.",
      "",
      (
          "Exit codes: 0 success, 1 something failed, 2 misconfigured,"
          " 130 interrupted."
      ),
  ])


def entrypoint() -> None:
  """Console-script entry point."""
  # Handled before absl sees it: absl renders only the main module's key
  # flags, which under the installed wheel is the setuptools console script
  # and defines none, and it exits 1 for a successful --help.
  if any(arg in _HELP_TOKENS for arg in sys.argv[1:]):
    print(render_help(bold=_supports_bold()))
    sys.exit(0)
  app.run(main)


if __name__ == "__main__":
  entrypoint()
