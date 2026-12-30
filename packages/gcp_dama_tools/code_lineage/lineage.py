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

# /// script
# requires-python = ">=3.11"
# dependencies = [
#     "duckdb>=1.5,<2",
#     "pyarrow>=14.0,<30",
#     "pytz>=2020.1,<2030",
#     "pyyaml>=6.0,<7",
#     "requests>=2.32.3,<3",
#     "sqlglot>=30.18,<35",
# ]
# ///
"""Command-line entry point of the code-only lineage pipeline.

  lineage.py run (--config CONFIG | --account-file ACCOUNT_JSON)
      [--stage STAGE | --from STAGE] [--resume]
  lineage.py show (--config CONFIG | --account-file ACCOUNT_JSON)
      [--stage STAGE] (--table NAME | --groups | --graph-roles)
  lineage.py pack (--config CONFIG | --account-file ACCOUNT_JSON)
      [--out DIR] [--name NAME] [--title TEXT] [--min-group-tables N]
      [--include-store]

Runs as a plain script (`uv run --locked path/to/code_lineage/lineage.py run
...`, which installs the versions pinned in `lineage.py.lock`) and as the
`gcp-dama-code-lineage` console script of `gcp-dama-tools[lineage]`. The
summary of each lineage stage (its store snapshot and resolution report) goes
to stdout and logs go to stderr. Exit codes: 0 when every selected lineage
stage finished, 1 when one failed, 2 for a usage or config error.

With `--account-file`, `run` builds `<account_dir>/lineage/` from a `dbx-dump`
account dump (see `account_dump`) and then rewrites each dumped workspace's
`jobs_lineage.json`; `show` reads the config that `run` wrote there.

`show` prints the planning views of a lineage stage's reports (by default the
latest lineage stage that has them) and never opens the store. It exits 2 when
the reports are missing or unreadable, or the table name matches no table or
several.

`pack` writes the table-only export of the store (opened read-only) and of the
reports of its latest stage run, which must have finished, the `explorer.html`
page of its migration groups, ready queries and a README to `<out>/<name>/`,
and zips that folder to `<out>/<name>.zip`; it exits 2 when the store or the
reports cannot be read, or the store still holds rows of an older ADF dump
reader.
"""

import argparse
from collections.abc import Sequence
import logging
import os
import pathlib
import sys

import duckdb

if not __package__:
  # Run as a file, not as a module: import this directory as a package so the
  # relative imports below work. The directory itself leaves `sys.path` so
  # that its modules (`config`, ...) cannot be imported as top-level modules;
  # Python adds it with symlinks resolved. The package is imported from the
  # unresolved path, so Bazel runfiles stay in use.
  _PACKAGE_DIR = pathlib.Path(__file__).absolute().parent
  _OWN_DIRS = frozenset(
      {_PACKAGE_DIR.resolve(), pathlib.Path(__file__).resolve().parent}
  )
  sys.path[:] = [
      entry
      for entry in sys.path
      if pathlib.Path(entry or os.curdir).resolve() not in _OWN_DIRS
  ]
  sys.path.insert(0, str(_PACKAGE_DIR.parent))
  __package__ = _PACKAGE_DIR.name  # pylint: disable=redefined-builtin

# pylint: disable=g-import-not-at-top
from . import account_dump
from . import config
from . import model
from . import outputs
from . import pack
from . import pipeline
from . import show
from . import stage_registry

# pylint: enable=g-import-not-at-top

_EXIT_STAGE_FAILED = 1
_EXIT_USAGE = 2
_PACKS_DIR_NAME = "packs"


def _stage_name(text: str) -> model.StageName:
  """Parses a `--stage` / `--from` value; argparse reports the error."""
  try:
    return model.parse_stage_name(text)
  except ValueError as e:
    raise argparse.ArgumentTypeError(str(e)) from e


def _positive_int(text: str) -> int:
  """Parses a count that must be at least 1; argparse reports the error."""
  try:
    value = int(text)
  except ValueError as e:
    raise argparse.ArgumentTypeError(f"not an integer: {text!r}") from e
  if value < 1:
    raise argparse.ArgumentTypeError(f"must be at least 1, not {value}")
  return value


def _parser(prog: str) -> argparse.ArgumentParser:
  """Builds the command-line parser for the program name `prog`."""
  parser = argparse.ArgumentParser(
      prog=prog, description="Builds code-only lineage."
  )
  commands = parser.add_subparsers(dest="command", required=True)
  run = commands.add_parser("run", help="Run the lineage stages in order.")
  _add_config_arguments(run)
  selection = run.add_mutually_exclusive_group()
  selection.add_argument(
      "--stage",
      type=_stage_name,
      help="Run only this lineage stage, e.g. S1.",
  )
  selection.add_argument(
      "--from",
      dest="start",
      type=_stage_name,
      help=(
          "Run this lineage stage and every later one, e.g. s2_static_binding."
      ),
  )
  run.add_argument(
      "--resume",
      action="store_true",
      help=(
          "Continue the first selected lineage stage whose latest run is"
          " unfinished."
      ),
  )
  run.add_argument("--verbose", action="store_true", help="Log debug output.")
  show_parser = commands.add_parser(
      "show", help="Print the planning views of a lineage stage's reports."
  )
  _add_config_arguments(show_parser)
  show_parser.add_argument(
      "--stage",
      type=_stage_name,
      help=(
          "Read this lineage stage's reports; default: the latest lineage"
          " stage with reports."
      ),
  )
  view = show_parser.add_mutually_exclusive_group(required=True)
  view.add_argument("--table", metavar="NAME", help="One table and its groups.")
  view.add_argument(
      "--groups", action="store_true", help="The migration groups."
  )
  view.add_argument(
      "--graph-roles",
      action="store_true",
      help="The graph roles of the tables.",
  )
  pack_parser = commands.add_parser(
      "pack",
      help="Write the handoff pack folder (<name>/) and zip (<name>.zip).",
  )
  _add_config_arguments(pack_parser)
  pack_parser.add_argument(
      "--out",
      type=pathlib.Path,
      help="Folder that receives the pack; default: <output_dir>/packs.",
  )
  pack_parser.add_argument(
      "--name",
      default="lineage_pack",
      help=(
          "Folder and zip stem (<name>/ and <name>.zip); default: %(default)s."
      ),
  )
  pack_parser.add_argument(
      "--title",
      default="Table lineage",
      help="Title of explorer.html; default: %(default)s.",
  )
  pack_parser.add_argument(
      "--min-group-tables",
      type=_positive_int,
      default=5,
      help=(
          "Fewest tables a migration group needs to get a view in"
          " explorer.html; default: %(default)s."
      ),
  )
  pack_parser.add_argument(
      "--include-store",
      action="store_true",
      help="Also copy every store table to raw/store/ as Parquet.",
  )
  return parser


def _add_config_arguments(parser: argparse.ArgumentParser) -> None:
  """Adds the required choice of `--config` or `--account-file`."""
  source = parser.add_mutually_exclusive_group(required=True)
  source.add_argument("--config", type=pathlib.Path, help="Config YAML file.")
  source.add_argument(
      "--account-file",
      type=pathlib.Path,
      help="`databricks-account.json` of a dbx-dump account dump.",
  )


def _print_summary(summary: pipeline.PipelineSummary) -> None:
  """Prints each finished stage's run, and the failed stage, to stdout."""
  if not summary.outcomes and summary.failed_stage is None:
    print("No stage ran.")
  for outcome in summary.outcomes:
    resumed = " (resumed)" if outcome.resumed else ""
    print(f"{outcome.stage.value}: run {outcome.run_id}{resumed}")
    counts = ", ".join(f"{k}={v}" for k, v in sorted(outcome.counts.items()))
    print(f"  counts: {counts}")
    print(f"  store snapshot: {outcome.snapshot_dir}")
    if outcome.coverage_path is not None:
      print(f"  resolution report: {outcome.coverage_path}")
  if summary.failed_stage is not None:
    error = summary.error
    failed = summary.failed_stage.value
    print(f"{failed}: FAILED: {type(error).__name__}: {error}")


def _error(message: object, prog: str) -> int:
  print(f"{prog}: error: {message}", file=sys.stderr)
  return _EXIT_USAGE


def _show(args: argparse.Namespace, prog: str) -> int:
  """Prints the chosen planning view; reads only the report JSON.

  Args:
    args: The parsed `show` arguments.
    prog: Program name for error messages.

  Returns:
    0, or 2 for an invalid config, missing or unreadable reports, or a table
    name that matches no table or several.
  """
  try:
    lineage_config = config.load_config(
        args.config or account_dump.config_path(args.account_file)
    )
  except config.Error as e:
    return _error(e, prog)
  reports_root = lineage_config.output_dir / outputs.REPORTS_DIR_NAME
  if args.stage is not None:
    report_dir = reports_root / args.stage.value
  elif (report_dir := show.latest_report_dir(reports_root)) is None:
    return _error(f"No reports in {reports_root}; run `{prog} run` first", prog)
  try:
    reports = show.read_reports(report_dir)
    if args.table is not None:
      text = show.render_table(reports, show.find_table(reports, args.table))
    elif args.groups:
      text = show.render_groups(reports)
    else:
      text = show.render_layers(reports)
  except show.Error as e:
    return _error(e, prog)
  print(text)
  return 0


def _pack(args: argparse.Namespace, prog: str) -> int:
  """Writes the pack and prints its file sizes; 2 if it cannot be built."""
  try:
    lineage_config = config.load_config(
        args.config or account_dump.config_path(args.account_file)
    )
    pack_dir, zip_path = pack.build_pack(
        lineage_config,
        out=args.out or lineage_config.output_dir / _PACKS_DIR_NAME,
        name=args.name,
        title=args.title,
        min_group_tables=args.min_group_tables,
        include_store=args.include_store,
    )
  except (config.Error, pack.Error, OSError, duckdb.Error) as e:
    return _error(e, prog)
  print(f"pack: {pack_dir}")
  for path in sorted(pack_dir.rglob("*")):
    if path.is_file():
      print(f"  {path.relative_to(pack_dir)}: {path.stat().st_size:,} bytes")
  print(f"zip: {zip_path}: {zip_path.stat().st_size:,} bytes")
  return 0


def main(argv: Sequence[str] | None = None, *, prog: str = "lineage") -> int:
  """Runs the command line.

  Args:
    argv: Arguments without the program name; None means `sys.argv[1:]`.
    prog: Program name for the usage and error messages.

  Returns:
    The exit code: 0 when every selected stage finished (or `show` printed its
    view, or `pack` wrote its folder), 1 when a stage failed and 2 for an
    invalid config, stage selection or output directory, or for a store or
    reports that `show` or `pack` cannot use.

  Raises:
    SystemExit: From argparse, for `--help` (0) or invalid arguments (2).
  """
  args = _parser(prog).parse_args(argv)
  if args.command == "show":
    return _show(args, prog)
  if args.command == "pack":
    return _pack(args, prog)
  logging.basicConfig(
      level=logging.DEBUG if args.verbose else logging.INFO,
      format="%(asctime)s %(levelname)s %(name)s: %(message)s",
  )
  synced: list[pathlib.Path] = []
  if args.account_file is not None:
    try:
      result = account_dump.ensure_account_lineage(
          args.account_file,
          only=args.stage,
          start=args.start,
          resume=args.resume,
      )
    except config.Error as e:
      return _error(e, prog)
    summary, synced = result.summary, result.jobs_lineage_files
  else:
    try:
      lineage_config = config.load_config(args.config)
    except config.Error as e:
      return _error(e, prog)
    try:
      summary = pipeline.run_pipeline(
          lineage_config,
          stage_registry.registered_stages(),
          only=args.stage,
          start=args.start,
          resume=args.resume,
          coverage_reporter=outputs.reporter(lineage_config),
      )
    # An unregistered stage, an incompatible or unusable store, or output_dir.
    except (ValueError, OSError, duckdb.Error) as e:
      return _error(e, prog)
  _print_summary(summary)
  for path in synced:
    print(f"jobs lineage: {path}")
  return 0 if summary.failed_stage is None else _EXIT_STAGE_FAILED


def entrypoint() -> None:
  """Runs the `gcp-dama-code-lineage` console script of `gcp-dama-tools`."""
  sys.exit(main(prog="gcp-dama-code-lineage"))


if __name__ == "__main__":
  sys.exit(main())
