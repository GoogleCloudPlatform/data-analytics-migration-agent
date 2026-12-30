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
#   "absl-py",
#   "pydantic",
#   "pyyaml",
#   "pyarrow",
#   "google-cloud-bigquery",
#   "databricks-sql-connector",
#   "databricks-sdk",
# ]
# ///
"""Synthetic Data Generator CLI."""

from __future__ import annotations

import argparse
from collections.abc import Mapping, Sequence
import os
import pathlib
import random
import sys
from typing import Any

from absl import logging

# pylint: disable=g-import-not-at-top
if __package__ in ("", None):
  # Executed directly as a binary/script (__main__).
  _parent_dir = str(pathlib.Path(__file__).resolve().parent.parent)
  if _parent_dir not in sys.path:
    sys.path.insert(0, _parent_dir)
  from scripts import config
  from scripts import dag
  from scripts import engine
  from scripts import env_guard
  from scripts import exporter
  from scripts import loader
else:
  from . import config
  from . import dag
  from . import engine
  from . import env_guard
  from . import exporter
  from . import loader
# pylint: enable=g-import-not-at-top

_DEFAULT_BACKFILL_SEED: int = 42

_Row = dict[str, Any]
_TableRowsMap = dict[str, list[_Row]]


def _setup_logging(verbose: bool = False) -> None:
  """Configures logger for the CLI application.

  Args:
    verbose: Whether to enable verbose (DEBUG) log level.
  """
  logging.set_verbosity(logging.DEBUG if verbose else logging.INFO)
  logging.use_absl_handler()


def _add_load_target_args(
    parser: argparse.ArgumentParser, *, required: bool
) -> None:
  """Adds the flags that choose and approve the load target.

  Args:
    parser: Subcommand parser to add the flags to.
    required: Whether `--environment` and `--environments-file` are required.
  """
  parser.add_argument(
      "--environment",
      required=required,
      help=(
          "Development environment (development: true) in --environments-file,"
          " or the Databricks CLI profile of its Databricks system"
      ),
  )
  parser.add_argument(
      "--environments-file",
      required=required,
      help="Path to <project>/source/environments.yaml",
  )
  parser.add_argument(
      "--gcp-environment",
      help=(
          "Development environment in --gcp-environments-file (defaults to the"
          " single development environment in that file)"
      ),
  )
  parser.add_argument(
      "--gcp-environments-file",
      help=(
          "Path to <project>/gcp/environments.yaml of the same migration"
          " project as --environments-file (the default)"
      ),
  )
  parser.add_argument(
      "--mappings-dir",
      help=(
          "Path to directory of compiled table mapping YAML files (defaults"
          " to <project>/mappings/databricks when present)"
      ),
  )
  parser.add_argument(
      "--dry-run",
      action="store_true",
      help="Print the load plan and write nothing (wins over --yes)",
  )
  parser.add_argument(
      "--yes",
      action="store_true",
      help="Load after the user has approved the --dry-run load plan",
  )


def _check_generate_load_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
  """Exits with a usage error when the load flags of `generate` conflict."""
  if args.load:
    if not (args.environment and args.environments_file):
      parser.error("--load requires --environment and --environments-file")
    return
  load_only_flags = (
      args.environment,
      args.environments_file,
      args.gcp_environment,
      args.gcp_environments_file,
      args.mappings_dir,
      args.dry_run,
      args.yes,
  )
  if any(load_only_flags):
    parser.error(
        "--environment, --environments-file, --gcp-environment,"
        " --gcp-environments-file, --mappings-dir, --dry-run and --yes"
        " require --load"
    )


def _build_parser() -> tuple[argparse.ArgumentParser, argparse.ArgumentParser]:
  """Builds the CLI parser.

  Returns:
    The top-level parser and its `generate` subparser.
  """
  parser: argparse.ArgumentParser = argparse.ArgumentParser(
      description="Synthetic Data Generator"
  )
  parser.add_argument(
      "-v",
      "--verbose",
      action="store_true",
      help="Enable verbose (DEBUG) logging output",
  )
  subparsers = parser.add_subparsers(dest="command", help="Commands")

  generate_parser: argparse.ArgumentParser = subparsers.add_parser(
      "generate", help="Generate synthetic data"
  )
  generate_parser.add_argument(
      "--config", required=True, help="Path to datagen.yaml"
  )
  generate_parser.add_argument("--out-dir", help="Override output directory")
  generate_parser.add_argument(
      "--load",
      action="store_true",
      help="Load data directly to destinations after generation",
  )
  _add_load_target_args(generate_parser, required=False)

  load_parser: argparse.ArgumentParser = subparsers.add_parser(
      "load", help="Load existing generated data"
  )
  load_parser.add_argument(
      "--config", required=True, help="Path to datagen.yaml"
  )
  load_parser.add_argument(
      "--dir", required=True, help="Directory containing generated files"
  )
  _add_load_target_args(load_parser, required=True)
  return parser, generate_parser


def main(argv: Sequence[str] | None = None) -> None:
  """Entry point for synthetic data generator CLI.

  Args:
    argv: Optional sequence of command-line argument strings.
  """
  parser, generate_parser = _build_parser()
  args: argparse.Namespace = parser.parse_args(argv)
  if args.command == "generate":
    _check_generate_load_args(generate_parser, args)
  _setup_logging(verbose=args.verbose)

  try:
    match args.command:
      case "generate":
        run_generate(args)
      case "load":
        run_load(args)
      case _:
        parser.print_help()
  except (env_guard.EnvironmentGuardError, loader.LoadError) as e:
    logging.error(  # refex: disable=pytotw.037: Expected user-facing refusal.
        "Refusing to load: %s", e, exc_info=args.verbose
    )
    sys.exit(1)
  except config.InvalidConfigError as e:
    logging.error(  # refex: disable=pytotw.037: Expected user-facing error.
        "Invalid configuration: %s", e, exc_info=args.verbose
    )
    sys.exit(1)


def _generate_tables(
    *,
    ordered_tables: Sequence[config.TableConfig],
    context: engine.GenerationContext,
    base_dir: str | os.PathLike[str] | pathlib.Path,
    plan: dag.ExecutionPlan,
) -> _TableRowsMap:
  """Generates data for all tables in topological order.

  All generated rows are collected in-memory to support cross-table foreign key
  pooling and cyclic dependency backfills prior to export.

  Args:
    ordered_tables: Topologically ordered list of table configurations.
    context: GenerationContext for foreign key pooling.
    base_dir: Base directory path.
    plan: DAG ExecutionPlan containing skip column maps.

  Returns:
    Mapping of table name to list of generated row dictionaries.
  """
  generated_rows_by_table_name: _TableRowsMap = {}
  for table_config in ordered_tables:
    table_name: str = table_config.name
    row_count: int = table_config.rows
    logging.info("Generating table: %s (%d rows)...", table_name, row_count)

    skip_cols: Sequence[str] = plan.skip_columns_by_table.get(table_name, [])
    if skip_cols:
      logging.info("  Skipping columns for later backfill: %s", skip_cols)

    table_gen: engine.TableGenerator = engine.TableGenerator(
        table_config, context, base_dir, skip_columns=skip_cols
    )
    rows: list[_Row] = table_gen.generate_rows()
    generated_rows_by_table_name[table_name] = rows
  return generated_rows_by_table_name


def _apply_backfills(
    *,
    plan: dag.ExecutionPlan,
    generated_rows_by_table_name: Mapping[str, list[_Row]],
    context: engine.GenerationContext,
    seed: int = _DEFAULT_BACKFILL_SEED,
) -> None:
  """Applies backfills for skipped columns in cyclic relationships.

  Args:
    plan: DAG ExecutionPlan containing backfill instructions.
    generated_rows_by_table_name: In-memory table rows.
    context: GenerationContext containing foreign key candidate values.
    seed: Random seed for selecting foreign key candidates.
  """
  backfill_random: random.Random = random.Random(seed)
  for backfill in plan.backfills:
    target_table: str = backfill.target_table
    target_col: str = backfill.target_column
    source_ref: str = backfill.source_reference

    logging.info(
        "Backfilling %s.%s from %s...", target_table, target_col, source_ref
    )

    target_rows: list[_Row] = generated_rows_by_table_name.get(target_table, [])

    for row in target_rows:
      if row.get(target_col) is None:
        try:
          row[target_col] = context.get_foreign_key_candidate(
              source_ref, backfill_random
          )
        except ValueError:
          logging.warning(
              "Warning during backfill of %s.%s: no foreign key candidate"
              " available from %s",
              target_table,
              target_col,
              source_ref,
          )


def _export_all_tables(
    *,
    ordered_tables: Sequence[config.TableConfig],
    generated_rows_by_table_name: Mapping[str, Sequence[Mapping[str, Any]]],
    output_dir: str | os.PathLike[str] | pathlib.Path,
    format_: exporter.OutputFormat | str,
) -> None:
  """Exports all generated tables.

  Args:
    ordered_tables: Sequence of TableConfig objects.
    generated_rows_by_table_name: Map of table name to generated row list.
    output_dir: Destination output directory.
    format_: Format string ('parquet', 'csv', 'jsonl') or OutputFormat enum.
  """
  for table_config in ordered_tables:
    table_name: str = table_config.name
    rows: Sequence[Mapping[str, Any]] = generated_rows_by_table_name[table_name]
    exporter.export_table(rows, table_config, output_dir, format_)


def _verify_and_approve(
    cfg: config.DataGenConfig,
    args: argparse.Namespace,
    output_dir: str | os.PathLike[str] | None,
) -> loader.VerifiedDestinations | None:
  """Verifies the load target, prints the load plan and checks approval.

  Args:
    cfg: Main configuration model with destinations and tables.
    args: Command-line arguments from argparse.
    output_dir: Directory with the files to load, or `None` before generation.

  Returns:
    The verified destinations, or `None` for `--dry-run`.

  Raises:
    env_guard.EnvironmentGuardError: If a destination is outside the
      development environment.
    loader.LoadError: If a pre-write check fails, or neither `--dry-run` nor
      `--yes` is passed.
  """
  verified = loader.verify_destinations(
      cfg,
      environments_file=args.environments_file,
      environment=args.environment,
      gcp_environments_file=args.gcp_environments_file,
      gcp_environment=args.gcp_environment,
      mappings_dir=args.mappings_dir,
  )
  print(loader.format_load_plan(cfg, verified, output_dir=output_dir))
  if args.dry_run:
    print("Dry run: nothing was written.")
    return None
  if not args.yes:
    raise loader.LoadError(
        "Not loading without approval: show the load plan printed above to"
        " the user and rerun with --yes only after they explicitly approve it."
    )
  return verified


def run_generate(args: argparse.Namespace) -> None:
  """Executes the generate command.

  With `--load`, every load check runs before generation; `--dry-run` then
  stops before anything is generated or written.

  Args:
    args: Command-line arguments from argparse.
  """
  cfg: config.DataGenConfig = config.load_config(args.config)
  output_dir: str | pathlib.Path = args.out_dir or cfg.output.dir
  format_: exporter.OutputFormat | str = cfg.output.format_

  verified: loader.VerifiedDestinations | None = None
  if args.load:
    verified = _verify_and_approve(cfg, args, output_dir=None)
    if verified is None:
      return

  logging.info("Starting generation. Output format: %s", format_)

  plan: dag.ExecutionPlan = dag.get_execution_plan(cfg)
  ordered_tables: Sequence[config.TableConfig] = plan.ordered_tables

  context: engine.GenerationContext = engine.GenerationContext()
  base_dir: pathlib.Path = config.config_base_dir(args.config)

  generated_rows_by_table_name: _TableRowsMap = _generate_tables(
      ordered_tables=ordered_tables,
      context=context,
      base_dir=base_dir,
      plan=plan,
  )
  _apply_backfills(
      plan=plan,
      generated_rows_by_table_name=generated_rows_by_table_name,
      context=context,
  )
  _export_all_tables(
      ordered_tables=ordered_tables,
      generated_rows_by_table_name=generated_rows_by_table_name,
      output_dir=output_dir,
      format_=format_,
  )

  logging.info("Generation completed successfully.")

  if verified is not None:
    logging.info("Starting direct load...")
    loader.load_data(cfg, output_dir, verified)


def run_load(args: argparse.Namespace) -> None:
  """Executes the load command.

  Args:
    args: Command-line arguments from argparse.
  """
  cfg: config.DataGenConfig = config.load_config(args.config)
  verified = _verify_and_approve(cfg, args, output_dir=args.dir)
  if verified is None:
    return
  logging.info("Starting load from %s...", args.dir)
  loader.load_data(cfg, args.dir, verified)
  logging.info("Load completed successfully.")


if __name__ == "__main__":
  main()
