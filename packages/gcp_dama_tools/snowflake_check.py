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

"""Readiness checks of the Snowflake systems of a migration project.

Backs `gcp-dama-tablemap check-snowflake`, which the migration doctor calls. For
the Snowflake systems of the reference environment in
`source/environments.yaml` (or of every environment when none is marked as the
reference) it checks that:

-   `mappings/snowflake/<namespace>/` holds compiled mappings,
-   a dumper metadata dump exists under
    `source/<env>/snowflake/<accountId>/metadata/` (directory or `.zip`) and
    belongs to that account,
-   no two dump tables clean to the same BQMS mapping file name, and
-   every dump table has a mapping (`find_missing_tables`).

`${VAR}` references in `source/environments.yaml` are resolved the same way as
by the other tools (process environment, `.env.local`, `.env`, then the
`${VAR:-default}` default). Mapping configuration files are not validated here:
BQMS validates them when it translates the metadata.
"""

# Uses Python standard library modules for standalone portability.
from collections.abc import Sequence
import dataclasses
import enum
import pathlib

import pydantic

from . import environments_config
from . import resolver
from . import snowflake_source

# Maximum number of table names listed in a check message (details list all).
_MAX_LISTED_TABLES = 20


class Status(enum.IntEnum):
  """Status of a check, ordered by severity."""

  PASS = 0
  WARN = 1
  FAIL = 2


@dataclasses.dataclass(frozen=True)
class CheckResult:
  """Result of one readiness check.

  Attributes:
    name: Check name (e.g. `mappings_dir`).
    status: PASS, WARN or FAIL.
    message: Human-readable summary.
    remediation: Suggested fix (empty when the check passed).
    environment: Source environment of the checked system, if any.
    account_id: Resolved `accountId` of the checked system, if any.
    namespace: Normalized mappings namespace of the checked system, if any.
    details: Machine-readable details (paths, table names).
  """

  name: str
  status: Status
  message: str
  remediation: str = ""
  environment: str | None = None
  account_id: str | None = None
  namespace: str | None = None
  details: dict[str, object] = dataclasses.field(default_factory=dict)

  def to_json(self) -> dict[str, object]:
    """Returns the JSON object of this check."""
    return {
        "name": self.name,
        "status": self.status.name,
        "message": self.message,
        "remediation": self.remediation,
        "environment": self.environment,
        "accountId": self.account_id,
        "namespace": self.namespace,
        "details": self.details,
    }


@dataclasses.dataclass(frozen=True)
class _System:
  """A configured Snowflake system to check."""

  environment: str
  account_id: str


def overall_status(checks: Sequence[CheckResult]) -> Status:
  """Returns the most severe status of `checks` (PASS when empty)."""
  return max((check.status for check in checks), default=Status.PASS)


def _list_tables(names: Sequence[str]) -> str:
  """Formats up to `_MAX_LISTED_TABLES` names for a check message."""
  listed = ", ".join(names[:_MAX_LISTED_TABLES])
  if len(names) > _MAX_LISTED_TABLES:
    listed += f" (and {len(names) - _MAX_LISTED_TABLES} more)"
  return listed


def _systems_in_scope(
    config: environments_config.EnvironmentsConfig,
) -> list[_System]:
  """Returns the reference environment's (else all) Snowflake systems."""
  reference = config.reference()
  environments = (
      [reference] if reference is not None else list(config.root.items())
  )
  systems: list[_System] = []
  for env_name, detail in environments:
    systems.extend(
        _System(env_name, system.account_id)
        for system in detail.systems_of("snowflake")
    )
  return systems


def _system_result(
    name: str,
    status: Status,
    message: str,
    system: _System,
    namespace: str | None,
    *,
    remediation: str = "",
    details: dict[str, object] | None = None,
) -> CheckResult:
  """Returns a `CheckResult` about `system`."""
  return CheckResult(
      name,
      status,
      message,
      remediation=remediation,
      environment=system.environment,
      account_id=system.account_id,
      namespace=namespace,
      details=details or {},
  )


def _check_mappings_dir(
    project_root: pathlib.Path, system: _System, namespace: str
) -> tuple[CheckResult, pathlib.Path | None]:
  """Checks that `mappings/snowflake/<namespace>/` holds mapping YAMLs."""
  ns_dir = project_root / resolver.MAPPINGS_DIR_NAME / "snowflake" / namespace
  rel_dir = f"{resolver.MAPPINGS_DIR_NAME}/snowflake/{namespace}/"
  details: dict[str, object] = {"path": str(ns_dir)}
  if ns_dir.is_dir() and any(
      path.is_file() and not resolver.is_combined_tables_yaml(ns_dir, path)
      for path in ns_dir.rglob(f"*{resolver.MAPPING_FILE_SUFFIX}")
  ):
    return (
        _system_result(
            "mappings_dir",
            Status.PASS,
            f"Compiled mappings found in '{rel_dir}'.",
            system,
            namespace,
            details=details,
        ),
        ns_dir,
    )
  return (
      _system_result(
          "mappings_dir",
          Status.FAIL,
          f"Missing compiled mappings directory '{rel_dir}' for Snowflake"
          f" system '{system.account_id}'.",
          system,
          namespace,
          remediation=(
              "Run 'gcp-dama-tablemap build --technology snowflake --env"
              f" {system.environment} --namespace {namespace}' to populate"
              f" '{rel_dir}'."
          ),
          details=details,
      ),
      None,
  )


def _check_dump(
    project_root: pathlib.Path, system: _System, namespace: str
) -> tuple[CheckResult, pathlib.Path | None]:
  """Checks that a dump of the account exists under its system root."""
  system_root = environments_config.resolve_system_root(
      project_root,
      system.environment,
      technology="snowflake",
      account_id=system.account_id,
  )
  rel_metadata = (
      f"source/{system.environment}/snowflake/{system.account_id}/metadata/"
  )
  import_hint = (
      "'gcp-dama-tablemap import-snowflake <dumper_zip> --env"
      f" {system.environment}'"
  )
  try:
    dump = snowflake_source.discover_dump(system_root)
    dump_ns = (
        snowflake_source.account_identifier(dump) if dump is not None else None
    )
  except (OSError, ValueError) as e:
    return (
        _system_result(
            "metadata_dump",
            Status.FAIL,
            f"Invalid Snowflake dump under '{rel_metadata}': {e}",
            system,
            namespace,
            remediation=f"Re-import the dumper zip with {import_hint}.",
            details={"path": str(system_root / "metadata")},
        ),
        None,
    )
  if dump is None:
    return (
        _system_result(
            "metadata_dump",
            Status.WARN,
            f"No Snowflake dump under '{rel_metadata}'; the collision and"
            " missing-table checks were skipped.",
            system,
            namespace,
            remediation=f"Import the dumper zip with {import_hint}.",
            details={"path": str(system_root / "metadata")},
        ),
        None,
    )
  if dump_ns != namespace:
    return (
        _system_result(
            "metadata_dump",
            Status.FAIL,
            f"Snowflake dump '{dump}' belongs to account '{dump_ns}', not to"
            f" '{namespace}'.",
            system,
            namespace,
            remediation=(
                "Replace it with a dump of the configured account using"
                f" {import_hint}."
            ),
            details={"path": str(dump), "dumpAccount": dump_ns},
        ),
        None,
    )
  return (
      _system_result(
          "metadata_dump",
          Status.PASS,
          f"Snowflake dump found at '{dump}'.",
          system,
          namespace,
          details={"path": str(dump)},
      ),
      dump,
  )


def _check_collisions(
    system: _System, namespace: str, tables: Sequence[tuple[str, str, str]]
) -> CheckResult:
  """Checks that no two dump tables clean to the same BQMS mapping file."""
  collisions = snowflake_source.find_path_collisions(tables)
  if not collisions:
    return _system_result(
        "dump_collisions",
        Status.PASS,
        f"No BQMS file name collisions among {len(tables)} dump tables.",
        system,
        namespace,
        details={"tables": len(tables)},
    )
  groups = "; ".join(
      f"{', '.join(fqns)} -> {path}" for path, fqns in collisions.items()
  )
  return _system_result(
      "dump_collisions",
      Status.FAIL,
      "Snowflake dump tables clean to the same BQMS mapping file, so BQMS"
      f" keeps only one of their mappings: {groups}.",
      system,
      namespace,
      remediation=(
          "BQMS names mapping files after the cleaned source table names, so"
          " outputName rules do not separate them: rename or drop one of the"
          " colliding source tables, or exclude it from the migration."
      ),
      details={"collisions": collisions},
  )


def _check_missing_tables(
    system: _System,
    namespace: str,
    dump: pathlib.Path,
    ns_dir: pathlib.Path,
) -> CheckResult:
  """Checks that every dump table has a mapping under `ns_dir`."""
  missing = snowflake_source.find_missing_tables(dump, ns_dir)
  if not missing:
    return _system_result(
        "missing_tables",
        Status.PASS,
        f"Every Snowflake dump table has a mapping in '{ns_dir}'.",
        system,
        namespace,
    )
  return _system_result(
      "missing_tables",
      Status.FAIL,
      f"{len(missing)} Snowflake dump tables have no mapping in"
      f" '{ns_dir}': {_list_tables(missing)}.",
      system,
      namespace,
      remediation=(
          "Rebuild the mappings with 'gcp-dama-tablemap build --technology"
          f" snowflake --env {system.environment} --namespace {namespace}'."
      ),
      details={"missingTables": missing},
  )


def _check_system(
    project_root: pathlib.Path, system: _System
) -> list[CheckResult]:
  """Runs all checks of one Snowflake system."""
  try:
    namespace = snowflake_source.normalize_snowflake_host(system.account_id)
  except ValueError as e:
    return [
        _system_result(
            "namespace",
            Status.FAIL,
            f"Invalid Snowflake accountId '{system.account_id}': {e}",
            system,
            None,
            remediation=(
                "Set accountId to the '<org>-<account>' identifier in"
                " source/environments.yaml."
            ),
        )
    ]
  mappings_check, ns_dir = _check_mappings_dir(project_root, system, namespace)
  dump_check, dump = _check_dump(project_root, system, namespace)
  checks = [mappings_check, dump_check]
  if dump is None:
    return checks
  try:
    tables = snowflake_source.list_source_tables(dump)
  except (OSError, ValueError) as e:
    checks.append(
        _system_result(
            "dump_tables",
            Status.FAIL,
            f"Cannot read the tables of Snowflake dump '{dump}': {e}",
            system,
            namespace,
        )
    )
    return checks
  checks.append(_check_collisions(system, namespace, tables))
  if ns_dir is not None:
    checks.append(_check_missing_tables(system, namespace, dump, ns_dir))
  return checks


def run_checks(project_root: pathlib.Path) -> list[CheckResult]:
  """Runs the Snowflake readiness checks of a migration project.

  Args:
    project_root: Root directory of the migration project.

  Returns:
    The check results, starting with a `snowflake_systems` check that lists
    the checked systems (or fails when `source/environments.yaml` cannot be
    loaded).
  """
  try:
    config = environments_config.load_source_environments(project_root)
  except (environments_config.ConfigError, pydantic.ValidationError) as e:
    return [
        CheckResult(
            "snowflake_systems",
            Status.FAIL,
            f"Cannot load source/environments.yaml: {e}",
            remediation="Fix source/environments.yaml and its variables.",
        )
    ]
  systems = _systems_in_scope(config)
  if systems:
    summary = f"{len(systems)} Snowflake systems to check."
  else:
    summary = "No Snowflake systems configured in source/environments.yaml."
  checks = [
      CheckResult(
          "snowflake_systems",
          Status.PASS,
          summary,
          details={
              "systems": [
                  {"environment": s.environment, "accountId": s.account_id}
                  for s in systems
              ]
          },
      )
  ]
  for system in systems:
    checks.extend(_check_system(project_root, system))
  return checks
