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

"""Fail-closed safety checks for `gcp-dama-cross-env-runner`.

The runner deploys a Databricks Asset Bundle, runs its job (customer notebooks)
and triggers a Composer DAG. These checks make it refuse every target outside
the development environment. Each check raises `EnvironmentGuardError` when a
lookup fails, so a missing file or entry never lets the run go ahead.

None of the checks writes to or executes anything in Databricks or Composer;
the only external call is the read-only Databricks profile host lookup.

A duplicate copy lives in
`agent_skills/gcp_am_prepare_test_data/scripts/env_guard.py` until the
test-data generator is packaged as a wheel or invokes `gcp-dama-tools`.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping, Sequence
import dataclasses
import os
import pathlib
import re

import pydantic

from . import cross_env_runner_lib
from . import environments_config
from . import environments_utils
from . import metadata_files_definitions

WRITABLE_ENVIRONMENT_RULE = (
    "Run this only in the development environment (`development: true` and"
    " not `reference: true`); every other environment is read-only for the"
    " agent and changes only through the customer's CI/CD."
)
STOP_AND_ASK = (
    "Stop and ask the user how to proceed. Do not try to get past this check:"
    " do not edit or create environments.yaml, databricks-account.json or"
    " .env files, do not point --environments_file at another file, and do"
    " not change DATABRICKS_* variables."
)

_HOST_SCHEME_RE = re.compile(r"^(?:https?://)+")


class EnvironmentGuardError(Exception):
  """Raised when a safety check refuses the run."""

  def __init__(self, message: str) -> None:
    super().__init__(f"{message.rstrip('.')}. {STOP_AND_ASK}")


@dataclasses.dataclass(frozen=True)
class VerifiedDatabricksTarget:
  """A Databricks target that passed `verify_databricks_target`.

  Attributes:
    environment: Name of the development environment in
      `source/environments.yaml`.
    bundle_target: Databricks Asset Bundle target (`--dbx_env`).
    profile: Databricks CLI profile to deploy and run with.
    host: The profile's workspace host, verified against the account files.
    validation_catalog_suffix: The development system's catalog suffix.
    project_root: Migration project root directory.
    known_catalogs: Unsuffixed catalog names listed across the project's
      `databricks-account.json` files.
  """

  environment: str
  bundle_target: str
  profile: str
  host: str
  validation_catalog_suffix: str
  project_root: pathlib.Path
  known_catalogs: frozenset[str] = frozenset()


@dataclasses.dataclass(frozen=True)
class VerifiedComposerTarget:
  """A Composer target that passed `verify_composer_target`.

  Attributes:
    gcp_environment: Name of the development environment in
      `gcp/environments.yaml`.
    project: Its GCP project, equal to `--composer_project`.
  """

  gcp_environment: str
  project: str


@dataclasses.dataclass(frozen=True)
class _AccountInventory:
  """Normalized workspace hosts and catalog names of a Databricks account."""

  hosts: frozenset[str]
  catalogs: frozenset[str]


def _normalize_host(host: str) -> str:
  """Returns `host` without whitespace, scheme or trailing `/`, lowercased."""
  compact = re.sub(r"\s+", "", host).lower()
  return _HOST_SCHEME_RE.sub("", compact).rstrip("/")


def _read_account(path: pathlib.Path) -> _AccountInventory:
  """Returns the workspace hosts and catalogs of a `databricks-account.json`."""
  try:
    account = metadata_files_definitions.Account.model_validate_json(
        path.read_bytes()
    )
  except (OSError, pydantic.ValidationError) as e:
    raise EnvironmentGuardError(
        f"Cannot read Databricks account file {path}: {e}. Ask the user to"
        " run Databricks discovery for that environment."
    ) from e
  hosts: set[str] = set()
  catalogs: set[str] = set()
  for region in account.root.values():
    for metastore in region.metastores.values():
      catalogs.update(name for name in metastore.catalogs if name)
    for workspace in region.workspaces.values():
      if host := _normalize_host(workspace.host):
        hosts.add(host)
      for linked in workspace.linked_catalogs.values():
        catalogs.update(name for name in linked if name)
  return _AccountInventory(hosts=frozenset(hosts), catalogs=frozenset(catalogs))


def _resolve_environment(
    environments_file: str,
    dbx_env: str,
    environ: Mapping[str, str] | None,
) -> tuple[
    pathlib.Path,
    environments_config.EnvironmentsConfig,
    environments_config.DatabricksEnvironmentMatch,
]:
  """Resolves `dbx_env` in `environments_file`; any failure refuses."""
  try:
    return environments_config.resolve_databricks_environment(
        environments_file_path=environments_file,
        name_or_profile=dbx_env,
        environ=environ,
    )
  except (
      environments_config.ConfigError,
      pydantic.ValidationError,
      OSError,
  ) as e:
    raise EnvironmentGuardError(
        f"Cannot resolve Databricks environment {dbx_env!r} from"
        f" {environments_file}: {e}"
    ) from e


def _require_suffix(
    match: environments_config.DatabricksEnvironmentMatch,
    suffix_flag: str | None,
) -> str:
  """Returns the development system's catalog suffix; refuses without one."""
  suffix = match.system.validation_catalog_suffix
  if not suffix:
    raise EnvironmentGuardError(
        f"Databricks system {match.system.account_id!r} of environment"
        f" {match.name!r} has no validationCatalogSuffix, so the runner"
        " cannot rewrite catalog parameters safely. Ask the user to set one"
        " in source/environments.yaml."
    )
  if suffix_flag is not None and suffix_flag != suffix:
    raise EnvironmentGuardError(
        f"--validation_catalog_suffix={suffix_flag!r} differs from the"
        f" validationCatalogSuffix {suffix!r} of environment {match.name!r}."
    )
  return suffix


def _allowed_hosts_and_catalogs(
    project_root: pathlib.Path,
    config: environments_config.EnvironmentsConfig,
    match: environments_config.DatabricksEnvironmentMatch,
    suffix: str,
) -> tuple[frozenset[str], frozenset[str]]:
  """Returns `(allowed_hosts, unsuffixed_known_catalogs)` across accounts."""
  dev = _read_account(
      environments_config.databricks_account_file(
          project_root, match.name, match.system.account_id
      )
  )
  non_dev_hosts: set[str] = set()
  all_catalogs: set[str] = set(dev.catalogs)
  for name, detail in config.root.items():
    if detail.is_writable:
      continue
    for system in detail.databricks_systems():
      inventory = _read_account(
          environments_config.databricks_account_file(
              project_root, name, system.account_id
          )
      )
      non_dev_hosts |= inventory.hosts
      all_catalogs |= inventory.catalogs
  allowed = dev.hosts - non_dev_hosts
  if not allowed:
    shared = sorted(dev.hosts & non_dev_hosts)
    raise EnvironmentGuardError(
        f"No workspace of environment {match.name!r} is left after removing"
        " the workspaces that non-development environments also list"
        f" ({', '.join(shared) or 'none listed'}). Ask the user for a"
        " development-only workspace."
    )
  unsuffixed_catalogs = frozenset(
      c for c in all_catalogs if not c.lower().endswith(suffix.lower())
  )
  return allowed, unsuffixed_catalogs


def check_databricks_env_overrides(
    environ: Mapping[str, str], profile: str
) -> None:
  """Refuses environment variables that could override the pinned profile.

  Args:
    environ: Process environment.
    profile: The pinned Databricks CLI profile.

  Raises:
    EnvironmentGuardError: If `DATABRICKS_HOST` or `DATABRICKS_TOKEN` is set,
      or `DATABRICKS_CONFIG_PROFILE` is set to another profile.
  """
  for name in ("DATABRICKS_HOST", "DATABRICKS_TOKEN"):
    if environ.get(name):
      raise EnvironmentGuardError(
          f"{name} is set, so the Databricks CLI may not use profile"
          f" {profile!r}; ask the user to unset it so the runner uses that"
          " profile."
      )
  config_profile = environ.get("DATABRICKS_CONFIG_PROFILE")
  if config_profile and config_profile != profile:
    raise EnvironmentGuardError(
        f"DATABRICKS_CONFIG_PROFILE={config_profile!r} differs from the"
        f" development profile {profile!r}; ask the user to unset it or set"
        f" it to {profile!r}."
    )


def verify_databricks_target(
    *,
    environments_file: str,
    dbx_env: str,
    dbx_profile_flag: str | None,
    suffix_flag: str | None,
    profile_host_lookup: Callable[[str], str | None] | None = None,
    environ: Mapping[str, str] | None = None,
) -> VerifiedDatabricksTarget:
  """Verifies that the Databricks target is the development environment.

  Args:
    environments_file: Path to `<project>/source/environments.yaml`.
    dbx_env: `--dbx_env`: environment name or Databricks CLI profile; also the
      bundle target.
    dbx_profile_flag: `--dbx_profile`, if passed.
    suffix_flag: `--validation_catalog_suffix`, if passed; it must equal the
      development system's suffix.
    profile_host_lookup: Returns the workspace host of a Databricks CLI profile,
      or `None` if it is unknown. Defaults to
      `environments_utils.get_profile_host`.
    environ: Process environment mapping; defaults to `os.environ` when `None`.

  Returns:
    The verified target. The profile is `dbx_profile_flag`, else the
    system's `profile`, else `dbx_env`.

  Raises:
    EnvironmentGuardError: If the environment cannot be resolved, is not
      writable, has no catalog suffix, an environment variable could override
      the profile, or the profile's host is not one of its development
      workspaces.
  """
  effective_environ = os.environ if environ is None else environ
  project_root, config, match = _resolve_environment(
      environments_file, dbx_env, effective_environ
  )
  if not match.detail.is_writable:
    raise EnvironmentGuardError(
        f"Environment {match.name!r} is not a development environment"
        f" (development={match.detail.development},"
        f" reference={match.detail.reference}). {WRITABLE_ENVIRONMENT_RULE}"
    )
  suffix = _require_suffix(match, suffix_flag)
  profile = dbx_profile_flag or match.system.profile or dbx_env
  check_databricks_env_overrides(effective_environ, profile)
  allowed_hosts, known_catalogs = _allowed_hosts_and_catalogs(
      project_root, config, match, suffix
  )

  lookup = profile_host_lookup or environments_utils.get_profile_host
  profile_host = lookup(profile)
  if not profile_host:
    raise EnvironmentGuardError(
        f"Cannot determine the host of Databricks CLI profile {profile!r};"
        " check `databricks auth profiles`."
    )
  if _normalize_host(profile_host) not in allowed_hosts:
    raise EnvironmentGuardError(
        f"Databricks CLI profile {profile!r} points at {profile_host}, which"
        f" is not a development workspace of environment {match.name!r}"
        f" (allowed: {', '.join(sorted(allowed_hosts))})."
    )
  return VerifiedDatabricksTarget(
      environment=match.name,
      bundle_target=dbx_env,
      profile=profile,
      host=profile_host.strip(),
      validation_catalog_suffix=suffix,
      project_root=project_root,
      known_catalogs=known_catalogs,
  )


def _select_gcp_environment(
    gcp_config: environments_config.GcpEnvironmentsConfig,
    gcp_env_flag: str | None,
) -> tuple[str, environments_config.GcpEnvironmentDetail]:
  """Returns `--gcp_env`, else the single writable GCP environment."""
  if gcp_env_flag:
    detail = gcp_config.root.get(gcp_env_flag)
    if detail is None:
      raise EnvironmentGuardError(
          f"GCP environment {gcp_env_flag!r} is not in gcp/environments.yaml."
      )
    return gcp_env_flag, detail
  writable = [
      (name, detail)
      for name, detail in gcp_config.root.items()
      if detail.is_writable
  ]
  if len(writable) != 1:
    raise EnvironmentGuardError(
        "Expected exactly one development GCP environment in"
        f" gcp/environments.yaml, found {len(writable)}"
        f" ({', '.join(name for name, _ in writable) or 'none'}); pass"
        " --gcp_env to choose one."
    )
  return writable[0]


def verify_composer_target(
    *,
    project_root: pathlib.Path,
    gcp_env_flag: str | None,
    composer_project: str,
    environ: Mapping[str, str] | None = None,
) -> VerifiedComposerTarget:
  """Verifies that `composer_project` is the development GCP project.

  Args:
    project_root: Migration project root directory.
    gcp_env_flag: `--gcp_env`, if passed; otherwise the single writable
      environment of `gcp/environments.yaml` is used.
    composer_project: `--composer_project`.
    environ: Process environment mapping; defaults to `os.environ` when `None`.

  Returns:
    The verified Composer target.

  Raises:
    EnvironmentGuardError: If `gcp/environments.yaml` does not exist or cannot
      be read, the GCP environment cannot be chosen or is not writable, it or
      any non-development GCP environment has no project (`project` or
      `bqms.project`), `composer_project` differs from it, or a non-development
      GCP environment uses the same project.
  """
  gcp_file = project_root / "gcp" / environments_config.ENVIRONMENTS_FILE_NAME
  try:
    gcp_config = environments_config.validate_environments_file(
        gcp_file, root=project_root, environ=environ
    )
  except (
      environments_config.ConfigError,
      pydantic.ValidationError,
      OSError,
  ) as e:
    raise EnvironmentGuardError(f"Cannot read {gcp_file}: {e}") from e
  assert isinstance(gcp_config, environments_config.GcpEnvironmentsConfig)
  name, detail = _select_gcp_environment(gcp_config, gcp_env_flag)
  if not detail.is_writable:
    raise EnvironmentGuardError(
        f"GCP environment {name!r} is not a development environment"
        f" (development={detail.development}, reference={detail.reference})."
        f" {WRITABLE_ENVIRONMENT_RULE}"
    )
  project = detail.resolved_project
  if not project:
    raise EnvironmentGuardError(
        f"GCP environment {name!r} sets neither project nor bqms.project in"
        " gcp/environments.yaml."
    )
  if composer_project != project:
    raise EnvironmentGuardError(
        f"--composer_project={composer_project!r} differs from the project"
        f" {project!r} of development GCP environment {name!r}."
    )
  missing_project = sorted(
      other_name
      for other_name, other in gcp_config.root.items()
      if not other.is_writable and other.resolved_project is None
  )
  if missing_project:
    raise EnvironmentGuardError(
        "Non-development GCP environment(s)"
        f" {', '.join(missing_project)} in gcp/environments.yaml do not set"
        " project, so the runner cannot verify that the development GCP"
        " project is not shared with them."
    )
  shared_with = sorted(
      other_name
      for other_name, other in gcp_config.root.items()
      if not other.is_writable and other.resolved_project == project
  )
  if shared_with:
    raise EnvironmentGuardError(
        f"GCP project {project!r} is also used by non-development"
        f" environment(s) {', '.join(shared_with)}, so it cannot be proven to"
        " be development-only."
    )
  return VerifiedComposerTarget(gcp_environment=name, project=project)


def confirm(
    *,
    environment: str,
    assume_yes: bool,
    is_tty: bool,
    read_line: Callable[[str], str] = input,
) -> None:
  """Asks the user to type the environment name before anything runs.

  Args:
    environment: Environment name the user must type.
    assume_yes: `--yes`: the user already approved the run plan.
    is_tty: Whether stdin is an interactive terminal.
    read_line: Prompts and reads one line of input.

  Raises:
    EnvironmentGuardError: If there is no TTY and no `--yes`, input ends, or
      the typed text differs from `environment`.
  """
  if assume_yes:
    return
  if not is_tty:
    raise EnvironmentGuardError(
        "Not deploying without approval: stdin is not a terminal. Review the"
        " run plan (--dry_run) and pass --yes once the user approves it."
    )
  try:
    answer = read_line(
        f"Type the environment name '{environment}' to deploy and run there: "
    )
  except EOFError as e:
    raise EnvironmentGuardError("No confirmation entered.") from e
  if answer.strip() != environment:
    raise EnvironmentGuardError(
        f"Confirmation {answer.strip()!r} does not match {environment!r}."
    )


def require_catalog_parameters(
    *,
    job_name: str,
    catalog_parameters: Sequence[cross_env_runner_lib.CatalogParameter],
    allow_none: bool,
) -> None:
  """Refuses a job with no catalog parameter to suffix unless allowed.

  Args:
    job_name: Name of the Databricks job.
    catalog_parameters: Catalog parameters rewritten with the suffix.
    allow_none: `--allow_no_catalog_parameters`.

  Raises:
    EnvironmentGuardError: If `catalog_parameters` is empty and `allow_none`
      is false.
  """
  if not catalog_parameters and not allow_none:
    raise EnvironmentGuardError(
        f"Job {job_name!r} has no catalog parameter to suffix, so it may write"
        " to unsuffixed catalogs. Ask the user before passing"
        " --allow_no_catalog_parameters."
    )


def scan_notebooks_for_catalogs(
    notebooks_dir: str | pathlib.Path | None,
    catalog_names: Collection[str],
) -> tuple[str, ...]:
  """Scans `notebooks_dir` for word-boundary occurrences of `catalog_names`.

  Args:
    notebooks_dir: Directory containing dumped notebooks to scan, or `None`.
    catalog_names: Unsuffixed catalog names from `databricks-account.json`.

  Returns:
    Sorted `<relative_path>: <catalog1>, <catalog2>` entries for files in
    `notebooks_dir` that mention any of `catalog_names`.
  """
  if not notebooks_dir or not catalog_names:
    return ()
  root = pathlib.Path(notebooks_dir)
  if not root.is_dir():
    return ()
  patterns = {
      name: re.compile(rf"\b{re.escape(name)}\b", re.IGNORECASE)
      for name in sorted(catalog_names)
      if name
  }
  if not patterns:
    return ()
  findings: list[str] = []
  for file_path in sorted(p for p in root.rglob("*") if p.is_file()):
    try:
      text = file_path.read_text(encoding="utf-8", errors="ignore")
    except OSError:
      continue
    matched = [name for name, pat in patterns.items() if pat.search(text)]
    if matched:
      rel = file_path.relative_to(root).as_posix()
      findings.append(f"{rel}: {', '.join(matched)}")
  return tuple(findings)


def format_run_plan(
    *,
    databricks: VerifiedDatabricksTarget,
    job_name: str,
    catalog_parameters: Sequence[cross_env_runner_lib.CatalogParameter],
    composer: VerifiedComposerTarget,
    composer_location: str,
    composer_env: str,
    dag_id: str,
    notebooks_dir: str | pathlib.Path | None = None,
) -> str:
  """Returns the run plan shown by `--dry_run` and before confirmation.

  Args:
    databricks: The verified Databricks target.
    job_name: Name of the Databricks job to deploy and run.
    catalog_parameters: Catalog parameters after suffixing.
    composer: The verified Composer target.
    composer_location: `--composer_location`.
    composer_env: `--composer_env`.
    dag_id: `--dag_id`.
    notebooks_dir: Optional `--notebooks_dir` to scan for hard-coded catalog
      names from `databricks.known_catalogs`.

  Returns:
    A multi-line, human-readable summary.
  """
  lines = [
      "Run plan:",
      f"  Databricks environment: {databricks.environment}",
      f"  Bundle target: {databricks.bundle_target}",
      f"  Databricks profile: {databricks.profile}",
      f"  Profile host: {databricks.host}",
      f"  Job name: {job_name}",
      f"  Catalog suffix: {databricks.validation_catalog_suffix}",
      "  Catalog parameters after suffixing:",
      *(f"    {p.location}.{p.name} = {p.value}" for p in catalog_parameters),
  ]
  if not catalog_parameters:
    lines.append("    (none)")
  notebook_hits = scan_notebooks_for_catalogs(
      notebooks_dir, databricks.known_catalogs
  )
  lines.append("  Known catalog references in notebooks:")
  if notebook_hits:
    lines.extend(f"    {hit}" for hit in notebook_hits)
  else:
    lines.append("    (none)")
  lines += [
      (
          f"  Composer project: {composer.project}"
          f" (GCP environment {composer.gcp_environment})"
      ),
      f"  Composer location: {composer_location}",
      f"  Composer environment: {composer_env}",
      f"  DAG ID: {dag_id}",
      (
          "Catalog names hard-coded in notebook code are not rewritten; review"
          " the notebooks before approving."
      ),
  ]
  return "\n".join(lines)
