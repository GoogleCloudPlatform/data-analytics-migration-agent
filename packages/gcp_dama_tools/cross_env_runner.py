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

r"""Run cross-environment Databricks and Cloud Composer jobs with validation.

Runs only in the development environment (`development: true` and not
`reference: true`); every other environment is read-only for the agent and
changes only through the customer's CI/CD. Before anything is deployed, the
runner checks the environment, the Databricks profile host, the Composer
project and the catalog suffix against the project's `environments.yaml` files.

Usage (via uvx): run with `--dry_run` first, review the printed run plan, then
rerun with `--yes` instead of `--dry_run` once the user approves it.
  uvx --from "gcp-dama-tools[cli]==0.1.0" gcp-dama-cross-env-runner \
    --environments_file=source/environments.yaml \
    --job_json=job.json --notebooks_dir=notebooks/ --dbx_env=dev \
    --composer_env=comp --composer_location=us-central1 \
    --composer_project=my-proj --dag_id=my_dag --dry_run
"""

from collections.abc import Sequence
import os
import subprocess
import sys
import time

from absl import app
from absl import flags
from absl import logging

from . import cross_env_runner_guard as guard
from . import cross_env_runner_lib as runner_lib

_JOB_JSON = flags.DEFINE_string(
    "job_json", None, "Path to local Databricks job JSON file.", required=True
)
_NOTEBOOKS_DIR = flags.DEFINE_string(
    "notebooks_dir", None, "Path to local Databricks notebooks.", required=True
)
_DBX_ENV = flags.DEFINE_string(
    "dbx_env",
    None,
    "Databricks environment name (or CLI profile) in --environments_file;"
    " also the bundle target.",
    required=True,
)
_DBX_PROFILE = flags.DEFINE_string(
    "dbx_profile",
    None,
    "Databricks CLI profile (defaults to the environment's `profile`, then"
    f" --{_DBX_ENV.name}).",
)
_COMPOSER_ENV = flags.DEFINE_string(
    "composer_env", None, "Cloud Composer environment name.", required=True
)
_COMPOSER_LOCATION = flags.DEFINE_string(
    "composer_location", None, "Cloud Composer location.", required=True
)
_COMPOSER_PROJECT = flags.DEFINE_string(
    "composer_project",
    None,
    "GCP project ID for Composer; must be the development GCP environment's"
    " project.",
    required=True,
)
_DAG_ID = flags.DEFINE_string(
    "dag_id",
    None,
    "Cloud Composer DAG ID to execute via dags test.",
    required=True,
)
_BUNDLE_DIR = flags.DEFINE_string(
    "bundle_dir", "./dbx_bundle_temp", "Temporary directory for bundle."
)
_VALIDATION_CATALOG_SUFFIX = flags.DEFINE_string(
    "validation_catalog_suffix",
    None,
    "Suffix for catalog parameters; if passed, it must match the environment's"
    " validationCatalogSuffix.",
)
_ENVIRONMENTS_FILE = flags.DEFINE_string(
    "environments_file",
    None,
    "Path to <project>/source/environments.yaml.",
    required=True,
)
_GCP_ENV = flags.DEFINE_string(
    "gcp_env",
    None,
    "Development environment in gcp/environments.yaml (defaults to the only"
    " development one).",
)
_DRY_RUN = flags.DEFINE_bool(
    "dry_run",
    False,
    "Print the run plan and exit without deploying or running anything.",
)
_YES = flags.DEFINE_bool(
    "yes",
    False,
    "Skip the typed confirmation; pass it only after the user approved the"
    " run plan.",
)
_ALLOW_NO_CATALOG_PARAMETERS = flags.DEFINE_bool(
    "allow_no_catalog_parameters",
    False,
    "Run even if the job has no catalog parameter to suffix.",
)
_VALIDATION_CONFIG = flags.DEFINE_string(
    "validation_config", None, "Path to BQMS validation-config.yaml."
)
_BQMS_COMMAND = flags.DEFINE_string(
    "bqms_command", "~/bin/bqms-validation/run", "BQMS validation CLI path."
)
_ARTIFACTS_DIR = flags.DEFINE_string(
    "artifacts_dir", os.curdir, "Directory for BQMS validation artifacts."
)
# BQMS validation needs Java 11..22 (Java 23+ breaks Hadoop `getSubject`).
# Unset auto-detects JDK 21; pass `--java_home=""` to use `PATH` directly.
# See agent_skills/gcp_bqms_validation/SKILL.md, "Java Version Compatibility".
_JAVA_HOME = flags.DEFINE_string(
    "java_home", None, "JDK home for BQMS validation (auto-detects JDK 21)."
)
_POLL_INTERVAL_SECONDS = flags.DEFINE_integer(
    "poll_interval_seconds", 30, "Seconds between status polling attempts."
)


def _poll_databricks_execution(
    *,
    dbx_run_id: str,
    dbx_profile: str,
    poll_interval_seconds: int,
) -> bool:
  """Polls a Databricks job run until completion; returns True on success."""
  while True:
    dbx_status: runner_lib.DatabricksRunStatus = (
        runner_lib.get_databricks_status(
            run_id=dbx_run_id, databricks_profile=dbx_profile
        )
    )
    logging.info(
        "Databricks status: life_cycle=%s, result=%s",
        dbx_status.life_cycle_state,
        dbx_status.result_state,
    )
    if (
        dbx_status.is_completed
        or dbx_status.life_cycle_state
        is runner_lib.DatabricksLifeCycleState.UNKNOWN
    ):
      logging.info("Databricks execution finished: %s", dbx_status.result_state)
      if not dbx_status.is_success:
        if dbx_status.state_message:
          logging.error(
              "Databricks run %s state message: %s",
              dbx_run_id,
              dbx_status.state_message,
          )
        if dbx_status.run_page_url:
          logging.error(
              "Databricks run %s URL: %s", dbx_run_id, dbx_status.run_page_url
          )
      return dbx_status.is_success
    time.sleep(poll_interval_seconds)


def _run_and_report_validation(
    *,
    validation_config: str | None,
    bqms_command: str,
    java_home_flag: str | None,
    artifacts_dir: str,
) -> bool:
  """Runs BQMS validation if configured; returns True if skipped or successful."""
  if not validation_config:
    return True

  java_home: str | None = (
      runner_lib.find_jdk21_home()
      if java_home_flag is None
      else (os.path.expanduser(java_home_flag) or None)
  )
  report: runner_lib.ValidationReport = runner_lib.run_validation(
      config_path=validation_config,
      bqms_command=os.path.expanduser(bqms_command),
      java_home=java_home,
      artifacts_dir=artifacts_dir,
      warn_on_where_clauses=False,
  )
  for result in report.table_results:
    logging.info("Table %s: %s", result.table_name, result.status)
  for artifact in sorted(report.available_artifacts):
    logging.info(
        "Validation artifact saved: %s", report.artifact_path(artifact)
    )

  if report.is_success:
    logging.info("BQMS validation completed successfully.")
    return True

  logging.error("BQMS validation failed (run_state=%s).", report.run_state)
  return False


def _prepare_run() -> (
    tuple[guard.VerifiedDatabricksTarget, runner_lib.GeneratedBundle]
):
  """Verifies both targets, writes the local bundle and prints the run plan.

  Returns:
    The verified Databricks target and the generated bundle.

  Raises:
    guard.EnvironmentGuardError: If a safety check refuses the run.
  """
  target = guard.verify_databricks_target(
      environments_file=_ENVIRONMENTS_FILE.value,
      dbx_env=_DBX_ENV.value,
      dbx_profile_flag=_DBX_PROFILE.value,
      suffix_flag=_VALIDATION_CATALOG_SUFFIX.value,
  )
  composer = guard.verify_composer_target(
      project_root=target.project_root,
      gcp_env_flag=_GCP_ENV.value,
      composer_project=_COMPOSER_PROJECT.value,
  )
  bundle = runner_lib.generate_bundle(
      job_json_path=_JOB_JSON.value,
      notebooks_dir=_NOTEBOOKS_DIR.value,
      bundle_dir=_BUNDLE_DIR.value,
      databricks_environment=target.bundle_target,
      validation_catalog_suffix=target.validation_catalog_suffix,
      workspace_host=target.host,
  )
  guard.require_catalog_parameters(
      job_name=bundle.job_name,
      catalog_parameters=bundle.catalog_parameters,
      allow_none=_ALLOW_NO_CATALOG_PARAMETERS.value,
  )
  print(
      guard.format_run_plan(
          databricks=target,
          job_name=bundle.job_name,
          catalog_parameters=bundle.catalog_parameters,
          composer=composer,
          composer_location=_COMPOSER_LOCATION.value,
          composer_env=_COMPOSER_ENV.value,
          dag_id=_DAG_ID.value,
          notebooks_dir=_NOTEBOOKS_DIR.value,
      )
  )
  return target, bundle


def _execute_pipelines(
    target: guard.VerifiedDatabricksTarget, bundle: runner_lib.GeneratedBundle
) -> bool:
  """Runs Databricks and Composer pipelines; returns True if both pass."""
  dbx_run_id: str | None = runner_lib.trigger_databricks_job(
      bundle_dir=bundle.bundle_dir,
      job_name=bundle.job_name,
      databricks_env=target.bundle_target,
      databricks_profile=target.profile,
  )
  if not dbx_run_id:
    logging.error("Could not trigger Databricks job.")
    return False

  composer = runner_lib.ComposerEnvironment(
      project=_COMPOSER_PROJECT.value,
      location=_COMPOSER_LOCATION.value,
      environment=_COMPOSER_ENV.value,
  )
  composer_success: bool = runner_lib.run_composer_dag_test(
      composer, dag_id=_DAG_ID.value
  )
  dbx_success: bool = _poll_databricks_execution(
      dbx_run_id=dbx_run_id,
      dbx_profile=target.profile,
      poll_interval_seconds=_POLL_INTERVAL_SECONDS.value,
  )
  logging.info(
      "Databricks execution: %s", "SUCCESS" if dbx_success else "FAILED"
  )
  logging.info(
      "Composer execution: %s", "SUCCESS" if composer_success else "FAILED"
  )
  return dbx_success and composer_success


def _deploy_and_run(
    target: guard.VerifiedDatabricksTarget, bundle: runner_lib.GeneratedBundle
) -> None:
  """Deploys the bundle, runs pipelines and validation, then destroys it."""
  try:
    runner_lib.deploy_databricks_bundle(
        bundle_dir=bundle.bundle_dir,
        databricks_env=target.bundle_target,
        databricks_profile=target.profile,
    )
    if not _execute_pipelines(target, bundle):
      logging.error("One or both jobs failed.")
      sys.exit(1)

    if not _run_and_report_validation(
        validation_config=_VALIDATION_CONFIG.value,
        bqms_command=_BQMS_COMMAND.value,
        java_home_flag=_JAVA_HOME.value,
        artifacts_dir=_ARTIFACTS_DIR.value,
    ):
      sys.exit(1)
  finally:
    try:
      runner_lib.destroy_databricks_bundle(
          bundle_dir=bundle.bundle_dir,
          databricks_env=target.bundle_target,
          databricks_profile=target.profile,
      )
    except (OSError, subprocess.CalledProcessError) as err:
      logging.error(
          "Failed to destroy the Databricks bundle in %r: %r",
          bundle.bundle_dir,
          err,
      )
      destroyed = False
    else:
      destroyed = True
  # Exits only after `finally`, so an error from deployment still propagates.
  if not destroyed:
    sys.exit(1)


def main(argv: Sequence[str]) -> None:
  """Runs the cross-environment Databricks, Composer, and validation workflow."""
  if len(argv) > 1:
    raise app.UsageError("Unexpected positional arguments.")

  try:
    target, bundle = _prepare_run()
    if _VALIDATION_CONFIG.value:
      runner_lib.warn_on_typed_temporal_where_clauses(_VALIDATION_CONFIG.value)
    if _DRY_RUN.value:
      print("Dry run: nothing was deployed or run.")
      return
    guard.confirm(
        environment=target.environment,
        assume_yes=_YES.value,
        is_tty=sys.stdin.isatty(),
    )
  except guard.EnvironmentGuardError as e:
    raise app.UsageError(str(e)) from e

  _deploy_and_run(target, bundle)


def entrypoint() -> None:
  """Entrypoint for the CLI."""
  app.run(main)


if __name__ == "__main__":
  entrypoint()
