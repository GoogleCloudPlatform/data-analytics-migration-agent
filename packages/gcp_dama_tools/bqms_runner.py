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

"""BQMS metadata translation runner and output importer for Snowflake."""

# Uses Python standard library modules for standalone portability.
from collections.abc import Mapping
import csv
import datetime
import io
import json
import pathlib
import shutil
import subprocess
import tempfile
import time

import pydantic
import yaml

from . import config_parser
from . import environments_config
from . import resolver
from . import snowflake_source


class BqmsError(RuntimeError):
  """Raised when BQMS metadata translation or output import fails."""


def _is_gcs_path_within(path: str, base: str) -> bool:
  """Returns whether `path` is the GCS path `base` or a path below it.

  Paths are compared segment by segment, so `gs://b/p2` is not below
  `gs://b/p`, and a path with a `.` or `..` segment is never within `base`.

  Args:
    path: Path to check.
    base: Validated `gs://<bucket>[/<prefix>]` path.
  """
  if not path.startswith("gs://"):
    return False
  segments = path.removeprefix("gs://").rstrip("/").split("/")
  if "." in segments or ".." in segments:
    return False
  base_segments = base.removeprefix("gs://").rstrip("/").split("/")
  return segments[: len(base_segments)] == base_segments


_STOP_AND_ASK = (
    "Stop and ask the user; do not edit gcp/environments.yaml to get past this"
    " check."
)


def resolve_bqms_settings(
    project_root: pathlib.Path,
    *,
    project: str | None = None,
    location: str | None = None,
    gcs_base_path: str | None = None,
) -> environments_config.BqmsSettings:
  """Resolves BQMS settings from `gcp/environments.yaml` and CLI overrides.

  The settings come from the `bqms` block of the development environment
  (`development: true` and not `reference: true`), and the overrides cannot
  leave that environment.

  Args:
    project_root: Root directory of the migration project.
    project: Optional GCP project override from `--project`; must be the
      development environment's `project` or `bqms.project`.
    location: Optional BQMS location override from `--location`.
    gcs_base_path: Optional GCS base path override from `--gcs-base-path`; must
      be the development environment's `gcsBasePath` or a path below it.

  Returns:
    Validated BqmsSettings instance.

  Raises:
    BqmsError: If `gcp/environments.yaml` cannot be read or validated, has no
      `bqms` block on a development environment, or an override names another
      project or GCS path.
  """
  try:
    config = environments_config.load_gcp_environments(project_root)
  except (environments_config.ConfigError, pydantic.ValidationError) as e:
    raise BqmsError(
        f"Cannot resolve BQMS settings from gcp/environments.yaml: {e}"
    ) from e
  # Validation allows at most one environment with a `bqms` block.
  for env_name, env_detail in config.root.items():
    bqms = env_detail.bqms
    if bqms is None or not env_detail.is_writable:
      continue
    allowed_projects = sorted({
        project_id
        for project_id in (env_detail.project, bqms.project)
        if project_id
    })
    try:
      resolved = environments_config.BqmsSettings(
          project=project or bqms.project,
          location=location or bqms.location,
          gcsBasePath=gcs_base_path or bqms.gcs_base_path,
      )
    except pydantic.ValidationError as e:
      raise BqmsError(f"Invalid BQMS override: {e}") from e
    if resolved.project not in allowed_projects:
      raise BqmsError(
          f"--project={resolved.project!r} is not a project of development"
          f" environment {env_name!r} in gcp/environments.yaml (allowed:"
          f" {', '.join(allowed_projects)}). {_STOP_AND_ASK}"
      )
    if not _is_gcs_path_within(resolved.gcs_base_path, bqms.gcs_base_path):
      raise BqmsError(
          f"--gcs-base-path={resolved.gcs_base_path!r} must be the gcsBasePath"
          f" {bqms.gcs_base_path!r} of development environment {env_name!r}"
          f" or a path below it, without '.' or '..' segments. {_STOP_AND_ASK}"
      )
    return resolved
  raise BqmsError(
      "No 'bqms' block configured on a development environment (development:"
      " true and not reference: true) in gcp/environments.yaml."
      f" {_STOP_AND_ASK}"
  )


def _stage_dump_archive(
    dump: str | pathlib.Path, dest_zip: pathlib.Path
) -> None:
  """Copies or packages `dump` into `dest_zip` after verifying its account ID."""
  dump_str = str(dump)
  if dump_str.startswith("gs://"):
    try:
      snowflake_source.download_gcs_zip(dump_str, dest_zip.parent)
    except RuntimeError as e:
      raise BqmsError(str(e)) from e
    snowflake_source.account_identifier(dest_zip)
    return

  dump_path = pathlib.Path(dump)
  if dump_path.is_dir():
    snowflake_source.deterministic_zip(dump_path, dest_zip)
  elif dump_path.is_file():
    snowflake_source.account_identifier(dump_path)
    shutil.copy2(dump_path, dest_zip)
  else:
    raise FileNotFoundError(f"Snowflake dump '{dump_path}' does not exist.")


_CONFIG_SUFFIX = ".config.yaml"
_STRIPPED_CONFIG_SUFFIXES = (_CONFIG_SUFFIX, ".config.yml", ".yaml", ".yml")


def _staged_config_name(prefix: str, cfg_path: pathlib.Path) -> str:
  """Returns `<prefix>-<stem>.config.yaml` for staging `cfg_path`.

  BQMS only loads root input files whose names end with `.config.yaml` and
  silently ignores other YAML files, so a single `--config` file such as
  `rules.yaml` is staged as `00-rules.config.yaml`.

  Args:
    prefix: Sort prefix (`00` for shared, `10` for namespace configs).
    cfg_path: Source config file path.

  Returns:
    The staged file name.
  """
  name = cfg_path.name
  for suffix in _STRIPPED_CONFIG_SUFFIXES:
    if name.endswith(suffix) and len(name) > len(suffix):
      name = name.removesuffix(suffix)
      break
  return f"{prefix}-{name}{_CONFIG_SUFFIX}"


def stage_input_dir(
    staging_dir: pathlib.Path,
    *,
    dump: str | pathlib.Path,
    namespace: str,
    config_dir: pathlib.Path | None = None,
    config_file: pathlib.Path | None = None,
) -> list[pathlib.Path]:
  """Populates `staging_dir` with the Snowflake dump zip and config files.

  Shared config files are copied as `00-<stem>.config.yaml` and
  namespace-specific config files as `10-<stem>.config.yaml` so BQMS evaluates
  shared rules before namespace rules. Config files are not validated locally:
  BQMS validates them and reports problems as `ConfigurationError`s in
  `translation_report.csv`.

  Args:
    staging_dir: Temporary directory to populate for upload.
    dump: Path or `gs://` URI of a Snowflake dumper zip or extracted directory.
    namespace: Target Snowflake namespace (`<org>-<account>`).
    config_dir: Optional directory containing `snowflake/[<ns>/]*.config.yaml`.
    config_file: Optional single config file or directory override.

  Returns:
    List of staged file paths inside `staging_dir`; the first one is the
    staged dump zip.

  Raises:
    BqmsError: If downloading a `gs://` dump fails.
    FileNotFoundError: If the dump or an explicit config path does not exist,
      or if an explicit config directory contains no Snowflake configs.
  """
  staging_dir.mkdir(parents=True, exist_ok=True)
  dest_zip = staging_dir / snowflake_source.STAGED_DUMP_ZIP_NAME
  _stage_dump_archive(dump, dest_zip)
  staged_files: list[pathlib.Path] = [dest_zip]

  if config_file is not None:
    if not config_file.exists():
      raise FileNotFoundError(
          f"Snowflake config path '{config_file}' does not exist."
      )
    if config_file.is_file():
      staged_cfg = staging_dir / _staged_config_name("00", config_file)
      shutil.copy2(config_file, staged_cfg)
      staged_files.append(staged_cfg)
      return staged_files

  effective_dir = (
      config_file
      if (config_file is not None and config_file.is_dir())
      else config_dir
  )
  if effective_dir is not None:
    discovered = config_parser.discover_config_files(
        effective_dir, "snowflake", namespace
    )
    if not discovered:
      raise FileNotFoundError(
          f"No *.config.yaml files found under '{effective_dir}/snowflake'."
      )
    tech_dir = effective_dir / "snowflake"
    for cfg_path in discovered:
      prefix = "00" if cfg_path.parent == tech_dir else "10"
      staged_cfg = staging_dir / _staged_config_name(prefix, cfg_path)
      shutil.copy2(cfg_path, staged_cfg)
      staged_files.append(staged_cfg)

  return staged_files


def _extract_workflow_id(raw_stdout: str) -> str:
  """Extracts the workflow ID or resource name from `translate-metadata` JSON."""
  try:
    payload = json.loads(raw_stdout)
  except json.JSONDecodeError as e:
    raise BqmsError(
        f"Could not parse JSON output from gcloud translate-metadata: {e}"
    ) from e
  if isinstance(payload, list) and payload:
    payload = payload[0]
  if not isinstance(payload, dict) or not payload.get("name"):
    raise BqmsError(
        "Missing workflow 'name' in gcloud translate-metadata output:"
        f" {payload}"
    )
  full_name = str(payload["name"]).strip()
  return full_name.rsplit("/", 1)[-1]


def _check_translation_report(report_csv_uri: str) -> None:
  """Fails if `translation_report.csv` contains a ConfigurationError row."""
  cat_res = subprocess.run(
      ["gcloud", "storage", "cat", report_csv_uri],
      capture_output=True,
      text=True,
      check=False,
  )
  if cat_res.returncode != 0:
    raise BqmsError(
        f"Cannot read BQMS translation report '{report_csv_uri}':"
        f" {cat_res.stderr.strip()}"
    )
  if not cat_res.stdout.strip():
    return
  reader = csv.DictReader(io.StringIO(cat_res.stdout))
  config_errors: list[str] = []
  for row in reader:
    row_lower = {
        (col_name or "").strip().lower(): (col_val or "").strip()
        for col_name, col_val in row.items()
    }
    severity = row_lower.get("severity", "").upper()
    row_blob = " ".join(row_lower.values())
    if severity == "ERROR" and "configurationerror" in row_blob.lower():
      config_errors.append(row_blob)
  if config_errors:
    raise BqmsError(
        "BQMS reported ConfigurationError in translation_report.csv: "
        + "; ".join(config_errors)
    )


def _locate_config_root(extracted_root: pathlib.Path) -> pathlib.Path:
  """Returns the directory containing `<db>/<schema>/<table>.yaml` files."""
  for candidate in (
      extracted_root / "metadata" / "config",
      extracted_root / "config",
  ):
    if candidate.is_dir() and any(candidate.rglob("*.yaml")):
      return candidate
  return extracted_root


def _download_bqms_output_gcs(gcs_uri: str, dl_dir: pathlib.Path) -> None:
  """Downloads BQMS output YAML files from `gcs_uri` into `dl_dir`.

  Copies `<gcs_uri>/metadata/config/*` first; if that fails or yields no YAML
  files (for example when `gcs_uri` already points at a `config/` prefix or a
  flat directory of mappings), discards the partial copy and copies all of
  `<gcs_uri>/*` instead.

  Args:
    gcs_uri: `gs://` URI of the BQMS output (or a sub-prefix of it).
    dl_dir: Empty local download directory.

  Raises:
    BqmsError: If the fallback copy fails.
  """
  config_dest = dl_dir / "metadata" / "config"
  config_dest.mkdir(parents=True, exist_ok=True)
  base_uri = gcs_uri.rstrip("/")
  cp_res = subprocess.run(
      [
          "gcloud",
          "storage",
          "cp",
          "-r",
          f"{base_uri}/metadata/config/*",
          str(config_dest),
      ],
      capture_output=True,
      text=True,
      check=False,
  )
  if cp_res.returncode == 0 and any(config_dest.rglob("*.yaml")):
    return
  shutil.rmtree(dl_dir / "metadata", ignore_errors=True)
  dl_dir.mkdir(parents=True, exist_ok=True)
  fallback_res = subprocess.run(
      ["gcloud", "storage", "cp", "-r", f"{base_uri}/*", str(dl_dir)],
      capture_output=True,
      text=True,
      check=False,
  )
  if fallback_res.returncode != 0:
    raise BqmsError(
        f"Failed to copy BQMS output from '{gcs_uri}':"
        f" {fallback_res.stderr.strip()}"
    )


def _staged_relpath(
    config_root: pathlib.Path, yaml_path: pathlib.Path
) -> pathlib.Path:
  """Returns the staged relative path, avoiding `<ns>/tables.yaml` collision."""
  catalog, *rest = yaml_path.relative_to(config_root).parts
  return pathlib.Path(resolver.catalog_storage_dir(catalog), *rest)


def _stage_mapping_yamls(
    config_root: pathlib.Path,
    staging: pathlib.Path,
    local_out: pathlib.Path,
) -> int:
  """Copies per-table YAMLs and writes combined `tables.yaml` in `staging`."""
  yaml_files = sorted(
      yaml_path
      for yaml_path in config_root.rglob("*.yaml")
      if yaml_path.is_file()
  )
  if not yaml_files:
    raise BqmsError(f"No mapping YAML files found under '{local_out}'.")
  staged_tables: list[Mapping[str, object]] = []
  for yaml_path in yaml_files:
    raw_bytes = yaml_path.read_bytes()
    parsed: object = yaml.safe_load(raw_bytes.decode("utf-8"))
    if not isinstance(parsed, dict) or "sourceName" not in parsed:
      continue
    rel_path = _staged_relpath(config_root, yaml_path)
    dest_file = staging / rel_path
    if dest_file.exists():
      raise BqmsError(
          f"Colliding staged mapping path '{rel_path}' in '{local_out}'."
      )
    dest_file.parent.mkdir(parents=True, exist_ok=True)
    dest_file.write_bytes(raw_bytes)
    staged_tables.append({str(key): value for key, value in parsed.items()})
  if not staged_tables:
    raise BqmsError(
        f"No valid tables.yaml files with 'sourceName' found in '{local_out}'."
    )
  resolver.write_combined_tables_yaml(staging, staged_tables)
  return len(staged_tables)


def copy_bqms_output(
    bqms_output: str | pathlib.Path,
    *,
    target_technology_dir: pathlib.Path,
    namespace: str,
    dump: str | pathlib.Path | None = None,
) -> int:
  """Copies BQMS `metadata/config/*` YAMLs into `mappings/snowflake/<ns>/`.

  Args:
    bqms_output: Local directory or `gs://` URI containing BQMS output.
    target_technology_dir: `<mappings-dir>/snowflake`.
    namespace: Target Snowflake namespace (`<org>-<account>`).
    dump: Optional Snowflake dump to check for missing/colliding tables before
      replacing `<target_technology_dir>/<namespace>`.

  Returns:
    Number of `.yaml` mapping files written to `<target_technology_dir>/<ns>`.

  Raises:
    BqmsError: If downloading fails, no mapping YAML files are found, or a
      table from `dump` is missing from the staged mappings.
    FileNotFoundError: If `bqms_output` is a local path that does not exist.
    NotADirectoryError: If `bqms_output` is a local path that is not a
      directory.
  """
  out_str = str(bqms_output)
  if out_str.startswith("gs://"):
    with tempfile.TemporaryDirectory() as tmp_dl:
      dl_dir = pathlib.Path(tmp_dl) / "bqms_out"
      _download_bqms_output_gcs(out_str, dl_dir)
      return copy_bqms_output(
          dl_dir,
          target_technology_dir=target_technology_dir,
          namespace=namespace,
          dump=dump,
      )

  local_out = pathlib.Path(bqms_output)
  if not local_out.exists():
    raise FileNotFoundError(f"BQMS output path '{local_out}' does not exist.")
  if not local_out.is_dir():
    raise NotADirectoryError(
        f"BQMS output path '{local_out}' is not a directory."
    )

  config_root = _locate_config_root(local_out)
  target_technology_dir.mkdir(parents=True, exist_ok=True)
  staging = pathlib.Path(
      tempfile.mkdtemp(prefix=f".{namespace}.new-", dir=target_technology_dir)
  )
  try:
    count = _stage_mapping_yamls(config_root, staging, local_out)
    if dump is not None:
      missing = snowflake_source.find_missing_tables(dump, staging)
      if missing:
        collisions = snowflake_source.find_path_collisions(
            snowflake_source.list_source_tables(dump)
        )
        collision_note = "".join(
            f"; {', '.join(fqns)} all map to '{path}'"
            for path, fqns in collisions.items()
        )
        raise BqmsError(
            "Snowflake dump tables missing from"
            f" '{target_technology_dir / namespace}' (possible BQMS file name"
            f" collision): {', '.join(missing)}{collision_note}"
        )
  except BaseException:
    shutil.rmtree(staging, ignore_errors=True)
    raise

  snowflake_source.swap_directory(staging, target_technology_dir / namespace)
  return count


def _start_translation_workflow(
    tmp_dir: pathlib.Path,
    run_prefix: str,
    bqms_settings: environments_config.BqmsSettings,
) -> str:
  """Submits `gcloud alpha bq translation translate-metadata --async`."""
  translate_cmd = [
      "gcloud",
      "alpha",
      "bq",
      "translation",
      "translate-metadata",
      "--source-dialect=snowflake",
      "--target-dialect=bigquery",
      f"--location={bqms_settings.location}",
      f"--project={bqms_settings.project}",
      f"--source-local-dirs={tmp_dir}={run_prefix}/in/",
      f"--target-gcs-path={run_prefix}/out/",
      "--async",
      "--format=json",
  ]
  start_res = subprocess.run(
      translate_cmd, capture_output=True, text=True, check=False
  )
  if start_res.returncode != 0:
    raise BqmsError(
        "gcloud translate-metadata failed: "
        f"{start_res.stderr.strip() or start_res.stdout.strip()}"
    )
  return _extract_workflow_id(start_res.stdout)


def _wait_for_workflow(
    workflow_id: str,
    *,
    bqms_settings: environments_config.BqmsSettings,
    poll_interval_sec: float,
    timeout_sec: float,
) -> None:
  """Polls `gcloud alpha bq translation describe` until completion."""
  deadline = time.monotonic() + timeout_sec
  while True:
    desc_cmd = [
        "gcloud",
        "alpha",
        "bq",
        "translation",
        "describe",
        workflow_id,
        f"--location={bqms_settings.location}",
        f"--project={bqms_settings.project}",
        "--format=json",
    ]
    desc_res = subprocess.run(
        desc_cmd, capture_output=True, text=True, check=False
    )
    if desc_res.returncode != 0:
      raise BqmsError(
          f"gcloud translation describe failed for '{workflow_id}': "
          f"{desc_res.stderr.strip()}"
      )
    try:
      desc_payload = json.loads(desc_res.stdout)
    except json.JSONDecodeError as e:
      raise BqmsError(
          f"Invalid JSON from gcloud translation describe: {e}"
      ) from e
    state = str(desc_payload.get("state") or "").upper()
    if state in ("SUCCEEDED", "COMPLETED"):
      return
    if state in ("FAILED", "CANCELLED", "CANCELED"):
      raise BqmsError(
          f"BQMS workflow '{workflow_id}' ended in state {state}: "
          f"{desc_payload}"
      )
    if time.monotonic() >= deadline:
      raise BqmsError(
          f"Timed out waiting for BQMS workflow '{workflow_id}' (last state:"
          f" {state})."
      )
    time.sleep(poll_interval_sec)


def run_bqms_translation(
    *,
    dump: str | pathlib.Path,
    namespace: str,
    target_technology_dir: pathlib.Path,
    bqms_settings: environments_config.BqmsSettings,
    config_dir: pathlib.Path | None = None,
    config_file: pathlib.Path | None = None,
    poll_interval_sec: float = 2.0,
    timeout_sec: float = 600.0,
) -> int:
  """Executes the 5-step BQMS Snowflake metadata translation workflow.

  Inputs are uploaded to and outputs written under a fresh
  `<gcsBasePath>/tablemap/snowflake/<namespace>/<UTC timestamp>/{in,out}/`
  prefix. These objects are not deleted after the mappings are imported (they
  are the audit trail of the BQMS run); configure an Object Lifecycle
  Management delete rule (e.g. 30 days) on the `gcsBasePath` bucket to expire
  them. The dump is staged locally once and the same staged zip is used for the
  post-import missing-table check, so a `gs://` dump is downloaded only once.

  Args:
    dump: Path or `gs://` URI of a Snowflake dumper zip or extracted directory.
    namespace: Target Snowflake namespace (`<org>-<account>`).
    target_technology_dir: `<mappings-dir>/snowflake`.
    bqms_settings: Resolved GCP project, location, and GCS base path.
    config_dir: Optional directory containing `snowflake/[<ns>/]*.config.yaml`.
    config_file: Optional single config file override.
    poll_interval_sec: Seconds between `translation describe` polls.
    timeout_sec: Maximum seconds to wait for the BQMS job to complete.

  Returns:
    Number of `.yaml` mapping files written to `<target_technology_dir>/<ns>`.

  Raises:
    BqmsError: If the BQMS job fails, times out, or logs a ConfigurationError.
  """
  utc_ts = datetime.datetime.now(datetime.timezone.utc).strftime(
      "%Y%m%dT%H%M%SZ"
  )
  base_gcs = bqms_settings.gcs_base_path.rstrip("/")
  run_prefix = f"{base_gcs}/tablemap/snowflake/{namespace}/{utc_ts}"

  with tempfile.TemporaryDirectory() as tmp_dir_str:
    tmp_dir = pathlib.Path(tmp_dir_str)
    staged_dump = stage_input_dir(
        tmp_dir,
        dump=dump,
        namespace=namespace,
        config_dir=config_dir,
        config_file=config_file,
    )[0]
    workflow_id = _start_translation_workflow(
        tmp_dir, run_prefix, bqms_settings
    )
    _wait_for_workflow(
        workflow_id,
        bqms_settings=bqms_settings,
        poll_interval_sec=poll_interval_sec,
        timeout_sec=timeout_sec,
    )
    _check_translation_report(f"{run_prefix}/out/report/translation_report.csv")
    return copy_bqms_output(
        f"{run_prefix}/out",
        target_technology_dir=target_technology_dir,
        namespace=namespace,
        dump=staged_dump,
    )
