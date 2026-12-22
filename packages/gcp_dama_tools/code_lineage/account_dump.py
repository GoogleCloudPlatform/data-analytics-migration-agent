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

"""Builds code lineage for a `dbx-dump` account dump.

`load_account_config` writes `<account_dir>/lineage/lineage.yaml` for each
dumped workspace (`<region>/workspaces/<ws>/` with `dumper-metadata.json` and
`code/`): read offline with key `builtin:<id>` and, when its `linkedCatalogs`
names a Unity Catalog metastore, `uc:<metastore_id>`. After a run,
`sync_jobs_lineage` rewrites each workspace's `jobs_lineage.json` (table name
to the IDs of the jobs whose paths read or write it) from the merged graph.
`ensure_account_lineage` does all three, incrementally. An ADF extractor dump
beside `databricks-account.json` (`adf_dump/`, `adf_dump.zip` or one
`adf_export_*.zip`) becomes the config's `adf_dump`.
"""

import collections
from collections.abc import Iterable, Iterator, Mapping
import contextlib
import dataclasses
import hashlib
import json
import logging
import os
import pathlib
import sys

import duckdb

from . import adf_dump
from . import config
from . import dataset_matching
from . import ids
from . import json_values
from . import model
from . import outputs
from . import pipeline
from . import stage_registry
from . import store

if sys.platform == "win32":
  import msvcrt  # pylint: disable=g-import-not-at-top

  def _lock_fd(fd: int) -> None:
    os.lseek(fd, 0, os.SEEK_SET)
    msvcrt.locking(fd, msvcrt.LK_LOCK, 1)

  def _unlock_fd(fd: int) -> None:
    os.lseek(fd, 0, os.SEEK_SET)
    msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)

else:
  import fcntl  # pylint: disable=g-import-not-at-top

  def _lock_fd(fd: int) -> None:
    fcntl.flock(fd, fcntl.LOCK_EX)

  def _unlock_fd(fd: int) -> None:
    fcntl.flock(fd, fcntl.LOCK_UN)


_LOGGER = logging.getLogger(__name__)
_DUMP_DIGEST_FILE_NAME = ".dump_digest"
_DIGEST_CHUNK_BYTES = 1 << 20  # Dump files are hashed in chunks of 1 MiB.
_PRE_TABLE_STAGES = frozenset(
    {model.StageName.S0_SKELETON, model.StageName.S1_STATIC_PARSE}
)
# Tables (not paths) that active evidence on a live job's paths reads or writes.
_JOB_TABLES_SQL = """
SELECT DISTINCT p.entry_id, d.name FROM evidence e
JOIN invocation_path p ON p.path_id = e.path_id
JOIN node j ON j.id = p.entry_id JOIN node d ON d.id = e.dst_id
WHERE e.status = 'active' AND e.edge_kind IN ('READS', 'WRITES')
  AND j.kind = 'job' AND d.kind = 'dataset' AND NOT starts_with(d.id, 'path:')
  AND coalesce(json_extract_string(j.attrs, '$.deleted'), '') <> 'true'
"""
_LIVE_JOBS_SQL = """
SELECT id FROM node WHERE kind = 'job'
  AND coalesce(json_extract_string(attrs, '$.deleted'), '') <> 'true'
"""


def has_table_lineage_stage(summary: pipeline.PipelineSummary) -> bool:
  """Returns whether S2 or a later table-lineage stage finished in `summary`."""
  return any(o.stage not in _PRE_TABLE_STAGES for o in summary.outcomes)


def config_path(account_file: pathlib.Path) -> pathlib.Path:
  """Returns the lineage config that `load_account_config` writes."""
  return account_file.parent / "lineage" / "lineage.yaml"


def load_account_config(account_file: pathlib.Path) -> config.LineageConfig:
  """Writes and returns the lineage config of an account dump.

  Args:
    account_file: The dump's `databricks-account.json`.

  Returns:
    The config, with `<account_dir>/lineage/` as its output directory.

  Raises:
    config.Error: If a dump file cannot be read or is malformed, no workspace
      has a `code/` folder, or more than one ADF dump is beside `account_file`.
  """
  raw_config, lineage_config = _parse_account_config(account_file)
  _write_account_config(account_file, raw_config)
  return lineage_config


def _parse_account_config(
    account_file: pathlib.Path,
) -> tuple[dict[str, object], config.LineageConfig]:
  """Parses the lineage config of an account dump without writing to disk."""
  lineage_dir = config_path(account_file).parent
  root = account_file.parent
  account = json_values.as_mapping(_read_json(account_file))
  workspaces: list[dict[str, str | None]] = []
  for region, region_entry in sorted(account.items()):
    listed = json_values.as_mapping(
        json_values.as_mapping(region_entry).get("workspaces")
    )
    ws_root = account_file.parent / region / "workspaces"
    for metadata_path in sorted(ws_root.glob("*/dumper-metadata.json")):
      code_dir = metadata_path.parent / "code"
      _refuse_outside(root, metadata_path, code_dir)
      metadata = json_values.as_mapping(_read_json(metadata_path))
      ws_id = json_values.as_text(metadata.get("id"))
      if metadata.get("kind") != "workspace" or ws_id is None:
        raise config.Error(f"{metadata_path}: not a workspace with an id")
      if not code_dir.is_dir():
        _LOGGER.warning("Skipping %s: no code folder", metadata_path.parent)
        continue
      name = json_values.as_text(metadata.get("name")) or code_dir.parent.name
      if name not in listed:
        _LOGGER.warning(
            "Skipping %s: %s is not in databricks-account.json",
            metadata_path.parent,
            name,
        )
        continue
      info = json_values.as_mapping(listed[name])
      metastores = sorted(json_values.as_mapping(info.get("linkedCatalogs")))
      if len(metastores) > 1:
        _LOGGER.warning("%s links %s; using the first", name, metastores)
      try:
        uc_key = ids.metastore_uc(metastores[0]) if metastores else None
      except ValueError as e:  # A blank metastore ID.
        raise config.Error(f"{account_file}: {name}: {e}") from e
      workspaces.append({
          "id": ws_id,
          "host": json_values.as_text(metadata.get("host")) or name,
          "local_dir": os.path.relpath(code_dir, lineage_dir),
          "metastore_key": ids.metastore_builtin(ws_id),
          "uc_metastore_key": uc_key,  # None counts as omitted.
      })
  if not workspaces:
    raise config.Error(
        f"No dumped workspace with code in {account_file.parent}"
    )
  raw_config: dict[str, object] = {"output_dir": ".", "workspaces": workspaces}
  adf_dumps = [
      path
      for path in (root / "adf_dump", root / "adf_dump.zip")
      if path.exists()
  ] + sorted(root.glob("adf_export_*.zip"))
  _refuse_outside(root, *adf_dumps)
  if len(adf_dumps) > 1:
    raise config.Error(
        f"More than one ADF dump beside {account_file}:"
        f" {', '.join(path.name for path in adf_dumps)}"
    )
  if adf_dumps:
    raw_config["adf_dump"] = os.path.relpath(adf_dumps[0], lineage_dir)
  return raw_config, config.parse_config(raw_config, lineage_dir)


def _refuse_outside(root: pathlib.Path, *paths: pathlib.Path) -> None:
  """Raises `config.Error` if a discovered dump path resolves outside `root`."""
  for path in paths:
    try:
      inside = path.resolve().is_relative_to(root.resolve())
    except (OSError, RuntimeError) as e:  # RuntimeError: a loop before 3.13.
      raise config.Error(f"Cannot resolve {path}: {e}") from e
    if not inside:
      raise config.Error(
          f"{path} links outside {root}; account dump links are not followed"
      )


def _write_account_config(
    account_file: pathlib.Path, raw_config: Mapping[str, object]
) -> None:
  """Writes `<account_dir>/lineage/lineage.yaml`."""
  path = config_path(account_file)
  try:
    path.parent.mkdir(exist_ok=True)
    _write_json(path, raw_config)  # JSON is valid YAML.
  except OSError as e:
    raise config.Error(f"Cannot write {path}: {e}") from e


def sync_jobs_lineage(
    lineage_config: config.LineageConfig,
) -> list[pathlib.Path]:
  """Rewrites each workspace's `jobs_lineage.json` from the graph store.

  A 2-part (Hive Metastore) table is named `hive_metastore.<db>.<t>`, as
  `system.access.table_lineage` names it; storage paths are left out.

  Args:
    lineage_config: The config from `load_account_config`, after a run.

  Returns:
    The files written, in workspace order.
  """
  with store.GraphStore(
      lineage_config.db_path, lineage_config.snapshot_root
  ) as graph:
    rows = graph.connection.execute(_JOB_TABLES_SQL).fetchall()
    live_rows = graph.connection.execute(_LIVE_JOBS_SQL).fetchall()
  live_jobs: collections.defaultdict[str, set[str]] = collections.defaultdict(
      set
  )
  for (node_id,) in live_rows:
    ws_part, _, job_id = node_id.partition("/job:")
    live_jobs[ws_part.removeprefix("ws:")].add(job_id)
  tables: collections.defaultdict[str, dict[str, set[str]]] = (
      collections.defaultdict(lambda: collections.defaultdict(set))
  )
  for entry_id, name in rows:
    workspace_part, _, job_id = entry_id.partition("/job:")  # ws:<ws>/job:<id>
    if len(ids.split_identifier(name)) == 2:
      name = f"hive_metastore.{name}"
    tables[workspace_part.removeprefix("ws:")][name].add(job_id)
  written: list[pathlib.Path] = []
  for workspace in lineage_config.workspaces:
    if workspace.local_dir is not None:
      ws_dir = workspace.local_dir.parent
      path = ws_dir / "jobs_lineage.json"
      jobs = tables[workspace.id]
      if not (ws_dir / "system_table_lineage.jsonl").is_file():
        _merge_live_jobs_lineage(path, jobs, live_jobs[workspace.id])
      _write_json(
          path,
          {name: sorted(jobs[name]) for name in sorted(jobs) if jobs[name]},
      )
      written.append(path)
  return written


def _merge_live_jobs_lineage(
    path: pathlib.Path,
    jobs: dict[str, set[str]],
    live_job_ids: set[str],
) -> None:
  """Merges existing `jobs_lineage.json` entries whose jobs are still live."""
  if not path.is_file() or not live_job_ids:
    return
  existing = json_values.as_mapping(_read_json(path))
  for table_name, raw_ids in existing.items():
    if isinstance(table_name, str) and isinstance(raw_ids, list):
      kept = {jid for jid in raw_ids if jid in live_job_ids}
      if kept:
        jobs[table_name].update(kept)


@dataclasses.dataclass(frozen=True)
class AccountLineage:
  """The result of `ensure_account_lineage`."""

  lineage_config: config.LineageConfig
  summary: pipeline.PipelineSummary
  jobs_lineage_files: list[pathlib.Path]

  def lineage_graph(self) -> Mapping[str, object]:
    """Returns the `lineage_graph.json` of the last stage that ran.

    Raises:
      config.Error: If a stage failed or none ran, or the file is unreadable.
    """
    if self.summary.failed_stage is not None:
      raise config.Error(
          f"Lineage stage {self.summary.failed_stage.value} failed:"
          f" {self.summary.error}"
      )
    if not self.summary.outcomes:
      raise config.Error("No lineage stage ran")
    stage = self.summary.outcomes[-1].stage.value
    report_dir = self.lineage_config.output_dir / outputs.REPORTS_DIR_NAME
    return json_values.as_mapping(
        _read_json(report_dir / stage / outputs.LINEAGE_GRAPH_FILE_NAME)
    )


def ensure_account_lineage(
    account_file: pathlib.Path,
    *,
    only: model.StageName | None = None,
    start: model.StageName | None = None,
    resume: bool = False,
) -> AccountLineage:
  """Builds or refreshes `<account_dir>/lineage/` and its `jobs_lineage.json`.

  Each stage skips the units whose inputs did not change, so a rerun is cheap.
  `jobs_lineage.json` is synced only when no stage failed. Concurrent calls
  for one account wait for each other on `<account_dir>/lineage/.lock`, since
  the store takes one writer and the outputs are rewritten in place.

  Args:
    account_file: The dump's `databricks-account.json`.
    only: Run only this stage.
    start: Run this stage and every later one.
    resume: Continue the first selected stage whose latest run is unfinished.

  Returns:
    The config, the run summary and the synced `jobs_lineage.json` files.

  Raises:
    config.Error: If the dump is malformed, or the stage selection, the store
      or the output directory cannot be used.
  """
  with _account_lock(account_file):
    raw_config, lineage_config = _parse_account_config(account_file)
    _write_account_config(account_file, raw_config)
    return _run_unlocked(
        account_file,
        lineage_config,
        stage_registry.registered_stages(),
        only=only,
        start=start,
        resume=resume,
    )


def load_or_ensure_lineage_graph(
    account_file: pathlib.Path,
) -> Mapping[str, object]:
  """Returns the latest `lineage_graph.json`, rebuilding only if inputs changed.

  Reuses `<account_dir>/lineage/reports/<last_stage>/lineage_graph.json` when
  its `.dump_digest` matches the current dump files and stage versions, and the
  store holds no rows of an older ADF dump reader.

  Args:
    account_file: The dump's `databricks-account.json`.

  Raises:
    config.Error: If the dump is malformed or a lineage stage failed.
  """
  with _account_lock(account_file):
    raw_config, lineage_config = _parse_account_config(account_file)
    stages = stage_registry.registered_stages()
    last_stage = list(stages)[-1].value
    graph_path = (
        lineage_config.output_dir
        / outputs.REPORTS_DIR_NAME
        / last_stage
        / outputs.LINEAGE_GRAPH_FILE_NAME
    )
    digest_path = lineage_config.output_dir / _DUMP_DIGEST_FILE_NAME
    if (
        digest_path.is_file()
        and graph_path.is_file()
        and lineage_config.db_path.is_file()
    ):
      digest = _dump_digest(account_file, lineage_config, stages)
      try:
        cached_digest = digest_path.read_text(encoding="utf-8").strip()
      except OSError:
        cached_digest = ""
      if cached_digest == digest and not _holds_older_adf_rows(lineage_config):
        return json_values.as_mapping(_read_json(graph_path))
    _write_account_config(account_file, raw_config)
    return _run_unlocked(account_file, lineage_config, stages).lineage_graph()


def _holds_older_adf_rows(lineage_config: config.LineageConfig) -> bool:
  """Returns whether the store holds rows that only a new S0 run purges."""
  # A `.dump_digest` from before `adf:` units recorded the reader version still
  # matches, so a cached graph must not skip that purge. Read-only, so a cache
  # hit neither writes nor fails while another process reads the store. An
  # unusable store, or one of another schema version, raises `config.Error`.
  db_path = os.fspath(lineage_config.db_path)
  try:
    with duckdb.connect(db_path, read_only=True) as conn:
      versions = conn.execute(
          "SELECT schema_version FROM store_meta"
      ).fetchall()
      if versions != [(store.SCHEMA_VERSION,)]:
        raise config.Error(
            f"{db_path}: schema version {versions}, not"
            f" {store.SCHEMA_VERSION} of this build"
        )
      return store.has_older_adf_rows(conn, adf_dump.READER_VERSION)
  except duckdb.Error as e:
    raise config.Error(f"{db_path}: {e}") from e


def _run_unlocked(
    account_file: pathlib.Path,
    lineage_config: config.LineageConfig,
    stages: Mapping[model.StageName, pipeline.Stage],
    *,
    only: model.StageName | None = None,
    start: model.StageName | None = None,
    resume: bool = False,
) -> AccountLineage:
  """Runs selected stages and updates `jobs_lineage.json` and `.dump_digest`."""
  digest_path = lineage_config.output_dir / _DUMP_DIGEST_FILE_NAME
  try:
    summary = pipeline.run_pipeline(
        lineage_config,
        stages,
        only=only,
        start=start,
        resume=resume,
        coverage_reporter=outputs.reporter(lineage_config),
    )
    synced = (
        sync_jobs_lineage(lineage_config)
        if summary.failed_stage is None and has_table_lineage_stage(summary)
        else []
    )
    if only is None and start is None and summary.failed_stage is None:
      digest = _dump_digest(account_file, lineage_config, stages)
      _write_text(digest_path, f"{digest}\n")
    else:
      digest_path.unlink(missing_ok=True)
  except (ValueError, OSError, duckdb.Error) as e:
    raise config.Error(f"{account_file}: {e}") from e
  return AccountLineage(lineage_config, summary, synced)


@contextlib.contextmanager
def _account_lock(account_file: pathlib.Path) -> Iterator[None]:
  """Holds an exclusive lock on `<account_dir>/lineage/.lock`."""
  lock_path = config_path(account_file).parent / ".lock"
  try:
    lock_path.parent.mkdir(exist_ok=True)
    fd = os.open(lock_path, os.O_RDWR | os.O_CREAT, 0o666)
  except OSError as e:
    raise config.Error(f"Cannot create {lock_path}: {e}") from e
  try:
    try:
      _lock_fd(fd)
    except OSError as e:
      raise config.Error(f"Cannot create {lock_path}: {e}") from e
    try:
      yield
    finally:
      with contextlib.suppress(OSError):
        _unlock_fd(fd)
  finally:
    os.close(fd)


def _dump_digest(
    account_file: pathlib.Path,
    lineage_config: config.LineageConfig,
    stages: Mapping[model.StageName, pipeline.Stage],
) -> str:
  """Returns a SHA-256 digest of all dump files and stage versions."""
  root = account_file.parent
  hasher = hashlib.sha256()
  meta = {
      "schema": store.SCHEMA_VERSION,
      "adf_reader": adf_dump.READER_VERSION,
      "stages": [
          (s.value, impl.extractor_version) for s, impl in stages.items()
      ],
  }
  hasher.update(json.dumps(meta, sort_keys=True).encode("utf-8") + b"\0")

  def add_file(path: pathlib.Path) -> None:
    rel = os.path.relpath(path, root).replace("\\", "/")
    try:  # Streamed: an ADF dump zip can be gigabytes.
      with path.open("rb") as file:
        size = os.fstat(file.fileno()).st_size
        hasher.update(f"F:{rel}\0{size}\0".encode("utf-8"))
        while chunk := file.read(_DIGEST_CHUNK_BYTES):
          hasher.update(chunk)
    except OSError as e:
      raise config.Error(f"Cannot read {path}: {e}") from e

  add_file(account_file)
  for metadata_path in sorted(root.glob("*/workspaces/*/dumper-metadata.json")):
    _refuse_outside(root, metadata_path)  # Unlisted regions too.
    add_file(metadata_path)
    code_flag = int((metadata_path.parent / "code").is_dir())
    rel_ws = os.path.relpath(metadata_path.parent, root).replace("\\", "/")
    hasher.update(f"D:{rel_ws}/code={code_flag}\0".encode("utf-8"))
  for workspace in lineage_config.workspaces:
    if workspace.local_dir is None:
      continue
    ws_dir = workspace.local_dir.parent
    ws_files, links = _workspace_files(root, workspace.local_dir)
    hasher.update(links)
    for ws_file in ws_files:
      add_file(ws_file)
    for extra in (
        "workspace-objects.json",
        "system_table_lineage.jsonl",
        "jobs_lineage.json",
    ):
      extra_path = ws_dir / extra
      if extra_path.is_file():
        add_file(extra_path)
  for export in dataset_matching.find_exports(lineage_config):
    add_file(export.path)
  adf_path = lineage_config.adf_dump
  if adf_path is not None:
    rel_adf = os.path.relpath(adf_path, root).replace("\\", "/")
    try:
      is_dir = adf_path.is_dir()
      adf_files, links = (
          _split_symlinks(root, adf_path.iterdir())
          if is_dir
          else ([adf_path], b"")
      )
    except OSError as e:
      raise config.Error(f"Cannot read {adf_path}: {e}") from e
    hasher.update(f"A:{rel_adf}={int(is_dir)}\0".encode("utf-8") + links)
    for adf_file in adf_files:
      add_file(adf_file)
  return hasher.hexdigest()


def _workspace_files(
    root: pathlib.Path, local_dir: pathlib.Path
) -> tuple[list[pathlib.Path], bytes]:
  """Returns a workspace's `code/`, then `jobs/*.json` files, and link marks."""
  jobs_dir = local_dir.parent / "jobs"
  job_paths: Iterable[pathlib.Path] = ()
  if jobs_dir.is_symlink():
    job_paths = [jobs_dir]  # Marked, never listed.
  elif jobs_dir.is_dir():
    job_paths = jobs_dir.glob("*.json")
  code_files, code_links = _split_symlinks(root, local_dir.rglob("*"))
  job_files, job_links = _split_symlinks(root, job_paths)
  return code_files + job_files, code_links + job_links


def _split_symlinks(
    root: pathlib.Path, paths: Iterable[pathlib.Path]
) -> tuple[list[pathlib.Path], bytes]:
  """Returns the sorted regular files of `paths` and a mark per symlink."""
  # Readers skip symlinks, so one is marked by path only, never looked up.
  files: list[pathlib.Path] = []
  marks: list[str] = []
  for path in sorted(paths):
    if path.is_symlink():
      rel = os.path.relpath(path, root).replace("\\", "/")
      marks.append(f"S:{rel}\0")
    elif path.is_file():
      files.append(path)
  return files, "".join(marks).encode("utf-8")


def _read_json(path: pathlib.Path) -> object:
  """Returns the parsed JSON file `path`."""
  try:
    return json.loads(path.read_text(encoding="utf-8-sig"))
  except (OSError, ValueError) as e:
    raise config.Error(f"Cannot read {path}: {e}") from e


def _write_text(path: pathlib.Path, text: str) -> None:
  """Writes `text` to `path`, atomically."""
  temp_path = path.with_name(f".{path.name}.tmp")
  temp_path.write_text(text, encoding="utf-8")
  os.replace(temp_path, path)


def _write_json(path: pathlib.Path, value: object) -> None:
  """Writes `value` to `path` as indented JSON, atomically."""
  _write_text(path, json.dumps(value, indent=2) + "\n")
