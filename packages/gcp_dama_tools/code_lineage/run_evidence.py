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

"""Stage S3, run evidence: runtime table and path lineage from a dump.

For each workspace with a `local_dir`, reads the dumper's
`system_table_lineage.jsonl` and `workspace-objects.json` beside it and records
each row as level-B `RUN_OBSERVED` `READS` (source) and `WRITES` (target) from
the code unit that ran it: for a job row, the job's only task path running its
notebook (else a synthetic job path to the notebook or `/__runtime__/job_<id>`);
otherwise its notebook, DLT pipeline, saved query, or
`/__runtime__/unattributed`. `table_projection` pairs a flow's reads and writes
by position, so a row with a target sits before every static position (cell
`-line`) and pairs only with its own source, and a read-only row sits after
them all (`_LAST_CELL`), never feeding a static write.

A workspace whose files and attribution inputs (task paths, exported units,
metastore keys) are unchanged since its last ingestion, with all of that
evidence still active, is skipped. When the dumper removed the JSONL (its
latest dump has no trusted runtime lineage), prior S3 evidence is retired.
"""

import collections
from collections.abc import Mapping
import hashlib
import itertools
import json
import logging
import pathlib

from . import binding
from . import config
from . import ids
from . import json_values
from . import model
from . import pipeline
from . import skeleton_loader
from . import store

EXTRACTOR_VERSION = "2"
_S3 = model.StageName.S3_RUN_EVIDENCE
SYSTEM_TABLE_LINEAGE_FILE = "system_table_lineage.jsonl"
WORKSPACE_OBJECTS_FILE = "workspace-objects.json"
_ABSENT_HASH = "absent:0"  # The completion of a workspace without the JSONL.
_LAST_CELL = 2**31 - 1  # The largest INTEGER `evidence.cell`.
_SOURCES_SQL = (
    "SELECT src_id, status = 'active' FROM evidence"
    " WHERE stage = ? AND starts_with(src_id, ?)"
)
# A workspace's `job → task → ... → unit` paths whose live task still runs its
# root unit.
_TASK_PATHS_SQL = """
SELECT DISTINCT p.entry_id, p.steps[-1], p.path_id FROM invocation_path p
JOIN node t ON t.id = p.steps[2]
JOIN evidence e ON e.src_id = t.id AND e.dst_id = p.steps[3]
WHERE t.workspace_id = ? AND len(p.steps) >= 3
  AND e.edge_kind = 'RUNS' AND e.status = 'active'
  AND coalesce(json_extract_string(t.attrs, '$.deleted'), '') <> 'true'
ORDER BY p.path_id
"""


class RunEvidenceStage:
  """Stage S3: writes run-observed `READS`/`WRITES` per dumped workspace."""

  @property
  def name(self) -> model.StageName:
    """The stage this class implements."""
    return _S3

  @property
  def extractor_version(self) -> str:
    """The version recorded with each run."""
    return EXTRACTOR_VERSION

  def run(self, context: pipeline.StageContext) -> dict[str, int]:
    """Ingests each workspace's runtime lineage; see the module docstring.

    Args:
      context: The run's store, config and completed workspaces.

    Returns:
      `run_workspaces` ingested and `run_evidence` rows written.

    Raises:
      ValueError: If the config sets an S3 option, or a dump file is malformed;
        the message names the file and line.
    """
    if context.options:
      unknown = ", ".join(sorted(context.options))
      raise ValueError(f"Unknown S3 option(s): {unknown}")
    graph = context.store
    previous = graph.latest_completed_units(_S3)
    counts = collections.Counter(run_workspaces=0, run_evidence=0)
    for workspace in context.config.workspaces:
      if workspace.local_dir is None:
        continue
      jsonl_path = workspace.local_dir.parent / SYSTEM_TABLE_LINEAGE_FILE
      objects_path = workspace.local_dir.parent / WORKSPACE_OBJECTS_FILE
      unit_id = ids.workspace(workspace.id)
      if context.is_completed(unit_id):
        continue
      sources = graph.connection.execute(
          _SOURCES_SQL, [_S3.value, f"{unit_id}/"]
      ).fetchall()
      if not jsonl_path.is_file():
        context.logger.info("No %s; S3 retires its evidence", jsonl_path)
        if unit_id in previous and previous[unit_id][0] != _ABSENT_HASH:
          graph.mark_evidence_stale(
              {src for src, _ in sources}, stages=[_S3], match_dst=False
          )
          context.write_batch([model.CompletedUnit(unit_id, _ABSENT_HASH)])
        continue
      raw = jsonl_path.read_bytes()
      objects = objects_path.read_bytes() if objects_path.is_file() else b""
      ingest = _Ingest(
          graph,
          workspace,
          _object_paths(objects, objects_path),
          context.logger,
      )
      digest = hashlib.sha256(
          b"\0".join([raw, objects, ingest.attribution_inputs()])
      ).hexdigest()
      active = sum(is_active for _, is_active in sources)
      if previous.get(unit_id) == (f"{digest}:{active}", EXTRACTOR_VERSION):
        continue
      ingest.read(raw, jsonl_path)
      graph.mark_evidence_stale(
          {src for src, _ in sources}, stages=[_S3], match_dst=False
      )
      written = len({ids.evidence_id(row) for row in ingest.evidence})
      context.write_batch(
          [model.CompletedUnit(unit_id, f"{digest}:{written}")],
          nodes=ingest.nodes.values(),
          evidence=ingest.evidence,
          paths=ingest.paths.values(),
      )
      counts.update(run_workspaces=1, run_evidence=written)
    return dict(counts)


def _object_paths(raw: bytes, path: pathlib.Path) -> dict[str, str]:
  """Returns the path of each object ID of `workspace-objects.json` `raw`."""
  try:
    regions = json.loads(raw) if raw else {}
  except ValueError as e:
    raise ValueError(f"{path}: invalid JSON: {e}") from e
  paths: dict[str, str] = {}
  for workspaces in json_values.as_mapping(regions).values():
    for objects in json_values.as_mapping(workspaces).values():
      for object_id, entry in json_values.as_mapping(objects).items():
        if text := json_values.as_text(
            json_values.as_mapping(entry).get("path")
        ):
          paths[str(object_id)] = text
  return paths


class _Ingest:
  """Turns one workspace's JSONL rows into nodes, evidence and paths."""

  def __init__(
      self,
      graph: store.GraphStore,
      workspace: config.WorkspaceConfig,
      object_paths: Mapping[str, str],
      logger: logging.Logger,
  ) -> None:
    self._ws = workspace.id
    self._uc_key = workspace.uc_metastore_key
    self._key = workspace.metastore_key or ids.metastore_builtin(workspace.id)
    self._object_paths = object_paths
    self._logger = logger
    self._by_stem = skeleton_loader.exported_units_by_stem(graph, self._ws)
    candidates = itertools.chain.from_iterable(self._by_stem.values())
    self._code_units = {c.node_id for c in candidates}
    self._task_paths: dict[str, list[tuple[str, str]]] = (
        collections.defaultdict(list)
    )
    for job, unit, path_id in graph.connection.execute(
        _TASK_PATHS_SQL, [self._ws]
    ).fetchall():
      self._task_paths[job].append((unit, path_id))
    self.nodes: dict[str, model.Node] = {}
    self.evidence: list[model.Evidence] = []
    self.paths: dict[str, model.InvocationPath] = {}

  def attribution_inputs(self) -> bytes:
    """Returns the graph and config state that attribution depends on."""
    units = sorted(self._code_units)
    state = [self._key, self._uc_key, units, self._task_paths]
    return json.dumps(state, sort_keys=True).encode()

  def read(self, raw: bytes, path: pathlib.Path) -> None:
    """Records every row of the JSONL `raw`, read from `path`."""
    try:
      lines = raw.decode("utf-8").splitlines()
    except UnicodeDecodeError as e:
      raise ValueError(f"{path}: not UTF-8: {e}") from e
    for line_number, line in enumerate(lines, start=1):
      if not line.strip():
        continue
      try:
        row = json.loads(line)
        if not isinstance(row, dict):
          raise ValueError(f"expected a JSON object, got {type(row).__name__}")
        unit_id, path_id = self._attribution(row)
      except ValueError as e:
        raise ValueError(f"{path}:{line_number}: {e}") from e
      source = self._dataset(row, "source", path, line_number)
      target = self._dataset(row, "target", path, line_number)
      for edge_kind, dataset_id in (
          (model.EdgeKind.READS, source),
          (model.EdgeKind.WRITES, target),
      ):
        if dataset_id is not None:
          self.evidence.append(
              model.Evidence(
                  edge_kind=edge_kind,
                  src_id=unit_id,
                  dst_id=dataset_id,
                  kind=model.EvidenceKind.RUN_OBSERVED,
                  level=model.Level.B,
                  stage=_S3,
                  extractor_version=EXTRACTOR_VERSION,
                  path_id=path_id,
                  file=SYSTEM_TABLE_LINEAGE_FILE,
                  cell=-line_number if target is not None else _LAST_CELL,
                  line=line_number,
                  payload=row,
              )
          )

  def _dataset(
      self,
      row: Mapping[str, object],
      side: str,
      path: pathlib.Path,
      line_number: int,
  ) -> str | None:
    """Writes and returns the Dataset of one endpoint; a table wins a path."""
    table = json_values.as_text(row.get(f"{side}_table_full_name"))
    name = table or json_values.as_text(row.get(f"{side}_path"))
    if name is None:
      return None
    try:
      node = binding.dataset_node(
          name,
          is_path=table is None,
          stage=_S3,
          current_catalog=None,
          current_database=None,
          metastore_key=self._key,
          uc_metastore_key=self._uc_key,
      )
    except ValueError as e:
      self._logger.warning(
          "%s:%d: skipping invalid %s dataset %r: %s",
          path,
          line_number,
          side,
          name,
          e,
      )
      return None
    self.nodes[node.id] = node
    return node.id

  def _attribution(self, row: Mapping[str, object]) -> tuple[str, str | None]:
    """Returns the code unit that ran a row and its invocation path, if any."""
    notebook = self._notebook_unit(json_values.as_text(row.get("notebook_id")))
    if job_id := json_values.as_text(row.get("job_id")):
      job = ids.job(self._ws, job_id)
      matches = [
          (unit, path_id)
          for unit, path_id in self._task_paths.get(job, [])
          if notebook in (None, unit)
      ]
      if len(matches) == 1:
        return matches[0]
      steps = (job, notebook or self._runtime_unit(f"job_{job_id}"))
      path_id = ids.invocation_path_id(job, steps)
      self.paths[path_id] = model.InvocationPath(path_id, job, steps, self._key)
      return steps[1], path_id
    if notebook is not None:
      return notebook, None
    if pipeline_id := json_values.as_text(row.get("pipeline_id")):
      return self._entry_flow(
          ids.dlt_pipeline(self._ws, pipeline_id), "pipeline"
      )
    if query_id := json_values.as_text(row.get("sql_query_id")):
      return self._entry_flow(ids.query(self._ws, query_id), "query")
    return self._runtime_unit("unattributed"), None

  def _entry_flow(self, unit_id: str, source: str) -> tuple[str, str]:
    """Writes a pipeline or query node and its single-step invocation path."""
    self.nodes[unit_id] = model.Node(
        unit_id,
        model.NodeKind.CODE_UNIT,
        _S3,
        workspace_id=self._ws,
        attrs={"source": source},
    )
    steps = (unit_id,)
    path_id = ids.invocation_path_id(unit_id, steps)
    self.paths[path_id] = model.InvocationPath(
        path_id, unit_id, steps, self._key
    )
    return unit_id, path_id

  def _notebook_unit(self, notebook_id: str | None) -> str | None:
    """Returns the code unit of a notebook ID, by exact path or stem."""
    if (path := self._object_paths.get(notebook_id or "")) is None:
      return None
    path = ids.normalize_workspace_path(path)
    unit = ids.code_unit(self._ws, path)
    if unit in self._code_units:
      return unit
    by_stem = skeleton_loader.resolve_by_stem(
        self._by_stem, path, suffix_fallback=True
    )
    if by_stem is not None:
      return by_stem
    self.nodes[unit] = model.Node(
        unit,
        model.NodeKind.CODE_UNIT,
        _S3,
        workspace_id=self._ws,
        attrs={"path": path},
    )
    return unit

  def _runtime_unit(self, name: str) -> str:
    """Writes and returns the synthetic code unit `/__runtime__/<name>`."""
    unit = ids.code_unit(self._ws, f"/__runtime__/{name}")
    self.nodes[unit] = model.Node(
        unit,
        model.NodeKind.CODE_UNIT,
        _S3,
        workspace_id=self._ws,
        name=name,
        attrs={"source": "runtime"},
    )
    return unit
