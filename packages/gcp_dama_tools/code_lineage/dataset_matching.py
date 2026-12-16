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

"""Stage S4, dataset matching: storage locations as `LOCATED_AT` evidence.

Loads each workspace's `metadata/tables-raw.jsonl` and each UC metastore's
`<region>/metastores/<id>/metadata/tables-raw.jsonl` through `metastore_export`
(`inventory` evidence), and turns the `LOCATION` of each `CREATE TABLE` that S2
bound into `literal` evidence from the written table to its path (source
`ddl`). A `dbutils.fs.mount` call in a workspace's code (an S1 `mount` Param)
gives `literal` evidence from each DBFS path under its mount point that the
workspace uses to the mounted URI (source `mount`). All are one completed unit,
`metastore_exports`: when the exports, their keys, the code locations or the
active S4 evidence change, all S4 evidence is retired and written again. Then
each table template that S2 left unresolved gets a `candidates` attr from
`dataset_candidates`, recomputed when their inputs change (unit
`template_candidates`).
"""

import collections
from collections.abc import Iterable, Mapping, Sequence
import dataclasses
import hashlib
import json
import pathlib
import types

from . import binding
from . import config
from . import dataset_aliases
from . import dataset_candidates
from . import ids
from . import metastore_export
from . import model
from . import pipeline
from . import python_values
from . import store

EXTRACTOR_VERSION = "6"
_S4 = model.StageName.S4_DATASET_MATCHING
_UNIT_ID = "metastore_exports"
# The completed unit of the template candidates; its hash covers their inputs.
CANDIDATES_UNIT = "template_candidates"
CODE_LOCATED_AT = "code_located_at"
CODE_LOCATIONS_UNRESOLVED = "code_locations_unresolved"
CODE_LOCATIONS_CONFLICTING = "code_locations_conflicting"
MOUNT_LOCATED_AT = "mount_located_at"
MOUNTS_UNRESOLVED = "mounts_unresolved"
MOUNTS_CONFLICTING = "mounts_conflicting"
TEMPLATES_WITH_CANDIDATES = "templates_with_candidates"
# The candidates of each match, e.g. `candidates_fuzzy`.
CANDIDATE_COUNTS = types.MappingProxyType(
    {match: f"candidates_{match}" for match in dataset_candidates.Match}
)
COUNT_KEYS = (
    *metastore_export.COUNT_KEYS,
    CODE_LOCATED_AT,
    CODE_LOCATIONS_UNRESOLVED,
    CODE_LOCATIONS_CONFLICTING,
    MOUNT_LOCATED_AT,
    MOUNTS_UNRESOLVED,
    MOUNTS_CONFLICTING,
    TEMPLATES_WITH_CANDIDATES,
    *CANDIDATE_COUNTS.values(),
)
_DDL_SOURCE = "ddl"
_MOUNT_SOURCE = "mount"
_ACTIVE_S4_SQL = (
    "SELECT src_id FROM evidence"
    " WHERE stage = ? AND kind IN (?, ?) AND status = 'active'"
)
# S2 `WRITES` of a `CREATE TABLE ... LOCATION`: the location S2 filled, else
# (S2 evidence from before locations were filled) the Template's pattern. Only
# level A: a location filled from ADF run values (level B) neither adds a
# `LOCATED_AT` nor conflicts with one from the definitions.
_CODE_LOCATIONS_SQL = f"""
    SELECT e.src_id, e.dst_id, e.file, e.cell, e.line,
      e.payload->>'template_id',
      json_exists(e.payload, '$.location'), e.payload->>'location',
      t.attrs->>'location'
    FROM evidence e LEFT JOIN node t ON t.id = (e.payload->>'template_id')
    WHERE e.stage = '{model.StageName.S2_STATIC_BINDING.value}'
      AND e.edge_kind = '{model.EdgeKind.WRITES.value}'
      AND e.status = '{model.EvidenceStatus.ACTIVE.value}'
      AND e.level = '{model.Level.A.value}'
      AND (json_exists(e.payload, '$.location') OR (t.attrs->>'location') <> '')
    ORDER BY e.evidence_id
"""
# S1 `mount` Params: the unit, mount point and sources of each.
_MOUNTS_SQL = f"""
    SELECT e.src_id, e.dst_id, e.payload->>'key', e.file, e.cell, e.line,
      CAST(n.attrs->'values' AS VARCHAR)
    FROM evidence e JOIN node n ON n.id = e.dst_id
    WHERE e.stage = '{model.StageName.S1_STATIC_PARSE.value}'
      AND e.edge_kind = '{model.EdgeKind.DEFINES.value}'
      AND e.status = '{model.EvidenceStatus.ACTIVE.value}'
      AND (e.payload->>'source') = '{python_values.ParamSource.MOUNT.value}'
    ORDER BY e.dst_id
"""
_STORED_CANDIDATES_SQL = f"""
    SELECT id, CAST(attrs->'candidates' AS VARCHAR) FROM node
    WHERE kind = '{model.NodeKind.TEMPLATE.value}'
      AND json_exists(attrs, '$.candidates')
"""


@dataclasses.dataclass(frozen=True, kw_only=True)
class MetastoreExport:
  """A `tables-raw.jsonl` export and the keys its table names resolve against.

  Attributes:
    path: The export file.
    file: Its name in evidence, relative to the workspace or dump region.
    workspace_id: The workspace it belongs to; None for a UC metastore's.
    metastore_key: The key of its 2-part names.
    uc_metastore_key: The key of its 3-part names, if any.
  """

  path: pathlib.Path
  file: str
  workspace_id: str | None
  metastore_key: str
  uc_metastore_key: str | None


def find_exports(
    lineage_config: config.LineageConfig,
) -> list[MetastoreExport]:
  """Returns the workspace and UC metastore exports present for a config."""
  exports: list[MetastoreExport] = []
  uc_dirs: dict[str, pathlib.Path] = {}
  for workspace in lineage_config.workspaces:
    if workspace.local_dir is None:
      continue
    path = workspace.local_dir.parent / metastore_export.TABLES_FILE
    key = workspace.metastore_key or ids.metastore_builtin(workspace.id)
    if path.is_file():
      exports.append(
          MetastoreExport(
              path=path,
              file=metastore_export.TABLES_FILE,
              workspace_id=workspace.id,
              metastore_key=key,
              uc_metastore_key=workspace.uc_metastore_key,
          )
      )
    if uc_key := workspace.uc_metastore_key:
      uc_dirs.setdefault(uc_key, workspace.local_dir.parent.parent.parent)
  for uc_key, region_dir in sorted(uc_dirs.items()):
    ms_id = uc_key.removeprefix("uc:")
    file = f"metastores/{ms_id}/{metastore_export.TABLES_FILE}"
    if (region_dir / file).is_file():
      exports.append(
          MetastoreExport(
              path=region_dir / file,
              file=file,
              workspace_id=None,
              metastore_key=uc_key,
              uc_metastore_key=uc_key,
          )
      )
  return exports


def _code_locations(
    graph: store.GraphStore,
    exports: Iterable[
        tuple[MetastoreExport, Iterable[metastore_export.TableRecord]]
    ],
) -> tuple[list[model.Node], list[model.Evidence], collections.Counter[str]]:
  """Returns `LOCATED_AT` from tables that code creates at a `LOCATION`.

  Args:
    graph: The store whose active S2 `WRITES` evidence is read.
    exports: The exports and their records; a live export location takes
      precedence over a disagreeing DDL `LOCATION` for the same table.

  Returns:
    The `path:` Datasets, the evidence (from the written table, at the
    statement), and two counts. `CODE_LOCATIONS_UNRESOLVED`: statements whose
    location is left out, for unfilled holes in S2 (or, for S2 evidence
    without a `location`, in the Template's pattern) or for not being a
    storage location (`jdbc:...`, a relative path, a bare `/`).
    `CODE_LOCATIONS_CONFLICTING`: tables that code puts at more than one
    location (e.g. per job parameter) or at a location that disagrees with a
    metastore export, which get no DDL evidence.
  """
  located: collections.defaultdict[
      str,
      list[
          tuple[dataset_aliases.LocationKey | str, model.Node, model.Evidence]
      ],
  ] = collections.defaultdict(list)
  unresolved: set[tuple[str, str | None]] = set()
  rows = graph.connection.execute(_CODE_LOCATIONS_SQL).fetchall()
  for (
      unit_id,
      table_id,
      file,
      cell,
      line,
      template_id,
      has_filled,
      filled_location,
      pattern,
  ) in rows:
    location = (
        filled_location
        if has_filled
        else binding.parse_pattern(pattern).literal_text
    )
    if location is None or not location.strip().lower().startswith(
        metastore_export.STORAGE_PREFIXES
    ):
      unresolved.add((unit_id, template_id))
      continue
    try:
      path = binding.dataset_node(
          location,
          is_path=True,
          stage=_S4,
          current_catalog=None,
          current_database=None,
          metastore_key="",  # Paths have no metastore key.
          uc_metastore_key=None,
      )
    except ValueError:  # Empty without trailing slashes, e.g. a bare `/`.
      unresolved.add((unit_id, template_id))
      continue
    workspace_id = dataset_aliases.workspace_of(unit_id)
    row_evidence = model.Evidence(
        edge_kind=model.EdgeKind.LOCATED_AT,
        src_id=table_id,
        dst_id=path.id,
        kind=model.EvidenceKind.LITERAL,
        level=model.Level.A,
        stage=_S4,
        extractor_version=EXTRACTOR_VERSION,
        file=file,
        cell=cell,
        line=line,
        payload={
            "workspace_id": workspace_id,
            "source": _DDL_SOURCE,
            "template_id": template_id,
            "unit_id": unit_id,
        },
    )
    # Spellings of one location agree; one DBFS path in two workspaces does not.
    key = dataset_aliases.location_key(location, workspace_id) or path.id
    located[table_id].append((key, path, row_evidence))
  export_locations: collections.defaultdict[
      str, set[dataset_aliases.LocationKey | str]
  ] = collections.defaultdict(set)
  if located:
    for export, records in exports:
      for record in records:
        if record.location is None:
          continue
        loc_key = dataset_aliases.location_key(
            record.location, export.workspace_id
        )
        if loc_key is None:
          continue
        try:
          table = metastore_export.table_node(
              record,
              stage=_S4,
              metastore_key=export.metastore_key,
              uc_metastore_key=export.uc_metastore_key,
          )
        except ValueError:
          continue
        if table.id in located:
          export_locations[table.id].add(loc_key)
  # A table at two locations would join both through it: export wins over DDL,
  # and conflicting DDL locations get no evidence.
  counts = collections.Counter({
      CODE_LOCATIONS_UNRESOLVED: len(unresolved),
      CODE_LOCATIONS_CONFLICTING: 0,
  })
  nodes: list[model.Node] = []
  evidence: list[model.Evidence] = []
  for table_id, entries in located.items():
    if len({key for key, _, _ in entries} | export_locations[table_id]) > 1:
      counts[CODE_LOCATIONS_CONFLICTING] += 1
      continue
    nodes += (path for _, path, _ in entries)
    evidence += (row_evidence for _, _, row_evidence in entries)
  return nodes, evidence, counts


def _mount_locations(
    graph: store.GraphStore,
    exports: Iterable[
        tuple[MetastoreExport, Iterable[metastore_export.TableRecord]]
    ],
    code_evidence: Iterable[model.Evidence],
) -> tuple[list[model.Node], list[model.Evidence], collections.Counter[str]]:
  """Returns `LOCATED_AT` from DBFS paths under a mount point to its source.

  The paths are those a workspace's code reads or writes, or that its export
  or DDL locates a table at; the innermost mount point that holds one wins.

  Args:
    graph: The store whose active S1 `mount` Params and path accesses are read.
    exports: The exports and their records.
    code_evidence: The DDL `LOCATED_AT` that S4 writes.

  Returns:
    The `path:` Datasets of the mounted URIs, the evidence (from each DBFS
    path, at the mount call), and the mount points that resolve nothing.
    `MOUNTS_UNRESOLVED`: mount calls whose mount point is not a DBFS
    directory, and mount points (per workspace) with a source that has holes
    (e.g. a widget or secret) or is not a cloud URI. `MOUNTS_CONFLICTING`:
    mount points that the workspace's code mounts from more than one source
    (compared as `dataset_aliases.cloud_uri` normalizes them).
  """
  counts = collections.Counter({MOUNTS_UNRESOLVED: 0, MOUNTS_CONFLICTING: 0})
  # The first call of each mount point: its Param, file, cell and line.
  calls: dict[
      dataset_aliases.LocationKey,
      tuple[str, str | None, int | None, int | None],
  ] = {}
  # The normalized sources of each mount point, and those with a source that
  # is not a literal cloud URI.
  sources: collections.defaultdict[dataset_aliases.LocationKey, set[str]] = (
      collections.defaultdict(set)
  )
  unusable: set[dataset_aliases.LocationKey] = set()
  rows = graph.connection.execute(_MOUNTS_SQL).fetchall()
  for unit_id, param_id, mount_point, file, cell, line, values in rows:
    workspace_id = dataset_aliases.workspace_of(unit_id)
    mount = dataset_aliases.location_key(mount_point, workspace_id)
    if mount is None or not mount[1].startswith("dbfs:/"):
      counts[MOUNTS_UNRESOLVED] += 1
      continue
    calls.setdefault(mount, (param_id, file, cell, line))
    for value in json.loads(values) or [None]:
      literal = (
          binding.parse_pattern(value).literal_text
          if isinstance(value, str)
          else None
      )
      uri = None if literal is None else dataset_aliases.cloud_uri(literal)
      if uri is None:
        unusable.add(mount)
      else:
        sources[mount].add(uri)
  counts[MOUNTS_UNRESOLVED] += len(unusable)
  resolved: dict[dataset_aliases.LocationKey, str] = {}
  for mount, found in sources.items():
    if mount in unusable:
      continue
    if len(found) > 1:
      counts[MOUNTS_CONFLICTING] += 1
    else:
      (resolved[mount],) = found
  # The paths each workspace uses: in code, or as a table's location.
  used_paths: set[tuple[str, str]] = set()
  for unit_id, path_id in graph.connection.execute(
      dataset_aliases.PATH_ACCESS_SQL
  ).fetchall():
    workspace_id = dataset_aliases.workspace_of(unit_id)
    if workspace_id is not None:
      used_paths.add((workspace_id, path_id))
  for export, records in exports:
    if export.workspace_id is None:  # A UC export's tables are not on DBFS.
      continue
    for record in records:
      path_id = record.location and metastore_export.location_path(
          record.location
      )
      if path_id:
        used_paths.add((export.workspace_id, path_id))
  for row in code_evidence:
    workspace_id = row.payload.get("workspace_id")
    if isinstance(workspace_id, str):
      used_paths.add((workspace_id, row.dst_id))
  nodes: list[model.Node] = []
  evidence: list[model.Evidence] = []
  for workspace_id, path_id in sorted(used_paths):
    key = dataset_aliases.location_key(
        path_id.removeprefix("path:"), workspace_id
    )
    if key is None:
      continue
    # The innermost mount point that holds the path, if any.
    parts = key[1].split("/")
    mount = next(
        (
            prefix
            for size in range(len(parts), 1, -1)
            if (prefix := (key[0], "/".join(parts[:size]))) in resolved
        ),
        None,
    )
    if mount is None:
      continue
    param_id, file, cell, line = calls[mount]
    target = binding.dataset_node(
        resolved[mount] + key[1].removeprefix(mount[1]),
        is_path=True,
        stage=_S4,
        current_catalog=None,
        current_database=None,
        metastore_key="",  # Paths have no metastore key.
        uc_metastore_key=None,
    )
    nodes.append(target)
    evidence.append(
        model.Evidence(
            edge_kind=model.EdgeKind.LOCATED_AT,
            src_id=path_id,
            dst_id=target.id,
            kind=model.EvidenceKind.LITERAL,
            level=model.Level.A,
            stage=_S4,
            extractor_version=EXTRACTOR_VERSION,
            file=file,
            cell=cell,
            line=line,
            payload={
                "workspace_id": workspace_id,
                "source": _MOUNT_SOURCE,
                "mount_point": mount[1],
                "param_id": param_id,
            },
        )
    )
  return nodes, evidence, counts


def _template_candidates(
    graph: store.GraphStore,
    lineage_config: config.LineageConfig,
    exports: Iterable[
        tuple[MetastoreExport, Iterable[metastore_export.TableRecord]]
    ],
) -> (
    tuple[model.CompletedUnit, list[model.Node], collections.Counter[str]]
    | None
):
  """Returns the candidates of unresolved templates, if their inputs changed.

  Each unresolved table template gets its candidates (`[]` if none), and a
  template that is no longer unresolved loses the attr.

  Args:
    graph: The store, with this run's S4 evidence.
    lineage_config: The config; gives each workspace's UC key.
    exports: The exports and their records; every table is a known one.

  Returns:
    None if the known tables, the unresolved templates, the UC keys and the
    stored candidates are those of the last write. Else the `CANDIDATES_UNIT`
    that records them (with the new candidates), the Template nodes whose
    `candidates` attr changes, and the counts of every unresolved template.
  """
  uc_keys: dict[str | None, str | None] = {
      ws.id: ws.uc_metastore_key for ws in lineage_config.workspaces
  }
  export_tables: list[model.Node] = []
  for export, records in exports:
    for record in records:
      try:
        export_tables.append(
            metastore_export.table_node(
                record,
                stage=_S4,
                metastore_key=export.metastore_key,
                uc_metastore_key=export.uc_metastore_key,
            )
        )
      except ValueError:  # Skipped and counted by `inventory`.
        continue
  known = dataset_candidates.known_datasets(graph, export_tables)
  templates = dataset_candidates.unresolved_templates(graph)
  stored: dict[str, Sequence[Mapping[str, object]]] = {
      template_id: json.loads(candidates)
      for template_id, candidates in graph.connection.execute(
          _STORED_CANDIDATES_SQL
      ).fetchall()
  }
  inputs = {
      "known": sorted(known.tables.items()),
      "templates": [
          (
              t.template_id,
              {k: v for k, v in t.attrs.items() if k != "candidates"},
              t.metastore_keys,
          )
          for t in templates
      ],
      "uc_keys": uc_keys,
      "version": EXTRACTOR_VERSION,
  }

  def digest(candidates: Mapping[str, Sequence[Mapping[str, object]]]) -> str:
    text = json.dumps({**inputs, "candidates": candidates}, sort_keys=True)
    return hashlib.sha256(text.encode()).hexdigest()

  previous = graph.latest_completed_units(_S4).get(CANDIDATES_UNIT)
  if previous == (digest(stored), EXTRACTOR_VERSION):
    return None
  counts = collections.Counter(
      dict.fromkeys((TEMPLATES_WITH_CANDIDATES, *CANDIDATE_COUNTS.values()), 0)
  )
  wanted: dict[str, Sequence[Mapping[str, object]]] = {}
  found = dataset_candidates.match_all(templates, known, uc_keys)
  for template_id, candidates in found.items():
    wanted[template_id] = [dataclasses.asdict(c) for c in candidates]
    counts[TEMPLATES_WITH_CANDIDATES] += bool(candidates)
    counts.update(CANDIDATE_COUNTS[c.match] for c in candidates)
  nodes = [
      model.Node(
          id=template_id,
          kind=model.NodeKind.TEMPLATE,
          created_stage=_S4,
          attrs={"candidates": wanted.get(template_id)},  # None drops it.
      )
      for template_id in sorted(wanted.keys() | stored.keys())
      if wanted.get(template_id) != stored.get(template_id)
  ]
  return model.CompletedUnit(CANDIDATES_UNIT, digest(wanted)), nodes, counts


class DatasetMatchingStage:
  """Stage S4: writes the `LOCATED_AT` evidence of exports and code."""

  @property
  def name(self) -> model.StageName:
    """The stage this class implements."""
    return _S4

  @property
  def extractor_version(self) -> str:
    """The version recorded with each run."""
    return EXTRACTOR_VERSION

  def run(self, context: pipeline.StageContext) -> dict[str, int]:
    """Writes the locations and template candidates that changed.

    Args:
      context: The run's store, config and completed units.

    Returns:
      The `COUNT_KEYS` counts (`CODE_LOCATED_AT`, `MOUNT_LOCATED_AT`: distinct
      evidence rows; the candidate counts: every unresolved template's); all
      zero if nothing changed.

    Raises:
      ValueError: If the config sets an S4 option, or an export has a line that
        is neither a JSON object nor the dumper's redaction marker; the message
        names the file and line.
      OSError: If an export cannot be read.
    """
    if context.options:
      unknown = ", ".join(sorted(context.options))
      raise ValueError(f"Unknown S4 option(s): {unknown}")
    counts = collections.Counter(dict.fromkeys(COUNT_KEYS, 0))
    if context.is_completed(_UNIT_ID):
      return dict(counts)
    graph = context.store
    hasher = hashlib.sha256(
        f"{EXTRACTOR_VERSION}:{metastore_export.EXTRACTOR_VERSION}".encode()
    )
    parsed: list[
        tuple[
            MetastoreExport,
            list[metastore_export.TableRecord],
            collections.Counter[str],
        ]
    ] = []
    for export in find_exports(context.config):
      raw = export.path.read_bytes()
      # Every field but the leading `path`, so moving the dump keeps the digest.
      hasher.update(json.dumps(dataclasses.astuple(export)[1:]).encode())
      hasher.update(b"\0" + raw + b"\0")
      parsed.append((export, *metastore_export.parse_tables(raw, export.path)))
    export_records = [(export, records) for export, records, _ in parsed]
    code_nodes, code_evidence, code_counts = _code_locations(
        graph, export_records
    )
    mount_nodes, mount_evidence, mount_counts = _mount_locations(
        graph, export_records, code_evidence
    )
    code_ids = sorted(
        {ids.evidence_id(row) for row in (*code_evidence, *mount_evidence)}
    )
    hasher.update(json.dumps(code_ids).encode())
    digest = hasher.hexdigest()
    sources = graph.connection.execute(
        _ACTIVE_S4_SQL,
        [
            _S4.value,
            model.EvidenceKind.INVENTORY.value,
            model.EvidenceKind.LITERAL.value,
        ],
    ).fetchall()
    previous = graph.latest_completed_units(_S4).get(_UNIT_ID)
    # Completed only once the candidates, which read the evidence, are stored.
    units: list[model.CompletedUnit] = []
    if previous is None or previous[0] != f"{digest}:{len(sources)}":
      # Rewrite every row; `add_evidence` reactivates unchanged ones.
      nodes: list[model.Node] = [*code_nodes, *mount_nodes]
      evidence: list[model.Evidence] = [*code_evidence, *mount_evidence]
      for count_key, rows in (
          (CODE_LOCATED_AT, code_evidence),
          (MOUNT_LOCATED_AT, mount_evidence),
      ):
        counts[count_key] = len({ids.evidence_id(row) for row in rows})
      counts.update(code_counts)
      counts.update(mount_counts)
      for export, records, parse_counts in parsed:
        export_nodes, export_evidence, export_counts = (
            metastore_export.inventory(
                records,
                stage=_S4,
                workspace_id=export.workspace_id,
                metastore_key=export.metastore_key,
                uc_metastore_key=export.uc_metastore_key,
                file=export.file,
            )
        )
        export_counts.update(parse_counts)
        if export_counts[metastore_export.ROWS_SKIPPED]:
          context.logger.warning(
              "%s: skipped %d rows without a valid schema and name",
              export.path,
              export_counts[metastore_export.ROWS_SKIPPED],
          )
        if export_counts[metastore_export.ROWS_REDACTED]:
          context.logger.warning(
              "%s: skipped %d lines that the dumper redacted (secret marker)",
              export.path,
              export_counts[metastore_export.ROWS_REDACTED],
          )
        nodes += export_nodes
        evidence += export_evidence
        counts.update(export_counts)
      graph.mark_evidence_stale(
          {src.partition("#")[0] for (src,) in sources},
          stages=[_S4],
          match_dst=False,
      )
      context.write_batch([], nodes=nodes, evidence=evidence)
      written = len({ids.evidence_id(row) for row in evidence})
      units.append(model.CompletedUnit(_UNIT_ID, f"{digest}:{written}"))
    candidate_nodes: list[model.Node] = []
    candidates = _template_candidates(graph, context.config, export_records)
    if candidates is not None:
      candidate_unit, candidate_nodes, candidate_counts = candidates
      units.append(candidate_unit)
      counts.update(candidate_counts)
    if units:
      context.write_batch(units, nodes=candidate_nodes)
    return dict(counts)
