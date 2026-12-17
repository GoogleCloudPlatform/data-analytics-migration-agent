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

"""Table-level projection of code-only lineage (design §8).

`project_tables` turns the active S2 `READS`/`WRITES` evidence into
table → table edges. S2 records each access from the CodeUnit that holds the
code, on one invocation path, at the statement's `(cell, line)`; a row without
a cell or line sorts as 0, and a row without a path forms the flow with path
ID `''`. Within each `(CodeUnit, path_id)` flow, positions are taken in order
and every write at a position gets its sources from:

* the reads at its own position, if there are any: one statement such as
  `INSERT ... SELECT`, `MERGE ... USING` or `CREATE TABLE ... AS SELECT`;
* else the reads since the previous write position without reads of its own, up
  to its own: an imperative DataFrame flow.

A read of the written table itself never gives an edge. Projecting all reads
of a notebook onto all its writes would give false self-loops and false
cycles instead. A pair counts at the worse of its read and write levels, and
an edge at the best of its pairs.

A flow is referenced if its path starts at a job, an ADF pipeline, a DLT
pipeline or a saved query (`REFERENCED_ENTRY_SQL`); code that only standalone
paths reach is not.
Each edge also keeps one `EdgeVia` per contributing flow, with the IDs of the
evidence rows its pairs come from.

Both ends of every access are first mapped to the canonical Dataset of their
`dataset_aliases` group, seen from the CodeUnit's workspace, so a table and the
paths it is located at are one node and a path read of it is no edge.
"""

import collections
from collections.abc import Iterable, Iterator, Mapping, Sequence
import dataclasses
import itertools
import types

from . import dataset_aliases
from . import model
from . import store

# A SQL predicate on the entry node of a path, aliased `en`: whether a job, an
# ADF pipeline, a DLT pipeline or a saved query starts the path.
REFERENCED_ENTRY_SQL = f"({store.ENTRY_KIND_SQL}) <> '{store.STANDALONE_ENTRY}'"
_ACTIVE = model.EvidenceStatus.ACTIVE.value
_ACCESS_SQL = f"""
SELECT e.src_id, coalesce(e.path_id, '') AS flow_path_id,
  coalesce(e.cell, 0) AS cell, coalesce(e.line, 0) AS line, e.edge_kind,
  e.dst_id, e.level, e.kind, p.entry_id, p.steps,
  CASE WHEN p.entry_id IS NOT NULL THEN {store.ENTRY_KIND_SQL} END,
  coalesce(({REFERENCED_ENTRY_SQL}), false), e.evidence_id
FROM evidence e
LEFT JOIN invocation_path p ON p.path_id = e.path_id
LEFT JOIN node en ON en.id = p.entry_id
WHERE e.status = '{_ACTIVE}' AND e.edge_kind IN ('READS', 'WRITES')
ORDER BY e.src_id, flow_path_id, cell, line, e.edge_kind, e.dst_id,
  e.evidence_id
"""
_LEVELS = tuple(model.Level)
_LITERAL = model.EvidenceKind.LITERAL
_EMPTY_ALIASES: Mapping[str, dataset_aliases.AliasGroup] = (
    types.MappingProxyType({})
)


@dataclasses.dataclass(frozen=True)
class Writer:
  """The attribution of a `(CodeUnit, path_id)` flow, e.g. one that writes.

  Attributes:
    unit_id: The CodeUnit that holds the code.
    path_id: The invocation path the code runs on.
    entry_id: The entry point of the path, or None if the path is not stored.
    job_id: The job or ADF pipeline that starts the path, or None.
    task_id: The job task, or the last ADF activity, on the path, or None.
    referenced: Whether a job, ADF pipeline, DLT pipeline or saved query starts
      the path.
    entry_kind: The kind of the entry (`store.ENTRY_KIND_SQL`), or None if the
      path is not stored.
  """

  unit_id: str
  path_id: str
  entry_id: str | None
  job_id: str | None
  task_id: str | None
  referenced: bool
  entry_kind: str | None = None

  @property
  def flow(self) -> tuple[str, str]:
    """The `(unit_id, path_id)` flow."""
    return self.unit_id, self.path_id


@dataclasses.dataclass(frozen=True, slots=True)
class EdgeVia:
  """How one flow produces a table edge.

  Attributes:
    writer: The flow's attribution.
    level: The best level of the flow's pairs for the edge.
    kinds: The evidence kinds of the flow's pairs, the best pair's first.
    read_evidence_ids: The IDs of the pairs' read rows, sorted.
    write_evidence_ids: The IDs of the pairs' write rows, sorted.
  """

  writer: Writer
  level: model.Level
  kinds: tuple[model.EvidenceKind, ...]
  read_evidence_ids: tuple[str, ...]
  write_evidence_ids: tuple[str, ...]


@dataclasses.dataclass(frozen=True)
class TableEdge:
  """A table → table edge.

  Attributes:
    src_id: The Dataset node read.
    dst_id: The Dataset node written.
    level: The best level of the contributing pairs.
    kinds: The evidence kinds of the pairs, the best pair's first.
    flows: The contributing `(unit_id, path_id)` flows, sorted.
    writers: The flows' writers, sorted by flow.
    referenced: Whether any contributing flow is referenced.
    vias: How each contributing flow produces the edge, sorted by flow;
      `project_tables` always fills it (the empty default is for tests).
  """

  src_id: str
  dst_id: str
  level: model.Level
  kinds: tuple[model.EvidenceKind, ...]
  flows: tuple[tuple[str, str], ...]
  writers: tuple[Writer, ...]
  referenced: bool
  vias: tuple[EdgeVia, ...] = ()


@dataclasses.dataclass(frozen=True)
class DatasetUse:
  """How the flows use one Dataset.

  Attributes:
    dataset_id: The Dataset node.
    readers: The `(unit_id, path_id)` flows that read it, sorted.
    writers: The flows that write it, sorted by flow.
    referenced: Whether any referenced flow reads or writes it.
  """

  dataset_id: str
  readers: tuple[tuple[str, str], ...]
  writers: tuple[Writer, ...]
  referenced: bool


@dataclasses.dataclass(frozen=True)
class Projection:
  """The table-level projection of the active evidence.

  Attributes:
    edges: The edges, sorted by `(src_id, dst_id)`.
    datasets: Every Dataset that active evidence reads or writes, by canonical
      ID.
    aliases: The alias group of each Dataset in `datasets` that has one.
    alias_map: Every alias group of the store, used or not, and its counts.
  """

  edges: tuple[TableEdge, ...]
  datasets: Mapping[str, DatasetUse]
  aliases: Mapping[str, dataset_aliases.AliasGroup] = dataclasses.field(
      default_factory=lambda: _EMPTY_ALIASES
  )
  alias_map: dataset_aliases.AliasMap = dataset_aliases.NO_ALIASES


@dataclasses.dataclass(frozen=True, slots=True)
class _Access:
  """One active `READS`/`WRITES` row of a flow."""

  is_write: bool
  dataset_id: str
  level: model.Level
  kind: model.EvidenceKind
  evidence_id: str


@dataclasses.dataclass(frozen=True)
class _Row:
  """One `_ACCESS_SQL` row, in column order."""

  unit_id: str
  path_id: str
  cell: int
  line: int
  edge_kind: str
  dataset_id: str
  level: str
  kind: str
  entry_id: str | None
  steps: list[str] | None
  entry_kind: str | None
  referenced: bool
  evidence_id: str


@dataclasses.dataclass(slots=True)
class _ViaBuilder:
  """Collects the pairs of one flow for one table edge."""

  kinds: dict[model.EvidenceKind, int] = dataclasses.field(default_factory=dict)
  read_ids: set[str] = dataclasses.field(default_factory=set)
  write_ids: set[str] = dataclasses.field(default_factory=set)


@dataclasses.dataclass
class _EdgeBuilder:
  """Collects the pairs of one table edge, by flow."""

  vias: collections.defaultdict[Writer, _ViaBuilder] = dataclasses.field(
      default_factory=lambda: collections.defaultdict(_ViaBuilder)
  )

  def add(self, read: _Access, write: _Access, writer: Writer) -> None:
    """Adds the pair `read` → `write` of `writer`'s flow."""
    rank, kind = _pair_rank_and_kind(read, write)
    via = self.vias[writer]
    via.kinds[kind] = min(rank, via.kinds.get(kind, rank))
    via.read_ids.add(read.evidence_id)
    via.write_ids.add(write.evidence_id)

  def build(self, src_id: str, dst_id: str) -> TableEdge:
    """Returns the edge `src_id` → `dst_id`."""
    kinds: dict[model.EvidenceKind, int] = {}
    vias: list[EdgeVia] = []
    for writer in _sorted_writers(self.vias):
      via = self.vias[writer]
      for kind, rank in via.kinds.items():
        kinds[kind] = min(rank, kinds.get(kind, rank))
      ranked_via = _best_first(via.kinds)
      vias.append(
          EdgeVia(
              writer=writer,
              level=_LEVELS[ranked_via[0][1]],
              kinds=tuple(kind for kind, _ in ranked_via),
              read_evidence_ids=tuple(sorted(via.read_ids)),
              write_evidence_ids=tuple(sorted(via.write_ids)),
          )
      )
    ranked = _best_first(kinds)
    return TableEdge(
        src_id=src_id,
        dst_id=dst_id,
        level=_LEVELS[ranked[0][1]],
        kinds=tuple(kind for kind, _ in ranked),
        flows=tuple(via.writer.flow for via in vias),
        writers=tuple(via.writer for via in vias),
        referenced=any(via.writer.referenced for via in vias),
        vias=tuple(vias),
    )


@dataclasses.dataclass
class _DatasetBuilder:
  """Collects the flows that use one Dataset."""

  readers: set[tuple[str, str]] = dataclasses.field(default_factory=set)
  writers: set[Writer] = dataclasses.field(default_factory=set)

  def add(self, access: _Access, attribution: Writer) -> None:
    """Adds an access by `attribution`'s flow."""
    if access.is_write:
      self.writers.add(attribution)
    else:
      self.readers.add(attribution.flow)

  def build(self, dataset_id: str, referenced: bool) -> DatasetUse:
    """Returns the use of `dataset_id`."""
    return DatasetUse(
        dataset_id=dataset_id,
        readers=tuple(sorted(self.readers)),
        writers=_sorted_writers(self.writers),
        referenced=referenced,
    )


def project_tables(graph: store.GraphStore) -> Projection:
  """Projects the active `READS`/`WRITES` evidence onto table edges.

  Args:
    graph: The graph store.

  Returns:
    The edges and Dataset uses; see the module docstring for the rules.
  """
  edges: collections.defaultdict[tuple[str, str], _EdgeBuilder] = (
      collections.defaultdict(_EdgeBuilder)
  )
  datasets: collections.defaultdict[str, _DatasetBuilder] = (
      collections.defaultdict(_DatasetBuilder)
  )
  referenced: set[str] = set()
  aliases = dataset_aliases.alias_map(graph.connection)
  for attribution, positions in _flows(graph, aliases):
    for access in itertools.chain.from_iterable(positions):
      datasets[access.dataset_id].add(access, attribution)
      if attribution.referenced:
        referenced.add(access.dataset_id)
    for read, write in _pairs(positions):
      edges[read.dataset_id, write.dataset_id].add(read, write, attribution)
  return Projection(
      edges=tuple(
          builder.build(src_id, dst_id)
          for (src_id, dst_id), builder in sorted(edges.items())
      ),
      datasets=types.MappingProxyType({
          dataset_id: builder.build(dataset_id, dataset_id in referenced)
          for dataset_id, builder in sorted(datasets.items())
      }),
      aliases=types.MappingProxyType({
          dataset_id: group
          for dataset_id, group in aliases.groups.items()
          if dataset_id in datasets
      }),
      alias_map=aliases,
  )


def _flows(
    graph: store.GraphStore, aliases: dataset_aliases.AliasMap
) -> Iterator[tuple[Writer, list[list[_Access]]]]:
  """Yields each flow's attribution and accesses, grouped by position in order."""
  rows = [
      _Row(*row) for row in graph.connection.execute(_ACCESS_SQL).fetchall()
  ]
  for _, group in itertools.groupby(rows, key=lambda r: (r.unit_id, r.path_id)):
    flow_rows = list(group)
    workspace_id = dataset_aliases.workspace_of(flow_rows[0].unit_id)
    positions = [
        [
            _access(row, aliases.canonical(row.dataset_id, workspace_id))
            for row in position_rows
        ]
        for _, position_rows in itertools.groupby(
            flow_rows, key=lambda r: (r.cell, r.line)
        )
    ]
    yield _attribution(flow_rows[0]), positions


def _access(row: _Row, dataset_id: str) -> _Access:
  """Returns an `_ACCESS_SQL` row's access to canonical `dataset_id`."""
  return _Access(
      is_write=row.edge_kind == model.EdgeKind.WRITES,
      dataset_id=dataset_id,
      level=model.Level(row.level),
      kind=model.EvidenceKind(row.kind),
      evidence_id=row.evidence_id,
  )


def entry_task(
    entry_kind: str | None, entry_id: str, steps: Sequence[str]
) -> str | None:
  """Returns the task step of a path from its entry's kind and ID.

  Job paths are `job → task → unit ...`, ADF paths `... → activity → unit`
  (the last activity is the task); other entries have no task.

  Args:
    entry_kind: The entry's kind (`store.ENTRY_KIND_SQL`).
    entry_id: The entry's node ID.
    steps: The path's steps.
  """
  if entry_kind == store.JOB_ENTRY:
    task_prefix = f"{entry_id}/task:"
    return next((step for step in steps if step.startswith(task_prefix)), None)
  if entry_kind == store.ADF_ENTRY:
    return next(
        (s for s in reversed(steps) if s.startswith("adf:") and "/act:" in s),
        None,
    )
  return None


def _attribution(row: _Row) -> Writer:
  """Returns the attribution of a flow from any of its `_ACCESS_SQL` rows."""
  is_job = row.entry_kind in (store.JOB_ENTRY, store.ADF_ENTRY)
  return Writer(
      unit_id=row.unit_id,
      path_id=row.path_id,
      entry_id=row.entry_id,
      job_id=row.entry_id if is_job else None,
      task_id=(
          entry_task(row.entry_kind, row.entry_id, row.steps or ())
          if row.entry_id is not None
          else None
      ),
      referenced=row.referenced,
      entry_kind=row.entry_kind,
  )


def _pairs(
    positions: Iterable[Sequence[_Access]],
) -> Iterator[tuple[_Access, _Access]]:
  """Yields the `(read, write)` pairs of one flow, without self-loops.

  Args:
    positions: The flow's accesses, grouped by position, in order.
  """
  window: list[_Access] = []
  for accesses in positions:
    reads = [access for access in accesses if not access.is_write]
    writes = [access for access in accesses if access.is_write]
    if not writes:
      window += reads
      continue
    sources = reads or window
    for write in writes:
      for read in sources:
        if read.dataset_id != write.dataset_id:
          yield read, write
    if not reads:
      window = []


def _pair_rank_and_kind(
    read: _Access, write: _Access
) -> tuple[int, model.EvidenceKind]:
  """Returns a pair's level rank and evidence kind.

  The pair counts at the worse level of its two rows, with that row's kind. At
  equal levels, a non-literal kind wins (as `static_binding` picks it among
  holes), the write's first.

  Args:
    read: The read row.
    write: The write row.
  """
  if read.level.rank != write.level.rank:
    worse = max(read, write, key=lambda access: access.level.rank)
    return worse.level.rank, worse.kind
  if write.kind == _LITERAL and read.kind != _LITERAL:
    return read.level.rank, read.kind
  return write.level.rank, write.kind


def _best_first(
    kinds: Mapping[model.EvidenceKind, int],
) -> list[tuple[model.EvidenceKind, int]]:
  """Returns `(kind, rank)` items, best rank first, then by kind."""
  return sorted(kinds.items(), key=lambda item: (item[1], item[0]))


def _sorted_writers(writers: Iterable[Writer]) -> tuple[Writer, ...]:
  """Returns `writers` sorted by flow."""
  return tuple(sorted(writers, key=lambda writer: writer.flow))
