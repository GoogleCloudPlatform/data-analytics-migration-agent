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

"""Migration groups of the table-level graph (`migration_groups.json`).

A migration group is the set of tables that one job chain or DLT pipeline
builds: starting from an intermediate or terminal table, `group_tables`
follows the counted links (`waves.active_edges`, via `layers.Layers`) both
ways, but stops at entry and external_source tables. Those are the group's
prerequisites: an entry table that three job chains read is a prerequisite of
all three groups and does not merge them. An intermediate or terminal table
that two job chains share does merge them, as moving one would break the
other. Links that only unreferenced code builds never join groups.

Loose tables belong to no group: isolated tables, and entry tables that no
table is built from (e.g. `raw_app_logs`). Unreferenced tables are never
grouped. Groups are numbered `G01`, `G02`, ... from the largest, then by name:
the last terminal table of the group, else its last intermediate table.
"""

import collections
from collections.abc import Iterable, Mapping, Sequence, Set
import dataclasses
import enum
import itertools

from . import json_values
from . import layers
from . import waves

VERSION = "2.0"
_BOUNDARY = frozenset({layers.Role.EXTERNAL_SOURCE, layers.Role.ENTRY})
_Writers = Mapping[str, Sequence[Mapping[str, object]]]


@dataclasses.dataclass(frozen=True)
class Job:
  """A job that writes tables of a group.

  Attributes:
    job_id: The job key in `lineage_graph.json`.
    job_name: The job name, if known.
    tasks: The task keys of the job's writers, sorted.
  """

  job_id: str
  job_name: str | None
  tasks: tuple[str, ...]


class CycleKind(enum.StrEnum):
  """The kind of a strongly connected component of several tables."""

  CYCLE = "cycle"
  SEQUENTIAL_GROUP = "sequential_group"


@dataclasses.dataclass(frozen=True)
class Cycle:
  """A dependency cycle or sequential group within a group.

  Attributes:
    kind: Whether several flows or one flow build the tables.
    tables: The Dataset IDs of its tables.
  """

  kind: CycleKind
  tables: tuple[str, ...]


@dataclasses.dataclass(frozen=True)
class Group:
  """The tables one job chain or DLT pipeline builds, sorted by table key.

  Attributes:
    id: The group ID, e.g. `G01`.
    name: The Dataset ID that names the group.
    tables: The group's tables by role, for the roles present.
    prerequisites: The entry and external_source tables it reads, with their
      roles.
    jobs: The jobs that write its tables, by job key.
    notebooks: The notebook paths of its tables' writers, sorted.
    dependency_level_span: The first and last dependency level of its tables, or
      None.
    cycles: The dependency cycles and sequential groups among its tables.
  """

  id: str
  name: str
  tables: Mapping[layers.Role, tuple[str, ...]]
  prerequisites: Mapping[str, layers.Role]
  jobs: tuple[Job, ...]
  notebooks: tuple[str, ...]
  dependency_level_span: tuple[int, int] | None
  cycles: tuple[Cycle, ...]


@dataclasses.dataclass(frozen=True)
class Groups:
  """The migration groups.

  Attributes:
    groups: The groups, in ID order.
    loose_tables: The Dataset IDs of the loose tables, sorted by table key.
  """

  groups: tuple[Group, ...]
  loose_tables: tuple[str, ...]

  def group_of(self) -> dict[str, str]:
    """Returns the group ID of each grouped table, by Dataset ID."""
    group_of: dict[str, str] = {}
    for group in self.groups:
      for tables in group.tables.values():
        group_of.update(dict.fromkeys(tables, group.id))
    return group_of


def group_tables(
    table_layers: layers.Layers,
    keys: Mapping[str, str],
    wave_order: waves.WaveOrder,
    writers: _Writers,
    job_names: Mapping[str, str | None],
) -> Groups:
  """Groups the tables in scope into migration groups.

  Args:
    table_layers: The roles and the counted links, from `layers.classify`.
    keys: The table key of each Dataset, from `lineage_graph.table_keys`.
    wave_order: The dependency levels of the projection.
    writers: The `writers` of each table in `lineage_graph.json`, by key.
    job_names: The `job_name` of each job in `lineage_graph.json`, by key.

  Returns:
    The groups and the loose tables; see the module docstring.
  """
  placed: set[str] = set()
  cores: list[tuple[frozenset[str], frozenset[str]]] = []
  loose: list[str] = []
  for dataset_id in sorted(table_layers.tables, key=keys.__getitem__):
    role = table_layers.tables[dataset_id].role
    is_sink = not table_layers.downstream[dataset_id]
    if role is layers.Role.ISOLATED or (role is layers.Role.ENTRY and is_sink):
      loose.append(dataset_id)
    elif dataset_id not in placed and role not in _BOUNDARY:
      core, prerequisites = _walk(table_layers, dataset_id)
      placed |= core
      cores.append((core, prerequisites))
  describer = _Describer(
      table_layers,
      keys,
      writers,
      job_names,
      cycles=(
          *(Cycle(CycleKind.CYCLE, cycle) for cycle in wave_order.cycles),
          *(
              Cycle(CycleKind.SEQUENTIAL_GROUP, sequence)
              for sequence in wave_order.sequential_groups
          ),
      ),
  )
  cores.sort(key=lambda item: (-len(item[0]), keys[describer.name(item[0])]))
  return Groups(
      groups=tuple(
          describer.group(f"G{number:02d}", core, prerequisites)
          for number, (core, prerequisites) in enumerate(cores, start=1)
      ),
      loose_tables=tuple(loose),
  )


def migration_groups_json(
    groups: Groups, keys: Mapping[str, str]
) -> dict[str, object]:
  """Returns the `migration_groups.json` of the groups.

  Args:
    groups: The groups, from `group_tables`.
    keys: The table key of each Dataset, from `lineage_graph.table_keys`.

  Returns:
    `version`, `groups`, `shared_prerequisites` (the prerequisites of several
    groups, with the group IDs) and `loose_tables`, by table key; lists are
    sorted.
  """
  readers: collections.defaultdict[str, list[str]] = collections.defaultdict(
      list
  )
  for group in groups.groups:
    for dataset_id in group.prerequisites:
      readers[dataset_id].append(group.id)
  return {
      "version": VERSION,
      "groups": [_group_json(group, keys, readers) for group in groups.groups],
      "shared_prerequisites": [
          {"table": keys[dataset_id], "groups": group_ids}
          for dataset_id, group_ids in sorted(
              readers.items(), key=lambda item: keys[item[0]]
          )
          if len(group_ids) > 1
      ],
      "loose_tables": _keyed(groups.loose_tables, keys),
  }


def _walk(
    table_layers: layers.Layers, start: str
) -> tuple[frozenset[str], frozenset[str]]:
  """Returns the tables and prerequisites of the group of `start`.

  Args:
    table_layers: The roles and the counted links (`waves.active_edges`).
    start: An intermediate or terminal table.

  Returns:
    The tables reached both ways without crossing an entry or external_source
    table, and the entry and external_source tables reached.
  """
  core: set[str] = set()
  prerequisites: set[str] = set()
  frontier = [start]
  while frontier:
    dataset_id = frontier.pop()
    if dataset_id in core or dataset_id in prerequisites:
      continue
    if table_layers.tables[dataset_id].role in _BOUNDARY:
      prerequisites.add(dataset_id)
      continue
    core.add(dataset_id)
    frontier += table_layers.upstream[dataset_id]
    frontier += table_layers.downstream[dataset_id]
  return frozenset(core), frozenset(prerequisites)


@dataclasses.dataclass(frozen=True)
class _Describer:
  """Describes groups from their tables and prerequisites."""

  table_layers: layers.Layers
  keys: Mapping[str, str]
  writers: _Writers
  job_names: Mapping[str, str | None]
  cycles: tuple[Cycle, ...]

  def name(self, core: Iterable[str]) -> str:
    """Returns the last terminal table of `core`, else its last table."""
    tables = self.table_layers.tables
    return max(
        core,
        key=lambda dataset_id: (
            tables[dataset_id].role is layers.Role.TERMINAL,
            self.keys[dataset_id],
        ),
    )

  def group(
      self, group_id: str, core: Set[str], prerequisites: Iterable[str]
  ) -> Group:
    """Returns the group of the tables `core`, which read `prerequisites`."""
    tables = self.table_layers.tables
    by_role: collections.defaultdict[layers.Role, list[str]] = (
        collections.defaultdict(list)
    )
    sorted_core = self._sorted(core)
    for dataset_id in sorted_core:
      by_role[tables[dataset_id].role].append(dataset_id)
    table_writers = list(
        itertools.chain.from_iterable(
            self.writers.get(self.keys[dataset_id], ())
            for dataset_id in sorted_core
        )
    )
    levels = [
        level
        for dataset_id in core
        if (level := tables[dataset_id].dependency_level) is not None
    ]
    return Group(
        id=group_id,
        name=self.name(core),
        tables={
            role: tuple(by_role[role])
            for role in layers.Role
            if role in by_role
        },
        prerequisites={
            dataset_id: tables[dataset_id].role
            for dataset_id in self._sorted(prerequisites)
        },
        jobs=_jobs(table_writers, self.job_names),
        notebooks=tuple(
            sorted({
                path
                for writer in table_writers
                if (path := json_values.as_text(writer.get("notebook_path")))
            })
        ),
        dependency_level_span=(min(levels), max(levels)) if levels else None,
        cycles=tuple(
            cycle for cycle in self.cycles if not core.isdisjoint(cycle.tables)
        ),
    )

  def _sorted(self, dataset_ids: Iterable[str]) -> list[str]:
    """Returns `dataset_ids` sorted by table key."""
    return sorted(dataset_ids, key=self.keys.__getitem__)


def _jobs(
    table_writers: Iterable[Mapping[str, object]],
    job_names: Mapping[str, str | None],
) -> tuple[Job, ...]:
  """Returns the jobs of the writers, by job key; writers without a job skip."""
  tasks: dict[str, set[str]] = {}
  for writer in table_writers:
    job_id = json_values.as_text(writer.get("job_id"))
    if job_id is None:
      continue
    job_tasks = tasks.setdefault(job_id, set())
    if task_key := json_values.as_text(writer.get("task_key")):
      job_tasks.add(task_key)
  return tuple(
      Job(job_id, job_names.get(job_id), tuple(sorted(job_tasks)))
      for job_id, job_tasks in sorted(tasks.items())
  )


def _keyed(dataset_ids: Iterable[str], keys: Mapping[str, str]) -> list[str]:
  """Returns the sorted table keys of `dataset_ids`."""
  return sorted(keys[dataset_id] for dataset_id in dataset_ids)


def _group_json(
    group: Group, keys: Mapping[str, str], readers: Mapping[str, Sequence[str]]
) -> dict[str, object]:
  """Returns the JSON of a group.

  Args:
    group: The group.
    keys: The table key of each Dataset.
    readers: The IDs of the groups that read each prerequisite, by Dataset ID.
  """
  span = group.dependency_level_span
  return {
      "id": group.id,
      "name": keys[group.name],
      "tables": {
          role.value: _keyed(tables, keys)
          for role, tables in group.tables.items()
      },
      "prerequisites": [
          {
              "table": keys[dataset_id],
              "role": role.value,
              "also_feeds_groups": [
                  group_id
                  for group_id in readers[dataset_id]
                  if group_id != group.id
              ],
          }
          for dataset_id, role in group.prerequisites.items()
      ],
      "jobs": [
          {
              "job_id": job.job_id,
              "job_name": job.job_name,
              "tasks": list(job.tasks),
          }
          for job in group.jobs
      ],
      "notebooks": list(group.notebooks),
      "dependency_level_span": None if span is None else list(span),
      "cycles": [
          {"kind": cycle.kind.value, "tables": _keyed(cycle.tables, keys)}
          for cycle in group.cycles
      ],
  }
