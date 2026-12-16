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

"""Dependency levels of the table-level graph (design §8).

`order_waves` sorts the tables of the active graph, the edges of
`table_projection` that a referenced flow builds, into dependency levels:
level 0 holds the source tables, and a table is at level
`1 + max(upstream levels)`. The tables of a strongly connected component share
one level. A component of several tables is a cycle if its edges come from
more than one `(CodeUnit, path_id)` flow, e.g. job P writes `b` from `a` and
job Q writes `a` from `b` (T3.9). If one flow builds it, e.g. a notebook that
writes `y` from `x` and later `x` from `y`, it is a sequential group instead,
also when other flows of the same code and task (an ADF activity's definition
and run parameter set paths) write some of its edges.

Every other table is unreferenced and at no dependency level:
`unreferenced_code_only` if only code that no job, DLT pipeline or saved query
reaches touches it (T2.2, T2.8), else `no_edges` (a referenced flow touches
it, but no active edge does).
"""

import collections
from collections.abc import Iterable, Mapping, Sequence
import dataclasses
import enum

from . import table_projection

_Groups = tuple[tuple[str, ...], ...]


class UnreferencedReason(enum.StrEnum):
  """Why a table is at no dependency level."""

  NO_EDGES = "no_edges"
  UNREFERENCED_CODE_ONLY = "unreferenced_code_only"


@dataclasses.dataclass(frozen=True, order=True)
class UnreferencedTable:
  """A table left out of the dependency levels.

  Attributes:
    dataset_id: The Dataset node.
    reason: Why the table is at no dependency level.
  """

  dataset_id: str
  reason: UnreferencedReason


@dataclasses.dataclass(frozen=True)
class WaveOrder:
  """The tables by dependency level; every group of Dataset IDs is sorted.

  Attributes:
    waves: The tables at each dependency level, level 0 first.
    cycles: The components of several tables built by several flows.
    sequential_groups: The components of several tables built by one flow.
    unreferenced_tables: The tables at no dependency level, by Dataset ID.
  """

  waves: _Groups
  cycles: _Groups
  sequential_groups: _Groups
  unreferenced_tables: tuple[UnreferencedTable, ...]


def active_edges(
    projection: table_projection.Projection,
) -> tuple[table_projection.TableEdge, ...]:
  """Returns the counted links: the edges that a referenced flow builds.

  This is the one rule for which links count, shared by dependency levels,
  graph roles (`layers`) and migration groups.

  Args:
    projection: The table-level projection.
  """
  return tuple(edge for edge in projection.edges if edge.referenced)


def order_waves(projection: table_projection.Projection) -> WaveOrder:
  """Orders the tables of the active graph by dependency level.

  Args:
    projection: The table-level projection.

  Returns:
    The dependency levels, cycles, sequential groups and unreferenced tables;
    see the module docstring.
  """
  active = active_edges(projection)
  successors: dict[str, set[str]] = {}
  for edge in active:
    successors.setdefault(edge.src_id, set()).add(edge.dst_id)
    successors.setdefault(edge.dst_id, set())
  components = _strongly_connected(sorted(successors), successors)
  component_of: dict[str, int] = {}
  for number, component in enumerate(components):
    component_of.update(dict.fromkeys(component, number))
  cycles, groups = _classify(components, component_of, active)
  return WaveOrder(
      waves=_waves(components, component_of, active),
      cycles=cycles,
      sequential_groups=groups,
      unreferenced_tables=_unreferenced(projection, successors.keys()),
  )


def _unreferenced(
    projection: table_projection.Projection, active_tables: Iterable[str]
) -> tuple[UnreferencedTable, ...]:
  """Returns the tables of `projection` outside the active graph."""
  active = set(active_tables)
  return tuple(
      UnreferencedTable(
          dataset_id,
          UnreferencedReason.NO_EDGES
          if use.referenced
          else UnreferencedReason.UNREFERENCED_CODE_ONLY,
      )
      for dataset_id, use in sorted(projection.datasets.items())
      if dataset_id not in active
  )


def _strongly_connected(
    nodes: Sequence[str], successors: Mapping[str, Iterable[str]]
) -> list[tuple[str, ...]]:
  """Returns the strongly connected components with Tarjan's algorithm.

  The search is iterative, so deep chains do not hit the recursion limit.

  Args:
    nodes: Every node, in the order to start searches from.
    successors: The successors of each node; every node is a key.

  Returns:
    The components, each sorted, in reverse topological order: a component
    comes after every component it reaches.
  """
  index: dict[str, int] = {}
  low: dict[str, int] = {}
  stack: list[str] = []
  on_stack: set[str] = set()
  components: list[tuple[str, ...]] = []
  for root in nodes:
    if root in index:
      continue
    index[root] = low[root] = len(index)
    stack.append(root)
    on_stack.add(root)
    work = [(root, iter(sorted(successors[root])))]
    while work:
      node, children = work[-1]
      child = next(children, None)
      if child is None:
        work.pop()
        if work:
          parent = work[-1][0]
          low[parent] = min(low[parent], low[node])
        if low[node] == index[node]:
          components.append(_pop_component(stack, on_stack, node))
      elif child not in index:
        index[child] = low[child] = len(index)
        stack.append(child)
        on_stack.add(child)
        work.append((child, iter(sorted(successors[child]))))
      elif child in on_stack:
        low[node] = min(low[node], index[child])
  return components


def _pop_component(
    stack: list[str], on_stack: set[str], root: str
) -> tuple[str, ...]:
  """Pops the component of `root` off the Tarjan stack; returns it sorted."""
  component: list[str] = []
  while not component or component[-1] != root:
    member = stack.pop()
    on_stack.discard(member)
    component.append(member)
  return tuple(sorted(component))


def _waves(
    components: Sequence[tuple[str, ...]],
    component_of: Mapping[str, int],
    edges: Iterable[table_projection.TableEdge],
) -> _Groups:
  """Returns the tables at each dependency level.

  Args:
    components: The components, in reverse topological order.
    component_of: The index in `components` of each table.
    edges: The active edges.
  """
  upstream: collections.defaultdict[int, set[int]] = collections.defaultdict(
      set
  )
  for edge in edges:
    src, dst = component_of[edge.src_id], component_of[edge.dst_id]
    if src != dst:
      upstream[dst].add(src)
  wave_of: dict[int, int] = {}
  # Upstream components come later in `components`, so they are done first.
  for number in reversed(range(len(components))):
    wave_of[number] = 1 + max(
        (wave_of[src] for src in upstream[number]), default=-1
    )
  tables: collections.defaultdict[int, list[str]] = collections.defaultdict(
      list
  )
  for number, component in enumerate(components):
    tables[wave_of[number]] += component
  return tuple(tuple(sorted(tables[wave])) for wave in range(len(tables)))


def _classify(
    components: Iterable[tuple[str, ...]],
    component_of: Mapping[str, int],
    edges: Iterable[table_projection.TableEdge],
) -> tuple[_Groups, _Groups]:
  """Splits the components of several tables into cycles and sequences.

  Only referenced flows count, as only they make up the active graph. A
  component is a sequential group if one flow writes every one of its edges
  and all its flows run the same code for the same task (one ADF activity
  reached through its definition and its run parameter sets); else a cycle.

  Args:
    components: The components.
    component_of: The index in `components` of each table.
    edges: The active edges.

  Returns:
    The cycles and the sequential groups, each sorted.
  """
  owners: collections.defaultdict[int, set[tuple[str, str | None]]] = (
      collections.defaultdict(set)
  )
  shared: dict[int, set[tuple[str, str]]] = {}
  for edge in edges:
    number = component_of[edge.src_id]
    if number == component_of[edge.dst_id]:
      writers = [w for w in edge.writers if w.referenced]
      owners[number].update(
          (w.unit_id, w.entry_id if w.task_id is None else w.task_id)
          for w in writers
      )
      flows = {w.flow for w in writers}
      shared[number] = shared.get(number, flows) & flows
  cycles: list[tuple[str, ...]] = []
  groups: list[tuple[str, ...]] = []
  for number, component in enumerate(components):
    if len(component) > 1:
      sequence = len(owners[number]) == 1 and bool(shared.get(number))
      (groups if sequence else cycles).append(component)
  return tuple(sorted(cycles)), tuple(sorted(groups))
