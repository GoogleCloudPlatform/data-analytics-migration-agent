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

"""DAG execution planner for handling table dependencies and cycles."""

from __future__ import annotations

import collections
from collections.abc import Mapping, Sequence, Set as AbstractSet
import dataclasses
import heapq
import logging
from typing import NamedTuple

from . import config

logger = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True)
class BackfillInstruction:
  """Instruction for backfilling a cyclic foreign key column after generation.

  Attributes:
    target_table: Name of the table to backfill.
    target_column: Column name to populate with foreign key values.
    source_reference: Full reference in 'table.column' format.
  """

  target_table: str
  target_column: str
  source_reference: str


@dataclasses.dataclass(frozen=True)
class ExecutionPlan:
  """Execution plan containing ordered tables and backfill instructions.

  Attributes:
    ordered_tables: Tables topologically ordered by generation dependencies.
    backfills: Instructions for backfilling columns involved in broken cycles.
    skip_columns_by_table: Columns to skip during initial table generation.
  """

  ordered_tables: list[config.TableConfig]
  backfills: list[BackfillInstruction]
  skip_columns_by_table: dict[str, list[str]]


class DependencyEdge(NamedTuple):
  """Represents a foreign key dependency edge between tables.

  Attributes:
    child_table: Name of the dependent table containing the FK column.
    parent_table: Name of the referenced parent table.
    column_name: Name of the FK column in child_table.
    source_reference: Full reference string in 'parent_table.column' format.
  """

  child_table: str
  parent_table: str
  column_name: str
  source_reference: str


def _find_break_edge(
    remaining_nodes: AbstractSet[str],
    table_config_by_name: Mapping[str, config.TableConfig],
    broken_edges: AbstractSet[DependencyEdge],
) -> DependencyEdge | None:
  """Finds a foreign key edge to break a cycle, preferring nullable foreign keys.

  Args:
    remaining_nodes: Set of table names with remaining dependency in-degrees.
    table_config_by_name: Mapping of table names to TableConfig models.
    broken_edges: Set of already broken DependencyEdge items.

  Returns:
    DependencyEdge model if an edge is found, None otherwise.
  """
  candidates: list[tuple[bool, DependencyEdge]] = []
  for node in remaining_nodes:
    table = table_config_by_name[node]
    for col in table.columns:
      if (
          col.primary_key
          or col.generator != config.GeneratorType.FOREIGN_KEY
          or not col.references
      ):
        continue

      ref_table = col.referenced_table
      if not ref_table or ref_table not in remaining_nodes:
        continue

      edge = DependencyEdge(
          child_table=node,
          parent_table=ref_table,
          column_name=col.name,
          source_reference=col.references,
      )
      if edge in broken_edges:
        continue

      candidates.append((col.null_rate > 0, edge))

  if not candidates:
    return None

  # Prioritize nullable FKs (True > False), with deterministic tie-breaking.
  return min(
      candidates,
      key=lambda item: (
          not item[0],
          item[1].child_table,
          item[1].column_name,
      ),
  )[1]


def _build_dependency_graph(
    datagen_config: config.DataGenConfig,
    broken_edges: AbstractSet[DependencyEdge],
) -> tuple[dict[str, set[str]], dict[str, int]]:
  """Builds dependency graph and calculates in-degrees.

  Args:
    datagen_config: Main DataGenConfig containing all tables and columns.
    broken_edges: Set of DependencyEdge items to ignore.

  Returns:
    A tuple of (dependent_tables_by_parent, in_degree_by_table).
  """
  dependent_tables_by_parent: collections.defaultdict[str, set[str]] = (
      collections.defaultdict(set)
  )
  in_degree_by_table: dict[str, int] = {
      table.name: 0 for table in datagen_config.tables
  }
  valid_table_names = set(in_degree_by_table)

  for table in datagen_config.tables:
    for col in table.columns:
      if (
          col.generator != config.GeneratorType.FOREIGN_KEY
          or not col.references
      ):
        continue

      ref_table = col.referenced_table or ""
      if ref_table not in valid_table_names:
        raise ValueError(
            f"Table '{table.name}' column '{col.name}' references unknown"
            f" table '{ref_table}'."
        )
      if ref_table == table.name:
        continue

      edge = DependencyEdge(
          child_table=table.name,
          parent_table=ref_table,
          column_name=col.name,
          source_reference=col.references,
      )
      if edge in broken_edges:
        continue

      if table.name not in dependent_tables_by_parent[ref_table]:
        dependent_tables_by_parent[ref_table].add(table.name)
        in_degree_by_table[table.name] += 1

  return dependent_tables_by_parent, in_degree_by_table


def _topological_sort(
    tables: Sequence[config.TableConfig],
    dependent_tables_by_parent: Mapping[str, AbstractSet[str]],
    in_degree_by_table: Mapping[str, int],
) -> tuple[list[config.TableConfig], set[str]]:
  """Performs Kahn's algorithm with min-heap for deterministic ordering.

  Args:
    tables: Table configs to sort.
    dependent_tables_by_parent: Mapping from parent table to dependent children.
    in_degree_by_table: Mapping from table name to incoming dependency count.

  Returns:
    A tuple of (ordered_tables, remaining_nodes).
  """
  table_config_by_name = {table.name: table for table in tables}
  in_degree = {
      table.name: in_degree_by_table.get(table.name, 0) for table in tables
  }
  queue = [table.name for table in tables if in_degree[table.name] == 0]
  heapq.heapify(queue)

  ordered_tables: list[config.TableConfig] = []
  while queue:
    current_table = heapq.heappop(queue)
    ordered_tables.append(table_config_by_name[current_table])

    for neighbor_table in dependent_tables_by_parent.get(current_table, ()):
      in_degree[neighbor_table] -= 1
      if in_degree[neighbor_table] == 0:
        heapq.heappush(queue, neighbor_table)

  remaining_nodes = {name for name, degree in in_degree.items() if degree > 0}
  return ordered_tables, remaining_nodes


def get_execution_plan(datagen_config: config.DataGenConfig) -> ExecutionPlan:
  """Determines execution plan including table order and backfills.

  Args:
    datagen_config: Main configuration model with table definitions.

  Returns:
    ExecutionPlan with ordered tables, backfills, and skipped columns.

  Raises:
    ValueError: If a circular dependency cannot be broken by foreign keys.
  """
  table_config_by_name = {table.name: table for table in datagen_config.tables}
  broken_edges: set[DependencyEdge] = set()
  backfills: list[BackfillInstruction] = []
  skip_columns_by_table: collections.defaultdict[str, list[str]] = (
      collections.defaultdict(list)
  )

  while True:
    dependent_tables_by_parent, in_degree_by_table = _build_dependency_graph(
        datagen_config, broken_edges
    )
    ordered_tables, remaining_nodes = _topological_sort(
        datagen_config.tables, dependent_tables_by_parent, in_degree_by_table
    )

    if not remaining_nodes:
      return ExecutionPlan(
          ordered_tables=ordered_tables,
          backfills=backfills,
          skip_columns_by_table=dict(skip_columns_by_table),
      )

    break_edge = _find_break_edge(
        remaining_nodes, table_config_by_name, broken_edges
    )
    if not break_edge:
      raise ValueError(
          "Circular dependency detected but could not find any foreign key to"
          " break."
      )

    logger.info(
        "Breaking cyclic dependency: %s.%s -> %s",
        break_edge.child_table,
        break_edge.column_name,
        break_edge.source_reference,
    )

    broken_edges.add(break_edge)
    backfills.append(
        BackfillInstruction(
            target_table=break_edge.child_table,
            target_column=break_edge.column_name,
            source_reference=break_edge.source_reference,
        )
    )
    skip_columns_by_table[break_edge.child_table].append(break_edge.column_name)
