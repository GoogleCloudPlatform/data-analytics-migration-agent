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

"""Dependency graph helper for Airflow DAG generation."""

from __future__ import annotations

import collections
import re
from typing import Any, NewType

OriginalTaskKey = NewType("OriginalTaskKey", str)
SanitizedTaskId = NewType("SanitizedTaskId", str)
SanitizedDagId = NewType("SanitizedDagId", str)


def sanitize_id(name: str) -> SanitizedTaskId:
  """Converts any string to a valid Python/Airflow lowercase identifier.

  Args:
    name: The raw identifier string to sanitize.

  Returns:
    The sanitized lowercase identifier string.
  """
  sanitized = name.lower()
  sanitized = re.sub(r"[^a-z0-9_]", "_", sanitized)
  sanitized = re.sub(r"_+", "_", sanitized).strip("_")
  if sanitized and sanitized[0].isdigit():
    return SanitizedTaskId(f"task_{sanitized}")
  return SanitizedTaskId(sanitized)


class DependencyGraph:
  """Helper class to validate DAG and construct Airflow bitshifts."""

  def __init__(self, tasks: list[dict[str, Any]]):
    """Initializes a new DependencyGraph instance.

    Args:
      tasks: A list of raw Databricks job task definitions.

    Raises:
      ValueError: If a task is missing 'task_key', or if a dependency is missing
        'task_key' or refers to a non-existent task.
    """
    self.tasks = tasks
    self.adj_list: dict[SanitizedTaskId, list[SanitizedTaskId]] = (
        collections.defaultdict(list)
    )
    self.in_degree: dict[SanitizedTaskId, int] = collections.defaultdict(int)
    self.task_map: dict[SanitizedTaskId, dict[str, Any]] = {}
    self.sanitized_id_map: dict[OriginalTaskKey, SanitizedTaskId] = {}

    self._initialize_maps()
    self._build_graph()

  def _initialize_maps(self) -> None:
    """Initializes maps and sanitizes IDs.

    Raises:
      ValueError: If a task is missing 'task_key'.
    """
    for task in self.tasks:
      original_task_key_str: str | None = task.get("task_key")
      if not original_task_key_str:
        raise ValueError("Task is missing 'task_key'.")
      original_task_key = OriginalTaskKey(original_task_key_str)
      sanitized_task_id = sanitize_id(original_task_key_str)
      self.sanitized_id_map[original_task_key] = sanitized_task_id
      self.task_map[sanitized_task_id] = task

  def _build_graph(self) -> None:
    """Builds dependency graph using sanitized IDs.

    Raises:
      ValueError: If a dependency is missing 'task_key' or refers to a
        non-existent task.
    """
    for task in self.tasks:
      original_key_str = task["task_key"]
      original_key = OriginalTaskKey(original_key_str)
      task_id: SanitizedTaskId = self.sanitized_id_map[original_key]
      depends_on: list[dict[str, Any]] = task.get("depends_on", [])
      for dep in depends_on:
        dep_raw_id_str: str | None = dep.get("task_key")
        if not dep_raw_id_str:
          raise ValueError(
              f"Dependency of task '{original_key_str}' is missing 'task_key'."
          )
        dep_raw_id = OriginalTaskKey(dep_raw_id_str)
        if dep_raw_id not in self.sanitized_id_map:
          raise ValueError(
              f"Task '{original_key_str}' depends on non-existent task "
              f"'{dep_raw_id_str}'."
          )
        dep_id: SanitizedTaskId = self.sanitized_id_map[dep_raw_id]
        self.adj_list[dep_id].append(task_id)
        self.in_degree[task_id] += 1

  def detect_cycle(self) -> bool:
    """Detects circular dependencies in the task relationship graph.

    Returns:
      True if a circular dependency is detected, False otherwise.
    """
    visiting: set[SanitizedTaskId] = set()
    visited: set[SanitizedTaskId] = set()

    def has_cycle(u: SanitizedTaskId) -> bool:
      visiting.add(u)

      for v in self.adj_list.get(u, []):
        if v in visiting:
          return True  # Cycle detected
        if v not in visited and has_cycle(v):
          return True

      visiting.remove(u)
      visited.add(u)
      return False

    return any(
        node not in visited and has_cycle(node) for node in self.task_map
    )

  def generate_bitshifts(self) -> list[str]:
    """Generates clean Airflow bitshift strings for task dependencies.

    Returns:
      A list of topological Airflow bitshift operator strings.
    """
    bitshifts: list[str] = []
    for task in self.tasks:
      original_key = OriginalTaskKey(task["task_key"])
      t_id = self.sanitized_id_map[original_key]
      depends_on = task.get("depends_on", [])
      if not depends_on:
        continue

      parents = [
          self.sanitized_id_map[OriginalTaskKey(p["task_key"])]
          for p in depends_on
      ]
      if len(parents) == 1:
        bitshifts.append(f"{parents[0]} >> {t_id}")
      else:
        parents_str = ", ".join(parents)
        bitshifts.append(f"[{parents_str}] >> {t_id}")
    return bitshifts
