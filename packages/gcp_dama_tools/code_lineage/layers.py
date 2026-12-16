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

"""Graph roles of the table-level graph (`graph_roles.json`).

`classify` gives each table a graph role from the graph alone:

* `external_source`: no flow writes it, e.g. `samples.tpch.*` or a landing
  path.
* `isolated`: written, with no upstream and no downstream table.
* `entry`: written, every upstream table an external source (or none), and
  not isolated. An entry table may have no downstream table, e.g.
  `raw_app_logs` written from a landing path that nothing reads.
* `terminal`: written, at least one written upstream table, no downstream
  table.
* `intermediate`: everything else. A table built from an entry table is
  intermediate even if its name says bronze, e.g. `raw_account_balances` read
  from `raw_users`.

Graph roles say where a table sits in the graph, not which medallion tier a
team chose. The entry, intermediate and terminal roles keep a deprecated
medallion alias (`MEDALLION_ALIAS`: bronze, silver and gold).

Referenced tables are in scope, and only counted links (`waves.active_edges`,
the edges of referenced flows, as in the dependency levels) give them their
role: a referenced table with no counted link is isolated if code writes it,
else an external source. Unreferenced tables get a role from the whole
projection, and are listed separately.

`name_hint` reads `bronze|raw|brz`, `silver|slv` or `gold|gld` from a table
key, for information only: a name never changes a role.
"""

import collections
from collections.abc import Iterable, Mapping
import dataclasses
import enum
import re
import types

from . import table_projection
from . import waves

VERSION = "2.0"


class Role(enum.StrEnum):
  """The graph role of a table: where it sits in the graph."""

  EXTERNAL_SOURCE = "external_source"
  ENTRY = "entry"
  INTERMEDIATE = "intermediate"
  TERMINAL = "terminal"
  ISOLATED = "isolated"


class Medallion(enum.StrEnum):
  """A medallion tier word, as in a table name or a deprecated role alias."""

  BRONZE = "bronze"
  SILVER = "silver"
  GOLD = "gold"


# The deprecated medallion alias of each graph role that has one.
MEDALLION_ALIAS: Mapping[Role, Medallion] = types.MappingProxyType({
    Role.ENTRY: Medallion.BRONZE,
    Role.INTERMEDIATE: Medallion.SILVER,
    Role.TERMINAL: Medallion.GOLD,
})

# Checked in order on the lower-cased key, with `.` and `/` read as spaces.
# Ported verbatim from the prototype `classify_layers.py`, so the agreement
# figures match it: `^raw_` matches only at the start of the key.
_NAME_RULES = (
    (Medallion.BRONZE, re.compile(r"\b(bronze|raw|brz)\b|_raw_|^raw_|bronze_")),
    (Medallion.SILVER, re.compile(r"\b(silver|slv)\b|silver_|slv_")),
    (Medallion.GOLD, re.compile(r"\b(gold|gld)\b|gold_|gld_")),
)


@dataclasses.dataclass(frozen=True)
class TableLayer:
  """The graph role of one table.

  Attributes:
    dataset_id: The Dataset node.
    role: The graph role.
    name_hint: The medallion tier that the table key suggests, if any.
    dependency_level: The table's dependency level, or None if it is at no
      level.
    referenced: Whether a referenced flow touches the table.
  """

  dataset_id: str
  role: Role
  name_hint: Medallion | None
  dependency_level: int | None
  referenced: bool

  @property
  def agrees(self) -> bool | None:
    """Whether the name hint is the role's medallion alias.

    None without a hint, or for an external source.
    """
    if self.name_hint is None or self.role is Role.EXTERNAL_SOURCE:
      return None
    return MEDALLION_ALIAS.get(self.role) is self.name_hint


@dataclasses.dataclass(frozen=True)
class Layers:
  """The roles of the tables, and the counted links between them.

  Attributes:
    tables: The referenced tables, by Dataset ID.
    unreferenced_tables: The other tables, by Dataset ID.
    upstream: The tables each referenced table reads over counted links.
    downstream: The tables built from each referenced table over counted links.
  """

  tables: Mapping[str, TableLayer]
  unreferenced_tables: Mapping[str, TableLayer]
  upstream: Mapping[str, frozenset[str]]
  downstream: Mapping[str, frozenset[str]]


def classify(
    projection: table_projection.Projection,
    keys: Mapping[str, str],
    wave_order: waves.WaveOrder,
) -> Layers:
  """Gives every table of the projection a role.

  Args:
    projection: The table-level projection.
    keys: The table key of each Dataset, from `lineage_graph.table_keys`.
    wave_order: The dependency levels of the projection.

  Returns:
    The roles and the counted links; see the module docstring.
  """
  in_scope = {
      dataset_id
      for dataset_id, use in projection.datasets.items()
      if use.referenced
  }
  # A referenced flow touches both ends of a counted link, so both are in
  # scope; `_neighbours` raises KeyError if that contract breaks.
  upstream, downstream = _neighbours(in_scope, waves.active_edges(projection))
  all_upstream, all_downstream = _neighbours(
      projection.datasets, projection.edges
  )
  level_of: dict[str, int] = {}
  for number, level in enumerate(wave_order.waves):
    level_of.update(dict.fromkeys(level, number))

  def layer(
      use: table_projection.DatasetUse,
      ups: frozenset[str],
      downs: frozenset[str],
  ) -> TableLayer:
    return TableLayer(
        dataset_id=use.dataset_id,
        role=_role(projection, use, ups, downs),
        name_hint=name_hint(keys[use.dataset_id]),
        dependency_level=level_of.get(use.dataset_id),
        referenced=use.referenced,
    )

  return Layers(
      tables={
          dataset_id: layer(use, upstream[dataset_id], downstream[dataset_id])
          for dataset_id, use in projection.datasets.items()
          if dataset_id in in_scope
      },
      unreferenced_tables={
          dataset_id: layer(
              use, all_upstream[dataset_id], all_downstream[dataset_id]
          )
          for dataset_id, use in projection.datasets.items()
          if dataset_id not in in_scope
      },
      upstream=upstream,
      downstream=downstream,
  )


def name_hint(key: str) -> Medallion | None:
  """Returns the medallion tier that a table key's words suggest, if any.

  Args:
    key: A table key, e.g. `bronze.orders`, `raw_users` or a Dataset ID.
  """
  text = key.lower().replace(".", " ").replace("/", " ")
  for medallion, rule in _NAME_RULES:
    if rule.search(text):
      return medallion
  return None


def layers_json(
    layers: Layers, keys: Mapping[str, str], group_of: Mapping[str, str]
) -> dict[str, object]:
  """Returns the `graph_roles.json` of the graph roles.

  Args:
    layers: The graph roles, from `classify`.
    keys: The table key of each Dataset, from `lineage_graph.table_keys`.
    group_of: The migration group ID of each grouped table, by Dataset ID.

  Returns:
    `version`, `summary` (the count of each role and the name agreement of
    the connected tables), `tables` and `unreferenced_tables`, by table key.
    Each table has its `role` and its deprecated `medallion_alias`.
  """
  tables = layers.tables.values()
  counts = collections.Counter(table.role for table in tables)
  summary: dict[str, object] = {role.value: counts[role] for role in Role}
  connected = [
      table
      for table in tables
      if table.agrees is not None and table.role is not Role.ISOLATED
  ]
  summary["name_agreement"] = {
      "connected_with_hint": len(connected),
      "agree": sum(bool(table.agrees) for table in connected),
  }
  return {
      "version": VERSION,
      "summary": summary,
      "tables": {
          keys[table.dataset_id]: {
              "role": table.role.value,
              "medallion_alias": _value(MEDALLION_ALIAS.get(table.role)),
              "name_hint": _value(table.name_hint),
              "agrees": table.agrees,
              "dependency_level": table.dependency_level,
              "referenced": table.referenced,
              "group": group_of.get(table.dataset_id),
          }
          for table in tables
      },
      "unreferenced_tables": {
          keys[table.dataset_id]: {
              "role": table.role.value,
              "medallion_alias": _value(MEDALLION_ALIAS.get(table.role)),
              "name_hint": _value(table.name_hint),
          }
          for table in layers.unreferenced_tables.values()
      },
  }


def _neighbours(
    tables: Iterable[str], edges: Iterable[table_projection.TableEdge]
) -> tuple[dict[str, frozenset[str]], dict[str, frozenset[str]]]:
  """Returns the upstream and downstream tables of each of `tables`."""
  upstream: dict[str, set[str]] = {table: set() for table in tables}
  downstream: dict[str, set[str]] = {table: set() for table in upstream}
  for edge in edges:
    upstream[edge.dst_id].add(edge.src_id)
    downstream[edge.src_id].add(edge.dst_id)
  return (
      {table: frozenset(ups) for table, ups in upstream.items()},
      {table: frozenset(downs) for table, downs in downstream.items()},
  )


def _role(
    projection: table_projection.Projection,
    use: table_projection.DatasetUse,
    upstream: frozenset[str],
    downstream: frozenset[str],
) -> Role:
  """Returns the graph role of a table with the given neighbours."""
  if not use.writers:
    return Role.EXTERNAL_SOURCE
  if not upstream and not downstream:
    return Role.ISOLATED
  if all(not projection.datasets[table].writers for table in upstream):
    return Role.ENTRY
  if not downstream:
    return Role.TERMINAL
  return Role.INTERMEDIATE


def _value(medallion: Medallion | None) -> str | None:
  """Returns the JSON value of an optional medallion tier."""
  return None if medallion is None else medallion.value
