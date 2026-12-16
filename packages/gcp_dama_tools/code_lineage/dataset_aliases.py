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

"""Alias groups of Datasets that share a storage location (design §5.1, §5.3).

`alias_map` derives the groups from the store; nothing is stored. Two Datasets
are one physical table when active `LOCATED_AT` evidence or equal normalized
locations connect them. Cloud URIs match across workspaces; DBFS locations
(`dbfs:/...`, `/dbfs/...`, `/...`) match only inside one workspace, the one in
the `LOCATED_AT` payload or the one of the CodeUnit that reads or writes the
path. Only equal locations merge: a parent or child directory is another table.
Bare roots, scrubbed hosts and locations that more than `MAX_NAMES_PER_LOCATION`
table names share are never identity keys. Each group is keyed by its canonical
member: a UC table, else a Hive table, else a cloud path, else a DBFS path, then
the smallest ID.
"""

import collections
from collections.abc import Mapping
import dataclasses
import enum
import types

import duckdb

from . import ids
from . import model

_ACTIVE = model.EvidenceStatus.ACTIVE.value
_PATH = "path:"
_TABLE = "hms:"
_UC_TABLE = "hms:uc:"
_DBFS = "dbfs:"
_CLOUD_SCHEMES = frozenset("abfss abfs wasbs wasb s3 s3a s3n gs adl".split())
# DBFS directories that hold many tables; never one table's location.
_DBFS_ROOTS = frozenset({"dbfs:/", "dbfs:/mnt", "dbfs:/user/hive/warehouse"})
# A host that an anonymised export replaced, e.g. `[REDACTED_EMAIL]`.
_SCRUBBED_HOST = "[redacted"
# A location that more distinct `schema.table` names share is not one table's.
MAX_NAMES_PER_LOCATION = 5
# The source of a link between two spellings of one location (no evidence).
SAME_LOCATION = "same_location"
# The sources of `LOCATED_AT` rows without a `source` payload: S4's exports of
# a workspace and of a UC metastore (no `workspace_id`).
_EXPORT_SOURCE = "metastore_export"
_UC_EXPORT_SOURCE = "uc_export"
# `AliasMap.counts` keys.
DROPPED_BARE_ROOT_LINKS = "dropped_bare_root_links"
DROPPED_UNPARSED_LINKS = "dropped_unparsed_links"
DROPPED_SHARED_LOCATIONS = "dropped_shared_locations"
DROPPED_SCRUBBED_LINKS = "dropped_scrubbed_links"
COUNT_KEYS = (
    DROPPED_BARE_ROOT_LINKS,
    DROPPED_UNPARSED_LINKS,
    DROPPED_SHARED_LOCATIONS,
    DROPPED_SCRUBBED_LINKS,
)
_LOCATED_AT_SQL = f"""
    SELECT e.src_id, n.name, e.dst_id, json_exists(e.payload, '$.workspace_id'),
      e.payload->>'workspace_id', e.payload->>'source', e.evidence_id, e.file,
      e.line
    FROM evidence e LEFT JOIN node n ON n.id = e.src_id
    WHERE e.status = '{_ACTIVE}'
      AND e.edge_kind = '{model.EdgeKind.LOCATED_AT.value}'
    ORDER BY e.evidence_id
"""
# The `path:` Datasets that each CodeUnit reads or writes.
PATH_ACCESS_SQL = f"""
    SELECT DISTINCT src_id, dst_id FROM evidence
    WHERE status = '{_ACTIVE}' AND edge_kind IN ('READS', 'WRITES')
      AND starts_with(dst_id, '{_PATH}')
    ORDER BY src_id, dst_id
"""

# The workspace (or export) a location is scoped to (None: every workspace)
# and its normalized form.
LocationKey = tuple[str | None, str]
# A union-find node: a table ID or a location key.
_Node = str | LocationKey


class _Reach(enum.Enum):
  """Which Datasets a normalized location can be shared by."""

  CLOUD = "cloud"  # Any workspace's.
  SCRUBBED = "scrubbed"  # None: a cloud URI with a scrubbed host.
  DBFS = "dbfs"  # One workspace's.
  BARE = "bare"  # None: a container, bucket or DBFS root.


@dataclasses.dataclass(frozen=True, kw_only=True)
class AliasLink:
  """Why two members of a group are one table.

  Attributes:
    src_id: The Dataset the link starts at, e.g. a located table.
    dst_id: The Dataset it links to, e.g. the table's `path:` Dataset.
    source: Where the link comes from: the `LOCATED_AT` payload's `source`,
      `metastore_export` or `uc_export` (a workspace's or a UC metastore's
      export), or `same_location` (two spellings of a location).
    evidence_id: The `LOCATED_AT` evidence row; None for `same_location`.
    file: The evidence file, if any.
    line: The evidence line, if any.
  """

  src_id: str
  dst_id: str
  source: str
  evidence_id: str | None = None
  file: str | None = None
  line: int | None = None


# A `LOCATED_AT` link, with the union-find nodes of its source and location.
_Located = tuple[_Node, LocationKey, AliasLink]


@dataclasses.dataclass(frozen=True)
class _LocatedRow:
  """One `_LOCATED_AT_SQL` row, in column order."""

  src_id: str
  src_name: str | None
  dst_id: str
  has_workspace_id: bool
  workspace_id: str | None
  source: str | None
  evidence_id: str
  file: str | None
  line: int | None


@dataclasses.dataclass(frozen=True)
class AliasGroup:
  """Datasets that are one physical table.

  Attributes:
    canonical_id: The member that the table projection keys the group by.
    member_ids: Every member, the canonical one included, sorted.
    links: The links that connect the members, sorted.
  """

  canonical_id: str
  member_ids: tuple[str, ...]
  links: tuple[AliasLink, ...]


@dataclasses.dataclass(frozen=True)
class AliasMap:
  """The alias groups of a store.

  Attributes:
    groups: The groups of two or more members, by canonical ID.
    canonical_of: The canonical ID of each grouped table ID and location key.
    counts: The `COUNT_KEYS` counts of the `LOCATED_AT` rows and locations that
      the guards dropped.
  """

  groups: Mapping[str, AliasGroup]
  canonical_of: Mapping[str | LocationKey, str]
  counts: Mapping[str, int]

  def canonical(self, dataset_id: str, workspace_id: str | None) -> str:
    """Returns the canonical ID of a Dataset as `workspace_id` sees it.

    Args:
      dataset_id: A table or `path:` Dataset ID.
      workspace_id: The workspace that reads or writes the Dataset. With None, a
        DBFS `path:` Dataset is returned unchanged, because a DBFS path has no
        location key without a workspace; table IDs and cloud URIs still map to
        their canonical member.
    """
    if not dataset_id.startswith(_PATH):
      return self.canonical_of.get(dataset_id, dataset_id)
    key = location_key(dataset_id.removeprefix(_PATH), workspace_id)
    return dataset_id if key is None else self.canonical_of.get(key, dataset_id)


# The alias map of a store without `LOCATED_AT` evidence or path accesses.
NO_ALIASES = AliasMap(
    groups=types.MappingProxyType({}),
    canonical_of=types.MappingProxyType({}),
    counts=types.MappingProxyType(dict.fromkeys(COUNT_KEYS, 0)),
)


def workspace_of(node_id: str) -> str | None:
  """Returns the workspace ID of a `ws:<id>/...` node ID, else None."""
  if not node_id.startswith("ws:"):
    return None
  return node_id.removeprefix("ws:").partition("/")[0]


def location_key(uri: str, workspace_id: str | None) -> LocationKey | None:
  """Returns the scope and normalized form of a storage location.

  Args:
    uri: A cloud URI (`abfss://c@a/x`), or a DBFS path as `dbfs:/x`, `/dbfs/x`
      or `/x`.
    workspace_id: The workspace that reads, writes or exports the location.

  Returns:
    `(None, uri)` for a cloud URI, with the scheme and host lower-cased, runs
    of slashes in the path made one and no trailing slash;
    `(workspace_id, "dbfs:/x")` for a DBFS path; None for a scrubbed cloud host
    (`[REDACTED...]`), a container, bucket or DBFS root (`dbfs:/`, `dbfs:/mnt`,
    `dbfs:/user/hive/warehouse`), any other value (`jdbc:...`, a relative path)
    and a DBFS location without a workspace.
  """
  classified = _classify(uri)
  if classified is None:
    return None
  reach, location = classified
  if reach in (_Reach.BARE, _Reach.SCRUBBED):
    return None
  if reach is _Reach.CLOUD:
    return None, location
  return None if workspace_id is None else (workspace_id, location)


def cloud_uri(uri: str) -> str | None:
  """Returns a cloud URI as `location_key` normalizes it, roots included.

  None for a scrubbed cloud host (`[REDACTED...]`), a DBFS path, or a value
  that is not a cloud URI (`jdbc://...`, a URI without a host).

  Args:
    uri: The value, e.g. the source of a `dbutils.fs.mount`.
  """
  classified = _classify(uri)
  if classified is None or classified[1].startswith(_DBFS):
    return None
  host = classified[1].partition("://")[2].partition("/")[0]
  return None if _SCRUBBED_HOST in host else classified[1]


def _classify(uri: str) -> tuple[_Reach, str] | None:
  """Returns the reach and the form in `location_key` of a location, if any.

  Args:
    uri: The location as written.

  Returns:
    `(reach, location)` for a cloud URI or DBFS path, in the normalized forms
    `location_key` documents. None for a cloud URI without a host, a value that
    is neither a cloud URI nor an absolute or `dbfs:` path (`jdbc:...`, a
    relative path), and a DBFS path that `ids.normalize_dbfs_path` rejects.
  """
  text = uri.strip()
  scheme, sep, rest = text.partition("://")
  if sep and scheme.lower() in _CLOUD_SCHEMES:
    host, _, path = rest.partition("/")
    if not host:
      return None
    host = host.lower()
    root = f"{scheme.lower()}://{host}"
    if not (parts := "/".join(part for part in path.split("/") if part)):
      return _Reach.BARE, root
    reach = _Reach.SCRUBBED if _SCRUBBED_HOST in host else _Reach.CLOUD
    return reach, f"{root}/{parts}"
  if text[: len(_DBFS)].lower() == _DBFS:
    text = _DBFS + text[len(_DBFS) :]
  elif not text.startswith("/"):
    return None
  try:
    location = _DBFS + ids.normalize_dbfs_path(text)
  except ValueError:
    return None
  return (_Reach.BARE if location in _DBFS_ROOTS else _Reach.DBFS), location


def _located_links(
    conn: duckdb.DuckDBPyConnection,
) -> tuple[list[_Located], collections.Counter[str]]:
  """Returns the `LOCATED_AT` links that pass the guards, and `COUNT_KEYS`.

  Args:
    conn: A connection to the store whose active `LOCATED_AT` evidence is read.

  Raises:
    ValueError: If a row does not link a Dataset to a `path:` Dataset, puts a
      table on DBFS without a `workspace_id` payload key, or locates a table
      that has no node; the message names the evidence ID.
  """
  counts = collections.Counter(dict.fromkeys(COUNT_KEYS, 0))
  located: list[_Located] = []
  names_at: collections.defaultdict[LocationKey, set[tuple[str, ...]]] = (
      collections.defaultdict(set)
  )
  rows = conn.execute(_LOCATED_AT_SQL).fetchall()
  for row in (_LocatedRow(*values) for values in rows):
    src_id, dst_id, ws_id = row.src_id, row.dst_id, row.workspace_id
    is_path_src = src_id.startswith(_PATH)
    if (not is_path_src and not src_id.startswith(_TABLE)) or (
        not dst_id.startswith(_PATH)
    ):
      raise ValueError(
          f"LOCATED_AT evidence {row.evidence_id} links {src_id!r} to"
          f" {dst_id!r}; expected a Dataset and a path: Dataset"
      )
    if not is_path_src and row.src_name is None:
      raise ValueError(
          f"LOCATED_AT evidence {row.evidence_id} locates {src_id!r}, which"
          " has no node"
      )
    location = dst_id.removeprefix(_PATH)
    classified = _classify(location)
    if classified is None:
      counts[DROPPED_UNPARSED_LINKS] += 1
      continue
    reach, _ = classified
    if reach is _Reach.BARE:
      counts[DROPPED_BARE_ROOT_LINKS] += 1
      continue
    if reach is _Reach.SCRUBBED:
      counts[DROPPED_SCRUBBED_LINKS] += 1
      continue
    if reach is _Reach.DBFS and not row.has_workspace_id:
      raise ValueError(
          f"LOCATED_AT evidence {row.evidence_id} puts {src_id!r} on DBFS"
          f" {location!r} without a workspace_id payload"
      )
    dst_key = location_key(location, ws_id)
    # A table's `schema.table` tail, for the shared-location guard.
    tail: tuple[str, ...] | None = None
    if is_path_src:
      src: _Node | None = location_key(src_id.removeprefix(_PATH), ws_id)
    else:
      src = src_id
      tail = tuple(ids.split_identifier(row.src_name or "")[-2:])
    if dst_key is None or src is None:
      continue
    if tail is not None:
      names_at[dst_key].add(tail)
    link = AliasLink(
        src_id=src_id,
        dst_id=dst_id,
        source=row.source
        or (_EXPORT_SOURCE if ws_id is not None else _UC_EXPORT_SOURCE),
        evidence_id=row.evidence_id,
        file=row.file,
        line=row.line,
    )
    located.append((src, dst_key, link))
  # A location that many unrelated tables carry links none of them.
  shared = {
      key
      for key, names in names_at.items()
      if len(names) > MAX_NAMES_PER_LOCATION
  }
  counts[DROPPED_SHARED_LOCATIONS] = len(shared)
  kept = [(src, key, link) for src, key, link in located if key not in shared]
  return kept, counts


def alias_map(conn: duckdb.DuckDBPyConnection) -> AliasMap:
  """Returns the alias groups of the active evidence of a store.

  Args:
    conn: A connection whose default database is the store, e.g.
      `GraphStore.connection`.

  Raises:
    ValueError: If a `LOCATED_AT` row is malformed; see `_located_links`.
  """
  parent: dict[_Node, _Node] = {}

  def find(node: _Node) -> _Node:
    root = parent.setdefault(node, node)
    while root != parent[root]:
      root = parent[root]
    while node != root:
      parent[node], node = root, parent[node]
    return root

  paths_at: collections.defaultdict[LocationKey, set[str]] = (
      collections.defaultdict(set)
  )
  links: list[tuple[LocationKey, AliasLink]] = []
  # Each `LOCATED_AT` link joins its table (or path) and its location.
  located, counts = _located_links(conn)
  for src, dst_key, link in located:
    if isinstance(src, tuple):
      paths_at[src].add(link.src_id)
    paths_at[dst_key].add(link.dst_id)
    parent[find(src)] = find(dst_key)
    links.append((dst_key, link))
  # Paths that code reads or writes, scoped to the CodeUnit's workspace.
  for unit_id, dataset_id in conn.execute(PATH_ACCESS_SQL).fetchall():
    key = location_key(dataset_id.removeprefix(_PATH), workspace_of(unit_id))
    if key is not None:
      paths_at[key].add(dataset_id)
  for key, path_ids in paths_at.items():
    find(key)
    first, *others = sorted(path_ids)
    links.extend(
        (key, AliasLink(src_id=other, dst_id=first, source=SAME_LOCATION))
        for other in others
    )
  # Components of two or more members are groups; a shared canonical path
  # (one DBFS path ID in several workspaces) joins their groups.
  members: collections.defaultdict[_Node, set[str]] = collections.defaultdict(
      set
  )
  for node in list(parent):
    members[find(node)].update(
        paths_at[node] if isinstance(node, tuple) else (node,)
    )
  canonical_of_root: dict[_Node, str] = {}
  group_members: collections.defaultdict[str, set[str]] = (
      collections.defaultdict(set)
  )
  for root, member_ids in members.items():
    if len(member_ids) > 1:
      canonical = min(member_ids, key=_canonical_rank)
      canonical_of_root[root] = canonical
      group_members[canonical] |= member_ids
  group_links: collections.defaultdict[str, set[AliasLink]] = (
      collections.defaultdict(set)
  )
  for key, link in links:
    if (canonical := canonical_of_root.get(find(key))) is not None:
      group_links[canonical].add(link)
  return AliasMap(
      groups=types.MappingProxyType({
          canonical: AliasGroup(
              canonical,
              tuple(sorted(member_ids)),
              tuple(sorted(group_links[canonical], key=_link_order)),
          )
          for canonical, member_ids in sorted(group_members.items())
      }),
      canonical_of=types.MappingProxyType({
          node: canonical_of_root[find(node)]
          for node in parent
          if find(node) in canonical_of_root
      }),
      counts=types.MappingProxyType(dict(counts)),
  )


def _canonical_rank(dataset_id: str) -> tuple[int, str]:
  """Ranks UC tables first, Hive tables, cloud paths, DBFS paths, then by ID."""
  if dataset_id.startswith(_UC_TABLE):
    return 0, dataset_id
  if dataset_id.startswith(_TABLE):
    return 1, dataset_id
  classified = _classify(dataset_id.removeprefix(_PATH))
  is_cloud = classified is not None and classified[0] is _Reach.CLOUD
  return (2 if is_cloud else 3), dataset_id


def _link_order(link: AliasLink) -> tuple[str, str, str, str]:
  """Sorts links by their Datasets, source and evidence ID."""
  return link.src_id, link.dst_id, link.source, link.evidence_id or ""
