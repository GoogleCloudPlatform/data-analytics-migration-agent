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

"""Candidate Datasets for the table templates that S2 left unresolved (§5.3).

`known_datasets` indexes the tables the store and the metastore exports know
exist, under their canonical alias (`dataset_aliases`). `unresolved_templates`
lists the table templates with a level-U `BINDS` and no access on some path.
`match` lists the known tables a template could name under its paths'
metastore keys: `exact` when only its `USE` session has holes, `pattern` with
`*` per hole (inside one name part), and `fuzzy` when its table part is close
to a known one. The S5 resolver reads them; they never merge nodes.
`match_all` matches many templates, once per distinct name, session, keys and
UC key.
"""

import bisect
import collections
from collections.abc import Iterable, Iterator, Mapping, Sequence
import dataclasses
import difflib
import enum
import json
import math
import re
import types

from . import binding
from . import dataset_aliases
from . import ids
from . import model
from . import python_extractor
from . import sql_extractor
from . import store

MAX_CANDIDATES = 20
MAX_FUZZY = 5
MIN_FUZZY_RATIO = 0.85
# A hole of a name or session pattern, in the glob `match` builds.
_HOLE = "\x00"
_ACTIVE = model.EvidenceStatus.ACTIVE.value
# The Template attrs that `match` reads.
_MATCH_ATTRS = (
    "pattern",
    sql_extractor.CURRENT_CATALOG,
    sql_extractor.CURRENT_DATABASE,
)
# Tables written by code (DLT targets included; not by an LLM) or seen in S3
# runs or query history (not S2 static reads on ADF run paths).
_KNOWN_SQL = f"""
    SELECT DISTINCT n.id, n.attrs->>'metastore_key', n.name
    FROM node n JOIN evidence e ON e.dst_id = n.id
    WHERE e.status = '{_ACTIVE}' AND e.kind <> '{model.EvidenceKind.LLM.value}'
      AND (e.edge_kind = '{model.EdgeKind.WRITES.value}'
        OR (e.stage = '{model.StageName.S3_RUN_EVIDENCE.value}'
          AND e.kind IN ('{model.EvidenceKind.RUN_OBSERVED.value}',
            '{model.EvidenceKind.QUERY_HISTORY.value}')))
      AND n.kind = '{model.NodeKind.DATASET.value}'
      AND starts_with(n.id, 'hms:')
    ORDER BY n.id
"""
# The paths on which a table template has unfilled holes and no access.
_UNRESOLVED_SQL = f"""
    SELECT b.dst_id, b.path_id, p.metastore_key, CAST(t.attrs AS VARCHAR)
    FROM evidence b JOIN node t ON t.id = b.dst_id
    LEFT JOIN invocation_path p ON p.path_id = b.path_id
    WHERE b.status = '{_ACTIVE}'
      AND b.edge_kind = '{model.EdgeKind.BINDS.value}'
      AND b.level = '{model.Level.U.value}'
      AND b.stage = '{model.StageName.S2_STATIC_BINDING.value}'
      AND (t.attrs->>'kind') = '{python_extractor.TemplateKind.TABLE.value}'
      AND NOT EXISTS (
        SELECT 1 FROM evidence a
        WHERE a.status = '{_ACTIVE}' AND a.path_id = b.path_id
          AND a.edge_kind IN ('{model.EdgeKind.READS.value}',
            '{model.EdgeKind.WRITES.value}')
          AND (a.payload->>'template_id') = b.dst_id)
    ORDER BY b.dst_id, b.path_id
"""


class Match(enum.StrEnum):
  """How a candidate matches a template, from best to worst."""

  EXACT = "exact"
  PATTERN = "pattern"
  FUZZY = "fuzzy"


_MATCH_RANK = types.MappingProxyType({m: rank for rank, m in enumerate(Match)})


@dataclasses.dataclass(frozen=True, kw_only=True)
class Candidate:
  """A known table that a template may name.

  Attributes:
    dataset_id: The canonical Dataset ID of the table.
    metastore_key: The key it matched under: one of the template's paths' keys,
      or the workspace's UC key for a 3-part name.
    match: How it matches.
    score: 1.0 for `exact` and `pattern`; the `difflib` ratio for `fuzzy`.
  """

  dataset_id: str
  metastore_key: str
  match: Match
  score: float


@dataclasses.dataclass(frozen=True)
class KnownDatasets:
  """Known tables by metastore key and table part.

  Attributes:
    tables: The canonical ID and name parts of each table, by (key, table part).
    table_parts: The distinct table parts of each key, sorted by length.
  """

  tables: Mapping[tuple[str, str], tuple[tuple[str, tuple[str, ...]], ...]]
  table_parts: Mapping[str, tuple[str, ...]]

  @classmethod
  def of(cls, rows: Iterable[tuple[str, str, str]]) -> "KnownDatasets":
    """Indexes `(dataset_id, metastore_key, name)` rows, e.g. `db.t` names."""
    tables: collections.defaultdict[
        tuple[str, str], set[tuple[str, tuple[str, ...]]]
    ] = collections.defaultdict(set)
    for dataset_id, key, name in rows:
      parts = tuple(ids.split_identifier(name))
      tables[(key, parts[-1])].add((dataset_id, parts))
    table_parts: collections.defaultdict[str, list[str]] = (
        collections.defaultdict(list)
    )
    for key, table in sorted(tables, key=lambda k: (k[0], len(k[1]), k[1])):
      table_parts[key].append(table)
    return cls(
        types.MappingProxyType(
            {k: tuple(sorted(found)) for k, found in tables.items()}
        ),
        types.MappingProxyType({k: tuple(v) for k, v in table_parts.items()}),
    )


@dataclasses.dataclass(frozen=True)
class UnresolvedTemplate:
  """A table template that S2 left unresolved on some paths.

  Attributes:
    template_id: The Template node ID, `ws:<id>/...#t:...`.
    attrs: Its attrs: the name `pattern` and the `USE` session patterns.
    metastore_keys: The distinct metastore keys of those paths, sorted.
  """

  template_id: str
  attrs: Mapping[str, object]
  metastore_keys: tuple[str, ...]


def known_datasets(
    graph: store.GraphStore, export_tables: Iterable[model.Node]
) -> KnownDatasets:
  """Returns the known tables, each under its canonical alias.

  Args:
    graph: The store; its active evidence names tables written or seen.
    export_tables: The table nodes of the metastore exports, with or without a
      location.

  Raises:
    ValueError: If a known table's node has no `metastore_key` attr or name.
  """
  aliases = dataset_aliases.alias_map(graph.connection)
  rows: list[tuple[str, str, str]] = []
  found = graph.connection.execute(_KNOWN_SQL).fetchall()
  for dataset_id, key, name in [
      *found,
      *((t.id, t.attrs.get("metastore_key"), t.name) for t in export_tables),
  ]:
    if not isinstance(key, str) or not key or not name:
      raise ValueError(
          f"Dataset {dataset_id!r} has no metastore_key attr or no name"
      )
    rows.append((aliases.canonical(dataset_id, None), key, name))
  return KnownDatasets.of(rows)


def unresolved_templates(
    graph: store.GraphStore,
) -> Sequence[UnresolvedTemplate]:
  """Returns the table templates left unresolved on a path, by ID.

  Args:
    graph: The store, with S2's `BINDS` and accesses.

  Raises:
    ValueError: If such a path has no stored metastore key.
  """
  attrs: dict[str, Mapping[str, object]] = {}
  keys: collections.defaultdict[str, set[str]] = collections.defaultdict(set)
  rows = graph.connection.execute(_UNRESOLVED_SQL).fetchall()
  for template_id, path_id, key, template_attrs in rows:
    if key is None:
      raise ValueError(
          f"Template {template_id!r} is unresolved on path {path_id!r}, which"
          " has no stored metastore key"
      )
    if template_id not in attrs:
      attrs[template_id] = json.loads(template_attrs)
    keys[template_id].add(key)
  return [
      UnresolvedTemplate(template_id, attrs[template_id], tuple(sorted(found)))
      for template_id, found in keys.items()
  ]


def match(
    template: UnresolvedTemplate,
    known: KnownDatasets,
    *,
    uc_metastore_key: str | None,
) -> Sequence[Candidate]:
  """Returns the known tables a template may name, best first.

  The name is qualified like S2 does (`binding.qualify_table`), with a hole
  for each hole of the name or of its `USE` session. A catalog that is a hole
  matches UC tables under `uc_metastore_key` and Hive tables. Without a
  literal character in the name, nothing matches.

  Args:
    template: The template; its name is matched under each of its keys.
    known: The known tables.
    uc_metastore_key: The template workspace's UC key, for 3-part names.

  Returns:
    At most `MAX_CANDIDATES`, by match, score (highest first), ID and key,
    each (ID, key) once.
  """
  attrs = template.attrs
  name = _glob(attrs.get("pattern"))
  if name is None or not name.replace(_HOLE, "").strip(" .`"):
    return []
  kind = Match.PATTERN if _HOLE in name else Match.EXACT
  current_catalog = _glob(attrs.get(sql_extractor.CURRENT_CATALOG))
  current_database = _glob(attrs.get(sql_extractor.CURRENT_DATABASE))
  found: list[Candidate] = []
  for metastore_key in template.metastore_keys:
    try:
      dataset_id = binding.qualify_table(
          name,
          current_catalog=current_catalog,
          current_database=current_database,
          metastore_key=metastore_key,
          uc_metastore_key=uc_metastore_key,
      )
    except ValueError:  # E.g. an empty part (`{db}..t`) or 4 parts.
      continue
    key = metastore_key
    if uc_metastore_key and dataset_id.startswith(f"hms:{uc_metastore_key}/"):
      key = uc_metastore_key
    parts = tuple(ids.split_identifier(dataset_id.removeprefix(f"hms:{key}/")))
    found += _key_candidates(known, key, parts, kind)
    if len(parts) == 3 and parts[0] == _HOLE:  # `hive_metastore.` too.
      found += _key_candidates(known, metastore_key, parts[1:], kind)
  best: dict[tuple[str, str], Candidate] = {}
  for candidate in sorted(found, key=_order):
    best.setdefault((candidate.dataset_id, candidate.metastore_key), candidate)
  return list(best.values())[:MAX_CANDIDATES]


def match_all(
    templates: Iterable[UnresolvedTemplate],
    known: KnownDatasets,
    uc_metastore_keys: Mapping[str | None, str | None],
) -> Mapping[str, Sequence[Candidate]]:
  """Returns `match` for each template, by ID.

  Args:
    templates: The templates.
    known: The known tables.
    uc_metastore_keys: The UC key of each workspace ID, if any.
  """
  found: dict[str, Sequence[Candidate]] = {}
  # Many templates share a name, e.g. `{widget:db}.orders` in several units.
  memo: dict[tuple[object, ...], Sequence[Candidate]] = {}
  for template in templates:
    workspace_id = dataset_aliases.workspace_of(template.template_id)
    uc_metastore_key = uc_metastore_keys.get(workspace_id)
    memo_key = (
        *(template.attrs.get(key) for key in _MATCH_ATTRS),
        template.metastore_keys,
        uc_metastore_key,
    )
    if memo_key not in memo:
      memo[memo_key] = match(template, known, uc_metastore_key=uc_metastore_key)
    found[template.template_id] = memo[memo_key]
  return found


def _key_candidates(
    known: KnownDatasets, key: str, parts: tuple[str, ...], kind: Match
) -> list[Candidate]:
  """Returns `kind` and `fuzzy` candidates under a key of a name glob."""
  # `kind`: each part matches the glob's (`_HOLE` as `*`). At most `MAX_FUZZY`
  # `fuzzy` others: table parts (holes left out of the glob's) with a ratio of
  # at least `MIN_FUZZY_RATIO`, the other parts matching.
  globs = [
      re.compile(".*".join(map(re.escape, part.split(_HOLE)))) for part in parts
  ]
  table_parts = known.table_parts.get(key, ())
  table = parts[-1]

  def tables_at(table_part: str) -> Iterator[str]:
    """Yields the IDs of the tables with that table part and fitting heads."""
    for dataset_id, dataset_parts in known.tables.get((key, table_part), ()):
      if len(dataset_parts) == len(globs) and all(
          glob.fullmatch(part) for glob, part in zip(globs, dataset_parts[:-1])
      ):
        yield dataset_id

  matched: list[Candidate] = []
  matching_parts: Iterable[str] = (
      filter(globs[-1].fullmatch, table_parts) if _HOLE in table else (table,)
  )
  for table_part in matching_parts:
    matched.extend(
        Candidate(
            dataset_id=dataset_id, metastore_key=key, match=kind, score=1.0
        )
        for dataset_id in tables_at(table_part)
    )
  skeleton = table.replace(_HOLE, "")
  if not skeleton:
    return matched
  # Only table parts whose length allows the ratio (one wider for rounding).
  size, ratio_bound = len(skeleton), MIN_FUZZY_RATIO / (2 - MIN_FUZZY_RATIO)
  shortest = math.ceil(size * ratio_bound) - 1
  longest = math.floor(size / ratio_bound) + 1
  start = bisect.bisect_left(table_parts, shortest, key=len)
  stop = bisect.bisect_right(table_parts, longest, key=len)
  matched_ids = {candidate.dataset_id for candidate in matched}
  matcher = difflib.SequenceMatcher(b=skeleton)
  fuzzy: list[Candidate] = []
  for table_part in table_parts[start:stop]:
    matcher.set_seq1(table_part)
    if matcher.quick_ratio() < MIN_FUZZY_RATIO:
      continue
    if (ratio := matcher.ratio()) >= MIN_FUZZY_RATIO:
      fuzzy.extend(
          Candidate(
              dataset_id=dataset_id,
              metastore_key=key,
              match=Match.FUZZY,
              score=round(ratio, 3),
          )
          for dataset_id in tables_at(table_part)
          if dataset_id not in matched_ids
      )
  # Aliases with different table parts share a canonical ID: keep its best.
  best: dict[str, Candidate] = {}
  for candidate in sorted(fuzzy, key=_order):
    best.setdefault(candidate.dataset_id, candidate)
  return matched + list(best.values())[:MAX_FUZZY]


def _glob(pattern: object) -> str | None:
  """Returns a pattern's text with `_HOLE` for each hole; None if unset."""
  if not pattern:
    return None
  return "".join(
      part if isinstance(part, str) else _HOLE
      for part in binding.parse_pattern(str(pattern)).parts
  )


def _order(candidate: Candidate) -> tuple[int, float, str, str]:
  """Sorts by match, then score (highest first), ID and key."""
  return (
      _MATCH_RANK[candidate.match],
      -candidate.score,
      candidate.dataset_id,
      candidate.metastore_key,
  )
