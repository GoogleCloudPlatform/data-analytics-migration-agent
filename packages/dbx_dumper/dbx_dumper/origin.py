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

"""Deduplicates catalogs that resolve to the same underlying data.

A Unity Catalog metastore is shared by every workspace assigned to it, so a run
covering several workspaces sees the same catalog -- and would fetch the same
schemas and tables -- once per workspace. The same is true of an external Hive
Metastore wired into more than one workspace.

Refetching is the cost this avoids. Records are read once and reused for every
workspace that can see them, which for Unity Catalog saves the API calls behind
a union that would have discarded the second copy anyway, and for the Hive
Metastore saves a `DESCRIBE` per table -- the expensive half of the dump --
while still giving each workspace its own complete bundle.

What is *not* cached matters as much as what is. A Unity Catalog catalog record
carries `accessible_in_current_workspace` and `browse_only`, which describe the
workspace doing the asking rather than the catalog itself. Caching those would
attribute one workspace's visibility to another, so only schema and table
records -- which are metastore-scoped -- are held here.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import dataclasses
import hashlib
import threading
from typing import Any, NamedTuple, TypeVar

JsonDict = dict[str, Any]
# How often a caller waiting for another's fetch checks whether to give up.
_WAIT_POLL_S = 0.5
_V = TypeVar("_V")


@dataclasses.dataclass(frozen=True)
class CatalogContents:
  """The workspace-independent contents of one catalog."""

  schemas: tuple[JsonDict, ...]
  tables: tuple[JsonDict, ...]


def catalog_origin(catalog: Mapping[str, Any]) -> str | None:
  """Returns a key identifying the data a Unity Catalog catalog points at.

  The catalog's own `id` is a metastore-wide UUID and is the exact answer.
  Older payloads without one fall back to metastore plus name, which is the
  same identity expressed less directly.

  Args:
    catalog: One record from the catalogs listing.

  Returns:
    The origin key, or None when the record identifies nothing usable and so
    must not be deduplicated.
  """
  catalog_id = catalog.get("id")
  if catalog_id:
    return f"uc:{catalog_id}"

  name = catalog.get("name")
  if not name:
    return None
  metastore_id = catalog.get("metastore_id") or "unknown-metastore"
  return f"uc:{metastore_id}/{name}"


def hive_origin(tables_by_schema: Mapping[str, Sequence[str]]) -> str:
  """Returns a fingerprint for a workspace's Hive Metastore.

  Hive Metastore exposes no identifier to key on, so sameness is inferred from
  content: the sorted set of schema and table names. That is a heuristic, but a
  cheap and conservative one -- it is computed from `SHOW SCHEMAS` and
  `SHOW TABLES`, which the dump issues anyway, so the comparison happens before
  the expensive per-table `DESCRIBE` phase, which is the cost worth avoiding.

  Args:
    tables_by_schema: Schema name to the table names it contains.

  Returns:
    A hex digest key.
  """
  digest = hashlib.sha256()
  for schema in sorted(tables_by_schema):
    for table in sorted(tables_by_schema[schema]):
      digest.update(f"{schema}\t{table}\n".encode("utf-8"))
  return f"hms:{digest.hexdigest()}"


class CatalogFetch(NamedTuple):
  """What `RecordCache.get_or_fetch_catalog` found or fetched.

  Attributes:
    contents: The catalog's schemas and tables.
    complete: Whether the read saw everything; only complete reads are cached.
    from_cache: Whether the contents were reused rather than fetched by this
      call.
  """

  contents: CatalogContents
  complete: bool
  from_cache: bool


@dataclasses.dataclass(frozen=True)
class HiveRecords:
  """One Hive Metastore's table records, as far as they could be described.

  Attributes:
    tables: The table records, in schema then listing order.
    failed: `(schema, table)` of every table whose `DESCRIBE` failed. Their
      records are in `tables` too, without columns.
  """

  tables: tuple[JsonDict, ...]
  failed: frozenset[tuple[str, str]] = frozenset()


class HiveFetch(NamedTuple):
  """What `RecordCache.get_or_fetch_hive` found or fetched.

  Attributes:
    records: The table records and which of them could not be described.
    from_cache: Whether the records were reused rather than fetched by this
      call.
  """

  records: HiveRecords
  from_cache: bool


class RecordCache:
  """Run-scoped store of already-fetched records, keyed by origin.

  Several workspaces are dumped at once, and two on the same metastore can
  reach the same catalog at the same moment. A plain cache would let both
  miss and both fetch it, so lookups are single-flight: the first caller to
  ask for a key fetches it, and anyone asking for that key meanwhile waits
  for the answer instead of fetching it again.

  Unity Catalog reads are only cached when complete. A waiter whose fetcher
  came back short -- usually because that workspace's principal could not see
  everything -- fetches the key itself, exactly as it would have had it come
  first. From then on the key is no longer single-flight: if one principal
  could not see everything, the next may not either, and queueing every
  workspace behind the one before would turn a parallel run serial.

  Hive Metastore reads are always cached, with the tables that could not be
  described; see `get_or_fetch_hive`.
  """

  def __init__(self, *, enabled: bool = True):
    self._enabled = enabled
    self._lock = threading.Lock()
    self._catalogs: dict[str, CatalogContents] = {}
    self._hive: dict[str, HiveRecords] = {}
    # Keys being fetched right now, each with an event set when it is done.
    self._inflight: dict[str, threading.Event] = {}
    # Keys whose fetch came back incomplete, now fetched without waiting.
    self._degraded: set[str] = set()
    self._hits = 0

  @property
  def enabled(self) -> bool:
    return self._enabled

  @property
  def hits(self) -> int:
    """How many fetches were avoided. Reported in the run summary."""
    with self._lock:
      return self._hits

  def get_or_fetch_catalog(
      self,
      key: str | None,
      fetch: Callable[[], tuple[CatalogContents, bool]],
      *,
      on_wait: Callable[[], None] | None = None,
      check: Callable[[], None] | None = None,
  ) -> CatalogFetch:
    """Returns a catalog's contents, fetching them at most once at a time.

    Args:
      key: The catalog's origin, from `catalog_origin`. None disables reuse
        for this catalog.
      fetch: Reads the catalog; returns its contents and whether the read was
        complete. Only complete reads are cached.
      on_wait: Called before waiting for another caller's fetch of the same
        key, so the wait can be logged rather than look like a hang. Called
        at most once per lookup.
      check: Called periodically while waiting; raises to abandon the wait,
        normally `CancelToken.check`.

    Returns:
      The contents, whether they are complete, and whether they came from the
      cache rather than from this call's own `fetch`.
    """
    return CatalogFetch(
        *self._single_flight(
            self._catalogs, key, fetch, on_wait=on_wait, check=check
        )
    )

  def get_or_fetch_hive(
      self,
      key: str,
      fetch: Callable[[], HiveRecords],
      *,
      on_wait: Callable[[], None] | None = None,
      check: Callable[[], None] | None = None,
  ) -> HiveFetch:
    """Returns a Hive Metastore's tables, describing them at most once.

    The result is cached even when some tables could not be described: the
    others are good, and describing every table again is the expensive part
    of a dump. The failed ones are named in `HiveRecords.failed`, so a later
    workspace can describe just those on its own warehouse and offer what it
    got back through `improve_hive`.

    Args:
      key: The metastore's fingerprint, from `hive_origin`.
      fetch: Describes the tables.
      on_wait: Called before waiting for another caller's fetch of the same
        key. Called at most once per lookup.
      check: Called periodically while waiting; raises to abandon the wait.

    Returns:
      The records, and whether they came from the cache.
    """
    records, _, from_cache = self._single_flight(
        self._hive, key, lambda: (fetch(), True), on_wait=on_wait, check=check
    )
    return HiveFetch(records, from_cache)

  def improve_hive(self, key: str, records: HiveRecords) -> None:
    """Replaces the cached records for `key` if `records` has fewer failures.

    Args:
      key: The metastore's fingerprint, from `hive_origin`.
      records: Records some of whose failed tables have since been described.
    """
    if not self._enabled:
      return
    with self._lock:
      current = self._hive.get(key)
      if current is None or len(records.failed) < len(current.failed):
        self._hive[key] = records

  def _single_flight(
      self,
      store: dict[str, _V],
      key: str | None,
      fetch: Callable[[], tuple[_V, bool]],
      *,
      on_wait: Callable[[], None] | None = None,
      check: Callable[[], None] | None = None,
  ) -> tuple[_V, bool, bool]:
    """Looks `key` up in `store`, or fetches it unless someone already is.

    Args:
      store: The cache to consult and fill.
      key: The key; None means do not cache.
      fetch: Produces the value and whether it is complete enough to cache.
      on_wait: Called before waiting for someone else's fetch, at most once.
      check: Called every `_WAIT_POLL_S` while waiting; whatever it raises
        abandons the wait. A stop request must not have to wait for another
        workspace's fetch to finish first.

    Returns:
      The value, whether it is complete, and whether it came from the cache.
    """
    if not self._enabled or key is None:
      value, complete = fetch()
      return value, complete, False
    done: threading.Event | None = None
    waited = False
    while True:
      with self._lock:
        found = store.get(key)
        if found is not None:
          self._hits += 1
          return found, True, True
        if key in self._degraded:
          break  # Fetch it alongside the others rather than queue.
        waiter = self._inflight.get(key)
        if waiter is None:
          done = self._inflight[key] = threading.Event()
          break
      # Someone else is fetching it. Once they finish it is either cached,
      # or their read was incomplete and the next pass fetches it here.
      if on_wait is not None and not waited:
        on_wait()
      waited = True
      while not waiter.wait(_WAIT_POLL_S):
        if check is not None:
          check()

    try:
      value, complete = fetch()
      with self._lock:
        if complete:
          store[key] = value
        else:
          self._degraded.add(key)
      return value, complete, False
    finally:
      # Also when `fetch` raises, including on a stop request, so that nobody
      # is left waiting for a fetch that will never finish.
      if done is not None:
        with self._lock:
          del self._inflight[key]
        done.set()
