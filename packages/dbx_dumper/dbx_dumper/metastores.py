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

"""Groups Unity Catalog records by the metastore that owns them.

A Unity Catalog metastore is regional and is shared by every workspace assigned
to it. "Which workspace did I ask?" and "what owns this catalog?" are therefore
different questions, and the dump tree used to answer only the first: catalogs
appeared under `{region}/workspaces/{ws}/metadata`, once per workspace that
could see them, and nothing said what a metastore as a whole contains. This
module collects the second answer while the first is being produced, so that
one pass over the API fills `{region}/metastores/{id}/metadata`.

That bundle is now the *only* place Unity Catalog is written: repeating it in
each workspace bundle put the same catalog on disk several times and made the
tree impossible to read whole without counting its tables twice.

Three things here are deliberate:

* **Workspace-scoped fields are stripped.** A catalog record carries
  `accessible_in_current_workspace` and `browse_only`, which describe the
  workspace doing the asking rather than the catalog. One workspace's answer
  is not a fact about a shared metastore, so it does not survive the move;
  which workspaces are linked to which catalogs is recorded in
  `databricks-account.json` instead. `origin.py` refuses to cache catalog
  records for the same reason.
* **Records are unioned, not concatenated.** Two workspaces on one metastore
  report the same schemas and tables, so a metastore bundle assembled by
  appending would carry each of them twice. First record wins.
* **Records are emitted sorted.** The union is assembled from however many
  workspaces the run happened to visit, in whatever order it visited them.
  Sorting by qualified name is what makes two runs over an unchanged metastore
  produce identical files.

The legacy Hive Metastore never reaches here. It is workspace-local, unshared,
and not owned by a Unity Catalog metastore, so it is the one thing a workspace
bundle holds; see `models.HiveMetastoreInfo`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import dataclasses
import threading
from typing import Any

from . import bundle as bundle_lib

JsonDict = dict[str, Any]

# Where catalogs go when neither the API nor `databricks-account.json` will say
# which metastore owns them. Filing them under a visibly odd name keeps them in
# the dump and makes the gap obvious; dropping them would lose data, and
# guessing a metastore would invent a fact.
UNKNOWN_METASTORE = "unknown-metastore"

# Fields on a catalog record that describe the asking workspace rather than the
# catalog, and so cannot be promoted to metastore level.
WORKSPACE_SCOPED_CATALOG_FIELDS: tuple[str, ...] = (
    "accessible_in_current_workspace",
    "browse_only",
)


def metastore_id_of(catalog: Mapping[str, Any], default: str | None) -> str:
  """Returns the metastore that owns a catalog.

  The catalog's own `metastore_id` is authoritative and is preferred over the
  account file: a workspace is attached to one metastore, but the listing is
  the thing that actually knows where each catalog came from.

  Args:
    catalog: One record from the catalogs listing.
    default: The metastore the account file links the asking workspace to, used
      when the record does not say.

  Returns:
    A metastore ID, or `UNKNOWN_METASTORE` when nothing names one.
  """
  return str(catalog.get("metastore_id") or default or UNKNOWN_METASTORE)


def shared_catalog_record(catalog: Mapping[str, Any]) -> JsonDict:
  """Returns a catalog record with the asking workspace's own view removed."""
  return {
      key: value
      for key, value in catalog.items()
      if key not in WORKSPACE_SCOPED_CATALOG_FIELDS
  }


# --- identity ----------------------------------------------------------------


def _key(
    record: Mapping[str, Any],
    direct: Sequence[str],
    parts: Sequence[str],
) -> str:
  """Builds the identity two workspaces' copies of one record share.

  Args:
    record: The record to identify.
    direct: Fields carrying a ready-made qualified name, best first.
    parts: Fields to join with dots when no direct field is present.

  Returns:
    A key that is equal for two reports of the same object.
  """
  for field in direct:
    value = record.get(field)
    if value:
      return str(value)

  values = [record.get(part) for part in parts]
  if parts and all(values):
    return ".".join(str(value) for value in values)

  # Nothing names this record, so it cannot be recognised as a duplicate of
  # anything except a byte-identical twin. Keying on its own content keeps it
  # in the bundle without letting two workspaces contribute it twice. The
  # prefix is a character no qualified name contains, so a content key can
  # never collide with a named one.
  return "\x00" + bundle_lib.encode_record(record)


def catalog_key(record: Mapping[str, Any]) -> str:
  """Returns the identity of a catalog record."""
  return _key(record, ("full_name", "name"), ())


def schema_key(record: Mapping[str, Any]) -> str:
  """Returns the identity of a schema record."""
  return _key(record, ("full_name",), ("catalog_name", "name"))


def table_key(record: Mapping[str, Any]) -> str:
  """Returns the identity of a table record."""
  return _key(record, ("full_name",), ("catalog_name", "schema_name", "name"))


# --- accumulation -------------------------------------------------------------


@dataclasses.dataclass(frozen=True)
class MetastoreKey:
  """Identifies one metastore's place in the dump tree.

  `account_id` is carried along rather than grouped on: it is fixed by
  `account_dir_name` -- the directory is the account -- and is needed when the
  bundle's provenance is written.
  """

  account_dir_name: str
  account_id: str
  region: str
  metastore_id: str

  def __str__(self) -> str:
    return f"{self.account_id} / {self.region} / metastore {self.metastore_id}"


@dataclasses.dataclass
class MetastoreRecords:
  """One metastore's records, unioned over the workspaces that reported them.

  Held keyed rather than as lists so that the second workspace to report a
  table is recognised as a repeat instead of doubling it.
  """

  catalogs: dict[str, JsonDict] = dataclasses.field(default_factory=dict)
  schemas: dict[str, JsonDict] = dataclasses.field(default_factory=dict)
  tables: dict[str, JsonDict] = dataclasses.field(default_factory=dict)
  workspaces: set[str] = dataclasses.field(default_factory=set)
  complete_catalogs: set[str] = dataclasses.field(default_factory=set)

  def to_bundle(self) -> bundle_lib.Bundle:
    """Returns the records as a bundle, in a run-independent order."""
    return bundle_lib.Bundle(
        catalogs=[self.catalogs[k] for k in sorted(self.catalogs)],
        schemas=[self.schemas[k] for k in sorted(self.schemas)],
        tables=[self.tables[k] for k in sorted(self.tables)],
    )


class MetastoreAccumulator:
  """Run-scoped union of Unity Catalog records, grouped by metastore.

  Thread-safe for the same reason `origin.RecordCache` is: the metadata stage
  fans out across schemas, and nothing should depend on the fan-in happening
  where it happens to happen today.
  """

  def __init__(self) -> None:
    self._lock = threading.Lock()
    self._by_metastore: dict[MetastoreKey, MetastoreRecords] = {}

  def add(
      self,
      key: MetastoreKey,
      *,
      workspace: str,
      catalog: Mapping[str, Any],
      schemas: Sequence[Mapping[str, Any]],
      tables: Sequence[Mapping[str, Any]],
      complete: bool = False,
      from_cache: bool = False,
  ) -> None:
    """Records one catalog and its contents, as seen from one workspace.

    Args:
      key: The metastore the catalog belongs to.
      workspace: The workspace whose credentials read it, for provenance.
      catalog: The catalog record, before workspace-scoped fields are dropped.
      schemas: The catalog's schema records.
      tables: The catalog's table records.
      complete: True when the catalog listing was fetched without degradation.
      from_cache: True when `schemas` and `tables` are reused from `RecordCache`
        rather than freshly fetched from the API, allowing the accumulator to
        skip redundant schema/table dictionary merges once `complete` is set.
    """
    with self._lock:
      entry = self._by_metastore.get(key)
      if entry is None:
        entry = self._by_metastore[key] = MetastoreRecords()
      entry.workspaces.add(workspace)
      ckey = catalog_key(catalog)
      if ckey not in entry.catalogs:
        entry.catalogs[ckey] = shared_catalog_record(catalog)
      if from_cache and ckey in entry.complete_catalogs:
        return
      for schema in schemas:
        skey = schema_key(schema)
        if skey not in entry.schemas:
          entry.schemas[skey] = dict(schema)
      for table in tables:
        tkey = table_key(table)
        if tkey not in entry.tables:
          entry.tables[tkey] = dict(table)
      if complete or from_cache:
        entry.complete_catalogs.add(ckey)

  def drain(self) -> list[tuple[MetastoreKey, MetastoreRecords]]:
    """Returns everything accumulated so far and empties the accumulator.

    Emptying makes a second call a no-op rather than a second write of the
    same bundles, which is what a caller that finalises more than once wants.

    Returns:
      Metastores in tree order, each with its unioned records.
    """
    with self._lock:
      items = sorted(
          self._by_metastore.items(),
          key=lambda item: (
              item[0].account_dir_name,
              item[0].region,
              item[0].metastore_id,
          ),
      )
      self._by_metastore = {}
      return items
