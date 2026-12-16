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

"""The `metadata` stage: dumps catalogs as Java-compatible bundles.

Output is the flat bundle the Java OSS dumper's `databricks` connector
writes -- `catalogs.jsonl`, `databases.jsonl`, `tables-raw.jsonl` and the
`compilerworks-*` manifest -- so a Python dump and a Java dump are
interchangeable downstream. `bundle.py` owns that format; this module is
about acquiring the records.

The stage writes that bundle at **two levels**, and each record goes to
exactly one of them, because the things it dumps have two different owners:

* `{region}/metastores/{id}/metadata` holds **Unity Catalog**: one metastore,
  unioned over every workspace in the run that is attached to it. A metastore
  is regional and shared, so no workspace owns its catalogs, and this is the
  only place they are written.
* `{region}/workspaces/{ws}/metadata` holds **the workspace's own legacy
  `hive_metastore`** and nothing else. That one is workspace-local and
  unshared -- two workspaces on one metastore have two unrelated ones -- so it
  belongs to a workspace and to no metastore.

Unity Catalog used to be written at both levels, so a shared catalog was on
disk once per workspace that could see it plus once more for the metastore,
and a consumer reading the tree whole counted its tables several times. The
levels partition the records now: concatenating them double-counts nothing.

Five things here are worth knowing before changing anything:

* **The workspace still reads its Unity catalogs.** A workspace's credentials
  are how the metastore is read at all; what changed is where the records are
  filed, not who fetches them. A workspace with no Hive Metastore therefore
  writes an empty -- but complete -- bundle of its own.
* **Records are kept raw.** An earlier version filtered each table down to
  twelve keys, which discarded twenty-six Unity Catalog fields per table.
  Whatever the API returns is what gets written. The one exception is the
  catalog record, which loses two workspace-scoped fields on its way to
  metastore level; see `metastores.py`.
* **Hive Metastore needs SQL.** `hive_metastore` is not returned by
  `/api/2.1/unity-catalog/catalogs` at all, so the only way to read it is to
  run `SHOW`/`DESCRIBE` on a warehouse. That phase is serial and, per table,
  expensive.
* **Catalogs are fetched once per run, not once per workspace.** Two
  workspaces on one metastore see the same catalogs; `origin.RecordCache`
  makes the second one free. Catalog records themselves are never cached --
  see `origin.py` for why.
* **Metastore bundles are written in `finalize`, not in `dump`.** Their
  contents are not known until the last workspace attached to them has been
  read.
"""

from __future__ import annotations

import collections
from collections.abc import Mapping, Sequence
import concurrent.futures
import functools
import time
from typing import Any, ClassVar

from .. import bundle as bundle_lib
from .. import concurrency
from .. import ephemeral as ephemeral_lib
from .. import errors
from .. import hive
from .. import layout as layout_lib
from .. import metastores as metastores_lib
from .. import models
from .. import origin
from .. import ports
from .. import selection
from .. import version
from .. import warehouses as warehouses_lib
from . import base

JsonDict = dict[str, Any]


def resolve_metastore_id(
    account: models.Account, region: str, workspace: str
) -> str | None:
  """Returns the metastore linked to a workspace, if the account file says."""
  region_model = account.root.get(region)
  if not region_model:
    return None
  info = region_model.workspaces.get(workspace)
  if not info or not info.linked_catalogs:
    return None
  return next(iter(info.linked_catalogs))


def resolve_catalogs(
    account: models.Account, region: str, workspace: str, metastore_id: str
) -> list[str]:
  """Returns the catalogs to dump according to the account file.

  When the region also defines `metastores[metastore_id]`, the workspace's
  `linkedCatalogs[metastore_id]` list is intersected with
  `metastores[metastore_id].catalogs` so that deleting a catalog from the
  metastore block narrows the dump without requiring edits to every workspace's
  `linkedCatalogs`.
  """
  region_model = account.root.get(region)
  if not region_model:
    return []

  metastore = region_model.metastores.get(metastore_id)
  info = region_model.workspaces.get(workspace)
  if info:
    linked = info.linked_catalogs.get(metastore_id)
    if linked:
      if metastore is not None:
        allowed = {name.lower() for name in metastore.catalogs}
        return [name for name in linked if name.lower() in allowed]
      return list(linked)

  if metastore:
    return list(metastore.catalogs)
  return []


def resolve_hive(
    account: models.Account, region: str, workspace: str
) -> models.HiveMetastoreInfo | None:
  """Returns a workspace's Hive Metastore block, or None to skip it.

  Discovery writes the block for every workspace because no API can confirm
  or deny that a Hive Metastore exists. Deleting it is therefore the
  per-workspace way to opt out, alongside the global `--nohive_metastore`.

  Args:
    account: Parsed `databricks-account.json`.
    region: The workspace's region.
    workspace: The workspace name.

  Returns:
    The block if the file carries one for this workspace, a default block if
    the file does not describe this workspace at all -- an unpopulated file
    means "everything", not "nothing" -- and None if the workspace is
    described but its block was deleted.
  """
  info = account.workspace(region, workspace)
  if info is None:
    return models.HiveMetastoreInfo()
  return info.hive_metastore


def resolve_warehouse(
    workspace: str,
    *,
    available: Mapping[str, warehouses_lib.SQLWarehouse],
    hive_info: models.HiveMetastoreInfo,
    requested: str | None,
    auto_create: bool = False,
) -> warehouses_lib.WarehouseChoice:
  """Picks the SQL warehouse to run Hive Metastore queries on.

  `available` is the workspace's live warehouse listing, not a record from
  `databricks-account.json`. The file used to carry one, but a warehouse's
  `state` changes by the minute: selecting on a stale listing meant
  preferring a "running" warehouse that had since stopped, and warning
  about a "stopped" one that was running.

  Warehouse IDs are scoped to a workspace, so an ID that is valid for one
  workspace means nothing in the next. Both ways of naming one -- the global
  `--warehouse` flag and the workspace's own
  `hiveMetastore.dumpWarehouseId` -- are therefore checked against this
  workspace's own warehouses. Naming a foreign one is reported as an error
  instead of being sent to the API as a statement that cannot succeed.

  A stopped warehouse is usable, but starting one costs the customer money and
  minutes -- and if the warehouse has auto-stop disabled (`auto_stop_mins=0`),
  starting it could leave it running indefinitely. Therefore, automatic
  selection (`"auto"`) only picks a warehouse that is already `RUNNING`. To
  allow starting a stopped warehouse, the operator must configure its ID
  explicitly via `--warehouse` or `"hiveMetastore.dumpWarehouseId"`.

  With `auto_create`, the two cases where automatic selection finds nothing
  -- no warehouse at all, or none running -- ask for a temporary warehouse
  instead of failing. A customer's stopped warehouse is still never started:
  the temporary one is ours, and its auto-stop is one we chose.

  Args:
    workspace: The workspace name, for error messages.
    available: The workspace's live warehouses, keyed by ID.
    hive_info: The workspace's Hive Metastore block.
    requested: The `--warehouse` override, if any.
    auto_create: Whether `--auto_create_warehouse` was given.

  Returns:
    The chosen warehouse plus anything to surface about it. A choice carrying
    an error has no warehouse.
  """
  known = warehouses_lib.describe_all(available)
  return warehouses_lib.resolve(
      workspace,
      available=available,
      requested=requested,
      configured=hive_info.dump_warehouse_id,
      auto_create=auto_create,
      messages=warehouses_lib.StageMessages(
          action="reading the Hive Metastore",
          skip_hint=(
              "Pass --nohive_metastore to skip the Hive Metastore entirely."
          ),
          no_warehouse_error=(
              f"the Hive Metastore was requested but workspace {workspace!r}"
              " has no SQL warehouse to read it with. Create one and name it"
              ' in "hiveMetastore": {"dumpWarehouseId": ...} for this'
              " workspace in databricks-account.json, pass"
              " --auto_create_warehouse to let the dumper create a temporary"
              " one, or pass --nohive_metastore to skip the Hive Metastore."
          ),
          no_running_error=(
              f"the Hive Metastore was requested for workspace {workspace!r},"
              " but no SQL warehouse is currently RUNNING and automatic"
              ' selection ("auto") will not start a stopped warehouse'
              f" (available: {known}). Start a warehouse manually, specify an"
              ' explicit warehouse ID via --warehouse or "hiveMetastore":'
              ' {"dumpWarehouseId": ...} to allow starting it, pass'
              " --auto_create_warehouse to let the dumper create a temporary"
              " one, or pass --nohive_metastore to skip the Hive Metastore."
          ),
      ),
  )


def quote_identifier(identifier: str) -> str:
  """Backtick-quotes a SQL identifier, doubling any embedded backtick."""
  escaped = identifier.replace("`", "``")
  return f"`{escaped}`"


def _unity_cache_key(
    catalog: JsonDict, ref: selection.WorkspaceRef
) -> str | None:
  """Returns the key under which a Unity Catalog read is shared.

  Listings silently leave out what the caller cannot see, so an error-free
  read by a less privileged principal is not the same as one by a more
  privileged one. Sharing it across principals would make the metastore bundle
  depend on which workspace happened to reach the catalog first. The usual
  setup, one service principal for the whole account, still shares one key.

  Args:
    catalog: One record from the catalogs listing.
    ref: The workspace reading it.

  Returns:
    The key, or None when the catalog cannot be deduplicated.
  """
  key = origin.catalog_origin(catalog)
  if key is None:
    return None
  principal = ref.credential.principal if ref.credential else None
  return f"{key}|{principal}" if principal else key


def _table_names(
    tables_by_schema: Mapping[str, Sequence[JsonDict]],
) -> dict[str, list[str]]:
  """Reduces `SHOW TABLES` rows to the names the fingerprint is built from.

  Args:
    tables_by_schema: Schema name to its raw `SHOW TABLES` rows.

  Returns:
    Schema name to its table names, with unnameable rows dropped.
  """
  names: dict[str, list[str]] = {}
  for schema, rows in tables_by_schema.items():
    found = [hive.value(row, hive.TABLE_NAME_KEYS) for row in rows]
    names[schema] = [name for name in found if name]
  return names


# Why a Hive table could not be described, besides the `hive.storage_failure`
# kinds. Only `_OTHER_FAILURE` is worth the `DESCRIBE TABLE` fallback.
_TRANSIENT_FAILURE = "transient"
_OTHER_FAILURE = "other"


def _describe_failure_reason(error: errors.ApiError) -> str:
  """Names why a `DESCRIBE` failed, for the fallback decision and the report.

  Args:
    error: The error the statement failed with.

  Returns:
    A `hive.storage_failure` kind; `_TRANSIENT_FAILURE` for a transient error,
    which reaches here only once its retries are spent; else `_OTHER_FAILURE`.
  """
  kind = hive.storage_failure(str(error))
  if kind is not None:
    return kind
  if isinstance(error, errors.TransientApiError):
    return _TRANSIENT_FAILURE
  return _OTHER_FAILURE


class MetadataDumper:
  """Dumps catalog, schema and table metadata, filed by whoever owns it.

  Unity Catalog goes to its metastore's bundle and the workspace's legacy
  `hive_metastore` to the workspace's own; see the module docstring.
  """

  name: ClassVar[str] = "metadata"
  granularity: ClassVar[str] = base.WORKSPACE_GRANULARITY
  requires: ClassVar[tuple[str, ...]] = ("accounts",)

  def dump(
      self, ctx: base.DumpContext, ref: selection.WorkspaceRef
  ) -> base.DumpResult:
    """Reads every catalog this workspace can see and files each one.

    Unity Catalog goes to the metastore that owns it, the workspace's own
    `hive_metastore` goes to the workspace bundle, and neither is written
    twice.

    Args:
      ctx: The run context.
      ref: The workspace to dump.

    Returns:
      The result for this workspace. `items_written` counts the tables in
      *this workspace's* bundle -- its Hive Metastore -- because the Unity
      tables it read are written by `finalize`, and counting them here as
      well is the double count the two-level split exists to avoid.
    """
    started = time.monotonic()
    result = base.DumpResult(stage=self.name, ref=str(ref))

    # Deliberately not caught; see the note in `code.py`. A missing credential
    # is the access check's business, and silently skipping the workspace here
    # is what made an incomplete dump look like a complete one.
    client = base.workspace_client(ctx, ref)

    account = self._load_account(ctx, ref, result)
    if account is None:
      result.duration_s = time.monotonic() - started
      return result

    # Resolved once and threaded through: the catalog listing is the better
    # authority on which metastore owns each catalog, but it does not always
    # say, and this is the fallback when it does not.
    metastore_id = resolve_metastore_id(account, ref.region, ref.name)
    catalogs = self._select_catalogs(
        ctx, ref, client, account, metastore_id, result
    )

    if ctx.settings.dry_run:
      ctx.console.debug("%d catalogs would be dumped", len(catalogs))
      result.duration_s = time.monotonic() - started
      return result

    # Empty to begin with: this workspace's bundle is its Hive Metastore, and
    # the Unity catalogs read below belong to their metastore's bundle.
    payload = bundle_lib.Bundle()
    unity_tables = self._collect_unity(
        ctx, ref, client, catalogs, metastore_id, result
    )
    if unity_tables:
      ctx.console.debug(
          "%d Unity Catalog tables filed under their metastore", unity_tables
      )

    warehouse_id = self._collect_hive(
        ctx, ref, client, account, payload, result
    )

    result.items_written = len(payload.tables)
    self._write(ctx, ref, payload, warehouse_id, result)
    self._write_metadata(ctx, ref, result)
    result.duration_s = time.monotonic() - started
    return result

  # --- inputs ---------------------------------------------------------------

  def _load_account(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      result: base.DumpResult,
  ) -> models.Account | None:
    """Loads databricks-account.json, failing the stage if it is unusable."""
    path = ctx.layout.account_file(ref.account.dir_name)
    try:
      return ctx.load_account(path)
    except errors.ConfigError as e:
      result.fail(f"cannot read {path}: {e}. Run 'dbx-dump init' first.")
      return None

  def _select_catalogs(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      client: ports.WorkspacePort,
      account: models.Account,
      metastore_id: str | None,
      result: base.DumpResult,
  ) -> list[JsonDict]:
    """Lists the workspace's catalogs and narrows them to what was asked for.

    The listing is always issued against this workspace, never taken from the
    cache: `accessible_in_current_workspace` and `browse_only` describe the
    asker, not the catalog.

    Args:
      ctx: The run context.
      ref: The workspace being dumped.
      client: Workspace client.
      account: Parsed account file, which may name a narrowed catalog set.
      metastore_id: The metastore the account file links this workspace to.
      result: Stage result, degraded on failure.

    Returns:
      The catalog records to dump, in API order.
    """
    try:
      catalogs = ctx.call(
          f"{ref.name}: catalogs.list", client.list_catalog_infos
      )
    except errors.ApiError as e:
      result.degrade(f"catalog discovery: {e}")
      return []

    region_model = account.root.get(ref.region)
    ws_info = (
        region_model.workspaces.get(ref.name) if region_model else None
    )
    has_linked = bool(
        metastore_id
        and ws_info
        and ws_info.linked_catalogs.get(metastore_id)
    )
    wanted = (
        resolve_catalogs(account, ref.region, ref.name, metastore_id)
        if metastore_id
        else []
    )
    if not wanted:
      if has_linked:
        return []
      # Editing the account file to prune catalogs is the documented way to
      # narrow a dump; an empty list means it was never populated, not that
      # nothing was wanted.
      result.warnings.append(
          "account file listed no linked catalogs; dumping every catalog the "
          "workspace can see"
      )
      return catalogs

    # `linkedCatalogs` is Unity Catalog only, so every name here should
    # appear in the Unity listing. The workspace's Hive Metastore lives in
    # its own block and is dumped over SQL by `_collect_hive`.
    by_name = {name.lower() for name in wanted}
    selected = [
        catalog
        for catalog in catalogs
        if str(catalog.get("name", "")).lower() in by_name
    ]
    missing = by_name - {str(c.get("name", "")).lower() for c in selected}
    if missing:
      result.warnings.append(
          "account file names catalogs this workspace cannot see: "
          + ", ".join(sorted(missing))
      )
    return selected

  # --- unity catalog --------------------------------------------------------

  def _collect_unity(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      client: ports.WorkspacePort,
      catalogs: Sequence[JsonDict],
      metastore_id: str | None,
      result: base.DumpResult,
  ) -> int:
    """Reads this workspace's Unity catalogs into their metastore's bundle.

    Nothing collected here reaches the workspace bundle. A Unity Catalog
    metastore is shared, so the same catalog read through three workspaces is
    one catalog; `ctx.metastores` unions the three reports of it into the
    single bundle that owns them.

    Records reused from the cache are contributed too: the cache means this
    workspace did not have to fetch them again, not that they belong to
    whichever workspace fetched them first.

    Args:
      ctx: The run context.
      ref: The workspace being dumped.
      client: Workspace client.
      catalogs: The catalog records to dump.
      metastore_id: The metastore the account file links this workspace to, used
        when a catalog record does not name its own.
      result: Stage result, degraded per failing catalog.

    Returns:
      How many table records this workspace contributed, before the union
      deduplicates them.
    """
    contributed = 0
    reused = 0
    for catalog in catalogs:
      name = catalog.get("name")
      if not name:
        continue

      key = _unity_cache_key(catalog, ref)
      # Single-flight: if another workspace is reading this same catalog right
      # now, this waits for its answer instead of reading it a second time.
      contents, complete, from_cache = ctx.records.get_or_fetch_catalog(
          key,
          functools.partial(
              self._fetch_unity_catalog, ctx, client, str(name), key, result
          ),
          on_wait=functools.partial(
              ctx.console.info,
              "Catalog %s is being read through another workspace; waiting"
              " for it...",
              name,
          ),
          check=ctx.cancel.check,
      )
      schemas = contents.schemas
      tables = contents.tables
      if from_cache:
        reused += 1
        # Per catalog, so debug only: with thousands of workspaces sharing a
        # metastore, every workspace after the first would add a line for
        # every catalog. The count is logged once per workspace below.
        ctx.console.debug(
            "Catalog %s: reusing %d schemas and %d tables from %s",
            name,
            len(schemas),
            len(tables),
            key,
        )

      contributed += len(tables)
      self._share_with_metastore(
          ctx,
          ref,
          catalog,
          metastore_id,
          schemas,
          tables,
          complete=complete,
          from_cache=from_cache,
      )
    if reused:
      ctx.console.info(
          "Reused %d Unity Catalog catalog(s) already read through another"
          " workspace",
          reused,
      )
    return contributed

  def _fetch_unity_catalog(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      name: str,
      key: str | None,
      result: base.DumpResult,
  ) -> tuple[origin.CatalogContents, bool]:
    """Reads one Unity Catalog catalog's schemas and tables.

    Args:
      ctx: The run context.
      client: Workspace client.
      name: The catalog name.
      key: The catalog's origin, for the log.
      result: Stage result, degraded per failing schema.

    Returns:
      The contents, and whether the read was complete.
    """
    ctx.console.info("Reading Unity Catalog catalog %s...", name)
    errors_before = len(result.errors)
    schemas = self._list_schemas(ctx, client, name, result)
    tables = self._list_tables(ctx, client, name, schemas, result)
    complete = len(result.errors) == errors_before
    ctx.console.info(
        "Catalog %s: %d schemas, %d tables%s",
        name,
        len(schemas),
        len(tables),
        "" if complete else " (incomplete, see errors)",
    )
    if not complete:
      # This listing is known to be short of what the catalog holds --
      # usually because this workspace's principal cannot see all of it.
      # Caching it would serve the truncated view to every later workspace
      # as a hit, so the records it was missing would never be fetched by
      # anyone. The cache leaves the key unset and lets the next workspace
      # try.
      ctx.console.debug(
          "%s: listing degraded; not caching %s for reuse", name, key
      )
    return (
        origin.CatalogContents(schemas=tuple(schemas), tables=tuple(tables)),
        complete,
    )

  def _share_with_metastore(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      catalog: JsonDict,
      metastore_id: str | None,
      schemas: Sequence[JsonDict],
      tables: Sequence[JsonDict],
      *,
      complete: bool = False,
      from_cache: bool = False,
  ) -> None:
    """Adds one catalog to the region-level view of its metastore."""
    key = metastores_lib.MetastoreKey(
        account_dir_name=ref.account.dir_name,
        account_id=ref.account.account_id,
        region=ref.region,
        metastore_id=metastores_lib.metastore_id_of(catalog, metastore_id),
    )
    ctx.metastores.add(
        key,
        workspace=ref.name,
        catalog=catalog,
        schemas=schemas,
        tables=tables,
        complete=complete,
        from_cache=from_cache,
    )

  def _list_schemas(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      catalog: str,
      result: base.DumpResult,
  ) -> list[JsonDict]:
    """Lists one catalog's schemas, degrading the stage on failure."""
    try:
      return ctx.call(
          f"schemas.list({catalog})",
          lambda: client.list_schema_infos(catalog),
      )
    except errors.ApiError as e:
      result.degrade(f"catalog {catalog}: {e}")
      return []

  def _list_tables(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      catalog: str,
      schemas: Sequence[JsonDict],
      result: base.DumpResult,
  ) -> list[JsonDict]:
    """Lists every table in a catalog, one API call per schema, in parallel.

    Results are reassembled in schema order rather than completion order, so
    that two runs over an unchanged catalog produce identical files.

    Args:
      ctx: The run context.
      client: Workspace client.
      catalog: Catalog name.
      schemas: Schema records for that catalog.
      result: Stage result, degraded per failing schema.

    Returns:
      Table records, in schema then API order.
    """
    names = [str(s["name"]) for s in schemas if s.get("name")]
    if not names:
      return []

    by_schema: dict[str, list[JsonDict]] = {}
    done = 0
    with concurrency.thread_pool(
        ctx.settings.max_concurrency, name="dbx-metadata"
    ) as pool:
      futures = {
          pool.submit(
              self._list_schema_tables, ctx, client, catalog, schema
          ): schema
          for schema in names
      }
      for future in concurrent.futures.as_completed(futures):
        schema = futures[future]
        try:
          by_schema[schema] = future.result()
        except errors.ApiError as e:
          result.degrade(f"{catalog}.{schema}: {e}")
          by_schema[schema] = []
        done += 1
        ctx.console.heartbeat(done, len(names), "schemas", verb="Read")
    # This catalog is done; whatever runs next reports progress of its own.
    ctx.console.end_progress()

    tables: list[JsonDict] = []
    for schema in names:
      tables.extend(by_schema.get(schema, []))
    return tables

  def _list_schema_tables(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      catalog: str,
      schema: str,
  ) -> list[JsonDict]:
    """Lists one schema's tables, stamping identity onto each record.

    `setdefault` rather than assignment: where the API already names the
    catalog and schema, its answer is authoritative.
    """
    tables = ctx.call(
        f"tables.list({catalog}.{schema})",
        lambda: list(client.list_tables(catalog, schema)),
    )
    for table in tables:
      table.setdefault("catalog_name", catalog)
      table.setdefault("schema_name", schema)
    return tables

  # --- hive metastore -------------------------------------------------------

  def _collect_hive(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      client: ports.WorkspacePort,
      account: models.Account,
      payload: bundle_lib.Bundle,
      result: base.DumpResult,
  ) -> str | None:
    """Appends Hive Metastore tables to the bundle, if one is reachable.

    Args:
      ctx: The run context.
      ref: The workspace being dumped.
      client: Workspace client.
      account: Parsed account file, consulted for warehouses.
      payload: Bundle to append to.
      result: Stage result.

    Returns:
      The warehouse used, for the provenance record.
    """
    if not ctx.settings.hive_metastore:
      return None

    # Deleting the workspace's "hiveMetastore" block is the per-workspace way
    # to opt out, so an absent block is a decision, not a missing warehouse.
    hive_info = resolve_hive(account, ref.region, ref.name)
    if hive_info is None:
      ctx.console.debug(
          "Account file carries no hiveMetastore block; skipping the Hive"
          " Metastore"
      )
      return None
    catalog = hive_info.name

    # Read the warehouses now rather than trusting the account file's
    # snapshot of them: `state` is what decides whether this run starts a
    # warehouse and bills for it, and that answer is only true live. The
    # call is free.
    try:
      available = warehouses_lib.from_listing(
          ctx.call(f"{ref.name}: warehouses.list", client.list_warehouses)
      )
    except errors.ApiError as e:
      result.degrade(f"{ref.name}: cannot list SQL warehouses: {e}")
      return None

    choice = resolve_warehouse(
        ref.name,
        available=available,
        hive_info=hive_info,
        requested=ctx.settings.warehouse,
        auto_create=ctx.settings.auto_create_warehouse,
    )
    if choice.error:
      # Asked for the Hive Metastore and it cannot be read: say so loudly
      # rather than returning a bundle that is quietly missing a catalog.
      result.degrade(choice.error)
      return None
    if choice.create:
      return self._read_hive_on_temporary_warehouse(
          ctx, ref, client, catalog, payload, result
      )
    warehouse = choice.warehouse
    if warehouse is None:
      return None
    if choice.warning:
      result.warnings.append(choice.warning)
    return self._read_hive(ctx, client, warehouse, catalog, payload, result)

  def _read_hive_on_temporary_warehouse(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      client: ports.WorkspacePort,
      catalog: str,
      payload: bundle_lib.Bundle,
      result: base.DumpResult,
  ) -> str | None:
    """Reads the Hive Metastore on a warehouse created for the purpose.

    The warehouse is deleted however this returns. A warehouse that could not
    be created degrades the stage like any other missing warehouse; one that
    could not be *deleted* is only a warning, because the metadata read on it
    is complete and the leftover is a cost, not a hole in the dump.

    Args:
      ctx: The run context.
      ref: The workspace being dumped.
      client: Workspace client.
      catalog: The Hive Metastore catalog name.
      payload: Bundle to append to.
      result: Stage result.

    Returns:
      The (now deleted) warehouse's ID, for the provenance record.
    """
    warehouse_id = None
    try:
      with base.lease_temporary_warehouse(ctx, ref, client, result) as (
          lease,
          warehouse,
      ):
        errors_before = len(result.errors)
        warehouse_id = self._read_hive(
            ctx, client, warehouse, catalog, payload, result
        )
        if lease.kind == "serverless" and len(result.errors) > errors_before:
          result.warnings.append(
              "some Hive Metastore statements failed on a serverless"
              " warehouse. If those tables live on storage behind a firewall,"
              " serverless compute may not reach it; re-run with"
              " --auto_warehouse_type=pro to read from the workspace's own"
              " network."
          )
    except ephemeral_lib.EphemeralWarehouseError as e:
      result.degrade(f"{ref.name}: {e}")
      return None
    return warehouse_id

  def _read_hive(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      warehouse: warehouses_lib.SQLWarehouse,
      catalog: str,
      payload: bundle_lib.Bundle,
      result: base.DumpResult,
  ) -> str | None:
    """Reads the Hive Metastore on a chosen warehouse into the bundle.

    Log lines name the workspace through the console context, so it is not
    passed in.

    Args:
      ctx: The run context.
      client: Workspace client.
      warehouse: The warehouse to run statements on.
      catalog: The Hive Metastore catalog name.
      payload: Bundle to append to.
      result: Stage result.

    Returns:
      The warehouse used, for the provenance record.
    """
    warehouse_id = warehouse.id
    ctx.console.info(
        "Reading %s on SQL warehouse %s (%s, state %s)",
        catalog,
        warehouse_id,
        warehouse.name or "unnamed",
        warehouse.state or "unknown",
    )

    try:
      tables_by_schema = self._hive_inventory(
          ctx, client, warehouse_id, catalog, result
      )
    except errors.ApiError as e:
      # A workspace with Unity Catalog only has no hive_metastore to query,
      # and says so by failing the statement. That is not a dump failure.
      result.warnings.append(f"{catalog} unavailable: {e}")
      ctx.console.info("%s is not available in this workspace", catalog)
      return warehouse_id

    # The catalog answered, so it exists: record it and its schemas. These go
    # in before the dedupe check on purpose -- a workspace whose tables are
    # reused from the cache still needs its own catalog and schema records,
    # or its bundle would describe tables in a catalog it never declares.
    # Java omits both; see `hive.catalog_record` for why we do not.
    payload.catalogs.append(hive.catalog_record(catalog))
    payload.schemas.extend(
        hive.schema_record(schema, catalog=catalog)
        for schema in tables_by_schema
    )

    table_count = sum(len(rows) for rows in tables_by_schema.values())
    ctx.console.info(
        "Found %d tables in %d schemas in %s",
        table_count,
        len(tables_by_schema),
        catalog,
    )
    if not table_count:
      # Nothing to describe, and every empty metastore has the same
      # fingerprint: reusing one would be a meaningless cache hit.
      return warehouse_id

    key = origin.hive_origin(_table_names(tables_by_schema))

    def fetch() -> origin.HiveRecords:
      tables, failed = self._describe_hive_tables(
          ctx, client, warehouse_id, catalog, tables_by_schema, result
      )
      return origin.HiveRecords(tuple(tables), frozenset(failed))

    # Single-flight, as for Unity Catalog: a Hive Metastore shared with a
    # workspace being dumped right now is described once, not twice.
    records, from_cache = ctx.records.get_or_fetch_hive(
        key,
        fetch,
        on_wait=functools.partial(
            ctx.console.info,
            "%s matches a workspace whose Hive Metastore is being read right"
            " now; waiting for it...",
            catalog,
        ),
        check=ctx.cancel.check,
    )
    if from_cache:
      ctx.console.info(
          "%s matches an already-dumped workspace; reusing %d tables",
          catalog,
          len(records.tables),
      )
      ctx.console.debug("%s: reusing records from %s", catalog, key)
      if records.failed:
        records = self._retry_failed_hive_tables(
            ctx,
            client,
            warehouse_id,
            catalog,
            tables_by_schema,
            records,
            result,
        )
        ctx.records.improve_hive(key, records)
    payload.tables.extend(dict(t) for t in records.tables)
    if not from_cache:
      ctx.console.info(
          "Finished reading %s: %d tables", catalog, len(records.tables)
      )
    return warehouse_id

  def _retry_failed_hive_tables(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      warehouse_id: str,
      catalog: str,
      tables_by_schema: dict[str, list[JsonDict]],
      records: origin.HiveRecords,
      result: base.DumpResult,
  ) -> origin.HiveRecords:
    """Describes, on this workspace's warehouse, what another could not.

    A table can fail to describe on one warehouse and succeed on another: a
    serverless warehouse may not reach storage behind a firewall that the
    workspace's own network can. Only those tables are described again, not
    the whole metastore, so a table that fails everywhere costs one statement
    per workspace rather than a full pass.

    Args:
      ctx: The run context.
      client: Workspace client.
      warehouse_id: This workspace's warehouse.
      catalog: The Hive Metastore catalog name.
      tables_by_schema: This workspace's `SHOW TABLES` rows.
      records: The cached records, some of which could not be described.
      result: Stage result, degraded per table that fails here too.

    Returns:
      The records with every table that described here replaced.
    """
    ctx.console.info(
        "%s: describing %d table(s) another workspace could not",
        catalog,
        len(records.failed),
    )
    wanted: dict[str, list[JsonDict]] = {}
    for schema, rows in tables_by_schema.items():
      for row in rows:
        name = hive.value(row, hive.TABLE_NAME_KEYS)
        if (schema, name) in records.failed:
          wanted.setdefault(schema, []).append(row)
    retried, still_failed = self._describe_hive_tables(
        ctx, client, warehouse_id, catalog, wanted, result
    )
    fixed = {
        (t["schema_name"], t["table_name"]): t
        for t in retried
        if (t["schema_name"], t["table_name"]) not in still_failed
    }
    tables = tuple(
        fixed.get((t.get("schema_name"), t.get("table_name")), t)
        for t in records.tables
    )
    return origin.HiveRecords(tables, frozenset(records.failed - set(fixed)))

  def _hive_inventory(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      warehouse_id: str,
      catalog: str,
      result: base.DumpResult,
  ) -> dict[str, list[JsonDict]]:
    """Lists Hive Metastore schemas and their tables.

    Deliberately separate from the describe phase: these two statement kinds
    are cheap, and running them first is what lets an already-dumped metastore
    be recognised before the expensive per-table work begins.

    The two statements fail for different reasons, so they are handled
    differently. `SHOW SCHEMAS` failing means the catalog itself did not
    answer, which the caller reads as "there is no Hive Metastore here". One
    `SHOW TABLES` failing says nothing about the other schemas -- the likeliest
    cause is a schema whose listing exceeds the 25 MiB inline result limit, and
    losing an entire metastore over one oversized schema would be a wild
    overreaction. So that is degraded to the schema it affects, which is still
    recorded, empty, so the bundle does not quietly lose the database record
    too.

    Args:
      ctx: The run context.
      client: Workspace client.
      warehouse_id: Warehouse to run on.
      catalog: The Hive Metastore catalog name from the account file.
      result: Stage result, degraded per unreadable schema.

    Returns:
      Schema name to its raw `SHOW TABLES` rows.

    Raises:
      errors.ApiError: If the schema listing itself fails.
    """
    schema_rows = ctx.call(
        "hive: SHOW SCHEMAS",
        lambda: client.execute_statement(
            f"SHOW SCHEMAS IN {quote_identifier(catalog)}",
            warehouse_id=warehouse_id,
            sleep=ctx.cancel.sleep,
        ),
    )

    inventory: dict[str, list[JsonDict]] = {}
    for row in schema_rows:
      schema = hive.value(row, hive.SCHEMA_NAME_KEYS)
      if not schema:
        continue
      statement = (
          "SHOW TABLES IN"
          f" {quote_identifier(catalog)}.{quote_identifier(schema)}"
      )
      try:
        inventory[schema] = ctx.call(
            f"hive: SHOW TABLES ({schema})",
            lambda s=statement: client.execute_statement(
                s, warehouse_id=warehouse_id, sleep=ctx.cancel.sleep
            ),
        )
      except errors.ApiError as e:
        result.degrade(f"{catalog}.{schema}: cannot list tables: {e}")
        inventory[schema] = []
    return inventory

  def _describe_hive_tables(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      warehouse_id: str,
      catalog: str,
      tables_by_schema: dict[str, list[JsonDict]],
      result: base.DumpResult,
  ) -> tuple[list[JsonDict], set[tuple[str, str]]]:
    """Describes every Hive Metastore table and normalises the output.

    Serial on purpose. Every statement occupies the warehouse, and firing a
    few hundred `DESCRIBE`s at one warehouse concurrently earns throttling
    rather than speed.

    A table that cannot be described is still written, without columns, and
    is reported once per table as `<catalog>.<schema>.<table>: not described
    (<reason>): <error>`, the reason being a `hive.storage_failure` kind,
    `transient` or `other`. Those lines reach the run summary and the log file,
    so `grep ': not described ('` on a run's log lists every such table; a
    single warning per catalog gives the totals by reason as soon as the
    catalog is done.

    Args:
      ctx: The run context.
      client: Workspace client.
      warehouse_id: Warehouse to run on.
      catalog: The Hive Metastore catalog name from the account file.
      tables_by_schema: Output of `_hive_inventory`.
      result: Stage result, degraded per failing table.

    Returns:
      Normalised table records, in schema then listing order, and the
      `(schema, table)` of each one that could not be described. Those are
      in the records too, without columns.
    """
    total = sum(len(rows) for rows in tables_by_schema.values())
    tables: list[JsonDict] = []
    failed: set[tuple[str, str]] = set()
    done = 0
    failures: collections.Counter[str] = collections.Counter()

    for schema in sorted(tables_by_schema):
      for row in tables_by_schema[schema]:
        name = hive.value(row, hive.TABLE_NAME_KEYS)
        if not name:
          continue
        record = hive.base_record(schema, name, row, catalog=catalog)
        try:
          described = self._describe_one(
              ctx, client, warehouse_id, catalog, schema, name
          )
        except errors.ApiError as e:
          reason = _describe_failure_reason(e)
          failures[reason] += 1
          result.degrade(
              f"{catalog}.{schema}.{name}: not described ({reason}): {e}"
          )
          failed.add((schema, name))
          described = None
        hive.normalize(record, described)
        tables.append(record)
        done += 1
        ctx.console.heartbeat(done, total, "hive tables", verb="Read")
    ctx.console.end_progress()

    if failures:
      ctx.console.warn(
          "%s: %d of %d tables could not be described and were written"
          " without columns (%s); each is listed with its error among the"
          " failures",
          catalog,
          sum(failures.values()),
          total,
          ", ".join(f"{reason}: {n}" for reason, n in failures.most_common()),
      )
    return tables, failed

  def _describe_one(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      warehouse_id: str,
      catalog: str,
      schema: str,
      table: str,
  ) -> list[JsonDict]:
    """Describes one table, falling back to the non-extended form.

    Some runtimes reject `DESCRIBE TABLE EXTENDED` on particular table kinds.
    Losing the detailed block is much better than losing the table.

    The fallback is not attempted when it cannot help. A Delta table's schema
    lives in its transaction log, so when the warehouse cannot read the
    table's storage, plain `DESCRIBE` fails exactly as the extended form did,
    after the same wait. A transient error has already been retried as long as
    the policy allows, and is likelier to recur than to clear. In one customer
    dump, tables failing on storage took about 15 of the run's 22 hours, half
    of it spent on this second attempt.

    Raises:
      errors.ApiError: If the table cannot be described.
    """
    qualified = f"{quote_identifier(catalog)}.{quote_identifier(schema)}.{quote_identifier(table)}"
    try:
      return ctx.call(
          f"hive: DESCRIBE EXTENDED ({schema}.{table})",
          lambda: client.execute_statement(
              f"DESCRIBE TABLE EXTENDED {qualified}",
              warehouse_id=warehouse_id,
              sleep=ctx.cancel.sleep,
          ),
      )
    except errors.ApiError as e:
      if _describe_failure_reason(e) != _OTHER_FAILURE:
        raise
      ctx.console.debug(
          "DESCRIBE TABLE EXTENDED failed for %s: %s; falling back to"
          " DESCRIBE TABLE",
          qualified,
          e,
      )
      return ctx.call(
          f"hive: DESCRIBE ({schema}.{table})",
          lambda: client.execute_statement(
              f"DESCRIBE TABLE {qualified}",
              warehouse_id=warehouse_id,
              sleep=ctx.cancel.sleep,
          ),
      )

  # --- metastore output -------------------------------------------------------

  def finalize(self, ctx: base.DumpContext) -> list[base.DumpResult]:
    """Writes one bundle per Unity Catalog metastore the run touched.

    This runs after the last workspace rather than alongside each one. A
    metastore's contents are the union of what the workspaces attached to it
    could see, so writing after each workspace would spend most of the run
    publishing a metastore that is only partly read, and would rewrite the
    same files once per workspace to get there.

    The consequence worth knowing: the bundle describes what *this run* saw.
    Narrowing a run with `--workspace` narrows the union, so the metastore
    bundle it writes is only as wide as the workspaces in scope. The
    contributing workspaces are named in `compilerworks-arguments.txt` so
    that a narrow bundle can be recognised as one.

    Args:
      ctx: The run context, holding the accumulated records.

    Returns:
      One result per metastore written, empty on a dry run.
    """
    if ctx.settings.dry_run:
      return []
    return [
        self._write_metastore(ctx, key, records)
        for key, records in ctx.metastores.drain()
    ]

  def _write_metastore(
      self,
      ctx: base.DumpContext,
      key: metastores_lib.MetastoreKey,
      records: metastores_lib.MetastoreRecords,
  ) -> base.DumpResult:
    """Writes one metastore's bundle.

    Args:
      ctx: The run context.
      key: Which metastore, and where it goes in the tree.
      records: Its records, unioned across the workspaces that reported them.

    Returns:
      The result for this metastore.
    """
    started = time.monotonic()
    result = base.DumpResult(stage=self.name, ref=str(key))

    payload = records.to_bundle()
    workspaces = sorted(records.workspaces)
    directory = ctx.layout.metastore_bundle_dir(
        key.account_dir_name, key.region, key.metastore_id
    )
    arguments = {
        "connector": bundle_lib.FORMAT_NAME,
        "account": key.account_id,
        "region": key.region,
        "metastore": key.metastore_id,
        # Whose credentials this union was assembled from. A catalog that no
        # workspace in the run could see is not in the bundle, so this is the
        # honest scope of the dump rather than of the metastore.
        "workspace": workspaces,
        "database": [c.get("name") for c in payload.catalogs],
        # Never here. The legacy Hive Metastore is workspace-local and
        # unshared, so it belongs to a workspace bundle and to no metastore.
        "hive-metastore": False,
        "dedupe": ctx.settings.dedupe,
    }
    result.paths.extend(
        bundle_lib.write(
            directory,
            payload,
            versions=version.components(),
            arguments=arguments,
        )
    )
    result.items_written = len(payload.tables)

    if key.metastore_id == metastores_lib.UNKNOWN_METASTORE:
      result.warnings.append(
          "no metastore ID was reported for these catalogs, by the catalog"
          " listing or by databricks-account.json; they are filed under"
          f" {metastores_lib.UNKNOWN_METASTORE!r}"
      )

    ctx.console.debug(
        "Wrote %s (%d catalogs, %d schemas, %d tables, from %d workspace(s))",
        directory,
        len(payload.catalogs),
        len(payload.schemas),
        len(payload.tables),
        len(workspaces),
        ref=str(key),
    )
    result.duration_s = time.monotonic() - started
    return result

  # --- workspace output -------------------------------------------------------

  def _write(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      payload: bundle_lib.Bundle,
      warehouse_id: str | None,
      result: base.DumpResult,
  ) -> None:
    """Writes this workspace's own bundle: its legacy Hive Metastore.

    Written even when that is nothing at all -- an empty bundle is still a
    complete one, and a consumer that walks the tree should find the same
    file set under every workspace rather than having to handle a directory
    that is sometimes absent.

    Args:
      ctx: The run context.
      ref: The workspace being dumped.
      payload: Its records.
      warehouse_id: The warehouse the Hive Metastore was read on, if any.
      result: Stage result, extended with the paths written.
    """
    directory = ctx.layout.bundle_dir(
        ref.account.dir_name, ref.region, ref.name
    )
    arguments = {
        "connector": bundle_lib.FORMAT_NAME,
        "host": ref.host,
        "account": ref.account.account_id,
        "region": ref.region,
        "workspace": ref.name,
        "warehouse": warehouse_id,
        # Taken from the bundle, so it names what is actually in these files:
        # the Hive Metastore, if one was read. The workspace's Unity catalogs
        # are named in its metastore's bundle instead, which is where their
        # records now live.
        "database": [c.get("name") for c in payload.catalogs],
        "hive-metastore": ctx.settings.hive_metastore,
        "dedupe": ctx.settings.dedupe,
    }
    result.paths.extend(
        bundle_lib.write(
            directory,
            payload,
            versions=version.components(),
            arguments=arguments,
        )
    )
    ctx.console.debug(
        "wrote %s (%d catalogs, %d schemas, %d tables)",
        directory,
        len(payload.catalogs),
        len(payload.schemas),
        len(payload.tables),
    )

  def _write_metadata(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      result: base.DumpResult,
  ) -> None:
    """Writes or updates the workspace-level dumper-metadata.json."""
    workspace_dir = ctx.layout.workspace_dir(
        ref.account.dir_name, ref.region, ref.name
    )
    existing = layout_lib.read_metadata(workspace_dir)
    scopes: list[str] = sorted(
        set(existing.scopes if existing else []) | {self.name}
    )
    profile, principal = base.credential_fields(ref)
    partial, notes = base.merged_status(existing, result)
    path = layout_lib.write_metadata(
        workspace_dir,
        models.DumperMetadata(
            kind="workspace",
            id=existing.id if existing else ref.name,
            name=ref.name,
            host=ref.host,
            profile=profile,
            principal=principal,
            region=ref.region,
            account_id=ref.account.account_id,
            dumped_at=models.utc_now_iso(),
            dumper_version=version.__version__,
            scopes=scopes,
            partial=partial,
            notes=notes,
        ),
    )
    result.paths.append(path)
