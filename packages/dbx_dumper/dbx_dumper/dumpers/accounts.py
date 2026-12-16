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

"""The `accounts` stage: discovers structure into databricks-account.json.

Rewritten from `discover_databricks_account.py`, which drove seven different
`databricks` CLI subprocesses. Everything here goes through `AccountPort` and
`WorkspacePort` instead, so the shipped wheel needs no CLI on the customer's
machine.

Two behavioural fixes came with the rewrite:

* The original assembled the payload with snake_case keys and validated it
  against models declaring camelCase aliases, so `linkedCatalogs`, `httpPath`
  and `sqlWarehouses` were silently discarded on every run. Models are built
  directly here, and `models.py` now accepts field names as well as aliases.
* The original probed every workspace profile in the config, regardless of
  which account it belonged to. Probing is now scoped to workspaces that this
  account actually owns.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import concurrent.futures
import dataclasses
import time
from typing import Any, ClassVar

from .. import concurrency
from .. import config
from .. import errors
from .. import layout as layout_lib
from .. import models
from .. import ports
from .. import selection
from .. import version
from . import base

_UNKNOWN_REGION = "unknown"

_CLOUD_HOST_SUFFIX = {
    "azure": "azuredatabricks.net",
    "aws": "cloud.databricks.com",
    "gcp": "gcp.databricks.com",
}


def infer_host(workspace: Mapping[str, Any]) -> str:
  """Derives a workspace URL from an account API workspace record.

  The account API returns `workspace_url` on some clouds and only
  `deployment_name` + `cloud` on others; Azure in particular omits the URL.

  Args:
    workspace: One entry from the account workspaces listing.

  Returns:
    The workspace URL, or an empty string if it cannot be derived.
  """
  url = str(workspace.get("workspace_url") or "")
  if url:
    return url

  deployment_name = workspace.get("deployment_name")
  if not deployment_name:
    return ""

  suffix = _CLOUD_HOST_SUFFIX.get(str(workspace.get("cloud") or "").lower())
  if not suffix:
    return ""
  return f"https://{deployment_name}.{suffix}"


@dataclasses.dataclass
class WorkspaceProbe:
  """What a workspace-level connection told us about itself."""

  metastore_id: str | None = None
  # The "disable legacy access" setting: True means this workspace has no
  # hive_metastore. None means the question could not be answered.
  legacy_access_disabled: bool | None = None
  catalogs: list[str] = dataclasses.field(default_factory=list)


def build_account(
    workspaces: Sequence[Mapping[str, Any]],
    metastores: Sequence[Mapping[str, Any]],
    assignments: Mapping[str, list[str]],
    probes: Mapping[str, WorkspaceProbe],
) -> models.Account:
  """Assembles the account model.

  Args:
    workspaces: Account workspace listing.
    metastores: Account metastore listing.
    assignments: Metastore ID to the workspace IDs assigned to it.
    probes: Workspace host netloc to what that workspace reported.

  Returns:
    The populated account structure, keyed by region.
  """
  catalogs_by_metastore: dict[str, set[str]] = {
      str(m.get("metastore_id")): set()
      for m in metastores
      if m.get("metastore_id")
  }
  for probe in probes.values():
    if probe.metastore_id:
      catalogs_by_metastore.setdefault(probe.metastore_id, set()).update(
          probe.catalogs
      )

  metastore_by_workspace_id: dict[str, str] = {}
  for metastore_id, workspace_ids in assignments.items():
    for workspace_id in workspace_ids:
      metastore_by_workspace_id[str(workspace_id)] = metastore_id

  regions: dict[str, models.Region] = {}

  def region_for(name: str) -> models.Region:
    return regions.setdefault(name, models.Region())

  for metastore in metastores:
    metastore_id = metastore.get("metastore_id")
    if not metastore_id:
      continue
    region = region_for(str(metastore.get("region") or _UNKNOWN_REGION))
    region.metastores[str(metastore_id)] = models.Metastore(
        catalogs={
            name: models.Catalog()
            for name in sorted(catalogs_by_metastore.get(str(metastore_id), ()))
        }
    )

  for workspace in workspaces:
    name = workspace.get("workspace_name")
    if not name:
      continue
    location = workspace.get("location") or workspace.get("region")
    region = region_for(str(location or _UNKNOWN_REGION))
    host = infer_host(workspace)
    probe = probes.get(config.normalize_host(host), WorkspaceProbe())

    metastore_id = probe.metastore_id or metastore_by_workspace_id.get(
        str(workspace.get("workspace_id") or "")
    )
    linked_catalogs: dict[str, list[str]] = {}
    if metastore_id and probe.catalogs:
      linked_catalogs[metastore_id] = sorted(set(probe.catalogs))

    # No API lists hive_metastore, so its presence cannot be read directly.
    # But "disable legacy access" can be, and when it is on the workspace
    # has no hive_metastore at all -- that is what hides it from Catalog
    # Explorer. So the block is written by default and withdrawn only on
    # that positive evidence; an unreadable setting leaves it in place.
    # Deleting the block by hand is still the manual opt-out.
    hive_metastore = None
    if probe.legacy_access_disabled is not True:
      hive_metastore = models.HiveMetastoreInfo()

    region.workspaces[str(name)] = models.WorkspaceInfo(
        host=host,
        linked_catalogs=linked_catalogs,
        hive_metastore=hive_metastore,
    )

  return models.Account(root=dict(sorted(regions.items())))


class AccountsDumper:
  """Discovers and writes the account structure."""

  name: ClassVar[str] = "accounts"
  granularity: ClassVar[str] = base.ACCOUNT_GRANULARITY
  requires: ClassVar[tuple[str, ...]] = ()

  def dump(
      self, ctx: base.DumpContext, ref: selection.AccountRef
  ) -> base.DumpResult:
    """Runs account discovery for one account."""
    started = time.monotonic()
    result = base.DumpResult(stage=self.name, ref=str(ref))

    if not selection.has_account_profile(ref, ctx.profiles):
      if ref.profile == selection.NO_ACCOUNT_PROFILE:
        detail = (
            "No account-level ('accounts.*') profile is configured for account"
            f" {ref.account_id!r}"
        )
      else:
        detail = (
            f"Profile {ref.profile!r} for account {ref.account_id!r} addresses"
            " a workspace host rather than a Databricks account console"
            " ('https://accounts....')"
        )
      result.fail(
          f"{detail}. Configure an account-level profile with Account Admin"
          " permissions to run 'dbx-dump init', or use 'dbx-dump dump' with"
          " an existing databricks-account.json."
      )
      result.duration_s = time.monotonic() - started
      return result

    try:
      client = ctx.clients.account(ref.profile)
      workspaces = ctx.call("account.workspaces.list", client.list_workspaces)
      metastores = ctx.call("account.metastores.list", client.list_metastores)
    except (errors.ApiError, errors.ConfigError) as e:
      result.fail(str(e))
      result.duration_s = time.monotonic() - started
      return result

    if not workspaces and not metastores:
      result.status = "FAILURE"
      result.errors.append(
          "Account returned no workspaces and no metastores; check that the "
          f"profile {ref.profile!r} has account admin permissions."
      )
      result.duration_s = time.monotonic() - started
      return result

    assignments = self._fetch_assignments(ctx, client, metastores, result)
    probes = self._probe_workspaces(ctx, ref, workspaces, result)

    account = build_account(workspaces, metastores, assignments, probes)
    result.paths.extend(self._write(ctx, ref, client, account))
    result.items_written = len(result.paths)
    result.duration_s = time.monotonic() - started
    return result

  def _fetch_assignments(
      self,
      ctx: base.DumpContext,
      client: ports.AccountPort,
      metastores: list[ports.JsonDict],
      result: base.DumpResult,
  ) -> dict[str, list[str]]:
    """Fetches metastore-to-workspace assignments, tolerating failures."""
    assignments: dict[str, list[str]] = {}
    for metastore in metastores:
      metastore_id = metastore.get("metastore_id")
      if not metastore_id:
        continue
      mid = str(metastore_id)
      try:
        assignments[mid] = ctx.call(
            f"metastore_assignments.list({mid})",
            lambda i=mid: client.list_metastore_assignments(i),
        )
      except errors.ApiError as e:
        result.warnings.append(f"metastore {metastore_id}: {e}")
    return assignments

  def _probe_workspaces(
      self,
      ctx: base.DumpContext,
      ref: selection.AccountRef,
      workspaces: list[ports.JsonDict],
      result: base.DumpResult,
  ) -> dict[str, WorkspaceProbe]:
    """Connects to each workspace and asks what it has.

    The catalogs a workspace can see and the metastore it is attached to are
    only visible from inside it, so this is unavoidable.

    A workspace that cannot be probed is **warned about, not failed**. The
    workspace itself comes from the account API and is written to the file
    either way; only its `linkedCatalogs` are missing, and at this point
    nobody has asked to dump its contents yet. Whether the credentials are
    good enough for that is the `access` stage's question, and it is asked
    against the scope the operator has had a chance to edit -- failing here
    would reject a workspace the operator was about to delete from the file.

    Args:
      ctx: The run context.
      ref: The account being discovered.
      workspaces: Raw workspace records from the account API.
      result: The stage result, warned on in place.

    Returns:
      Probes keyed by workspace netloc.
    """
    resolver = selection.credential_resolver(ref, ctx.profiles)
    probes: dict[str, WorkspaceProbe] = {}

    def unprobed(message: str) -> None:
      """Records a workspace that stays in the file without its catalogs."""
      result.warnings.append(message)
      ctx.console.warn(message)

    def _probe_one(
        name: Any, credential: config.Credential
    ) -> WorkspaceProbe | Exception:
      probe = WorkspaceProbe()
      try:
        workspace_client = ctx.clients.workspace(credential)
        ctx.console.debug("%s: probing as %s", name, credential.describe())
        probe.metastore_id = ctx.call(
            f"{name}: metastores.current",
            workspace_client.current_metastore_id,
        )
        probe.legacy_access_disabled = ctx.call(
            f"{name}: settings.disable_legacy_access",
            workspace_client.legacy_access_disabled,
        )
        probe.catalogs = ctx.call(
            f"{name}: catalogs.list", workspace_client.list_catalogs
        )
        legacy = {
            True: "disabled (no hive_metastore)",
            False: "allowed",
            None: "unreadable, assuming allowed",
        }[probe.legacy_access_disabled]
        ctx.console.debug(
            "%s: metastore=%s catalogs=%d legacy-access=%s",
            name,
            probe.metastore_id,
            len(probe.catalogs),
            legacy,
        )
        return probe
      except (errors.ApiError, errors.ConfigError) as e:
        return e

    if not workspaces:
      return probes

    # Deduplicate network probes by non-empty netloc for workspaces with a
    # usable credential, while keeping all workspace records for deterministic
    # warning/probe assembly below.
    unique_to_probe: dict[str, tuple[Any, config.Credential]] = {}
    for w in workspaces:
      host = infer_host(w)
      netloc = config.normalize_host(host)
      if netloc and netloc not in unique_to_probe:
        credential = resolver.for_host(host)
        if credential is not None:
          unique_to_probe[netloc] = (w.get("workspace_name"), credential)

    max_workers = max(1, ctx.settings.max_concurrency)
    probe_items = list(unique_to_probe.items())
    by_netloc: dict[str, WorkspaceProbe | Exception] = {}
    if len(probe_items) <= 1 or max_workers == 1:
      for idx, (netloc, (name, cred)) in enumerate(probe_items, start=1):
        by_netloc[netloc] = _probe_one(name, cred)
        ctx.console.heartbeat(
            idx, len(probe_items), "workspaces", verb="Checked"
        )
    else:
      with concurrency.thread_pool(max_workers, name="dbx-probe") as pool:
        futures = [
            pool.submit(_probe_one, name, cred)
            for _, (name, cred) in probe_items
        ]
        for done, future in enumerate(
            concurrent.futures.as_completed(futures), start=1
        ):
          future.result()
          ctx.console.heartbeat(
              done, len(probe_items), "workspaces", verb="Checked"
          )
      for (netloc, _), future in zip(probe_items, futures):
        by_netloc[netloc] = future.result()

    for w in workspaces:
      host = infer_host(w)
      netloc = config.normalize_host(host)
      name = w.get("workspace_name")
      if not netloc:
        unprobed(
            f"workspace {name!r}: the account API reported no host for it,"
            " so it cannot be probed; its catalogs will be missing from"
            " the account structure"
        )
        continue
      if netloc not in by_netloc:
        unprobed(
            f"workspace {name!r} ({host}): no usable credential, so its"
            " catalogs will be missing from the account structure. Add the"
            " service principal to this workspace, or add a profile for"
            " this host, before dumping its contents."
        )
        continue
      outcome = by_netloc[netloc]
      if isinstance(outcome, Exception):
        unprobed(
            f"workspace {name!r}: {outcome}. Its catalogs will be missing from"
            " the account structure; grant access before dumping its"
            " contents."
        )
      else:
        probes[netloc] = outcome

    return probes

  def _write(
      self,
      ctx: base.DumpContext,
      ref: selection.AccountRef,
      client: ports.AccountPort,
      account: models.Account,
  ) -> list[Any]:
    """Writes the account JSON and its metadata sidecar."""
    account_dir = ctx.layout.account_dir(ref.dir_name)
    if ctx.settings.dry_run:
      return []

    layout_lib.win_long_path(account_dir).mkdir(
        parents=True, exist_ok=True, mode=0o700
    )
    account_path = ctx.layout.account_file(ref.dir_name)
    long_account_path = layout_lib.win_long_path(account_path)
    # Editing this file to narrow the dump is step two of the documented flow,
    # so rediscovering over the top of it throws away the user's work. That is
    # a legitimate thing to want; doing it without saying so is not.
    if long_account_path.exists():
      ctx.console.warn(
          "Overwriting %s; any edits narrowing the dump are lost.", account_path
      )
    long_account_path.write_text(
        account.model_dump_json(indent=2, by_alias=True) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    ctx.prime_account(account_path, account)

    metadata_path = layout_lib.write_metadata(
        account_dir,
        models.DumperMetadata(
            kind="account",
            id=client.account_id or ref.account_id,
            name=ref.dir_name,
            host=client.host or ref.host,
            profile=ref.profile,
            dumped_at=models.utc_now_iso(),
            dumper_version=version.__version__,
            scopes=list(ctx.settings.scopes),
        ),
    )

    regions = len(account.root)
    workspace_count = sum(len(r.workspaces) for r in account.root.values())
    catalog_count = sum(
        len(m.catalogs)
        for r in account.root.values()
        for m in r.metastores.values()
    )
    ctx.console.debug(
        "wrote %s (%d regions, %d workspaces, %d catalogs)",
        account_path,
        regions,
        workspace_count,
        catalog_count,
    )
    return [account_path, metadata_path]
