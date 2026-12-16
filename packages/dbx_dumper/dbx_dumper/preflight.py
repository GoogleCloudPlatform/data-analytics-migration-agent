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

"""Validates access to everything in scope, before anything is extracted.

The dumper used to discover its own limitations as it went: a workspace with
no matching profile was skipped with a warning, an unreadable setting was
treated as unset, and a caller with no Unity Catalog grants got an empty
catalog listing that looked exactly like an account with no catalogs. Each of
those produced a dump that was quietly incomplete, and a dump that is quietly
incomplete is worse than one that failed, because it is the one that gets
handed downstream and believed.

So access is checked up front, for every workspace in scope, and any gap stops
the run before the first byte is written. "In scope" is
`databricks-account.json`
as the operator left it, narrowed by `--workspace` and `--region`. That file
already records decisions rather than observations, so deleting an entry is the
supported way to say "not that one" -- which is what makes failing on the rest
reasonable rather than obstructive.

The check that matters most is `catalogs`, and it works only because two
different views of the same account are available. The account API enumerates
the catalogs a metastore holds using account-admin rights; the workspace API
returns the subset the *workspace credential* is allowed to see. Comparing them
converts the silent failure -- `200 []`, an empty bundle, a green summary --
into a named list of catalogs and the grant that would fix them.

This module deliberately depends on no dumper. It takes ports and plain data,
so the interesting cases are testable without a client: an account view that
claims eleven catalogs against a workspace view that returns seven.
"""

from __future__ import annotations

import collections
from collections.abc import Callable, Collection, Mapping, Sequence
import concurrent.futures
import dataclasses
from typing import Any

from . import concurrency
from . import config
from . import errors
from . import models
from . import ports
from . import selection
from . import warehouses as warehouses_lib

# Check names. They appear in `--json` output, so they are part of the
# interface and are spelled once here.
CHECK_CREDENTIAL = "credential"
CHECK_AUTHENTICATION = "authentication"
CHECK_ADMIN = "admin"
CHECK_CATALOGS = "catalogs"
CHECK_WAREHOUSE = "warehouse"

# How many names to list before summarising. A workspace missing three
# catalogs should name them; one missing four hundred should not fill the
# terminal with the evidence that it has no Unity Catalog grants at all.
_MAX_NAMED = 6


@dataclasses.dataclass(frozen=True)
class Finding:
  """One reason the run cannot proceed.

  Every finding carries its own remediation, because the person who has to act
  on it is usually not the person running the tool: the output is meant to be
  forwardable to a Databricks administrator as-is.
  """

  workspace: str
  check: str
  detail: str
  remediation: str

  def to_json(self) -> dict[str, str]:
    """Returns a JSON-serialisable representation."""
    return {
        "workspace": self.workspace,
        "check": self.check,
        "detail": self.detail,
        "remediation": self.remediation,
    }


@dataclasses.dataclass
class Report:
  """What preflight learned about every workspace in scope."""

  findings: list[Finding] = dataclasses.field(default_factory=list)
  # Workspace label to the credential it was reached with. Recorded even when
  # the workspace passes, because "which principal read this workspace" is not
  # obvious once one service principal covers the whole account.
  credentials: dict[str, str] = dataclasses.field(default_factory=dict)
  # Workspaces whose admin rights could not be determined either way. Not a
  # finding -- nothing is known -- but worth showing, since it is the state in
  # which an incomplete `code` or `jobs` stage would go unexplained.
  admin_unknown: list[str] = dataclasses.field(default_factory=list)
  # Workspaces where `--auto_create_warehouse` will create a temporary
  # warehouse. Not a finding -- the run can proceed -- but it creates a
  # billable resource, so it is shown before extraction starts.
  will_create_warehouse: list[str] = dataclasses.field(default_factory=list)
  checked: int = 0

  @property
  def ok(self) -> bool:
    """Whether every workspace in scope can be read."""
    return not self.findings

  @property
  def failed_workspaces(self) -> list[str]:
    """The distinct workspaces with at least one finding, in first-seen order."""
    return list(dict.fromkeys(f.workspace for f in self.findings))

  def add(
      self, workspace: str, check: str, detail: str, remediation: str
  ) -> None:
    """Records one finding."""
    self.findings.append(
        Finding(
            workspace=workspace,
            check=check,
            detail=detail,
            remediation=remediation,
        )
    )

  def render(self) -> list[str]:
    """Renders the findings as the block printed before the run aborts.

    Grouped by workspace rather than listed flat: a single missing grant
    usually trips several checks, and reading them together is what makes the
    common cause obvious.

    Returns:
      The lines to print.
    """
    if self.ok:
      return []
    by_workspace: dict[str, list[Finding]] = collections.defaultdict(list)
    for finding in self.findings:
      by_workspace[finding.workspace].append(finding)
    lines = [
        (
            f"Preflight failed: {len(self.findings)} problem(s) in"
            f" {len(by_workspace)} of {self.checked} workspace(s)."
        ),
        "",
    ]
    for workspace, ws_findings in by_workspace.items():
      lines.append(f"  {workspace}")
      for finding in ws_findings:
        lines.append(f"    x {finding.detail}")
        lines.append(f"      -> {finding.remediation}")
      lines.append("")
    lines.append(
        "Nothing was dumped. Grant the access above, or remove these"
        " workspaces from databricks-account.json and re-run."
    )
    return lines

  def to_json(self) -> dict[str, Any]:
    """Returns a JSON-serialisable representation."""
    return {
        "ok": self.ok,
        "checked": self.checked,
        "findings": [f.to_json() for f in self.findings],
        "credentials": dict(self.credentials),
        "adminUnknown": list(self.admin_unknown),
        "willCreateWarehouse": list(self.will_create_warehouse),
    }


@dataclasses.dataclass(frozen=True)
class Target:
  """One workspace to validate, with what the account says it holds."""

  ref: selection.WorkspaceRef
  info: models.WorkspaceInfo | None = None
  metastores: Mapping[str, models.Metastore] | None = None


def _named(items: Collection[str]) -> str:
  """Renders a list of names, summarising a long one."""
  ordered = sorted(items)
  if len(ordered) <= _MAX_NAMED:
    return ", ".join(ordered)
  shown = ", ".join(ordered[:_MAX_NAMED])
  return f"{shown} (+{len(ordered) - _MAX_NAMED} more)"


def expected_catalogs_by_metastore(
    info: models.WorkspaceInfo | None,
    metastores: Mapping[str, models.Metastore] | None = None,
) -> dict[str, set[str]]:
  """Returns expected Unity Catalog catalogs per metastore for a workspace.

  When `metastores` is provided and contains a metastore ID linked by the
  workspace, the workspace's `linkedCatalogs` for that metastore are
  intersected with `metastores[metastore_id].catalogs`. This allows an
  operator to narrow the dump by deleting catalogs from the metastore block
  without having to edit every workspace's `linkedCatalogs` list as well.

  Args:
    info: The workspace's entry in `databricks-account.json`, if it has one.
    metastores: The region's metastore map from `databricks-account.json`, if
      available.

  Returns:
    Metastore ID to expected catalog names.
  """
  if info is None:
    return {}
  result: dict[str, set[str]] = {}
  for metastore_id, catalogs in info.linked_catalogs.items():
    if metastores is not None and metastore_id in metastores:
      allowed = {name.lower() for name in metastores[metastore_id].catalogs}
      filtered = {c for c in catalogs if c.lower() in allowed}
    else:
      filtered = set(catalogs)
    if filtered:
      result[metastore_id] = filtered
  return result


def expected_catalogs(
    info: models.WorkspaceInfo | None,
    metastores: Mapping[str, models.Metastore] | None = None,
) -> set[str]:
  """Returns the Unity Catalog catalogs the account attributes to a workspace.

  Args:
    info: The workspace's entry in `databricks-account.json`, if it has one.
    metastores: The region's metastore map from `databricks-account.json`, if
      available.

  Returns:
    Catalog names, across every metastore the workspace is linked to. The
    legacy `hive_metastore` is deliberately absent: it is not a Unity catalog
    and never appears in the workspace-level listing this is compared against.
  """
  return {
      catalog
      for catalogs in expected_catalogs_by_metastore(info, metastores).values()
      for catalog in catalogs
  }


class _WorkspaceCheck:
  """Runs every check for one workspace, accumulating findings."""

  def __init__(
      self,
      target: Target,
      *,
      clients: ports.ClientFactory,
      call: Callable[[str, Callable[[], Any]], Any],
      report: Report,
      hive_metastore: bool,
      jobs_lineage: bool = False,
      warehouse: str | None = None,
      visible_by_metastore: dict[str, set[str]] | None = None,
      needed_metastores: Collection[str] = (),
      auto_create_warehouse: bool = False,
  ):
    self._target = target
    self._clients = clients
    self._call = call
    self._report = report
    self._hive_metastore = hive_metastore
    self._jobs_lineage = jobs_lineage
    self._warehouse = warehouse
    self._auto_create_warehouse = auto_create_warehouse
    self._label = str(target.ref)
    self._visible_by_metastore = (
        visible_by_metastore if visible_by_metastore is not None else {}
    )
    self._needed_metastores = set(needed_metastores)
    self._pre_catalog_findings: list[Finding] = []
    self._catalog_findings: list[Finding] = []
    self._warehouse_findings: list[Finding] = []
    self._expected_by_ms: dict[str, set[str]] = {}
    self._actual_lower: set[str] | None = None
    # What `_check_admin` found: True, False, or None when it could not tell.
    self._is_admin: bool | None = None

  def _add_to(
      self, bucket: list[Finding], check: str, detail: str, remediation: str
  ) -> None:
    bucket.append(
        Finding(
            workspace=self._label,
            check=check,
            detail=detail,
            remediation=remediation,
        )
    )

  def run(self) -> None:
    """Validates the workspace, recording what is wrong with it."""
    credential = self._target.ref.credential
    if credential is None:
      self._add_to(
          self._pre_catalog_findings,
          CHECK_CREDENTIAL,
          f"no usable credential for {self._target.ref.host}",
          "add the service principal to this workspace, or add a profile for"
          " this host to the Databricks config",
      )
      return

    self._report.credentials[self._label] = credential.describe()
    client = self._connect(credential)
    if client is None:
      return

    self._check_admin(client)
    self._check_catalogs(client)
    self._check_warehouse(client)

  def finalize(self) -> None:
    """Evaluates cross-workspace catalog visibility and flushes findings."""
    if self._expected_by_ms and self._actual_lower is not None:
      expected = {
          c for cats in self._expected_by_ms.values() for c in cats
      }
      visible = set(self._actual_lower)
      for ms_id in self._expected_by_ms:
        visible.update(self._visible_by_metastore.get(ms_id, set()))
      missing = {c for c in expected if c.lower() not in visible}
      if missing:
        self._add_to(
            self._catalog_findings,
            CHECK_CATALOGS,
            f"{len(missing)} of {len(expected)} catalogs not visible:"
            f" {_named(missing)}",
            "grant USE CATALOG + USE SCHEMA + BROWSE on them, bind them to an"
            " in-scope workspace if isolated, or make the principal a"
            " metastore admin",
        )
    self._report.findings.extend(self._pre_catalog_findings)
    self._report.findings.extend(self._catalog_findings)
    self._report.findings.extend(self._warehouse_findings)

  def _connect(
      self, credential: config.Credential
  ) -> ports.WorkspacePort | None:
    """Builds a client and proves the credentials work.

    Args:
      credential: The resolved credential for this workspace.

    Returns:
      A live client, or None when the workspace could not be reached -- in
      which case every later check would fail for the same reason and is not
      worth running.
    """
    try:
      client = self._clients.workspace(credential)
      self._call(f"{self._label}: ping", client.ping)
    except errors.ConfigError as e:
      self._add_to(
          self._pre_catalog_findings,
          CHECK_AUTHENTICATION,
          f"{credential.describe()} could not be initialised: {e}",
          "check the credentials in the Databricks config",
      )
      return None
    except errors.ApiError as e:
      remediation = (
          "add the service principal to this workspace and grant it the Admin"
          " role"
          if credential.is_borrowed
          else "check that the profile's token is valid and not expired"
      )
      self._add_to(
          self._pre_catalog_findings,
          CHECK_AUTHENTICATION,
          f"{credential.describe()} was refused: {e}",
          remediation,
      )
      return None
    return client

  def _check_admin(self, client: ports.WorkspacePort) -> None:
    """Checks for workspace-admin rights.

    Admin is what makes `code` and `jobs` complete: workspace objects and jobs
    are ACL-filtered per item, so a non-admin principal reads whatever subset
    it happens to have been granted and reports success.
    """
    try:
      is_admin = self._call(f"{self._label}: admin probe", client.admin_probe)
    except errors.ApiError:
      is_admin = None
    self._is_admin = is_admin

    if is_admin is None:
      self._report.admin_unknown.append(self._label)
      return
    if not is_admin:
      self._add_to(
          self._pre_catalog_findings,
          CHECK_ADMIN,
          "not a workspace admin -- notebooks and jobs would be filtered to"
          " whatever this principal happens to have been granted",
          "grant the principal the Admin role on this workspace",
      )

  def _check_catalogs(self, client: ports.WorkspacePort) -> None:
    """Lists workspace catalogs and records visibility per metastore.

    Unity Catalog metadata is dumped once per metastore, unioned over all
    in-scope workspaces attached to it. A catalog in `linkedCatalogs` may be
    isolated (`isolation_mode = ISOLATED`) to one workspace and therefore
    invisible to sibling workspaces on the same metastore even for a metastore
    admin. A catalog is therefore considered reachable if at least one
    in-scope workspace attached to its metastore can see it.
    """
    expected_by_ms = expected_catalogs_by_metastore(
        self._target.info, self._target.metastores
    )
    ws_metastores = (
        set(self._target.info.linked_catalogs)
        if self._target.info is not None
        else set()
    )
    if not expected_by_ms and not (ws_metastores & self._needed_metastores):
      return

    try:
      actual = set(
          self._call(f"{self._label}: catalogs.list", client.list_catalogs)
      )
    except errors.ApiError as e:
      if expected_by_ms:
        self._add_to(
            self._catalog_findings,
            CHECK_CATALOGS,
            f"catalogs could not be listed: {e}",
            "grant USE CATALOG and BROWSE on the workspace's catalogs, or make"
            " the principal a metastore admin",
        )
      return

    actual_lower = {c.lower() for c in actual}
    for ms_id in ws_metastores:
      self._visible_by_metastore.setdefault(ms_id, set()).update(actual_lower)
    self._expected_by_ms = expected_by_ms
    self._actual_lower = actual_lower

  def _check_warehouse(self, client: ports.WorkspacePort) -> None:
    """Checks that a warehouse is available when SQL stages need one."""
    info = self._target.info
    configured = (
        info.hive_metastore.dump_warehouse_id
        if info is not None and info.hive_metastore is not None
        else None
    )
    wanted = warehouses_lib.explicit(
        self._warehouse
    ) or warehouses_lib.explicit(configured)
    hive_in_scope = (
        self._hive_metastore
        and info is not None
        and info.hive_metastore is not None
    )
    if hive_in_scope:
      self._check_hive_warehouse(client, wanted)
    elif self._jobs_lineage and self._auto_create_warehouse and not wanted:
      self._plan_jobs_warehouse(client)

  def _plan_jobs_warehouse(self, client: ports.WorkspacePort) -> None:
    """Records `will_create_warehouse` when `--jobs` will lease a warehouse."""
    try:
      listing = warehouses_lib.from_listing(
          self._call(f"{self._label}: warehouses.list", client.list_warehouses)
      )
    except errors.ApiError:
      return
    if not any(w.running for w in listing.values()):
      self._report.will_create_warehouse.append(self._label)

  def _check_hive_warehouse(
      self, client: ports.WorkspacePort, wanted: str | None
  ) -> None:
    """Validates SQL warehouse availability when Hive Metastore is in scope.

    Only reachability is checked, never a statement. Proving that `DESCRIBE`
    works would mean starting a warehouse, and billing a customer for what was
    presented as a validation step is its own kind of surprise. Table-level
    legacy ACLs therefore remain a runtime concern.

    A stopped warehouse is allowed only when explicitly named by ID (via
    `--warehouse` or `hiveMetastore.dumpWarehouseId`); automatic selection
    (`"auto"`) requires a warehouse that is already `RUNNING` so the tool
    never starts a stopped cluster without explicit configuration -- unless
    `--auto_create_warehouse` is given, in which case the gap is filled by a
    temporary warehouse of our own and is recorded rather than reported.
    Permission to create one is not probed separately -- that would mean
    creating one -- but it needs workspace admin or the `allow-cluster-create`
    entitlement, so a principal known not to be an admin gets a finding saying
    the create may be refused. One whose admin rights are unknown is only
    flagged in the announcement (see `admin_unknown`).

    Args:
      client: Connected workspace client.
      wanted: Explicit warehouse ID from `--warehouse` or
        `hiveMetastore.dumpWarehouseId`, or None for `"auto"`.
    """
    try:
      listing = warehouses_lib.from_listing(
          self._call(f"{self._label}: warehouses.list", client.list_warehouses)
      )
    except errors.ApiError as e:
      self._add_to(
          self._warehouse_findings,
          CHECK_WAREHOUSE,
          f"SQL warehouses could not be listed: {e}",
          "grant the principal the databricks-sql-access entitlement, or"
          " remove this workspace's hiveMetastore block",
      )
      return

    running = any(w.running for w in listing.values())
    if not wanted and not running and self._auto_create_warehouse:
      # Recorded even when a refusal is possible: with --allow_partial the
      # metadata stage attempts the create regardless.
      self._report.will_create_warehouse.append(self._label)
      if self._is_admin is not None and not self._is_admin:
        self._add_to(
            self._warehouse_findings,
            CHECK_WAREHOUSE,
            "no SQL warehouse is running, and creating a temporary one may be"
            " refused: the principal is not a workspace admin",
            "grant the principal the Admin role or the allow-cluster-create"
            " entitlement, start a warehouse and pass --warehouse, or remove"
            " this workspace's hiveMetastore block",
        )
      return

    if not listing:
      self._add_to(
          self._warehouse_findings,
          CHECK_WAREHOUSE,
          "hive_metastore is in scope but no SQL warehouse is usable",
          "grant CAN_USE on a SQL warehouse, pass --auto_create_warehouse, or"
          " remove this workspace's hiveMetastore block",
      )
      return

    if wanted:
      if wanted not in listing:
        self._add_to(
            self._warehouse_findings,
            CHECK_WAREHOUSE,
            f"warehouse {wanted} is not usable in this workspace; available:"
            f" {warehouses_lib.describe_all(listing)}",
            'correct hiveMetastore.dumpWarehouseId, or set it to "auto"',
        )
      return

    if not running:
      self._add_to(
          self._warehouse_findings,
          CHECK_WAREHOUSE,
          "hive_metastore is in scope and warehouse selection is 'auto', but"
          " no SQL warehouse is currently RUNNING; available:"
          f" {warehouses_lib.describe_all(listing)}",
          "start a SQL warehouse manually, set hiveMetastore.dumpWarehouseId"
          " (or --warehouse) to a specific warehouse ID to allow starting it,"
          " pass --auto_create_warehouse, or pass --nohive_metastore",
      )


def check_workspaces(
    targets: Sequence[Target],
    *,
    clients: ports.ClientFactory,
    call: Callable[[str, Callable[[], Any]], Any],
    hive_metastore: bool = True,
    jobs_lineage: bool = False,
    warehouse: str | None = None,
    max_concurrency: int = 1,
    heartbeat: Callable[[int, int | None, str], None] | None = None,
    auto_create_warehouse: bool = False,
) -> Report:
  """Validates access to every workspace in scope.

  Args:
    targets: The workspaces to check, with their account-file entries.
    clients: Factory for workspace clients.
    call: Retry-wrapping invoker, normally `DumpContext.call`.
    hive_metastore: Whether the legacy catalog is in scope at all. When off and
      `jobs_lineage` is False, no warehouse is needed and none is checked for.
    jobs_lineage: Whether the `jobs` stage is in scope; when combined with
      `auto_create_warehouse`, preflight records `will_create_warehouse` even
      when `hive_metastore` is off.
    warehouse: Optional `--warehouse` override from command line settings.
    max_concurrency: Maximum worker threads for concurrent workspace validation.
    heartbeat: Optional progress callback `(done, total, unit)`.
    auto_create_warehouse: Whether `--auto_create_warehouse` was given.

  Returns:
    The report. Every workspace is checked even after one fails, so that the
    operator gets the whole list of grants to request in one pass rather than
    discovering them one re-run at a time.
  """
  report = Report(checked=len(targets))
  if not targets:
    return report

  needed_metastores: set[str] = set()
  for target in targets:
    needed_metastores.update(
        expected_catalogs_by_metastore(target.info, target.metastores)
    )
  checks = [
      _WorkspaceCheck(
          target,
          clients=clients,
          call=call,
          report=Report(checked=1),
          hive_metastore=hive_metastore,
          jobs_lineage=jobs_lineage,
          warehouse=warehouse,
          needed_metastores=needed_metastores,
          auto_create_warehouse=auto_create_warehouse,
      )
      for target in targets
  ]

  max_workers = max(1, max_concurrency)
  if len(checks) == 1 or max_workers == 1:
    for idx, check in enumerate(checks, start=1):
      check.run()
      if heartbeat is not None:
        heartbeat(idx, len(checks), "workspaces")
  else:
    with concurrency.thread_pool(max_workers, name="dbx-access") as pool:
      futures = [pool.submit(check.run) for check in checks]
      for done, future in enumerate(
          concurrent.futures.as_completed(futures), start=1
      ):
        future.result()
        if heartbeat is not None:
          heartbeat(done, len(checks), "workspaces")

  visible_by_metastore: dict[str, set[str]] = {}
  for check in checks:
    for ms_id, cats in check._visible_by_metastore.items():
      visible_by_metastore.setdefault(ms_id, set()).update(cats)

  for check in checks:
    check._visible_by_metastore = visible_by_metastore
    check.finalize()
    report.findings.extend(check._report.findings)
    report.credentials.update(check._report.credentials)
    report.admin_unknown.extend(check._report.admin_unknown)
    report.will_create_warehouse.extend(check._report.will_create_warehouse)
  return report
