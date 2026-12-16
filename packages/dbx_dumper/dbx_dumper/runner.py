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

"""Orchestrates a run: plan, confirm, execute stages, summarise."""

from __future__ import annotations

import collections
from collections.abc import Iterable, Mapping, Sequence
import concurrent.futures
import dataclasses
import json
import threading
import time
from typing import NoReturn

from . import concurrency
from . import config as config_lib
from . import console as console_lib
from . import dumpers
from . import errors
from . import layout as layout_lib
from . import models
from . import origin
from . import ports
from . import selection
from . import settings as settings_lib
from .dumpers import base
from .dumpers import metadata as metadata_dumper

# What to run when the user asks for nothing in particular. Discovery has to
# happen before anything else can be dumped and is the only thing that works
# against a directory that does not exist yet, so an undumped directory gets
# that and nothing else. Once the structure is there -- and possibly edited to
# narrow the dump -- repeating discovery is not what anyone wants a bare
# invocation to do, so the default becomes everything that structure describes.
DEFAULT_INIT_SCOPES: tuple[str, ...] = ("accounts",)
DEFAULT_DUMP_SCOPES: tuple[str, ...] = ("code", "metadata", "jobs")


_MAX_PLAN_NAMES = 10
_MAX_VERBATIM_STAGE_WARNINGS = 3

# How often the main thread wakes while waiting for workspaces. Short, because
# that is how quickly it notices Ctrl-C on Windows, where a blocking wait is
# not interrupted by it.
_POLL_INTERVAL_S = 1.0
# While stopping, how often to say which workspaces are still being waited
# for, so a slow stop does not look like a hang -- the moment an operator is
# most tempted to press Ctrl-C again.
_STOP_REMINDER_INTERVAL_S = 15.0


def _truncate(items: Sequence[str], limit: int = _MAX_PLAN_NAMES) -> list[str]:
  """Returns `items`, cut to `limit` with a trailing `... (+N more)` entry."""
  if len(items) <= limit:
    return list(items)
  return [*items[:limit], f"... (+{len(items) - limit} more)"]


def _summarize_names(items: Sequence[str], limit: int = _MAX_PLAN_NAMES) -> str:
  """Formats a list of workspace names, truncating when longer than `limit`."""
  if len(items) <= limit:
    return ", ".join(items)
  shown = ", ".join(items[:limit])
  return f"{shown} (+{len(items) - limit} more)"


# Each workspace's future in the pipeline, to its index in plan order.
_WorkspaceFutures = Mapping[
    concurrent.futures.Future[list[base.DumpResult]], int
]


def _running_names(
    futures: _WorkspaceFutures, targets: Sequence[selection.WorkspaceRef]
) -> list[str]:
  """Names the workspaces whose work has started but not finished.

  Args:
    futures: Each workspace's future, to its index in `targets`.
    targets: The workspaces, in plan order.

  Returns:
    The names, in plan order.
  """
  indices = sorted(
      index for future, index in futures.items() if future.running()
  )
  return [str(targets[index]) for index in indices]


def _collect_done(
    done: Iterable[concurrent.futures.Future[list[base.DumpResult]]],
    futures: _WorkspaceFutures,
    by_target: dict[int, list[base.DumpResult]],
) -> None:
  """Stores each finished workspace's results by its index in plan order.

  Args:
    done: Futures that have finished, been cancelled, or failed.
    futures: Each workspace's future, to its index in plan order.
    by_target: Receives each finished workspace's results by index.

  Raises:
    Exception: Whatever a workspace raised other than a stop request, which
      is a bug rather than a failed stage: stages report those as results.
  """
  for future in done:
    if future.cancelled():
      continue
    try:
      by_target[futures[future]] = future.result()
    except errors.RunCancelledError:
      pass  # Stopped on request; nothing to report for it.


@dataclasses.dataclass
class Plan:
  """What a run intends to do."""

  stages: list[str]
  accounts: list[selection.AccountRef]
  workspaces_by_account: dict[str, list[selection.WorkspaceRef]]
  notes: list[str] = dataclasses.field(default_factory=list)
  # Workspaces, by `str(ref)`, whose local Hive Metastore will be read.
  hive_workspaces: set[str] = dataclasses.field(default_factory=set)
  # Account ID to region to the Unity Catalog catalogs `metadata` will read.
  catalogs_by_account: dict[str, dict[str, list[str]]] = dataclasses.field(
      default_factory=dict
  )

  def describe(self) -> list[str]:
    """Renders the plan for the console."""
    lines = ["Scope:"]
    lines.extend(f" * {dumpers.scope_label(s)}" for s in self.stages)

    for account in self.accounts:
      lines.append("")
      lines.append(
          f"Account: {account.account_id}  (access profile: {account.profile})"
      )
      if account.account_id in self.workspaces_by_account:
        lines.append("")
        lines.extend(self._describe_workspaces(account))
      catalogs = self.catalogs_by_account.get(account.account_id)
      if catalogs:
        lines.append("")
        lines.append("Catalogs:")
        for region, names in sorted(catalogs.items()):
          lines.append(f"   Region: {region}")
          lines.extend(f"      {name}" for name in _truncate(names))

    if self.notes:
      lines.append("")
      lines.append("Notes:")
      lines.extend(f" * {n}" for n in self.notes)
    return lines

  def _describe_workspaces(self, account: selection.AccountRef) -> list[str]:
    """Renders one account's workspaces, grouped by region."""
    workspaces = self.workspaces_by_account.get(account.account_id, [])
    if not workspaces:
      return ["Workspaces: none selected"]
    by_region: dict[str, list[selection.WorkspaceRef]] = (
        collections.defaultdict(list)
    )
    for workspace in workspaces:
      by_region[workspace.region].append(workspace)
    lines = ["Workspaces:"]
    for region, refs in sorted(by_region.items()):
      lines.append(f"   Region: {region}")
      formatted = []
      for ref in refs:
        name = ref.name
        if str(ref) in self.hive_workspaces:
          name += " (+ local Hive catalog)"
        if not ref.credential:
          name += " (no credential)"
        formatted.append(name)
      lines.extend(f"      {name}" for name in _truncate(formatted))
    return lines


def default_scopes(settings: settings_lib.RunSettings) -> list[str]:
  """Returns the default dumpers to run for the configured mode."""
  if settings.mode == "init":
    return list(DEFAULT_INIT_SCOPES)
  return list(DEFAULT_DUMP_SCOPES)


def _warning_kind(warning: str) -> str:
  """Extracts the short diagnostic category from a stage warning string."""
  return warning.split(": ", 1)[-1].split(":")[0].strip()


def _format_warning_digest(
    counts: collections.Counter[str], *, total: int
) -> str:
  """Formats a condensed digest of repeated per-item warning kinds."""
  # `N of M` is only worth printing when the warnings really are per-item.
  # A stage can warn about things it did not count -- `accounts` warns per
  # workspace but counts files -- and "8 of 2" reads as a bug.
  top_kind, top_count = counts.most_common(1)[0]
  detail = (
      f"{top_count}: {top_kind}"
      if top_count > total
      else f"{top_count} of {total}: {top_kind}"
  )
  if len(counts) > 1:
    detail += f" (+{len(counts) - 1} other kind(s))"
  return detail


def summarize_warnings(result: base.DumpResult) -> list[str]:
  """Summarises a stage's warnings without clipping distinct messages.

  Up to `_MAX_VERBATIM_STAGE_WARNINGS` singleton stage-level warnings (e.g. a
  stopped-warehouse notice followed by a `system.access.table_lineage`
  permission warning) are kept verbatim so their remediation survives into the
  log and closing summary, with a trailing `... and K more` notice when there
  are more distinct singletons. Repetitive per-item warnings are collapsed to
  `<count> [of <total>]: <kind>` so hundreds of items do not flood either
  output.

  Args:
    result: The finished stage result whose warnings should be summarised.

  Returns:
    Summary lines for `result.warnings`; empty when there are none.
  """
  if not result.warnings:
    return []

  kinds = collections.Counter(_warning_kind(w) for w in result.warnings)
  total = result.items_written + result.items_skipped
  singletons = [w for w in result.warnings if kinds[_warning_kind(w)] == 1]
  repeated = collections.Counter({k: c for k, c in kinds.items() if c > 1})
  lines = singletons[:_MAX_VERBATIM_STAGE_WARNINGS]
  if len(singletons) > _MAX_VERBATIM_STAGE_WARNINGS:
    lines.append(
        f"... and {len(singletons) - _MAX_VERBATIM_STAGE_WARNINGS} more"
        " distinct warning(s) (see log)"
    )
  if repeated:
    lines.append(_format_warning_digest(repeated, total=total))
  return lines


class Runner:
  """Executes the selected stages."""

  def __init__(
      self,
      settings: settings_lib.RunSettings,
      *,
      clients: ports.ClientFactory,
      console: console_lib.Console,
      profiles: list[config_lib.Profile],
  ):
    if not settings.scopes:
      settings = dataclasses.replace(settings, scopes=default_scopes(settings))
    self._settings = settings
    self._console = console
    # Workspace stage name to the workspaces (by `str(ref)`) that have
    # finished it, so an interrupted run knows what it can still finalise.
    self._passed: dict[str, set[str]] = {}
    self._passed_lock = threading.Lock()
    self._ctx = base.DumpContext(
        settings=settings,
        layout=layout_lib.Layout(settings.output_dir),
        console=console,
        clients=clients,
        profiles=profiles,
        records=origin.RecordCache(enabled=settings.dedupe),
    )

  # --- planning -------------------------------------------------------------

  def build_plan(self) -> Plan:
    """Resolves accounts, dumpers and any already-known workspaces.

    Returns:
      The plan for this run.

    Raises:
      ConfigError: If the run needs an account structure that has not been
        discovered yet, or if the existing account structure is invalid.
    """
    stages = [
        name for name in dumpers.STAGE_NAMES if name in self._settings.scopes
    ]
    accounts = selection.select_accounts(
        self._ctx.profiles,
        self._settings.accounts,
        output_dir=self._settings.output_dir,
    )

    discovering = "accounts" in stages
    needs_structure = any(
        dumpers.REGISTRY[name].granularity == base.WORKSPACE_GRANULARITY
        for name in stages
    )

    # Anything that reads a workspace is gated on being able to read every
    # workspace in scope, so the check is added whether or not it was asked
    # for. It goes *after* discovery when discovery is also running, because
    # the scope it validates is what discovery writes; in front of it there
    # would be nothing to check. Discovery itself is not gated -- it produces
    # the scope, and only warns about the workspaces it could not read.
    if needs_structure and dumpers.ACCESS_STAGE not in stages:
      stages.insert(1 if discovering else 0, dumpers.ACCESS_STAGE)

    workspaces: dict[str, list[selection.WorkspaceRef]] = {}
    notes: list[str] = []
    hive_workspaces: set[str] = set()
    catalogs: dict[str, dict[str, list[str]]] = {}
    for account in accounts:
      path = self._ctx.layout.account_file(account.dir_name)
      if not path.exists():
        if needs_structure and not discovering:
          raise errors.ConfigError(self._discovery_needed(account))
        if discovering:
          notes.append(
              f"{account.account_id}: workspaces will be listed once the"
              " account has been read"
          )
        continue

      if not discovering:
        model = self._ctx.load_account(path)
      else:
        model = self._try_load_account(account)
        if model is None:
          notes.append(
              f"{account.account_id}: existing account file is unreadable and"
              " will be overwritten"
          )
          continue

      selected = self._resolve_workspaces(account, model, notes)
      workspaces[account.account_id] = selected
      if "metadata" in stages:
        hive, by_region = self._metadata_scope(model, selected)
        hive_workspaces |= hive
        if by_region:
          catalogs[account.account_id] = by_region

    needs_warehouse = (
        self._settings.hive_metastore and "metadata" in stages
    ) or "jobs" in stages
    if self._settings.auto_create_warehouse and needs_warehouse:
      notes.append(
          "A temporary SQL warehouse"
          f" ({self._settings.ephemeral.describe()}) is created per SQL stage"
          " in any workspace set to automatic selection that has no running"
          " warehouse, and deleted afterwards."
      )

    return Plan(
        stages=stages,
        accounts=accounts,
        workspaces_by_account=workspaces,
        notes=notes,
        hive_workspaces=hive_workspaces,
        catalogs_by_account=catalogs,
    )

  def _metadata_scope(
      self,
      model: models.Account,
      workspaces: Sequence[selection.WorkspaceRef],
  ) -> tuple[set[str], dict[str, list[str]]]:
    """Works out what `metadata` will read, for the plan.

    Uses the same resolvers as the dumper, so the plan cannot promise a
    catalog the run then skips.

    Args:
      model: The parsed account file.
      workspaces: The workspaces selected for this run.

    Returns:
      The workspaces (by `str(ref)`) whose local Hive Metastore will be read,
      and region to the Unity Catalog catalogs that will be read there.
    """
    hive: set[str] = set()
    named: dict[str, set[str]] = collections.defaultdict(set)
    unnarrowed: dict[str, list[str]] = collections.defaultdict(list)
    for ref in workspaces:
      if self._settings.hive_metastore and (
          metadata_dumper.resolve_hive(model, ref.region, ref.name) is not None
      ):
        hive.add(str(ref))
      metastore_id = metadata_dumper.resolve_metastore_id(
          model, ref.region, ref.name
      )
      wanted: list[str] = []
      if metastore_id:
        wanted = metadata_dumper.resolve_catalogs(
            model, ref.region, ref.name, metastore_id
        )
      if wanted:
        named[ref.region].update(wanted)
        continue
      region_model = model.root.get(ref.region)
      info = region_model.workspaces.get(ref.name) if region_model else None
      # Linked catalogs that were all pruned from the metastore block mean
      # "none", not "every one"; see `MetadataDumper._select_catalogs`.
      if metastore_id and info and info.linked_catalogs.get(metastore_id):
        continue
      unnarrowed[ref.region].append(ref.name)

    by_region: dict[str, list[str]] = {}
    for region in sorted(set(named) | set(unnarrowed)):
      entries = sorted(named.get(region, ()), key=str.lower)
      entries.extend(
          f"(every catalog visible to {name})"
          for name in unnarrowed.get(region, ())
      )
      by_region[region] = entries
    return hive, by_region

  def _discovery_needed(self, account: selection.AccountRef) -> str:
    """Explains that account discovery has to happen before anything is dumped.

    The two steps are deliberately separate so that the account file can be
    edited in between to narrow the dump, which only works if the second step
    refuses to silently produce its own.

    Args:
      account: The account whose structure is missing.

    Returns:
      The error message.
    """
    path = self._ctx.layout.account_file(account.dir_name)
    return (
        f"No account structure at {path}. Run 'init' first:\n"
        f"    dbx-dump init {self._settings.output_dir}"
        f" --account={account.account_id}\n"
        "Then edit databricks-account.json to drop anything you do not want"
        " dumped, and run 'dbx-dump dump'."
    )

  def _try_load_account(
      self, account: selection.AccountRef
  ) -> models.Account | None:
    """Loads a previously dumped account file, if valid."""
    path = self._ctx.layout.account_file(account.dir_name)
    try:
      return self._ctx.load_account(path)
    except errors.ConfigError:
      return None

  def _resolve_workspaces(
      self,
      account: selection.AccountRef,
      model: models.Account,
      notes: list[str],
      *,
      announce: bool = False,
  ) -> list[selection.WorkspaceRef]:
    """Selects workspaces and reports typos and unusable credentials.

    Args:
      account: The account the workspaces belong to.
      model: The parsed account file.
      notes: Collects what the plan should say about the selection.
      announce: Whether to also log a warning now. Only once the run has
        started: while the plan is being built, the notes are printed with it,
          and a timestamped line would land in the middle of the options.

    Returns:
      The selected workspaces.
    """
    unknown_regions = selection.unknown_region_names(
        model, self._settings.regions
    )
    if unknown_regions:
      msg = f"No such region(s): {', '.join(unknown_regions)}"
      notes.append(f"{account.account_id}: {msg}")
      if announce:
        self._console.warn(msg, ref=account.account_id)

    unknown = selection.unknown_workspace_names(
        model, self._settings.workspaces
    )
    if unknown:
      notes.append(
          f"{account.account_id}: no such workspace(s):"
          f" {_summarize_names(unknown)}"
      )

    workspaces = selection.select_workspaces(
        account,
        model,
        self._ctx.profiles,
        requested_workspaces=self._settings.workspaces,
        requested_regions=self._settings.regions,
    )
    unreachable = [w.name for w in workspaces if w.credential is None]
    if unreachable:
      notes.append(
          f"{account.account_id}: {len(unreachable)} workspace(s) have no"
          " usable credential and will fail the access check:"
          f" {_summarize_names(unreachable)}"
      )
    return workspaces

  # --- execution ------------------------------------------------------------

  def run(self, plan: Plan) -> list[base.DumpResult]:
    """Runs every selected stage and returns the results.

    The `access` stage is a gate rather than one stage among several: if it
    reports that something in scope cannot be read, the extraction stages do
    not run at all. Reporting a missing grant *after* writing a partial tree
    would leave the operator holding output they cannot tell apart from a
    complete dump.

    Args:
      plan: What to run.

    Returns:
      The results, in execution order. A run stopped by the gate returns just
      the gate's own result.
    """
    started = time.monotonic()
    self._console.begin_log()
    try:
      results = self._run_stages(plan)
    except BaseException:
      # Including a Ctrl-C during the account stages, whose access-check and
      # discovery workers would otherwise make every remaining call before
      # the process could exit.
      self._ctx.cancel.cancel()
      raise
    self._report(results, time.monotonic() - started)
    return results

  def _run_stages(self, plan: Plan) -> list[base.DumpResult]:
    """Runs the account stages, then the workspace pipeline.

    Args:
      plan: What to run.

    Returns:
      The results, in execution order.
    """
    results: list[base.DumpResult] = []
    # Account stages come first in `STAGE_NAMES`, workspace stages after, so
    # splitting keeps the execution order. The workspace stages then run as
    # one pipeline: each workspace goes through all of them in turn, several
    # workspaces at once.
    workspace_stages: list[base.Dumper] = []
    for stage_name in plan.stages:
      stage = dumpers.REGISTRY[stage_name]
      if stage.granularity != base.ACCOUNT_GRANULARITY:
        workspace_stages.append(stage)
        continue
      stage_results = self._run_account_stage(stage, plan)
      results.extend(stage_results)

      if stage_name == dumpers.ACCESS_STAGE and any(
          r.status == "FAILURE" for r in stage_results
      ):
        self._console.set_context(None)
        self._console.error(
            "Stopping before anything is dumped. Re-run with --allow_partial"
            " to dump what is reachable anyway, and accept an incomplete"
            " result."
        )
        workspace_stages = []
        break

    if workspace_stages:
      results.extend(self._run_workspace_pipeline(workspace_stages, plan))
    return results

  def _run_account_stage(
      self, stage: base.Dumper, plan: Plan
  ) -> list[base.DumpResult]:
    """Runs one account-granularity stage across all accounts."""
    results = []
    for account in plan.accounts:
      self._console.stage_start(
          f"{dumpers.activity(stage.name)} (profile: {account.profile})",
          account.account_id,
      )
      try:
        result = stage.dump(self._ctx, account)
      except Exception as e:  # pylint: disable=broad-exception-caught
        # Unlike `_run_one` this path had no handler at all, so any failure
        # here escaped to `cli.main`. An account stage runs before every
        # workspace stage, so that aborted the run before a single byte was
        # written.
        result = base.DumpResult(stage=stage.name, ref=str(account))
        result.fail("unexpected error: %r", e)
      self._emit(result)
      results.append(result)
      # Discovery is what makes workspaces knowable; refresh the plan so the
      # workspace stages have something to iterate over.
      if stage.name == "accounts" and result.status != "FAILURE":
        model = self._try_load_account(account)
        if model is not None:
          plan.workspaces_by_account[account.account_id] = (
              self._resolve_workspaces(
                  account, model, plan.notes, announce=True
              )
          )
    return results

  def _run_workspace_pipeline(
      self, stages: Sequence[base.Dumper], plan: Plan
  ) -> list[base.DumpResult]:
    """Runs every workspace stage on every workspace, several at once.

    Each workspace goes through all of `stages` in order on one worker
    thread, and up to `max_parallel_workspaces` workspaces run at a time.
    Databricks throttles its APIs per workspace, so this is what spends the
    budget of every workspace instead of one; within a workspace, each stage
    still fans its items out over `max_concurrency` threads.

    Per workspace rather than per stage, so that one slow workspace holds up
    nothing but itself. Stage-wide finalisation -- the metastore bundles --
    runs once every workspace is done.

    Args:
      stages: The workspace stages, in execution order.
      plan: What to run.

    Returns:
      The results in plan order -- workspace by workspace, each in stage
      order -- however the workspaces happened to finish, followed by those of
      the finalisation.

    Raises:
      KeyboardInterrupt: If the run was interrupted, once every workspace in
        progress has stopped.
      errors.ForcedExit: If it was interrupted again while stopping.
    """
    targets: list[selection.WorkspaceRef] = []
    seen: set[str] = set()
    for account in plan.accounts:
      workspaces = plan.workspaces_by_account.get(account.account_id, [])
      if not workspaces:
        self._console.set_context(account.account_id)
        for stage in stages:
          self._console.stage_skipped(
              dumpers.label(stage.name),
              "no workspaces resolved for this account",
          )
        continue
      # Two account profiles for one account ID (a user and a service
      # principal, say) both resolve to the same workspaces. Dumped twice at
      # once, a workspace would race itself on its own output files.
      for workspace in workspaces:
        if str(workspace) not in seen:
          seen.add(str(workspace))
          targets.append(workspace)

    by_target: dict[int, list[base.DumpResult]] = {}
    try:
      if targets:
        self._run_targets(stages, targets, by_target)
    except errors.ForcedExit:
      raise
    except KeyboardInterrupt:
      self._finalize_after_interrupt(stages, targets)
      raise

    self._console.set_context(None)
    results: list[base.DumpResult] = []
    for index in sorted(by_target):
      results.extend(by_target[index])
    for stage in stages:
      results.extend(self._finalize(stage))
    return results

  def _run_targets(
      self,
      stages: Sequence[base.Dumper],
      targets: Sequence[selection.WorkspaceRef],
      by_target: dict[int, list[base.DumpResult]],
  ) -> None:
    """Runs the workspaces on a pool and collects their results by index.

    Args:
      stages: The workspace stages, in execution order.
      targets: The workspaces, in plan order.
      by_target: Receives each finished workspace's results by index.

    Raises:
      KeyboardInterrupt: If the run was interrupted, once every workspace in
        progress has stopped.
      errors.ForcedExit: If it was interrupted again while stopping.
    """
    with concurrency.thread_pool(
        self._settings.max_parallel_workspaces, name="dbx-workspace"
    ) as pool:
      try:
        futures = {
            pool.submit(self._run_workspace, stages, workspace): index
            for index, workspace in enumerate(targets)
        }
        self._await_workspaces(futures, targets, by_target)
      except BaseException:
        # However the wait ends abnormally -- an interrupt while queueing,
        # or an unexpected error from a worker -- running workspaces must
        # be told to stop: the pool can only cancel those not yet started.
        self._ctx.cancel.cancel()
        raise

  def _finalize_after_interrupt(
      self,
      stages: Sequence[base.Dumper],
      targets: Sequence[selection.WorkspaceRef],
  ) -> None:
    """Writes what a stage keeps for the end, if every workspace got past it.

    The metastore bundles are the only place Unity Catalog is written, and
    are written once every workspace has finished. A run stopped during the
    `jobs` stage has read everything they need, and each workspace has logged
    its metadata as finished, so leaving them unwritten would let a re-run of
    just the remaining stage end up without them. A run stopped earlier has
    not, and writing them would present part of a metastore as all of it.

    Args:
      stages: The workspace stages, in execution order.
      targets: The workspaces, in plan order.
    """
    self._console.set_context(None)
    for stage in stages:
      if not isinstance(stage, base.FinalizingDumper):
        continue
      label = dumpers.label(stage.name)
      with self._passed_lock:
        passed = set(self._passed.get(stage.name, ()))
      if targets and all(str(t) in passed for t in targets):
        self._console.warn(
            "Every workspace had finished %s before the stop; writing what"
            " belongs to the metastores now.",
            label,
        )
        self._finalize(stage)
      else:
        self._console.warn(
            "Metastore-level %s was not written: the run stopped before every"
            " workspace had finished its %s. Re-run with --%s to write it.",
            label,
            label,
            stage.name,
        )

  def _run_workspace(
      self, stages: Sequence[base.Dumper], workspace: selection.WorkspaceRef
  ) -> list[base.DumpResult]:
    """Runs every workspace stage against one workspace, in order.

    Args:
      stages: The workspace stages, in execution order.
      workspace: The workspace.

    Returns:
      One result per stage.

    Raises:
      errors.RunCancelledError: If the run is stopping. The stage that was
        running is abandoned; nothing after it starts.
    """
    results: list[base.DumpResult] = []
    try:
      for stage in stages:
        self._ctx.cancel.check()
        self._console.stage_start(dumpers.activity(stage.name), str(workspace))
        result = self._run_one(stage, workspace)
        self._emit(result)
        results.append(result)
        with self._passed_lock:
          self._passed.setdefault(stage.name, set()).add(str(workspace))
    finally:
      # Also when a stop request unwinds the workspace mid-stage, so that its
      # last progress figures are not reported while others are stopping.
      self._console.end_progress()
    return results

  def _await_workspaces(
      self,
      futures: _WorkspaceFutures,
      targets: Sequence[selection.WorkspaceRef],
      by_target: dict[int, list[base.DumpResult]],
  ) -> None:
    """Collects the workspaces' results, and stops them cleanly on Ctrl-C.

    The wait polls rather than blocking, because a blocking wait on a lock is
    not interrupted by Ctrl-C on Windows.

    On the first Ctrl-C (or SIGTERM), workspaces not yet started are
    cancelled, and those running are told to stop at their next API call. The
    wait then continues until they have: that is when their temporary SQL
    warehouses are deleted, and leaving earlier would leave those running. A
    second Ctrl-C gives up on waiting.

    Args:
      futures: Each workspace's future, to its index in `targets`.
      targets: The workspaces, in plan order.
      by_target: Receives each finished workspace's results by index.

    Raises:
      KeyboardInterrupt: Once every running workspace has stopped, if the run
        was interrupted.
      errors.ForcedExit: If it was interrupted a second time while stopping.
    """
    pending = set(futures)
    interrupted = False
    next_reminder = 0.0
    while pending:
      try:
        done, pending = concurrent.futures.wait(
            pending, timeout=_POLL_INTERVAL_S
        )
        _collect_done(done, futures, by_target)

        if interrupted and pending and time.monotonic() >= next_reminder:
          next_reminder = time.monotonic() + _STOP_REMINDER_INTERVAL_S
          self._console.set_context(None)
          self._console.warn(
              "Still stopping; waiting for: %s",
              _summarize_names(_running_names(futures, targets)),
          )
      except KeyboardInterrupt:
        if interrupted:
          self._force_exit(futures, targets)
        interrupted = True
        next_reminder = time.monotonic() + _STOP_REMINDER_INTERVAL_S
        try:
          running = self._begin_stop(futures, targets)
        except KeyboardInterrupt:
          self._force_exit(futures, targets)
        if not running:
          break

    if interrupted:
      raise KeyboardInterrupt

  def _begin_stop(
      self,
      futures: _WorkspaceFutures,
      targets: Sequence[selection.WorkspaceRef],
  ) -> list[str]:
    """Asks every workspace to stop, and tells the operator to wait.

    Args:
      futures: Each workspace's future, to its index in `targets`.
      targets: The workspaces, in plan order.

    Returns:
      The workspaces still running, which the caller waits for.
    """
    self._ctx.cancel.cancel()
    for future in futures:
      future.cancel()  # Only succeeds for workspaces that have not started.
    running = _running_names(futures, targets)
    self._console.set_context(None)
    if running:
      self._console.warn(
          "Stopping safely: %d workspace(s) are finishing their current"
          " request and deleting any temporary SQL warehouse they created."
          " This normally takes under a minute. Please wait -- pressing"
          " Ctrl-C again quits at once and can leave temporary SQL warehouses"
          " running.",
          len(running),
      )
    return running

  def _force_exit(
      self,
      futures: _WorkspaceFutures,
      targets: Sequence[selection.WorkspaceRef],
  ) -> NoReturn:
    """Gives up on waiting for the workspaces still running.

    Args:
      futures: Each workspace's future, to its index in `targets`.
      targets: The workspaces, in plan order.

    Raises:
      errors.ForcedExit: Always.
    """
    self._console.set_context(None)
    names = _summarize_names(_running_names(futures, targets))
    message = f"Quitting without waiting for: {names}."
    if self._settings.auto_create_warehouse:
      message += (
          " Temporary SQL warehouses created by this run may still be"
          f" running; they stop after {self._settings.ephemeral.auto_stop_mins}"
          " idle minutes. Check the SQL Warehouses page of those workspaces."
      )
    self._console.warn(message)
    raise errors.ForcedExit()

  def _finalize(self, stage: base.Dumper) -> list[base.DumpResult]:
    """Lets a stage write what it could only know after the last workspace.

    Outside the per-account loop on purpose: what `metadata` writes here is
    per metastore, and a metastore is not a thing one account's workspaces
    finish with -- it is reached once, after every workspace in the run.

    Args:
      stage: The stage that has just finished its workspaces.

    Returns:
      The results of the finalisation, or nothing if the stage has none.
    """
    if not isinstance(stage, base.FinalizingDumper):
      return []

    self._console.set_context(None)
    self._console.info("Finishing %s...", dumpers.label(stage.name))
    results = []
    try:
      for result in stage.finalize(self._ctx):
        self._console.set_context(result.ref)
        self._emit(result)
        results.append(result)
    except Exception as e:  # pylint: disable=broad-exception-caught
      # Finalisation is where the shared metastore bundles are written, after
      # every workspace has been read. An exception escaping here threw away
      # the entire run's per-workspace results too, since they are only
      # returned once this call comes back.
      self._console.set_context(None)
      failed = base.DumpResult(stage=stage.name, ref="finalize")
      failed.fail("unexpected error: %r", e)
      self._emit(failed)
      results.append(failed)
    return results

  def _run_one(
      self, stage: base.Dumper, workspace: selection.WorkspaceRef
  ) -> base.DumpResult:
    """Runs one stage against one workspace.

    A workspace with no credential is only still in the list because the
    access gate was overridden with `--allow_partial`; without it the run
    would have stopped. Letting it fall through to the dumper would surface
    as an internal error, so it is excluded here instead -- visibly, with a
    reason, and counted as skipped in the summary.

    Args:
      stage: The dumper to run.
      workspace: The workspace to run it against.

    Returns:
      The result. Nothing the stage raises escapes, except a stop request:
      `errors.RunCancelledError` derives from `BaseException`, like the
      Ctrl-C it stands in for, and unwinds the workspace.
    """
    if workspace.credential is None:
      result = base.DumpResult(stage=stage.name, ref=str(workspace))
      result.status = "SKIPPED"
      result.warnings.append(
          "no usable credential; excluded by the access check and not"
          " re-tried because --allow_partial was given"
      )
      return result

    try:
      return stage.dump(self._ctx, workspace)
    except errors.DumperError as e:
      result = base.DumpResult(stage=stage.name, ref=str(workspace))
      result.fail(str(e))
      return result
    except Exception as e:  # pylint: disable=broad-exception-caught
      # "Nothing the stage raises escapes" above is the contract the whole run
      # depends on, and only `DumperError` honoured it. A `KeyError` from an
      # unexpected server payload, or a `UnicodeEncodeError` from one oddly
      # named notebook, used to discard every workspace and every stage still
      # to come -- hours of completed work, thrown away for one object. Charge
      # it to this workspace and carry on. `KeyboardInterrupt`, `SystemExit`
      # and `RunCancelledError` do not derive from `Exception`, so a stop
      # request still stops the run.
      result = base.DumpResult(stage=stage.name, ref=str(workspace))
      result.fail("unexpected error: %r", e)
      return result

  def _emit(self, result: base.DumpResult) -> None:
    """Logs the outcome of a finished stage."""
    label = dumpers.label(result.stage)
    for warning in result.warnings:
      self._console.debug("warning: %s", warning)

    if result.status == "SKIPPED":
      self._console.stage_skipped(
          label, result.warnings[0] if result.warnings else "nothing to do"
      )
      return

    if result.status == "FAILURE":
      if result.errors_reported:
        self._console.stage_failed(
            f"Failed {label}: {len(result.errors)} problem(s), listed above"
        )
        return
      for message in result.errors:
        self._console.stage_failed(message)
      return

    if result.stage == dumpers.ACCESS_STAGE:
      # The access check writes nothing, so written/unchanged says nothing.
      detail = (
          f"{len(result.errors)} problem(s) found"
          if result.errors
          else "no problems found"
      )
    else:
      detail = (
          f"{result.items_written} written, {result.items_skipped} unchanged"
      )
      if result.status == "PARTIAL":
        detail += f", {len(result.errors)} failed"
    self._console.stage_ok(label, detail, result.duration_s)
    self._emit_warning_digest(result)

  def _emit_warning_digest(self, result: base.DumpResult) -> None:
    """Emits the stage's warning summary during the execution log.

    A stage where every single item lost its lineage otherwise reports a bare
    `OK`, and the only hint that something is systematically wrong is a file
    full of `{}` found later. Per-warning lines stay at `--verbosity=1`; this
    is what surfaces the problem at default verbosity.

    Args:
      result: The finished stage result whose warnings should be summarised.
    """
    for detail in summarize_warnings(result):
      self._console.stage_warned(detail)

  # --- reporting ------------------------------------------------------------

  def _report(
      self, results: list[base.DumpResult], total_duration_s: float
  ) -> None:
    """Prints the summary table and, in JSON mode, the machine payload."""
    rows: dict[str, list[float]] = collections.OrderedDict()
    failures: list[str] = []
    warnings: list[str] = []

    for result in results:
      row = rows.setdefault(result.stage, [0, 0, 0, 0, 0.0])
      if result.status in ("SUCCESS", "PARTIAL"):
        row[0] += 1
      elif result.status == "SKIPPED":
        row[1] += 1
      else:
        row[2] += 1
      row[3] += result.items_written
      row[4] += result.duration_s

      for message in result.errors:
        failures.append(f"{result.stage}  {result.ref}  {message}")
      if result.status != "SKIPPED":
        for detail in summarize_warnings(result):
          warnings.append(f"{result.stage}  {result.ref}  {detail}")

    self._console.summary(
        [
            (
                dumpers.label(stage),
                int(r[0]),
                int(r[1]),
                int(r[2]),
                int(r[3]),
                r[4],
            )
            for stage, r in rows.items()
        ],
        failures,
        warnings=warnings,
        # Distinct paths: several stages legitimately rewrite the same
        # workspace `dumper-metadata.json`, and counting it once per stage
        # would overstate the total.
        files_written=len({p for r in results for p in r.paths}),
        total_duration_s=total_duration_s,
        retries=self._ctx.retries.count,
    )

    if self._settings.json_output:
      self._console.result_json(
          json.dumps([r.to_json() for r in results], indent=2)
      )
