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

"""The `access` stage: can we read everything we were asked to read?

Ported from `validate_cli_profiles.py`, which answered a much weaker question:
does a profile exist, and does its token authenticate. Both can be true of a
run that goes on to produce an empty bundle, because authenticating to a
workspace and being allowed to read its catalogs, notebooks and jobs are
different grants.

So this stage validates the whole scope -- every workspace in
`databricks-account.json`, narrowed by `--workspace` and `--region` -- and the
runner refuses to start the extraction stages if any of it comes back short.
The checks themselves live in `preflight.py`, which depends on no dumper and is
therefore testable without one; this file is the stage wrapper that supplies
the context and decides what the result looks like.

It runs in two situations with different amounts of information:

* Before extraction, with the account structure on disk. Everything is
  checkable, and anything missing fails the run.
* As `--check` on its own, possibly before discovery has ever run. Then there
  is no structure to check against, and the stage falls back to proving the
  account credential works and reporting what it would be able to reach.
"""

from __future__ import annotations

import collections
import functools
import time
from typing import ClassVar

from .. import errors
from .. import preflight as preflight_lib
from .. import selection
from . import base

_MAX_VERBOSE_CREDENTIALS = 20


class AccessDumper:
  """Validates that everything in scope can actually be read."""

  name: ClassVar[str] = "access"
  granularity: ClassVar[str] = base.ACCOUNT_GRANULARITY
  requires: ClassVar[tuple[str, ...]] = ()

  def dump(
      self, ctx: base.DumpContext, ref: selection.AccountRef
  ) -> base.DumpResult:
    """Checks the account credential and every workspace in scope."""
    started = time.monotonic()
    result = base.DumpResult(stage=self.name, ref=str(ref))

    if ctx.settings.dry_run:
      result.status = "SKIPPED"
      result.duration_s = time.monotonic() - started
      return result

    try:
      workspaces = self._targets(ctx, ref)
    except errors.ConfigError as e:
      result.fail(str(e))
      result.duration_s = time.monotonic() - started
      return result

    requires_account_api = (
        workspaces is None or "accounts" in ctx.settings.scopes
    )
    if not self._check_account(ctx, ref, result, required=requires_account_api):
      result.duration_s = time.monotonic() - started
      return result

    if workspaces is None:
      result.warnings.append(
          "No account structure on disk yet, so only the account credential"
          " was checked. Run 'dbx-dump init', then check again to validate"
          " every workspace."
      )
      result.duration_s = time.monotonic() - started
      return result

    standalone_check = list(ctx.settings.scopes) == [self.name]
    checks_metadata = "metadata" in ctx.settings.scopes or standalone_check
    checks_jobs = "jobs" in ctx.settings.scopes or standalone_check
    checks_hive = ctx.settings.hive_metastore and checks_metadata
    report = preflight_lib.check_workspaces(
        workspaces,
        clients=ctx.clients,
        call=ctx.call,
        hive_metastore=checks_hive,
        jobs_lineage=checks_jobs,
        warehouse=ctx.settings.warehouse,
        auto_create_warehouse=ctx.settings.auto_create_warehouse,
        max_concurrency=ctx.settings.max_concurrency,
        heartbeat=functools.partial(ctx.console.heartbeat, verb="Checked"),
    )
    self._report(ctx, report, result, checks_hive=checks_hive)
    result.duration_s = time.monotonic() - started
    return result

  def _check_account(
      self,
      ctx: base.DumpContext,
      ref: selection.AccountRef,
      result: base.DumpResult,
      *,
      required: bool = True,
  ) -> bool:
    """Proves the account credential works when needed.

    When `databricks-account.json` is not on disk yet (or when account
    discovery is in scope), the account API is required to list workspaces and
    metastores, so a missing or failing account credential fails the stage.
    When `databricks-account.json` already exists on disk and only workspace
    stages are running, an operator with workspace-admin access (or a manually
    prepared `databricks-account.json`) can validate and dump workspaces
    without account-admin access.

    Args:
      ctx: The run context.
      ref: The account being checked.
      result: The stage result, failed in place on error when `required`.
      required: Whether a working account-level credential is required for this
        run.

    Returns:
      Whether the stage may proceed.
    """
    if not selection.has_account_profile(ref, ctx.profiles):
      if not required:
        ctx.console.debug(
            "no account-level profile for %r; validating workspaces against"
            " existing databricks-account.json",
            ref.account_id,
        )
        return True
      result.fail(
          f"account {ref.account_id!r} (profile {ref.profile!r}): no"
          " account-level ('accounts.*') profile configured. Account admin is"
          " required to list an account's workspaces and metastores."
      )
      return False

    try:
      client = ctx.clients.account(ref.profile)
      ctx.call(f"{ref.profile}: account ping", client.ping)
    except (errors.ApiError, errors.ConfigError) as e:
      if not required:
        msg = (
            f"account profile {ref.profile!r}: {e}; continuing with existing"
            " databricks-account.json on disk"
        )
        result.warnings.append(msg)
        ctx.console.warn("%s", msg)
        return True
      result.fail(
          f"account profile {ref.profile!r}: {e}. Account admin is required to"
          " list an account's workspaces and metastores."
      )
      return False
    ctx.console.debug("account profile %r authenticated", ref.profile)
    return True

  def _targets(
      self, ctx: base.DumpContext, ref: selection.AccountRef
  ) -> list[preflight_lib.Target] | None:
    """Builds the list of workspaces to validate.

    Args:
      ctx: The run context.
      ref: The account being checked.

    Returns:
      One target per in-scope workspace, or None when the account has not been
      discovered yet and there is therefore no scope to validate.
    """
    path = ctx.layout.account_file(ref.dir_name)
    if not path.exists():
      return None
    model = ctx.load_account(path)

    refs = selection.select_workspaces(
        ref,
        model,
        ctx.profiles,
        requested_workspaces=ctx.settings.workspaces,
        requested_regions=ctx.settings.regions,
    )
    targets = []
    for workspace in refs:
      region = model.root.get(workspace.region)
      info = region.workspaces.get(workspace.name) if region else None
      metastores = region.metastores if region else None
      targets.append(
          preflight_lib.Target(
              ref=workspace, info=info, metastores=metastores
          )
      )
    return targets

  def _report(
      self,
      ctx: base.DumpContext,
      report: preflight_lib.Report,
      result: base.DumpResult,
      *,
      checks_hive: bool = True,
  ) -> None:
    """Turns a preflight report into console output and a stage result.

    Args:
      ctx: The run context.
      report: What preflight found.
      result: The stage result, updated in place.
      checks_hive: Whether Hive Metastore is in scope for this run.
    """
    if len(report.credentials) <= _MAX_VERBOSE_CREDENTIALS:
      for workspace, credential in sorted(report.credentials.items()):
        ctx.console.info("Reading as %s", credential, ref=workspace)
    else:
      for workspace, credential in sorted(report.credentials.items()):
        ctx.console.debug("Reading as %s", credential, ref=workspace)
      counts = collections.Counter(report.credentials.values())
      summary = ", ".join(
          f"{count} via {cred}" for cred, count in counts.most_common()
      )
      ctx.console.info(
          "Checked %d workspaces (%s)", len(report.credentials), summary
      )
    for workspace in report.admin_unknown:
      ctx.console.debug(
          "Could not determine whether the principal is a workspace admin",
          ref=workspace,
      )
    # Creating a warehouse is billable, so it is announced before it happens
    # rather than discovered afterwards in the stage output.
    purpose = "the Hive Metastore read" if checks_hive else "job lineage"
    for workspace in sorted(report.will_create_warehouse):
      caveat = (
          "; admin rights could not be determined, so the create may be refused"
          if workspace in report.admin_unknown
          else ""
      )
      ctx.console.info(
          "No running SQL warehouse; a temporary one (%s) will be created for"
          " %s and deleted afterwards%s",
          ctx.settings.ephemeral.describe(),
          purpose,
          caveat,
          ref=workspace,
      )

    result.items_skipped = len(report.findings)
    if report.ok:
      ctx.console.debug("%d workspace(s) validated", report.checked)
      return

    if ctx.settings.allow_partial:
      for finding in report.findings:
        result.degrade(
            f"{finding.workspace}: {finding.detail} [--allow_partial]"
        )
      ctx.console.warn(
          "%d access problem(s) in %d workspace(s), continuing anyway because"
          " --allow_partial was given. The dump will be incomplete.",
          len(report.findings),
          len(report.failed_workspaces),
      )
      return

    ctx.console.error("\n".join(report.render()).rstrip())
    for finding in report.findings:
      result.fail(f"{finding.workspace}: {finding.detail}")
    result.errors_reported = True
