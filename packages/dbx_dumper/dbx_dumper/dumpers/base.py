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

"""Common contracts shared by every dump stage."""

from __future__ import annotations

from collections.abc import Callable, Iterator
import contextlib
import dataclasses
import pathlib
import threading
import time
from typing import Any, ClassVar, Literal, Protocol, TypeVar, runtime_checkable

from .. import concurrency
from .. import config
from .. import console as console_lib
from .. import ephemeral as ephemeral_lib
from .. import errors
from .. import layout as layout_lib
from .. import metastores as metastores_lib
from .. import models
from .. import origin
from .. import ports
from .. import retry
from .. import selection
from .. import settings as settings_lib
from .. import warehouses as warehouses_lib

_T = TypeVar("_T")

Status = Literal["SUCCESS", "PARTIAL", "FAILURE", "SKIPPED"]

# How often a workspace waiting for a temporary-warehouse slot checks whether
# the run is stopping.
_SLOT_POLL_S = 0.5

ACCOUNT_GRANULARITY = "account"
WORKSPACE_GRANULARITY = "workspace"


@dataclasses.dataclass
class DumpResult:
  """The outcome of running one stage against one target."""

  stage: str
  ref: str
  status: Status = "SUCCESS"
  items_written: int = 0
  items_skipped: int = 0
  paths: list[pathlib.Path] = dataclasses.field(default_factory=list)
  warnings: list[str] = dataclasses.field(default_factory=list)
  errors: list[str] = dataclasses.field(default_factory=list)
  duration_s: float = 0.0
  # Set by a dumper that has already logged its errors in a form of its own,
  # like the access check's report, so the runner does not repeat them line
  # by line. They are still listed in the closing summary.
  errors_reported: bool = False

  def fail(self, message: str, *args: object) -> None:
    """Records a fatal error for this target."""
    if args:
      message = message % args
    self.errors.append(message)
    self.status = "FAILURE"

  def degrade(self, message: str, *args: object) -> None:
    """Records a non-fatal error; the stage continues with partial output."""
    if args:
      message = message % args
    self.errors.append(message)
    if self.status != "FAILURE":
      self.status = "PARTIAL"

  def to_json(self) -> dict[str, Any]:
    """Returns a JSON-serialisable representation."""
    return {
        "stage": self.stage,
        "ref": self.ref,
        "status": self.status,
        "items_written": self.items_written,
        "items_skipped": self.items_skipped,
        "paths": [str(p) for p in self.paths],
        "warnings": self.warnings,
        "errors": self.errors,
        "duration_s": round(self.duration_s, 3),
    }


class RetryCounter:
  """Thread-safe count of retried transient failures."""

  def __init__(self) -> None:
    self._lock = threading.Lock()
    self._count = 0

  def increment(self) -> None:
    with self._lock:
      self._count += 1

  @property
  def count(self) -> int:
    with self._lock:
      return self._count


@dataclasses.dataclass
class DumpContext:
  """Everything a stage needs in order to run."""

  settings: settings_lib.RunSettings
  layout: layout_lib.Layout
  console: console_lib.Console
  clients: ports.ClientFactory
  profiles: list[config.Profile]
  retries: RetryCounter = dataclasses.field(default_factory=RetryCounter)
  # Shared across every workspace in the run, which is the point: two
  # workspaces on one metastore see the same catalogs, and fetching their
  # tables twice is pure waste.
  records: origin.RecordCache = dataclasses.field(
      default_factory=origin.RecordCache
  )
  # Also shared across the run, and for the mirror-image reason: those same
  # catalogs belong to a metastore rather than to any of the workspaces that
  # can see them, so their region-level bundle cannot be written until every
  # workspace attached to the metastore has been read.
  metastores: metastores_lib.MetastoreAccumulator = dataclasses.field(
      default_factory=metastores_lib.MetastoreAccumulator
  )
  # Set by the runner on Ctrl-C. Workspaces are dumped on worker threads,
  # which never see the signal, so every API call checks this instead.
  cancel: concurrency.CancelToken = dataclasses.field(
      default_factory=concurrency.CancelToken
  )
  _account_lock: threading.Lock = dataclasses.field(
      default_factory=threading.Lock, init=False, repr=False, compare=False
  )
  # Bounds the temporary SQL warehouses held at once; see
  # `temporary_warehouse_slot`. Sized from the settings in `__post_init__`.
  _warehouse_slots: threading.BoundedSemaphore = dataclasses.field(
      init=False, repr=False, compare=False
  )
  _account_cache: dict[str, tuple[int, int, models.Account]] = (
      dataclasses.field(
          default_factory=dict, init=False, repr=False, compare=False
      )
  )

  def __post_init__(self) -> None:
    self._warehouse_slots = threading.BoundedSemaphore(
        max(1, self.settings.ephemeral.max_concurrent)
    )

  @contextlib.contextmanager
  def temporary_warehouse_slot(self) -> Iterator[None]:
    """Holds one of the run's temporary-warehouse slots for the block.

    Workspaces are dumped in parallel, and without a bound each that needs a
    temporary warehouse would create its own at the same time. The wait for
    a free slot still gives way to a stop request.

    Yields:
      Nothing; the slot is released when the block exits.

    Raises:
      errors.RunCancelledError: If the run is stopping while this waits.
    """
    if not self._warehouse_slots.acquire(blocking=False):
      self.console.info(
          "Waiting for one of the %d temporary SQL warehouses this run may"
          " hold at once to be deleted...",
          self.settings.ephemeral.max_concurrent,
      )
      while not self._warehouse_slots.acquire(timeout=_SLOT_POLL_S):
        self.cancel.check()
    try:
      yield
    finally:
      self._warehouse_slots.release()

  def load_account(self, path: pathlib.Path) -> models.Account:
    """Loads and caches databricks-account.json, validated by (mtime_ns, size)."""
    long_path = layout_lib.win_long_path(path)
    try:
      st = long_path.stat()
    except OSError as e:
      raise errors.ConfigError(
          f"Could not read account structure file {path}: {e}"
      ) from e
    key = str(long_path)
    stamp = (st.st_mtime_ns, st.st_size)
    with self._account_lock:
      cached = self._account_cache.get(key)
      if cached is not None and cached[:2] == stamp:
        return cached[2]
    account = models.load_account_file(path)
    with self._account_lock:
      self._account_cache[key] = (*stamp, account)
    return account

  def prime_account(self, path: pathlib.Path, account: models.Account) -> None:
    """Primes the account cache after discovery writes databricks-account.json."""
    long_path = layout_lib.win_long_path(path)
    key = str(long_path)
    try:
      st = long_path.stat()
    except OSError:
      with self._account_lock:
        self._account_cache.pop(key, None)
      return
    with self._account_lock:
      self._account_cache[key] = (st.st_mtime_ns, st.st_size, account)

  def call(
      self,
      description: str,
      fn: Callable[[], _T],
      *,
      cancellable: bool = True,
  ) -> _T:
    """Invokes an API call with the configured retry policy.

    Args:
      description: Short label used in debug output.
      fn: Zero-argument callable performing the API call.
      cancellable: Whether a stop request prevents the call. False only for
        cleanup that has to happen even while the run is stopping; see
        `cleanup_call`.

    Returns:
      Whatever `fn` returns.

    Raises:
      errors.ApiError: On permanent failure, or once retries are exhausted.
      errors.RunCancelledError: If the run is stopping and the call is
        cancellable, before the call or during a retry backoff.
    """
    if cancellable:
      self.cancel.check()

    def on_retry(
        attempt: int, delay_s: float, error: errors.TransientApiError
    ) -> None:
      self.retries.increment()
      self.console.debug(
          "retry %d/%d in %.1fs after %s [%s]",
          attempt,
          self.settings.retry_policy.retries,
          delay_s,
          error,
          description,
      )

    return retry.call_with_retry(
        fn,
        policy=self.settings.retry_policy,
        on_retry=on_retry,
        # A backoff can last a minute; a stop request should not wait it out.
        sleep=self.cancel.sleep if cancellable else time.sleep,
    )

  def cleanup_call(self, description: str, fn: Callable[[], _T]) -> _T:
    """Like `call`, but still runs while the run is stopping.

    For deleting a temporary SQL warehouse: skipping that because the
    operator pressed Ctrl-C would leave it running, and billing, until it
    stops itself.

    Args:
      description: Short label used in debug output.
      fn: Zero-argument callable performing the API call.

    Returns:
      Whatever `fn` returns.

    Raises:
      errors.ApiError: On permanent failure, or once retries are exhausted.
    """
    return self.call(description, fn, cancellable=False)


class Dumper(Protocol):
  """One stage of the dump."""

  name: ClassVar[str]
  granularity: ClassVar[str]
  requires: ClassVar[tuple[str, ...]]

  def dump(self, ctx: DumpContext, ref: Any) -> DumpResult:
    """Runs the stage against one account or workspace."""


@runtime_checkable
class FinalizingDumper(Protocol):
  """A stage with work left to do once every target has been visited.

  The `metadata` stage needs this. A metastore's bundle is the union of what
  the workspaces attached to it could see, so it is only complete after the
  last of them has been read -- and writing it once at the end is what keeps
  it from spending most of the run describing a half-read metastore.

  Declared separately from `Dumper` rather than as an optional method on it,
  so that the four stages with nothing to finalise do not have to carry an
  empty implementation.
  """

  def finalize(self, ctx: DumpContext) -> list[DumpResult]:
    """Writes whatever could only be known once every target was dumped."""


def workspace_client(
    ctx: DumpContext, ref: selection.WorkspaceRef
) -> ports.WorkspacePort:
  """Creates a workspace client for `ref`.

  Args:
    ctx: The run context.
    ref: The workspace, carrying the credential resolved for its host.

  Returns:
    A client for the workspace.

  Raises:
    errors.ConfigError: If no credential could be resolved. Preflight reports
      this and stops the run first, so reaching it here means a stage was run
      without one -- the message says so rather than implying the config is at
      fault.
  """
  if ref.credential is None:
    raise errors.ConfigError(
        f"No credential resolved for {ref.host}; preflight should have"
        " stopped this run."
    )
  return ctx.clients.workspace(ref.credential)


def credential_fields(
    ref: selection.WorkspaceRef,
) -> tuple[str | None, str | None]:
  """Returns the provenance fields to record for a workspace.

  Args:
    ref: The workspace that was dumped.

  Returns:
    The profile the credentials came from, and a short non-secret identifier
    for the principal. For a borrowed credential the profile is the *account*
    profile, which is the honest answer: that is where the secret was read
    from, even though it is not this workspace's own section.
  """
  credential = ref.credential
  if credential is None:
    return None, None
  return credential.profile or credential.borrowed_from, credential.principal


def merged_status(
    existing: models.DumperMetadata | None,
    result: DumpResult,
) -> tuple[bool, list[str]]:
  """Folds one stage's outcome into the metadata already on disk.

  Every stage writes the same `dumper-metadata.json`, one after another, so a
  stage that assigns `partial` and `notes` rather than merging them erases what
  the previous stages recorded. Since stages run in a fixed order the last one
  to write always wins, which is how a run that lost an entire metastore during
  the `metadata` stage ends up stamped complete by the `jobs` stage.

  The merge is deliberately sticky: once a run is marked incomplete nothing
  clears it, and notes accumulate. A later stage succeeding says nothing about
  what an earlier one failed to collect, and the cost of wrongly claiming a
  dump is complete is far higher than the cost of wrongly claiming it is not.

  Args:
    existing: Metadata already written for this target, if any.
    result: The outcome of the stage that is about to write.

  Returns:
    The `partial` flag and `notes` list to write.
  """
  partial = bool(existing and existing.partial)
  partial = partial or result.status in ("PARTIAL", "FAILURE")

  notes = list(existing.notes) if existing else []
  for note in result.errors:
    if note not in notes:
      notes.append(note)
  return partial, notes


def configured_warehouse_id(
    ctx: DumpContext, ref: selection.WorkspaceRef
) -> str | None:
  """Reads `hiveMetastore.dumpWarehouseId` if the account file carries one."""
  account_path = ctx.layout.account_file(ref.account.dir_name)
  if not layout_lib.win_long_path(account_path).exists():
    return None
  info = ctx.load_account(account_path).workspace(ref.region, ref.name)
  if info is None or info.hive_metastore is None:
    return None
  return info.hive_metastore.dump_warehouse_id


@contextlib.contextmanager
def lease_temporary_warehouse(
    ctx: DumpContext,
    ref: selection.WorkspaceRef,
    client: ports.WorkspacePort,
    result: DumpResult,
    *,
    purpose: str | None = None,
) -> Iterator[tuple[ephemeral_lib.Lease, warehouses_lib.SQLWarehouse]]:
  """Leases a temporary SQL warehouse inside a run-wide concurrency slot.

  Args:
    ctx: Active run context.
    ref: Workspace being dumped.
    client: Workspace client.
    result: Stage result receiving warnings for fallback notes or leaks.
    purpose: Optional suffix (such as `"for job lineage"`) for the log line.

  Yields:
    `(lease, warehouse)` once the temporary warehouse reaches `RUNNING`.

  Raises:
    ephemeral_lib.EphemeralWarehouseError: If creation or startup fails.
  """
  spec = ctx.settings.ephemeral
  suffix = f" {purpose}" if purpose else ""
  ctx.console.info(
      "No SQL warehouse is RUNNING; creating a temporary one (%s)%s",
      spec.describe(),
      suffix,
  )

  def warn(message: str) -> None:
    result.warnings.append(message)
    ctx.console.warn(message)

  # A warehouse that could not be deleted reaches `warn` from inside the
  # lease, as the deletion fails, so it is reported even when the block is
  # left by Ctrl-C or SIGTERM. The slot, taken first and given back last,
  # bounds how many workspaces hold a temporary warehouse at once.
  with (
      ctx.temporary_warehouse_slot(),
      ephemeral_lib.lease(
          client,
          spec,
          run_id=ephemeral_lib.new_run_id(ref.name),
          call=ctx.call,
          # Deletion has to happen even once the run is stopping, which is
          # exactly when `ctx.call` refuses to make calls.
          cleanup_call=ctx.cleanup_call,
          # Waiting for the warehouse to start can take minutes; a stop
          # request ends the wait, and the lease then deletes it.
          sleep=ctx.cancel.sleep,
          info=ctx.console.info,
          warn=warn,
      ) as lease,
  ):
    for note in lease.notes:
      warn(note)
    warehouse = lease.warehouse
    if warehouse is None:  # `lease` only yields once RUNNING.
      raise ephemeral_lib.EphemeralWarehouseError(
          f"temporary SQL warehouse {lease.warehouse_id} never started"
      )
    yield lease, warehouse
