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

"""Temporary SQL warehouses, created for one Hive Metastore read and deleted.

`--auto_create_warehouse` exists for one gap: selection is `"auto"` and no
warehouse in the workspace is `RUNNING`. Automatic selection will not start a
customer's stopped warehouse -- it might have auto-stop disabled, and its
lifecycle is not ours -- so without this the Hive Metastore cannot be read at
all. A warehouse this module creates *is* ours: it is sized for catalog
statements, auto-stops quickly, carries tags that say who made it, and is
deleted as soon as the read is over.

Four things here are deliberate, each guarding against a failure that
warehouse-provisioning scripts commonly have:

* **Create is never retried blindly.** `POST /api/2.0/sql/warehouses` is not
  idempotent. A create that timed out on the client but succeeded on the server,
  followed by a retry, leaves two warehouses -- and the SDK makes that retry by
  itself on timeouts and dropped connections, below anything this module
  controls. Each run's name is unique, so every failed create first looks for
  *our* name, and deletion removes every warehouse carrying it, including any
  duplicate the SDK's own retry left behind.
* **Startup is waited for explicitly.** A warehouse that cannot start -- Azure
  vCPU quota, a VNet that blocks egress, a Standard-tier workspace -- otherwise
  shows up as an opaque statement timeout. Polling the warehouse itself gets
  the real `health.failure_reason`.
* **Deletion failure is reported, not raised.** By the time the warehouse is
  deleted the metadata has already been read; losing it over a failed cleanup
  call would be backwards. What the operator needs instead is the ID of what was
  left behind, and the auto-stop bound on what it can cost.
* **Only what this process created is ever deleted.** There is no sweep of
  earlier runs' leftovers: a warehouse we did not create in this process is not
  ours to judge.

The request is sent as raw JSON rather than through the SDK's typed dataclasses
(see `client.py`): their enum classes have been renamed across the SDK versions
this package still supports.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
import contextlib
import dataclasses
import datetime
import re
import secrets
import signal
import threading
import time
from typing import Any, Literal, Protocol

from . import errors
from . import ports
from . import warehouses as warehouses_lib

# `DumpContext.call`: runs a described zero-argument call under the retry
# policy and returns its result.
_Call = Callable[[str, Callable[[], Any]], Any]

Kind = Literal["serverless", "pro", "classic"]
KINDS: tuple[Kind, ...] = ("serverless", "pro", "classic")
DEFAULT_KIND: Kind = "serverless"

# Capped at Large on purpose. Catalog statements are bound by metastore
# round-trips and the Delta log read, not by compute, so size buys nothing
# here; the cap only stops a typo from provisioning a 4X-Large.
SIZES: tuple[str, ...] = ("2X-Small", "X-Small", "Small", "Medium", "Large")
DEFAULT_SIZE = "2X-Small"

# The smallest non-zero value the API accepts for PRO and classic warehouses.
# It is also the bound on what a warehouse that could not be deleted costs
# before it stops itself, which is why 0 ("never stop") is not accepted.
MIN_AUTO_STOP_MINS = 10
DEFAULT_AUTO_STOP_MINS = 10

# PRO and classic warehouses on Azure provision VMs in the customer's
# subscription, which routinely takes several minutes. Serverless starts in
# seconds, so the generous default only ever costs time when something is
# genuinely wrong.
DEFAULT_START_TIMEOUT_S = 1200

# How many temporary warehouses one run may hold at once. Workspaces are dumped
# in parallel, and each that needs one would otherwise create its own: a cost
# the operator may not expect, and, for PRO and classic warehouses, a draw on
# one regional vCPU quota.
DEFAULT_MAX_CONCURRENT = 4

NAME_PREFIX = "google-dbx-dumper-tmp-"
TAG_KEY = "google-dbx-dumper"
TAG_VALUE = "ephemeral"
RUN_TAG_KEY = "google-dbx-dumper-run"

# The API rejects names of 100 characters or more.
_MAX_NAME_LENGTH = 99
_MAX_SLUG_LENGTH = 40

_POLL_INTERVAL_S = 5.0

# A create that fails transiently and leaves no warehouse under our name is
# attempted up to `_CREATE_ATTEMPTS` times in all, `_CREATE_BACKOFF_S` times
# the attempt number apart. A duplicate from an earlier attempt that landed
# late is swept up by name when the lease ends.
_CREATE_ATTEMPTS = 3
_CREATE_BACKOFF_S = 5.0

_TERMINAL_STATES = frozenset({"STOPPING", "STOPPED", "DELETING", "DELETED"})


class EphemeralWarehouseError(errors.DumperError):
  """A temporary warehouse could not be created or did not start."""


class _Sleep(Protocol):
  """The signature of `time.sleep`, which tests replace."""

  def __call__(self, seconds: float, /) -> None:
    ...


@dataclasses.dataclass(frozen=True)
class Spec:
  """How to build a temporary warehouse.

  Attributes:
    kind: Serverless, PRO or classic.
    kind_explicit: Whether the operator chose `kind`. Only a defaulted kind is
      allowed to fall back from serverless to PRO: someone who asked for
      serverless by name asked for its network, too.
    cluster_size: A value from `SIZES`.
    auto_stop_mins: Idle minutes before the warehouse stops itself.
    start_timeout_s: How long to wait for `RUNNING`.
    max_concurrent: How many temporary warehouses the run may hold at once;
      workspaces that need one beyond that wait for one to be deleted.
  """

  kind: Kind = DEFAULT_KIND
  kind_explicit: bool = False
  cluster_size: str = DEFAULT_SIZE
  auto_stop_mins: int = DEFAULT_AUTO_STOP_MINS
  start_timeout_s: int = DEFAULT_START_TIMEOUT_S
  max_concurrent: int = DEFAULT_MAX_CONCURRENT

  def request(
      self, *, name: str, run_id: str, kind: Kind | None = None
  ) -> ports.JsonDict:
    """Builds the `POST /api/2.0/sql/warehouses` body.

    `warehouse_type` and `enable_serverless_compute` are always sent together
    and derived from one value, because the API requires `PRO` for serverless
    and relying on the server's defaults for either is how a request that works
    in one workspace fails in the next.

    Args:
      name: The warehouse name, unique within the workspace.
      run_id: Stamped onto the warehouse as a tag, for billing attribution.
      kind: Overrides `self.kind`, for the serverless-to-PRO fallback.

    Returns:
      The request body.
    """
    kind = kind or self.kind
    return {
        "name": name,
        "cluster_size": self.cluster_size,
        "min_num_clusters": 1,
        "max_num_clusters": 1,
        "auto_stop_mins": self.auto_stop_mins,
        "warehouse_type": "CLASSIC" if kind == "classic" else "PRO",
        "enable_serverless_compute": kind == "serverless",
        "tags": {
            "custom_tags": [
                {"key": TAG_KEY, "value": TAG_VALUE},
                {"key": RUN_TAG_KEY, "value": run_id},
            ]
        },
    }

  def describe(self) -> str:
    """Returns a one-line summary for the plan and the access-check output."""
    return (
        f"{self.kind} {self.cluster_size}, auto-stop {self.auto_stop_mins} min,"
        f" at most {self.max_concurrent} at once"
    )


def validate(spec: Spec) -> None:
  """Rejects a spec the API would refuse, or that could leak cost.

  Args:
    spec: The spec built from flags.

  Raises:
    errors.ConfigError: If any field is out of range.
  """
  if spec.kind not in KINDS:
    raise errors.ConfigError(
        f"--auto_warehouse_type must be one of {', '.join(KINDS)};"
        f" got {spec.kind!r}."
    )
  if spec.cluster_size not in SIZES:
    raise errors.ConfigError(
        f"--auto_warehouse_size must be one of {', '.join(SIZES)};"
        f" got {spec.cluster_size!r}."
    )
  if spec.auto_stop_mins < MIN_AUTO_STOP_MINS:
    raise errors.ConfigError(
        "--auto_warehouse_auto_stop_mins must be at least"
        f" {MIN_AUTO_STOP_MINS}; got {spec.auto_stop_mins}. 0 (never stop) is"
        " not accepted: it is the bound on what a warehouse that could not be"
        " deleted costs."
    )
  if spec.start_timeout_s <= 0:
    raise errors.ConfigError(
        "--auto_warehouse_start_timeout_s must be positive;"
        f" got {spec.start_timeout_s}."
    )
  if spec.max_concurrent < 1:
    raise errors.ConfigError(
        "--auto_warehouse_max_concurrent must be at least 1;"
        f" got {spec.max_concurrent}."
    )


def _slug(text: str) -> str:
  """Reduces a workspace name to characters every tag and name accepts."""
  slug = re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")
  return slug[:_MAX_SLUG_LENGTH].rstrip("-") or "workspace"


def new_run_id(workspace: str, *, now: datetime.datetime | None = None) -> str:
  """Returns an identifier unique to one temporary warehouse.

  Timestamp first so that a listing sorted by name is sorted by age, then
  random hex so that two runs in the same second do not collide, then the
  workspace so a person reading the billing export can tell which one it was.

  Args:
    workspace: The workspace name.
    now: The current time, for tests.

  Returns:
    The run identifier.
  """
  now = now or datetime.datetime.now(datetime.timezone.utc)
  return f"{now:%Y%m%d%H%M%S}-{secrets.token_hex(3)}-{_slug(workspace)}"


def name_for(run_id: str) -> str:
  """Returns the warehouse name for a run, within the API's length limit."""
  return (NAME_PREFIX + run_id)[:_MAX_NAME_LENGTH]


@dataclasses.dataclass
class Lease:
  """One temporary warehouse, from creation to deletion.

  Attributes:
    warehouse_id: The ID the API assigned.
    name: The name it was created with.
    kind: What was actually created, which differs from the spec after a
      serverless-to-PRO fallback.
    warehouse: The warehouse once it is `RUNNING`.
    notes: Things the operator should know that are not failures, such as a
      fallback having happened.
    leak: Set when deletion failed; says what was left behind.
  """

  warehouse_id: str
  name: str
  kind: Kind
  warehouse: warehouses_lib.SQLWarehouse | None = None
  notes: list[str] = dataclasses.field(default_factory=list)
  leak: str | None = None


_UNAVAILABLE_PHRASES = (
    "not enabled",
    "not supported",
    "not available",
    "unavailable",
    "not allowed",
)
# A refusal mentioning any of these is about something else -- a limit, a
# policy, an entitlement -- that a PRO warehouse would not fix and that is no
# licence to start VMs in the customer's network instead.
_OTHER_REFUSAL_WORDS = ("quota", "limit", "policy", "permission", "authoriz")


def _is_serverless_unavailable(error: errors.ApiError) -> bool:
  """Whether a create was refused because serverless is not offered here.

  Deliberately narrow: this decides whether a defaulted serverless request may
  become a PRO one, which provisions VMs in the customer's subscription. Only
  a refusal that says serverless is not enabled, supported or available
  qualifies; anything else is reported as the failure it is.

  Args:
    error: The create failure.

  Returns:
    Whether falling back to PRO is warranted.
  """
  if not isinstance(error, errors.PermanentApiError) or error.denied:
    return False
  lowered = error.message.lower()
  if "serverless" not in lowered:
    return False
  if any(word in lowered for word in _OTHER_REFUSAL_WORDS):
    return False
  return any(phrase in lowered for phrase in _UNAVAILABLE_PHRASES)


def _hint(message: str) -> str:
  """Adds the likely remedy to a create or startup failure."""
  lowered = message.lower()
  if "quota" in lowered:
    return (
        " This is usually the Azure vCPU quota for the region; request more,"
        " or use --auto_warehouse_type=serverless, which does not consume it."
    )
  if "launch" in lowered or "network" in lowered or "subnet" in lowered:
    return (
        " PRO and classic warehouses run in the workspace's VNet; check its"
        " subnets and egress rules, or use --auto_warehouse_type=serverless."
    )
  if "tier" in lowered or "premium" in lowered:
    return " Databricks SQL warehouses require a Premium workspace."
  if "permission" in lowered or "not authorized" in lowered:
    return (
        " Creating a warehouse needs workspace admin or the"
        " allow-cluster-create entitlement."
    )
  return ""


def _find_ours(
    client: ports.WorkspacePort, name: str, *, call: _Call
) -> list[str]:
  """Returns the IDs of every live warehouse named `name`.

  More than one is possible: the SDK retries a timed-out POST by itself, so a
  single create call can leave several warehouses under our name.

  Args:
    client: Workspace client.
    name: This run's unique warehouse name.
    call: Retry-wrapping invoker; listing is safe to retry.

  Returns:
    Their IDs, in listing order.
  """
  return [
      str(warehouse["id"])
      for warehouse in call("warehouses.list", client.list_warehouses)
      if warehouse.get("name") == name
      and warehouse.get("state") != "DELETED"
      and warehouse.get("id")
  ]


def _adoptable(
    client: ports.WorkspacePort, name: str, *, call: _Call
) -> str | None:
  """Returns a warehouse of ours a failed create left behind, if any."""
  try:
    ours = _find_ours(client, name, call=call)
  except errors.ApiError:
    # The listing failed too; the create failure is the one to report.
    return None
  return ours[0] if ours else None


def _post(
    client: ports.WorkspacePort,
    spec: Spec,
    *,
    name: str,
    run_id: str,
    kind: Kind,
    call: _Call,
    sleep: _Sleep,
) -> str:
  """Creates the warehouse, adopting it if the reply was lost.

  Every failure, transient or not, first looks for our name: the SDK's own
  retry of a POST that did succeed comes back as whatever the repeat got,
  which may be a refusal of the duplicate name. Only a transient failure that
  left nothing behind is posted again.

  Args:
    client: Workspace client.
    spec: What to create.
    name: The unique name to create it under.
    run_id: The run's identifier, for the tag.
    kind: The kind to request.
    call: Retry-wrapping invoker, for the listing only.
    sleep: Sleeps between attempts.

  Returns:
    The new warehouse's ID.

  Raises:
    EphemeralWarehouseError: If every attempt failed transiently and no
      warehouse by our name exists.
    errors.ApiError: If the request was refused.
  """
  request = spec.request(name=name, run_id=run_id, kind=kind)
  attempt = 1
  while True:
    try:
      return client.create_warehouse(request)
    except errors.ApiError as e:
      adopted = _adoptable(client, name, call=call)
      if adopted:
        return adopted
      if not isinstance(e, errors.TransientApiError):
        raise
      if attempt >= _CREATE_ATTEMPTS:
        raise EphemeralWarehouseError(
            f"creating SQL warehouse {name!r} failed after {attempt}"
            f" attempts: {e}"
        ) from e
    sleep(_CREATE_BACKOFF_S * attempt)
    attempt += 1


def _create_failed(
    kind: Kind, error: errors.ApiError
) -> EphemeralWarehouseError:
  """Builds the error for a refused create, with the likely remedy."""
  return EphemeralWarehouseError(
      f"creating a {kind} SQL warehouse failed: {error}.{_hint(str(error))}"
  )


def _create(
    client: ports.WorkspacePort,
    spec: Spec,
    *,
    name: str,
    run_id: str,
    notes: list[str],
    call: _Call,
    sleep: _Sleep,
) -> tuple[str, Kind]:
  """Creates the warehouse, falling back or adopting where that is safe.

  Args:
    client: Workspace client.
    spec: What to create.
    name: The unique name to create it under.
    run_id: The run's identifier, for the tag.
    notes: Receives a note when the kind had to change.
    call: Retry-wrapping invoker, for listings.
    sleep: Sleeps between create attempts.

  Returns:
    The new warehouse's ID and the kind actually created.

  Raises:
    EphemeralWarehouseError: If no warehouse could be created.
  """
  try:
    warehouse_id = _post(
        client,
        spec,
        name=name,
        run_id=run_id,
        kind=spec.kind,
        call=call,
        sleep=sleep,
    )
    return warehouse_id, spec.kind
  except errors.ApiError as e:
    may_fall_back = (
        spec.kind == "serverless"
        and not spec.kind_explicit
        and _is_serverless_unavailable(e)
    )
    if not may_fall_back:
      raise _create_failed(spec.kind, e) from e
    notes.append(
        f"serverless SQL warehouses are not available here ({e.message});"
        " created a PRO warehouse instead"
    )
  try:
    warehouse_id = _post(
        client,
        spec,
        name=name,
        run_id=run_id,
        kind="pro",
        call=call,
        sleep=sleep,
    )
    return warehouse_id, "pro"
  except errors.ApiError as e:
    raise _create_failed("pro", e) from e


def _health_detail(response: ports.JsonDict) -> str:
  """Extracts the most specific failure description from a warehouse."""
  health = response.get("health") or {}
  reason = health.get("failure_reason") or {}
  parts = [
      str(value)
      for value in (
          reason.get("code"),
          health.get("summary") or health.get("message"),
      )
      if value
  ]
  return ": ".join(parts) or "no failure reason reported"


def _wait_running(
    client: ports.WorkspacePort,
    warehouse_id: str,
    name: str,
    *,
    timeout_s: float,
    call: _Call,
    sleep: _Sleep,
    clock: Callable[[], float],
) -> warehouses_lib.SQLWarehouse:
  """Polls the warehouse until it is `RUNNING`.

  Args:
    client: Workspace client.
    warehouse_id: The warehouse to wait for.
    name: Its name, for the returned record.
    timeout_s: How long to wait.
    call: Retry-wrapping invoker; `GET` is safe to retry.
    sleep: Sleeps between polls.
    clock: Monotonic clock.

  Returns:
    The running warehouse.

  Raises:
    EphemeralWarehouseError: If it stops, is deleted, or times out.
  """
  deadline = clock() + timeout_s
  while True:
    response = call(
        f"warehouses.get({warehouse_id})",
        lambda: client.get_warehouse(warehouse_id),
    )
    state = str(response.get("state") or "")
    if state == warehouses_lib.RUNNING:
      return warehouses_lib.SQLWarehouse(
          id=warehouse_id, name=name, state=state
      )
    if state in _TERMINAL_STATES:
      detail = _health_detail(response)
      raise EphemeralWarehouseError(
          f"temporary SQL warehouse {warehouse_id} did not start (state"
          f" {state}): {detail}.{_hint(detail)}"
      )
    if clock() >= deadline:
      raise EphemeralWarehouseError(
          f"temporary SQL warehouse {warehouse_id} was still {state or 'not'}"
          f" running after {timeout_s:.0f}s. Raise"
          " --auto_warehouse_start_timeout_s, or use"
          " --auto_warehouse_type=serverless, which starts in seconds."
      )
    sleep(_POLL_INTERVAL_S)


def _is_gone(error: errors.ApiError) -> bool:
  """Whether a delete failed only because the warehouse is already gone."""
  if error.status == 404:
    return True
  lowered = error.message.lower()
  return "does not exist" in lowered or "not found" in lowered


@contextlib.contextmanager
def lease(
    client: ports.WorkspacePort,
    spec: Spec,
    *,
    run_id: str,
    call: _Call,
    cleanup_call: _Call | None = None,
    info: Callable[[str], None] = lambda _: None,
    warn: Callable[[str], None] = lambda _: None,
    sleep: _Sleep = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> Iterator[Lease]:
  """Creates a warehouse, yields it once running, and always deletes it.

  Deletion runs however the block is left -- normally, by exception, or by
  `KeyboardInterrupt` (which `cli.main` also raises on SIGTERM). A failed
  deletion is passed to `warn` there and then, and recorded on `Lease.leak`,
  rather than raised, so the metadata read on the warehouse is kept and the
  leftover is reported even when the run is being interrupted.

  Args:
    client: Workspace client.
    spec: What to create.
    run_id: From `new_run_id`.
    call: Retry-wrapping invoker, normally `DumpContext.call`. Used for the
      `GET` polls, and for listings and `DELETE` too unless `cleanup_call` is
      given; never for the non-idempotent create.
    cleanup_call: Invoker for whatever must still run while the run is
      stopping: the listing that adopts a warehouse whose create reply was
      lost, and the deletion. Normally `DumpContext.cleanup_call`: on a worker
      thread a stop request makes `call` refuse to run. Defaults to `call`.
    info: Receives progress lines for the console.
    warn: Receives the description of any warehouse that could not be deleted.
    sleep: Sleeps between polls; injectable so tests do not wait.
    clock: Monotonic clock; injectable for the timeout tests.

  Yields:
    The lease, with `warehouse` set.

  Raises:
    EphemeralWarehouseError: If the warehouse cannot be created or started.
      A warehouse that was created but did not start is still deleted.
  """
  name = name_for(run_id)
  cleanup = cleanup_call if cleanup_call is not None else call
  notes: list[str] = []
  warehouse_id, kind = _create(
      client,
      spec,
      name=name,
      run_id=run_id,
      notes=notes,
      # The listing that adopts a warehouse whose create reply was lost must
      # not be skipped on a stop request: the warehouse would exist with
      # nobody holding its ID to delete it.
      call=cleanup,
      sleep=sleep,
  )
  current = Lease(warehouse_id=warehouse_id, name=name, kind=kind, notes=notes)
  info(
      f"Created temporary SQL warehouse {warehouse_id} ({name},"
      f" {kind} {spec.cluster_size}); waiting for it to start"
  )
  try:
    current.warehouse = _wait_running(
        client,
        warehouse_id,
        name,
        timeout_s=spec.start_timeout_s,
        call=call,
        sleep=sleep,
        clock=clock,
    )
  except BaseException:
    # Deliberately broad, and always re-raised: it has to include
    # KeyboardInterrupt, because a warehouse that is still starting when the
    # operator gives up is just as billable as one that started.
    _delete(client, current, spec, call=cleanup, info=info, warn=warn)
    raise
  try:
    yield current
  finally:
    _delete(client, current, spec, call=cleanup, info=info, warn=warn)


@contextlib.contextmanager
def _signals_deferred() -> Iterator[None]:
  """Holds Ctrl-C and SIGTERM until the block is done, then honours them.

  Deleting the warehouse is the one step that an impatient second Ctrl-C must
  not cut short: an aborted `DELETE` leaves the warehouse running. Handlers
  can only be installed on the main thread, which is also the only thread
  Python delivers signals to, so elsewhere the block simply runs as is. On a
  worker thread the same guarantee comes from the runner instead: a Ctrl-C
  sets the run's cancel token, which the deletion's `cleanup_call` ignores.

  Yields:
    Nothing.

  Raises:
    KeyboardInterrupt: Once the block has finished, if SIGINT or SIGTERM
      arrived while it ran.
  """
  if threading.current_thread() is not threading.main_thread():
    yield
    return
  received: list[int] = []

  def record(signum: int, frame: object) -> None:
    del frame  # Unused.
    received.append(signum)

  previous = {}
  for signum in (signal.SIGINT, signal.SIGTERM):
    try:
      previous[signum] = signal.signal(signum, record)
    except (ValueError, OSError):
      pass  # Not available on this platform.
  try:
    yield
  finally:
    for signum, handler in previous.items():
      # `None` means the handler was not installed from Python.
      signal.signal(signum, signal.SIG_DFL if handler is None else handler)
  if received:
    raise KeyboardInterrupt


def _delete_one(
    client: ports.WorkspacePort, warehouse_id: str, *, call: _Call
) -> errors.ApiError | None:
  """Deletes one warehouse; returns the failure unless it is already gone."""
  try:
    call(
        f"warehouses.delete({warehouse_id})",
        lambda: client.delete_warehouse(warehouse_id),
    )
  except errors.ApiError as e:
    if not _is_gone(e):
      return e
  return None


def _delete(
    client: ports.WorkspacePort,
    current: Lease,
    spec: Spec,
    *,
    call: _Call,
    info: Callable[[str], None],
    warn: Callable[[str], None],
) -> None:
  """Deletes every warehouse under the lease's name and reports leftovers.

  Besides the leased one, that includes any duplicate the SDK's own retry of
  the create produced. All of them carry this run's unique name, so none can
  belong to anyone else. Ctrl-C and SIGTERM are held off until it is done.

  Args:
    client: Workspace client.
    current: The lease whose warehouses to delete; `leak` is set on it when any
      is left behind.
    spec: The spec it was created from, for the auto-stop bound.
    call: Retry-wrapping invoker; listing and `DELETE` are safe to retry.
    info: Receives a confirmation line per deleted warehouse.
    warn: Receives the description of what was left behind, if anything.
  """
  with _signals_deferred():
    warehouse_ids = [current.warehouse_id]
    try:
      warehouse_ids += [
          warehouse_id
          for warehouse_id in _find_ours(client, current.name, call=call)
          if warehouse_id != current.warehouse_id
      ]
    except errors.ApiError:
      pass  # The leased ID is known; duplicates are only a possibility.
    failures = []
    for warehouse_id in warehouse_ids:
      error = _delete_one(client, warehouse_id, call=call)
      if error:
        failures.append(
            f"could not delete temporary SQL warehouse {warehouse_id}"
            f" ({current.name}): {error}"
        )
      else:
        info(f"Deleted temporary SQL warehouse {warehouse_id}")
    if failures:
      current.leak = (
          f"{'; '.join(failures)}. It stops itself after"
          f" {spec.auto_stop_mins} idle minutes; delete it from the SQL"
          " Warehouses page."
      )
      warn(current.leak)
