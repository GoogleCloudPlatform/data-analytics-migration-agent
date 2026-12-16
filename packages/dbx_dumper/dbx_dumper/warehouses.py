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

"""The SQL warehouses a workspace can run statements on.

Warehouses are deliberately **not** recorded in `databricks-account.json`.
They used to be, under a `sqlWarehouses` key, but nothing downstream ever
read it and the one field that changes constantly -- `state` -- went stale
the moment the file was written. Choosing a warehouse from a day-old listing
meant the dumper could prefer a "running" warehouse that had since stopped,
and warn about a "stopped" one that was running. Both stages now read the
live listing instead, which costs one free REST call.

The account file keeps only the operator's *decision*, in
`hiveMetastore.dumpWarehouseId`. A decision does not go stale; an
observation does.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import dataclasses
from typing import Any

RUNNING = "RUNNING"
_DELETED = "DELETED"

# The value that means "pick one for me". It is the default for
# `hiveMetastore.dumpWarehouseId`, and is also accepted from `--warehouse`.
# Spelling the default out beats leaving the field null: a reader of the file
# can see that automatic selection is a choice being made, not a blank.
AUTO = "auto"


def explicit(warehouse_id: str | None) -> str | None:
  """Returns a named warehouse ID, or None if the caller wants one chosen.

  `None`, an empty or blank string, and `"auto"` in any casing all mean the
  same thing. The first two are tolerated so that a file written before
  `"auto"` existed, or edited to a blank, still means "choose for me" rather
  than failing to match any warehouse.

  Args:
    warehouse_id: A value from `--warehouse` or from the account file.

  Returns:
    The trimmed ID, or None to select automatically.
  """
  if warehouse_id is None:
    return None
  cleaned = warehouse_id.strip()
  if not cleaned or cleaned.lower() == AUTO:
    return None
  return cleaned


@dataclasses.dataclass(frozen=True)
class SQLWarehouse:
  """One SQL warehouse, as it exists right now.

  There is no `http_path` here. The dumper reaches a warehouse through
  `POST /api/2.0/sql/statements` with a `warehouse_id`, never through the
  ODBC/JDBC HTTP path, so the path had no reader once it stopped being
  written to the account file.
  """

  id: str
  name: str
  state: str | None = None

  @property
  def running(self) -> bool:
    return self.state == RUNNING

  def describe(self) -> str:
    """Renders the warehouse for an operator who has to choose between them."""
    return f"{self.id} ({self.name or 'unnamed'}, {self.state or 'unknown'})"


def from_listing(
    raw: Sequence[Mapping[str, Any]],
) -> dict[str, SQLWarehouse]:
  """Converts a warehouses listing, dropping deleted ones.

  Args:
    raw: The records from `WorkspacePort.list_warehouses`.

  Returns:
    Live warehouses keyed by ID, in the order the API returned them.
  """
  result: dict[str, SQLWarehouse] = {}
  for warehouse in raw:
    warehouse_id = str(warehouse.get("id") or "")
    if not warehouse_id:
      continue
    if warehouse.get("state") == _DELETED:
      continue
    result[warehouse_id] = SQLWarehouse(
        id=warehouse_id,
        name=str(warehouse.get("name") or ""),
        state=str(warehouse.get("state") or "") or None,
    )
  return result


def describe_all(warehouses: Mapping[str, SQLWarehouse]) -> str:
  """Renders every warehouse, for listings and error messages."""
  if not warehouses:
    return "none"
  return ", ".join(w.describe() for w in warehouses.values())


@dataclasses.dataclass(frozen=True)
class Resolution:
  """Outcome of selecting a SQL warehouse for a workspace statement."""

  warehouse: SQLWarehouse | None = None
  explicit_source: str | None = None
  missing_id: str | None = None
  create: bool = False


@dataclasses.dataclass(frozen=True)
class WarehouseChoice:
  """The SQL warehouse chosen for a workspace's SQL queries.

  `create` means none was chosen because a temporary one should be made; see
  `ephemeral`. `explicit_invalid` is True when an explicitly configured
  warehouse ID (`--warehouse` or `hiveMetastore.dumpWarehouseId`) does not exist
  in the workspace.
  """

  warehouse: SQLWarehouse | None = None
  warning: str | None = None
  error: str | None = None
  explicit_invalid: bool = False
  create: bool = False


@dataclasses.dataclass(frozen=True)
class StageMessages:
  """Stage-specific diagnostic strings for SQL warehouse resolution."""

  action: str
  no_warehouse_error: str
  no_running_error: str
  skip_hint: str | None = None


def select(
    available: Mapping[str, SQLWarehouse],
    *,
    requested: str | None,
    configured: str | None,
    auto_create: bool = False,
) -> Resolution:
  """Selects a live SQL warehouse without auto-starting a stopped one.

  Checks `--warehouse` first, then `hiveMetastore.dumpWarehouseId`, then any
  `RUNNING` warehouse, and finally requests a temporary warehouse when
  `auto_create` is True.

  Args:
    available: Live warehouses in the workspace, keyed by ID.
    requested: Value of `--warehouse`, if any.
    configured: Value of `hiveMetastore.dumpWarehouseId`, if any.
    auto_create: Whether `--auto_create_warehouse` is enabled.

  Returns:
    The chosen warehouse, missing explicit ID, or temporary-warehouse flag.
  """
  named = (
      (explicit(requested), "--warehouse"),
      (explicit(configured), '"hiveMetastore.dumpWarehouseId"'),
  )
  for warehouse_id, source in named:
    if not warehouse_id:
      continue
    chosen = available.get(warehouse_id)
    if chosen is None:
      return Resolution(explicit_source=source, missing_id=warehouse_id)
    return Resolution(warehouse=chosen, explicit_source=source)

  for warehouse in available.values():
    if warehouse.running:
      return Resolution(warehouse=warehouse)

  if auto_create:
    return Resolution(create=True)
  return Resolution()


def resolve(
    workspace: str,
    *,
    available: Mapping[str, SQLWarehouse],
    requested: str | None,
    configured: str | None,
    auto_create: bool = False,
    messages: StageMessages,
) -> WarehouseChoice:
  """Resolves a SQL warehouse and formats billing warnings or errors.

  Args:
    workspace: Workspace name for diagnostic messages.
    available: Live warehouses in the workspace, keyed by ID.
    requested: Value of `--warehouse`, if any.
    configured: Value of `hiveMetastore.dumpWarehouseId`, if any.
    auto_create: Whether `--auto_create_warehouse` is enabled.
    messages: Stage-specific action and diagnostic templates (`skip_hint` may
      contain `{source}` to interpolate the flag or config field that selected
      the warehouse).

  Returns:
    The resolved `WarehouseChoice`.
  """
  selection_result = select(
      available,
      requested=requested,
      configured=configured,
      auto_create=auto_create,
  )
  if selection_result.missing_id is not None:
    known = describe_all(available)
    return WarehouseChoice(
        error=(
            f"{selection_result.explicit_source} names SQL warehouse"
            f" {selection_result.missing_id!r}, which does not exist in"
            f" workspace {workspace!r}. Warehouse IDs are scoped to a"
            f" workspace; this one has: {known}."
        ),
        explicit_invalid=True,
    )
  if selection_result.warehouse is not None:
    chosen = selection_result.warehouse
    warning = None
    if selection_result.explicit_source is not None and not chosen.running:
      warning = (
          f"SQL warehouse {chosen.name or chosen.id!r} is"
          f" {chosen.state or 'not running'}; {messages.action} will start it"
          " and bill for the time."
      )
      if messages.skip_hint:
        formatted_hint = messages.skip_hint.format(
            source=selection_result.explicit_source
        )
        warning = f"{warning} {formatted_hint}"
    return WarehouseChoice(warehouse=chosen, warning=warning)
  if selection_result.create:
    return WarehouseChoice(create=True)
  if not available:
    return WarehouseChoice(error=messages.no_warehouse_error)
  return WarehouseChoice(error=messages.no_running_error)
