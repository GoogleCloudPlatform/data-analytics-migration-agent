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

"""Effective runtime settings for a single dump run.

Held in one object so the console can print exactly what the run is using --
not what the defaults are. When a customer mails back a log from an environment
we cannot reach, this is the difference between diagnosing a timeout and
guessing at one.
"""

from __future__ import annotations

import dataclasses
import pathlib

from . import ephemeral as ephemeral_lib
from . import retry

DEFAULT_MAX_CONCURRENCY = 4
MAX_MAX_CONCURRENCY = 64
DEFAULT_MAX_PARALLEL_WORKSPACES = 8
MAX_MAX_PARALLEL_WORKSPACES = 32
DEFAULT_TIMEOUT_S = 60


def _yes_no(value: bool) -> str:
  """Renders a flag value the way the options section shows it."""
  return "yes" if value else "no"


@dataclasses.dataclass(frozen=True)
class RunSettings:
  """Resolved configuration for one invocation."""

  output_dir: pathlib.Path
  scopes: list[str]
  accounts: list[str]
  workspaces: list[str]
  regions: list[str]
  mode: str = "dump"
  base_path: str = "/"
  max_concurrency: int = DEFAULT_MAX_CONCURRENCY
  # Workspaces dumped at the same time. Databricks throttles its APIs per
  # workspace, so this multiplies throughput, while `max_concurrency` stays a
  # per-workspace limit: at most `max_concurrency * max_parallel_workspaces`
  # requests are in flight.
  max_parallel_workspaces: int = DEFAULT_MAX_PARALLEL_WORKSPACES
  timeout_s: int = DEFAULT_TIMEOUT_S
  retry_policy: retry.RetryPolicy = dataclasses.field(
      default_factory=retry.RetryPolicy
  )
  force: bool = False
  dry_run: bool = False
  json_output: bool = False
  verbosity: int = 0
  interactive: bool = False
  interactive_source: str = "auto"
  config_file: str | None = None
  # SQL warehouse for Hive Metastore. None means "pick one from the account
  # file", which is what most runs want.
  warehouse: str | None = None
  hive_metastore: bool = True
  dedupe: bool = True
  # Downgrades preflight failures from "stop" to "warn and continue with an
  # incomplete dump". Off by default: an incomplete dump that nobody asked for
  # is the failure mode preflight exists to prevent, so accepting one has to
  # be a decision somebody made out loud.
  allow_partial: bool = False
  # Lets `"auto"` create a temporary warehouse when none is RUNNING, instead
  # of failing. Off by default: it creates a billable resource in the
  # customer's workspace, which has to be something the operator asked for.
  auto_create_warehouse: bool = False
  # How that temporary warehouse is built (`--auto_warehouse_*`). Unused
  # unless `auto_create_warehouse` is set.
  ephemeral: ephemeral_lib.Spec = dataclasses.field(
      default_factory=ephemeral_lib.Spec
  )
  # Copies the console output to `<output_dir>/logs/dbx-dumper-<time>.log` (or
  # `<log_dir>/dbx-dumper-<time>.log` when `log_dir` is set).
  # On by default: the log is what a customer sends back when something went
  # wrong, and by then it is too late to ask them to have turned it on.
  log_file: bool = True
  log_dir: pathlib.Path | None = None
  # `auto`, `always` or `never`; see `term.supports_color`.
  color: str = "auto"

  @property
  def writes_log_file(self) -> bool:
    """Whether this run keeps a log file.

    `--dry_run` and `--check` promise to write nothing at all, and that
    includes a log file.
    """
    return self.log_file and not self.dry_run and self.scopes != ["access"]

  def banner_lines(self) -> list[str]:
    """Returns the effective options, one `name=value` per line."""
    interactive = _yes_no(self.interactive)
    if self.interactive_source == "auto":
      interactive += " (auto-detected)"
    auto_create = _yes_no(self.auto_create_warehouse)
    if self.auto_create_warehouse:
      auto_create += f" ({self.ephemeral.describe()})"
    return [
        f"mode={self.mode}",
        f"output_dir={self.output_dir}",
        f"account={','.join(self.accounts)}",
        f"workspace={','.join(self.workspaces)}",
        f"region={','.join(self.regions)}",
        f"base_path={self.base_path}",
        f"config_file={self.config_file or '~/.databrickscfg'}",
        f"max_concurrency={self.max_concurrency}",
        f"max_parallel_workspaces={self.max_parallel_workspaces}",
        f"timeout={self.timeout_s}s",
        f"retries={self.retry_policy.retries}",
        f"backoff={self.retry_policy.describe()}",
        f"force={_yes_no(self.force)}",
        f"dry_run={_yes_no(self.dry_run)}",
        f"json={_yes_no(self.json_output)}",
        f"verbosity={self.verbosity}",
        f"hive_metastore={_yes_no(self.hive_metastore)}",
        f"dedupe={_yes_no(self.dedupe)}",
        f"warehouse={self.warehouse or 'auto'}",
        f"interactive={interactive}",
        f"allow_partial={_yes_no(self.allow_partial)}",
        f"auto_create_warehouse={auto_create}",
        f"log_file={_yes_no(self.log_file)}",
        f"color={self.color}",
    ]
