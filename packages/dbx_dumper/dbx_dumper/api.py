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

"""Stable programmatic surface.

Callers that embed the dumper -- the agent skills, notebooks, other tools --
should import from here rather than reaching into submodules, so internal
structure can change without breaking them.
"""

from __future__ import annotations

from . import config as config_lib
from . import console as console_lib
from . import dumpers
from . import ports
from . import runner as runner_lib
from . import settings as settings_lib
from .dumpers import base

DumpResult = base.DumpResult
RunSettings = settings_lib.RunSettings


def dump(
    settings: settings_lib.RunSettings,
    *,
    clients: ports.ClientFactory | None = None,
    profiles: list[config_lib.Profile] | None = None,
) -> list[DumpResult]:
  """Runs a dump and returns per-stage results.

  Args:
    settings: Fully resolved run settings.
    clients: Client factory. Defaults to the real SDK-backed factory, which
      imports `databricks.sdk` lazily so that callers supplying their own
      factory never need the SDK installed.
    profiles: Databricks profiles. Defaults to reading the config file.

  Returns:
    One result per stage and target.
  """
  if profiles is None:
    profiles = config_lib.load_profiles(settings.config_file)

  if clients is None:
    from . import client as client_lib  # pylint: disable=g-import-not-at-top

    clients = client_lib.SdkClientFactory(timeout_s=settings.timeout_s)

  with console_lib.Console.for_run(settings) as console:
    runner = runner_lib.Runner(
        settings, clients=clients, console=console, profiles=profiles
    )
    plan = runner.build_plan()
    console.plan(plan.describe())
    return runner.run(plan)


def stage_names() -> tuple[str, ...]:
  """Returns the available stage names in execution order."""
  return dumpers.STAGE_NAMES


__all__ = [
    "DumpResult",
    "RunSettings",
    "dump",
    "stage_names",
]
