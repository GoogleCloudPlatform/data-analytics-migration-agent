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

"""Dumper registry.

Order here is the execution order. `accounts` produces the account structure
that everything downstream consumes; `access` validates that structure can
actually be read and gates the three workspace dumpers on the answer.

`access` deliberately runs *after* `accounts` rather than first. Most of what
it checks -- whether the workspace credential can see every catalog the
account attributes to it, whether the principal is a workspace admin -- is a
comparison against the discovered structure, so running it before that
structure exists would reduce it to a bare credential ping. An invocation that
discovers and extracts in one go would then have no real gate at all.
Discovery is not gated on it: discovery is what produces the scope, and a
workspace it cannot read is warned about rather than rejected -- the operator
may be about to delete that workspace from the file.

The keys are internal: they name the dumper and they appear in the `scopes`
field of every `dumper-metadata.json`. The `schemata` stage was renamed to
`metadata`, so dumps written before that carry the old word and will not
match a `scopes` comparison. `LABELS` maps the keys to the word the user
actually types, which is what progress and summaries show.
"""

from __future__ import annotations

from . import access
from . import accounts
from . import base
from . import code
from . import jobs
from . import metadata

REGISTRY: dict[str, base.Dumper] = {
    accounts.AccountsDumper.name: accounts.AccountsDumper(),
    access.AccessDumper.name: access.AccessDumper(),
    code.CodeDumper.name: code.CodeDumper(),
    metadata.MetadataDumper.name: metadata.MetadataDumper(),
    jobs.JobsDumper.name: jobs.JobsDumper(),
}

STAGE_NAMES: tuple[str, ...] = tuple(REGISTRY)

# The gate. Named here because the runner treats it differently from every
# other stage -- a failure stops the run instead of being summarised with the
# rest -- and matching on a bare string in the runner would hide that.
ACCESS_STAGE = access.AccessDumper.name

LABELS: dict[str, str] = {
    "access": "access check",
    "accounts": "account discovery",
    "code": "code",
    "metadata": "metadata",
    "jobs": "jobs",
}


def label(stage_name: str) -> str:
  """Returns the user-facing word for a dumper."""
  return LABELS.get(stage_name, stage_name)


# How each dumper is listed under "Scope" in the execution plan.
SCOPE_LABELS: dict[str, str] = {
    "access": "Access check",
    "accounts": "Account discovery",
    "code": "Code",
    "metadata": "Catalog metadata",
    "jobs": "Job definitions",
}

# What the execution log says when a dumper starts on a target.
ACTIVITIES: dict[str, str] = {
    "access": "Checking access",
    "accounts": "Discovering account structure",
    "code": "Starting code dump",
    "metadata": "Starting metadata dump",
    "jobs": "Starting jobs dump",
}


def scope_label(stage_name: str) -> str:
  """Returns how a dumper is listed in the execution plan."""
  return SCOPE_LABELS.get(stage_name, label(stage_name))


def activity(stage_name: str) -> str:
  """Returns the phrase that opens a dumper's entry in the execution log."""
  return ACTIVITIES.get(stage_name, f"Starting {label(stage_name)}")


__all__ = [
    "REGISTRY",
    "STAGE_NAMES",
    "ACCESS_STAGE",
    "ACTIVITIES",
    "LABELS",
    "SCOPE_LABELS",
    "activity",
    "base",
    "label",
    "scope_label",
]
