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

"""Text views of the planning reports, for `lineage show`.

The views read only `graph_roles.json` and `migration_groups.json` of one
report directory, never the store, so they also work on copied reports. They
trust the schema that `outputs` writes.
"""

import collections
from collections.abc import Sequence
import dataclasses
import json
import pathlib
from typing import TypedDict

from . import layers
from . import model
from . import outputs

_REPORT_FILES = (
    outputs.GRAPH_ROLES_FILE_NAME,
    outputs.MIGRATION_GROUPS_FILE_NAME,
)
_ROLES = tuple(role.value for role in layers.Role)
_PREREQUISITE_ROLES = frozenset(
    {layers.Role.EXTERNAL_SOURCE.value, layers.Role.ENTRY.value}
)
# The rows of `render_layers`: the roles with a medallion alias first.
_LAYER_ROWS = (
    layers.Role.ENTRY,
    layers.Role.INTERMEDIATE,
    layers.Role.TERMINAL,
    layers.Role.EXTERNAL_SOURCE,
    layers.Role.ISOLATED,
)
_MAX_MATCHES = 5


class Error(ValueError):
  """The reports cannot be read, or a name matches no table or several."""


class TableEntry(TypedDict):
  """A table of `graph_roles.json`."""

  role: str
  medallion_alias: str | None
  name_hint: str | None
  agrees: bool | None
  dependency_level: int | None
  referenced: bool
  group: str | None


class UnreferencedEntry(TypedDict):
  """An unreferenced table of `graph_roles.json`."""

  role: str
  medallion_alias: str | None
  name_hint: str | None


class NameAgreement(TypedDict):
  """How often the name hint agrees with the role, over connected tables."""

  connected_with_hint: int
  agree: int


class Summary(TypedDict):
  """The `summary` of `graph_roles.json`."""

  external_source: int
  entry: int
  intermediate: int
  terminal: int
  isolated: int
  name_agreement: NameAgreement


class LayersJson(TypedDict):
  """The contents of `graph_roles.json`."""

  version: str
  summary: Summary
  tables: dict[str, TableEntry]
  unreferenced_tables: dict[str, UnreferencedEntry]


class GroupPrerequisite(TypedDict):
  """A prerequisite of a migration group."""

  table: str
  role: str
  also_feeds_groups: list[str]


class GroupJob(TypedDict):
  """A job that writes tables of a migration group."""

  job_id: str
  job_name: str | None
  tasks: list[str]


class GroupCycle(TypedDict):
  """A dependency cycle or sequential group within a migration group."""

  kind: str
  tables: list[str]


class Group(TypedDict):
  """A migration group of `migration_groups.json`."""

  id: str
  name: str
  tables: dict[str, list[str]]
  prerequisites: list[GroupPrerequisite]
  jobs: list[GroupJob]
  notebooks: list[str]
  dependency_level_span: list[int] | None
  cycles: list[GroupCycle]


class SharedPrerequisite(TypedDict):
  """A prerequisite of several migration groups."""

  table: str
  groups: list[str]


class GroupsJson(TypedDict):
  """The contents of `migration_groups.json`."""

  version: str
  groups: list[Group]
  shared_prerequisites: list[SharedPrerequisite]
  loose_tables: list[str]


@dataclasses.dataclass(frozen=True)
class Reports:
  """The planning reports of one stage.

  Attributes:
    layers: The contents of `graph_roles.json`.
    groups: The contents of `migration_groups.json`.
  """

  layers: LayersJson
  groups: GroupsJson


def latest_report_dir(reports_root: pathlib.Path) -> pathlib.Path | None:
  """Returns the report directory of the last stage that has both reports.

  Args:
    reports_root: The `reports` directory of the output directory.
  """
  for stage in reversed(tuple(model.StageName)):
    report_dir = reports_root / stage.value
    if all((report_dir / name).is_file() for name in _REPORT_FILES):
      return report_dir
  return None


def read_reports(report_dir: pathlib.Path) -> Reports:
  """Reads the planning reports of a report directory.

  Args:
    report_dir: A `reports/<stage>` directory.

  Returns:
    The reports.

  Raises:
    Error: If a report is missing or unreadable, or is not valid JSON.
  """
  layers_path = report_dir / outputs.GRAPH_ROLES_FILE_NAME
  groups_path = report_dir / outputs.MIGRATION_GROUPS_FILE_NAME
  try:
    layers_json: LayersJson = json.loads(layers_path.read_text("utf-8"))
    groups_json: GroupsJson = json.loads(groups_path.read_text("utf-8"))
  except (OSError, UnicodeDecodeError, json.JSONDecodeError) as e:
    raise Error(f"Cannot read the reports in {report_dir}: {e}") from e
  return Reports(layers_json, groups_json)


def find_table(reports: Reports, name: str) -> str:
  """Returns the key of the table that `name` names.

  Args:
    reports: The reports.
    name: A table key, or its end after a `.` or a `/`.

  Returns:
    `name` if it is a key of `tables` or `unreferenced_tables`, else the one
    key that ends with `.<name>` or `/<name>`.

  Raises:
    Error: If no key or several keys match.
  """
  keys = [*reports.layers["tables"], *reports.layers["unreferenced_tables"]]
  if name in keys:
    return name
  matches = sorted(
      key for key in keys if key.endswith((f".{name}", f"/{name}"))
  )
  if len(matches) == 1:
    return matches[0]
  if not matches:
    raise Error(f"No table matches {name!r}")
  shown = ", ".join(matches[:_MAX_MATCHES])
  raise Error(f"{name!r} matches {len(matches)} tables: {shown}")


def render_table(reports: Reports, key: str) -> str:
  """Returns the graph role, dependency level and groups of one table.

  Args:
    reports: The reports.
    key: A table key, from `find_table`.

  Returns:
    The table's group with the table marked `>> key <<`. For an entry or
    external_source table, every group that it is a prerequisite of.
  """
  entry = reports.layers["tables"].get(key)
  if entry is None:
    unreferenced = reports.layers["unreferenced_tables"][key]
    role = _graph_role(unreferenced["role"], unreferenced["medallion_alias"])
    return f"table {key}: {role}, unreferenced\nin no group"
  level = entry["dependency_level"]
  level_text = (
      "no dependency level" if level is None else f"dependency level {level}"
  )
  role = _graph_role(entry["role"], entry["medallion_alias"])
  lines = [f"table {key}: {role}, {level_text}"]
  groups = reports.groups["groups"]
  if entry["group"] is not None:
    shown = [group for group in groups if group["id"] == entry["group"]]
  elif entry["role"] in _PREREQUISITE_ROLES:
    shown = [
        group
        for group in groups
        if any(item["table"] == key for item in group["prerequisites"])
    ]
    if shown:
      lines.append(f"prerequisite of {len(shown)} group(s)")
  else:
    shown = []
  if not shown:
    lines.append("in no group")
  for group in shown:
    lines += _group_lines(group, key)
  return "\n".join(lines)


def render_groups(reports: Reports) -> str:
  """Returns the group table, the shared prerequisites and the loose tables."""
  groups = reports.groups["groups"]
  loose = reports.groups["loose_tables"]
  lines = [
      f"{len(groups)} migration groups; {len(loose)} loose tables",
      (
          f"{'id':5} {'tables':>6} {'entry':>5} {'intermediate':>12}"
          f" {'terminal':>8} {'prereqs':>7}  {'levels':7} {'jobs':>4}  name"
      ),
  ]
  for group in groups:
    tables = group["tables"]
    prerequisites = group["prerequisites"]
    entry_prerequisites = sum(
        item["role"] == layers.Role.ENTRY.value for item in prerequisites
    )
    intermediate = len(tables.get(layers.Role.INTERMEDIATE.value, []))
    terminal = len(tables.get(layers.Role.TERMINAL.value, []))
    lines.append(
        f"{group['id']:5} {sum(map(len, tables.values())):6}"
        f" {entry_prerequisites:5} {intermediate:12} {terminal:8}"
        f" {len(prerequisites):7}  {_span(group['dependency_level_span']):7}"
        f" {len(group['jobs']):4}  {group['name']}"
    )
  lines.append("shared prerequisites:")
  lines += [
      f"  {shared['table']}: {', '.join(shared['groups'])}"
      for shared in reports.groups["shared_prerequisites"]
  ]
  lines.append("loose tables:")
  lines += [f"  {key}" for key in loose]
  return "\n".join(lines)


def render_layers(reports: Reports) -> str:
  """Returns the graph role counts, the name agreement and the disagreements."""
  tables = reports.layers["tables"]
  counts = collections.Counter(entry["role"] for entry in tables.values())
  rows = [
      (_role_label(role, layers.MEDALLION_ALIAS.get(role)), counts[role])
      for role in _LAYER_ROWS
  ]
  rows.append(("total", len(tables)))
  width = max(len(label) for label, _ in rows)
  lines = [f"{label:{width}} {count:5}" for label, count in rows]
  agreement = reports.layers["summary"]["name_agreement"]
  agree, judged = agreement["agree"], agreement["connected_with_hint"]
  percent = f"{100 * agree / judged:.0f}%" if judged else "n/a"
  lines.append(
      f"name hint agrees with the graph role on {agree} of {judged} connected"
      f" tables with a hint ({percent})"
  )
  lines.append("disagreements:")
  lines += [
      f"  {key}: name {entry['name_hint']}, graph role"
      f" {_role_label(entry['role'], entry['medallion_alias'])}"
      for key, entry in sorted(tables.items())
      if entry["agrees"] is not None and not entry["agrees"]
  ]
  return "\n".join(lines)


def _group_lines(group: Group, highlight: str) -> list[str]:
  """Returns the lines of one group, with the table `highlight` marked."""

  def mark(key: str) -> str:
    return f">> {key} <<" if key == highlight else key

  size = sum(map(len, group["tables"].values()))
  lines = [
      f"== {group['id']} {group['name']} ({size} tables,"
      f" dependency levels {_span(group['dependency_level_span'])})"
  ]
  for role in _ROLES:
    lines += [
        f"  {role:12} {mark(key)}" for key in group["tables"].get(role, [])
    ]
  for item in group["prerequisites"]:
    also = ", ".join(item["also_feeds_groups"]) or "-"
    lines.append(
        f"  prerequisite {item['role']:15} {mark(item['table'])}"
        f"  also feeds: {also}"
    )
  lines += [
      f"  job {job['job_id']} ({job['job_name']}): {', '.join(job['tasks'])}"
      for job in group["jobs"]
  ]
  return lines


def _graph_role(role: str, medallion_alias: str | None) -> str:
  """Returns `graph role <role>`, with its medallion alias if it has one."""
  if medallion_alias is None:
    return f"graph role {role}"
  return f"graph role {role} (medallion alias {medallion_alias})"


def _role_label(role: str, medallion_alias: str | None) -> str:
  """Returns `<role> (<medallion alias>)`, or `<role>` without an alias."""
  return role if medallion_alias is None else f"{role} ({medallion_alias})"


def _span(level_span: Sequence[int] | None) -> str:
  """Returns `first-last` of a dependency level span, or `-`."""
  return "-" if level_span is None else f"{level_span[0]}-{level_span[1]}"
