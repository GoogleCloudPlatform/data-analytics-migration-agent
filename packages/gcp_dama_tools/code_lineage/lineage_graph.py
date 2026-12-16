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

"""`lineage_graph.json` and `dependency_levels.json` of code-only lineage.

Design §4.4, §5.6 and §8. `build_lineage_graph` turns the
`table_projection` of the store into the canonical lineage graph:

* `tables`, keyed by `table_keys`: a table's Dataset name (`db.t`,
  `cat.db.t`, or the URI of a path), or its Dataset ID if the name exists
  under more than one metastore key. Each table has its name parts, Dataset
  `type`, `dataset_id`, `metastore_key`, whether a referenced flow touches it,
  its upstream and downstream tables, and its writers. A table merged from
  several Datasets of one location (`dataset_aliases`) lists the other
  members' names as `aliases` and why they merged as `alias_links`. A link's
  `confidence` comes from the edge level (`CONFIDENCE`), and its `source` is
  the evidence kind of the edge's best pair, upper-cased. Each writer has its
  path's `entry_kind`, and an ADF pipeline counts as the job of its paths,
  with the path's last activity as the task. `writer_attribution` is the first
  writer: referenced first, job writers first, then by job, task and path.
* `jobs`, keyed by the job ID after `/job:` (the node ID if two workspaces
  share it, or for an ADF pipeline): `workspace_id`, the job name and, per
  task key (the task node ID if two tasks under one job share a name), the
  notebook the task runs and the tables its paths read and write.

`dependency_levels_json` writes the dependency levels of a `waves.WaveOrder`
with the same table keys. Every list is sorted, so the JSON is stable across
reruns.
"""

import collections
from collections.abc import Collection, Iterable, Mapping, Sequence
import dataclasses
import datetime
import json
import types
import urllib.parse

from . import config
from . import dataset_aliases
from . import ids
from . import json_values
from . import model
from . import store
from . import table_projection
from . import waves

# The numeric confidence of each level in `lineage_graph.json`.
CONFIDENCE: Mapping[model.Level, float] = types.MappingProxyType({
    model.Level.A: 1.0,
    model.Level.B: 0.8,
    model.Level.C: 0.5,
    model.Level.D: 0.2,
    model.Level.U: 0.0,
})
VERSION = "1.0"
DEPENDENCY_LEVELS_VERSION = "2.0"
_HIVE_METASTORE = "hive_metastore"
_PATH_PREFIX = "path:"
_JOB_MARK = "/job:"
_TASK_MARK = "/task:"
_NODES_SQL = (
    "SELECT id, workspace_id, name, attrs FROM node WHERE id IN"
    " (SELECT unnest(?))"
)
_JOB_PATHS_SQL = (
    f"SELECT p.path_id, p.entry_id, p.steps, {store.ENTRY_KIND_SQL}"
    " FROM invocation_path p JOIN node en ON en.id = p.entry_id"
    f" WHERE en.kind IN ('{model.NodeKind.JOB.value}',"
    f" '{model.NodeKind.ADF_PIPELINE.value}')"
)


@dataclasses.dataclass(frozen=True)
class _Node:
  """The workspace, name and attrs of a stored node."""

  workspace_id: str | None
  name: str | None
  attrs: Mapping[str, object]

  def text(self, key: str) -> str | None:
    """Returns the attr `key` if it is a string, else None."""
    return json_values.as_text(self.attrs.get(key))


_NO_NODE = _Node(None, None, types.MappingProxyType({}))


@dataclasses.dataclass(frozen=True)
class _JobTask:
  """The job, task (None for a job-level fallback path) and run CodeUnit."""

  job_id: str
  task_id: str | None
  unit_id: str | None


@dataclasses.dataclass(frozen=True)
class _Names:
  """Turns node IDs into the names used in the JSON outputs.

  Attributes:
    tables: The table key of each Dataset ID.
    nodes: The stored nodes by ID.
    jobs: The job key of each job node ID.
    tasks: The task key of each `(job_id, task_id)` pair.
  """

  tables: Mapping[str, str]
  nodes: Mapping[str, _Node]
  jobs: Mapping[str, str]
  tasks: Mapping[tuple[str, str], str]

  def node(self, node_id: str) -> _Node:
    """Returns the stored node, or an empty one."""
    return self.nodes.get(node_id, _NO_NODE)

  def notebook_path(self, unit_id: str | None) -> str | None:
    """Returns the workspace path of a CodeUnit, or None."""
    return None if unit_id is None else self.node(unit_id).text("path")

  def task_key(self, task_id: str, job_id: str | None = None) -> str:
    """Returns the task key: the task node's name, else its ID on clash."""
    if job_id is not None and (job_id, task_id) in self.tasks:
      return self.tasks[(job_id, task_id)]
    return self.node(task_id).name or task_id.rpartition(_TASK_MARK)[2]

  def job_key(self, job_id: str) -> str:
    """Returns the key of a job in `jobs`."""
    return self.jobs.get(job_id, job_id.rpartition(_JOB_MARK)[2])

  def workspace_id(self, node_id: str) -> str | None:
    """Returns the workspace ID of `node_id`, from its node or `ws:` prefix."""
    ws_id = self.node(node_id).workspace_id
    if ws_id is not None:
      return ws_id
    return (
        node_id.removeprefix("ws:").partition("/")[0]
        if node_id.startswith("ws:")
        else None
    )

  def writer(self, writer: table_projection.Writer) -> dict[str, object]:
    """Returns the JSON attribution of a writer."""
    job_id, task_id = writer.job_id, writer.task_id
    return {
        "workspace_id": self.workspace_id(writer.unit_id),
        "job_id": None if job_id is None else self.job_key(job_id),
        "task_key": None if task_id is None else self.task_key(task_id, job_id),
        "notebook_path": self.notebook_path(writer.unit_id),
        "path_id": writer.path_id,
        "entry_kind": writer.entry_kind,
    }


def table_keys(
    graph: store.GraphStore, dataset_ids: Collection[str]
) -> dict[str, str]:
  """Returns the key of each Dataset in `tables`.

  Args:
    graph: The graph store.
    dataset_ids: The Dataset node IDs.

  Returns:
    The Dataset's name (its ID if it has no node or name), or its ID if
    another Dataset has the same name under another metastore key.
  """
  nodes = _nodes(graph, dataset_ids)
  return _unique_keys({
      dataset_id: _dataset_name(dataset_id, nodes) for dataset_id in dataset_ids
  })


def build_lineage_graph(
    graph: store.GraphStore,
    projection: table_projection.Projection,
    keys: Mapping[str, str],
    *,
    workspaces: Sequence[config.WorkspaceConfig],
    extracted_at: datetime.datetime,
) -> dict[str, object]:
  """Returns the `lineage_graph.json` contract of the projection.

  Args:
    graph: The graph store.
    projection: The table-level projection of the store.
    keys: The table key of each Dataset, from `table_keys`.
    workspaces: The workspaces of the run, for the metadata.
    extracted_at: The extraction time, for the metadata.

  Returns:
    A JSON-serializable dict with `version`, `metadata`, `tables` and `jobs`;
    see the module docstring.
  """
  job_tasks = _job_tasks(graph)
  job_ids = {job_task.job_id for job_task in job_tasks.values()}
  nodes = _nodes(graph, _node_ids(projection, job_tasks.values()))
  names = _Names(
      tables=keys,
      nodes=nodes,
      jobs=_unique_keys(
          {job_id: job_id.rpartition(_JOB_MARK)[2] for job_id in job_ids}
      ),
      tasks=_task_keys(job_tasks.values(), nodes),
  )
  upstream, downstream = _links(projection, keys)
  return {
      "version": VERSION,
      "metadata": _metadata(workspaces, extracted_at),
      "tables": {
          keys[dataset_id]: _table(
              use,
              names,
              projection.aliases.get(dataset_id),
              upstream[dataset_id],
              downstream[dataset_id],
          )
          for dataset_id, use in projection.datasets.items()
      },
      "jobs": _jobs(projection, job_tasks, names),
  }


def dependency_levels_json(
    order: waves.WaveOrder, keys: Mapping[str, str]
) -> dict[str, object]:
  """Returns the `dependency_levels.json` of a dependency-level order.

  Args:
    order: The dependency levels, from `waves.order_waves`.
    keys: The table key of each Dataset, from `table_keys`.

  Returns:
    `version`, `dependency_levels` (each `{dependency_level, tables}`),
    `cycles`, `sequential_groups` and `unreferenced_tables` (each
    `{table, reason}`), by table key, sorted.
  """
  unreferenced = sorted(
      order.unreferenced_tables, key=lambda table: keys[table.dataset_id]
  )
  return {
      "version": DEPENDENCY_LEVELS_VERSION,
      "dependency_levels": [
          {"dependency_level": number, "tables": _keyed(level, keys)}
          for number, level in enumerate(order.waves)
      ],
      "cycles": sorted(_keyed(group, keys) for group in order.cycles),
      "sequential_groups": sorted(
          _keyed(group, keys) for group in order.sequential_groups
      ),
      "unreferenced_tables": [
          {"table": keys[table.dataset_id], "reason": table.reason.value}
          for table in unreferenced
      ],
  }


def _keyed(dataset_ids: Iterable[str], keys: Mapping[str, str]) -> list[str]:
  """Returns the sorted table keys of `dataset_ids`."""
  return sorted(keys[dataset_id] for dataset_id in dataset_ids)


def _unique_keys(short_keys: Mapping[str, str]) -> dict[str, str]:
  """Returns each ID's short key, or the ID itself if the key is shared."""
  counts = collections.Counter(short_keys.values())
  return {
      node_id: key if counts[key] == 1 else node_id
      for node_id, key in short_keys.items()
  }


def _task_keys(
    job_tasks: Iterable[_JobTask], nodes: Mapping[str, _Node]
) -> dict[tuple[str, str], str]:
  """Returns each task's key in its job, or its node ID if another shares it."""
  by_job: collections.defaultdict[str, dict[str, str]] = (
      collections.defaultdict(dict)
  )
  for job_task in job_tasks:
    if job_task.task_id is not None:
      task_id = job_task.task_id
      by_job[job_task.job_id][task_id] = (
          nodes.get(task_id, _NO_NODE).name or task_id.rpartition(_TASK_MARK)[2]
      )
  keys: dict[tuple[str, str], str] = {}
  for job_id, short_keys in by_job.items():
    for task_id, key in _unique_keys(short_keys).items():
      keys[(job_id, task_id)] = key
  return keys


def _dataset_name(dataset_id: str, nodes: Mapping[str, _Node]) -> str:
  """Returns the Dataset node's name, or its ID if it has none."""
  return nodes.get(dataset_id, _NO_NODE).name or dataset_id


def _nodes(
    graph: store.GraphStore, node_ids: Iterable[str]
) -> dict[str, _Node]:
  """Returns the stored nodes among `node_ids`, by ID."""
  wanted = sorted(set(node_ids))
  if not wanted:
    return {}
  rows = graph.connection.execute(_NODES_SQL, [wanted]).fetchall()
  return {
      node_id: _Node(
          workspace_id,
          name,
          json_values.as_mapping(json.loads(attrs) if attrs else None),
      )
      for node_id, workspace_id, name, attrs in rows
  }


def _job_tasks(graph: store.GraphStore) -> dict[str, _JobTask]:
  """Returns the job, task and run unit of each job path, by path ID.

  Job paths are `job → task → unit ...` (`invocation_paths`) or S3's 2-step
  `job → unit` fallback when a runtime row does not match a single task; ADF
  paths end `... → activity → unit`, and the activity is the task.

  Args:
    graph: The graph store.
  """
  job_tasks: dict[str, _JobTask] = {}
  for path_id, job_id, steps, kind in graph.connection.execute(
      _JOB_PATHS_SQL
  ).fetchall():
    task_id = table_projection.entry_task(kind, job_id, steps)
    if task_id is not None:
      index = steps.index(task_id) + 1
      unit_id = steps[index] if index < len(steps) else None
      job_tasks[path_id] = _JobTask(job_id, task_id, unit_id)
    elif len(steps) >= 2 and steps[0] == job_id:
      job_tasks[path_id] = _JobTask(job_id, None, steps[-1])
  return job_tasks


def _node_ids(
    projection: table_projection.Projection, job_tasks: Iterable[_JobTask]
) -> set[str]:
  """Returns the IDs of the nodes that the outputs name."""
  node_ids = set(projection.datasets)
  for group in projection.aliases.values():
    node_ids.update(group.member_ids)
  for use in projection.datasets.values():
    node_ids.update(writer.unit_id for writer in use.writers)
  for job_task in job_tasks:
    node_ids.add(job_task.job_id)
    if job_task.task_id is not None:
      node_ids.add(job_task.task_id)
    if job_task.unit_id is not None:
      node_ids.add(job_task.unit_id)
  return node_ids


def _links(
    projection: table_projection.Projection, keys: Mapping[str, str]
) -> tuple[
    collections.defaultdict[str, list[dict[str, object]]],
    collections.defaultdict[str, list[dict[str, object]]],
]:
  """Returns the upstream and downstream links of each Dataset, sorted."""
  upstream: collections.defaultdict[str, list[dict[str, object]]] = (
      collections.defaultdict(list)
  )
  downstream: collections.defaultdict[str, list[dict[str, object]]] = (
      collections.defaultdict(list)
  )
  edges = sorted(
      projection.edges, key=lambda edge: (keys[edge.src_id], keys[edge.dst_id])
  )
  for edge in edges:
    link = {
        "confidence": CONFIDENCE[edge.level],
        "source": edge.kinds[0].value.upper(),
    }
    upstream[edge.dst_id].append({"table": keys[edge.src_id], **link})
    downstream[edge.src_id].append({"table": keys[edge.dst_id], **link})
  return upstream, downstream


def _table(
    use: table_projection.DatasetUse,
    names: _Names,
    group: dataset_aliases.AliasGroup | None,
    upstream: list[dict[str, object]],
    downstream: list[dict[str, object]],
) -> dict[str, object]:
  """Returns the `tables` entry of a Dataset.

  Args:
    use: How the flows use the Dataset.
    names: The names of the outputs.
    group: The Dataset's alias group, if it has one.
    upstream: The links to the tables it is written from.
    downstream: The links to the tables written from it.
  """
  node = names.node(use.dataset_id)
  catalog, schema, table = _name_parts(
      use.dataset_id, node.name or use.dataset_id
  )
  writers = [
      names.writer(writer)
      for writer in sorted(use.writers, key=_attribution_order)
  ]
  members = () if group is None else group.member_ids
  member_names = _unique_keys({
      member: names.tables.get(member) or names.node(member).name or member
      for member in members
  })
  links = () if group is None else group.links
  return {
      "catalog": catalog,
      "schema": schema,
      "table": table,
      "type": node.text("type"),
      "dataset_id": use.dataset_id,
      "metastore_key": node.text("metastore_key"),
      "referenced": use.referenced,
      "upstream_tables": upstream,
      "downstream_tables": downstream,
      "writer_attribution": writers[0] if writers else None,
      "writers": writers,
      "aliases": sorted(
          member_names[member] for member in members if member != use.dataset_id
      ),
      "alias_links": [
          {
              "from": link.src_id,
              "to": link.dst_id,
              "source": link.source,
              "evidence_id": link.evidence_id,
              "file": link.file,
              "line": link.line,
          }
          for link in links
      ],
  }


def _name_parts(
    dataset_id: str, name: str
) -> tuple[str | None, str | None, str]:
  """Returns the catalog, schema and table of a Dataset name.

  Args:
    dataset_id: The Dataset node ID; a `path:` one is a path.
    name: The Dataset name.

  Returns:
    `hive_metastore` and the parts of a 2-part name, the parts of a 3-part
    name, else no catalog or schema and the whole name (e.g. a path's URI).
    A part with a dot is backquoted in the name; the parts are not.
  """
  if not dataset_id.startswith(_PATH_PREFIX):
    try:
      parts = ids.split_identifier(name)
    except ValueError:
      return None, None, name
    match parts:
      case [schema, table]:
        return _HIVE_METASTORE, schema, table
      case [catalog, schema, table]:
        return catalog, schema, table
  return None, None, name


def _attribution_order(
    writer: table_projection.Writer,
) -> tuple[bool, bool, str, str, str, str]:
  """Sorts referenced writers first, job writers first, then by job and task."""
  return (
      not writer.referenced,
      writer.job_id is None,
      writer.job_id or "",
      writer.task_id or "",
      writer.path_id,
      writer.unit_id,
  )


def _jobs(
    projection: table_projection.Projection,
    job_tasks: Mapping[str, _JobTask],
    names: _Names,
) -> dict[str, object]:
  """Returns the `jobs` section: the tables each job task reads and writes.

  Args:
    projection: The table-level projection.
    job_tasks: The job, task and run unit of each job path, by path ID.
    names: The names of the outputs.
  """
  reads: collections.defaultdict[_JobTask, set[str]] = collections.defaultdict(
      set
  )
  writes: collections.defaultdict[_JobTask, set[str]] = collections.defaultdict(
      set
  )
  for dataset_id, use in projection.datasets.items():
    for _, path_id in use.readers:
      if path_id in job_tasks:
        reads[job_tasks[path_id]].add(names.tables[dataset_id])
    for writer in use.writers:
      if writer.path_id in job_tasks:
        writes[job_tasks[writer.path_id]].add(names.tables[dataset_id])
  task_reads: collections.defaultdict[tuple[str, str], set[str]] = (
      collections.defaultdict(set)
  )
  task_writes: collections.defaultdict[tuple[str, str], set[str]] = (
      collections.defaultdict(set)
  )
  task_notebook: dict[tuple[str, str], str | None] = {}
  for job_task in sorted(
      reads.keys() | writes.keys(),
      key=lambda t: (t.job_id, t.task_id or "", t.unit_id or ""),
  ):
    notebook = names.notebook_path(job_task.unit_id)
    key = (
        names.task_key(job_task.task_id, job_task.job_id)
        if job_task.task_id is not None
        else (notebook or "__runtime__")
    )
    pair = (job_task.job_id, key)
    task_reads[pair].update(reads[job_task])
    task_writes[pair].update(writes[job_task])
    if task_notebook.get(pair) is None:
      task_notebook[pair] = notebook
  tasks: collections.defaultdict[str, dict[str, object]] = (
      collections.defaultdict(dict)
  )
  for job_id, key in sorted(task_notebook):
    tasks[job_id][key] = {
        "notebook_path": task_notebook[(job_id, key)],
        "reads": sorted(task_reads[(job_id, key)]),
        "writes": sorted(task_writes[(job_id, key)]),
    }
  return {
      names.job_key(job_id): {
          "workspace_id": names.workspace_id(job_id),
          "job_name": names.node(job_id).name,
          "tasks": task_entries,
      }
      for job_id, task_entries in tasks.items()
  }


def _metadata(
    workspaces: Sequence[config.WorkspaceConfig],
    extracted_at: datetime.datetime,
) -> dict[str, object]:
  """Returns the `metadata` block: time, workspace host(s), metastore type."""
  hosts = list(dict.fromkeys(_host(workspace.host) for workspace in workspaces))
  timestamp = extracted_at.astimezone(datetime.timezone.utc)
  return {
      "extraction_timestamp": timestamp.strftime("%Y-%m-%dT%H:%M:%SZ"),
      "databricks_workspace": hosts[0] if len(hosts) == 1 else hosts,
      "metastore_type": _HIVE_METASTORE,
  }


def _host(url: str) -> str:
  """Returns the host of a workspace URL; a bare host stays as it is."""
  return urllib.parse.urlsplit(url).netloc or url
