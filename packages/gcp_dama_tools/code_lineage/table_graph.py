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

"""Stores the table graph of a projection (design §8).

`store_projection` turns a `table_projection.Projection` into the rows of the
derived `table_edge`, `table_edge_via` and `table_node` tables and rebuilds
them with `GraphStore.replace_table_graph`. A flow without a stored path (path
ID `''`) gets a NULL `path_id`.
"""

import pyarrow as pa

from . import store
from . import table_projection

_STRING = pa.string()
_STRINGS = pa.list_(_STRING)
_EDGE_SCHEMA = pa.schema([
    ("src_id", _STRING),
    ("dst_id", _STRING),
    ("level", _STRING),
    ("kinds", _STRINGS),
    ("referenced", pa.bool_()),
    ("flow_count", pa.int32()),
])
_VIA_SCHEMA = pa.schema([
    ("src_id", _STRING),
    ("dst_id", _STRING),
    ("entry_id", _STRING),
    ("job_id", _STRING),
    ("task_id", _STRING),
    ("unit_id", _STRING),
    ("path_id", _STRING),
    ("referenced", pa.bool_()),
    ("level", _STRING),
    ("kinds", _STRINGS),
    ("read_evidence_ids", _STRINGS),
    ("write_evidence_ids", _STRINGS),
])
_NODE_SCHEMA = pa.schema([
    ("dataset_id", _STRING),
    ("reader_count", pa.int32()),
    ("writer_count", pa.int32()),
    ("referenced", pa.bool_()),
])


def store_projection(
    graph: store.GraphStore, projection: table_projection.Projection
) -> dict[str, int]:
  """Rebuilds the table graph of `graph` from `projection`.

  Args:
    graph: The graph store.
    projection: The table projection of the store's active evidence.

  Returns:
    The number of rows written, keyed by table name.
  """
  edges = projection.edges
  vias: list[tuple[table_projection.TableEdge, table_projection.EdgeVia]] = []
  for edge in edges:
    vias.extend((edge, via) for via in edge.vias)
  datasets = list(projection.datasets.values())
  edge_rows = pa.Table.from_pydict(
      {
          "src_id": [edge.src_id for edge in edges],
          "dst_id": [edge.dst_id for edge in edges],
          "level": [edge.level.value for edge in edges],
          "kinds": [[kind.value for kind in edge.kinds] for edge in edges],
          "referenced": [edge.referenced for edge in edges],
          "flow_count": [len(edge.flows) for edge in edges],
      },
      schema=_EDGE_SCHEMA,
  )
  via_rows = pa.Table.from_pydict(
      {
          "src_id": [edge.src_id for edge, _ in vias],
          "dst_id": [edge.dst_id for edge, _ in vias],
          "entry_id": [via.writer.entry_id for _, via in vias],
          "job_id": [via.writer.job_id for _, via in vias],
          "task_id": [via.writer.task_id for _, via in vias],
          "unit_id": [via.writer.unit_id for _, via in vias],
          "path_id": [via.writer.path_id or None for _, via in vias],
          "referenced": [via.writer.referenced for _, via in vias],
          "level": [via.level.value for _, via in vias],
          "kinds": [[kind.value for kind in via.kinds] for _, via in vias],
          "read_evidence_ids": [list(via.read_evidence_ids) for _, via in vias],
          "write_evidence_ids": [
              list(via.write_evidence_ids) for _, via in vias
          ],
      },
      schema=_VIA_SCHEMA,
  )
  node_rows = pa.Table.from_pydict(
      {
          "dataset_id": [use.dataset_id for use in datasets],
          "reader_count": [len(use.readers) for use in datasets],
          "writer_count": [len(use.writers) for use in datasets],
          "referenced": [use.referenced for use in datasets],
      },
      schema=_NODE_SCHEMA,
  )
  return graph.replace_table_graph(
      edges=edge_rows, vias=via_rows, nodes=node_rows
  )
