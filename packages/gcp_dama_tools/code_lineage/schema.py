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

"""DuckDB schema of the code-only lineage graph store.

Enum-valued columns (kinds, levels, statuses) are plain `VARCHAR`: the row
types in `model` validate them on construction, so adding an enum member
changes no DDL and needs no store migration.
"""

from . import model

NODE_DDL = """
CREATE TABLE IF NOT EXISTS node (
  id VARCHAR PRIMARY KEY,
  kind VARCHAR NOT NULL,
  workspace_id VARCHAR,
  name VARCHAR,
  attrs JSON NOT NULL,
  content_hash VARCHAR,
  created_stage VARCHAR NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL
)
"""

# A re-run marks the evidence it replaces `stale` instead of deleting it;
# `stage_run_id` is the stage run that last recorded the row.
EVIDENCE_DDL = f"""
CREATE TABLE IF NOT EXISTS evidence (
  evidence_id VARCHAR PRIMARY KEY,
  edge_kind VARCHAR NOT NULL,
  src_id VARCHAR NOT NULL,
  dst_id VARCHAR NOT NULL,
  path_id VARCHAR,
  kind VARCHAR NOT NULL,
  level VARCHAR NOT NULL,
  stage VARCHAR NOT NULL,
  extractor_version VARCHAR NOT NULL,
  file VARCHAR,
  cell INTEGER,
  line INTEGER,
  run_id VARCHAR,
  prompt_version VARCHAR,
  payload JSON NOT NULL,
  status VARCHAR NOT NULL DEFAULT '{model.EvidenceStatus.ACTIVE.value}',
  created_at TIMESTAMPTZ NOT NULL,
  stage_run_id VARCHAR
)
"""

INVOCATION_PATH_DDL = """
CREATE TABLE IF NOT EXISTS invocation_path (
  path_id VARCHAR PRIMARY KEY,
  entry_id VARCHAR NOT NULL,
  steps VARCHAR[] NOT NULL,
  metastore_key VARCHAR
)
"""

# Derived from `evidence` by `GraphStore.derive_edges`; never written directly.
EDGE_DDL = """
CREATE TABLE IF NOT EXISTS edge (
  src_id VARCHAR NOT NULL,
  dst_id VARCHAR NOT NULL,
  kind VARCHAR NOT NULL,
  path_id VARCHAR,
  level VARCHAR NOT NULL,
  evidence_ids VARCHAR[] NOT NULL,
  attrs JSON NOT NULL
)
"""

STAGE_RUN_DDL = """
CREATE TABLE IF NOT EXISTS stage_run (
  run_id VARCHAR PRIMARY KEY,
  stage VARCHAR NOT NULL,
  started_at TIMESTAMPTZ NOT NULL,
  finished_at TIMESTAMPTZ,
  extractor_version VARCHAR NOT NULL,
  counts JSON
)
"""

# Units of work (e.g. CodeUnits) that a stage run has completed, written in the
# same transaction as the unit's nodes and evidence. `stage` repeats the run's
# stage, so units can be filtered by stage directly.
STAGE_UNIT_DDL = """
CREATE TABLE IF NOT EXISTS stage_unit (
  run_id VARCHAR NOT NULL,
  stage VARCHAR NOT NULL,
  unit_id VARCHAR NOT NULL,
  content_hash VARCHAR,
  completed_at TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (run_id, unit_id)
)
"""

# The table graph: derived from the table projection of active evidence and
# rebuilt only by `GraphStore.replace_table_graph`; never written directly.
TABLE_EDGE_DDL = """
CREATE TABLE IF NOT EXISTS table_edge (
  src_id VARCHAR NOT NULL,
  dst_id VARCHAR NOT NULL,
  level VARCHAR NOT NULL,
  kinds VARCHAR[] NOT NULL,
  referenced BOOLEAN NOT NULL,
  flow_count INTEGER NOT NULL,
  PRIMARY KEY (src_id, dst_id)
)
"""

TABLE_EDGE_VIA_DDL = """
CREATE TABLE IF NOT EXISTS table_edge_via (
  src_id VARCHAR NOT NULL,
  dst_id VARCHAR NOT NULL,
  workspace_id VARCHAR,
  entry_kind VARCHAR,
  entry_id VARCHAR,
  job_id VARCHAR,
  task_id VARCHAR,
  unit_id VARCHAR NOT NULL,
  path_id VARCHAR,
  referenced BOOLEAN NOT NULL,
  level VARCHAR NOT NULL,
  kinds VARCHAR[] NOT NULL,
  read_evidence_ids VARCHAR[] NOT NULL,
  write_evidence_ids VARCHAR[] NOT NULL
)
"""

# `reader_count` and `writer_count` count distinct `(unit_id, path_id)` flows
# (referenced and standalone, including self-loop or isolated accesses with no
# `table_edge`), not distinct `CodeUnit`s or upstream/downstream tables.
TABLE_NODE_DDL = """
CREATE TABLE IF NOT EXISTS table_node (
  dataset_id VARCHAR PRIMARY KEY,
  reader_count INTEGER NOT NULL,
  writer_count INTEGER NOT NULL,
  referenced BOOLEAN NOT NULL
)
"""

# All tables, in snapshot order.
TABLES: tuple[str, ...] = (
    "node",
    "evidence",
    "invocation_path",
    "edge",
    "stage_run",
    "stage_unit",
    "table_edge",
    "table_edge_via",
    "table_node",
)

DDL: tuple[str, ...] = (
    NODE_DDL,
    EVIDENCE_DDL,
    INVOCATION_PATH_DDL,
    EDGE_DDL,
    STAGE_RUN_DDL,
    STAGE_UNIT_DDL,
    TABLE_EDGE_DDL,
    TABLE_EDGE_VIA_DDL,
    TABLE_NODE_DDL,
)
