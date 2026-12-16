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

"""Data model of the code-only lineage graph store.

Defines the closed sets of node, edge and evidence kinds, the confidence
levels, the pipeline stage names, and the row types that stages pass to
`store.GraphStore`. The row types validate their enum fields on construction,
so a value outside the model raises `ValueError` before it reaches the
database.
"""

from collections.abc import Mapping
import dataclasses
import datetime
import enum
import types


class NodeKind(enum.StrEnum):
  """Kinds of entities in the lineage graph."""

  WORKSPACE = "workspace"
  JOB = "job"
  TASK = "task"
  ADF_PIPELINE = "adf_pipeline"
  ADF_ACTIVITY = "adf_activity"
  CODE_UNIT = "code_unit"
  TEMPLATE = "template"
  PARAM = "param"
  DATASET = "dataset"
  EXTERNAL_ORCHESTRATOR = "external_orchestrator"


class EdgeKind(enum.StrEnum):
  """Kinds of relations between nodes."""

  TRIGGERS = "TRIGGERS"
  DEPENDS_ON = "DEPENDS_ON"
  RUNS = "RUNS"
  INCLUDES = "INCLUDES"
  CALLS = "CALLS"
  READS_T = "READS_T"
  WRITES_T = "WRITES_T"
  BINDS = "BINDS"
  READS = "READS"
  WRITES = "WRITES"
  DEFINED_ON = "DEFINED_ON"
  LOCATED_AT = "LOCATED_AT"
  DEFINES = "DEFINES"


class EvidenceKind(enum.StrEnum):
  """Sources an evidence record can come from."""

  LITERAL = "literal"
  JOB_DEF = "job_def"
  ADF_DEF = "adf_def"
  RUN_OBSERVED = "run_observed"
  QUERY_HISTORY = "query_history"
  LLM = "llm"
  HUMAN = "human"
  INVENTORY = "inventory"


class Level(enum.StrEnum):
  """Confidence levels, declared from best (A) to worst (U)."""

  A = "A"
  B = "B"
  C = "C"
  D = "D"
  U = "U"

  @property
  def rank(self) -> int:
    """Position of the level in the order A > B > C > D > U, A being 0."""
    return tuple(Level).index(self)


class EvidenceStatus(enum.StrEnum):
  """Lifecycle of an evidence record; stale rows no longer support edges."""

  ACTIVE = "active"
  STALE = "stale"


class StageName(enum.StrEnum):
  """Lineage pipeline stages, declared in run order."""

  S0_SKELETON = "s0_skeleton"
  S1_STATIC_PARSE = "s1_static_parse"
  S2_STATIC_BINDING = "s2_static_binding"
  S3_RUN_EVIDENCE = "s3_run_evidence"
  S4_DATASET_MATCHING = "s4_dataset_matching"
  S5_LLM = "s5_llm"
  S6_QUESTIONNAIRE = "s6_questionnaire"


def _stage_name_aliases() -> Mapping[str, StageName]:
  """Maps each full stage name and its short form (`s0` ... `s6`) to it."""
  aliases: dict[str, StageName] = {}
  for stage in StageName:
    aliases[stage.value] = stage
    aliases[stage.value.partition("_")[0]] = stage
  return types.MappingProxyType(aliases)


_STAGE_NAME_ALIASES: Mapping[str, StageName] = _stage_name_aliases()


def parse_stage_name(text: str) -> StageName:
  """Parses a stage name given in full or short form, in any case.

  Args:
    text: For example `S1`, `s1` or `s1_static_parse`; surrounding whitespace is
      ignored.

  Returns:
    The stage.

  Raises:
    ValueError: If `text` names no stage.
  """
  try:
    return _STAGE_NAME_ALIASES[text.strip().lower()]
  except KeyError:
    valid = ", ".join(StageName)
    raise ValueError(
        f"Unknown stage {text!r}; expected S0..S6 or one of: {valid}"
    ) from None


def _set_frozen(row: object, field_name: str, value: object) -> None:
  """Sets a field on a frozen dataclass instance during `__post_init__`."""
  object.__setattr__(row, field_name, value)


@dataclasses.dataclass(frozen=True, slots=True)
class Node:
  """An entity of the lineage graph, keyed by a stable ID from `ids`.

  Attributes:
    id: Stable node ID, built with the `ids` module.
    kind: Node kind. A string is converted to `NodeKind`.
    created_stage: Stage that first wrote the node. Kept on later upserts.
    workspace_id: Databricks workspace of the node, if any. Kept once set.
    name: Human-readable name, if any.
    attrs: JSON-serializable attributes, merge-patched on upsert. Copied into a
      new dict, and left out of the hash.
    content_hash: Hash of the node's content (e.g. notebook source), if any.
  """

  id: str
  kind: NodeKind
  created_stage: str
  workspace_id: str | None = None
  name: str | None = None
  attrs: Mapping[str, object] = dataclasses.field(
      default_factory=dict, hash=False
  )
  content_hash: str | None = None

  def __post_init__(self) -> None:
    _set_frozen(self, "kind", NodeKind(self.kind))
    _set_frozen(self, "attrs", dict(self.attrs))


@dataclasses.dataclass(frozen=True, slots=True)
class Evidence:
  """One observation supporting an edge between two nodes.

  Attributes:
    edge_kind: Kind of the supported edge. A string is converted to `EdgeKind`.
    src_id: Source node ID.
    dst_id: Destination node ID.
    kind: Where the observation comes from. A string is converted to
      `EvidenceKind`.
    level: Confidence level. A string is converted to `Level`.
    stage: Stage that produced the evidence.
    extractor_version: Version of the extractor that produced the evidence.
    path_id: Invocation path the evidence holds on, or None if it holds on every
      path.
    file: Source file the evidence was found in, if any.
    cell: Notebook cell index, if any.
    line: 1-based line number (in the file for SOURCE notebooks and plain files,
      or within the cell's `source` for `.ipynb` notebooks), if any.
    run_id: Databricks run the evidence was observed in, if any. This is not
      `stage_run.run_id`.
    prompt_version: Prompt version for LLM evidence, if any.
    payload: JSON-serializable details; the winning evidence's payload becomes
      the derived edge's attrs. Copied into a new dict, and left out of the
      hash.
    status: Lifecycle status. A string is converted to `EvidenceStatus`. A
      re-run marks the evidence it replaces stale instead of deleting it.
    evidence_id: Explicit ID, or None to derive it from the content with
      `ids.evidence_id`.
    stage_run_id: The `stage_run.run_id` that recorded the evidence, if known.
      Not part of the evidence's identity.
  """

  edge_kind: EdgeKind
  src_id: str
  dst_id: str
  kind: EvidenceKind
  level: Level
  stage: str
  extractor_version: str
  path_id: str | None = None
  file: str | None = None
  cell: int | None = None
  line: int | None = None
  run_id: str | None = None
  prompt_version: str | None = None
  payload: Mapping[str, object] = dataclasses.field(
      default_factory=dict, hash=False
  )
  status: EvidenceStatus = EvidenceStatus.ACTIVE
  evidence_id: str | None = None
  stage_run_id: str | None = None

  def __post_init__(self) -> None:
    _set_frozen(self, "edge_kind", EdgeKind(self.edge_kind))
    _set_frozen(self, "kind", EvidenceKind(self.kind))
    _set_frozen(self, "level", Level(self.level))
    _set_frozen(self, "status", EvidenceStatus(self.status))
    _set_frozen(self, "payload", dict(self.payload))


@dataclasses.dataclass(frozen=True, slots=True)
class InvocationPath:
  """A chain of nodes from an entry point to the code unit it runs.

  Attributes:
    path_id: Path ID, usually built with `ids.invocation_path_id`.
    entry_id: Node ID of the entry point (job, ADF pipeline, ...).
    steps: Node IDs on the path, in invocation order.
    metastore_key: Metastore the path resolves tables against, if known.
  """

  path_id: str
  entry_id: str
  steps: tuple[str, ...]
  metastore_key: str | None = None

  def __post_init__(self) -> None:
    _set_frozen(self, "steps", tuple(self.steps))


@dataclasses.dataclass(frozen=True, slots=True)
class CompletedUnit:
  """A unit of work that a stage run has completed, e.g. one parsed CodeUnit.

  Attributes:
    unit_id: Stage-defined unit ID, e.g. the node ID of a CodeUnit.
    content_hash: Hash of the unit's content when it was processed, if known;
      later runs compare it to find changed units.
  """

  unit_id: str
  content_hash: str | None = None


@dataclasses.dataclass(frozen=True, slots=True)
class StageRun:
  """One run of a stage, as recorded in the `stage_run` table.

  Attributes:
    run_id: Run ID returned by `GraphStore.start_stage_run`.
    stage: Name of the stage.
    started_at: When the run started.
    finished_at: When the run finished, or None if it has not finished (it is
      still running or it failed).
    extractor_version: Version of the stage's extractor used by the run.
  """

  run_id: str
  stage: str
  started_at: datetime.datetime
  finished_at: datetime.datetime | None
  extractor_version: str
