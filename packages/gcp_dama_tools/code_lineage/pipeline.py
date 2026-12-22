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

"""Runs the code-only lineage stages in order against one graph store.

Per stage, `run_pipeline` starts a `stage_run` (or, with `resume=True`,
continues the first unfinished one), calls `Stage.run` with a `StageContext`,
re-derives the edges, projects the tables once and stores the table graph from
that projection, calls the coverage reporter with it, finishes the run with the
table row counts merged with the stage's counts, and writes a Parquet snapshot.
The first stage that fails at any step stops the pipeline; its run stays
unfinished, so a later resume can continue it.
"""

from collections.abc import Callable, Iterable, Mapping, Sequence
import dataclasses
import logging
import pathlib
from typing import Protocol

# Relative imports for standalone package execution.
from . import adf_dump
from . import config as config_lib
from . import model
from . import store as store_lib
from . import table_graph
from . import table_projection

_LOGGER = logging.getLogger(__name__)
_S0 = model.StageName.S0_SKELETON
_S1 = model.StageName.S1_STATIC_PARSE
_STAGES_AFTER_S0 = tuple(stage for stage in model.StageName if stage != _S0)

# Called with the stage's table projection after edge derivation and before the
# stage's run is marked finished, so a failing reporter leaves
# `stage_run.finished_at` NULL.
CoverageReporter = Callable[
    [store_lib.GraphStore, model.StageName, table_projection.Projection],
    pathlib.Path | None,
]


@dataclasses.dataclass(frozen=True)
class IncrementalPlan:
  """Which CodeUnits an S1 run parses; see `plan_incremental`.

  Attributes:
    to_parse: New or changed CodeUnits, and those S1 has no usable record of. On
      a resumed S1 run, units already completed by the interrupted attempt are
      classified as `unchanged` (since `latest_completed_units` includes
      unfinished runs), so iterating over `to_parse` automatically skips them
      without a separate `context.is_completed` check.
    unchanged: CodeUnits S1 already parsed as they are; evidence is kept, unless
      S1 retires one whose results depend on a changed unit.
    deleted: CodeUnits an earlier finished S0 run loaded, the latest not.
  """

  to_parse: tuple[str, ...]
  unchanged: tuple[str, ...]
  deleted: tuple[str, ...]


@dataclasses.dataclass(frozen=True)
class StageContext:
  """What a stage run gets from the runner.

  Attributes:
    store: The graph store; read through it and write with `write_batch`.
    config: The pipeline configuration.
    stage: The stage being run.
    run_id: The `stage_run` ID of this run.
    options: The stage's options from the config; empty if none.
    logger: Logger for this stage.
    completed_unit_ids: Units completed before this attempt of the run (by an
      earlier, interrupted attempt); not updated by `write_batch`.
    incremental: For S1, the CodeUnits to parse; None for other stages.
  """

  store: store_lib.GraphStore
  config: config_lib.LineageConfig
  stage: model.StageName
  run_id: str
  options: Mapping[str, object]
  logger: logging.Logger
  completed_unit_ids: frozenset[str] = frozenset()
  incremental: IncrementalPlan | None = None

  def is_completed(self, unit_id: str) -> bool:
    """Returns whether `unit_id` was completed before this attempt."""
    return unit_id in self.completed_unit_ids

  def write_batch(
      self,
      units: Iterable[model.CompletedUnit],
      *,
      nodes: Iterable[model.Node] = (),
      evidence: Iterable[model.Evidence] = (),
      paths: Iterable[model.InvocationPath] = (),
  ) -> None:
    """Writes rows and marks `units` completed; see `write_unit_batch`."""
    self.store.write_unit_batch(
        self.run_id, units, nodes=nodes, evidence=evidence, paths=paths
    )


class Stage(Protocol):
  """A lineage stage that `run_pipeline` can run.

  For incremental runs, S0 must record every CodeUnit it loads, and S1 every
  CodeUnit it parses, as `CompletedUnit(<CodeUnit node ID>, <content hash>)`
  through `context.write_batch`. S1 parses `context.incremental.to_parse`, plus
  any unchanged unit whose results depend on a changed one, after
  `retire_s1_units`.
  """

  @property
  def name(self) -> model.StageName:
    """The stage this object implements; must match its registry key."""

  @property
  def extractor_version(self) -> str:
    """Version recorded in `stage_run`; bump it when the output changes."""

  def run(self, context: StageContext) -> Mapping[str, int] | None:
    """Runs the stage, writing its output with `context.write_batch`.

    Args:
      context: The run's store, config, options and progress.

    Returns:
      Extra counts to record with the run (not table names), or None.
    """


@dataclasses.dataclass(frozen=True)
class StageOutcome:
  """The result of one finished stage run.

  Attributes:
    stage: The stage.
    run_id: Its `stage_run` ID.
    counts: Counts recorded with the run: table row counts and stage counts.
    snapshot_dir: Directory of the Parquet snapshot written after the stage.
    coverage_path: Coverage report returned by the reporter, if any.
    resumed: Whether the run continued an earlier, unfinished attempt.
  """

  stage: model.StageName
  run_id: str
  counts: Mapping[str, int]
  snapshot_dir: pathlib.Path
  coverage_path: pathlib.Path | None = None
  resumed: bool = False


@dataclasses.dataclass(frozen=True)
class PipelineSummary:
  """The result of `run_pipeline`.

  Attributes:
    outcomes: Finished stages, in run order.
    failed_stage: The stage that raised, or None if every stage finished.
    error: The exception the failed stage raised, or None.
  """

  outcomes: tuple[StageOutcome, ...]
  failed_stage: model.StageName | None = None
  error: Exception | None = None


def select_stages(
    registered: Iterable[model.StageName],
    *,
    only: model.StageName | None = None,
    start: model.StageName | None = None,
) -> list[model.StageName]:
  """Returns the stages to run, in run order.

  Args:
    registered: Stages that have an implementation.
    only: Run just this stage.
    start: Run this stage and every later registered stage.

  Returns:
    `[only]` if `only` is given; otherwise the registered stages from `start`
    (or from S0) on. Unregistered stages in that range are logged as skipped.

  Raises:
    ValueError: If both are given, or the given stage is not registered.
  """
  if only is not None and start is not None:
    raise ValueError("Select either one stage or a first stage, not both")
  registered_stages = frozenset(registered)
  chosen = only if only is not None else start
  if chosen is not None and chosen not in registered_stages:
    raise ValueError(f"Stage {chosen.value} has no implementation")
  if only is not None:
    return [only]
  order: list[model.StageName] = list(model.StageName)
  first = 0 if start is None else order.index(start)
  selected: list[model.StageName] = []
  for stage in order[first:]:
    if stage in registered_stages:
      selected.append(stage)
    else:
      _LOGGER.info("Skipping stage %s: no implementation", stage.value)
  return selected


def _resume_point(
    graph: store_lib.GraphStore,
    stages: Mapping[model.StageName, Stage],
    selected: Sequence[model.StageName],
) -> tuple[list[model.StageName], str | None] | None:
  """Finds where a resumed pipeline continues.

  Args:
    graph: The graph store.
    stages: Stage implementations, keyed by the stage they implement.
    selected: The selected stages, in run order.

  Returns:
    The stages from the first one whose latest run is unfinished on, and that
    run's ID (or None to start a new run if `extractor_version` changed); None
    if no selected stage's latest run is unfinished.
  """
  for index, name in enumerate(selected):
    latest = graph.latest_stage_run(name)
    if latest is not None and latest.finished_at is None:
      same_version = latest.extractor_version == stages[name].extractor_version
      return list(selected[index:]), latest.run_id if same_version else None
  return None


def _open_stage_run(
    graph: store_lib.GraphStore, stage: Stage, resume_run_id: str | None
) -> tuple[str, frozenset[str]]:
  """Starts a new run of `stage`, or reopens run `resume_run_id`.

  Args:
    graph: The graph store.
    stage: The stage to run.
    resume_run_id: Unfinished run to continue, or None to start a new run.

  Returns:
    The run ID and the units the run has already completed.
  """
  if resume_run_id is None:
    run_id = graph.start_stage_run(stage.name, stage.extractor_version)
    return run_id, frozenset()
  completed = frozenset(graph.completed_units(resume_run_id))
  _LOGGER.info(
      "Resuming stage %s run %s: %d units done",
      stage.name.value,
      resume_run_id,
      len(completed),
  )
  return resume_run_id, completed


def plan_incremental(
    graph: store_lib.GraphStore, extractor_version: str
) -> IncrementalPlan:
  """Plans which CodeUnits an S1 run with `extractor_version` must parse.

  Current CodeUnits: the `code_unit` nodes that the latest finished S0 run
  completed (all of them if no S0 run finished). Unchanged: S1 last completed
  it with the same non-None content hash and extractor version, and none of
  its S1 evidence pointing at a CodeUnit to parse (e.g. a restored one) is
  stale. Deleted: an earlier finished S0 run completed it, the latest not.

  Args:
    graph: The graph store.
    extractor_version: The S1 stage's extractor version.

  Returns:
    The plan; each tuple is sorted.
  """
  code_units = graph.content_hashes(model.NodeKind.CODE_UNIT)
  s0_run = graph.latest_stage_run(_S0, finished_only=True)
  loaded = graph.completed_units(s0_run.run_id) if s0_run else code_units
  current = {unit: loaded[unit] for unit in loaded.keys() & code_units.keys()}
  s0_history = graph.latest_completed_units(_S0, finished_only=True)
  ever_loaded = s0_history.keys() & code_units.keys()
  previous = graph.latest_completed_units(_S1)
  unchanged = {
      unit_id
      for unit_id, content_hash in current.items()
      if content_hash is not None
      and previous.get(unit_id) == (content_hash, extractor_version)
  }
  unchanged -= graph.stale_evidence_sources(_S1, current.keys() - unchanged)
  return IncrementalPlan(
      to_parse=tuple(sorted(current.keys() - unchanged)),
      unchanged=tuple(sorted(unchanged)),
      deleted=tuple(sorted(ever_loaded - current.keys())),
  )


def retire_s1_units(
    graph: store_lib.GraphStore, unit_ids: Sequence[str]
) -> int:
  """Forgets S1's completions of `unit_ids` and retires their S1+ evidence.

  Also removes the units' stored S1 Template and Param nodes (`<id>#<suffix>`),
  so editing a unit does not leave orphaned nodes behind.

  Args:
    graph: The graph store.
    unit_ids: The CodeUnits S1 parses again.

  Returns:
    The number of evidence rows marked stale.
  """
  graph.forget_completed_units(_S1, unit_ids)
  graph.delete_child_nodes(unit_ids)
  return graph.mark_evidence_stale(
      unit_ids, stages=_STAGES_AFTER_S0, match_dst=False
  )


def _prepare_incremental_s1(
    graph: store_lib.GraphStore, stage: Stage
) -> IncrementalPlan:
  """Plans an S1 run and retires the results of deleted and to-parse code.

  Deleted CodeUnits lose all non-human evidence of all stages, to-parse ones
  the S1 to S6 evidence they own. S1 first forgets its completions of both, so
  they are parsed again when they reappear, even if S1 fails before them.

  Args:
    graph: The graph store.
    stage: The S1 stage.

  Returns:
    The plan for the S1 run.
  """
  plan = plan_incremental(graph, stage.extractor_version)
  graph.forget_completed_units(_S1, plan.deleted)
  graph.delete_child_nodes(plan.deleted)
  stale_count = retire_s1_units(graph, plan.to_parse)
  stale_count += graph.mark_evidence_stale(plan.deleted)
  _LOGGER.info(
      "S1 plan: %d to parse, %d unchanged, %d deleted; %d evidence rows stale",
      len(plan.to_parse),
      len(plan.unchanged),
      len(plan.deleted),
      stale_count,
  )
  return plan


def _run_stage(
    graph: store_lib.GraphStore,
    lineage_config: config_lib.LineageConfig,
    stage: Stage,
    coverage_reporter: CoverageReporter | None,
    resume_run_id: str | None,
) -> StageOutcome:
  """Runs `stage` as a new or resumed `stage_run`; see `run_pipeline`."""
  name = stage.name
  run_id, completed = _open_stage_run(graph, stage, resume_run_id)
  incremental = _prepare_incremental_s1(graph, stage) if name == _S1 else None
  if incremental is not None:  # Planning forgot these units' completions.
    completed -= frozenset(incremental.to_parse)
  context = StageContext(
      store=graph,
      config=lineage_config,
      stage=name,
      run_id=run_id,
      options=lineage_config.options_for(name),
      logger=_LOGGER.getChild(name.value),
      completed_unit_ids=completed,
      incremental=incremental,
  )
  stage_counts = stage.run(context) or {}
  graph.derive_edges()
  projection = table_projection.project_tables(graph)
  table_graph.store_projection(graph, projection)
  table_counts = graph.table_row_counts()
  if reused := sorted(table_counts.keys() & stage_counts.keys()):
    raise ValueError(f"Stage counts reuse table names: {reused}")
  counts = table_counts | dict(stage_counts)
  coverage_path = (
      coverage_reporter(graph, name, projection) if coverage_reporter else None
  )
  # After the reporter, so a failed report leaves the run unfinished; before
  # the snapshot, so `stage_run.parquet` records `finished_at` and `counts`.
  graph.finish_stage_run(run_id, counts)
  snapshot_dir = graph.snapshot(name)
  _LOGGER.info("Stage %s finished: %s", name.value, counts)
  return StageOutcome(
      stage=name,
      run_id=run_id,
      counts=counts,
      snapshot_dir=snapshot_dir,
      coverage_path=coverage_path,
      resumed=resume_run_id is not None,
  )


def run_pipeline(
    lineage_config: config_lib.LineageConfig,
    stages: Mapping[model.StageName, Stage],
    *,
    only: model.StageName | None = None,
    start: model.StageName | None = None,
    resume: bool = False,
    coverage_reporter: CoverageReporter | None = None,
    clock: store_lib.Clock = store_lib.utc_now,
) -> PipelineSummary:
  """Runs the selected stages in order against `lineage_config.db_path`.

  With `resume`, the first selected stage whose latest run is unfinished
  continues that run (same run ID) and gets the units the run already completed,
  or starts a new run of that stage if its `extractor_version` changed; stages
  before it are skipped and the later ones run as new runs. If no selected stage
  has an unfinished run, nothing runs. Without `resume`, every selected stage
  gets a new run. While the store holds rows that an older ADF dump reader
  wrote (`store.has_older_adf_rows`), which S0 purges, a resume that
  would skip S0 instead runs every selected stage as a new run, S0 first, so
  the stages after S0 rebuild what the purge deleted.

  Args:
    lineage_config: The pipeline configuration.
    stages: Stage implementations, keyed by the stage they implement.
    only: Run just this stage; if None, run registered stages from `start` on.
    start: Run this stage and every later registered stage; None means S0.
    resume: Continue the first unfinished run instead of starting over.
    coverage_reporter: Called after each stage; returns a report path or None.
    clock: Clock for the store's timestamps.

  Returns:
    The finished stages, and the failed stage and its error if one failed.

  Raises:
    ValueError: If a stage's key is not its name, the selection is invalid, the
      store at `db_path` has an incompatible schema, or it holds rows of an
      older ADF dump reader and S0 is not selected.
  """
  if mismatched := {k: s.name for k, s in stages.items() if s.name != k}:
    names = ", ".join(f"{key} holds {name}" for key, name in mismatched.items())
    raise ValueError(f"Stages registered under other names: {names}")
  selected = select_stages(stages, only=only, start=start)
  lineage_config.output_dir.mkdir(parents=True, exist_ok=True)
  outcomes: list[StageOutcome] = []
  with store_lib.GraphStore(
      lineage_config.db_path, lineage_config.snapshot_root, clock=clock
  ) as graph:
    resume_run_id: str | None = None
    run = selected
    if resume:
      if (resume_point := _resume_point(graph, stages, selected)) is None:
        _LOGGER.info("Nothing to resume")
        return PipelineSummary(())
      run, resume_run_id = resume_point
    if run[:1] != [_S0] and store_lib.has_older_adf_rows(
        graph.connection, adf_dump.READER_VERSION
    ):
      if _S0 not in selected:
        raise ValueError(
            "The store holds rows of an older ADF dump reader, which only"
            f" {_S0.value} purges: run all stages first"
        )
      _LOGGER.warning(
          "Running every selected stage as a new run, %s first: it purges"
          " rows of an older ADF dump reader",
          _S0.value,
      )
      # `selected` starts with S0, then every later selected stage.
      run, resume_run_id = selected, None
    for index, name in enumerate(run):
      try:
        outcomes.append(
            _run_stage(
                graph,
                lineage_config,
                stages[name],
                coverage_reporter,
                resume_run_id if index == 0 else None,
            )
        )
      # An isolation point: stages are plug-ins, and any failure stops the
      # pipeline and is reported in the summary.
      except Exception as e:  # pylint: disable=broad-exception-caught
        _LOGGER.exception("Stage %s failed", name.value)
        return PipelineSummary(tuple(outcomes), failed_stage=name, error=e)
  return PipelineSummary(tuple(outcomes))
