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

"""Writes the table-level outputs of a lineage stage (design §8).

After each lineage stage, `reporter` takes the stage's `table_projection`
from the pipeline and writes `<output_dir>/reports/<stage>/`:

* `lineage_graph.json`: `lineage_graph.build_lineage_graph`;
* `dependency_levels.json`: `lineage_graph.dependency_levels_json` of
  `waves.order_waves`;
* `graph_roles.json`: `layers.layers_json`, the graph role of each table;
* `migration_groups.json`: `migration_groups.migration_groups_json`;
* `resolution.json`: `coverage.coverage_report`, the resolution report.

Each file is written to a temp file and moved into place, as JSON with sorted
keys, so a failed write keeps the previous file and reruns give the same
bytes.
"""

from collections.abc import Mapping
import json
import os
import pathlib

from . import config
from . import coverage
from . import json_values
from . import layers
from . import lineage_graph
from . import migration_groups
from . import model
from . import pipeline
from . import store
from . import table_projection
from . import waves

REPORTS_DIR_NAME = "reports"
LINEAGE_GRAPH_FILE_NAME = "lineage_graph.json"
DEPENDENCY_LEVELS_FILE_NAME = "dependency_levels.json"
GRAPH_ROLES_FILE_NAME = "graph_roles.json"
MIGRATION_GROUPS_FILE_NAME = "migration_groups.json"
RESOLUTION_FILE_NAME = "resolution.json"


def write_outputs(
    graph: store.GraphStore,
    stage: model.StageName,
    lineage_config: config.LineageConfig,
    *,
    clock: store.Clock = store.utc_now,
    projection: table_projection.Projection | None = None,
) -> pathlib.Path:
  """Writes the outputs of the store after `stage`.

  Args:
    graph: The graph store, with its edges derived.
    stage: The lineage stage just run.
    lineage_config: The pipeline configuration: output directory, workspaces.
    clock: Gives the extraction time of `lineage_graph.json`.
    projection: The store's table projection; projected here if None.

  Returns:
    The path of `resolution.json`.

  Raises:
    OSError: If the report directory or a file cannot be written.
  """
  if projection is None:
    projection = table_projection.project_tables(graph)
  keys = lineage_graph.table_keys(graph, projection.datasets)
  lineage_json = lineage_graph.build_lineage_graph(
      graph,
      projection,
      keys,
      workspaces=lineage_config.workspaces,
      extracted_at=clock(),
  )
  wave_order = waves.order_waves(projection)
  table_layers = layers.classify(projection, keys, wave_order)
  groups = migration_groups.group_tables(
      table_layers,
      keys,
      wave_order,
      writers=_writers(lineage_json),
      job_names=_job_names(lineage_json),
  )
  report_dir = lineage_config.output_dir / REPORTS_DIR_NAME / stage.value
  report_dir.mkdir(parents=True, exist_ok=True)
  _write_json(report_dir / LINEAGE_GRAPH_FILE_NAME, lineage_json)
  _write_json(
      report_dir / DEPENDENCY_LEVELS_FILE_NAME,
      lineage_graph.dependency_levels_json(wave_order, keys),
  )
  _write_json(
      report_dir / GRAPH_ROLES_FILE_NAME,
      layers.layers_json(table_layers, keys, groups.group_of()),
  )
  _write_json(
      report_dir / MIGRATION_GROUPS_FILE_NAME,
      migration_groups.migration_groups_json(groups, keys),
  )
  coverage_path = report_dir / RESOLUTION_FILE_NAME
  _write_json(coverage_path, coverage.coverage_report(graph, stage, projection))
  return coverage_path


def reporter(
    lineage_config: config.LineageConfig,
    *,
    clock: store.Clock = store.utc_now,
) -> pipeline.CoverageReporter:
  """Returns the coverage reporter that runs `write_outputs` after each stage.

  Args:
    lineage_config: The pipeline configuration.
    clock: Gives the extraction time of `lineage_graph.json`.
  """

  def report(
      graph: store.GraphStore,
      stage: model.StageName,
      projection: table_projection.Projection,
  ) -> pathlib.Path:
    return write_outputs(
        graph, stage, lineage_config, clock=clock, projection=projection
    )

  return report


def _writers(
    lineage_json: Mapping[str, object],
) -> dict[str, list[Mapping[str, object]]]:
  """Returns the `writers` of each table of `lineage_graph.json`, by key."""
  return {
      key: [
          json_values.as_mapping(writer)
          for writer in json_values.as_list(
              json_values.as_mapping(table).get("writers")
          )
      ]
      for key, table in json_values.as_mapping(lineage_json["tables"]).items()
  }


def _job_names(lineage_json: Mapping[str, object]) -> dict[str, str | None]:
  """Returns the `job_name` of each job of `lineage_graph.json`, by key."""
  return {
      key: json_values.as_text(json_values.as_mapping(job).get("job_name"))
      for key, job in json_values.as_mapping(lineage_json["jobs"]).items()
  }


def _write_json(path: pathlib.Path, value: object) -> None:
  """Writes `value` to `path` as sorted, indented JSON, atomically."""
  temp_path = path.with_name(f".{path.name}.tmp")
  temp_path.write_text(
      json.dumps(value, sort_keys=True, indent=2) + "\n", encoding="utf-8"
  )
  os.replace(temp_path, path)
