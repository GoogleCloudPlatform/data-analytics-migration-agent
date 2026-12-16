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

"""DLT pipeline and DBSQL saved query code units for the S0 skeleton.

`pipeline_graph` turns a DLT pipeline spec into a `code_unit` node with its
metastore key and `INCLUDES` evidence to the notebooks and files it runs.
`query_unit` mirrors the SQL text of a saved query to the local code mirror,
so that S1 parses it like any other code unit (design §5.1, §5.2).
"""

from collections.abc import Mapping, Sequence
import dataclasses
import pathlib
import posixpath

from . import code_mirror
from . import ids
from . import json_values
from . import metastore_key
from . import model
from . import workspace_api

_STAGE = model.StageName.S0_SKELETON
_QUERIES_DIR = "queries"
_QUERY_SUFFIX = ".sql"
_CONFIGURATION_LOCATION = "configuration"
# Configuration keys of the Hive metastore connection (URL, user, password),
# which can hold credentials and so are not stored on the node.
METASTORE_CONNECTION_PREFIX = "spark.hadoop.javax.jdo.option."
# DLT cluster labels whose `spark_conf` applies to the pipeline's code, in
# precedence order (the `maintenance` cluster runs no user code).
_CLUSTER_LABELS = ("default", "updates")
_DEFAULT_LABEL = "default"
# Library types that name one notebook or file of the workspace.
_CODE_LIBRARY_TYPES = ("notebook", "file")
# Unity Catalog volume paths are cloud storage, not workspace code (as in
# `job_graph`).
_VOLUMES_PREFIX = "/Volumes/"
# Extensions (or extensionless notebooks) that DLT `glob.include` can execute.
PIPELINE_SOURCE_EXTENSIONS = frozenset({"", ".py", ".sql", ".ipynb", ".scala"})
# Fields of a query parameter's `*_value` object that hold its default.
_PARAMETER_DEFAULT_FIELDS = (
    "value",
    "values",
    "date_value",
    "dynamic_date_value",
    "date_range_value",
    "dynamic_date_range_value",
)
_EMPTY_QUERY_ERROR = "Query has no query_text"


@dataclasses.dataclass(frozen=True)
class PipelineGraph:
  """The S0 rows of one DLT pipeline.

  Attributes:
    node: The pipeline's `code_unit` node.
    evidence: `INCLUDES` evidence to each notebook or file library.
    key: The pipeline's metastore key, which its tasks take.
    unmatched_globs: Wildcard `glob.include` patterns that matched no code unit.
  """

  node: model.Node
  evidence: tuple[model.Evidence, ...]
  key: metastore_key.MetastoreKey
  unmatched_globs: tuple[str, ...] = ()


@dataclasses.dataclass(frozen=True)
class _MirroredQuery:
  """Where a query's SQL was mirrored, or why it was not."""

  relpath: pathlib.PurePosixPath | None
  content_hash: str | None
  error: str | None


def pipeline_graph(
    workspace_id: str,
    spec: Mapping[str, object],
    *,
    script_texts: Mapping[str, str],
    extractor_version: str,
    workspace_code_paths: Sequence[str] = (),
    pre_filtered_code_paths: bool = False,
) -> PipelineGraph:
  """Returns the code unit, `INCLUDES` evidence and key of a DLT pipeline.

  The key comes from the pipeline `configuration` (lowest), then the
  `spark_conf` of the `default` and then the `updates` cluster, then the
  clusters' init scripts; global init scripts do not apply to DLT. A
  serverless pipeline gets `builtin:<ws>`. The stored `configuration` leaves
  out the Hive metastore connection settings (`javax.jdo.option.*`: URL, user,
  password), which can hold credentials. Libraries are stored as written;
  notebook, file and `glob.include` libraries with an absolute workspace path
  (not under `/Volumes/`) get `INCLUDES` evidence.

  Args:
    workspace_id: The workspace of the pipeline.
    spec: The `spec` of a `pipelines/get` payload, with `id`.
    script_texts: The readable cluster init scripts, by
      `metastore_key.InitScriptRef.location`.
    extractor_version: The extractor version of the evidence.
    workspace_code_paths: Exported workspace code unit paths for expanding
      `glob.include` libraries.
    pre_filtered_code_paths: Whether `workspace_code_paths` is already
      normalized, filtered to DLT source/notebook units, and sorted.

  Raises:
    ValueError: If the spec has no usable `id`.
  """
  pipeline_id = json_values.as_text(spec.get("id"))
  if pipeline_id is None:
    raise ValueError(f"Pipeline spec has no usable id: {spec.get('id')!r}")
  node_id = ids.dlt_pipeline(workspace_id, pipeline_id)
  configuration = json_values.as_mapping(spec.get("configuration"))
  libraries = [
      dict(json_values.as_mapping(library))
      for library in json_values.as_list(spec.get("libraries"))
  ]
  key = _pipeline_key(workspace_id, spec, configuration, script_texts)
  node = _pipeline_node(
      workspace_id, node_id, spec, configuration, libraries, key
  )
  evidence, unmatched_globs = _includes_evidence(
      workspace_id,
      node_id,
      libraries,
      extractor_version,
      workspace_code_paths,
      pre_filtered_code_paths=pre_filtered_code_paths,
  )
  return PipelineGraph(node, evidence, key, unmatched_globs)


def query_unit(
    workspace_id: str, query: Mapping[str, object], output_dir: pathlib.Path
) -> model.Node:
  """Mirrors a saved query's SQL and returns its `code_unit` node.

  The SQL text goes to `code/<ws>/queries/<id>.sql` (the ID sanitized as a
  path component), and its SHA-256 is the node's `content_hash`. A query
  without text, or whose mirror cannot be written, gives a node with
  `export_status: failed` and no hash.

  Args:
    workspace_id: The workspace of the query.
    query: A `sql/queries/{id}` payload.
    output_dir: The loader's output directory.

  Returns:
    The query's `code_unit` node.

  Raises:
    ValueError: If the query has no usable `id`.
  """
  query_id = json_values.as_text(query.get("id"))
  if query_id is None:
    raise ValueError(f"Query has no usable id: {query.get('id')!r}")
  mirrored = _mirror_query(
      workspace_id, query_id, query.get("query_text"), output_dir
  )
  display_name = json_values.as_text(query.get("display_name"))
  return model.Node(
      id=ids.query(workspace_id, query_id),
      kind=model.NodeKind.CODE_UNIT,
      created_stage=_STAGE,
      workspace_id=workspace_id,
      name=display_name,
      attrs={
          "source": "query",
          "language": "SQL",
          "display_name": display_name,
          "parent_path": json_values.as_text(query.get("parent_path")),
          "warehouse_id": json_values.as_text(query.get("warehouse_id")),
          "catalog": json_values.as_text(query.get("catalog")),
          "schema": json_values.as_text(query.get("schema")),
          "parameters": _query_parameters(query),
          "local_path": (
              mirrored.relpath.as_posix()
              if mirrored.relpath is not None
              else None
          ),
          "export_status": (
              code_mirror.ExportStatus.FAILED
              if mirrored.error is not None
              else code_mirror.ExportStatus.EXPORTED
          ),
          "export_error": mirrored.error,
      },
      content_hash=mirrored.content_hash,
  )


def _pipeline_node(
    workspace_id: str,
    node_id: str,
    spec: Mapping[str, object],
    configuration: Mapping[str, object],
    libraries: Sequence[Mapping[str, object]],
    key: metastore_key.MetastoreKey,
) -> model.Node:
  """Returns the `code_unit` node of a pipeline; see `pipeline_graph`."""
  name = json_values.as_text(spec.get("name"))
  return model.Node(
      id=node_id,
      kind=model.NodeKind.CODE_UNIT,
      created_stage=_STAGE,
      workspace_id=workspace_id,
      name=name,
      attrs={
          "source": "pipeline",
          "name": name,
          "target": json_values.as_text(spec.get("target")),
          "schema": json_values.as_text(spec.get("schema")),
          "catalog": json_values.as_text(spec.get("catalog")),
          "serverless": json_values.is_true(spec.get("serverless")),
          "configuration": {
              conf_key: value
              for conf_key, value in configuration.items()
              if not conf_key.startswith(METASTORE_CONNECTION_PREFIX)
          },
          "libraries": list(libraries),
          "metastore_key": key.key,
          "metastore_key_source": key.source_attrs("pipeline"),
      },
  )


def _includes_evidence(
    workspace_id: str,
    node_id: str,
    libraries: Sequence[Mapping[str, object]],
    extractor_version: str,
    workspace_code_paths: Sequence[str] = (),
    *,
    pre_filtered_code_paths: bool = False,
) -> tuple[tuple[model.Evidence, ...], tuple[str, ...]]:
  """Returns the pipeline's `INCLUDES` evidence and unmatched globs."""
  code_units, unmatched_globs = _library_code_units(
      workspace_id,
      libraries,
      workspace_code_paths,
      pre_filtered_code_paths=pre_filtered_code_paths,
  )
  evidence = tuple(
      model.Evidence(
          edge_kind=model.EdgeKind.INCLUDES,
          src_id=node_id,
          dst_id=code_unit_id,
          kind=model.EvidenceKind.JOB_DEF,
          level=model.Level.A,
          stage=_STAGE,
          extractor_version=extractor_version,
          payload=payload,
      )
      for payload, code_unit_id in code_units
  )
  return evidence, unmatched_globs


def _pipeline_key(
    workspace_id: str,
    spec: Mapping[str, object],
    configuration: Mapping[str, object],
    script_texts: Mapping[str, str],
) -> metastore_key.MetastoreKey:
  """Returns the metastore key of a pipeline; see `pipeline_graph`."""
  settings = _metastore_settings(
      configuration,
      metastore_key.SettingKind.PIPELINE_CONFIGURATION,
      _CONFIGURATION_LOCATION,
  )
  flags: set[str] = set()
  clusters = _clusters_by_label(spec)
  for label in _CLUSTER_LABELS:
    cluster = clusters.get(label, {})
    settings += _metastore_settings(
        json_values.as_mapping(cluster.get("spark_conf")),
        metastore_key.SettingKind.PIPELINE_CLUSTER,
        f"cluster:{label}",
    )
    # Only the init scripts: the cluster's `spark_conf` is read above as
    # `pipeline_cluster` settings, and global init scripts do not run on DLT.
    script_settings, script_flags = metastore_key.cluster_settings(
        {"init_scripts": cluster.get("init_scripts")},
        global_scripts=(),
        script_texts=script_texts,
    )
    settings += script_settings
    flags.update(script_flags)
  return metastore_key.resolve(
      workspace_id,
      settings,
      serverless=json_values.is_true(spec.get("serverless")),
      flags=flags,
  )


def _metastore_settings(
    conf: Mapping[str, object],
    kind: metastore_key.SettingKind,
    location: str,
) -> list[metastore_key.Setting]:
  """Returns the metastore settings among Spark conf key/value pairs.

  Reads `conf` the same way `metastore_key.cluster_settings` reads a cluster's
  `spark_conf`; keep the two in sync.

  Args:
    conf: The Spark conf key/value pairs.
    kind: The kind of the settings.
    location: Where the settings come from.
  """
  return [
      metastore_key.Setting(conf_key, str(value), kind, location)
      for conf_key, value in conf.items()
      if conf_key in metastore_key.METASTORE_CONF_KEYS
  ]


def _clusters_by_label(
    spec: Mapping[str, object],
) -> dict[str, Mapping[str, object]]:
  """Returns a pipeline's clusters by label; no label means `default`."""
  clusters: dict[str, Mapping[str, object]] = {}
  for cluster in map(
      json_values.as_mapping, json_values.as_list(spec.get("clusters"))
  ):
    label = json_values.as_text(cluster.get("label")) or _DEFAULT_LABEL
    clusters[label] = cluster
  return clusters


def is_pipeline_source_path(
    path: str, *, object_type: str | None = None
) -> bool:
  """Returns whether `path` is a DLT pipeline code or notebook path."""
  if object_type == "NOTEBOOK":
    return True
  return posixpath.splitext(path)[1].lower() in PIPELINE_SOURCE_EXTENSIONS


def _prepare_code_paths(raw_paths: Sequence[str]) -> list[str]:
  """Returns normalized, source-filtered, sorted workspace paths."""
  cleaned: set[str] = set()
  for raw in raw_paths:
    if raw.startswith("/") and not raw.startswith(_VOLUMES_PREFIX):
      normalized = ids.normalize_workspace_path(raw)
      if is_pipeline_source_path(normalized):
        cleaned.add(normalized)
  return sorted(cleaned)


def _glob_library_code_units(
    workspace_id: str,
    include: str,
    sorted_code_paths: Sequence[str],
) -> tuple[list[tuple[dict[str, object], str]], str | None]:
  """Returns `(code_units, unmatched_glob)` for one `glob.include` entry."""
  normalized_include = ids.normalize_workspace_path(include)
  payload: dict[str, object] = {
      "library_type": "glob",
      "include": normalized_include,
  }
  if not workspace_api.has_glob_magic(normalized_include):
    return [(payload, ids.code_unit(workspace_id, normalized_include))], None
  matched = workspace_api.matching_glob_paths(
      sorted_code_paths, normalized_include
  )
  if not matched:
    return [], normalized_include
  return [
      (payload, ids.code_unit(workspace_id, path)) for path in matched
  ], None


def _library_code_units(
    workspace_id: str,
    libraries: Sequence[Mapping[str, object]],
    workspace_code_paths: Sequence[str] = (),
    *,
    pre_filtered_code_paths: bool = False,
) -> tuple[list[tuple[dict[str, object], str]], tuple[str, ...]]:
  """Returns code unit targets and unmatched globs of `libraries`."""
  sorted_paths: Sequence[str] | None = (
      workspace_code_paths if pre_filtered_code_paths else None
  )
  code_units: list[tuple[dict[str, object], str]] = []
  unmatched_globs: list[str] = []
  for library in libraries:
    for library_type in _CODE_LIBRARY_TYPES:
      path = json_values.as_text(
          json_values.as_mapping(library.get(library_type)).get("path")
      )
      if (
          path is not None
          and path.startswith("/")
          and not path.startswith(_VOLUMES_PREFIX)
      ):
        code_units.append((
            {"library_type": library_type},
            ids.code_unit(workspace_id, ids.normalize_workspace_path(path)),
        ))
    include = json_values.as_text(
        json_values.as_mapping(library.get("glob")).get("include")
    )
    if (
        include is not None
        and include.startswith("/")
        and not include.startswith(_VOLUMES_PREFIX)
    ):
      if sorted_paths is None:
        sorted_paths = _prepare_code_paths(workspace_code_paths)
      matched_units, unmatched = _glob_library_code_units(
          workspace_id, include, sorted_paths
      )
      code_units.extend(matched_units)
      if unmatched is not None:
        unmatched_globs.append(unmatched)
  return code_units, tuple(unmatched_globs)


def _mirror_query(
    workspace_id: str,
    query_id: str,
    query_text: object,
    output_dir: pathlib.Path,
) -> _MirroredQuery:
  """Writes a query's SQL to its mirror file.

  Args:
    workspace_id: The workspace of the query.
    query_id: The query's ID.
    query_text: The query's `query_text` field.
    output_dir: The loader's output directory.

  Returns:
    The mirror file and its hash, or the error that prevented writing it (a
    failure is returned, not raised).
  """
  if not isinstance(query_text, str) or not query_text.strip():
    return _MirroredQuery(None, None, _EMPTY_QUERY_ERROR)
  try:
    sql = query_text.encode("utf-8")
    relpath = code_mirror.workspace_dir(workspace_id).joinpath(
        _QUERIES_DIR,
        code_mirror.sanitize_component(f"{query_id}{_QUERY_SUFFIX}"),
    )
    code_mirror.write_mirror_file(output_dir, relpath, sql)
  except (ValueError, OSError) as write_error:
    return _MirroredQuery(
        None, None, f"Cannot mirror query {query_id}: {write_error}"
    )
  return _MirroredQuery(relpath, code_mirror.hash_content(sql), None)


def _query_parameters(query: Mapping[str, object]) -> dict[str, object]:
  """Returns a query's parameters, name → default value as written."""
  parameters: dict[str, object] = {}
  for parameter in map(
      json_values.as_mapping, json_values.as_list(query.get("parameters"))
  ):
    name = json_values.as_text(parameter.get("name"))
    if name is None:
      continue
    value_settings: Mapping[str, object] = next(
        (
            value
            for field, value in parameter.items()
            if field.endswith("_value") and isinstance(value, Mapping)
        ),
        {},
    )
    parameters[name] = next(
        (
            value_settings[field]
            for field in _PARAMETER_DEFAULT_FIELDS
            if field in value_settings
        ),
        None,
    )
  return parameters
