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

"""Configuration of a code-only lineage pipeline run, loaded from YAML.

The file format and path rules are described in this package's README.
"""

from collections.abc import Mapping, Sequence
import dataclasses
import os
import pathlib
import types

import yaml

from . import model  # Relative imports for standalone package execution.

_TOP_LEVEL_KEYS = frozenset({"output_dir", "adf_dump", "workspaces", "stages"})
_WORKSPACE_KEYS = frozenset({
    "id",
    "host",
    "profile",
    "local_dir",
    "metastore_key",
    "uc_metastore_key",
    "default_catalog",
})
_METASTORE_KEY_SCHEMES = frozenset(
    {"builtin", "jdbc", "jdbc_secret", "thrift", "glue"}
)
_UC_SCHEMES = frozenset({"uc"})
# Raw URI syntax (authority, query, JDBC properties, userinfo) that a normalized
# metastore key never contains.
_METASTORE_KEY_URI_TOKENS = ("//", "?", ";", "@")
_DB_FILE_NAME = "graph.duckdb"
_SNAPSHOT_DIR_NAME = "snapshots"
_NO_OPTIONS: Mapping[str, object] = types.MappingProxyType({})


class Error(ValueError):
  """The pipeline configuration is missing, malformed or invalid."""


@dataclasses.dataclass(frozen=True, slots=True)
class WorkspaceConfig:
  """A Databricks workspace to build lineage for.

  At least one of `profile` and `local_dir` is set.

  Attributes:
    id: Workspace ID, used in node IDs (`ws:<id>`).
    host: Workspace URL.
    profile: Databricks CLI profile used to access the workspace over REST; None
      if the workspace is only read from `local_dir`.
    local_dir: Local copy of the workspace tree, rooted at the workspace root
      (without `/Workspace`); None if code is exported over REST.
    metastore_key: Metastore key used verbatim as the workspace default (for
      example `jdbc:host:3306/db`); None to derive it from the workspace.
    uc_metastore_key: Key (`uc:<metastore_id>`) that 3-part Unity Catalog table
      names resolve against, so workspaces that share the metastore share its
      tables; None to resolve them like any other name.
    default_catalog: The catalog that standalone notebooks (no job, pipeline or
      query runs them) start in; None for the metastore default.
  """

  id: str
  host: str
  profile: str | None
  local_dir: pathlib.Path | None = None
  metastore_key: str | None = None
  uc_metastore_key: str | None = None
  default_catalog: str | None = None


@dataclasses.dataclass(frozen=True, slots=True)
class LineageConfig:
  """The validated configuration of one customer's lineage pipeline.

  Attributes:
    output_dir: Directory for the graph store and its snapshots.
    workspaces: Workspaces to build lineage for, in config order.
    adf_dump: ADF extractor dump: a folder or a `.zip`; None if the config names
      none.
    stage_options: Options per stage, passed to the stage uninterpreted.
  """

  output_dir: pathlib.Path
  workspaces: tuple[WorkspaceConfig, ...]
  adf_dump: pathlib.Path | None = None
  stage_options: Mapping[model.StageName, Mapping[str, object]] = (
      dataclasses.field(default_factory=dict, hash=False)
  )

  @property
  def db_path(self) -> pathlib.Path:
    """The DuckDB file of the graph store."""
    return self.output_dir / _DB_FILE_NAME

  @property
  def snapshot_root(self) -> pathlib.Path:
    """The directory under which each stage writes its Parquet snapshot."""
    return self.output_dir / _SNAPSHOT_DIR_NAME

  def options_for(self, stage: model.StageName) -> Mapping[str, object]:
    """Returns the options of `stage`; empty if the config sets none."""
    return self.stage_options.get(stage, _NO_OPTIONS)


def _check_keys(
    section: Mapping[object, object], allowed: frozenset[str], where: str
) -> None:
  """Raises Error if `section` has a key outside `allowed`."""
  unknown = sorted(str(key) for key in section if key not in allowed)
  if unknown:
    raise Error(
        f"Unknown key(s) in {where}: {', '.join(unknown)}; allowed:"
        f" {', '.join(sorted(allowed))}"
    )


def _required_str(
    section: Mapping[object, object], key: str, key_prefix: str = ""
) -> str:
  """Returns `section[key]` stripped; `key_prefix` locates `section`."""
  if key not in section:
    raise Error(f"Missing required key {key_prefix}{key}")
  value = section[key]
  if not isinstance(value, str) or not value.strip():
    raise Error(f"{key_prefix}{key} must be a non-empty string: {value!r}")
  return value.strip()


def _metastore_key(
    entry: Mapping[object, object],
    key_prefix: str,
    field: str = "metastore_key",
    schemes: frozenset[str] = _METASTORE_KEY_SCHEMES,
) -> str | None:
  """Returns the stripped key `entry[field]`; None if unset or null."""
  if entry.get(field) is None:
    return None
  key = _required_str(entry, field, key_prefix)
  scheme, _, rest = key.partition(":")
  if scheme not in schemes or not rest:
    raise Error(
        f"{key_prefix}{field} must be <scheme>:<value> with a scheme"
        f" of {', '.join(sorted(schemes))}: {key!r}"
    )
  # A pasted Spark metastore URI never joins with live workspace keys and may
  # carry inline credentials into the graph store, so reject it outright. The
  # value is not echoed back for the same reason.
  if any(token in rest for token in _METASTORE_KEY_URI_TOKENS):
    raise Error(
        f"{key_prefix}{field} must be a normalized <scheme>:<value> key,"
        " not a raw URI (no //, ?, ; or @)"
    )
  return key


def _parse_workspace(
    entry: Mapping[object, object], base_dir: pathlib.Path, key_prefix: str
) -> WorkspaceConfig:
  """Parses one `workspaces` entry; `key_prefix` locates it.

  A null optional key counts as omitted, like a null `adf_dump`.

  Args:
    entry: The workspace entry.
    base_dir: Directory that a relative `local_dir` is resolved against.
    key_prefix: Locates `entry` in error messages.

  Returns:
    The workspace.

  Raises:
    Error: If the entry has neither `profile` nor `local_dir`, or a value is
      invalid.
  """
  has_profile = entry.get("profile") is not None
  has_local_dir = entry.get("local_dir") is not None
  if not has_profile and not has_local_dir:
    raise Error(
        f"Missing required key {key_prefix}profile or {key_prefix}local_dir"
    )
  return WorkspaceConfig(
      id=_required_str(entry, "id", key_prefix),
      host=_required_str(entry, "host", key_prefix),
      profile=(
          _required_str(entry, "profile", key_prefix) if has_profile else None
      ),
      local_dir=(
          _path(base_dir, entry, "local_dir", key_prefix)
          if has_local_dir
          else None
      ),
      metastore_key=_metastore_key(entry, key_prefix),
      uc_metastore_key=_metastore_key(
          entry, key_prefix, "uc_metastore_key", _UC_SCHEMES
      ),
      default_catalog=(
          _required_str(entry, "default_catalog", key_prefix)
          if entry.get("default_catalog") is not None
          else None
      ),
  )


def _parse_workspaces(
    value: object, base_dir: pathlib.Path
) -> tuple[WorkspaceConfig, ...]:
  """Parses the `workspaces` list; it must be non-empty with unique ids."""
  if isinstance(value, str) or not isinstance(value, Sequence) or not value:
    raise Error("workspaces must be a non-empty list of workspaces")
  workspaces: list[WorkspaceConfig] = []
  seen_ids: set[str] = set()
  for index, entry in enumerate(value):
    section_name = f"workspaces[{index}]"
    if not isinstance(entry, Mapping):
      raise Error(f"{section_name} must be a mapping")
    _check_keys(entry, _WORKSPACE_KEYS, section_name)
    key_prefix = f"{section_name}."
    workspace = _parse_workspace(entry, base_dir, key_prefix)
    if workspace.id in seen_ids:
      raise Error(f"Duplicate workspace id {workspace.id!r} at {key_prefix}id")
    seen_ids.add(workspace.id)
    workspaces.append(workspace)
  return tuple(workspaces)


def _parse_stage_options(
    value: object,
) -> Mapping[model.StageName, Mapping[str, object]]:
  """Parses the optional `stages` mapping of stage name to options."""
  if value is None:
    return types.MappingProxyType({})
  if not isinstance(value, Mapping):
    raise Error("stages must be a mapping of stage name to options")
  options: dict[model.StageName, Mapping[str, object]] = {}
  for key, stage_options in value.items():
    try:
      stage = model.parse_stage_name(str(key))
    except ValueError as e:
      raise Error(f"Invalid key in stages: {e}") from e
    if stage in options:
      raise Error(f"stages has more than one key for {stage.value}")
    if not isinstance(stage_options, Mapping):
      raise Error(f"stages.{key} must be a mapping, got {stage_options!r}")
    if not all(isinstance(name, str) for name in stage_options):
      raise Error(f"stages.{key} option names must be strings (quote them)")
    options[stage] = types.MappingProxyType(dict(stage_options))
  return types.MappingProxyType(options)


def _path(
    base_dir: pathlib.Path,
    section: Mapping[object, object],
    key: str,
    key_prefix: str = "",
) -> pathlib.Path:
  """Returns `section[key]` with `~` expanded; absolute or under `base_dir`.

  Args:
    base_dir: Directory that a relative path is resolved against.
    section: The config section holding the path.
    key: The key of the path in `section`.
    key_prefix: Locates `section` in error messages.

  Returns:
    The path.

  Raises:
    Error: If the value is not a non-empty string or `~` cannot be expanded.
  """
  text = _required_str(section, key, key_prefix)
  try:
    return base_dir / pathlib.Path(text).expanduser()
  except RuntimeError as e:  # Unknown user or no home directory.
    raise Error(f"{key_prefix}{key}: cannot expand ~ in {text!r}") from e


def parse_config(raw_config: object, base_dir: pathlib.Path) -> LineageConfig:
  """Validates parsed YAML data and builds the configuration.

  Args:
    raw_config: The parsed config file.
    base_dir: Directory that relative paths are resolved against.

  Returns:
    The configuration.

  Raises:
    Error: If `raw_config` does not follow the config schema; the message
      names the offending key.
  """
  if not isinstance(raw_config, Mapping):
    raise Error(f"Config must be a mapping, got {type(raw_config).__name__}")
  _check_keys(raw_config, _TOP_LEVEL_KEYS, "the config")
  has_dump = raw_config.get("adf_dump") is not None
  return LineageConfig(
      output_dir=_path(base_dir, raw_config, "output_dir"),
      workspaces=_parse_workspaces(raw_config.get("workspaces"), base_dir),
      adf_dump=_path(base_dir, raw_config, "adf_dump") if has_dump else None,
      stage_options=_parse_stage_options(raw_config.get("stages")),
  )


def load_config(path: str | os.PathLike[str]) -> LineageConfig:
  """Reads and validates a YAML config file.

  Args:
    path: The config file.

  Returns:
    The configuration; relative paths are resolved against `path`'s directory.

  Raises:
    Error: If the file cannot be read, is not valid YAML, or does not follow
      the config schema.
  """
  config_path = pathlib.Path(path)
  try:
    text = config_path.read_text(encoding="utf-8")
  except (OSError, UnicodeDecodeError) as e:
    raise Error(f"Cannot read config file {config_path}: {e}") from e
  try:
    raw_config = yaml.safe_load(text)
  except yaml.YAMLError as e:
    raise Error(f"Invalid YAML in {config_path}: {e}") from e
  return parse_config(raw_config, config_path.absolute().parent)
