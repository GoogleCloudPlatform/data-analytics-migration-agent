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

"""Standard library for migration `environments.yaml` configuration files.

Environments are configured per side of the migration in
`<project>/source/environments.yaml` and `<project>/gcp/environments.yaml`.

Variable interpolation (`${NAME}`, `${NAME:-default}`, `$$`) and dotenv loading
(`.env`, `.env.local`, `os.environ`) are delegated to
`gcp_dama_tools.variables`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import dataclasses
import pathlib
import re
from typing import Annotated, Any, Literal, TypeAlias, cast, get_args

import pydantic
import yaml

from . import variables

ENVIRONMENTS_FILE_NAME = "environments.yaml"
DATABRICKS_ACCOUNT_FILE_NAME = "databricks-account.json"

Side = Literal["source", "gcp"]

Technology = Literal["databricks", "snowflake"]
TECHNOLOGIES: tuple[str, ...] = get_args(Technology)

ConfigError = variables.ConfigError
ConfigReadError = variables.ConfigReadError
ConfigSyntaxError = variables.ConfigSyntaxError
UndefinedVariableError = variables.UndefinedVariableError

_GCS_BASE_PATH_RE = re.compile(r"gs://[^/\s,=]+(/[^\s,=]*)?")
_MISSING = object()


class InvalidEnvironmentConfigError(ConfigError):
  """Raised when an `environments.yaml` config is structurally invalid."""


def _validate_path_segment(value: str, field_name: str) -> str:
  """Validates that `value` is a non-empty single path segment."""
  stripped = value.strip()
  if not stripped:
    raise ValueError(f"{field_name} must not be empty")
  if stripped in (".", "..") or "/" in stripped or "\\" in stripped:
    # The value is left out: it can come from a `${NAME}` variable.
    raise ValueError(
        f"{field_name} must be a single path segment: not '.' or '..', and"
        " without '/' or '\\'"
    )
  return stripped


def _alias_of(
    model: type[pydantic.BaseModel], info: pydantic.ValidationInfo
) -> str:
  """Returns the YAML alias of the field being validated."""
  field_name = info.field_name or ""
  field = model.model_fields.get(field_name)
  return (field.alias if field is not None else None) or field_name


class _StrictModel(pydantic.BaseModel):
  """Base model rejecting unknown and snake_case keys."""

  # Values can come from `${NAME}` variables, that is from `.env` files or the
  # process environment, so `str()` and `repr()` of a `ValidationError` leave
  # them out. `errors()` and `json()` still return them.
  model_config = pydantic.ConfigDict(
      extra="forbid", str_strip_whitespace=True, hide_input_in_errors=True
  )


class _BaseSystem(_StrictModel):
  """Fields shared by all entries of an environment's `systems` list.

  Attributes:
    account_id: Account ID of the source system (e.g. the Databricks account ID
      or the Snowflake `<org>-<account>` identifier). Used as a directory name
      under `source/<environment>/<technology>/`.
  """

  model_config = pydantic.ConfigDict(frozen=True)

  account_id: str = pydantic.Field(alias="accountId")

  @pydantic.field_validator("account_id", mode="before")
  @classmethod
  def _validate_account_id(cls, value: object) -> str:
    if isinstance(value, int) and not isinstance(value, bool):
      raise ValueError("accountId must be a quoted string in YAML, got int")
    if not isinstance(value, str):
      raise ValueError("accountId must be a string")
    return _validate_path_segment(value, "accountId")


class DatabricksSystem(_BaseSystem):
  """A Databricks account of a source environment.

  Attributes:
    technology: Always `"databricks"`.
    profile: Optional Databricks CLI profile used for this account.
    validation_catalog_suffix: Optional suffix appended to catalog names when
      running validation against this account (e.g. `"_test"`).
  """

  technology: Literal["databricks"]
  profile: str | None = None
  validation_catalog_suffix: str | None = pydantic.Field(
      default=None, alias="validationCatalogSuffix"
  )

  @pydantic.field_validator("profile", "validation_catalog_suffix")
  @classmethod
  def _reject_empty_optional_str(
      cls, value: str | None, info: pydantic.ValidationInfo
  ) -> str | None:
    if value is not None and not value:
      raise ValueError(f"{_alias_of(cls, info)} must not be empty")
    return value


class SnowflakeSystem(_BaseSystem):
  """A Snowflake account of a source environment.

  Attributes:
    technology: Always `"snowflake"`.
  """

  technology: Literal["snowflake"]


AnySourceSystem: TypeAlias = DatabricksSystem | SnowflakeSystem

SourceSystem = Annotated[
    AnySourceSystem,
    pydantic.Field(discriminator="technology"),
]


class BqmsSettings(_StrictModel):
  """BigQuery Migration Service settings of a development GCP environment.

  Attributes:
    project: GCP project running BQMS translation jobs.
    location: BQMS location (e.g. `"us"`).
    gcs_base_path: `gs://<bucket>[/<prefix>]` used to stage BQMS inputs and
      outputs.
  """

  model_config = pydantic.ConfigDict(frozen=True)

  project: str
  location: str
  gcs_base_path: str = pydantic.Field(alias="gcsBasePath")

  @pydantic.field_validator("project", "location")
  @classmethod
  def _reject_empty(cls, value: str, info: pydantic.ValidationInfo) -> str:
    if not value:
      raise ValueError(f"{_alias_of(cls, info)} must not be empty")
    return value

  @pydantic.field_validator("gcs_base_path")
  @classmethod
  def _validate_gcs_base_path(cls, value: str) -> str:
    if not _GCS_BASE_PATH_RE.fullmatch(value):
      raise ValueError(
          "gcsBasePath must look like 'gs://<bucket>[/<prefix>]' without"
          " whitespace, ',' or '='"
      )
    return value


class _BaseEnvironmentDetail(_StrictModel):
  """Fields shared by `source/environments.yaml` and `gcp/environments.yaml`.

  Unknown (e.g. misspelled) fields are rejected, as are snake_case field names
  (e.g. `validation_catalog_suffix`): only the camelCase aliases are accepted.

  Attributes:
    dataset: Identifier of the data copy stored by the environment.
    development: True if this is a development environment.
    reference: True if this is a reference environment.
  """

  dataset: str = ""
  development: bool = False
  reference: bool = False

  @property
  def is_writable(self) -> bool:
    """True if agents may write here (`development` and not `reference`)."""
    return self.development and not self.reference


def _validate_environments_map(
    details: Mapping[str, _BaseEnvironmentDetail],
) -> None:
  """Validates environment names and that at most one sets `reference: true`."""
  for name in details:
    _validate_path_segment(name, "environment name")
  reference_names = [
      name for name, detail in details.items() if detail.reference
  ]
  if len(reference_names) > 1:
    raise ValueError(
        "At most one reference environment is allowed, got:"
        f" {', '.join(reference_names)}"
    )


class EnvironmentDetail(_BaseEnvironmentDetail):
  """Details of an environment in `source/environments.yaml`.

  Attributes:
    systems: Source systems (accounts) of the environment; at least one, and
      each `(technology, accountId)` pair at most once.
  """

  systems: list[SourceSystem] = pydantic.Field(min_length=1)

  @pydantic.model_validator(mode="before")
  @classmethod
  def _reject_null_body(cls, data: Any) -> Any:
    if data is None:
      raise ValueError(
          "systems is required and environment body cannot be null"
      )
    return data

  @pydantic.field_validator("systems", mode="before")
  @classmethod
  def _validate_system_technologies(cls, value: object) -> object:
    """Rejects unknown `technology` tags before the discriminated union runs.

    Pydantic's `UnionTagInvalid` embeds the raw tag inside its message text,
    which `hide_input_in_errors=True` does not suppress. Checked here (rather
    than via `BeforeValidator` on `SourceSystem`) so the `pydantic>=2.0.0` floor
    holds without relying on the v2.0.3 discriminated-union fix, and inspecting
    attributes covers Pydantic's `from_attributes=True` default on tagged
    unions.
    """
    if not isinstance(value, Sequence):
      return value
    for index, item in enumerate(value):
      if isinstance(item, Mapping):
        technology = item.get("technology", _MISSING)
      else:
        technology = getattr(item, "technology", _MISSING)
      # `TECHNOLOGIES` is a tuple of strings, so unhashable and non-string
      # values (such as lists or ints) are rejected without raising `TypeError`.
      if technology is not _MISSING and technology not in TECHNOLOGIES:
        raise ValueError(
            f"systems[{index}].technology must be one of"
            f" {', '.join(TECHNOLOGIES)}"
        )
    return value

  @pydantic.field_validator("systems")
  @classmethod
  def _reject_duplicate_systems(
      cls, systems: list[AnySourceSystem]
  ) -> list[AnySourceSystem]:
    first_index: dict[tuple[str, str], int] = {}
    for index, system in enumerate(systems):
      first = first_index.setdefault(
          (system.technology, system.account_id), index
      )
      if first != index:
        raise ValueError(
            f"Duplicate system: systems[{first}] and systems[{index}] have the"
            " same technology and accountId"
        )
    return systems

  def systems_of(self, technology: Technology) -> list[AnySourceSystem]:
    """Returns the systems of `technology`, in file order."""
    return [s for s in self.systems if s.technology == technology]

  def databricks_systems(self) -> list[DatabricksSystem]:
    """Returns the Databricks systems of the environment, in file order."""
    return [s for s in self.systems if isinstance(s, DatabricksSystem)]


class GcpEnvironmentDetail(_BaseEnvironmentDetail):
  """Details of an environment in `gcp/environments.yaml`.

  Source-only fields such as `systems` are rejected.

  Attributes:
    project: Optional GCP project of the environment.
    bqms: Optional BigQuery Migration Service settings; only allowed on a
      development environment.
  """

  project: str | None = None
  bqms: BqmsSettings | None = None

  @pydantic.field_validator("project")
  @classmethod
  def _reject_empty_project(cls, value: str | None) -> str | None:
    if value is not None and not value:
      raise ValueError("project must not be empty")
    return value

  @property
  def resolved_project(self) -> str | None:
    """The GCP project: `project`, else `bqms.project`, else `None`."""
    if self.project is not None:
      return self.project
    return self.bqms.project if self.bqms is not None else None

  @pydantic.model_validator(mode="after")
  def _bqms_only_on_development(self) -> GcpEnvironmentDetail:
    if self.bqms is not None and not self.development:
      raise ValueError(
          "bqms is only allowed on a development environment"
          " (development: true)"
      )
    return self


class GcpEnvironmentsConfig(
    pydantic.RootModel[dict[str, GcpEnvironmentDetail]]
):
  """Root mapping of environment names to `GcpEnvironmentDetail`."""

  # pydantic takes `hide_input_in_errors` from the model being validated only,
  # so the root models repeat `_StrictModel`'s setting.
  model_config = pydantic.ConfigDict(hide_input_in_errors=True)

  root: dict[str, GcpEnvironmentDetail]

  @pydantic.model_validator(mode="after")
  def _validate_environments(self) -> GcpEnvironmentsConfig:
    """Validates names, single reference and single `bqms` environment."""
    _validate_environments_map(self.root)
    bqms_names = [
        name for name, detail in self.root.items() if detail.bqms is not None
    ]
    if len(bqms_names) > 1:
      raise ValueError(
          "At most one environment may define bqms, got:"
          f" {', '.join(bqms_names)}"
      )
    return self

  def reference(self) -> tuple[str, GcpEnvironmentDetail] | None:
    """Returns the reference environment.

    Returns:
      A `(name, detail)` tuple for the environment with `reference: true`, or
      `None` if no environment is marked as the reference.
    """
    for name, detail in self.root.items():
      if detail.reference:
        return name, detail
    return None

  def bqms(self) -> BqmsSettings | None:
    """Returns the (single) `bqms` settings block.

    Returns:
      The `BqmsSettings` of the development environment that defines `bqms`
      (validation allows at most one), or `None` if no environment defines it.
    """
    for detail in self.root.values():
      if detail.bqms is not None:
        return detail.bqms
    return None


@dataclasses.dataclass(frozen=True)
class DatabricksEnvironmentMatch:
  """A Databricks system of `source/environments.yaml` with its environment.

  Attributes:
    name: Name of the environment that lists the system.
    detail: The environment's details.
    system: The matching Databricks system.
  """

  name: str
  detail: EnvironmentDetail
  system: DatabricksSystem


class EnvironmentsConfig(pydantic.RootModel[dict[str, EnvironmentDetail]]):
  """Root mapping configuration of environment names to `EnvironmentDetail`."""

  # See `GcpEnvironmentsConfig.model_config`.
  model_config = pydantic.ConfigDict(hide_input_in_errors=True)

  root: dict[str, EnvironmentDetail]

  @pydantic.model_validator(mode="after")
  def _validate_environments(self) -> EnvironmentsConfig:
    """Validates environment names and the single-reference invariant."""
    _validate_environments_map(self.root)
    return self

  def reference(self) -> tuple[str, EnvironmentDetail] | None:
    """Returns the reference environment.

    Returns:
      A `(name, detail)` tuple for the environment with `reference: true`, or
      `None` if no environment is marked as the reference.
    """
    for name, detail in self.root.items():
      if detail.reference:
        return name, detail
    return None

  def find_databricks_environment(
      self, name_or_profile: str
  ) -> DatabricksEnvironmentMatch | None:
    """Finds a Databricks system and its environment by name or `profile`.

    If an environment named `name_or_profile` exists, its single Databricks
    system is returned. Otherwise the Databricks system whose `profile` equals
    `name_or_profile` is returned.

    Args:
      name_or_profile: Environment name or Databricks CLI profile.

    Returns:
      The matching system with its environment, or `None` if nothing matches.

    Raises:
      InvalidEnvironmentConfigError: If the match is ambiguous.
    """
    matching: list[DatabricksEnvironmentMatch]
    if (env_detail := self.root.get(name_or_profile)) is not None:
      matching = [
          DatabricksEnvironmentMatch(name_or_profile, env_detail, s)
          for s in env_detail.databricks_systems()
      ]
      if len(matching) > 1:
        raise InvalidEnvironmentConfigError(
            f"Environment {name_or_profile!r} has several Databricks systems"
            f" ({', '.join(m.system.account_id for m in matching)}); pass"
            " the Databricks CLI profile of one of them instead"
        )
    else:
      matching = []
      for name, detail in self.root.items():
        matching.extend(
            DatabricksEnvironmentMatch(name, detail, s)
            for s in detail.databricks_systems()
            if s.profile == name_or_profile
        )
      if len(matching) > 1:
        raise InvalidEnvironmentConfigError(
            f"Several Databricks systems use profile {name_or_profile!r}"
            f" ({', '.join(m.system.account_id for m in matching)})"
        )
    return matching[0] if matching else None

  def find_databricks_system(
      self, name_or_profile: str
  ) -> DatabricksSystem | None:
    """Finds a Databricks system by environment name or entry `profile`.

    Uses the same matching rules as `find_databricks_environment`.

    Args:
      name_or_profile: Environment name or Databricks CLI profile.

    Returns:
      The matching `DatabricksSystem`, or `None` if nothing matches.

    Raises:
      InvalidEnvironmentConfigError: If the match is ambiguous.
    """
    match = self.find_databricks_environment(name_or_profile)
    return match.system if match is not None else None


def _infer_project_root(path: pathlib.Path) -> pathlib.Path:
  """Infers the migration project root from an environments file path."""
  abs_parent = path.absolute().parent
  if abs_parent.name in ("source", "gcp"):
    return abs_parent.parent
  return abs_parent


def _side_for_path(file_path: pathlib.Path | str) -> Side | None:
  """Returns `'source'`/`'gcp'` from `file_path`'s parent dir, else `None`."""
  parent_name = pathlib.Path(file_path).absolute().parent.name
  if parent_name == "source":
    return "source"
  if parent_name == "gcp":
    return "gcp"
  return None


def _read_and_interpolate_yaml(
    path: pathlib.Path,
    *,
    root: pathlib.Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> dict[str, Any]:
  """Reads an `environments.yaml` file and interpolates `${NAME}` variables."""
  try:
    text = path.read_text(encoding="utf-8-sig")
  except UnicodeDecodeError as e:
    # `str(e)` and `from None`: `repr(e)` and `e.object` hold the entire raw
    # file buffer.
    raise ConfigReadError(f"{path} is not valid UTF-8: {e}") from None
  except OSError as e:
    raise ConfigReadError(f"Failed to read {path}") from e
  try:
    raw_data = yaml.safe_load(text)
  except yaml.YAMLError as e:
    raise ConfigSyntaxError(f"Failed to parse YAML in {path}") from e
  project_root = (
      _infer_project_root(path) if root is None else pathlib.Path(root)
  )
  data = variables.interpolate(
      raw_data,
      variables.resolve_variables(project_root, environ),
      source=str(path),
      root=project_root,
  )
  if data is None:
    return {}
  if not isinstance(data, dict):
    raise InvalidEnvironmentConfigError(
        f"{path}: expected a mapping of environment names, got"
        f" {type(data).__name__}"
    )
  return data


def _resolve_side_file_path(
    root: pathlib.Path | str, side: Side
) -> pathlib.Path | None:
  """Returns the side's `environments.yaml` path, else `None`."""
  yaml_path = pathlib.Path(root) / side / ENVIRONMENTS_FILE_NAME
  if yaml_path.is_file():
    return yaml_path
  return None


def load_source_environments(
    root: pathlib.Path | str,
    *,
    environ: Mapping[str, str] | None = None,
) -> EnvironmentsConfig:
  """Loads and validates `<root>/source/environments.yaml`.

  Args:
    root: Migration project root directory.
    environ: Process environment mapping; defaults to `os.environ` when `None`.

  Returns:
    Validated `EnvironmentsConfig` (empty if `source/environments.yaml` does not
    exist).

  Raises:
    ConfigError: If the file cannot be read/parsed or variables cannot be
      resolved.
    pydantic.ValidationError: If schema validation fails.
  """
  path = _resolve_side_file_path(root, "source")
  if path is None:
    return EnvironmentsConfig(root={})
  data = _read_and_interpolate_yaml(path, root=root, environ=environ)
  return EnvironmentsConfig.model_validate(data)


def load_gcp_environments(
    root: pathlib.Path | str,
    *,
    environ: Mapping[str, str] | None = None,
) -> GcpEnvironmentsConfig:
  """Loads and validates `<root>/gcp/environments.yaml`.

  Args:
    root: Migration project root directory.
    environ: Process environment mapping; defaults to `os.environ` when `None`.

  Returns:
    Validated `GcpEnvironmentsConfig` (empty if `gcp/environments.yaml` does not
    exist).

  Raises:
    ConfigError: If the file cannot be read/parsed or variables cannot be
      resolved.
    pydantic.ValidationError: If schema validation fails.
  """
  path = _resolve_side_file_path(root, "gcp")
  if path is None:
    return GcpEnvironmentsConfig(root={})
  data = _read_and_interpolate_yaml(path, root=root, environ=environ)
  return GcpEnvironmentsConfig.model_validate(data)


def validate_environments_file(
    file_path: pathlib.Path | str,
    *,
    root: pathlib.Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> EnvironmentsConfig | GcpEnvironmentsConfig:
  """Loads and validates `source/environments.yaml` or `gcp/environments.yaml`.

  Args:
    file_path: Path to `source/environments.yaml` or `gcp/environments.yaml`.
    root: Migration project root directory; inferred from `file_path` when
      `None`.
    environ: Process environment mapping; defaults to `os.environ` when `None`.

  Returns:
    Validated `GcpEnvironmentsConfig` for `gcp/environments.yaml` or
    `EnvironmentsConfig` for `source/environments.yaml`.

  Raises:
    InvalidEnvironmentConfigError: If `file_path` is not inside a `source/` or
      `gcp/` directory.
    ConfigError: If `file_path` cannot be read/parsed, or references undefined
      variables.
    pydantic.ValidationError: If schema validation fails.
  """
  path = pathlib.Path(file_path)
  side = _side_for_path(path)
  if side is None:
    raise InvalidEnvironmentConfigError(
        f"{path}: {ENVIRONMENTS_FILE_NAME} must reside in a 'source/' or"
        f" 'gcp/' directory, got parent {path.absolute().parent.name!r}"
    )
  data = _read_and_interpolate_yaml(path, root=root, environ=environ)
  if side == "gcp":
    return GcpEnvironmentsConfig.model_validate(data)
  return EnvironmentsConfig.model_validate(data)


def _select_environment(
    config: EnvironmentsConfig, environment_name: str | None
) -> tuple[str, EnvironmentDetail | None]:
  """Returns the named (or reference) environment of `config`."""
  if environment_name:
    env_name = _validate_path_segment(environment_name, "environment_name")
    return env_name, config.root.get(env_name)
  ref = config.reference()
  if ref is None:
    raise InvalidEnvironmentConfigError(
        "No environment specified and no reference environment is configured"
        " in source/environments.yaml"
    )
  return ref


def _validate_technology(technology: str) -> Technology:
  """Validates that `technology` is a supported source technology."""
  if technology not in TECHNOLOGIES:
    raise ValueError(
        f"technology must be one of {', '.join(TECHNOLOGIES)}, got"
        f" {technology!r}"
    )
  return cast(Technology, technology)


def list_systems(
    root: pathlib.Path | str,
    environment_name: str | None = None,
    *,
    technology: Technology | None = None,
    environ: Mapping[str, str] | None = None,
) -> list[AnySourceSystem]:
  """Lists the systems of an environment in `source/environments.yaml`.

  Args:
    root: Migration project root directory.
    environment_name: Environment name; defaults to the reference environment in
      `source/environments.yaml` when `None` or empty.
    technology: If set, only systems of this technology are returned.
    environ: Process environment mapping; defaults to `os.environ` when `None`.

  Returns:
    The environment's systems, in file order.

  Raises:
    ConfigError: If `source/environments.yaml` cannot be read or parsed.
    InvalidEnvironmentConfigError: If the environment cannot be determined or
      is not configured.
    pydantic.ValidationError: If `source/environments.yaml` fails validation.
    ValueError: If `environment_name` or `technology` is invalid.
  """
  if technology is not None:
    technology = _validate_technology(technology)
  config = load_source_environments(root, environ=environ)
  env_name, env_detail = _select_environment(config, environment_name)
  if env_detail is None:
    raise InvalidEnvironmentConfigError(
        f"Environment {env_name!r} is not configured in"
        " source/environments.yaml"
    )
  if technology is None:
    return list(env_detail.systems)
  return env_detail.systems_of(technology)


def resolve_system_root(
    root: pathlib.Path | str,
    environment_name: str | None = None,
    *,
    technology: Technology,
    account_id: str | None = None,
    environ: Mapping[str, str] | None = None,
) -> pathlib.Path:
  """Resolves `<root>/source/<environment>/<technology>/<account_id>`.

  Args:
    root: Migration project root directory.
    environment_name: Environment name; defaults to the reference environment in
      `source/environments.yaml` when `None` or empty.
    technology: Source technology of the system (`"databricks"` or
      `"snowflake"`).
    account_id: Explicit account ID; when `None` or empty, the environment's
      single `technology` entry in `systems` is used.
    environ: Process environment mapping; defaults to `os.environ` when `None`.

  Returns:
    Resolved `pathlib.Path` to the source system root directory.

  Raises:
    ConfigError: If `source/environments.yaml` cannot be read or parsed.
    InvalidEnvironmentConfigError: If no environment can be determined, or
      (without `account_id`) the environment is not configured or does not list
      exactly one `technology` system.
    pydantic.ValidationError: If `source/environments.yaml` fails validation.
    ValueError: If `technology` or explicit path segment arguments are invalid.
  """
  validated_tech = _validate_technology(technology)
  config = load_source_environments(root, environ=environ)
  env_name, env_detail = _select_environment(config, environment_name)

  if account_id:
    resolved_account_id = _validate_path_segment(account_id, "accountId")
  else:
    if env_detail is None:
      raise InvalidEnvironmentConfigError(
          f"Environment {env_name!r} is not configured in"
          " source/environments.yaml"
      )
    matching = env_detail.systems_of(validated_tech)
    if not matching:
      raise InvalidEnvironmentConfigError(
          f"Environment {env_name!r} has no {validated_tech!r} system in"
          " source/environments.yaml"
      )
    if len(matching) > 1:
      hint = ""
      if validated_tech == "databricks":
        hint = (
            " (for example `--account-file"
            f" source/{env_name}/databricks/<accountId>/databricks-account.json`)"
        )
      raise InvalidEnvironmentConfigError(
          f"Environment {env_name!r} has several {validated_tech!r} systems"
          f" ({', '.join(s.account_id for s in matching)}); point the tool at"
          f" one account explicitly{hint}"
      )
    resolved_account_id = matching[0].account_id

  return (
      pathlib.Path(root)
      / "source"
      / env_name
      / validated_tech
      / resolved_account_id
  )


def get_bqms_settings(
    root: pathlib.Path | str,
    *,
    environ: Mapping[str, str] | None = None,
) -> BqmsSettings | None:
  """Returns the `bqms` settings block of `<root>/gcp/environments.yaml`.

  Args:
    root: Migration project root directory.
    environ: Process environment mapping; defaults to `os.environ` when `None`.

  Returns:
    The `BqmsSettings` of the (single) development environment that defines
    them, or `None` if the file is missing or no environment defines `bqms`.

  Raises:
    ConfigError: If `gcp/environments.yaml` cannot be read/parsed or variables
      cannot be resolved.
    pydantic.ValidationError: If `gcp/environments.yaml` fails validation.
  """
  return load_gcp_environments(root, environ=environ).bqms()


def get_validation_catalog_suffix(
    *,
    environments_file_path: pathlib.Path | str,
    databricks_environment: str,
    root: pathlib.Path | str | None = None,
    environ: Mapping[str, str] | None = None,
) -> str | None:
  """Reads a Databricks system's `validationCatalogSuffix`.

  If an environment named `databricks_environment` exists, the suffix of its
  single `technology: databricks` system is returned. Otherwise the suffix of
  the Databricks system whose `profile` equals `databricks_environment` is
  returned.

  Args:
    environments_file_path: Path to `source/environments.yaml`.
    databricks_environment: Environment name or Databricks CLI profile to match.
    root: Migration project root directory; inferred from
      `environments_file_path` when `None`.
    environ: Process environment mapping; defaults to `os.environ` when `None`.

  Returns:
    The validation catalog suffix string, or `None` if no Databricks system
    matches or the matching system has no `validationCatalogSuffix`.

  Raises:
    ConfigError: If the YAML file cannot be read or parsed, top-level YAML is
      not a mapping, variable placeholders cannot be resolved, or the match is
      ambiguous (several Databricks systems in the named environment, or
      several Databricks systems with that profile).
    pydantic.ValidationError: If environment entries violate schema rules.
  """
  path = pathlib.Path(environments_file_path)
  data = _read_and_interpolate_yaml(path, root=root, environ=environ)
  config = EnvironmentsConfig.model_validate(data)
  system = config.find_databricks_system(databricks_environment)
  return system.validation_catalog_suffix if system is not None else None


def databricks_account_file(
    root: pathlib.Path | str, environment_name: str, account_id: str
) -> pathlib.Path:
  """Returns the `databricks-account.json` path of a Databricks system.

  Args:
    root: Migration project root directory.
    environment_name: Environment name in `source/environments.yaml`.
    account_id: Databricks account ID of the system.

  Returns:
    `<root>/source/<environment>/databricks/<accountId>/` joined with
    `DATABRICKS_ACCOUNT_FILE_NAME`.

  Raises:
    ValueError: If `environment_name` or `account_id` is not a single path
      segment.
  """
  return (
      pathlib.Path(root)
      / "source"
      / _validate_path_segment(environment_name, "environment name")
      / "databricks"
      / _validate_path_segment(account_id, "accountId")
      / DATABRICKS_ACCOUNT_FILE_NAME
  )


def resolve_databricks_environment(
    *,
    environments_file_path: pathlib.Path | str,
    name_or_profile: str,
    environ: Mapping[str, str] | None = None,
) -> tuple[pathlib.Path, EnvironmentsConfig, DatabricksEnvironmentMatch]:
  """Resolves a Databricks system and its environment, failing if none matches.

  Unlike `get_validation_catalog_suffix`, nothing matching `name_or_profile` is
  an error rather than `None`.

  Args:
    environments_file_path: Path to `<project>/source/environments.yaml`.
    name_or_profile: Environment name or Databricks CLI profile to match (same
      rules as `EnvironmentsConfig.find_databricks_environment`).
    environ: Process environment mapping; defaults to `os.environ` when `None`.

  Returns:
    A `(project_root, config, match)` tuple.

  Raises:
    InvalidEnvironmentConfigError: If the file is not inside a `source/`
      directory, nothing matches `name_or_profile`, or the match is ambiguous.
    ConfigError: If the file cannot be read or parsed, or variables cannot be
      resolved.
    pydantic.ValidationError: If schema validation fails.
  """
  path = pathlib.Path(environments_file_path)
  if _side_for_path(path) != "source":
    raise InvalidEnvironmentConfigError(
        f"{path}: expected <project>/source/{ENVIRONMENTS_FILE_NAME}, got"
        f" parent {path.absolute().parent.name!r}"
    )
  project_root = _infer_project_root(path)
  data = _read_and_interpolate_yaml(path, root=project_root, environ=environ)
  config = EnvironmentsConfig.model_validate(data)
  match = config.find_databricks_environment(name_or_profile)
  if match is None:
    raise InvalidEnvironmentConfigError(
        f"No Databricks system in {path} matches environment or profile"
        f" {name_or_profile!r}"
    )
  return project_root, config, match


def resolve_development_gcp_project(
    gcp_config: GcpEnvironmentsConfig,
    gcp_env: str | None = None,
    *,
    flag_name: str = "--gcp-env",
    not_writable_suffix: str = "",
) -> tuple[str, str]:
  """Resolves a writable GCP environment and proves its project is dev-only.

  Args:
    gcp_config: Validated `gcp/environments.yaml` configuration.
    gcp_env: Explicit environment name; when `None`, selects the single
      environment with `development: true` and not `reference: true`.
    flag_name: CLI flag name shown in the ambiguity error message.
    not_writable_suffix: Optional guidance appended when the selected
      environment is not writable.

  Returns:
    A `(environment_name, project_id)` tuple.

  Raises:
    ValueError: If the environment cannot be chosen, does not exist, is not a
      development environment, has no project (`project` or `bqms.project`), if
      any non-development environment omits `project`, or if any
      non-development environment shares the same project.
  """
  if gcp_env is not None:
    env_name = gcp_env
  else:
    writable = [
        name for name, detail in gcp_config.root.items() if detail.is_writable
    ]
    if len(writable) != 1:
      raise ValueError(
          "Expected exactly one development GCP environment (development: true"
          " and not reference: true) in gcp/environments.yaml, found"
          f" {len(writable)} ({', '.join(writable) or 'none'}); pass"
          f" {flag_name} to choose one."
      )
    env_name = writable[0]
  detail = gcp_config.root.get(env_name)
  if detail is None:
    raise ValueError(
        f"GCP environment {env_name!r} is not in gcp/environments.yaml."
    )
  if not detail.is_writable:
    suffix = f" {not_writable_suffix}" if not_writable_suffix else ""
    raise ValueError(
        f"GCP environment {env_name!r} is not a development environment"
        f" (development={detail.development}, reference={detail.reference})."
        f"{suffix}"
    )
  project = detail.resolved_project
  if not project:
    raise ValueError(
        f"GCP environment {env_name!r} sets neither project nor bqms.project"
        " in gcp/environments.yaml."
    )
  missing_project = sorted(
      other_name
      for other_name, other in gcp_config.root.items()
      if not other.is_writable and other.resolved_project is None
  )
  if missing_project:
    raise ValueError(
        "Non-development GCP environment(s)"
        f" {', '.join(missing_project)} in gcp/environments.yaml do not set"
        " project, so it cannot be verified that the development GCP project"
        " is not shared with them."
    )
  shared_with = sorted(
      other_name
      for other_name, other in gcp_config.root.items()
      if not other.is_writable and other.resolved_project == project
  )
  if shared_with:
    raise ValueError(
        f"GCP project {project!r} is also used by non-development"
        f" environment(s) {', '.join(shared_with)}, so it cannot be proven to"
        " be development-only."
    )
  return env_name, project
