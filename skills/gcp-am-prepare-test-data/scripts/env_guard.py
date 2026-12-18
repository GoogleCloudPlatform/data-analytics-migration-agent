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

"""Fail-closed development-environment checks for the test-data loader.

The loader drops, recreates and truncates tables. These checks make it refuse
every Databricks or BigQuery target outside the development environment of the
migration project's `source/environments.yaml` and `gcp/environments.yaml`.
Each check raises `EnvironmentGuardError` when a lookup fails, so a missing
file or entry never lets a load go ahead.

The models, variable interpolation and checks mirror `gcp_dama_tools`
(`environments_config`, `variables` and `cross_env_runner_guard`). Skill
scripts cannot import that package, so the semantics are copied here until
`gcp-am-prepare-test-data` is packaged as a wheel or invokes `gcp-dama-tools`.
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping, Sequence
import dataclasses
import pathlib
import re
import types
from typing import Annotated, Literal

import pydantic
import yaml

WRITABLE_ENVIRONMENT_RULE = (
    "Run this only in the development environment (`development: true` and"
    " not `reference: true`); every other environment is read-only for the"
    " agent and changes only through the customer's CI/CD."
)
STOP_AND_ASK = (
    "Stop and ask the user how to proceed. Do not try to get past this check:"
    " do not edit or create environments.yaml, databricks-account.json or"
    " .env files, do not point --environments-file or --gcp-environments-file"
    " at other files, and do not change DATABRICKS_* variables."
)

# Dotenv files ordered from lowest to highest precedence.
DOTENV_FILE_NAMES: tuple[str, ...] = (".env", ".env.local")
DATABRICKS_ACCOUNT_FILE_NAME = "databricks-account.json"
_ENVIRONMENTS_FILE_NAME = "environments.yaml"
_TECHNOLOGIES: tuple[str, ...] = ("databricks", "snowflake")
_MISSING = object()

_VARIABLE_NAME = r"[A-Za-z_][A-Za-z0-9_]*"
_PLACEHOLDER_RE = re.compile(
    rf"""
    \$\$
    |
    \$\{{
      (?P<name>{_VARIABLE_NAME})
      (?::-(?P<default>[^}}]*))?
    \}}
    """,
    re.VERBOSE,
)
_DOTENV_KEY_RE = re.compile(_VARIABLE_NAME)
_INLINE_COMMENT_RE = re.compile(r"\s+#")
_DOUBLE_QUOTED_ESCAPES: Mapping[str, str] = types.MappingProxyType({
    "n": "\n",
    "r": "\r",
    "t": "\t",
    '"': '"',
    "\\": "\\",
    "$": "$",
})
_GCS_BASE_PATH_RE = re.compile(r"gs://[^/\s,=]+(/[^\s,=]*)?")
_HOST_SCHEME_RE = re.compile(r"^(?:https?://)+")


class EnvironmentGuardError(Exception):
  """Raised when a safety check refuses the load.

  The message always ends with `STOP_AND_ASK`, so an agent reading it stops
  instead of changing the configuration the checks rely on.
  """

  def __init__(self, message: str) -> None:
    super().__init__(f"{message.rstrip('.')}. {STOP_AND_ASK}")


# --- Variables -------------------------------------------------------------


def _parse_double_quoted(raw: str, location: str) -> tuple[str, str]:
  """Parses a double-quoted dotenv value; returns `(value, remainder)`."""
  chars: list[str] = []
  i = 1
  while i < len(raw):
    char = raw[i]
    if char == "\\" and i + 1 < len(raw):
      escaped = raw[i + 1]
      chars.append(_DOUBLE_QUOTED_ESCAPES.get(escaped, "\\" + escaped))
      i += 2
      continue
    if char == '"':
      return "".join(chars), raw[i + 1 :]
    chars.append(char)
    i += 1
  raise EnvironmentGuardError(f"{location}: unterminated double quote")


def _parse_dotenv_value(raw: str, location: str) -> str:
  """Parses the value part of a dotenv `KEY=VALUE` line."""
  raw = raw.strip()
  if raw.startswith('"'):
    value, remainder = _parse_double_quoted(raw, location)
  elif raw.startswith("'"):
    end = raw.find("'", 1)
    if end < 0:
      raise EnvironmentGuardError(f"{location}: unterminated single quote")
    value, remainder = raw[1:end], raw[end + 1 :]
  else:
    # Unquoted: an inline comment starts with whitespace followed by `#`.
    if raw.startswith("#"):
      return ""
    return _INLINE_COMMENT_RE.split(raw, maxsplit=1)[0].strip()
  remainder = remainder.strip()
  if remainder and not remainder.startswith("#"):
    raise EnvironmentGuardError(
        f"{location}: unexpected characters after quoted value"
    )
  return value


def parse_dotenv(text: str, *, source: str) -> dict[str, str]:
  r"""Parses dotenv file contents.

  Supported syntax: `KEY=VALUE` lines with an optional `export ` prefix, blank
  lines, `#` comments (full line, or after whitespace in unquoted values),
  single-quoted literal values, and double-quoted values with `\n`, `\r`,
  `\t`, `\"`, `\\` and `\$` escapes. Values are not expanded. Later keys
  override earlier ones.

  Args:
    text: The dotenv file contents.
    source: Name of the parsed file, used in error messages.

  Returns:
    Mapping of variable names to values.

  Raises:
    EnvironmentGuardError: If a line cannot be parsed.
  """
  resolved: dict[str, str] = {}
  for line_number, line in enumerate(text.splitlines(), start=1):
    location = f"{source}:{line_number}"
    stripped = line.strip()
    if not stripped or stripped.startswith("#"):
      continue
    stripped = stripped.removeprefix("export ").lstrip()
    key, separator, raw_value = stripped.partition("=")
    key = key.strip()
    if not separator or not _DOTENV_KEY_RE.fullmatch(key):
      raise EnvironmentGuardError(f"{location}: expected KEY=VALUE")
    resolved[key] = _parse_dotenv_value(raw_value, location)
  return resolved


def _resolve_variables(
    root: pathlib.Path, environ: Mapping[str, str]
) -> dict[str, str]:
  """Merges `.env`, `.env.local` and `environ`, later ones taking precedence."""
  resolved: dict[str, str] = {}
  for file_name in DOTENV_FILE_NAMES:
    path = root / file_name
    if not path.is_file():
      continue
    try:
      text = path.read_text(encoding="utf-8-sig")
    except UnicodeDecodeError as e:
      # `str(e)` and `from None`: `repr(e)` and `e.object` hold the entire raw
      # `.env` file buffer.
      raise EnvironmentGuardError(f"Failed to read {path}: {e}") from None
    except OSError as e:
      raise EnvironmentGuardError(f"Failed to read {path}: {e}") from e
    resolved.update(parse_dotenv(text, source=str(path)))
  resolved.update(environ)
  return resolved


def _replace_placeholder(
    match: re.Match[str], variables: Mapping[str, str], missing: set[str]
) -> str:
  """Replaces a single regex match of `$$` or `${NAME[:-default]}`."""
  name = match.group("name")
  if name is None:
    return "$"
  resolved = variables.get(name)
  default = match.group("default")
  if default is not None and not resolved:
    return default
  if resolved is None:
    missing.add(name)
    return match.group(0)
  return resolved


def _interpolate_node(
    node: object, variables: Mapping[str, str], missing: set[str]
) -> object:
  """Recursively interpolates string scalars inside `node`."""
  if isinstance(node, str):
    return _PLACEHOLDER_RE.sub(
        lambda match: _replace_placeholder(match, variables, missing), node
    )
  if isinstance(node, Mapping):
    return {
        key: _interpolate_node(item, variables, missing)
        for key, item in node.items()
    }
  if isinstance(node, list):
    return [_interpolate_node(item, variables, missing) for item in node]
  return node


def interpolate(
    value: object, variables: Mapping[str, str], *, source: str
) -> object:
  """Replaces `${NAME}` placeholders in all string values of a structure.

  `${NAME:-default}` uses `default` when `NAME` is unset or empty. `$$` is a
  literal `$`. Mapping keys are not interpolated.

  Args:
    value: A value parsed from an `environments.yaml` file.
    variables: Variables available for interpolation.
    source: Name of the interpolated file, used in error messages.

  Returns:
    A copy of `value` with placeholders replaced.

  Raises:
    EnvironmentGuardError: If a referenced variable is not set and has no
      default.
  """
  missing: set[str] = set()
  result = _interpolate_node(value, variables, missing)
  if missing:
    raise EnvironmentGuardError(
        f"{source}: undefined variable(s) {', '.join(sorted(missing))}; ask"
        " the user to set them in the environment or in"
        f" {' / '.join(DOTENV_FILE_NAMES)} in the migration project root"
    )
  return result


# --- Environment models ----------------------------------------------------


def _validate_path_segment(value: str, field_name: str) -> str:
  """Validates that `value` is a non-empty single path segment."""
  stripped = value.strip()
  if not stripped:
    raise ValueError(f"{field_name} must not be empty")
  if stripped in (".", "..") or "/" in stripped or "\\" in stripped:
    raise ValueError(
        f"{field_name} must be a single path segment without '/' or '\\'"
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

  model_config = pydantic.ConfigDict(
      extra="forbid", str_strip_whitespace=True, hide_input_in_errors=True
  )


class _BaseSystem(_StrictModel):
  """Fields shared by all entries of an environment's `systems` list.

  Attributes:
    account_id: Account ID of the source system; a directory name under
      `source/<environment>/<technology>/`.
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
    validation_catalog_suffix: Optional suffix of the catalogs that may be
      written in this account (e.g. `"_test"`).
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


SourceSystem = Annotated[
    DatabricksSystem | SnowflakeSystem,
    pydantic.Field(discriminator="technology"),
]


class _BaseEnvironmentDetail(_StrictModel):
  """Fields shared by `source/environments.yaml` and `gcp/environments.yaml`.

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
  def _reject_null_body(cls, data: object) -> object:
    if data is None:
      raise ValueError(
          "systems is required and environment body cannot be null"
      )
    return data

  @pydantic.field_validator("systems", mode="before")
  @classmethod
  def _validate_system_technologies(cls, value: object) -> object:
    """Rejects unknown `technology` tags before the discriminated union runs."""
    if not isinstance(value, Sequence):
      return value
    for index, item in enumerate(value):
      if isinstance(item, Mapping):
        technology = item.get("technology", _MISSING)
      else:
        technology = getattr(item, "technology", _MISSING)
      # `_TECHNOLOGIES` is a tuple of strings, so unhashable and non-string
      # values (such as lists or ints) are rejected without raising `TypeError`.
      if technology is not _MISSING and technology not in _TECHNOLOGIES:
        raise ValueError(
            f"systems[{index}].technology must be one of"
            f" {', '.join(_TECHNOLOGIES)}"
        )
    return value

  @pydantic.field_validator("systems")
  @classmethod
  def _reject_duplicate_systems(
      cls, systems: list[DatabricksSystem | SnowflakeSystem]
  ) -> list[DatabricksSystem | SnowflakeSystem]:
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

  def databricks_systems(self) -> list[DatabricksSystem]:
    """Returns the Databricks systems of the environment, in file order."""
    return [s for s in self.systems if isinstance(s, DatabricksSystem)]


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
  """Root mapping of environment names to `EnvironmentDetail`."""

  # pydantic takes `hide_input_in_errors` from the model being validated only.
  model_config = pydantic.ConfigDict(hide_input_in_errors=True)

  root: dict[str, EnvironmentDetail]

  @pydantic.model_validator(mode="after")
  def _validate_environments(self) -> EnvironmentsConfig:
    _validate_environments_map(self.root)
    return self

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
      EnvironmentGuardError: If the match is ambiguous.
    """
    matching: list[DatabricksEnvironmentMatch]
    if (env_detail := self.root.get(name_or_profile)) is not None:
      matching = [
          DatabricksEnvironmentMatch(name_or_profile, env_detail, s)
          for s in env_detail.databricks_systems()
      ]
      if len(matching) > 1:
        raise EnvironmentGuardError(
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
        raise EnvironmentGuardError(
            f"Several Databricks systems use profile {name_or_profile!r}"
            f" ({', '.join(m.system.account_id for m in matching)})"
        )
    return matching[0] if matching else None


class BqmsSettings(_StrictModel):
  """BigQuery Migration Service settings of a development GCP environment.

  Attributes:
    project: GCP project running BQMS translation jobs.
    location: BQMS location (e.g. `"us"`).
    gcs_base_path: `gs://<bucket>[/<prefix>]` used to stage BQMS files.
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


class GcpEnvironmentDetail(_BaseEnvironmentDetail):
  """Details of an environment in `gcp/environments.yaml`.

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

  # See `EnvironmentsConfig.model_config`.
  model_config = pydantic.ConfigDict(hide_input_in_errors=True)

  root: dict[str, GcpEnvironmentDetail]

  @pydantic.model_validator(mode="after")
  def _validate_environments(self) -> GcpEnvironmentsConfig:
    _validate_environments_map(self.root)
    return self


# --- Loading ---------------------------------------------------------------


def _require_side(path: pathlib.Path, side: str) -> pathlib.Path:
  """Returns the project root of `<root>/<side>/<file>`; refuses otherwise."""
  parent = path.absolute().parent
  if parent.name != side:
    raise EnvironmentGuardError(
        f"{path}: expected <project>/{side}/{_ENVIRONMENTS_FILE_NAME}, got"
        f" parent {parent.name!r}"
    )
  return parent.parent


def _describe_validation_error(error: pydantic.ValidationError) -> str:
  """Returns where and why validation failed, without the input values.

  The values may come from `${NAME}` variables, i.e. from `.env` files or the
  process environment, so they are left out of the message.

  Args:
    error: The validation error.

  Returns:
    One `location: message` entry per error, joined with `; `.
  """
  return "; ".join(
      f"{'.'.join(str(part) for part in detail['loc'])}: {detail['msg']}"
      for detail in error.errors(include_input=False, include_url=False)
  )


def _read_environments_yaml(
    path: pathlib.Path, *, root: pathlib.Path, environ: Mapping[str, str]
) -> object:
  """Reads an `environments.yaml` file and interpolates its variables."""
  try:
    text = path.read_text(encoding="utf-8-sig")
  except UnicodeDecodeError as e:
    # `str(e)` and `from None`: `repr(e)` and `e.object` hold the entire raw
    # file buffer.
    raise EnvironmentGuardError(f"Cannot read {path}: {e}") from None
  except OSError as e:
    raise EnvironmentGuardError(f"Cannot read {path}: {e}") from e
  try:
    raw_data = yaml.safe_load(text)
  except yaml.YAMLError as e:
    raise EnvironmentGuardError(f"Cannot parse YAML in {path}: {e}") from e
  data = interpolate(
      raw_data, _resolve_variables(root, environ), source=str(path)
  )
  return {} if data is None else data


def load_source_environments(
    path: str | pathlib.Path, *, environ: Mapping[str, str]
) -> tuple[pathlib.Path, EnvironmentsConfig]:
  """Loads and validates `<project>/source/environments.yaml`.

  Args:
    path: Path to the file; it must be in a `source/` directory.
    environ: Process environment used for `${NAME}` variables.

  Returns:
    A `(project_root, config)` tuple.

  Raises:
    EnvironmentGuardError: If the file is not in `source/`, cannot be read or
      parsed, uses an undefined variable, or fails validation.
  """
  path = pathlib.Path(path)
  root = _require_side(path, "source")
  data = _read_environments_yaml(path, root=root, environ=environ)
  try:
    return root, EnvironmentsConfig.model_validate(data)
  except pydantic.ValidationError as e:
    raise EnvironmentGuardError(
        f"Invalid {path}: {_describe_validation_error(e)}"
    ) from e


def load_gcp_environments(
    path: str | pathlib.Path, *, environ: Mapping[str, str]
) -> GcpEnvironmentsConfig:
  """Loads and validates `<project>/gcp/environments.yaml`.

  Args:
    path: Path to the file; it must be in a `gcp/` directory.
    environ: Process environment used for `${NAME}` variables.

  Returns:
    The validated config.

  Raises:
    EnvironmentGuardError: If the file is not in `gcp/`, cannot be read or
      parsed, uses an undefined variable, or fails validation.
  """
  path = pathlib.Path(path)
  root = _require_side(path, "gcp")
  data = _read_environments_yaml(path, root=root, environ=environ)
  try:
    return GcpEnvironmentsConfig.model_validate(data)
  except pydantic.ValidationError as e:
    raise EnvironmentGuardError(
        f"Invalid {path}: {_describe_validation_error(e)}"
    ) from e


def resolve_gcp_environments_file(
    environments_file: str | pathlib.Path,
    gcp_environments_file: str | pathlib.Path | None = None,
) -> pathlib.Path:
  """Returns the GCP environments file of the source file's project.

  Args:
    environments_file: Path to `<project>/source/environments.yaml`.
    gcp_environments_file: Optional explicit GCP environments file; it must be
      in the `gcp/` directory of the same migration project.

  Returns:
    `gcp_environments_file`, else `<project>/gcp/environments.yaml`.

  Raises:
    EnvironmentGuardError: If `environments_file` is not in `source/`, or
      `gcp_environments_file` is not in `<project>/gcp/` of the same project.
  """
  root = _require_side(pathlib.Path(environments_file), "source")
  if gcp_environments_file is None:
    return root / "gcp" / _ENVIRONMENTS_FILE_NAME
  gcp_file = pathlib.Path(gcp_environments_file)
  if _require_side(gcp_file, "gcp").resolve() != root.resolve():
    raise EnvironmentGuardError(
        f"{gcp_file} is not in the migration project of {environments_file};"
        f" expected {root / 'gcp' / _ENVIRONMENTS_FILE_NAME}."
    )
  return gcp_file


# --- Databricks account files ----------------------------------------------


class _AccountWorkspace(pydantic.BaseModel):
  """A workspace entry in `databricks-account.json` (extra keys ignored)."""

  host: str
  linked_catalogs: dict[str, list[str]] = pydantic.Field(
      default_factory=dict, alias="linkedCatalogs"
  )


class _AccountMetastore(pydantic.BaseModel):
  """A metastore entry in `databricks-account.json` (extra keys ignored)."""

  catalogs: dict[str, object] = pydantic.Field(default_factory=dict)


class _AccountRegion(pydantic.BaseModel):
  """A region entry in `databricks-account.json` (extra keys ignored)."""

  metastores: dict[str, _AccountMetastore] = pydantic.Field(
      default_factory=dict
  )
  workspaces: dict[str, _AccountWorkspace] = pydantic.Field(
      default_factory=dict
  )


class _Account(pydantic.RootModel[dict[str, _AccountRegion]]):
  """Root mapping of region names to `_AccountRegion`."""

  root: dict[str, _AccountRegion]


@dataclasses.dataclass(frozen=True)
class _AccountInventory:
  """Normalized workspace hosts and lowercased catalog names of an account."""

  hosts: frozenset[str]
  catalogs: frozenset[str]


def normalize_host(host: str) -> str:
  """Returns `host` without whitespace, scheme or trailing `/`, lowercased."""
  compact = re.sub(r"\s+", "", host).lower()
  return _HOST_SCHEME_RE.sub("", compact).rstrip("/")


def databricks_account_file(
    root: pathlib.Path, environment: str, account_id: str
) -> pathlib.Path:
  """Returns the `databricks-account.json` path of a Databricks system.

  Args:
    root: Migration project root directory.
    environment: Environment name in `source/environments.yaml`.
    account_id: Databricks account ID of the system.

  Returns:
    `<root>/source/<environment>/databricks/<account_id>/` joined with
    `DATABRICKS_ACCOUNT_FILE_NAME`.

  Raises:
    EnvironmentGuardError: If `environment` or `account_id` is not a single
      path segment.
  """
  try:
    environment = _validate_path_segment(environment, "environment name")
    account_id = _validate_path_segment(account_id, "accountId")
  except ValueError as e:
    raise EnvironmentGuardError(str(e)) from e
  return (
      root
      / "source"
      / environment
      / "databricks"
      / account_id
      / DATABRICKS_ACCOUNT_FILE_NAME
  )


def _read_account(path: pathlib.Path) -> _AccountInventory:
  """Returns the hosts and catalogs of a `databricks-account.json`."""
  try:
    account = _Account.model_validate_json(path.read_bytes())
  except (OSError, pydantic.ValidationError) as e:
    raise EnvironmentGuardError(
        f"Cannot read Databricks account file {path}: {e}. Ask the user to"
        " run Databricks discovery for that environment."
    ) from e
  hosts: set[str] = set()
  catalogs: set[str] = set()
  for region in account.root.values():
    for metastore in region.metastores.values():
      catalogs.update(name.lower() for name in metastore.catalogs)
    for workspace in region.workspaces.values():
      if host := normalize_host(workspace.host):
        hosts.add(host)
      for linked in workspace.linked_catalogs.values():
        catalogs.update(name.lower() for name in linked)
  return _AccountInventory(hosts=frozenset(hosts), catalogs=frozenset(catalogs))


def _non_dev_inventories(
    root: pathlib.Path, config: EnvironmentsConfig
) -> dict[str, list[_AccountInventory]]:
  """Returns the account inventories of every non-development environment."""
  return {
      name: [
          _read_account(databricks_account_file(root, name, s.account_id))
          for s in detail.databricks_systems()
      ]
      for name, detail in config.root.items()
      if not detail.is_writable
  }


# --- Checks ----------------------------------------------------------------


def check_databricks_env_overrides(
    environ: Mapping[str, str], profile: str
) -> None:
  """Refuses environment variables that could override the pinned profile.

  Args:
    environ: Process environment.
    profile: The pinned Databricks CLI profile.

  Raises:
    EnvironmentGuardError: If `DATABRICKS_HOST` or `DATABRICKS_TOKEN` is set,
      or `DATABRICKS_CONFIG_PROFILE` is set to another profile.
  """
  for name in ("DATABRICKS_HOST", "DATABRICKS_TOKEN"):
    if environ.get(name):
      raise EnvironmentGuardError(
          f"{name} is set, so the Databricks connection may not use profile"
          f" {profile!r}; ask the user to unset it so the loader uses that"
          " profile."
      )
  config_profile = environ.get("DATABRICKS_CONFIG_PROFILE")
  if config_profile and config_profile != profile:
    raise EnvironmentGuardError(
        f"DATABRICKS_CONFIG_PROFILE={config_profile!r} differs from the"
        f" development profile {profile!r}; ask the user to unset it or set"
        f" it to {profile!r}."
    )


@dataclasses.dataclass(frozen=True)
class VerifiedDatabricksTarget:
  """A Databricks target that passed `verify_databricks_target`.

  Attributes:
    environment: Name of the development environment in
      `source/environments.yaml`.
    profile: Databricks CLI profile to load with.
    host: The profile's workspace host, verified against the account files.
    validation_catalog_suffix: The development system's catalog suffix.
    catalogs: The catalogs that passed the checks, lowercased.
  """

  environment: str
  profile: str
  host: str
  validation_catalog_suffix: str
  catalogs: frozenset[str]


@dataclasses.dataclass(frozen=True)
class VerifiedBigQueryTarget:
  """A BigQuery target that passed `verify_bigquery_target`.

  Attributes:
    gcp_environment: Name of the development environment in
      `gcp/environments.yaml`.
    project: Its GCP project, equal to every BigQuery destination project.
  """

  gcp_environment: str
  project: str


def _require_writable(
    kind: str, name: str, detail: _BaseEnvironmentDetail
) -> None:
  """Refuses an environment that is not `development` or is `reference`."""
  if not detail.is_writable:
    raise EnvironmentGuardError(
        f"{kind} {name!r} is not a development environment"
        f" (development={detail.development},"
        f" reference={detail.reference}). {WRITABLE_ENVIRONMENT_RULE}"
    )


def _resolve_databricks_environment(
    environments_file: str | pathlib.Path,
    environment: str,
    environ: Mapping[str, str],
) -> tuple[pathlib.Path, EnvironmentsConfig, DatabricksEnvironmentMatch]:
  """Resolves `environment` (name or profile); any failure refuses."""
  root, config = load_source_environments(environments_file, environ=environ)
  match = config.find_databricks_environment(environment)
  if match is None:
    raise EnvironmentGuardError(
        f"No Databricks system in {environments_file} matches environment or"
        f" profile {environment!r}."
    )
  _require_writable("Environment", match.name, match.detail)
  return root, config, match


def verify_source_environment(
    *,
    environments_file: str | pathlib.Path,
    environment: str,
    environ: Mapping[str, str],
) -> str:
  """Verifies that `environment` is a development source environment.

  Used when no Databricks destination resolves the environment, so that
  `--environment` is checked on the source side for every load.

  Args:
    environments_file: Path to `<project>/source/environments.yaml`.
    environment: Environment name or Databricks CLI profile.
    environ: Process environment.

  Returns:
    The name of the development environment.

  Raises:
    EnvironmentGuardError: If the file cannot be read, nothing matches
      `environment`, or the environment is not writable.
  """
  _, config = load_source_environments(environments_file, environ=environ)
  detail = config.root.get(environment)
  name = environment
  if detail is None:
    match = config.find_databricks_environment(environment)
    if match is None:
      raise EnvironmentGuardError(
          f"No environment in {environments_file} matches environment or"
          f" profile {environment!r}."
      )
    name, detail = match.name, match.detail
  _require_writable("Environment", name, detail)
  return name


def _require_suffix(match: DatabricksEnvironmentMatch) -> str:
  """Returns the development system's catalog suffix; refuses without one."""
  suffix = match.system.validation_catalog_suffix
  if not suffix:
    raise EnvironmentGuardError(
        f"Databricks system {match.system.account_id!r} of environment"
        f" {match.name!r} has no validationCatalogSuffix, so the loader"
        " cannot tell which catalogs are safe to write. Ask the user to set"
        " one in source/environments.yaml."
    )
  return suffix


def _check_catalog_suffixes(
    catalogs: Collection[str], suffix: str, environment: str
) -> None:
  """Refuses a catalog that does not end with `suffix` (case-insensitive)."""
  for catalog in catalogs:
    if len(catalog) <= len(suffix) or not catalog.lower().endswith(
        suffix.lower()
    ):
      raise EnvironmentGuardError(
          f"Databricks catalog {catalog!r} is not a suffixed catalog of"
          f" environment {environment!r}: it must end with its"
          f" validationCatalogSuffix {suffix!r}, after a non-empty name."
      )


def _check_non_dev_catalogs(
    catalogs: Collection[str],
    dev: _AccountInventory,
    non_dev: Mapping[str, list[_AccountInventory]],
    environment: str,
) -> None:
  """Refuses a catalog that only non-development account files list."""
  for catalog in catalogs:
    key = catalog.lower()
    if key in dev.catalogs:
      continue
    owners = sorted(
        name
        for name, inventories in non_dev.items()
        if any(key in inventory.catalogs for inventory in inventories)
    )
    if owners:
      raise EnvironmentGuardError(
          f"Databricks catalog {catalog!r} belongs to non-development"
          f" environment(s) {', '.join(owners)}, not to environment"
          f" {environment!r}. {WRITABLE_ENVIRONMENT_RULE}"
      )


def _allowed_hosts(
    dev: _AccountInventory,
    non_dev: Mapping[str, list[_AccountInventory]],
    environment: str,
) -> frozenset[str]:
  """Returns the dev system's hosts minus every non-dev system's hosts."""
  non_dev_hosts: set[str] = set()
  for inventories in non_dev.values():
    for inventory in inventories:
      non_dev_hosts |= inventory.hosts
  allowed = dev.hosts - non_dev_hosts
  if not allowed:
    shared = sorted(dev.hosts & non_dev_hosts)
    raise EnvironmentGuardError(
        f"No workspace of environment {environment!r} is left after removing"
        " the workspaces that non-development environments also list"
        f" ({', '.join(shared) or 'none listed'}). Ask the user for a"
        " development-only workspace."
    )
  return allowed


def _lookup_profile_host(
    profile: str, lookup: Callable[[str], str | None]
) -> str:
  """Returns the profile's host; any lookup failure refuses."""
  try:
    host = lookup(profile)
  except Exception as e:
    # The lookup builds a Databricks SDK client, which raises many unrelated
    # exception types; every one of them must refuse the load.
    raise EnvironmentGuardError(
        f"Cannot determine the host of Databricks CLI profile {profile!r}:"
        f" {e}; check `databricks auth profiles`."
    ) from e
  if not host:
    raise EnvironmentGuardError(
        f"Cannot determine the host of Databricks CLI profile {profile!r};"
        " check `databricks auth profiles`."
    )
  return host


def verify_databricks_target(
    *,
    environments_file: str | pathlib.Path,
    environment: str,
    catalogs: Collection[str],
    profile_host_lookup: Callable[[str], str | None],
    environ: Mapping[str, str],
) -> VerifiedDatabricksTarget:
  """Verifies that the Databricks target is the development environment.

  Args:
    environments_file: Path to `<project>/source/environments.yaml`.
    environment: Environment name or Databricks CLI profile.
    catalogs: Databricks catalogs the loader will write to.
    profile_host_lookup: Returns the workspace host of a Databricks CLI profile,
      or `None` if it is unknown.
    environ: Process environment.

  Returns:
    The verified target. The profile is the system's `profile`, else the
    environment name.

  Raises:
    EnvironmentGuardError: If the environment cannot be resolved or is not
      writable, it has no catalog suffix, a catalog lacks the suffix or belongs
      only to a non-development environment, an environment variable could
      override the profile, or the profile's host is not one of its
      development workspaces.
  """
  root, config, match = _resolve_databricks_environment(
      environments_file, environment, environ
  )
  suffix = _require_suffix(match)
  _check_catalog_suffixes(catalogs, suffix, match.name)
  dev = _read_account(
      databricks_account_file(root, match.name, match.system.account_id)
  )
  non_dev = _non_dev_inventories(root, config)
  _check_non_dev_catalogs(catalogs, dev, non_dev, match.name)

  profile = match.system.profile or match.name
  check_databricks_env_overrides(environ, profile)
  allowed_hosts = _allowed_hosts(dev, non_dev, match.name)
  profile_host = _lookup_profile_host(profile, profile_host_lookup)
  if normalize_host(profile_host) not in allowed_hosts:
    raise EnvironmentGuardError(
        f"Databricks CLI profile {profile!r} points at {profile_host}, which"
        f" is not a development workspace of environment {match.name!r}"
        f" (allowed: {', '.join(sorted(allowed_hosts))})."
    )
  return VerifiedDatabricksTarget(
      environment=match.name,
      profile=profile,
      host=profile_host.strip(),
      validation_catalog_suffix=suffix,
      catalogs=frozenset(catalog.lower() for catalog in catalogs),
  )


def _select_gcp_environment(
    gcp_config: GcpEnvironmentsConfig,
    gcp_environments_file: str | pathlib.Path,
    gcp_environment: str | None,
) -> tuple[str, GcpEnvironmentDetail]:
  """Returns `gcp_environment`, else the single writable GCP environment."""
  if gcp_environment:
    detail = gcp_config.root.get(gcp_environment)
    if detail is None:
      raise EnvironmentGuardError(
          f"GCP environment {gcp_environment!r} is not in"
          f" {gcp_environments_file}."
      )
    return gcp_environment, detail
  writable = [
      (name, detail)
      for name, detail in gcp_config.root.items()
      if detail.is_writable
  ]
  if len(writable) != 1:
    raise EnvironmentGuardError(
        "Expected exactly one development GCP environment in"
        f" {gcp_environments_file}, found {len(writable)}"
        f" ({', '.join(name for name, _ in writable) or 'none'}); pass"
        " --gcp-environment to choose one."
    )
  return writable[0]


def verify_bigquery_target(
    *,
    gcp_environments_file: str | pathlib.Path,
    gcp_environment: str | None = None,
    projects: Collection[str],
    environ: Mapping[str, str],
) -> VerifiedBigQueryTarget:
  """Verifies that every BigQuery project is the development GCP project.

  Args:
    gcp_environments_file: Path to `<project>/gcp/environments.yaml`.
    gcp_environment: Name of the GCP environment to load into; when `None` or
      empty, the single writable environment in `gcp_environments_file` is
      selected.
    projects: BigQuery projects the loader will write to.
    environ: Process environment.

  Returns:
    The verified target.

  Raises:
    EnvironmentGuardError: If the file cannot be read, the GCP environment
      cannot be chosen or is not writable, it or any non-development GCP
      environment has no project (`project` or `bqms.project`), a project
      differs from it, or a non-development GCP environment uses the same
      project.
  """
  gcp_config = load_gcp_environments(gcp_environments_file, environ=environ)
  name, detail = _select_gcp_environment(
      gcp_config, gcp_environments_file, gcp_environment
  )
  _require_writable("GCP environment", name, detail)
  project = detail.resolved_project
  if not project:
    raise EnvironmentGuardError(
        f"GCP environment {name!r} sets neither project nor"
        " bqms.project in gcp/environments.yaml."
    )
  for other_project in sorted(set(projects)):
    if other_project != project:
      raise EnvironmentGuardError(
          f"BigQuery project {other_project!r} differs from the project"
          f" {project!r} of development GCP environment {name!r}."
      )
  missing_project = sorted(
      other_name
      for other_name, other in gcp_config.root.items()
      if not other.is_writable and other.resolved_project is None
  )
  if missing_project:
    raise EnvironmentGuardError(
        "Non-development GCP environment(s)"
        f" {', '.join(missing_project)} in gcp/environments.yaml do not set"
        " project, so the loader cannot verify that the development GCP"
        " project is not shared with them."
    )
  shared_with = sorted(
      other_name
      for other_name, other in gcp_config.root.items()
      if not other.is_writable and other.resolved_project == project
  )
  if shared_with:
    raise EnvironmentGuardError(
        f"GCP project {project!r} is also used by non-development"
        f" environment(s) {', '.join(shared_with)}, so it cannot be proven to"
        " be development-only."
    )
  return VerifiedBigQueryTarget(gcp_environment=name, project=project)
