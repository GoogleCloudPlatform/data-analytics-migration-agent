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

"""Configuration parser and matcher for the Table Mapping Framework."""

from collections.abc import Collection, Mapping, Sequence
import dataclasses
import pathlib
import re
from typing import Any, ClassVar, Literal

import pydantic
import yaml

_CASING_FUNCTIONS = {
    "UPPERCASE": lambda x: str(x).upper(),
    "LOWERCASE": lambda x: str(x).lower(),
}
_HIERARCHY_KEYS: tuple[str, ...] = (
    "database",
    "schema",
    "relation",
    "attribute",
)
_RELATION_NAME_KEYS: tuple[str, ...] = ("database", "schema", "relation")
CONFIG_FILE_GLOB = "*.config.yaml"
# Key of the output of `Config.apply_attribute_rules` that holds the column
# type set by a matching attribute rule's `type` (absent when no rule sets it).
OVERRIDE_TYPE_KEY = "override_type"
# Internal bookkeeping key: target properties defaulted from an `external`,
# `biglake*`, or `location` block, mapped to their origin so a later rule can
# clear or override them selectively.
_EXTERNAL_DEFAULTS_KEY = "_external_defaults"
_DefaultOrigin = Literal["external", "biglake", "location"]
_LAKEHOUSE_EXTERNAL_ARCHITECTURE = "lakehouse_external"
# Java/RE2 replacement syntax used by BQMS `replaceWith`: `\x` escapes, `$1`
# numbered groups and `${name}` named groups.
_JAVA_REPLACEMENT_TOKEN = re.compile(r"\\(.)|\$(\d+)|\$\{(\w+)\}", re.DOTALL)


def _interpolate(template: str, context: Mapping[str, str]) -> str:
  """Replaces ${key} placeholders in template with values from context."""
  result = template
  for ctx_key, ctx_val in context.items():
    if ctx_val is not None:
      result = result.replace(f"${{{ctx_key}}}", str(ctx_val))
  return result


def _apply_case_map(
    output: dict[str, Any], case_map: Mapping[str, str] | None
) -> None:
  """Applies a mapping of `{field: case_rule}` in place onto `output`."""
  if not case_map:
    return
  for key, case_rule in case_map.items():
    if key in output and output[key] is not None:
      casing_fn = _CASING_FUNCTIONS.get(case_rule)
      if casing_fn:
        output[key] = casing_fn(output[key])


def _expand_java_replacement(template: str, match: re.Match[str]) -> str:
  """Expands a Java-style `replaceWith` template for one regex match."""

  def _expand_token(token: re.Match[str]) -> str:
    escaped, group_number, group_name = token.groups()
    if escaped is not None:
      return escaped
    group = match.group(
        int(group_number) if group_number is not None else group_name
    )
    return group or ""

  return _JAVA_REPLACEMENT_TOKEN.sub(_expand_token, template)


class MatchCondition(pydantic.BaseModel):
  """Conditions for matching a source schema object."""

  all: bool | None = None
  database: str | None = pydantic.Field(
      default=None,
      validation_alias=pydantic.AliasChoices("database", "db"),
  )
  schema_: str | None = pydantic.Field(default=None, alias="schema")
  relation: str | None = None
  attribute: str | None = None
  uri: str | None = None

  database_regex: str | None = pydantic.Field(
      default=None,
      alias="databaseRegex",
      validation_alias=pydantic.AliasChoices(
          "databaseRegex", "database_regex", "dbRegex", "db_regex"
      ),
  )
  schema_regex: str | None = pydantic.Field(
      default=None,
      alias="schemaRegex",
      validation_alias=pydantic.AliasChoices("schemaRegex", "schema_regex"),
  )
  relation_regex: str | None = pydantic.Field(
      default=None,
      alias="relationRegex",
      validation_alias=pydantic.AliasChoices("relationRegex", "relation_regex"),
  )
  attribute_regex: str | None = pydantic.Field(
      default=None,
      alias="attributeRegex",
      validation_alias=pydantic.AliasChoices(
          "attributeRegex", "attribute_regex"
      ),
  )
  uri_regex: str | None = pydantic.Field(
      default=None,
      alias="uriRegex",
      validation_alias=pydantic.AliasChoices("uriRegex", "uri_regex"),
  )

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")

  @pydantic.model_validator(mode="before")
  @classmethod
  def parse_short_syntax(cls, raw_data: object) -> object:
    """Parses BQMS short-syntax dot-separated string matchers."""
    if not isinstance(raw_data, str):
      return raw_data
    parts = raw_data.split(".")
    if any(not part for part in parts):
      raise ValueError(
          f"Invalid short-syntax match string '{raw_data}': empty identifier"
          " part."
      )
    if 1 <= len(parts) <= len(_HIERARCHY_KEYS):
      return dict(zip(_HIERARCHY_KEYS, parts))
    raise ValueError(
        f"Invalid short-syntax match string '{raw_data}': expected 1 to 4 "
        f"dot-separated parts, got {len(parts)}."
    )

  @pydantic.field_validator(
      "database_regex",
      "schema_regex",
      "relation_regex",
      "attribute_regex",
      "uri_regex",
  )
  @classmethod
  def validate_regex(cls, regex_pattern: str | None) -> str | None:
    """Validates that the regular expression is a valid pattern."""
    if regex_pattern is not None:
      try:
        re.compile(regex_pattern)
      except re.error as e:
        raise ValueError(
            f"Invalid regular expression syntax '{regex_pattern}': {e}"
        ) from e
    return regex_pattern

  def is_match(self, context: Mapping[str, str]) -> bool:
    """Evaluates if the context matches the MatchCondition.

    Args:
      context: A dictionary containing the source object attributes to match
        against (e.g., 'database', 'schema', 'relation', 'attribute', 'uri').

    Returns:
      True if all defined match conditions align with the context.
    """
    exact_checks = [
        (self.database, context.get("database")),
        (self.schema_, context.get("schema")),
        (self.relation, context.get("relation")),
        (self.attribute, context.get("attribute")),
        (self.uri, context.get("uri")),
    ]
    if any(
        expected is not None and expected != actual
        for expected, actual in exact_checks
    ):
      return False

    regex_checks = [
        (self.database_regex, context.get("database", "")),
        (self.schema_regex, context.get("schema", "")),
        (self.relation_regex, context.get("relation", "")),
        (self.attribute_regex, context.get("attribute", "")),
    ]
    for pattern, val in regex_checks:
      if pattern and not re.fullmatch("(?i)" + pattern, val or ""):
        return False

    if self.uri_regex is not None:
      uri_val = context.get("uri")
      if not uri_val or not re.fullmatch("(?i)" + self.uri_regex, uri_val):
        return False

    if self.all is not None and not self.all:
      return False

    return True


class PartitionSimple(pydantic.BaseModel):
  """Simple partition column modifications (add or remove)."""

  add: list[str] | None = None
  remove: list[str] | None = None


class PartitionConfig(pydantic.BaseModel):
  """Table partitioning configuration."""

  simple: PartitionSimple | None = None


class ClusteringConfig(pydantic.BaseModel):
  """Table clustering configuration."""

  add: list[str] | None = None
  remove: list[str] | None = None


class ExternalLocationsConfig(pydantic.BaseModel):
  """BQMS external table location configuration."""

  locations: list[str] | None = None
  location_expression: str | None = None
  format: str | None = None
  properties: dict[str, str] | None = None
  connection_id: str | None = None
  table_format: Literal["ICEBERG"] | None = None

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")


class BigLakeIcebergConfig(pydantic.BaseModel):
  """BigLake Iceberg table destination configuration.

  BigLake Iceberg tables use the 3-part `<catalog>.<namespace>.<table>`
  identifier as `targetName`; `project` is optional and accepted for
  compatibility with configurations that record the hosting GCP project.
  """

  FORMAT: ClassVar[str] = "iceberg"

  project: str | None = None
  catalog: str
  namespace: str
  table: str

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")

  def name_parts(self) -> tuple[str, str, str]:
    """Returns the (database, schema, relation) templates for this target."""
    return (self.catalog, self.namespace, self.table)


class BigLakeHiveConfig(pydantic.BaseModel):
  """BigLake Hive table destination configuration.

  BigLake Hive tables use the 3-part `<catalog>.<database>.<table>` identifier
  as `targetName`; `project` is optional and accepted for compatibility with
  configurations that record the hosting GCP project.
  """

  FORMAT: ClassVar[str] = "hive"

  project: str | None = None
  catalog: str
  database: str
  table: str

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")

  def name_parts(self) -> tuple[str, str, str]:
    """Returns the (database, schema, relation) templates for this target."""
    return (self.catalog, self.database, self.table)


class BigLakeDeltaConfig(pydantic.BaseModel):
  """BigLake Delta table destination configuration."""

  FORMAT: ClassVar[str] = "delta"

  project: str
  dataset: str
  table: str

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")

  def name_parts(self) -> tuple[str, str, str]:
    """Returns the (database, schema, relation) templates for this target."""
    return (self.project, self.dataset, self.table)


class LocationConfig(pydantic.BaseModel):
  """Cloud Storage location destination configuration."""

  uri: str

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")


class RuleBlock(pydantic.BaseModel):
  """A mapping rule block (database, schema, relation, or attribute level)."""

  match: MatchCondition | None = pydantic.Field(
      default=None,
      validation_alias=pydantic.AliasChoices("match", "key"),
  )
  output_name: dict[str, str] | str | None = pydantic.Field(
      default=None, alias="outputName"
  )
  biglake_iceberg: BigLakeIcebergConfig | None = pydantic.Field(
      default=None, alias="biglakeIceberg"
  )
  biglake_hive: BigLakeHiveConfig | None = pydantic.Field(
      default=None, alias="biglakeHive"
  )
  biglake_delta: BigLakeDeltaConfig | None = pydantic.Field(
      default=None, alias="biglakeDelta"
  )
  location: LocationConfig | None = None
  # tablemap-only: BQMS configures casing only under `global`.
  case: dict[str, str] | str | None = None

  # Type mapping
  type: str | None = None

  # tablemap-only extensions (BQMS does not accept them).
  target_architecture: str | None = None
  target_format: str | None = None
  gcs_data_path: str | None = None

  # Native BQMS properties
  partition: PartitionConfig | None = None
  clustering: ClusteringConfig | None = None
  external: ExternalLocationsConfig | bool | None = None

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")

  @pydantic.model_validator(mode="after")
  def validate_destinations(self) -> "RuleBlock":
    """Validates destination exclusivity and `location` property conflicts."""
    destinations = [
        self.output_name,
        self.biglake_iceberg,
        self.biglake_hive,
        self.biglake_delta,
        self.location,
    ]
    if sum(dest is not None for dest in destinations) > 1:
      raise ValueError(
          "At most one destination (outputName, biglakeIceberg, biglakeHive,"
          " biglakeDelta, or location) may be specified per rule"
      )
    has_external_locations = (
        isinstance(self.external, ExternalLocationsConfig)
        and self.external.locations is not None
    )
    is_external_false = isinstance(self.external, bool) and not self.external
    if self.location is not None and (
        self.gcs_data_path is not None
        or has_external_locations
        or is_external_false
    ):
      raise ValueError(
          "location cannot be combined with gcs_data_path, external.locations,"
          " or external: false on the same rule"
      )
    return self

  def _apply_output_name(
      self,
      output: dict[str, Any],
      name_context: Mapping[str, str],
      default_target_key: str = "relation",
  ) -> None:
    if isinstance(self.output_name, str):
      output[default_target_key] = _interpolate(self.output_name, name_context)
    elif isinstance(self.output_name, dict):
      for key, value in self.output_name.items():
        # BQMS outputName.alias sets a SQL query alias rather than a target
        # object identifier, so it does not map to a tablemap target key.
        if key == "alias":
          continue
        if value is not None:
          output[key] = _interpolate(value, name_context)
    elif (biglake := self.biglake) is not None:
      for key, part in zip(_RELATION_NAME_KEYS, biglake.name_parts()):
        output[key] = _interpolate(part, name_context)

  def _apply_rule_casing(
      self,
      output: dict[str, Any],
      default_target_key: str = "relation",
  ) -> None:
    if isinstance(self.case, str):
      casing_fn = _CASING_FUNCTIONS.get(self.case)
      if casing_fn and output.get(default_target_key) is not None:
        output[default_target_key] = casing_fn(output[default_target_key])
    elif isinstance(self.case, dict):
      _apply_case_map(output, self.case)

  def _apply_type(self, output: dict[str, Any]) -> None:
    if self.type:
      output["type"] = self.type
      output[OVERRIDE_TYPE_KEY] = self.type

  @property
  def biglake(
      self,
  ) -> BigLakeIcebergConfig | BigLakeHiveConfig | BigLakeDeltaConfig | None:
    """Returns the configured BigLake destination model, if any."""
    return self.biglake_iceberg or self.biglake_hive or self.biglake_delta

  def _clear_biglake_defaults_for_native_rename(
      self, output: dict[str, Any], ext_defaults: dict[str, _DefaultOrigin]
  ) -> None:
    """Clears `biglake*` architecture/format defaults on a native rename."""
    if not self.sets_names or self.biglake is not None:
      return
    for field in ("target_architecture", "target_format"):
      if not getattr(self, field) and ext_defaults.get(field) == "biglake":
        output.pop(field, None)
        ext_defaults.pop(field, None)

  def _apply_explicit_target_fields(
      self, output: dict[str, Any], ext_defaults: dict[str, _DefaultOrigin]
  ) -> None:
    if self.target_architecture:
      output["target_architecture"] = self.target_architecture
      ext_defaults.pop("target_architecture", None)
    if self.target_format:
      output["target_format"] = self.target_format
      ext_defaults.pop("target_format", None)

  def _apply_biglake_defaults(
      self, output: dict[str, Any], ext_defaults: dict[str, _DefaultOrigin]
  ) -> None:
    if (biglake := self.biglake) is None:
      return
    if not self.target_architecture:
      output["target_architecture"] = _LAKEHOUSE_EXTERNAL_ARCHITECTURE
      ext_defaults["target_architecture"] = "biglake"
    if not self.target_format:
      output["target_format"] = biglake.FORMAT
      ext_defaults["target_format"] = "biglake"

  def _apply_gcs_location(
      self,
      output: dict[str, Any],
      context: Mapping[str, str],
      ext_defaults: dict[str, _DefaultOrigin],
  ) -> None:
    raw_gcs_path = self.gcs_data_path or (
        self.location.uri if self.location is not None else None
    )
    if raw_gcs_path is None:
      return
    interpolated_path = _interpolate(raw_gcs_path, context)
    output["gcs_data_path"] = interpolated_path
    output["external_locations"] = [interpolated_path]
    if self.gcs_data_path:
      ext_defaults.pop("gcs_data_path", None)
    else:
      ext_defaults["gcs_data_path"] = "location"

  def _apply_target_properties(
      self, output: dict[str, Any], context: Mapping[str, str]
  ) -> None:
    ext_defaults: dict[str, _DefaultOrigin] = output.setdefault(
        _EXTERNAL_DEFAULTS_KEY, {}
    )
    self._clear_biglake_defaults_for_native_rename(output, ext_defaults)
    self._apply_explicit_target_fields(output, ext_defaults)
    self._apply_biglake_defaults(output, ext_defaults)
    self._apply_gcs_location(output, context, ext_defaults)

  def _apply_bqms_properties(
      self, output: dict[str, Any], context: Mapping[str, str]
  ) -> None:
    if self.partition:
      output["partition"] = self.partition.model_dump(exclude_none=True)
    if self.clustering:
      output["clustering"] = self.clustering.model_dump(exclude_none=True)
    if isinstance(self.external, ExternalLocationsConfig):
      ext_defaults: dict[str, _DefaultOrigin] = output.setdefault(
          _EXTERNAL_DEFAULTS_KEY, {}
      )
      ext_dump = self.external.model_dump(exclude_none=True)
      if self.external.locations is not None:
        interpolated_locs = [
            _interpolate(loc, context) for loc in self.external.locations
        ]
        ext_dump["locations"] = interpolated_locs
        output["external_locations"] = interpolated_locs
        if not self.gcs_data_path and interpolated_locs:
          output["gcs_data_path"] = interpolated_locs[0]
          ext_defaults["gcs_data_path"] = "external"
      output["external"] = ext_dump
      if self.external.table_format == "ICEBERG":
        if not self.target_architecture:
          output["target_architecture"] = _LAKEHOUSE_EXTERNAL_ARCHITECTURE
          ext_defaults["target_architecture"] = "external"
        if not self.target_format:
          output["target_format"] = "iceberg"
          ext_defaults["target_format"] = "external"
      elif self.external.format:
        if not self.target_architecture:
          output["target_architecture"] = _LAKEHOUSE_EXTERNAL_ARCHITECTURE
          ext_defaults["target_architecture"] = "external"
        if not self.target_format:
          output["target_format"] = self.external.format.lower()
          ext_defaults["target_format"] = "external"
    elif isinstance(self.external, bool) and not self.external:
      output.pop("external", None)
      output.pop("external_locations", None)
      ext_defaults = output.pop(_EXTERNAL_DEFAULTS_KEY, {})
      if not self.gcs_data_path and "gcs_data_path" in ext_defaults:
        output.pop("gcs_data_path", None)
      if not self.target_architecture and "target_architecture" in ext_defaults:
        output.pop("target_architecture", None)
      if not self.target_format and "target_format" in ext_defaults:
        output.pop("target_format", None)

  @property
  def sets_names(self) -> bool:
    """Whether this rule changes target names."""
    return (
        self.output_name is not None
        or self.biglake is not None
        or self.case is not None
    )

  def apply_transformations(
      self,
      context: Mapping[str, str],
      global_config: "GlobalConfig | None" = None,
      default_target_key: str = "relation",
  ) -> dict[str, Any]:
    """Applies output transformations to the context.

    Global name transformations (`global.case`, `global.outputName`) are applied
    first, as in BQMS, so this rule's explicit `outputName` values keep their
    casing and its `${...}` references see the globally transformed names.

    Args:
      context: The source context dictionary.
      global_config: Optional global configuration containing casing rules.
      default_target_key: Target key when outputName or case is a string.

    Returns:
      A new dictionary representing the transformed target context.
    """
    name_context: dict[str, Any] = dict(context)
    if global_config:
      global_config.name_transforms().apply(name_context, _HIERARCHY_KEYS)
    output: dict[str, Any] = dict(name_context)
    self.apply_into(
        output,
        context,
        default_target_key=default_target_key,
        name_context=name_context,
    )
    output.pop(_EXTERNAL_DEFAULTS_KEY, None)
    return output

  def apply_name_into(
      self,
      output: dict[str, Any],
      name_context: Mapping[str, str],
      default_target_key: str = "relation",
  ) -> None:
    """Applies this rule's `outputName` and rule-level `case` onto `output`.

    Args:
      output: Mutable dictionary of relation or attribute values.
      name_context: Names used for `${...}` templates (BQMS resolves them to the
        source names after global name transformations).
      default_target_key: Key updated when `outputName` or `case` is a string.
    """
    self._apply_output_name(
        output, name_context, default_target_key=default_target_key
    )
    self._apply_rule_casing(output, default_target_key=default_target_key)

  def apply_properties_into(
      self, output: dict[str, Any], source_context: Mapping[str, str]
  ) -> None:
    """Applies this rule's non-name properties (type, target, BQMS) in place.

    Args:
      output: Mutable dictionary of accumulated relation or attribute values.
      source_context: Immutable source identifiers used for `${...}` templates.
    """
    self._apply_type(output)
    self._apply_target_properties(output, source_context)
    self._apply_bqms_properties(output, source_context)

  def apply_into(
      self,
      output: dict[str, Any],
      source_context: Mapping[str, str],
      default_target_key: str = "relation",
      name_context: Mapping[str, str] | None = None,
  ) -> None:
    """Applies this rule's transformations in-place onto `output`.

    Args:
      output: Mutable dictionary of accumulated relation or attribute values.
      source_context: Immutable source identifiers used for `${...}` templates.
      default_target_key: Key updated when `outputName` or `case` is a string.
      name_context: Names used for `${...}` templates in `outputName` (defaults
        to `source_context`).
    """
    self.apply_name_into(
        output,
        source_context if name_context is None else name_context,
        default_target_key=default_target_key,
    )
    self.apply_properties_into(output, source_context)


class RegexReplacement(pydantic.BaseModel):
  """BQMS `replace` entry: an RE2 `regex` and a Java-style `replaceWith`."""

  match: str = pydantic.Field(
      validation_alias=pydantic.AliasChoices("match", "regex")
  )
  replace_with: str = pydantic.Field(alias="replaceWith")

  model_config = pydantic.ConfigDict(populate_by_name=True)

  @pydantic.field_validator("match")
  @classmethod
  def validate_regex(cls, regex_pattern: str) -> str:
    """Validates that the regular expression is a valid pattern."""
    try:
      re.compile(regex_pattern)
    except re.error as e:
      raise ValueError(
          f"Invalid regular expression syntax '{regex_pattern}': {e}"
      ) from e
    return regex_pattern

  def apply(self, name: str) -> str:
    """Replaces every match in `name`, like Java `Matcher.replaceAll`."""
    return re.sub(
        self.match,
        lambda m: _expand_java_replacement(self.replace_with, m),
        name,
    )


class ObjectNameTransformation(pydantic.BaseModel):
  """BQMS `global.outputName.<object>` block: `case` and `replace`."""

  case: Literal["UPPERCASE", "LOWERCASE"] | None = None
  replace: list[RegexReplacement] | None = None


@dataclasses.dataclass
class GlobalNameTransforms:
  """Global name changes BQMS applies before any name rule, per name key.

  Attributes:
    replace: Regex replacements per key, applied in order before casing.
    case: Case rule (`UPPERCASE` / `LOWERCASE`) per key.
  """

  replace: dict[str, list[RegexReplacement]] = dataclasses.field(
      default_factory=dict
  )
  case: dict[str, str] = dataclasses.field(default_factory=dict)

  def add(
      self,
      keys: Collection[str],
      case: str | None = None,
      replace: Sequence[RegexReplacement] | None = None,
  ) -> None:
    """Adds a case rule (overriding earlier ones) and replacements to `keys`."""
    for key in keys:
      if replace:
        self.replace.setdefault(key, []).extend(replace)
      if case:
        self.case[key] = case

  def update(self, other: "GlobalNameTransforms") -> None:
    """Merges `other` (from a later config file) into these transforms."""
    for key, replacements in other.replace.items():
      self.add((key,), replace=replacements)
    self.case.update(other.case)

  def apply(self, values: dict[str, Any], keys: Collection[str]) -> None:
    """Applies the replacements, then the casing, to `keys` of `values`."""
    for key in keys:
      value = values.get(key)
      if value is None:
        continue
      name = str(value)
      for replacement in self.replace.get(key, ()):
        name = replacement.apply(name)
      casing_fn = _CASING_FUNCTIONS.get(self.case.get(key, ""))
      values[key] = casing_fn(name) if casing_fn else name


class GlobalOutputNameConfig(pydantic.BaseModel):
  """`global.outputName` block of `experimental_object_rewriter`.

  BQMS accepts a `{case, replace}` block per object type (`all`, `database`,
  `schema`, `relation`, `attribute`, ...). tablemap also accepts a list of
  rules per section (tablemap-only), evaluated before that section's rules.
  """

  all: ObjectNameTransformation | None = None
  database: list[RuleBlock] | ObjectNameTransformation = pydantic.Field(
      default_factory=list
  )
  schema_rules: list[RuleBlock] | ObjectNameTransformation = pydantic.Field(
      default_factory=list, alias="schema"
  )
  relation: list[RuleBlock] | ObjectNameTransformation = pydantic.Field(
      default_factory=list
  )
  attribute: list[RuleBlock] | ObjectNameTransformation = pydantic.Field(
      default_factory=list
  )

  # Object types without tables.yaml targets (function, sequence, ...).
  model_config = pydantic.ConfigDict(populate_by_name=True, extra="allow")

  def section_blocks(self) -> list[tuple[str, ObjectNameTransformation]]:
    """Returns `(name_key, block)` for each `{case, replace}` section block."""
    sections = (
        ("database", self.database),
        ("schema", self.schema_rules),
        ("relation", self.relation),
        ("attribute", self.attribute),
    )
    return [
        (key, block)
        for key, block in sections
        if isinstance(block, ObjectNameTransformation)
    ]


class GlobalConfig(pydantic.BaseModel):
  """Global configuration options."""

  case: dict[str, str] | None = None
  type_convert: dict[str, str | dict[str, Any]] | None = pydantic.Field(
      default=None, alias="typeConvert"
  )
  output_name: GlobalOutputNameConfig | None = pydantic.Field(
      default=None, alias="outputName"
  )

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="allow")

  def name_transforms(self) -> GlobalNameTransforms:
    """Returns the global name changes of this block, per name key.

    `all` applies first so that object-specific settings override it, as in
    BQMS `CaseTransformationSpec` and `OutputNameTransformationSpec`.
    """
    transforms = GlobalNameTransforms()
    if self.case:
      transforms.add(_HIERARCHY_KEYS, case=self.case.get("all"))
      for key in _HIERARCHY_KEYS:
        transforms.add((key,), case=self.case.get(key))
    if self.output_name:
      if self.output_name.all:
        transforms.add(
            _HIERARCHY_KEYS,
            case=self.output_name.all.case,
            replace=self.output_name.all.replace,
        )
      for key, block in self.output_name.section_blocks():
        transforms.add((key,), case=block.case, replace=block.replace)
    return transforms


def _validate_short_syntax_matches(
    raw_rules: object, expected_parts: int, section_name: str
) -> None:
  """Validates dot-part count for short-syntax string matchers in a section."""
  if not isinstance(raw_rules, list):
    return
  for item in raw_rules:
    if not isinstance(item, dict):
      continue
    raw_match = item.get("match", item.get("key"))
    if isinstance(raw_match, str):
      parts = raw_match.split(".")
      if len(parts) != expected_parts or any(not part for part in parts):
        raise ValueError(
            f"Short-syntax match '{raw_match}' in '{section_name}' must have "
            f"exactly {expected_parts} dot-separated part(s)."
        )


class Config(pydantic.BaseModel):
  """Root configuration object representing tables.config.yaml."""

  type: Literal["object_rewriter", "experimental_object_rewriter"] = (
      "object_rewriter"
  )
  global_config: GlobalConfig | None = pydantic.Field(
      default=None, alias="global"
  )
  database: list[RuleBlock] = pydantic.Field(default_factory=list)
  schema_rules: list[RuleBlock] = pydantic.Field(
      default_factory=list, alias="schema"
  )
  relation: list[RuleBlock] = pydantic.Field(default_factory=list)
  attribute: list[RuleBlock] = pydantic.Field(default_factory=list)

  model_config = pydantic.ConfigDict(populate_by_name=True, extra="forbid")

  @pydantic.model_validator(mode="before")
  @classmethod
  def validate_section_short_syntax(cls, raw_data: object) -> object:
    """Validates short-syntax match part counts per rule section."""
    if not isinstance(raw_data, dict):
      return raw_data
    for expected_parts, section in enumerate(_HIERARCHY_KEYS, start=1):
      _validate_short_syntax_matches(
          raw_data.get(section), expected_parts, section
      )
    global_block = raw_data.get("global")
    if isinstance(global_block, dict):
      out_name = global_block.get("outputName")
      if isinstance(out_name, dict):
        for expected_parts, section in enumerate(_HIERARCHY_KEYS, start=1):
          _validate_short_syntax_matches(
              out_name.get(section),
              expected_parts,
              f"global.outputName.{section}",
          )
    return raw_data

  def _rules_for_section(
      self,
      attr_name: Literal["database", "schema_rules", "relation", "attribute"],
  ) -> list[RuleBlock]:
    rules: list[RuleBlock] = []
    if self.global_config and self.global_config.output_name:
      global_rules = getattr(self.global_config.output_name, attr_name)
      if isinstance(global_rules, list):
        rules.extend(global_rules)
    rules.extend(getattr(self, attr_name))
    return rules

  def all_database_rules(self) -> list[RuleBlock]:
    """Returns all database-level rules in evaluation order."""
    return self._rules_for_section("database")

  def all_schema_rules(self) -> list[RuleBlock]:
    """Returns all schema-level rules in evaluation order."""
    return self._rules_for_section("schema_rules")

  def all_relation_rules(self) -> list[RuleBlock]:
    """Returns all relation-level rules in evaluation order."""
    return self._rules_for_section("relation")

  def all_attribute_rules(self) -> list[RuleBlock]:
    """Returns all attribute-level rules in evaluation order."""
    return self._rules_for_section("attribute")

  def all_rules(self) -> list[RuleBlock]:
    """Returns all database, schema, relation, and attribute rules."""
    return [
        *self.all_database_rules(),
        *self.all_schema_rules(),
        *self.all_relation_rules(),
        *self.all_attribute_rules(),
    ]

  @pydantic.model_validator(mode="after")
  def validate_relation_only_extensions(self) -> "Config":
    """Validates that BigLake and location blocks are only on relation rules."""
    for rule in (
        *self.all_database_rules(),
        *self.all_schema_rules(),
        *self.all_attribute_rules(),
    ):
      if rule.biglake is not None or rule.location is not None:
        raise ValueError(
            "biglakeIceberg, biglakeHive, biglakeDelta, and location are only"
            " supported on relation rules"
        )
    return self

  def _name_context(
      self, context: Mapping[str, str], keys: Collection[str]
  ) -> dict[str, Any]:
    """Returns `context` with the global name transformations of `keys`."""
    name_context: dict[str, Any] = dict(context)
    if self.global_config:
      self.global_config.name_transforms().apply(name_context, keys)
    return name_context

  def apply_relation_rules(self, context: Mapping[str, str]) -> dict[str, Any]:
    """Applies the matching database, schema, and relation rules.

    Target names follow the BQMS output name mapper (`OutputNameMapperImpl`):

    1.  Global name transformations (`global.outputName` replacements, then
        `global.case` / `global.outputName` casing) apply first.
    2.  Exactly one name rule (a rule with `outputName`, `biglakeIceberg`,
        `biglakeHive`, `biglakeDelta`, or `case`) then sets the names: the last
        matching `relation` rule; if none matches, the last matching `schema`
        rule; if none matches, the last matching `database` rule. Name parts it
        does not set keep the names from step 1, and its `${...}` references
        resolve to those names.

    Other properties (type, partition, clustering, external, target
    extensions) of all matching rules apply in order, `database` rules first,
    later rules overriding earlier ones.

    Args:
      context: Source relation context ('database', 'schema', 'relation').

    Returns:
      Transformed relation dictionary.
    """
    name_context = self._name_context(context, _RELATION_NAME_KEYS)
    output: dict[str, Any] = dict(name_context)
    name_rule: tuple[RuleBlock, str] | None = None

    for attr_name, target_key in (
        ("database", "database"),
        ("schema_rules", "schema"),
        ("relation", "relation"),
    ):
      for rule in self._rules_for_section(attr_name):
        if rule.match is None or rule.match.is_match(context):
          rule.apply_properties_into(output, context)
          if rule.sets_names:
            # Later sections are more specific, so they replace earlier ones.
            name_rule = (rule, target_key)

    if name_rule is not None:
      rule, target_key = name_rule
      rule.apply_name_into(output, name_context, default_target_key=target_key)

    output.pop(_EXTERNAL_DEFAULTS_KEY, None)
    return output

  def apply_attribute_rules(self, context: Mapping[str, str]) -> dict[str, Any]:
    """Applies the matching attribute rules.

    As in BQMS, global name transformations of `attribute` apply first, then
    the last matching rule with `outputName` or `case` sets the name. Other
    properties of all matching rules apply in order (last-match-wins).

    Args:
      context: Source attribute context ('database', 'schema', 'relation',
        'attribute', 'type').

    Returns:
      Transformed attribute dictionary.
    """
    name_context = self._name_context(context, ("attribute",))
    output: dict[str, Any] = dict(name_context)
    name_rule: RuleBlock | None = None

    for rule in self.all_attribute_rules():
      if rule.match is None or rule.match.is_match(context):
        rule.apply_properties_into(output, context)
        if rule.sets_names:
          name_rule = rule

    if name_rule is not None:
      name_rule.apply_name_into(
          output, name_context, default_target_key="attribute"
      )

    output.pop(_EXTERNAL_DEFAULTS_KEY, None)
    return output


def load_config(yaml_string: str) -> Config:
  """Parses a YAML string into a Config object."""
  data = yaml.safe_load(yaml_string)
  if not data:
    data = {}
  return Config.model_validate(data)


def load_config_file(cfg_path: pathlib.Path) -> Config:
  """Loads and validates a single *.config.yaml file from disk."""
  try:
    return load_config(cfg_path.read_text(encoding="utf-8"))
  except (yaml.YAMLError, pydantic.ValidationError, ValueError) as e:
    raise ValueError(f"Invalid config file '{cfg_path}': {e}") from e


def merge_configs(configs: Sequence[Config]) -> Config:
  """Combines multiple Config objects in order (later rules override earlier).

  Args:
    configs: Ordered sequence of parsed Config objects to merge.

  Returns:
    A single merged Config object preserving rule evaluation order.
  """
  if not configs:
    return Config(type="object_rewriter")

  name_transforms = GlobalNameTransforms()
  merged_type_convert: dict[str, str | dict[str, Any]] = {}
  db_rules: list[RuleBlock] = []
  schema_rules: list[RuleBlock] = []
  rel_rules: list[RuleBlock] = []
  attr_rules: list[RuleBlock] = []
  # The merged config holds rules of every file, so it is experimental as soon
  # as one file is.
  config_type: Literal["object_rewriter", "experimental_object_rewriter"] = (
      "experimental_object_rewriter"
      if any(cfg.type == "experimental_object_rewriter" for cfg in configs)
      else "object_rewriter"
  )

  for cfg in configs:
    if cfg.global_config:
      name_transforms.update(cfg.global_config.name_transforms())
      if cfg.global_config.type_convert:
        merged_type_convert.update(cfg.global_config.type_convert)
    db_rules.extend(cfg.all_database_rules())
    schema_rules.extend(cfg.all_schema_rules())
    rel_rules.extend(cfg.all_relation_rules())
    attr_rules.extend(cfg.all_attribute_rules())

  global_cfg: GlobalConfig | None = None
  if name_transforms.case or name_transforms.replace or merged_type_convert:
    # The per-key casing is already resolved (`all` expanded, later files
    # winning); the replacements of all files are kept in order.
    replace_blocks = {
        key: ObjectNameTransformation(replace=replacements)
        for key, replacements in name_transforms.replace.items()
    }
    global_cfg = GlobalConfig(
        case=name_transforms.case or None,
        type_convert=merged_type_convert or None,
        output_name=(
            GlobalOutputNameConfig(**replace_blocks) if replace_blocks else None
        ),
    )

  return Config(
      type=config_type,
      global_config=global_cfg,
      database=db_rules,
      schema_rules=schema_rules,
      relation=rel_rules,
      attribute=attr_rules,
  )


def discover_config_files(
    config_dir: str | pathlib.Path,
    technology: str,
    namespace: str | None = None,
) -> list[pathlib.Path]:
  """Discovers *.config.yaml files for a technology and optional namespace.

  Shared files under `<config_dir>/<technology>/*.config.yaml` are ordered
  lexicographically first, followed by namespace-specific files under
  `<config_dir>/<technology>/<namespace>/*.config.yaml`.

  Args:
    config_dir: Base directory containing per-technology config folders.
    technology: Source technology name (e.g. 'databricks', 'snowflake').
    namespace: Optional namespace identifier (e.g. 'uc-xxx', 'dxmvjzj-gq37687').

  Returns:
    Ordered list of discovered config file paths.
  """
  base = pathlib.Path(config_dir)
  tech_dir = base / technology
  files: list[pathlib.Path] = []
  if tech_dir.is_dir():
    files.extend(
        sorted(
            cfg_path
            for cfg_path in tech_dir.glob(CONFIG_FILE_GLOB)
            if cfg_path.is_file()
        )
    )
  if namespace:
    ns_dir = tech_dir / namespace
    if ns_dir.is_dir():
      files.extend(
          sorted(
              cfg_path
              for cfg_path in ns_dir.glob(CONFIG_FILE_GLOB)
              if cfg_path.is_file()
          )
      )
  return files


def load_config_dir(
    config_dir: str | pathlib.Path,
    technology: str,
    namespace: str | None = None,
) -> Config:
  """Loads and merges all *.config.yaml files for a technology and namespace.

  Args:
    config_dir: Base directory containing per-technology config folders.
    technology: Source technology name (e.g. 'databricks', 'snowflake').
    namespace: Optional namespace identifier for per-namespace overrides.

  Returns:
    The merged Config object.

  Raises:
    FileNotFoundError: If no *.config.yaml files exist for the technology and
      namespace.
    ValueError: If any discovered *.config.yaml file is invalid.
  """
  files = discover_config_files(config_dir, technology, namespace)
  if not files:
    raise FileNotFoundError(
        f"No *.config.yaml files found under '{config_dir}/{technology}'"
        + (
            f" or '{config_dir}/{technology}/{namespace}'."
            if namespace
            else "."
        )
    )
  return merge_configs([load_config_file(cfg_path) for cfg_path in files])
