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

"""Type mapper and translator for Databricks/Spark to BigQuery types."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
import dataclasses
import re
from typing import Any


class TypeNode:
  """Base class for all type AST nodes."""


@dataclasses.dataclass(frozen=True, slots=True)
class PrimitiveType(TypeNode):
  """Represents a primitive type (e.g. bigint, decimal(10,2))."""

  name: str
  params: tuple[int, ...] = ()

  def __repr__(self) -> str:
    params_str = f"({','.join(map(str, self.params))})" if self.params else ""
    return f"PrimitiveType({self.name}{params_str})"


@dataclasses.dataclass(frozen=True, slots=True)
class ArrayType(TypeNode):
  """Represents an array type (e.g. array<int>)."""

  element_type: TypeNode

  def __repr__(self) -> str:
    return f"ArrayType({self.element_type})"


@dataclasses.dataclass(frozen=True, slots=True)
class MapType(TypeNode):
  """Represents a map type (e.g. map<string, int>)."""

  key_type: TypeNode
  value_type: TypeNode

  def __repr__(self) -> str:
    return f"MapType({self.key_type}, {self.value_type})"


@dataclasses.dataclass(frozen=True, slots=True)
class StructField:
  """Represents a single field in a struct type."""

  name: str
  field_type: TypeNode

  def __repr__(self) -> str:
    return f"{self.name}: {self.field_type}"


@dataclasses.dataclass(frozen=True, slots=True)
class StructType(TypeNode):
  """Represents a struct type (e.g. struct<id:int, name:string>)."""

  fields: tuple[StructField, ...]

  def __repr__(self) -> str:
    return f"StructType({list(self.fields)})"


@dataclasses.dataclass(frozen=True, slots=True)
class UnionType(TypeNode):
  """Represents a union type (e.g. uniontype<int, string>)."""

  types: tuple[TypeNode, ...]

  def __repr__(self) -> str:
    return f"UnionType({list(self.types)})"


# Standard primitive type translation matrix to BigQuery
PRIMITIVE_TYPES: dict[str, str] = {
    "int": "INT64",
    "integer": "INT64",
    "bigint": "INT64",
    "long": "INT64",
    "smallint": "INT64",
    "short": "INT64",
    "tinyint": "INT64",
    "byte": "INT64",
    "double": "FLOAT64",
    "float": "FLOAT64",
    "real": "FLOAT64",
    "string": "STRING",
    "char": "STRING",
    "varchar": "STRING",
    "void": "STRING",
    "binary": "BYTES",
    "boolean": "BOOL",
    "bool": "BOOL",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "timestamp_ltz": "TIMESTAMP",
    "timestamp_ntz": "DATETIME",
    "interval": "INTERVAL",
    "variant": "JSON",
}

# Generic name mapping for BQMS source types
_SOURCE_GENERIC_MAP: dict[str, str] = {
    "int": "INTEGER",
    "integer": "INTEGER",
    "bigint": "BIGINT",
    "long": "BIGINT",
    "smallint": "SMALLINT",
    "short": "SMALLINT",
    "tinyint": "TINYINT",
    "byte": "TINYINT",
    "double": "DOUBLE",
    "float": "FLOAT",
    "real": "FLOAT",
    "boolean": "BOOLEAN",
    "bool": "BOOLEAN",
    "binary": "BINARY",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "timestamp_ltz": "TIMESTAMP",
    "timestamp_ntz": "DATETIME",
    "interval": "INTERVAL",
    "void": "VOID",
    "decimal": "NUMERIC",
    "dec": "NUMERIC",
    "numeric": "NUMERIC",
    "bignumeric": "BIGNUMERIC",
    "char": "CHAR",
    "varchar": "VARCHAR",
    "string": "VARCHAR",
    "variant": "VARIANT",
}

# Union type member BQMS field suffix mapping
UNION_PRIMITIVE_NAMES: dict[str, str] = {
    "int": "int4_value",
    "integer": "int4_value",
    "bigint": "int8_value",
    "long": "int8_value",
    "smallint": "int2_value",
    "short": "int2_value",
    "tinyint": "int1_value",
    "byte": "int1_value",
    "boolean": "boolean_value",
    "bool": "boolean_value",
    "float": "float4_value",
    "real": "float4_value",
    "double": "float8_value",
    "char": "char_value",
    "varchar": "varchar_value",
    "string": "varchar_value",
    "binary": "binary_value",
    "date": "date_value",
    "timestamp": "timestamp_value",
    "timestamp_ltz": "timestamp_value",
    "timestamp_ntz": "datetime_value",
    "variant": "json_value",
}

# Support escaped backticks `` inside quoted identifiers
TOKEN_RE = re.compile(
    r"([a-zA-Z_][a-zA-Z0-9_-]*|`(?:[^`]|``)*`|[0-9]+|[<>,:()])"
)
_INTERVAL_UNITS = frozenset(
    {"year", "month", "day", "hour", "minute", "second"}
)


def tokenize(type_str: str) -> list[str]:
  """Tokenizes a SQL type string.

  Preserves spaces within quoted identifiers.

  Args:
    type_str: Raw SQL type string.

  Returns:
    List of parsed string tokens.
  """
  tokens = []
  pos = 0
  for match in TOKEN_RE.finditer(type_str):
    start, end = match.span()
    if type_str[pos:start].strip():
      raise ValueError(
          f"Invalid characters detected in type string: {type_str!r}"
      )
    tokens.append(match.group(0))
    pos = end
  if type_str[pos:].strip():
    raise ValueError(
        f"Invalid characters detected in type string: {type_str!r}"
    )
  return tokens


class Parser:
  """Recursive descent parser to convert SQL type tokens into an AST."""

  def __init__(self, tokens: list[str]):
    self.tokens = tokens
    self.pos = 0

  def peek(self) -> str | None:
    return self.tokens[self.pos] if self.pos < len(self.tokens) else None

  def consume(self, expected: str | None = None) -> str:
    tok = self.peek()
    if tok is None:
      raise ValueError("Unexpected end of input")
    if expected is not None and tok != expected:
      raise ValueError(f"Expected '{expected}', got '{tok}'")
    self.pos += 1
    return tok

  def parse(self) -> TypeNode:
    node = self.parse_type()
    if self.peek() is not None:
      raise ValueError(f"Trailing tokens starting at '{self.peek()}'")
    return node

  def parse_comma_list(
      self, parse_item_fn: Callable[[], Any], close_tok: str = ">"
  ) -> list[Any]:
    """Parses a comma-separated list enclosed by a closing token.

    Args:
      parse_item_fn: Zero-argument callable returning a parsed item.
      close_tok: The closing delimiter token (default '>').

    Returns:
      List of parsed items.
    """
    items = []
    while True:
      items.append(parse_item_fn())
      next_tok = self.peek()
      if next_tok == ",":
        self.consume(",")
      elif next_tok == close_tok:
        break
      else:
        raise ValueError(f"Expected ',' or '{close_tok}', got '{next_tok}'")
    self.consume(close_tok)
    return items

  def parse_struct_field(self) -> StructField:
    """Parses a single field in a struct type."""
    field_name = self.consume()
    if field_name.startswith("`") and field_name.endswith("`"):
      field_name = field_name[1:-1].replace("``", "`")
    self.consume(":")
    field_type = self.parse_type()
    return StructField(field_name, field_type)

  def parse_type(self) -> TypeNode:
    """Parses a type token or complex type recursively."""
    name = self.consume()
    if name.startswith("`") and name.endswith("`"):
      name = name[1:-1].replace("``", "`")
    name_lower = name.lower()

    match name_lower:
      case "array":
        self.consume("<")
        element = self.parse_type()
        self.consume(">")
        return ArrayType(element)
      case "map":
        self.consume("<")
        key = self.parse_type()
        self.consume(",")
        val = self.parse_type()
        self.consume(">")
        return MapType(key, val)
      case "struct":
        self.consume("<")
        fields = self.parse_comma_list(self.parse_struct_field, close_tok=">")
        return StructType(tuple(fields))
      case "uniontype":
        self.consume("<")
        types = self.parse_comma_list(self.parse_type, close_tok=">")
        return UnionType(tuple(types))
      case "interval":
        self._consume_interval_qualifiers()
        return PrimitiveType("interval", ())
      case _:
        params = self._consume_optional_int_params()
        return PrimitiveType(name_lower, tuple(params))

  def _consume_optional_int_params(self) -> list[int]:
    """Consumes an optional parenthesized list of integer parameters."""
    if self.peek() != "(":
      return []
    self.consume("(")
    return self.parse_comma_list(self._parse_int_param, close_tok=")")

  def _consume_interval_qualifiers(self) -> None:
    """Consumes optional ANSI interval qualifiers like `day to second(6)`."""
    start_unit = self.peek()
    if start_unit is None or start_unit.lower() not in _INTERVAL_UNITS:
      return
    self.consume()
    self._consume_optional_int_params()
    connector = self.peek()
    if connector is None or connector.lower() != "to":
      return
    self.consume()
    end_unit = self.peek()
    if end_unit is None or end_unit.lower() not in _INTERVAL_UNITS:
      raise ValueError(f"Expected interval unit after 'to', got '{end_unit}'")
    self.consume()
    self._consume_optional_int_params()

  def _parse_int_param(self) -> int:
    param_str = self.consume()
    if not param_str.isdigit():
      raise ValueError(f"Expected integer parameter, got '{param_str}'")
    return int(param_str)


def get_union_field_name(
    member: TypeNode, struct_counter: int
) -> tuple[str, int]:
  """Gets the BigQuery struct field name for a union member."""
  match member:
    case UnionType():
      return f"struct_value_{struct_counter}", struct_counter + 1
    case PrimitiveType(name):
      return (
          UNION_PRIMITIVE_NAMES.get(name.lower(), f"{name.lower()}_value"),
          struct_counter,
      )
    case ArrayType():
      return "array_value", struct_counter
    case MapType():
      return "map_value", struct_counter
    case StructType():
      return "struct_value", struct_counter
    case _:
      return "value", struct_counter


def iter_union_fields(
    types: tuple[TypeNode, ...] | list[TypeNode],
) -> Iterator[tuple[str, TypeNode]]:
  """Yields field names and member nodes for union type struct fields.

  Handles unique name generation and collision resolution for duplicate
  types.

  Args:
    types: Sequence of member TypeNodes in the union.

  Yields:
    Tuple of (field_name, member_node) for each union member.
  """
  struct_counter = 0
  used_names: dict[str, int] = {}
  for member in types:
    field_name, struct_counter = get_union_field_name(member, struct_counter)
    if field_name in used_names:
      used_names[field_name] += 1
      field_name = f"{field_name}_{used_names[field_name]}"
    else:
      used_names[field_name] = 0
    yield field_name, member


def map_type(
    node: TypeNode, global_convert: dict[str, str | dict[str, str]]
) -> str:
  """Recursively maps a TypeNode to a BigQuery type string."""
  convert = {str(k).lower(): v for k, v in (global_convert or {}).items()}
  match node:
    case PrimitiveType(name, params):
      name_lower = name.lower()
      full_name = (
          f"{name_lower}({','.join(map(str, params))})"
          if params
          else name_lower
      )

      target_override = (
          convert.get(full_name)
          or convert.get(name_lower)
          or (
              convert.get("decimal")
              if name_lower in ("dec", "numeric")
              else None
          )
      )

      precision_action = None
      if isinstance(target_override, dict):
        precision_action = str(
            target_override.get("precisionAction", "")
        ).upper()
        target_override = target_override.get("target")

      if target_override:
        target_upper = str(target_override).upper()
        if (
            params
            and precision_action not in ("DROP", "DROP_PRECISION")
            and "(" not in target_upper
            and target_upper in ("NUMERIC", "BIGNUMERIC", "STRING", "BYTES")
        ):
          if target_upper == "NUMERIC":
            precision = params[0]
            scale = params[1] if len(params) > 1 else 0
            if precision > 38 or scale > 9:
              target_upper = "BIGNUMERIC"
          return f"{target_upper}({','.join(map(str, params))})"
        return target_upper

      if name_lower in ("decimal", "dec", "numeric", "bignumeric"):
        if params:
          precision = params[0]
          scale = params[1] if len(params) > 1 else 0
          target_name = (
              "BIGNUMERIC"
              if (precision > 38 or scale > 9 or name_lower == "bignumeric")
              else "NUMERIC"
          )
          return f"{target_name}({precision},{scale})"
        return "BIGNUMERIC" if name_lower == "bignumeric" else "NUMERIC"

      return PRIMITIVE_TYPES.get(name_lower, name.upper())

    case ArrayType(elem):
      return f"ARRAY<{map_type(elem, convert)}>"

    case MapType(k, v):
      return (
          f"ARRAY<STRUCT<key {map_type(k, convert)}, value"
          f" {map_type(v, convert)}>>"
      )

    case StructType(fields):
      fields_mapped = [
          f"{f.name} {map_type(f.field_type, convert)}" for f in fields
      ]
      return f"STRUCT<{', '.join(fields_mapped)}>"

    case UnionType(types):
      fields_mapped = [
          f"{name} {map_type(member, convert)}"
          for name, member in iter_union_fields(types)
      ]
      return f"STRUCT<{', '.join(fields_mapped)}>"

    case _:
      raise ValueError(f"Unknown TypeNode type: {type(node)}")


def map_type_string(
    type_str: str | None,
    global_convert: dict[str, Any] | None = None,
) -> str:
  """Parses a Spark/Databricks type string to a BigQuery type string."""
  if not type_str or not type_str.strip():
    return ""
  return map_type(Parser(tokenize(type_str)).parse(), global_convert or {})


def to_bqms_source_type(node: TypeNode) -> dict[str, Any]:
  """Converts a TypeNode AST into a BQMS source Type YAML structure.

  Args:
    node: The root TypeNode of the AST to convert.

  Returns:
    A dictionary representing the source type hierarchy in tables.yaml.

  Raises:
    ValueError: If the node type is unrecognized.
  """
  match node:
    case PrimitiveType(name, params):
      name_lower = name.lower()
      generic = _SOURCE_GENERIC_MAP.get(name_lower, name.upper())
      result: dict[str, Any] = {"genericName": generic}
      if params:
        result["precision"] = params[0]
        if len(params) > 1:
          result["scale"] = params[1]
        elif generic == "NUMERIC":
          result["scale"] = 0
      return result

    case ArrayType(elem):
      return {
          "genericName": "Array",
          "elementType": to_bqms_source_type(elem),
      }

    case StructType(fields):
      return {
          "genericName": "STRUCT",
          "fields": [
              {
                  "name": field.name,
                  "type": to_bqms_source_type(field.field_type),
              }
              for field in fields
          ],
      }

    case MapType():
      return {"genericName": "Map"}

    case UnionType():
      return {"genericName": "UNION"}

    case _:
      raise ValueError(f"Unknown TypeNode type: {type(node)}")


def _decimal_target(
    precision: int, scale: int, is_bignumeric: bool = False
) -> dict[str, Any]:
  """Constructs a BQMS target specification for decimal types.

  Args:
    precision: Numeric precision.
    scale: Numeric scale.
    is_bignumeric: Whether the type is explicitly bignumeric.

  Returns:
    Dictionary containing name ('BIGNUMERIC' or 'NUMERIC'), precision,
    and scale.
  """
  name = (
      "BIGNUMERIC"
      if (precision > 38 or scale > 9 or is_bignumeric)
      else "NUMERIC"
  )
  return {"name": name, "precision": precision, "scale": scale}


def _resolve_primitive_target(
    node: PrimitiveType, convert: Mapping[str, Any]
) -> dict[str, Any]:
  """Resolves a PrimitiveType AST node to a BQMS target type specification.

  Args:
    node: The PrimitiveType AST node to convert.
    convert: Normalized dictionary of global type conversion overrides.

  Returns:
    Dictionary representing the target type specification.
  """
  name_lower = node.name.lower()
  params = node.params
  full_name = (
      f"{name_lower}({','.join(map(str, params))})" if params else name_lower
  )
  target_override = (
      convert.get(full_name)
      or convert.get(name_lower)
      or (convert.get("decimal") if name_lower in ("dec", "numeric") else None)
  )

  precision_action = None
  if isinstance(target_override, dict):
    precision_action = str(target_override.get("precisionAction", "")).upper()
    target_override = target_override.get("target")

  if target_override:
    target_str = str(target_override).strip()
    try:
      override_ast = Parser(tokenize(target_str)).parse()
    except ValueError:
      override_ast = PrimitiveType(target_str.lower())

    if isinstance(override_ast, PrimitiveType):
      target_upper = override_ast.name.upper()
      if override_ast.params:
        precision = override_ast.params[0]
        scale = override_ast.params[1] if len(override_ast.params) > 1 else 0
        if target_upper in ("NUMERIC", "BIGNUMERIC"):
          return _decimal_target(
              precision, scale, is_bignumeric=(target_upper == "BIGNUMERIC")
          )
        elif target_upper in ("STRING", "BYTES"):
          return {"name": target_upper, "precision": precision}
        return {"name": target_upper}
      elif (
          params
          and precision_action not in ("DROP", "DROP_PRECISION")
          and target_upper in ("NUMERIC", "BIGNUMERIC")
      ):
        precision = params[0]
        scale = params[1] if len(params) > 1 else 0
        return _decimal_target(
            precision, scale, is_bignumeric=(target_upper == "BIGNUMERIC")
        )
      elif (
          params
          and precision_action not in ("DROP", "DROP_PRECISION")
          and target_upper in ("STRING", "BYTES")
      ):
        return {"name": target_upper, "precision": params[0]}
      return {"name": target_upper}
    else:
      return to_bqms_target_type(override_ast, None)

  if name_lower in ("decimal", "dec", "numeric", "bignumeric"):
    if params:
      precision = params[0]
      scale = params[1] if len(params) > 1 else 0
      return _decimal_target(
          precision, scale, is_bignumeric=(name_lower == "bignumeric")
      )
    if name_lower == "bignumeric":
      return {"name": "BIGNUMERIC"}
    return {"name": "NUMERIC"}

  target_name = PRIMITIVE_TYPES.get(name_lower, node.name.upper())
  return {"name": target_name}


def to_bqms_target_type(
    node: TypeNode, global_convert: dict[str, Any] | None = None
) -> dict[str, Any]:
  """Converts a TypeNode AST into a BQMS target Type YAML structure.

  Args:
    node: The root TypeNode of the AST to convert.
    global_convert: Optional dictionary containing type conversion rules.

  Returns:
    A dictionary representing the target type hierarchy in tables.yaml.

  Raises:
    ValueError: If the node type is unrecognized.
  """
  convert = {str(k).lower(): v for k, v in (global_convert or {}).items()}
  match node:
    case PrimitiveType():
      return _resolve_primitive_target(node, convert)

    case ArrayType(elem):
      return {
          "name": "ARRAY",
          "elementType": to_bqms_target_type(elem, convert),
      }

    case StructType(fields):
      return {
          "name": "STRUCT",
          "fields": [
              {
                  "name": field.name,
                  "type": to_bqms_target_type(field.field_type, convert),
              }
              for field in fields
          ],
      }

    case MapType(key_type, value_type):
      return {
          "name": "ARRAY",
          "elementType": {
              "name": "STRUCT",
              "fields": [
                  {
                      "name": "key",
                      "type": to_bqms_target_type(key_type, convert),
                  },
                  {
                      "name": "value",
                      "type": to_bqms_target_type(value_type, convert),
                  },
              ],
          },
      }

    case UnionType(types):
      return {
          "name": "STRUCT",
          "fields": [
              {
                  "name": name,
                  "type": to_bqms_target_type(member, convert),
              }
              for name, member in iter_union_fields(types)
          ],
      }

    case _:
      raise ValueError(f"Unknown TypeNode type: {type(node)}")


def parse_to_bqms_source_type(type_str: str | None) -> dict[str, Any]:
  """Parses a Spark/Databricks type string into BQMS source type structure.

  Args:
    type_str: Raw Spark/Databricks type string (e.g. 'struct<id:int>').

  Returns:
    A dictionary representing the source type hierarchy in tables.yaml.
  """
  if not type_str or not type_str.strip():
    return {}
  return to_bqms_source_type(Parser(tokenize(type_str)).parse())


def parse_to_bqms_target_type(
    type_str: str | None, global_convert: dict[str, Any] | None = None
) -> dict[str, Any]:
  """Parses a Spark/Databricks type string into BQMS target type structure.

  Args:
    type_str: Raw Spark/Databricks type string.
    global_convert: Optional global type conversion rules dictionary.

  Returns:
    A dictionary representing the target type structure in tables.yaml.
  """
  if not type_str or not type_str.strip():
    return {}
  return to_bqms_target_type(
      Parser(tokenize(type_str)).parse(), global_convert or {}
  )
