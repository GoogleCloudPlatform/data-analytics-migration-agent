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

"""Configuration models and parser for Synthetic Data Generator."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import dataclasses
import datetime
import decimal
import enum
import functools
import json
import logging
import math
import pathlib
import re
import string
import sys
import types
from typing import Any

import pydantic
import yaml

logger = logging.getLogger(__name__)

_ROOT_CONFIG_FILENAMES: frozenset[str] = frozenset(
    {"datagen.yaml", "datagen.yml"}
)
_SUPPORTED_YAML_EXTENSIONS: frozenset[str] = frozenset({".yaml", ".yml"})
_EXPECTED_PROBABILITY_SUM: float = 100.0
_PROBABILITY_TOLERANCE: float = 1e-5
_DEFAULT_LRU_CACHE_MAXSIZE: int = 128
_DEFAULT_DECIMAL_PRECISION: int = 38
_DEFAULT_DECIMAL_SCALE: int = 9
_MAX_DECIMAL_PRECISION: int = 76
_DECIMAL_CONTEXT: decimal.Context = decimal.Context(
    prec=_MAX_DECIMAL_PRECISION * 2,
    rounding=decimal.ROUND_HALF_UP,
)
_TYPE_SPEC_RE = re.compile(
    r"^\s*(?P<base>[a-zA-Z0-9_]+)"
    r"(?:\(\s*(?P<p>[+-]?\d+)\s*(?:,\s*(?P<s>[+-]?\d+)\s*)?\))?\s*$"
)
UUID_BIT_WIDTH: int = 128
EMAIL_ID_MIN: int = 1_000
EMAIL_ID_MAX: int = 9_999
_PATTERN_DIGIT_TOKEN: str = "#"
_PATTERN_ALPHA_TOKEN: str = "?"
ALPHANUMERIC_CHARS: str = string.ascii_letters + string.digits
_MAX_EXACT_RANDOM_STRING_LENGTH: int = 21
_UNIX_EPOCH: datetime.datetime = datetime.datetime(1970, 1, 1)


def quantize_decimal(value: object, scale: int) -> decimal.Decimal:
  """Returns `value` quantized half-up to `scale` fractional digits."""
  quantizer = decimal.Decimal(1).scaleb(-scale, context=_DECIMAL_CONTEXT)
  dec_val = (
      value
      if isinstance(value, decimal.Decimal)
      else _DECIMAL_CONTEXT.create_decimal(str(value))
  )
  return dec_val.quantize(
      quantizer, rounding=decimal.ROUND_HALF_UP, context=_DECIMAL_CONTEXT
  )


def unscale_decimal(scaled_val: int, scale: int) -> decimal.Decimal:
  """Returns `scaled_val * 10**(-scale)` quantized half-up to `scale` digits."""
  unscaled = decimal.Decimal(scaled_val).scaleb(
      -scale, context=_DECIMAL_CONTEXT
  )
  return quantize_decimal(unscaled, scale)


def int_ceil(val: int | float | str) -> int:
  """Returns the ceiling of `val` as an `int` without `float` rounding."""
  if isinstance(val, int) and not isinstance(val, bool):
    return val
  return math.ceil(_DECIMAL_CONTEXT.create_decimal(str(val)))


def int_floor(val: int | float | str) -> int:
  """Returns the floor of `val` as an `int` without `float` rounding."""
  if isinstance(val, int) and not isinstance(val, bool):
    return val
  return math.floor(_DECIMAL_CONTEXT.create_decimal(str(val)))


# --- Destination Models ---


class DatabricksDestination(pydantic.BaseModel):
  """Databricks destination configuration.

  Attributes:
    catalog: The Databricks catalog name.
    schema_: The Databricks schema name (aliased as 'schema').
  """

  catalog: str
  schema_: str = pydantic.Field(default="", alias="schema")

  model_config = pydantic.ConfigDict(populate_by_name=True)


class BigQueryDestination(pydantic.BaseModel):
  """BigQuery destination configuration.

  Attributes:
    project: The GCP project ID.
    dataset: The BigQuery dataset ID.
  """

  project: str
  dataset: str = ""


class Destinations(pydantic.BaseModel):
  """Destinations configuration.

  Attributes:
    databricks: Optional Databricks destination.
    bigquery: Optional BigQuery destination.
  """

  databricks: DatabricksDestination | None = None
  bigquery: BigQueryDestination | None = None


# --- Output Model ---


class OutputConfig(pydantic.BaseModel):
  """Output destination configuration.

  Attributes:
    dir: Directory to save generated output files.
    format_: Output file format (e.g. 'parquet', 'csv', 'jsonl').
  """

  dir: str = "./output"
  format_: str = pydantic.Field(default="parquet", alias="format")

  model_config = pydantic.ConfigDict(populate_by_name=True)

  @pydantic.field_validator("dir")
  @classmethod
  def _require_relative_dir(cls, value: str) -> str:
    """Refuses an empty or absolute `dir`, a `..` component or a NUL."""
    path = pathlib.PureWindowsPath(value)
    if not value or "\0" in value or path.anchor or ".." in path.parts:
      raise ValueError(
          f"output.dir {value!r} must be a non-empty relative path without"
          " '..' (use --out-dir for other locations)"
      )
    return value


class DataType(enum.StrEnum):
  """Supported logical data types for columns."""

  TINYINT = "tinyint"
  BYTE = "byte"
  BYTEINT = "byteint"
  INT8 = "int8"
  SMALLINT = "smallint"
  SHORT = "short"
  INT16 = "int16"
  INT = "int"
  INTEGER = "integer"
  INT32 = "int32"
  BIGINT = "bigint"
  LONG = "long"
  INT64 = "int64"
  FLOAT = "float"
  DOUBLE = "double"
  FLOAT64 = "float64"
  NUMERIC = "numeric"
  DECIMAL = "decimal"
  DEC = "dec"
  BIGNUMERIC = "bignumeric"
  BIGDECIMAL = "bigdecimal"
  STRING = "string"
  TEXT = "text"
  VARCHAR = "varchar"
  UUID = "uuid"
  BOOLEAN = "boolean"
  BOOL = "bool"
  DATE = "date"
  TIMESTAMP = "timestamp"
  ARRAY = "array"
  STRUCT = "struct"


_DATA_TYPE_NAMES: frozenset[str] = frozenset(DataType)

DECIMAL_BASE_TYPES: frozenset[DataType] = frozenset({
    DataType.DECIMAL,
    DataType.NUMERIC,
    DataType.DEC,
    DataType.BIGNUMERIC,
    DataType.BIGDECIMAL,
})

FLOAT_BASE_TYPES: frozenset[DataType] = frozenset({
    DataType.FLOAT,
    DataType.DOUBLE,
    DataType.FLOAT64,
})

INT_TYPE_BOUNDS: Mapping[DataType, tuple[int, int]] = types.MappingProxyType({
    DataType.TINYINT: (-128, 127),
    DataType.BYTE: (-128, 127),
    DataType.BYTEINT: (-128, 127),
    DataType.INT8: (-128, 127),
    DataType.SMALLINT: (-32_768, 32_767),
    DataType.SHORT: (-32_768, 32_767),
    DataType.INT16: (-32_768, 32_767),
    DataType.INT: (-2_147_483_648, 2_147_483_647),
    DataType.INTEGER: (-2_147_483_648, 2_147_483_647),
    DataType.INT32: (-2_147_483_648, 2_147_483_647),
    DataType.BIGINT: (-9_223_372_036_854_775_808, 9_223_372_036_854_775_807),
    DataType.LONG: (-9_223_372_036_854_775_808, 9_223_372_036_854_775_807),
    DataType.INT64: (-9_223_372_036_854_775_808, 9_223_372_036_854_775_807),
})


@dataclasses.dataclass(frozen=True)
class ParsedColumnType:
  """Parsed logical column type with optional decimal precision and scale.

  Attributes:
    base_type: Canonical `DataType` enum member.
    precision: Decimal precision (`1..76`) when `base_type` is decimal.
    scale: Decimal scale (`0..precision`) when `base_type` is decimal.
  """

  base_type: DataType
  precision: int | None = None
  scale: int | None = None

  @property
  def is_decimal(self) -> bool:
    """Returns True when this column type is a fixed-point decimal type."""
    return self.base_type in DECIMAL_BASE_TYPES

  @property
  def is_integer(self) -> bool:
    """Returns True when this column type is a fixed-width integer type."""
    return self.base_type in INT_TYPE_BOUNDS

  @property
  def is_float(self) -> bool:
    """Returns True when this column type is a floating-point type."""
    return self.base_type in FLOAT_BASE_TYPES

  @property
  def decimal_params(self) -> tuple[int, int]:
    """Returns `(precision, scale)` for a decimal column type.

    Raises:
      ValueError: If this column type is not a decimal type.
    """
    if not self.is_decimal or self.precision is None or self.scale is None:
      raise ValueError(f"Type '{self.base_type}' is not a decimal type.")
    return self.precision, self.scale


def _resolve_decimal_params(
    type_str: str,
    p_str: str | None,
    s_str: str | None,
    *,
    precision: int | None,
    scale: int | None,
) -> tuple[int, int]:
  """Resolves and validates decimal precision and scale parameters."""
  if p_str is not None:
    parsed_p = int(p_str)
    parsed_s = int(s_str) if s_str is not None else 0
    if precision is not None and precision != parsed_p:
      raise ValueError(
          f"Conflicting precision in type '{type_str}' and"
          f" precision={precision}"
      )
    if scale is not None and scale != parsed_s:
      raise ValueError(
          f"Conflicting scale in type '{type_str}' and scale={scale}"
      )
    resolved_p, resolved_s = parsed_p, parsed_s
  elif precision is not None and scale is not None:
    resolved_p, resolved_s = precision, scale
  elif precision is not None:
    resolved_p, resolved_s = precision, 0
  elif scale is not None:
    resolved_p = max(_DEFAULT_DECIMAL_PRECISION, scale)
    resolved_s = scale
  else:
    resolved_p, resolved_s = (
        _DEFAULT_DECIMAL_PRECISION,
        _DEFAULT_DECIMAL_SCALE,
    )

  if not 1 <= resolved_p <= _MAX_DECIMAL_PRECISION:
    raise ValueError(
        "Decimal precision must be between 1 and"
        f" {_MAX_DECIMAL_PRECISION}, got {resolved_p}"
    )
  if not 0 <= resolved_s <= resolved_p:
    raise ValueError(
        f"Decimal scale must be between 0 and precision ({resolved_p}),"
        f" got {resolved_s}"
    )
  return resolved_p, resolved_s


def parse_column_type(
    type_str: str,
    *,
    precision: int | None = None,
    scale: int | None = None,
) -> ParsedColumnType:
  """Parses a logical type string (such as `decimal(10, 2)` or `smallint`).

  Args:
    type_str: Raw type string from `ColumnConfig.type` or `element_type`.
    precision: Optional explicit precision from `ColumnConfig.precision`.
    scale: Optional explicit scale from `ColumnConfig.scale`.

  Returns:
    The validated `ParsedColumnType`.

  Raises:
    ValueError: If the type name is unknown, parameters are given for a
      non-decimal type, or decimal `precision`/`scale` are out of bounds.
  """
  match = _TYPE_SPEC_RE.match(str(type_str))
  if match is None:
    raise ValueError(f"Unsupported type: {type_str}")
  try:
    base_type = DataType(match.group("base").lower())
  except ValueError:
    raise ValueError(f"Unsupported type: {type_str}") from None

  p_str, s_str = match.group("p"), match.group("s")
  if base_type in DECIMAL_BASE_TYPES:
    resolved_p, resolved_s = _resolve_decimal_params(
        type_str, p_str, s_str, precision=precision, scale=scale
    )
    return ParsedColumnType(
        base_type=base_type, precision=resolved_p, scale=resolved_s
    )

  if p_str is not None:
    raise ValueError(
        f"Type '{base_type}' does not accept precision/scale parameters:"
        f" {type_str}"
    )
  if precision is not None or scale is not None:
    raise ValueError(
        f"Type '{base_type}' does not support 'precision' or 'scale'"
    )
  return ParsedColumnType(base_type=base_type)


def _parse_numeric_range_bounds(
    col_name: str,
    kind: str,
    min_val: int | float | str,
    max_val: int | float | str,
) -> tuple[decimal.Decimal, decimal.Decimal]:
  """Parses finite `min` and `max` bounds as Decimals and checks `min <= max`."""
  try:
    min_dec = _DECIMAL_CONTEXT.create_decimal(str(min_val))
    max_dec = _DECIMAL_CONTEXT.create_decimal(str(max_val))
  except decimal.InvalidOperation as e:
    raise ValueError(
        f"Column '{col_name}': invalid {kind} range bounds"
        f" min={min_val!r}, max={max_val!r}"
    ) from e
  if not min_dec.is_finite() or not max_dec.is_finite():
    raise ValueError(
        f"Column '{col_name}': invalid {kind} range bounds"
        f" min={min_val!r}, max={max_val!r}"
    )
  if min_dec > max_dec:
    raise ValueError(
        f"Column '{col_name}': 'min' must be less than or equal to 'max'"
    )
  return min_dec, max_dec


def decimal_scaled_bounds(
    parsed_type: ParsedColumnType,
    min_val: int | float | str,
    max_val: int | float | str,
    *,
    col_name: str = "",
) -> tuple[int, int, int]:
  """Returns validated `(min_scaled, max_scaled, scale)` for a decimal range.

  Args:
    parsed_type: Parsed decimal column type.
    min_val: Minimum range bound.
    max_val: Maximum range bound.
    col_name: Column name for validation error messages.

  Returns:
    A `(min_scaled, max_scaled, scale)` tuple where `min_scaled` and
    `max_scaled` are inclusive integer bounds scaled by `10**scale`.

  Raises:
    ValueError: If the bounds are non-numeric, inverted, exceed the
      `DECIMAL(precision, scale)` capacity, or contain no representable values.
  """
  precision, scale = parsed_type.decimal_params
  min_dec, max_dec = _parse_numeric_range_bounds(
      col_name, "decimal", min_val, max_val
  )
  max_int_digits = precision - scale
  limit = decimal.Decimal(1).scaleb(max_int_digits, context=_DECIMAL_CONTEXT)
  min_scaled = math.ceil(min_dec.scaleb(scale, context=_DECIMAL_CONTEXT))
  max_scaled = math.floor(max_dec.scaleb(scale, context=_DECIMAL_CONTEXT))
  scaled_limit = 10**precision
  if (
      abs(min_dec) >= limit
      or abs(max_dec) >= limit
      or abs(min_scaled) >= scaled_limit
      or abs(max_scaled) >= scaled_limit
  ):
    raise ValueError(
        f"Column '{col_name}': range [{min_val}, {max_val}] exceeds"
        f" DECIMAL({precision}, {scale}) capacity"
        f" (max magnitude < {limit})"
    )
  if min_scaled > max_scaled:
    raise ValueError(
        f"Column '{col_name}': range [{min_val}, {max_val}] contains no"
        f" DECIMAL({precision}, {scale}) values"
    )
  return min_scaled, max_scaled, scale


class _NonFiniteDecimalError(ValueError):
  """Raised when a decimal scalar is NaN or infinite."""


def _coerce_decimal_scalar(
    val: object, parsed_type: ParsedColumnType
) -> decimal.Decimal:
  """Parses, quantizes, and validates `val` against `parsed_type` bounds."""
  precision, scale = parsed_type.decimal_params
  limit = decimal.Decimal(1).scaleb(precision - scale, context=_DECIMAL_CONTEXT)
  dec_val = (
      val
      if isinstance(val, decimal.Decimal)
      else _DECIMAL_CONTEXT.create_decimal(str(val))
  )
  if not dec_val.is_finite():
    raise _NonFiniteDecimalError(
        f"Non-finite decimal value {val!r} is not supported"
    )
  q_val = quantize_decimal(dec_val, scale)
  if abs(dec_val) >= limit or abs(q_val) >= limit:
    raise ValueError(
        f"Value {val!r} exceeds DECIMAL({precision}, {scale}) capacity"
        f" (max magnitude < {limit})"
    )
  return q_val


def _validate_int_enum_values(
    col_name: str, parsed_type: ParsedColumnType, values: Sequence[object]
) -> None:
  """Validates `values` for a fixed-width integer `enum` column."""
  low, high = INT_TYPE_BOUNDS[parsed_type.base_type]
  for val in values:
    if val is None:
      continue
    if (
        isinstance(val, bool)
        or not isinstance(val, int)
        or not low <= val <= high
    ):
      raise ValueError(
          f"Column '{col_name}': enum value {val!r} is not a"
          f" '{parsed_type.base_type}' integer in [{low}, {high}]"
      )


def _validate_float_enum_values(
    col_name: str, values: Sequence[object]
) -> None:
  """Validates `values` for a floating-point `enum` column."""
  for val in values:
    if val is None:
      continue
    if isinstance(val, bool) or not isinstance(
        val, (int, float, str, decimal.Decimal)
    ):
      raise ValueError(f"Column '{col_name}': invalid float enum value {val!r}")
    try:
      float_val = float(val)
    except (ValueError, OverflowError) as e:
      raise ValueError(
          f"Column '{col_name}': invalid float enum value {val!r}"
      ) from e
    if not math.isfinite(float_val):
      raise ValueError(
          f"Column '{col_name}': enum value {val!r} must be finite"
      )


def _validate_decimal_enum_values(
    col_name: str, parsed_type: ParsedColumnType, values: Sequence[object]
) -> None:
  """Validates `values` for a `decimal` `enum` column."""
  for val in values:
    if val is None:
      continue
    try:
      _coerce_decimal_scalar(val, parsed_type)
    except (decimal.InvalidOperation, _NonFiniteDecimalError) as e:
      raise ValueError(
          f"Column '{col_name}': invalid decimal enum value {val!r}"
      ) from e
    except ValueError as e:
      raise ValueError(f"Column '{col_name}': {e}") from e


def _validate_enum_values(
    col_name: str,
    parsed_type: ParsedColumnType | None,
    values: Sequence[object] | None,
) -> None:
  """Validates `values` for an `enum` generator column."""
  if not values:
    raise ValueError(
        f"Column '{col_name}': Generator 'enum' requires non-empty 'values'"
    )
  for val in values:
    if isinstance(val, float) and not math.isfinite(val):
      raise ValueError(
          f"Column '{col_name}': enum value {val!r} must be finite"
      )
  if parsed_type is None:
    return
  if parsed_type.is_integer:
    _validate_int_enum_values(col_name, parsed_type, values)
  elif parsed_type.is_float:
    _validate_float_enum_values(col_name, values)
  elif parsed_type.is_decimal:
    _validate_decimal_enum_values(col_name, parsed_type, values)


def integer_range_bounds(
    parsed_type: ParsedColumnType,
    min_val: int | float | str,
    max_val: int | float | str,
    *,
    col_name: str = "",
) -> tuple[int, int]:
  """Returns validated `(low_int, high_int)` bounds for an integer range.

  Args:
    parsed_type: Parsed fixed-width integer column type.
    min_val: Minimum range bound.
    max_val: Maximum range bound.
    col_name: Column name for validation error messages.

  Returns:
    The inclusive `(low_int, high_int)` integer bounds.

  Raises:
    ValueError: If the bounds are non-numeric, inverted, outside the integer
      type's width, or contain no integer values.
  """
  min_dec, max_dec = _parse_numeric_range_bounds(
      col_name, "integer", min_val, max_val
  )
  low_bound, high_bound = INT_TYPE_BOUNDS[parsed_type.base_type]
  if min_dec < low_bound or max_dec > high_bound:
    raise ValueError(
        f"Column '{col_name}': range [{min_val}, {max_val}] is outside"
        f" '{parsed_type.base_type}' bounds [{low_bound}, {high_bound}]"
    )
  low_int = max(low_bound, int_ceil(min_val))
  high_int = min(high_bound, int_floor(max_val))
  if low_int > high_int:
    raise ValueError(
        f"Column '{col_name}': range [{min_val}, {max_val}] contains no"
        " integer values"
    )
  return low_int, high_int


def float_range_bounds(
    min_val: int | float | str,
    max_val: int | float | str,
    *,
    col_name: str = "",
) -> tuple[float, float]:
  """Returns validated `(low_float, high_float)` for a float range.

  Args:
    min_val: Minimum numeric range bound.
    max_val: Maximum numeric range bound.
    col_name: Column name for validation error messages.

  Returns:
    The inclusive `(low_float, high_float)` float64 bounds.

  Raises:
    ValueError: If `min_val` or `max_val` is non-numeric, non-finite in
      IEEE-754 float64, or `min_val > max_val`.
  """
  if isinstance(min_val, bool) or isinstance(max_val, bool):
    raise ValueError(
        f"Column '{col_name}': invalid numeric range bounds"
        f" min={min_val!r}, max={max_val!r}"
    )
  try:
    low_float = float(min_val)
    high_float = float(max_val)
  except (ValueError, OverflowError) as e:
    raise ValueError(
        f"Column '{col_name}': invalid numeric range bounds"
        f" min={min_val!r}, max={max_val!r}"
    ) from e
  if not math.isfinite(low_float) or not math.isfinite(high_float):
    raise ValueError(
        f"Column '{col_name}': numeric range bounds must be finite float64"
        f" values, got min={min_val!r}, max={max_val!r}"
    )
  if low_float > high_float:
    raise ValueError(
        f"Column '{col_name}': 'min' must be less than or equal to 'max'"
    )
  return low_float, high_float


def _is_numeric_type(parsed_type: ParsedColumnType | None) -> bool:
  """Returns True when `parsed_type` is decimal, integer, or floating-point."""
  return parsed_type is not None and (
      parsed_type.is_decimal or parsed_type.is_integer or parsed_type.is_float
  )


def is_fallback_int_range(
    parsed_type: ParsedColumnType | None,
    min_val: object,
    max_val: object,
) -> bool:
  """Returns True when integer bounds are used on a non-numeric/untyped column."""
  if _is_numeric_type(parsed_type) or (
      parsed_type is not None
      and parsed_type.base_type in (DataType.DATE, DataType.TIMESTAMP)
  ):
    return False
  return (
      isinstance(min_val, int)
      and isinstance(max_val, int)
      and not isinstance(min_val, bool)
      and not isinstance(max_val, bool)
  )


def _range_domain_cardinality(
    col_name: str,
    *,
    col_type: str,
    parsed_type: ParsedColumnType | None,
    min_val: int | float | str | None,
    max_val: int | float | str | None,
) -> int | None:
  """Validates `min` and `max` range bounds and returns discrete cardinality."""
  if min_val is None or max_val is None:
    raise ValueError(
        f"Column '{col_name}': Generator 'range' requires 'min' and 'max'"
    )
  if parsed_type is not None and parsed_type.is_decimal:
    min_scaled, max_scaled, _ = decimal_scaled_bounds(
        parsed_type, min_val, max_val, col_name=col_name
    )
    return max_scaled - min_scaled + 1
  if parsed_type is not None and parsed_type.is_integer:
    low_int, high_int = integer_range_bounds(
        parsed_type, min_val, max_val, col_name=col_name
    )
    return high_int - low_int + 1
  if is_temporal_range(col_type, parsed_type, min_val, max_val):
    _, total_steps = temporal_range_bounds(
        min_val,
        max_val,
        is_date=(col_type == DataType.DATE),
        col_name=col_name,
    )
    return total_steps + 1
  if is_fallback_int_range(parsed_type, min_val, max_val):
    _parse_numeric_range_bounds(col_name, "integer", min_val, max_val)
    return int(max_val) - int(min_val) + 1
  float_range_bounds(min_val, max_val, col_name=col_name)
  return None


def _validate_range_bounds(
    col_name: str,
    *,
    col_type: str,
    parsed_type: ParsedColumnType | None,
    min_val: int | float | str | None,
    max_val: int | float | str | None,
) -> None:
  """Validates `min` and `max` fields for a `range` generator column."""
  _range_domain_cardinality(
      col_name,
      col_type=col_type,
      parsed_type=parsed_type,
      min_val=min_val,
      max_val=max_val,
  )


def coerce_scalar(val: object, parsed_type: ParsedColumnType | None) -> object:
  """Coerces a scalar value to match a decimal, integer, or float column type.

  Args:
    val: Raw scalar value from an enum, dictionary, or foreign key pool.
    parsed_type: Optional parsed primitive type for the target column.

  Returns:
    The coerced Python scalar (`Decimal`, `int`, `float`, or `val` unchanged).

  Raises:
    ValueError: If `val` is non-finite or exceeds the column's integer or
      `DECIMAL(precision, scale)` bounds.
  """
  if val is None:
    return None
  if isinstance(val, float) and not math.isfinite(val):
    raise ValueError(f"Non-finite float value {val!r} is not supported")
  if parsed_type is None:
    return val
  if parsed_type.is_decimal:
    return _coerce_decimal_scalar(val, parsed_type)
  if (
      parsed_type.is_integer
      and isinstance(val, (int, float, str, decimal.Decimal))
      and not isinstance(val, bool)
  ):
    int_val = int(val)
    low, high = INT_TYPE_BOUNDS[parsed_type.base_type]
    if not low <= int_val <= high:
      raise ValueError(
          f"Value {val!r} is outside '{parsed_type.base_type}' bounds"
          f" [{low}, {high}]"
      )
    return int_val
  if (
      parsed_type.is_float
      and isinstance(val, (int, float, str, decimal.Decimal))
      and not isinstance(val, bool)
  ):
    float_val = float(val)
    if not math.isfinite(float_val):
      raise ValueError(f"Non-finite float value {val!r} is not supported")
    return float_val
  return val


def parse_date_bound(
    val: object, *, normalize_utc: bool = True
) -> datetime.datetime:
  """Parses an ISO-8601 string or epoch seconds into a naive datetime."""
  if isinstance(val, bool) or val is None:
    raise ValueError(f"Invalid temporal range bound: {val!r}")
  if isinstance(val, (int, float)):
    return _UNIX_EPOCH + datetime.timedelta(seconds=val)
  parsed = datetime.datetime.fromisoformat(str(val))
  if parsed.tzinfo is not None:
    if normalize_utc:
      return parsed.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return parsed.replace(tzinfo=None)
  return parsed


def is_temporal_range(
    col_type: str,
    parsed_type: ParsedColumnType | None,
    min_val: object,
    max_val: object,
) -> bool:
  """Returns True when a `range` column represents a date or timestamp range."""
  if col_type in (DataType.DATE, DataType.TIMESTAMP):
    return True
  if _is_numeric_type(parsed_type):
    return False
  return isinstance(min_val, str) or isinstance(max_val, str)


def temporal_range_bounds(
    min_val: object,
    max_val: object,
    *,
    is_date: bool = False,
    col_name: str = "",
) -> tuple[datetime.datetime, int]:
  """Returns validated `(min_datetime, total_steps)` for a temporal range.

  Args:
    min_val: Minimum ISO-8601 string or epoch-seconds bound.
    max_val: Maximum ISO-8601 string or epoch-seconds bound.
    is_date: True when the column type is `date` (steps in whole days); False
      for `timestamp` (steps in microseconds).
    col_name: Column name for validation error messages.

  Returns:
    A `(min_datetime, total_steps)` tuple where `total_steps` is the number of
    inclusive day steps (when `is_date=True`) or microsecond steps (when
    `is_date=False`) between `min_val` and `max_val`.

  Raises:
    ValueError: If `min_val` or `max_val` is invalid or `min > max`.
  """
  try:
    min_date = parse_date_bound(min_val, normalize_utc=not is_date)
    max_date = parse_date_bound(max_val, normalize_utc=not is_date)
  except (ValueError, TypeError, OverflowError, OSError) as e:
    raise ValueError(
        f"Invalid date format for range in column '{col_name}'. "
        "Expected ISO format (YYYY-MM-DDTHH:MM:SS) or epoch seconds. "
        f"Error: {e!r}"
    ) from e
  if min_date > max_date:
    raise ValueError(
        f"Column '{col_name}': 'min' must be less than or equal to 'max'"
    )
  if is_date:
    return min_date, (max_date.date() - min_date.date()).days
  delta = max_date - min_date
  return min_date, delta // datetime.timedelta(microseconds=1)


def compile_pattern_choices(pattern: str) -> tuple[str, ...]:
  """Compiles character choice pools for each token in `pattern`."""
  choices: list[str] = []
  for char in pattern:
    if char == _PATTERN_DIGIT_TOKEN:
      choices.append(string.digits)
    elif char == _PATTERN_ALPHA_TOKEN:
      choices.append(string.ascii_uppercase)
    else:
      choices.append(char)
  return tuple(choices)


def _pattern_domain_cardinality(pattern: str) -> int:
  """Returns the unique string cardinality of `pattern`."""
  return math.prod(len(pool) for pool in compile_pattern_choices(pattern))


def _random_string_domain_cardinality(min_length: int, max_length: int) -> int:
  """Returns the unique string cardinality for `min_length..max_length`."""
  base = len(ALPHANUMERIC_CHARS)
  if max_length >= _MAX_EXACT_RANDOM_STRING_LENGTH:
    return base**_MAX_EXACT_RANDOM_STRING_LENGTH
  return sum(base**length for length in range(min_length, max_length + 1))


def distinct_enum_values(
    values: Sequence[object], parsed_type: ParsedColumnType | None
) -> list[object]:
  """Returns deduplicated non-null enum values after scalar type coercion."""
  seen: set[tuple[type[object], object]] = set()
  distinct: list[object] = []
  for raw_val in values:
    if raw_val is None:
      continue
    coerced = coerce_scalar(raw_val, parsed_type)
    key = (type(coerced), coerced)
    try:
      if key in seen:
        continue
      seen.add(key)
    except TypeError as e:
      raise ValueError(
          f"Unhashable enum value {raw_val!r} is not supported"
      ) from e
    distinct.append(coerced)
  return distinct


def distinct_dictionary_weights(
    weights_by_element: Mapping[str, int | float],
    parsed_type: ParsedColumnType | None,
    *,
    col_name: str = "",
) -> dict[object, float]:
  """Returns positive weights aggregated by coerced dictionary key.

  Args:
    weights_by_element: Raw dictionary mapping string keys to weights.
    parsed_type: Optional parsed primitive type for key coercion.
    col_name: Column name for validation error messages.

  Returns:
    Mapping from coerced dictionary key to summed positive float weight.

  Raises:
    ValueError: If a positive-weight key fails scalar coercion for
      `parsed_type`. Weights are validated when the file is loaded
      (`load_json_dictionary`).
  """
  aggregated: dict[object, float] = {}
  for raw_key, weight in weights_by_element.items():
    if raw_key is None or weight == 0:
      continue
    try:
      coerced = coerce_scalar(raw_key, parsed_type)
    except (ValueError, decimal.InvalidOperation) as e:
      raise ValueError(
          f"Column '{col_name}': Dictionary key {raw_key!r} is invalid for"
          f" column type: {e}"
      ) from e
    aggregated[coerced] = aggregated.get(coerced, 0.0) + float(weight)
  return aggregated


def is_nested_array_element_type(element_type: str) -> bool:
  """Returns True when `element_type` specifies a nested `array` type."""
  elem_lower = element_type.strip().lower()
  return elem_lower == DataType.ARRAY or elem_lower.startswith(
      f"{DataType.ARRAY}<"
  )


def validate_not_nested_array(col_name: str, element_type: str) -> None:
  """Raises ValueError when `element_type` specifies a directly nested array."""
  if is_nested_array_element_type(element_type):
    raise ValueError(
        f"Column '{col_name}': Directly nested arrays"
        " (element_type='array') are not supported; wrap the inner array in"
        " a struct field (e.g. element_type='struct' with fields:"
        " [{name: 'e', type: 'array', ...}])"
    )


class GeneratorType(enum.StrEnum):
  """Supported generator types for synthetic column data."""

  RANGE = "range"
  ENUM = "enum"
  FOREIGN_KEY = "foreign_key"
  DICTIONARY = "dictionary"
  UUID = "uuid"
  RANDOM_STRING = "random_string"
  PATTERN = "pattern"
  EMAIL = "email"


class ColumnConfig(pydantic.BaseModel):
  """Configuration for a single column.

  Attributes:
    name: Column name.
    type: Data type of the column.
    precision: Optional precision for decimal/numeric types.
    scale: Optional scale for decimal/numeric types.
    primary_key: Whether the column is a primary key.
    generator: Type of generator to use.
    null_rate: Rate of null values (0.0 to 1.0).
    min: Minimum value for range generator.
    max: Maximum value for range generator.
    values: List of values for enum generator.
    references: Reference table.column for foreign key generator.
    file_path: Path to dictionary file.
    min_length: Minimum length for random string.
    max_length: Maximum length for random string.
    pattern: Pattern for pattern generator.
    element_type: Type of elements for array.
    min_elements: Minimum number of elements for array.
    max_elements: Maximum number of elements for array.
    fields: Nested fields for struct.
  """

  name: str
  type: DataType | str
  precision: int | None = None
  scale: int | None = None
  primary_key: bool = pydantic.Field(default=False, alias="primary_key")
  generator: GeneratorType | None = None
  null_rate: float = pydantic.Field(
      default=0.0, ge=0.0, le=1.0, alias="nullRate"
  )

  # Generator specific fields
  min: int | float | str | None = None
  max: int | float | str | None = None
  values: list[Any] | None = None
  references: str | None = None
  file_path: str | None = None
  min_length: int | None = pydantic.Field(default=None, ge=0)
  max_length: int | None = pydantic.Field(default=None, ge=0)
  pattern: str | None = None

  # Complex Types fields
  element_type: str | None = None
  min_elements: int | None = pydantic.Field(default=None, ge=0)
  max_elements: int | None = pydantic.Field(default=None, ge=0)
  fields: list[ColumnConfig] | None = None

  model_config = pydantic.ConfigDict(populate_by_name=True)

  @property
  def referenced_table(self) -> str | None:
    """Returns the referenced parent table name for a `foreign_key` column."""
    if not self.references or "." not in self.references:
      return None
    return self.references.rsplit(".", 1)[0]

  def element_column_config(self) -> ColumnConfig:
    """Returns a proxy `ColumnConfig` representing this array's element type."""
    if self.element_type:
      validate_not_nested_array(self.name, self.element_type)
    return self.model_copy(
        update={
            "type": self.element_type,
            "element_type": None,
            "null_rate": 0.0,
            "primary_key": False,
        }
    )

  def validate_not_self_referential_primary_key(self, table_name: str) -> None:
    """Raises ValueError if this column is a self-referential primary key."""
    if (
        self.primary_key
        and self.generator == GeneratorType.FOREIGN_KEY
        and self.referenced_table == table_name
    ):
      prefix = column_error_prefix(self.name, table_name)
      raise ValueError(
          f"{prefix}: primary key column cannot be a self-referential foreign"
          " key"
      )

  def _validate_complex_column(self, type_lower: str) -> bool:
    """Validates `array` and `struct` columns; returns True if complex."""
    if type_lower not in (DataType.ARRAY, DataType.STRUCT):
      return False
    if self.primary_key:
      raise ValueError(
          f"Column '{self.name}': 'primary_key' is not supported for"
          f" complex type '{type_lower}'"
      )
    if self.fields:
      for field in self.fields:
        if field.primary_key:
          raise ValueError(
              f"Column '{self.name}': 'primary_key' is not supported on"
              f" nested field '{field.name}'"
          )
    if type_lower == DataType.ARRAY:
      if not self.element_type:
        raise ValueError(
            f"Column '{self.name}': Array type requires 'element_type'"
        )
      elem_lower = self.element_type.strip().lower()
      validate_not_nested_array(self.name, self.element_type)
      if elem_lower == DataType.STRUCT:
        if not self.fields:
          raise ValueError(
              f"Column '{self.name}': Struct array requires 'fields'"
          )
      else:
        elem_parsed = self.resolve_parsed_type(self.element_type)
        if self.generator == GeneratorType.RANGE:
          _validate_range_bounds(
              self.name,
              col_type=elem_lower,
              parsed_type=elem_parsed,
              min_val=self.min,
              max_val=self.max,
          )
        elif self.generator == GeneratorType.ENUM:
          _validate_enum_values(self.name, elem_parsed, self.values)
      return True

    if not self.fields:
      raise ValueError(f"Column '{self.name}': Struct type requires 'fields'")
    return True

  def parsed_type(self, type_raw: str | None = None) -> ParsedColumnType:
    """Returns the parsed primitive type; raises ValueError if unsupported."""
    return parse_column_type(
        str(self.type) if type_raw is None else type_raw,
        precision=self.precision,
        scale=self.scale,
    )

  @property
  def is_nullable(self) -> bool:
    """Returns True when this column is configured to allow NULL values."""
    return not self.primary_key and self.null_rate > 0

  def resolve_parsed_type(
      self, type_raw: str | None = None
  ) -> ParsedColumnType | None:
    """Resolves `ParsedColumnType` for known primitive `DataType` names."""
    raw = str(self.type) if type_raw is None else type_raw
    type_lower = raw.strip().lower()
    if type_lower in (DataType.ARRAY, DataType.STRUCT):
      return None
    base_candidate = type_lower.split("(", 1)[0].strip()
    is_known_type = base_candidate in _DATA_TYPE_NAMES
    if not (
        is_known_type
        or "(" in type_lower
        or self.precision is not None
        or self.scale is not None
    ):
      return None
    try:
      return self.parsed_type(raw)
    except ValueError as e:
      raise ValueError(f"Column '{self.name}': {e}") from e

  @pydantic.model_validator(mode="after")
  def validate_generator_fields(self) -> ColumnConfig:
    """Validates that generator-specific fields and type parameters are valid."""
    if self.primary_key:
      self.null_rate = 0.0
    type_lower = str(self.type).strip().lower()
    if self._validate_complex_column(type_lower):
      return self

    parsed_type = self.resolve_parsed_type(str(self.type))
    if self.primary_key and parsed_type is not None and parsed_type.is_float:
      raise ValueError(
          f"Column '{self.name}': 'primary_key' is not supported for"
          f" floating-point type '{parsed_type.base_type}'"
      )
    match self.generator:
      case GeneratorType.RANGE:
        range_card = _range_domain_cardinality(
            self.name,
            col_type=type_lower,
            parsed_type=parsed_type,
            min_val=self.min,
            max_val=self.max,
        )
        if self.primary_key and range_card is None:
          raise ValueError(
              f"Column '{self.name}': 'primary_key' is not supported for"
              " floating-point range"
          )
      case GeneratorType.ENUM:
        _validate_enum_values(self.name, parsed_type, self.values)
        if self.primary_key and not any(
            val is not None for val in self.values or ()
        ):
          raise ValueError(
              f"Column '{self.name}': primary key 'enum' requires at least one"
              " non-null value"
          )
      case GeneratorType.FOREIGN_KEY:
        if not self.references:
          raise ValueError(
              f"Column '{self.name}': Generator 'foreign_key' requires"
              " 'references'"
          )
        if "." not in self.references:
          raise ValueError(
              f"Column '{self.name}': 'references' must be in 'table.column'"
              " format"
          )
      case GeneratorType.DICTIONARY:
        if not self.file_path:
          raise ValueError(
              f"Column '{self.name}': Generator 'dictionary' requires"
              " 'file_path'"
          )
      case GeneratorType.RANDOM_STRING:
        if self.min_length is None or self.max_length is None:
          raise ValueError(
              f"Column '{self.name}': Generator 'random_string' requires"
              " 'min_length' and 'max_length'"
          )
        if self.min_length > self.max_length:
          raise ValueError(
              f"Column '{self.name}': 'min_length' must be less than or equal"
              " to 'max_length'"
          )
      case GeneratorType.PATTERN:
        if not self.pattern:
          raise ValueError(
              f"Column '{self.name}': Generator 'pattern' requires 'pattern'"
          )
      case GeneratorType.UUID | GeneratorType.EMAIL:
        pass
      case None:
        raise ValueError(
            f"Column '{self.name}' of type '{self.type}' requires a 'generator'"
        )

    return self


# Resolve recursive reference for nested structs
ColumnConfig.model_rebuild()


def column_error_prefix(col_name: str, table_name: str = "") -> str:
  """Returns `'Table <t> column <c>'` if `table_name` is set, else `'Column <c>'`."""
  if table_name:
    return f"Table '{table_name}' column '{col_name}'"
  return f"Column '{col_name}'"


def column_domain_cardinality(col_config: ColumnConfig) -> int | None:
  """Returns the maximum number of unique non-null values `col_config` produces.

  Args:
    col_config: Column configuration to inspect.

  Returns:
    The integer cardinality of the column's generator domain, or `None` when
    cardinality depends on external files or runtime context (`dictionary` and
    `foreign_key`).
  """
  col_type = str(col_config.type).strip().lower()
  if col_type in (DataType.ARRAY, DataType.STRUCT):
    return None
  parsed_type = col_config.resolve_parsed_type(str(col_config.type))

  match col_config.generator:
    case GeneratorType.RANGE:
      if col_config.min is None or col_config.max is None:
        return None
      return _range_domain_cardinality(
          col_config.name,
          col_type=col_type,
          parsed_type=parsed_type,
          min_val=col_config.min,
          max_val=col_config.max,
      )

    case GeneratorType.ENUM:
      if not col_config.values:
        return 0
      return len(distinct_enum_values(col_config.values, parsed_type))

    case GeneratorType.PATTERN:
      if not col_config.pattern:
        return 0
      return _pattern_domain_cardinality(col_config.pattern)

    case GeneratorType.RANDOM_STRING:
      if col_config.min_length is None or col_config.max_length is None:
        return None
      return _random_string_domain_cardinality(
          col_config.min_length, col_config.max_length
      )

    case GeneratorType.UUID:
      return 1 << UUID_BIT_WIDTH

    case GeneratorType.EMAIL:
      return EMAIL_ID_MAX - EMAIL_ID_MIN + 1

    case _:  # foreign_key, dictionary, and unknown generators.
      return None


def check_primary_key_cardinality_value(
    col_config: ColumnConfig,
    cardinality: int | None,
    rows: int,
    *,
    table_name: str = "",
) -> None:
  """Raises ValueError if `cardinality` is smaller than `rows`."""
  if not col_config.primary_key or rows <= 0:
    return
  if cardinality is not None and cardinality < rows:
    prefix = column_error_prefix(col_config.name, table_name)
    raise ValueError(
        f"{prefix}: primary key generator '{col_config.generator}' can"
        f" produce at most {cardinality} unique values, which is fewer than"
        f" the requested {rows} rows"
    )


def check_composite_primary_key_cardinality(
    table_name: str,
    pk_cols: Sequence[ColumnConfig],
    cardinalities: Sequence[int | None],
    rows: int,
) -> None:
  """Validates single or composite primary key cardinality against `rows`."""
  if not pk_cols or rows <= 0:
    return
  if len(pk_cols) == 1:
    check_primary_key_cardinality_value(
        pk_cols[0], cardinalities[0], rows, table_name=table_name
    )
    return
  for col, card in zip(pk_cols, cardinalities):
    if card is not None and card <= 0:
      check_primary_key_cardinality_value(col, card, 1, table_name=table_name)
  if all(card is not None for card in cardinalities):
    total = math.prod(card for card in cardinalities if card is not None)
    if total < rows:
      col_names = ", ".join(f"'{col.name}'" for col in pk_cols)
      raise ValueError(
          f"Table '{table_name}': composite primary key ({col_names}) can"
          f" produce at most {total} unique tuples, which is fewer than the"
          f" requested {rows} rows"
      )


# --- Table and Main Config Models ---


class TableConfig(pydantic.BaseModel):
  """Configuration for a single table.

  Attributes:
    name: Logical table name (or source table name / FQN).
    source_name: Optional explicit Databricks source table name or FQN.
    target_name: Optional explicit BigQuery target table name (`<table>`,
      `<dataset>.<table>`, or `<project>.<dataset>.<table>`).
    rows: Number of rows to generate.
    seed: Random seed.
    null_rate: Default null rate for the table.
    duplicate_rate: Rate of duplicate rows.
    columns: List of column configurations.
  """

  name: str
  source_name: str | None = pydantic.Field(default=None, alias="sourceName")
  target_name: str | None = pydantic.Field(default=None, alias="targetName")
  rows: int = pydantic.Field(..., gt=0)
  seed: int
  null_rate: float = pydantic.Field(
      default=0.0, ge=0.0, le=1.0, alias="nullRate"
  )
  duplicate_rate: float = pydantic.Field(default=0.0, ge=0.0, le=1.0)
  columns: list[ColumnConfig]

  model_config = pydantic.ConfigDict(populate_by_name=True)

  @pydantic.field_validator("name")
  @classmethod
  def _require_plain_name(cls, name: str) -> str:
    """Refuses names that would place the output file outside its folder."""
    if name in ("", ".", "..") or any(char in name for char in "/\\:\0"):
      raise ValueError(
          f"Table name {name!r} must be a plain name: no '/', '\\', ':' or"
          " NUL, and not '', '.' or '..'"
      )
    return name

  @pydantic.model_validator(mode="after")
  def apply_default_table_null_rate(self) -> TableConfig:
    """Propagates table-level `null_rate` to columns that omit `null_rate`."""
    if self.null_rate > 0:
      for col in self.columns:
        if (
            "null_rate" not in col.model_fields_set
            and not col.primary_key
            and str(col.type).strip().lower() != DataType.ARRAY
        ):
          col.null_rate = self.null_rate
    return self

  @pydantic.model_validator(mode="after")
  def validate_primary_keys(self) -> TableConfig:
    """Validates primary key self-references and domain cardinality."""
    pk_cols = [col for col in self.columns if col.primary_key]
    for col in pk_cols:
      col.validate_not_self_referential_primary_key(self.name)
    cardinalities = [column_domain_cardinality(col) for col in pk_cols]
    check_composite_primary_key_cardinality(
        self.name, pk_cols, cardinalities, self.rows
    )
    return self


class DataGenConfig(pydantic.BaseModel):
  """Main configuration model.

  Attributes:
    destinations: Destination configurations.
    output: Output configurations.
    tables: List of table configurations.
  """

  destinations: Destinations | None = None
  output: OutputConfig = pydantic.Field(default_factory=OutputConfig)
  tables: list[TableConfig] = pydantic.Field(default_factory=list)

  @pydantic.model_validator(mode="after")
  def validate_foreign_key_primary_keys(self) -> DataGenConfig:
    """Validates that foreign-key primary keys have enough parent rows."""
    table_by_name = {table.name: table for table in self.tables}
    for table in self.tables:
      pk_cols = [col for col in table.columns if col.primary_key]
      if not pk_cols:
        continue
      if len(pk_cols) == 1:
        col = pk_cols[0]
        if col.generator != GeneratorType.FOREIGN_KEY or not col.references:
          continue
        parent = table_by_name.get(col.referenced_table or "")
        max_parent_unique = _max_parent_unique_rows(parent)
        if max_parent_unique is None:
          continue
        if max_parent_unique < table.rows:
          prefix = column_error_prefix(col.name, table.name)
          raise ValueError(
              f"{prefix}: primary key foreign_key references"
              f" '{col.references}' with {max_parent_unique} rows, which is"
              f" fewer than the requested {table.rows} rows"
          )
        continue
      cardinalities: list[int | None] = []
      for col in pk_cols:
        if col.generator == GeneratorType.FOREIGN_KEY and col.references:
          parent = table_by_name.get(col.referenced_table or "")
          cardinalities.append(_max_parent_unique_rows(parent))
        else:
          cardinalities.append(column_domain_cardinality(col))
      check_composite_primary_key_cardinality(
          table.name, pk_cols, cardinalities, table.rows
      )
    return self


def _max_parent_unique_rows(parent: TableConfig | None) -> int | None:
  """Returns the upper bound on distinct rows generated by `parent`."""
  if parent is None:
    return None
  return 1 if parent.duplicate_rate >= 1.0 else parent.rows


# --- Parser and Validator Functions ---


class InvalidConfigError(ValueError):
  """Raised by `load_config` when the configuration or a dictionary is invalid."""


def config_base_dir(config_path: pathlib.Path | str) -> pathlib.Path:
  """Returns the folder that relative paths in the configuration resolve from.

  Args:
    config_path: Configuration YAML file or hierarchical root directory.

  Returns:
    The resolved root directory, or the folder of the resolved YAML file
    (symlinks followed), so validation and generation share one root.
  """
  resolved = pathlib.Path(config_path).resolve()
  return resolved if resolved.is_dir() else resolved.parent


def _load_monolithic_config(config_path: pathlib.Path) -> DataGenConfig:
  """Loads configuration in monolithic mode.

  Args:
    config_path: Path to the monolithic configuration YAML file.

  Returns:
    The loaded DataGenConfig.

  Raises:
    ValueError: If YAML is invalid or schema validation fails.
  """
  with open(config_path, "r", encoding="utf-8") as yaml_file:
    try:
      config_dict: dict[str, Any] = yaml.safe_load(yaml_file)
    except yaml.YAMLError as e:
      raise ValueError(f"Invalid YAML format: {e!r}") from e

  if not isinstance(config_dict, dict):
    raise ValueError(
        f"Expected a dictionary in {config_path}, got"
        f" {type(config_dict).__name__}"
    )

  try:
    config = DataGenConfig(**config_dict)
  except pydantic.ValidationError as e:
    raise ValueError(f"Configuration validation failed:\n{e!r}") from e

  return config


def _load_hierarchical_config(config_path: pathlib.Path) -> DataGenConfig:
  """Loads configuration in hierarchical mode.

  Args:
    config_path: Path to the root directory containing datagen.yaml and tables.

  Returns:
    The loaded DataGenConfig.

  Raises:
    ValueError: If YAML is invalid or schema validation fails.
  """
  main_yaml = None
  for filename in _ROOT_CONFIG_FILENAMES:
    candidate = config_path / filename
    if candidate.exists():
      main_yaml = candidate
      break

  if main_yaml is None:
    raise ValueError(
        f"Hierarchical root directory {config_path} must contain datagen.yaml"
        " or datagen.yml"
    )

  with open(main_yaml, "r", encoding="utf-8") as yaml_file:
    try:
      config_dict: dict[str, Any] = yaml.safe_load(yaml_file)
    except yaml.YAMLError as e:
      raise ValueError(f"Invalid YAML format in {main_yaml.name}: {e!r}") from e

  if not isinstance(config_dict, dict):
    raise ValueError(
        f"Expected a dictionary in {main_yaml}, got"
        f" {type(config_dict).__name__}"
    )

  tables = _load_tables_from_directory(config_path)
  merged_config_dict = {**config_dict, "tables": tables}

  try:
    config = DataGenConfig(**merged_config_dict)
  except pydantic.ValidationError as e:
    raise ValueError(f"Global configuration validation failed:\n{e!r}") from e

  return config


def _load_tables_from_directory(
    config_path: pathlib.Path,
) -> list[TableConfig]:
  """Walks directory to load table configurations.

  Args:
    config_path: Root directory to search for table configuration files.

  Returns:
    List of loaded TableConfig objects.
  """
  tables: list[TableConfig] = []
  for yaml_file in sorted(config_path.rglob("*")):
    if (
        not yaml_file.is_file()
        or yaml_file.suffix not in _SUPPORTED_YAML_EXTENSIONS
    ):
      continue
    if (
        yaml_file.parent == config_path
        and yaml_file.name in _ROOT_CONFIG_FILENAMES
    ):
      continue

    try:
      rel_root = yaml_file.parent.relative_to(config_path)
    except ValueError:
      continue

    table = _load_single_table_hierarchical(
        yaml_file, path_parts=rel_root.parts
    )
    tables.append(table)

  return tables


def _load_single_table_hierarchical(
    table_path: pathlib.Path,
    *,
    path_parts: Sequence[str],
) -> TableConfig:
  """Loads a single table config in hierarchical mode.

  Args:
    table_path: Path to the table YAML file.
    path_parts: Relative path parts representing database and schema names.

  Returns:
    Loaded TableConfig object.

  Raises:
    ValueError: If table YAML is invalid or schema validation fails.
  """
  table_name_from_file = table_path.stem
  fqn_parts = (*path_parts, table_name_from_file)
  fqn = ".".join(fqn_parts)

  with open(table_path, "r", encoding="utf-8") as yaml_file:
    try:
      table_dict = yaml.safe_load(yaml_file)
    except yaml.YAMLError as e:
      raise ValueError(
          f"Invalid YAML format in table config {table_path}: {e!r}"
      ) from e

  if not isinstance(table_dict, dict):
    raise ValueError(
        f"Expected a dictionary in table config {table_path}, got"
        f" {type(table_dict).__name__}"
    )

  table_dict_with_name = {**table_dict, "name": fqn}
  try:
    return TableConfig(**table_dict_with_name)
  except pydantic.ValidationError as e:
    raise ValueError(
        f"Validation failed for table config {table_path}:\n{e!r}"
    ) from e


def load_config(config_path: pathlib.Path | str) -> DataGenConfig:
  """Loads and validates configuration from a YAML file or directory.

  Args:
    config_path: Path to configuration YAML file or hierarchical root directory.

  Returns:
    Loaded and validated DataGenConfig object.

  Raises:
    FileNotFoundError: If configuration path does not exist.
    InvalidConfigError: If the configuration or a dictionary is invalid.
  """
  config_path_obj = pathlib.Path(config_path)
  if not config_path_obj.exists():
    raise FileNotFoundError(
        f"Configuration file or directory not found: {config_path}"
    )

  try:
    config = (
        _load_monolithic_config(config_path_obj)
        if config_path_obj.is_file()
        else _load_hierarchical_config(config_path_obj)
    )
    validate_dictionaries(config, base_dir=config_base_dir(config_path_obj))
  except ValueError as e:
    raise InvalidConfigError(str(e)) from e
  return config


def validate_dictionaries(
    config: DataGenConfig, *, base_dir: pathlib.Path | str
) -> None:
  """Validates dictionary files exist, sum to 100%, and meet PK cardinality.

  Args:
    config: DataGenConfig containing tables and columns to validate.
    base_dir: Base directory from which relative dictionary paths are resolved.

  Raises:
    ValueError: If a dictionary cannot be loaded, is not a map, probabilities
      do not sum to 100%, or primary key columns cannot produce `rows` unique
      keys.
  """
  base_dir_obj = pathlib.Path(base_dir)
  table_by_name = {table.name: table for table in config.tables}
  for table in config.tables:
    dict_card_by_col: dict[str, int] = {}
    for column_config in table.columns:
      dict_card = _validate_column_dict(
          column_config,
          base_dir=base_dir_obj,
          table_name=table.name,
      )
      if dict_card is not None:
        dict_card_by_col[column_config.name] = dict_card
    pk_cols = [col for col in table.columns if col.primary_key]
    if not pk_cols:
      continue
    if len(pk_cols) == 1:
      pk_col = pk_cols[0]
      if pk_col.name in dict_card_by_col:
        check_primary_key_cardinality_value(
            pk_col,
            dict_card_by_col[pk_col.name],
            table.rows,
            table_name=table.name,
        )
      continue
    cardinalities: list[int | None] = []
    for col in pk_cols:
      if col.name in dict_card_by_col:
        cardinalities.append(dict_card_by_col[col.name])
      elif col.generator == GeneratorType.FOREIGN_KEY and col.references:
        parent = table_by_name.get(col.referenced_table or "")
        cardinalities.append(_max_parent_unique_rows(parent))
      else:
        cardinalities.append(column_domain_cardinality(col))
    check_composite_primary_key_cardinality(
        table.name, pk_cols, cardinalities, table.rows
    )


@functools.lru_cache(maxsize=_DEFAULT_LRU_CACHE_MAXSIZE)
def _load_json_dictionary_cached(
    dict_path_str: str,
) -> types.MappingProxyType[str, int | float]:
  """Reads a JSON dictionary; errors name the file and key, never a value."""
  try:
    with open(dict_path_str, "r", encoding="utf-8") as json_file:
      weights_by_element = json.load(json_file)
  except json.JSONDecodeError as e:
    raise ValueError(
        f"Invalid JSON in dictionary file {dict_path_str}: {e!r}"
    ) from e
  except UnicodeDecodeError as e:
    raise ValueError(
        f"Dictionary file {dict_path_str} is not valid UTF-8 (byte {e.start})"
    ) from e
  except OSError as e:
    raise ValueError(
        f"Cannot read dictionary file {dict_path_str}: {e.strerror}"
    ) from e

  if not isinstance(weights_by_element, dict):
    raise ValueError(
        f"Dictionary file {dict_path_str} must contain a JSON object (map)"
    )
  for key, weight in weights_by_element.items():
    # The chained bounds also refuse NaN, +-inf and ints above float range
    # (`math.isfinite` raises OverflowError on such ints).
    if (
        isinstance(weight, bool)
        or not isinstance(weight, (int, float))
        or not 0 <= weight <= sys.float_info.max
    ):
      raise ValueError(
          f"Dictionary weight for key {key!r} must be a finite non-negative"
          f" number (file {dict_path_str})"
      )

  return types.MappingProxyType(weights_by_element)


def load_json_dictionary(
    file_path: pathlib.Path | str, *, base_dir: pathlib.Path | str
) -> types.MappingProxyType[str, int | float]:
  """Loads and caches a JSON dictionary file that resolves inside `base_dir`.

  Args:
    file_path: Dictionary path from the config, relative to `base_dir`.
    base_dir: Config folder. The resolved file (symlinks followed) must be
      inside it.

  Returns:
    Read-only mapping of element values to finite non-negative weights.

  Raises:
    ValueError: If the path has a NUL or a drive or UNC prefix, the file
      resolves outside `base_dir`, cannot be read, is not a JSON object, or
      holds a weight that is not a finite non-negative number.
  """
  file_path_str = str(file_path)
  if "\0" in file_path_str or pathlib.PureWindowsPath(file_path_str).drive:
    raise ValueError(
        f"Dictionary file_path {file_path_str!r} must not contain NUL or a"
        " drive or UNC prefix"
    )
  root = pathlib.Path(base_dir).resolve()
  dict_path = (root / file_path).resolve()
  if not dict_path.is_relative_to(root):
    raise ValueError(
        f"Dictionary file_path {file_path_str!r} resolves outside the config"
        f" folder {root}"
    )
  return _load_json_dictionary_cached(str(dict_path))


def _validate_column_dict(
    column_config: ColumnConfig,
    *,
    base_dir: pathlib.Path,
    table_name: str = "",
) -> int | None:
  """Validates dictionary for a column and returns distinct key cardinality."""
  distinct_count: int | None = None
  if (
      column_config.generator == GeneratorType.DICTIONARY
      and column_config.file_path
  ):
    dict_path = base_dir / column_config.file_path
    try:
      weights_by_element = load_json_dictionary(
          column_config.file_path, base_dir=base_dir
      )
    except ValueError as e:
      prefix = column_error_prefix(column_config.name, table_name)
      raise ValueError(f"{prefix}: {e}") from e
    type_for_validation = str(column_config.type)
    if (
        type_for_validation.strip().lower() == DataType.ARRAY
        and column_config.element_type
    ):
      type_for_validation = column_config.element_type
    parsed_type = column_config.resolve_parsed_type(type_for_validation)
    distinct_weights = distinct_dictionary_weights(
        weights_by_element, parsed_type, col_name=column_config.name
    )

    total_prob = sum(weights_by_element.values(), 0.0)
    if not math.isclose(
        total_prob, _EXPECTED_PROBABILITY_SUM, abs_tol=_PROBABILITY_TOLERANCE
    ):
      raise ValueError(
          f"Column '{column_config.name}': Dictionary {dict_path} probabilities"
          f" must sum to {_EXPECTED_PROBABILITY_SUM}, but got {total_prob}"
      )
    distinct_count = len(distinct_weights)

  if column_config.fields:
    for child_col in column_config.fields:
      _validate_column_dict(
          child_col,
          base_dir=base_dir,
          table_name=table_name,
      )
  return distinct_count
