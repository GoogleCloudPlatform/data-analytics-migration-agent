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

"""Exporters for generated data."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
import csv
import datetime
import decimal
import enum
import json
import logging
import os
import types
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from . import config

logger = logging.getLogger(__name__)

_MAX_DECIMAL128_PRECISION: int = 38


class OutputFormat(enum.StrEnum):
  """Supported export file formats."""

  PARQUET = "parquet"
  CSV = "csv"
  JSONL = "jsonl"


_PRIMITIVE_ARROW_TYPES: Mapping[config.DataType, pa.DataType] = (
    types.MappingProxyType({
        config.DataType.TINYINT: pa.int8(),
        config.DataType.BYTE: pa.int8(),
        config.DataType.BYTEINT: pa.int8(),
        config.DataType.INT8: pa.int8(),
        config.DataType.SMALLINT: pa.int16(),
        config.DataType.SHORT: pa.int16(),
        config.DataType.INT16: pa.int16(),
        config.DataType.INT: pa.int32(),
        config.DataType.INTEGER: pa.int32(),
        config.DataType.INT32: pa.int32(),
        config.DataType.BIGINT: pa.int64(),
        config.DataType.LONG: pa.int64(),
        config.DataType.INT64: pa.int64(),
        config.DataType.FLOAT: pa.float64(),
        config.DataType.DOUBLE: pa.float64(),
        config.DataType.FLOAT64: pa.float64(),
        config.DataType.STRING: pa.string(),
        config.DataType.TEXT: pa.string(),
        config.DataType.VARCHAR: pa.string(),
        config.DataType.UUID: pa.string(),
        config.DataType.BOOLEAN: pa.bool_(),
        config.DataType.BOOL: pa.bool_(),
        config.DataType.DATE: pa.date32(),
        config.DataType.TIMESTAMP: pa.timestamp("us"),
    })
)


def export_table(
    rows: Sequence[Mapping[str, Any]],
    table_config: config.TableConfig,
    output_dir: str | os.PathLike[str],
    format_: OutputFormat | str,
) -> None:
  """Exports generated table rows to disk.

  Args:
    rows: Sequence of row mappings to export.
    table_config: Configuration for the table.
    output_dir: Directory where the output file will be written.
    format_: Output format name ('parquet', 'csv', or 'jsonl') or OutputFormat.

  Raises:
    ValueError: If format_ is unsupported.
  """
  if not rows:
    logger.warning("No rows to export for table '%s'", table_config.name)
    return

  os.makedirs(output_dir, exist_ok=True)

  try:
    fmt = OutputFormat(str(format_).lower())
  except ValueError:
    raise ValueError(f"Unsupported output format: {format_}") from None

  match fmt:
    case OutputFormat.PARQUET:
      _export_parquet(rows, table_config, str(output_dir))
    case OutputFormat.CSV:
      _export_csv(rows, table_config, str(output_dir))
    case OutputFormat.JSONL:
      _export_jsonl(rows, table_config, str(output_dir))


def _coerce_primitive_for_arrow(
    val: object, parsed: config.ParsedColumnType
) -> object:
  """Coerces a non-null primitive value into a PyArrow-compatible type."""
  if parsed.is_decimal:
    _, scale = parsed.decimal_params
    return config.quantize_decimal(val, scale)
  if parsed.is_integer:
    if isinstance(val, (int, float, decimal.Decimal)) and not isinstance(
        val, bool
    ):
      return int(val)
    return val
  match parsed.base_type:
    case config.DataType.DATE:
      if isinstance(val, str):
        return datetime.date.fromisoformat(val)
      if isinstance(val, (int, float)) and not isinstance(val, bool):
        return config.parse_date_bound(val).date()
      return val
    case config.DataType.TIMESTAMP:
      if isinstance(val, (str, int, float)) and not isinstance(val, bool):
        return config.parse_date_bound(val)
      if isinstance(val, datetime.datetime) and val.tzinfo is not None:
        return val.astimezone(datetime.timezone.utc).replace(tzinfo=None)
      return val
    case _:
      return val


def _coerce_struct_fields(
    val: object, field_coercers: Mapping[str, Callable[[object], object]]
) -> object:
  """Coerces a mapping's values using per-field coercers."""
  if not isinstance(val, Mapping):
    return val
  return {
      k: coercer(v) if (coercer := field_coercers.get(k)) is not None else v
      for k, v in val.items()
  }


def _build_column_coercer(
    col: config.ColumnConfig,
) -> Callable[[object], object]:
  """Builds a per-column coercion function for PyArrow export."""
  col_type = str(col.type).strip().lower()
  if col_type == config.DataType.ARRAY and col.element_type:
    elem_coercer = _build_column_coercer(col.element_column_config())
    return lambda val: (
        [elem_coercer(item) for item in val]
        if isinstance(val, (list, tuple))
        else val
    )
  if col_type == config.DataType.STRUCT and col.fields:
    field_coercers = {f.name: _build_column_coercer(f) for f in col.fields}
    return lambda val: _coerce_struct_fields(val, field_coercers)

  try:
    parsed = col.parsed_type()
  except ValueError:
    return lambda val: val
  return lambda val: (
      None if val is None else _coerce_primitive_for_arrow(val, parsed)
  )


def _has_non_nullable_field(field: pa.Field) -> bool:
  """Returns True when `field` or any nested subfield has `nullable=False`."""
  if not field.nullable:
    return True
  if pa.types.is_struct(field.type):
    return any(_has_non_nullable_field(c) for c in field.type)
  if pa.types.is_list(field.type):
    return _has_non_nullable_field(field.type.value_field)
  return False


def _relax_nullable_field(
    field: pa.Field, values: Sequence[object]
) -> pa.Field:
  """Relaxes `field.nullable` when `values` (or nested values) contain None."""
  if not _has_non_nullable_field(field):
    return field
  field_type = field.type
  if pa.types.is_struct(field_type):
    maps = [v for v in values if isinstance(v, Mapping)]
    field_type = pa.struct([
        _relax_nullable_field(child, [m.get(child.name) for m in maps])
        if _has_non_nullable_field(child)
        else child
        for child in field_type
    ])
  elif pa.types.is_list(field_type) and _has_non_nullable_field(
      field_type.value_field
  ):
    elems: list[object] = []
    for v in values:
      if isinstance(v, (list, tuple)):
        elems.extend(v)
    field_type = pa.list_(_relax_nullable_field(field_type.value_field, elems))
  nullable = field.nullable or any(v is None for v in values)
  return pa.field(field.name, field_type, nullable=nullable)


def _export_parquet(
    rows: Sequence[Mapping[str, Any]],
    table_config: config.TableConfig,
    output_dir: str,
) -> None:
  """Exports rows to Parquet format using PyArrow, preserving types.

  Args:
    rows: Sequence of row mappings.
    table_config: Configuration for the table.
    output_dir: Output directory path.
  """
  file_path = os.path.join(output_dir, f"{table_config.name}.parquet")

  # Convert dict rows to dict of lists (columnar format required by PyArrow)
  # and build the PyArrow schema (relaxing non-nullable fields if actual values
  # contain None, e.g. self-referential FK root rows).
  columnar_values_by_name: dict[str, list[object]] = {}
  fields: list[pa.Field] = []
  for col in table_config.columns:
    coercer = _build_column_coercer(col)
    col_values = [coercer(row.get(col.name)) for row in rows]
    columnar_values_by_name[col.name] = col_values
    fields.append(_relax_nullable_field(_get_arrow_field(col), col_values))

  schema = pa.schema(fields)
  table = pa.Table.from_pydict(columnar_values_by_name, schema=schema)
  pq.write_table(table, file_path)
  logger.info("Exported %d rows to %s", len(rows), file_path)


def _get_arrow_field(col: config.ColumnConfig) -> pa.Field:
  """Maps ColumnConfig to PyArrow Field.

  Args:
    col: ColumnConfig to map.

  Returns:
    PyArrow Field corresponding to the column.
  """
  return pa.field(col.name, _get_arrow_type(col), nullable=col.is_nullable)


def _get_arrow_type(col: config.ColumnConfig) -> pa.DataType:
  """Maps logical types to PyArrow types.

  Args:
    col: ColumnConfig to map.

  Returns:
    PyArrow DataType.

  Raises:
    ValueError: If array or struct definitions are incomplete or type is
      unknown.
  """
  col_type = str(col.type).strip().lower()
  match col_type:
    case config.DataType.ARRAY:
      if not col.element_type:
        raise ValueError(f"Array column '{col.name}' missing 'element_type'")
      return pa.list_(_get_arrow_type(col.element_column_config()))
    case config.DataType.STRUCT:
      if not col.fields:
        raise ValueError(f"Struct column '{col.name}' missing 'fields'")
      struct_fields = [_get_arrow_field(child) for child in col.fields]
      return pa.struct(struct_fields)

  try:
    parsed = col.parsed_type()
  except ValueError as e:
    raise ValueError(f"Unsupported type mapping for Parquet: {col.type}") from e

  if parsed.is_decimal:
    precision, scale = parsed.decimal_params
    if precision <= _MAX_DECIMAL128_PRECISION:
      return pa.decimal128(precision, scale)
    return pa.decimal256(precision, scale)

  arrow_type = _PRIMITIVE_ARROW_TYPES.get(parsed.base_type)
  if arrow_type is not None:
    return arrow_type

  raise ValueError(f"Unsupported type mapping for Parquet: {col.type}")


def _export_csv(
    rows: Sequence[Mapping[str, Any]],
    table_config: config.TableConfig,
    output_dir: str,
) -> None:
  """Exports rows to CSV.

  Note: Complex types will be serialized as JSON strings.

  Args:
    rows: Sequence of row mappings.
    table_config: Configuration for the table.
    output_dir: Directory where CSV will be written.
  """
  file_path = os.path.join(output_dir, f"{table_config.name}.csv")

  if not rows:
    return

  fieldnames = [col.name for col in table_config.columns]

  with open(file_path, "w", newline="", encoding="utf-8") as csvfile:
    writer = csv.DictWriter(csvfile, fieldnames=fieldnames)
    writer.writeheader()

    for row in rows:
      processed_row = {
          col_name: (
              json.dumps(row[col_name], default=str)
              if isinstance(row.get(col_name), (list, dict))
              else row.get(col_name)
          )
          for col_name in fieldnames
      }
      writer.writerow(processed_row)

  logger.info("Exported %d rows to %s", len(rows), file_path)


def _export_jsonl(
    rows: Sequence[Mapping[str, Any]],
    table_config: config.TableConfig,
    output_dir: str,
) -> None:
  """Exports rows to JSON Lines.

  Args:
    rows: Sequence of row mappings.
    table_config: Configuration for the table.
    output_dir: Output directory path.
  """
  file_path = os.path.join(output_dir, f"{table_config.name}.jsonl")

  with open(file_path, "w", encoding="utf-8") as jsonlfile:
    for row in rows:
      filtered_row = {
          col.name: row.get(col.name) for col in table_config.columns
      }
      jsonlfile.write(json.dumps(filtered_row, default=str) + "\n")

  logger.info("Exported %d rows to %s", len(rows), file_path)
