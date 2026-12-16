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

"""Data generation engine for synthetic data generator."""

from __future__ import annotations

import collections
from collections.abc import Mapping, Sequence, Set as AbstractSet
import copy
import datetime
import logging
import math
import pathlib
import random
import sys
from typing import Any
import uuid

from . import config

logger = logging.getLogger(__name__)

_MAX_CHILD_SEED: int = 1_000_000
_DEFAULT_MIN_ARRAY_ELEMENTS: int = 0
_DEFAULT_MAX_ARRAY_ELEMENTS: int = 5
_DEFAULT_ROOT_NODES_RATIO: float = 0.05
_DEFAULT_UNIQUE_SAMPLE_SIZE: int = 10_000
_MAX_UNIQUE_RETRIES: int = 10_000


class GenerationContext:
  """Context carried during generation, holding foreign key references."""

  def __init__(self) -> None:
    """Initializes an empty GenerationContext."""
    self.pk_values_by_column_fqn: collections.defaultdict[str, list[Any]] = (
        collections.defaultdict(list)
    )  # "table.column" -> list of values

  def add_primary_keys(
      self, table_name: str, col_name: str, values: Sequence[Any]
  ) -> None:
    """Adds a sequence of generated primary key values to the context."""
    self.pk_values_by_column_fqn[f"{table_name}.{col_name}"] = list(values)

  def append_primary_key(
      self, table_name: str, col_name: str, value: Any
  ) -> None:
    """Appends a single primary key value to the pool."""
    key = f"{table_name}.{col_name}"
    self.pk_values_by_column_fqn[key].append(value)

  def get_foreign_key_candidates(self, reference: str) -> Sequence[Any]:
    """Returns the non-empty primary key candidate pool for `reference`."""
    if reference not in self.pk_values_by_column_fqn:
      raise ValueError(f"Reference '{reference}' not found in generated keys.")
    candidates = self.pk_values_by_column_fqn[reference]
    if not candidates:
      raise ValueError(
          f"Reference '{reference}' has no generated keys to select from."
      )
    return candidates

  def get_foreign_key_candidate(
      self, reference: str, random_inst: random.Random
  ) -> Any:
    """Selects a random primary key candidate for a foreign key reference."""
    return random_inst.choice(self.get_foreign_key_candidates(reference))


class ColumnGenerator:
  """Generates values for a single column."""

  def __init__(
      self,
      col_config: config.ColumnConfig,
      seed: int,
      context: GenerationContext,
      base_dir: pathlib.Path | str = pathlib.Path("."),
      *,
      unique_values: bool | None = None,
      max_rows: int | None = None,
  ) -> None:
    """Initializes a ColumnGenerator instance.

    Args:
      col_config: Configuration defining generator type, bounds, and rules.
      seed: Seed for the pseudo-random number generator for reproducible data.
      context: Shared GenerationContext holding cross-table foreign key pools.
      base_dir: Base directory path for resolving relative file paths.
      unique_values: Whether this column generator must yield unique values on
        its own. Defaults to `col_config.primary_key`.
      max_rows: Optional upper bound on rows to pre-sample for discrete primary
        key ranges.
    """
    self.config = col_config
    self.random = random.Random(seed)
    self.context = context
    self.base_dir = pathlib.Path(base_dir)
    self.min_val = self.config.min
    self.max_val = self.config.max
    self._unique_values: bool = (
        self.config.primary_key if unique_values is None else unique_values
    )
    self._max_rows: int | None = max_rows

    self.weight_by_element: Mapping[Any, float] | None = None
    self.dictionary_elements: list[Any] | None = None
    self.dictionary_weights: list[float] | None = None
    self._parsed_min_date: datetime.datetime | None = None
    self._parsed_min_date_only: datetime.date | None = None
    self._date_total_steps: int = 0
    self._pattern_choices: list[str] = []
    self.child_generators: list[ColumnGenerator] | None = None
    self._element_gen: ColumnGenerator | None = None
    self._col_type: str = str(self.config.type).strip().lower()
    self._parsed_type: config.ParsedColumnType | None = self._resolve_type()
    self._decimal_scale: int = 0
    self._decimal_min_scaled: int | None = None
    self._decimal_max_scaled: int | None = None
    self._int_low: int | None = None
    self._int_high: int | None = None
    self._float_low: float = 0.0
    self._float_high: float = 0.0
    self._domain_cardinality: int | None = None
    self._unique_pool: list[object] = []
    self._unique_index: int = 0
    self._unique_range_offsets: list[int] | None = None
    self._unique_fk_values: list[object] | None = None
    self._seen_pk_values: set[object] = set()

    self._init_dictionary()
    self._init_date_range()
    self._init_numeric_range()
    self._init_pattern()
    self._init_nested_types()
    self._init_primary_key_sampler()

  def _resolve_type(self) -> config.ParsedColumnType | None:
    """Parses the column's primitive type, returning None for complex/unknown."""
    try:
      return self.config.resolve_parsed_type()
    except ValueError:
      return None

  def _init_dictionary(self) -> None:
    """Loads JSON dictionary file and weights if dictionary generator is set."""
    if self.config.generator == config.GeneratorType.DICTIONARY:
      if not self.config.file_path:
        raise ValueError(
            f"Column '{self.config.name}' uses DICTIONARY generator but no"
            " 'file_path' was specified."
        )
      self.weight_by_element = config.load_json_dictionary(
          self.config.file_path, base_dir=self.base_dir
      )
      self.dictionary_elements = list(self.weight_by_element.keys())
      self.dictionary_weights = list(self.weight_by_element.values())
      if self.config.primary_key:
        weights_by_val = config.distinct_dictionary_weights(
            self.weight_by_element,
            self._parsed_type,
            col_name=self.config.name,
        )
        self._domain_cardinality = len(weights_by_val)
        if self._unique_values:
          self._unique_pool = sorted(
              weights_by_val,
              key=lambda val: self.random.expovariate(weights_by_val[val]),
          )

  def _init_date_range(self) -> None:
    """Initializes and parses date/timestamp range boundaries."""
    if self._col_type in (config.DataType.ARRAY, config.DataType.STRUCT):
      return
    if (
        self.config.generator == config.GeneratorType.RANGE
        and self.min_val is not None
        and self.max_val is not None
        and config.is_temporal_range(
            self._col_type, self._parsed_type, self.min_val, self.max_val
        )
    ):
      self._parsed_min_date, self._date_total_steps = (
          config.temporal_range_bounds(
              self.min_val,
              self.max_val,
              is_date=(self._col_type == config.DataType.DATE),
              col_name=self.config.name,
          )
      )
      self._parsed_min_date_only = self._parsed_min_date.date()

  def _init_numeric_range(self) -> None:
    """Precomputes scaled decimal, integer, or float range limits."""
    if (
        self._col_type in (config.DataType.ARRAY, config.DataType.STRUCT)
        or self.config.generator != config.GeneratorType.RANGE
        or self.min_val is None
        or self.max_val is None
        or self._parsed_min_date is not None
    ):
      return
    if self._parsed_type is not None and self._parsed_type.is_decimal:
      (
          self._decimal_min_scaled,
          self._decimal_max_scaled,
          self._decimal_scale,
      ) = config.decimal_scaled_bounds(
          self._parsed_type,
          self.min_val,
          self.max_val,
          col_name=self.config.name,
      )
    elif self._parsed_type is not None and self._parsed_type.is_integer:
      self._int_low, self._int_high = config.integer_range_bounds(
          self._parsed_type,
          self.min_val,
          self.max_val,
          col_name=self.config.name,
      )
    elif config.is_fallback_int_range(
        self._parsed_type, self.min_val, self.max_val
    ):
      self._int_low, self._int_high = int(self.min_val), int(self.max_val)
    else:
      self._float_low, self._float_high = config.float_range_bounds(
          self.min_val, self.max_val, col_name=self.config.name
      )

  def _init_pattern(self) -> None:
    """Compiles character choice pools for pattern formatting tokens."""
    if (
        self.config.generator == config.GeneratorType.PATTERN
        and self.config.pattern
    ):
      self._pattern_choices = list(
          config.compile_pattern_choices(self.config.pattern)
      )

  def _init_nested_types(self) -> None:
    """Initializes child generators for struct and array columns."""
    if self._col_type == "struct" and self.config.fields:
      self.child_generators = [
          ColumnGenerator(
              child,
              self.random.randint(0, _MAX_CHILD_SEED),
              self.context,
              self.base_dir,
          )
          for child in self.config.fields
      ]

    if self._col_type == "array":
      self._element_gen = ColumnGenerator(
          self.config.element_column_config(),
          self.random.randint(0, _MAX_CHILD_SEED),
          self.context,
          self.base_dir,
      )

  def _init_primary_key_sampler(self) -> None:
    """Initializes without-replacement sampling state for PK columns."""
    if not self.config.primary_key:
      return
    if self._parsed_type is not None and self._parsed_type.is_float:
      raise ValueError(
          f"Column '{self.config.name}': 'primary_key' is not supported for"
          f" floating-point type '{self.config.type}'"
      )
    if self.config.generator == config.GeneratorType.ENUM:
      distinct = config.distinct_enum_values(
          self.config.values or (), self._parsed_type
      )
      self._domain_cardinality = len(distinct)
      if self._unique_values:
        self._unique_pool = self.random.sample(distinct, len(distinct))
      return
    if self.config.generator != config.GeneratorType.DICTIONARY:
      self._domain_cardinality = config.column_domain_cardinality(self.config)
      if (
          self.config.generator == config.GeneratorType.RANGE
          and self._domain_cardinality is None
      ):
        raise ValueError(
            f"Column '{self.config.name}': 'primary_key' is not supported for"
            " floating-point ranges"
        )
    if not self._unique_values:
      return
    if (
        self.config.generator in (
            config.GeneratorType.RANGE,
            config.GeneratorType.EMAIL,
        )
        and self._domain_cardinality is not None
        and self._domain_cardinality <= sys.maxsize
    ):
      sample_size = (
          min(self._max_rows, self._domain_cardinality)
          if self._max_rows is not None
          else min(self._domain_cardinality, _DEFAULT_UNIQUE_SAMPLE_SIZE)
      )
      self._unique_range_offsets = self.random.sample(
          range(self._domain_cardinality), max(0, sample_size)
      )

  def _get_or_init_unique_fk_values(self) -> Sequence[object]:
    """Resolves and caches deduplicated FK candidates for a PK column."""
    if self._unique_fk_values is not None:
      return self._unique_fk_values
    candidates = self.context.get_foreign_key_candidates(
        self.config.references or ""
    )
    distinct = config.distinct_enum_values(candidates, self._parsed_type)
    self._unique_fk_values = self.random.sample(distinct, len(distinct))
    return self._unique_fk_values

  def domain_cardinality(self, *, resolve_fk: bool = False) -> int | None:
    """Returns this column's unique domain cardinality if known."""
    if resolve_fk and self.config.generator == config.GeneratorType.FOREIGN_KEY:
      return len(self._get_or_init_unique_fk_values())
    return self._domain_cardinality

  def validate_primary_key_capacity(
      self, required_rows: int, *, table_name: str = ""
  ) -> None:
    """Raises ValueError if this PK column cannot produce `required_rows` keys."""
    if not self.config.primary_key or required_rows <= 0:
      return
    if self.config.generator == config.GeneratorType.FOREIGN_KEY:
      fk_values = self._get_or_init_unique_fk_values()
      if len(fk_values) < required_rows:
        prefix = config.column_error_prefix(self.config.name, table_name)
        raise ValueError(
            f"{prefix}: primary key foreign_key reference"
            f" '{self.config.references}' has only {len(fk_values)} unique"
            f" values, which is fewer than the requested {required_rows} rows"
        )
      return
    config.check_primary_key_cardinality_value(
        self.config,
        self._domain_cardinality,
        required_rows,
        table_name=table_name,
    )

  def _coerce_generated_scalar(self, val: object) -> object:
    """Coerces a generated scalar to the column's decimal, integer, or float type."""
    return config.coerce_scalar(val, self._parsed_type)

  def _draw_from_unique_pool(self, pool: Sequence[Any]) -> Any:
    """Returns the next without-replacement value from `pool`."""
    if self._unique_index >= len(pool):
      raise ValueError(
          f"Column '{self.config.name}': exhausted all unique values for"
          f" primary key generator '{self.config.generator}'"
      )
    val = pool[self._unique_index]
    self._unique_index += 1
    return val

  def _generate_primary_key_value(self) -> Any:
    """Generates a unique non-null primary key value without replacement."""
    match self.config.generator:
      case config.GeneratorType.ENUM | config.GeneratorType.DICTIONARY:
        return self._draw_from_unique_pool(self._unique_pool)
      case config.GeneratorType.FOREIGN_KEY:
        return self._draw_from_unique_pool(self._get_or_init_unique_fk_values())
      case config.GeneratorType.EMAIL if self._unique_range_offsets is not None:
        offset = self._draw_from_unique_pool(self._unique_range_offsets)
        return f"user_{config.EMAIL_ID_MIN + offset}@example.com"
      case config.GeneratorType.RANGE if self._unique_range_offsets is not None:
        return self._generate_range()
      case _:
        if (
            self._domain_cardinality is not None
            and len(self._seen_pk_values) >= self._domain_cardinality
        ):
          raise ValueError(
              f"Column '{self.config.name}': exhausted all unique values for"
              f" primary key generator '{self.config.generator}'"
          )
        for _ in range(_MAX_UNIQUE_RETRIES):
          val = self._generate_non_null_value()
          if val not in self._seen_pk_values:
            self._seen_pk_values.add(val)
            return val
        raise ValueError(
            f"Column '{self.config.name}': exhausted retry limit generating"
            " unique primary key values for generator"
            f" '{self.config.generator}'"
        )

  def _generate_non_null_value(self) -> Any:
    """Generates a single non-null value for this column."""
    if self._col_type == "array":
      return self._generate_array()

    if self._col_type == "struct":
      return self._generate_struct()

    match self.config.generator:
      case config.GeneratorType.RANGE:
        return self._generate_range()

      case config.GeneratorType.ENUM:
        return self._coerce_generated_scalar(
            self.random.choice(self.config.values)
        )

      case config.GeneratorType.UUID:
        return str(
            uuid.UUID(int=self.random.getrandbits(config.UUID_BIT_WIDTH))
        )

      case config.GeneratorType.RANDOM_STRING:
        length = self.random.randint(
            self.config.min_length, self.config.max_length
        )
        return "".join(self.random.choices(config.ALPHANUMERIC_CHARS, k=length))

      case config.GeneratorType.FOREIGN_KEY:
        return self._coerce_generated_scalar(
            self.context.get_foreign_key_candidate(
                self.config.references, self.random
            )
        )

      case config.GeneratorType.DICTIONARY:
        choice = self.random.choices(
            self.dictionary_elements, weights=self.dictionary_weights, k=1
        )[0]
        return self._coerce_generated_scalar(choice)

      case config.GeneratorType.PATTERN:
        return self._generate_pattern()

      case config.GeneratorType.EMAIL:
        email_id = self.random.randint(config.EMAIL_ID_MIN, config.EMAIL_ID_MAX)
        return f"user_{email_id}@example.com"

      case _:
        raise ValueError(
            f"Unsupported generator '{self.config.generator}' or type "
            f"'{self.config.type}'"
        )

  def generate_value(self) -> Any:
    """Generates a single value for this column."""
    if self._unique_values:
      return self._generate_primary_key_value()
    if self.config.is_nullable and self.random.random() < self.config.null_rate:
      return None
    return self._generate_non_null_value()

  def _draw_range_offset(self, max_offset: int) -> int:
    """Draws a random or unique offset in `0..max_offset`."""
    if self._unique_values and self._unique_range_offsets is not None:
      return self._draw_from_unique_pool(self._unique_range_offsets)
    return self.random.randint(0, max_offset)

  def _sample_uniform_float(self) -> float:
    """Samples a finite float in `[self._float_low, self._float_high]`."""
    span = self._float_high - self._float_low
    if math.isfinite(span):
      return self.random.uniform(self._float_low, self._float_high)
    u = self.random.random()
    return (1.0 - u) * self._float_low + u * self._float_high

  def _generate_range(self) -> Any:
    """Generates a random or unique value within the configured range."""
    if self._parsed_min_date is not None:
      step = self._draw_range_offset(self._date_total_steps)
      return self._format_date_step(step)
    if (
        self._decimal_min_scaled is not None
        and self._decimal_max_scaled is not None
    ):
      offset = self._draw_range_offset(
          self._decimal_max_scaled - self._decimal_min_scaled
      )
      return config.unscale_decimal(
          self._decimal_min_scaled + offset, self._decimal_scale
      )
    if self._int_low is not None and self._int_high is not None:
      offset = self._draw_range_offset(self._int_high - self._int_low)
      return self._int_low + offset
    return self._sample_uniform_float()

  def _format_date_step(self, step: int) -> str:
    """Formats `step` days (for `date`) or microseconds (for `timestamp`)."""
    if self._parsed_min_date is None or self._parsed_min_date_only is None:
      raise ValueError(
          f"Column '{self.config.name}': temporal range bounds not initialized"
      )
    if self._col_type == config.DataType.DATE:
      target_date = self._parsed_min_date_only + datetime.timedelta(days=step)
      return target_date.isoformat()
    target_dt = self._parsed_min_date + datetime.timedelta(microseconds=step)
    return target_dt.isoformat()

  def _generate_array(self) -> list[Any]:
    """Generates a list of values for an array column."""
    min_elems = (
        self.config.min_elements
        if self.config.min_elements is not None
        else _DEFAULT_MIN_ARRAY_ELEMENTS
    )
    max_elems = (
        self.config.max_elements
        if self.config.max_elements is not None
        else _DEFAULT_MAX_ARRAY_ELEMENTS
    )
    length = self.random.randint(min_elems, max_elems)

    element_gen = self._element_gen
    if element_gen is None:
      return []
    return [element_gen.generate_value() for _ in range(length)]

  def _generate_struct(self) -> dict[str, Any]:
    """Generates a nested struct dictionary."""
    if not self.child_generators:
      return {}
    return {
        child_gen.config.name: child_gen.generate_value()
        for child_gen in self.child_generators
    }

  def _generate_pattern(self) -> str:
    """Generates a formatted string according to pattern rules."""
    return "".join(
        self.random.choice(choices) for choices in self._pattern_choices
    )


class TableGenerator:
  """Generates synthetic relational data rows for a table."""

  def __init__(
      self,
      table_config: config.TableConfig,
      context: GenerationContext,
      base_dir: pathlib.Path | str = pathlib.Path("."),
      *,
      skip_columns: Sequence[str] | None = None,
  ) -> None:
    """Initializes a TableGenerator instance.

    Args:
      table_config: Configuration for the table including rows, columns, seed.
      context: Shared GenerationContext for registering PKs and resolving FKs.
      base_dir: Base directory path for resolving relative resource paths.
      skip_columns: Optional sequence of column names to skip (set to None).
    """
    self.config = table_config
    self.context = context
    self.base_dir = pathlib.Path(base_dir)
    self.random = random.Random(self.config.seed)
    self.skip_columns: frozenset[str] = frozenset(skip_columns or [])

    for col in self.config.columns:
      if col.primary_key and col.name in self.skip_columns:
        prefix = config.column_error_prefix(col.name, self.config.name)
        raise ValueError(f"{prefix}: cannot skip primary key column")
      col.validate_not_self_referential_primary_key(self.config.name)

    pk_col_count = sum(1 for col in self.config.columns if col.primary_key)
    # Initialize column generators with deterministic table seed offsets.
    self.column_generators = [
        ColumnGenerator(
            col,
            self.config.seed + index + 1,
            context,
            self.base_dir,
            unique_values=(col.primary_key and pk_col_count == 1),
            max_rows=self.config.rows,
        )
        for index, col in enumerate(self.config.columns)
        if col.name not in self.skip_columns
    ]
    self._pk_generators = [
        col_gen
        for col_gen in self.column_generators
        if col_gen.config.primary_key
    ]
    self._seen_composite_pks: set[tuple[object, ...]] = set()
    if len(self._pk_generators) == 1:
      pk_gen = self._pk_generators[0]
      if pk_gen.config.generator != config.GeneratorType.FOREIGN_KEY:
        pk_gen.validate_primary_key_capacity(
            self.config.rows, table_name=self.config.name
        )
    elif len(self._pk_generators) > 1:
      config.check_composite_primary_key_cardinality(
          self.config.name,
          [cg.config for cg in self._pk_generators],
          [
              cg.domain_cardinality(resolve_fk=False)
              for cg in self._pk_generators
          ],
          self.config.rows,
      )

    self.self_ref_cols = [
        col
        for col in self.config.columns
        if col.generator == config.GeneratorType.FOREIGN_KEY
        and col.referenced_table == self.config.name
    ]

  def _generate_composite_primary_key_values(
      self, override_none_cols: AbstractSet[str]
  ) -> dict[str, Any]:
    """Generates a unique tuple of values across composite PK columns."""
    for _ in range(_MAX_UNIQUE_RETRIES):
      candidate = {
          cg.config.name: (
              None
              if cg.config.name in override_none_cols
              else cg.generate_value()
          )
          for cg in self._pk_generators
      }
      key_tuple = tuple(candidate[cg.config.name] for cg in self._pk_generators)
      if key_tuple not in self._seen_composite_pks:
        self._seen_composite_pks.add(key_tuple)
        return candidate
    col_names = ", ".join(f"'{cg.config.name}'" for cg in self._pk_generators)
    raise ValueError(
        f"Table '{self.config.name}': exhausted retry limit generating"
        f" unique composite primary key ({col_names})"
    )

  def _generate_single_row(
      self, *, override_none_cols: AbstractSet[str] = frozenset()
  ) -> dict[str, Any]:
    """Generates a single row, optionally setting specified columns to None."""
    pk_values_by_col: dict[str, Any] = {}
    if len(self._pk_generators) > 1:
      pk_values_by_col = self._generate_composite_primary_key_values(
          override_none_cols
      )

    row: dict[str, Any] = {}
    for col_gen in self.column_generators:
      col_name = col_gen.config.name
      if col_name in pk_values_by_col:
        row[col_name] = pk_values_by_col[col_name]
      elif col_name in override_none_cols:
        row[col_name] = None
      else:
        row[col_name] = col_gen.generate_value()

    for skip_col in self.skip_columns:
      row[skip_col] = None

    return row

  def _cache_primary_keys(self, rows: Sequence[dict[str, Any]]) -> None:
    """Caches generated primary key values into the generation context."""
    for col_gen in self.column_generators:
      if col_gen.config.primary_key:
        pk_values = [row[col_gen.config.name] for row in rows]
        self.context.add_primary_keys(
            self.config.name, col_gen.config.name, pk_values
        )

  def _record_row_primary_keys(self, row: dict[str, Any]) -> None:
    """Appends generated primary key values of a row to the context pool."""
    for col_gen in self.column_generators:
      if col_gen.config.primary_key:
        self.context.append_primary_key(
            self.config.name,
            col_gen.config.name,
            row[col_gen.config.name],
        )

  def _should_duplicate(self, rows: Sequence[dict[str, Any]]) -> bool:
    """Returns True if the next row should duplicate the previous row."""
    return bool(
        rows
        and self.config.duplicate_rate > 0
        and self.random.random() < self.config.duplicate_rate
    )

  def _generate_standard_rows(self) -> list[dict[str, Any]]:
    """Generates rows for standard (non-self-referential) tables."""
    rows: list[dict[str, Any]] = []
    for _ in range(self.config.rows):
      if self._should_duplicate(rows):
        rows.append(copy.deepcopy(rows[-1]))
        continue

      rows.append(self._generate_single_row())

    self._cache_primary_keys(rows)
    return rows

  def _generate_self_ref_rows(
      self, self_ref_names: AbstractSet[str]
  ) -> list[dict[str, Any]]:
    """Generates rows for self-referential tables using a 2-pass approach."""
    if self.config.rows <= 0:
      return []

    rows: list[dict[str, Any]] = []
    pass1_count: int = max(1, int(self.config.rows * _DEFAULT_ROOT_NODES_RATIO))

    logger.info(
        "Generating %s: Pass 1 (Root Nodes) - %d rows",
        self.config.name,
        pass1_count,
    )
    for _ in range(pass1_count):
      row = self._generate_single_row(override_none_cols=self_ref_names)
      rows.append(row)
      self._record_row_primary_keys(row)

    logger.info(
        "Generating %s: Pass 2 (Child Nodes) - %d rows",
        self.config.name,
        self.config.rows - pass1_count,
    )
    for _ in range(self.config.rows - pass1_count):
      if self._should_duplicate(rows):
        dup_row = copy.deepcopy(rows[-1])
        rows.append(dup_row)
        self._record_row_primary_keys(dup_row)
        continue

      row = self._generate_single_row()
      rows.append(row)
      self._record_row_primary_keys(row)

    return rows

  def generate_rows(self) -> list[dict[str, Any]]:
    """Generates all rows for the table."""
    if self.config.rows <= 0:
      return []
    if len(self._pk_generators) == 1:
      pk_gen = self._pk_generators[0]
      if pk_gen.config.generator == config.GeneratorType.FOREIGN_KEY:
        pk_gen.validate_primary_key_capacity(
            self.config.rows, table_name=self.config.name
        )
    elif len(self._pk_generators) > 1:
      config.check_composite_primary_key_cardinality(
          self.config.name,
          [cg.config for cg in self._pk_generators],
          [
              cg.domain_cardinality(resolve_fk=True)
              for cg in self._pk_generators
          ],
          self.config.rows,
      )
    self_ref_names = frozenset(col.name for col in self.self_ref_cols)

    if not self_ref_names:
      return self._generate_standard_rows()
    return self._generate_self_ref_rows(self_ref_names)
