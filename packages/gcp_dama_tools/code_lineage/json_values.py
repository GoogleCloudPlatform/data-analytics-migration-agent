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

"""Readers for untyped JSON values from the Databricks REST APIs.

API payloads are external input, so the S0 loaders read them through these
helpers: a value of the wrong type reads as empty instead of raising, and a
blank identifier reads as missing. Modules that build node IDs from the same
payload field (e.g. a DLT pipeline ID) read it the same way, so the IDs agree.
"""

from collections.abc import Mapping

# A path into a JSON value: object keys and array indices from the root.
JsonPath = tuple[str | int, ...]


def as_mapping(value: object) -> Mapping[str, object]:
  """Returns `value` if it is a JSON object, else an empty mapping."""
  return value if isinstance(value, Mapping) else {}


def as_list(value: object) -> list[object]:
  """Returns `value` if it is a JSON array, else an empty list."""
  return value if isinstance(value, list) else []


def as_text(value: object) -> str | None:
  """Returns a JSON string or int as text; None for blanks and other types."""
  if isinstance(value, bool) or not isinstance(value, (str, int)):
    return None
  text = str(value)
  return text if text.strip() else None


def is_true(value: object) -> bool:
  """Returns whether `value` is the JSON boolean `true`."""
  return isinstance(value, bool) and value
