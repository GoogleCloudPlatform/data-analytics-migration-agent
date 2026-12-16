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

"""Normalizes source database, schema, and table identifiers into filenames.

BigQuery Migration Service derives output file and directory names (for example,
the `<db>/<schema>/<table>.yaml` paths of `tables.yaml` mappings) from source
identifiers using lowercase ASCII filename conventions. This module applies
those rules so that mappings compiled locally match BigQuery Migration Service
output paths:

-   Characters outside `[a-zA-Z0-9._+-,@]` become `_`, and `A-Z` is lowercased.
-   Runs of `_` collapse to one, and leading/trailing `_` are trimmed.
-   Blank (empty or whitespace-only) input, or input that is empty after
    trimming, becomes `file`.
"""

import re

DEFAULT_FILENAME = "file"

_REJECTED_CHARS_RE = re.compile(r"[^a-zA-Z0-9._+\-,@]")
_ZAP_RUNS_RE = re.compile(r"_+")


def clean(text: str | None) -> str:
  """Returns the BQMS filename symbol for `text`.

  Args:
    text: Source identifier, such as a database, schema or table name. If `None`
      or blank, `DEFAULT_FILENAME` (`"file"`) is returned.

  Returns:
    The cleaned, lowercase file name (never empty).
  """
  if text is None:
    return DEFAULT_FILENAME
  # Only ASCII characters survive the substitution, so `lower()` only maps
  # A-Z to a-z.
  zapped = _REJECTED_CHARS_RE.sub("_", text).lower()
  name = _ZAP_RUNS_RE.sub("_", zapped).strip("_")
  return name or DEFAULT_FILENAME
