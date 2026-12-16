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

"""Comma-separated, repeatable, validated list flags.

absl gives you one or the other: `DEFINE_list` splits on commas but *overwrites*
when the flag is repeated, while `DEFINE_multi_string` accumulates but does not
split. Both `--workspace=a,b` and `--workspace=a --workspace=b` need to work, so
this module layers splitting over the accumulating variant.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence

from absl import flags

ALL = "all"


def split_csv(values: Iterable[str]) -> list[str]:
  """Splits each occurrence on commas and flattens, preserving order.

  Empty fragments (from `--workspace=a,,b` or a trailing comma) are dropped
  rather than becoming an empty-string selection.
  """
  result: list[str] = []
  for value in values:
    for part in value.split(","):
      part = part.strip()
      if part and part not in result:
        result.append(part)
  return result


def define_csv_flag(
    name: str,
    help_text: str,
    *,
    default: Sequence[str] | None = (ALL,),
    flag_values: flags.FlagValues = flags.FLAGS,
) -> flags.FlagHolder[list[str] | None]:
  """Defines a repeatable, comma-splittable flag.

  Args:
    name: Flag name, without the leading dashes.
    help_text: One-line description for `--help`.
    default: Value when the flag is absent. Pass None for a flag whose absence
      must be distinguishable from any value the user could type -- `--account`
      relies on that to report itself as missing rather than defaulting to every
      account it can find.
    flag_values: The registry to define into; overridden in tests.

  Returns:
    The flag holder.
  """
  return flags.DEFINE_multi_string(
      name,
      list(default) if default is not None else None,
      help_text,
      flag_values=flag_values,
  )
