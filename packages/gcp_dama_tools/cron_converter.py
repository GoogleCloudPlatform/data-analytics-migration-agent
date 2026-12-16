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

"""Utility to translate Quartz cron expressions to standard 5-field UNIX cron expressions."""

import logging
import re
from typing import NewType

import immutabledict

_DOW_MAP = immutabledict.immutabledict({
    "1": "0",
    "SUN": "0",
    "2": "1",
    "MON": "1",
    "3": "2",
    "TUE": "2",
    "4": "3",
    "WED": "3",
    "5": "4",
    "THU": "4",
    "6": "5",
    "FRI": "5",
    "7": "6",
    "SAT": "6",
})

_DAYS_IN_WEEK = 7
_ZERO_SECONDS = ("0", "00")
_DOM_UNSUPPORTED_MODIFIERS = ("L", "W", "C")
_WHITESPACE_REGEX = re.compile(r"\s+")
_QUARTZ_MIN_FIELDS = 6
_QUARTZ_MAX_FIELDS = 7

QuartzCronStr = NewType("QuartzCronStr", str)
UnixCronStr = NewType("UnixCronStr", str)


def _translate_dow_token(tok: str) -> str:
  """Translates a single Day-of-Week name or number to its UNIX index.

  Args:
    tok: The single Quartz Day-of-Week token (e.g., 'MON', '1', '7').

  Returns:
    The standard UNIX index string ('0' to '6').

  Raises:
    ValueError: If the token is not a valid Quartz Day-of-Week representation.
  """
  tok_upper = tok.upper()
  if tok_upper in _DOW_MAP:
    return _DOW_MAP[tok_upper]
  if tok_upper.isdigit():
    raise ValueError(
        f"Invalid Quartz Day-of-Week value: '{tok}'. "
        "Quartz Day-of-Week numbers must be between 1 (Sunday) and "
        "7 (Saturday)."
    )
  if tok_upper.isalnum():
    raise ValueError(f"Invalid Quartz Day-of-Week name: '{tok}'.")
  return tok


def _expand_circular_range(a: int, b: int, step: int = 1) -> str:
  """Expands a circular Day-of-Week range into a list of indices.

  Args:
    a: The starting day index (0-6).
    b: The ending day index (0-6).
    step: The step frequency interval (defaults to 1).

  Returns:
    A comma-separated string of sorted unique day numbers (e.g., '0,1,5,6').
  """
  days: list[int] = []
  curr = a
  while True:
    days.append(curr)
    if curr == b:
      break
    curr = (curr + 1) % _DAYS_IN_WEEK
  selected = [days[i] for i in range(0, len(days), step)]
  selected.sort()
  return ",".join(map(str, selected))


def _parse_and_translate_dow_subexpr(sub_expr: str) -> str:
  """Parses and translates a single Day-of-Week sub-expression (no commas).

  Args:
    sub_expr: A single sub-expression (e.g., 'MON-FRI/2', '5-1', 'MON', '*').

  Returns:
    The translated UNIX cron Day-of-Week sub-expression.

  Raises:
    ValueError: If the step/range syntax or token values are invalid.
  """
  sub_expr = sub_expr.strip()
  if not sub_expr:
    raise ValueError("Empty sub-expression in Day-of-Week.")

  if sub_expr == "*" or sub_expr == "?":
    return "*"

  # Case: step (A/C or A-B/C)
  if "/" in sub_expr:
    parts = sub_expr.split("/")
    if len(parts) != 2:
      raise ValueError(f"Invalid step format in Day-of-Week: '{sub_expr}'")
    left, right = parts[0].strip(), parts[1].strip()

    if not right.isdigit() or int(right) <= 0:
      raise ValueError(f"Invalid step interval in Day-of-Week: '{sub_expr}'")
    step_val = int(right)

    if left == "*" or left == "?":
      return f"*/{step_val}"

    if "-" in left:
      range_parts = left.split("-")
      if len(range_parts) != 2:
        raise ValueError(
            f"Invalid range format in Day-of-Week step: '{sub_expr}'"
        )
      a_tok, b_tok = range_parts[0].strip(), range_parts[1].strip()
      a_conv = _translate_dow_token(a_tok)
      b_conv = _translate_dow_token(b_tok)
      a, b = int(a_conv), int(b_conv)

      if a > b:
        return _expand_circular_range(a, b, step_val)
      return f"{a}-{b}/{step_val}"
    else:
      a_conv = _translate_dow_token(left)
      return f"{a_conv}/{step_val}"

  # Case: range (A-B)
  if "-" in sub_expr:
    range_parts = sub_expr.split("-")
    if len(range_parts) != 2:
      raise ValueError(f"Invalid range format in Day-of-Week: '{sub_expr}'")
    a_tok, b_tok = range_parts[0].strip(), range_parts[1].strip()
    a_conv = _translate_dow_token(a_tok)
    b_conv = _translate_dow_token(b_tok)
    a, b = int(a_conv), int(b_conv)

    if a > b:
      return _expand_circular_range(a, b, 1)
    return f"{a}-{b}"

  # Case: single value (A)
  a_conv = _translate_dow_token(sub_expr)
  return a_conv


def _has_dow_unsupported_modifier(part: str) -> bool:
  """Checks if Day-of-Week uses unsupported Quartz modifiers (L, #, C)."""
  # part is already upper-cased and stripped
  return "#" in part or part.endswith(("L", "C"))


def _validate_seconds(seconds: str) -> None:
  """Validates the seconds field of Quartz cron."""
  if seconds not in _ZERO_SECONDS:
    if any(char in seconds for char in ["*", "/", "-", ","]):
      raise ValueError(
          "Sub-minute schedules are not supported by standard UNIX cron "
          f"(seconds field: '{seconds}')."
      )
    if seconds.isdigit():
      logging.warning(
          "Seconds field '%s' is non-zero. "
          "Standard UNIX cron only supports minute-level granularity; "
          "execution will occur at the minute boundary.",
          seconds,
      )
    else:
      raise ValueError(f"Invalid seconds field in Quartz cron: '{seconds}'")


def _translate_dom(dom: str) -> str:
  """Translates Quartz Day-of-Month to UNIX cron."""
  dom_upper = dom.upper()
  if any(char in dom_upper for char in _DOM_UNSUPPORTED_MODIFIERS):
    raise ValueError(
        "Unsupported advanced Quartz Day-of-Month features in "
        f"'{dom}'. Standard UNIX cron does not support 'L', 'W', "
        "or 'C'."
    )
  if dom_upper == "?":
    return "*"
  return dom


def _translate_dow(dow: str) -> str:
  """Translates Quartz Day-of-Week to UNIX cron."""
  dow_upper = dow.upper()
  dow_parts = dow_upper.split(",")
  for part in dow_parts:
    if _has_dow_unsupported_modifier(part.strip()):
      raise ValueError(
          "Unsupported advanced Quartz Day-of-Week features in "
          f"'{dow}'. Standard UNIX cron does not support 'L', '#', "
          "or 'C'."
      )

  parsed_dow_parts: list[str] = []
  for part in dow_parts:
    parsed_part = _parse_and_translate_dow_subexpr(part)
    parsed_dow_parts.append(parsed_part)

  joined_dow = ",".join(parsed_dow_parts)
  split_dow = joined_dow.split(",")
  if all(p.isdigit() for p in split_dow):
    deduped_sorted = sorted(list(set(map(int, split_dow))))
    return ",".join(map(str, deduped_sorted))
  return joined_dow


def _validate_year(year: str) -> None:
  """Validates the year field of Quartz cron."""
  if year != "*":
    logging.warning(
        "Year field '%s' is specified. "
        "Standard UNIX cron does not support year-level constraints; "
        "the constraint will be ignored.",
        year,
    )


def convert_quartz_to_unix(quartz_expr: QuartzCronStr) -> UnixCronStr:
  """Translates Quartz 6/7-field cron to standard 5-field UNIX cron.

  Args:
    quartz_expr: The Quartz cron expression string.

  Returns:
    A valid 5-field UNIX cron expression string.

  Raises:
    ValueError: If expression is invalid or uses unsupported features.
  """
  quartz_expr = QuartzCronStr(quartz_expr.strip())
  if not quartz_expr:
    raise ValueError("Quartz cron expression cannot be empty.")

  fields: list[str] = _WHITESPACE_REGEX.split(quartz_expr)
  if len(fields) < _QUARTZ_MIN_FIELDS or len(fields) > _QUARTZ_MAX_FIELDS:
    raise ValueError(
        f"Invalid Quartz cron expression: '{quartz_expr}'. "
        f"Expected 6 or 7 fields, got {len(fields)}."
    )

  seconds = fields[0]
  minutes = fields[1]
  hours = fields[2]
  dom = fields[3]
  month = fields[4]
  dow = fields[5]

  _validate_seconds(seconds)
  dom_conv = _translate_dom(dom)
  dow_conv = _translate_dow(dow)

  if len(fields) == 7:
    _validate_year(fields[6])

  return UnixCronStr(f"{minutes} {hours} {dom_conv} {month} {dow_conv}")
