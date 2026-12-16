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

"""Calls Databricks REST API endpoints through the `databricks` CLI."""

from __future__ import annotations

from collections.abc import Mapping
import json
import subprocess
from typing import Any


class Error(RuntimeError):
  """Raised when a Databricks CLI or REST API call fails."""


def run_databricks_api(
    method: str,
    path: str,
    *,
    databricks_profile: str,
    body: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
  """Calls `databricks api <method> <path>` and returns the JSON object.

  Args:
    method: HTTP method, for example "GET" or "POST".
    path: REST API path, optionally with a query string.
    databricks_profile: Databricks CLI authentication profile.
    body: JSON request body, or None to send no body.

  Returns:
    The decoded JSON object of the response.

  Raises:
    Error: If the CLI call fails, the response is not a JSON object, or the API
      returns an error payload.
  """
  cmd: list[str] = [
      "databricks",
      "--profile",
      databricks_profile,
      "api",
      method.lower(),
      path,
  ]
  if body is not None:
    cmd.extend(["--json", json.dumps(body)])
  try:
    result = subprocess.run(cmd, check=True, capture_output=True, text=True)
  except (subprocess.CalledProcessError, OSError, UnicodeError) as err:
    stderr = getattr(err, "stderr", "") or ""
    raise Error(
        f"Databricks CLI {method} {path} failed: {stderr.strip() or repr(err)}"
    ) from err

  try:
    decoded: Any = json.loads(result.stdout)
  except json.JSONDecodeError as err:
    raise Error(f"Failed to parse JSON from {method} {path}: {err!r}") from err

  match decoded:
    case {"error_code": str() as error_code, **rest}:
      raise Error(
          f"Databricks API error ({error_code}): {rest.get('message') or ''}"
      )
    case dict() as payload:
      return payload
    case _:
      raise Error(
          f"Unexpected payload type from {method} {path}:"
          f" {type(decoded).__name__}"
      )
