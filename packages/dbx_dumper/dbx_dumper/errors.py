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

"""Error types for the dumper.

These deliberately do not reference `databricks.sdk`. The SDK client translates
its own exceptions into these, so that retry policy, console reporting and the
dumpers themselves stay testable without the SDK installed.
"""

from __future__ import annotations

from collections.abc import Iterable


class DumperError(Exception):
  """Base class for all errors raised by the dumper."""


class ConfigError(DumperError):
  """The local Databricks configuration is missing or unusable."""


class ApiError(DumperError):
  """A Databricks API call failed.

  Attributes:
    message: Human readable description.
    status: HTTP status code, if one was available.
    path: API path that failed, if known.
    denied: Whether the call was refused on authorization grounds rather than
      failing for any other reason. Preflight reports these as missing grants,
      so conflating them with "not found" would name the wrong remedy.
  """

  def __init__(
      self,
      message: str,
      *,
      status: int | None = None,
      path: str | None = None,
      denied: bool = False,
  ):
    super().__init__(message)
    self.message = message
    self.status = status
    self.path = path
    self.denied = denied

  def __str__(self) -> str:
    parts = []
    if self.status is not None:
      parts.append(str(self.status))
    parts.append(self.message)
    if self.path:
      parts.append(f"({self.path})")
    return " ".join(parts)


class TransientApiError(ApiError):
  """A failure that is worth retrying: 429, 5xx, connection resets."""


class PermanentApiError(ApiError):
  """A failure that will not improve on retry: 401, 403, 404, 400."""


class RunCancelledError(BaseException):
  """Raised in a worker thread once the operator has asked the run to stop.

  Python delivers signals to the main thread only, so a Ctrl-C cannot reach a
  thread that is dumping a workspace. The runner sets a flag instead, and the
  next API call any worker makes raises this.

  A `BaseException`, like the `KeyboardInterrupt` it stands in for: every
  `except Exception` written to keep one bad notebook from sinking a workspace
  must let a stop request through.
  """


class ForcedExit(KeyboardInterrupt):
  """A second interrupt, received while the run was already stopping.

  `cli.main` answers it by exiting without waiting for worker threads, which
  the interpreter would otherwise join on the way out.
  """


# --- retry classification ---------------------------------------------------

# Statuses the server may recover from on its own.
TRANSIENT_STATUSES = frozenset({429, 500, 502, 503, 504})

# The same conditions as named by `databricks.sdk.errors`. The SDK does not set
# a status attribute on its exceptions, so in practice the class name is the
# only signal available -- which is why this list, and not the status set
# above, is what usually decides.
TRANSIENT_ERROR_NAMES = frozenset({
    "Aborted",
    "DeadlineExceeded",
    "InternalError",
    "OperationTimeout",
    "RequestLimitExceeded",
    "TemporarilyUnavailable",
    "TooManyRequests",
})


def is_transient(
    class_names: Iterable[str], *, status: int | None = None
) -> bool:
  """Decides whether a failed API call is worth retrying.

  This lives here, away from `client.py`, so that the policy is covered by the
  hermetic tests. Getting it wrong is silently expensive rather than loud: a
  permanent failure classified as transient still produces the right answer,
  just after the entire backoff budget has been spent on every single item.

  Args:
    class_names: Names of the exception's class and its bases, most derived
      first -- typically `[c.__name__ for c in type(error).__mro__]`. Passing
      the whole MRO means an SDK subclass of a known condition is still
      recognised.
    status: HTTP status, when the transport happened to expose one.

  Returns:
    True if the call should be retried.
  """
  if status is not None and status in TRANSIENT_STATUSES:
    return True
  return any(name in TRANSIENT_ERROR_NAMES for name in class_names)


# --- authorization classification -------------------------------------------

DENIED_STATUSES = frozenset({401, 403})

# `databricks.sdk.errors` names for "your credentials are fine, you are just
# not allowed". Kept separate from the transient list because the response is
# the opposite: never retry, and report the missing grant.
DENIED_ERROR_NAMES = frozenset({
    "PermissionDenied",
    "Unauthenticated",
})


def is_permission_denied(
    class_names: Iterable[str], *, status: int | None = None
) -> bool:
  """Decides whether a failed API call was refused for lack of a grant.

  Preflight needs this to tell three answers apart that otherwise all arrive
  as "no value": the caller is not allowed to read this, the thing genuinely
  is not there, and something else went wrong. Only the first is a missing
  permission, and only the first should be reported as one.

  Args:
    class_names: Names of the exception's class and its bases, most derived
      first -- typically `[c.__name__ for c in type(error).__mro__]`.
    status: HTTP status, when the transport happened to expose one.

  Returns:
    True if the call was refused on authorization grounds.
  """
  if status is not None and status in DENIED_STATUSES:
    return True
  return any(name in DENIED_ERROR_NAMES for name in class_names)
