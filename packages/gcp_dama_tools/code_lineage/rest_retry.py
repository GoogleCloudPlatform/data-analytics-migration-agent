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

"""Retry, Retry-After handling and rate limiting for Databricks REST calls.

Ported from the `dbx-dumper` tool (`errors.py` and `retry.py`), and extended
with `Retry-After` support, the classification of "object too large" errors
and a token-bucket rate limiter.
"""

from collections.abc import Callable
import dataclasses
import datetime
import email.utils
import http
import math
import random
import re
import threading
import time
from typing import TypeVar

_T = TypeVar("_T")

# Statuses the server may recover from on its own.
_TRANSIENT_STATUSES = frozenset({
    http.HTTPStatus.TOO_MANY_REQUESTS,
    http.HTTPStatus.INTERNAL_SERVER_ERROR,
    http.HTTPStatus.BAD_GATEWAY,
    http.HTTPStatus.SERVICE_UNAVAILABLE,
    http.HTTPStatus.GATEWAY_TIMEOUT,
})
# Statuses for missing credentials or a missing grant.
_DENIED_STATUSES = frozenset(
    {http.HTTPStatus.UNAUTHORIZED, http.HTTPStatus.FORBIDDEN}
)
# Failures that concern only the object a request names (a missing grant on
# it, or no such object), not the credentials or the whole workspace.
OBJECT_SCOPED_STATUSES = frozenset(
    {http.HTTPStatus.FORBIDDEN, http.HTTPStatus.NOT_FOUND}
)
# Databricks `error_code`s of a 400 response for an object that does not
# exist. `clusters/get` answers a deleted or unknown cluster ID with
# `400 INVALID_PARAMETER_VALUE Cluster <id> does not exist`, not with a 404.
_NOT_FOUND_ERROR_CODES = frozenset({
    "INVALID_PARAMETER_VALUE",
    "RESOURCE_DOES_NOT_EXIST",
})
_NOT_FOUND_MESSAGE = "does not exist"
# Databricks `error_code`s for a size limit: content over the limit (such as
# the 10 MiB SOURCE export limit), or a `dbfs/read` `length` over 1 MiB. On a
# transient status (429/5xx), `RESOURCE_EXHAUSTED` means throttling or
# temporary unavailability, not size; see `ApiError.too_large`.
_TOO_LARGE_ERROR_CODES = frozenset({
    "MAX_NOTEBOOK_SIZE_EXCEEDED",
    "MAX_CONTENT_SIZE_EXCEEDED",
    "MAX_READ_SIZE_EXCEEDED",
    "RESOURCE_EXHAUSTED",
})
# Lower-case message fragments of 400 responses for content over a size limit,
# e.g. "content size (12345678) exceeded the limit 10485760.".
_TOO_LARGE_MESSAGES = ("exceeded the limit", "exceeded max size")
# `Retry-After` delta-seconds (RFC 9110 integers; fractions are accepted too).
_DELTA_SECONDS = re.compile(r"\d+(?:\.\d+)?")


class ApiError(Exception):
  """A failed Databricks REST call.

  Attributes:
    message: Human-readable description, from the response when available.
    status: HTTP status code, or None when no response arrived (for example on a
      connection error).
    path: API path of the failed call, if known.
    error_code: Databricks `error_code` from the response body, if any.
    retry_after_s: Seconds the server asked to wait (`Retry-After`), if any.
  """

  def __init__(
      self,
      message: str,
      *,
      status: int | None = None,
      path: str | None = None,
      error_code: str | None = None,
      retry_after_s: float | None = None,
  ):
    """Initializes the error; each argument sets the attribute of that name."""
    super().__init__(message)
    self.message = message
    self.status = status
    self.path = path
    self.error_code = error_code
    self.retry_after_s = retry_after_s

  @property
  def denied(self) -> bool:
    """Whether the call was refused for missing credentials or a grant."""
    return self.status in _DENIED_STATUSES

  @property
  def credentials_failed(self) -> bool:
    """Whether the credentials failed, not the request for one object.

    `RestClient` raises a 401 only after the refreshed token was rejected too.
    """
    return self.status == http.HTTPStatus.UNAUTHORIZED

  @property
  def too_large(self) -> bool:
    """Whether the call failed because the object is over a size limit."""
    if self.status in _TRANSIENT_STATUSES:
      return False
    if self.error_code in _TOO_LARGE_ERROR_CODES:
      return True
    message = self.message.lower()
    return self.status == http.HTTPStatus.BAD_REQUEST and any(
        fragment in message for fragment in _TOO_LARGE_MESSAGES
    )

  @property
  def not_found(self) -> bool:
    """Whether the object the call names does not exist.

    A 404, or a 400 that Databricks uses for a missing object, such as
    `clusters/get` on a deleted cluster (`INVALID_PARAMETER_VALUE Cluster
    <id> does not exist`).
    """
    if self.status == http.HTTPStatus.NOT_FOUND:
      return True
    return (
        self.status == http.HTTPStatus.BAD_REQUEST
        and self.error_code in _NOT_FOUND_ERROR_CODES
        and _NOT_FOUND_MESSAGE in self.message.lower()
    )

  def __str__(self) -> str:
    status = None if self.status is None else str(self.status)
    path = f"({self.path})" if self.path else None
    parts = (status, self.error_code, self.message, path)
    return " ".join(part for part in parts if part)

  def __repr__(self) -> str:
    return (
        f"{type(self).__name__}({self.message!r}, status={self.status!r},"
        f" path={self.path!r}, error_code={self.error_code!r},"
        f" retry_after_s={self.retry_after_s!r})"
    )


class TransientApiError(ApiError):
  """A failure worth retrying: 429, 5xx or a connection error."""


class PermanentApiError(ApiError):
  """A failure that will not improve on retry, such as 400, 401, 403 or 404."""

  @property
  def credentials_failed(self) -> bool:
    """Whether the credentials failed, not the request for one object.

    Besides a 401, token provider errors (missing profile, failed `databricks
    auth token`) count: they carry neither a status nor an API path, because
    no request was sent, whereas every error of a sent request names its API
    path.
    """
    return super().credentials_failed or (
        self.status is None and self.path is None
    )


def classify_status(status: int) -> type[ApiError]:
  """Returns the error class for the HTTP status of a failed call."""
  if status in _TRANSIENT_STATUSES:
    return TransientApiError
  return PermanentApiError


def parse_retry_after(
    value: str | None, *, now: datetime.datetime | None = None
) -> float | None:
  """Parses a `Retry-After` header value into seconds to wait.

  Args:
    value: The header value, as delta-seconds or an HTTP-date (IMF-fixdate), or
      None when the response has no such header.
    now: Timezone-aware time to measure an HTTP-date against; None means the
      current UTC time.

  Returns:
    The seconds to wait (0 for an HTTP-date in the past), or None when `value`
    is None, empty or not parseable.
  """
  value = (value or "").strip()
  if not value:
    return None
  if _DELTA_SECONDS.fullmatch(value):
    return float(value)
  try:
    retry_at = email.utils.parsedate_to_datetime(value)
  except (TypeError, ValueError):
    return None
  if retry_at.tzinfo is None:
    # A "-0000" zone parses as naive; RFC 5322 defines it as UTC.
    retry_at = retry_at.replace(tzinfo=datetime.timezone.utc)
  if now is None:
    now = datetime.datetime.now(datetime.timezone.utc)
  return max(0.0, (retry_at - now).total_seconds())


@dataclasses.dataclass(frozen=True, kw_only=True)
class RetryPolicy:
  """Bounded exponential backoff with full jitter and a `Retry-After` floor.

  Attributes:
    retries: Retries after the first attempt; 0 disables retrying.
    base_delay_s: Jitter ceiling of the first retry, doubled for each retry.
    max_delay_s: Cap on the jitter ceiling.
    max_retry_after_s: Cap on the server's `Retry-After`.
  """

  retries: int = 6
  base_delay_s: float = 1.0
  max_delay_s: float = 60.0
  max_retry_after_s: float = 300.0

  def __post_init__(self) -> None:
    delays = (self.base_delay_s, self.max_delay_s, self.max_retry_after_s)
    if self.retries < 0 or any(
        math.isnan(delay_s) or delay_s < 0 for delay_s in delays
    ):
      raise ValueError(
          f"RetryPolicy fields must be non-negative numbers: {self}"
      )

  def delay_for(
      self,
      attempt: int,
      *,
      rng: random.Random,
      retry_after_s: float | None = None,
  ) -> float:
    """Returns the delay in seconds before retry number `attempt`.

    Args:
      attempt: The 1-based retry number.
      rng: Source of the jitter.
      retry_after_s: The server's `Retry-After` in seconds, if any. The delay is
        at least this value, capped at `max_retry_after_s`.
    """
    ceiling = min(self.max_delay_s, self.base_delay_s * 2 ** (attempt - 1))
    delay_s = rng.uniform(0.0, ceiling)
    if retry_after_s is None:
      return delay_s
    return max(delay_s, min(retry_after_s, self.max_retry_after_s))


def call_with_retry(
    fn: Callable[[], _T],
    *,
    policy: RetryPolicy,
    sleep: Callable[[float], None] = time.sleep,
    rng: random.Random | None = None,
    on_retry: Callable[[int, float, TransientApiError], None] | None = None,
) -> _T:
  """Calls `fn`, retrying `TransientApiError`s as `policy` allows.

  Args:
    fn: The zero-argument call to make.
    policy: The backoff configuration.
    sleep: Injectable sleep, so that tests do not wait.
    rng: Source of the jitter; None means a new unseeded `random.Random`.
    on_retry: Called as `(attempt, delay_s, error)` before each sleep, for
      logging; None means no callback.

  Returns:
    What `fn` returns.

  Raises:
    TransientApiError: The last transient error, once the retries are used up.
    PermanentApiError: Any permanent error, at once.
  """
  if rng is None:
    rng = random.Random()
  attempt = 0
  while True:
    try:
      return fn()
    except TransientApiError as error:
      attempt += 1
      if attempt > policy.retries:
        raise
      delay_s = policy.delay_for(
          attempt, rng=rng, retry_after_s=error.retry_after_s
      )
      if on_retry is not None:
        on_retry(attempt, delay_s, error)
      sleep(delay_s)


class RateLimiter:
  """A thread-safe token bucket that limits calls to `rate_per_s`.

  A caller that finds the bucket empty reserves the next free slot and sleeps
  until then outside the lock, so concurrent callers are spaced evenly and the
  lock is never held while sleeping.
  """

  def __init__(
      self,
      rate_per_s: float,
      *,
      burst: int = 1,
      clock: Callable[[], float] = time.monotonic,
      sleep: Callable[[float], None] = time.sleep,
  ):
    """Initializes the limiter with a full bucket.

    Args:
      rate_per_s: Sustained calls per second; must be positive and finite.
      burst: Calls allowed back to back after an idle period; must be >= 1.
      clock: Monotonic clock in seconds, injectable for tests.
      sleep: Injectable sleep, so that tests do not wait.

    Raises:
      ValueError: If `rate_per_s` or `burst` is out of range.
    """
    if not math.isfinite(rate_per_s) or rate_per_s <= 0:
      raise ValueError(f"rate_per_s must be positive, got {rate_per_s}")
    if burst < 1:
      raise ValueError(f"burst must be >= 1, got {burst}")
    self._rate_per_s = rate_per_s
    self._burst = burst
    self._clock = clock
    self._sleep = sleep
    self._lock = threading.Lock()
    # Goes negative while callers wait for reserved slots.
    self._tokens = float(burst)
    self._updated_at = clock()

  def acquire(self) -> None:
    """Blocks until the caller may make one call."""
    with self._lock:
      now = self._clock()
      refill = max(0.0, now - self._updated_at) * self._rate_per_s
      self._tokens = min(self._burst, self._tokens + refill) - 1.0
      self._updated_at = now
      wait_s = -self._tokens / self._rate_per_s
    if wait_s > 0:
      self._sleep(wait_s)
