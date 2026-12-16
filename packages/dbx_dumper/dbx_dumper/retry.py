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

"""Retry with exponential backoff and full jitter.

Operates purely on `errors.TransientApiError`, so the policy is testable
without the SDK and cannot accidentally retry a 403 forever.
"""

from __future__ import annotations

from collections.abc import Callable
import dataclasses
import random
import time
from typing import TypeVar

from . import errors

_T = TypeVar("_T")

DEFAULT_RETRIES = 5
DEFAULT_BASE_DELAY_S = 1.0
DEFAULT_MAX_DELAY_S = 60.0


@dataclasses.dataclass(frozen=True)
class RetryPolicy:
  """Bounded exponential backoff with full jitter."""

  retries: int = DEFAULT_RETRIES
  base_delay_s: float = DEFAULT_BASE_DELAY_S
  max_delay_s: float = DEFAULT_MAX_DELAY_S

  def delay_for(self, attempt: int, *, rng: random.Random) -> float:
    """Returns the delay before `attempt` (1-based retry number).

    Full jitter is used rather than plain exponential backoff: when a dump fans
    out across many objects, un-jittered retries re-synchronise into the same
    burst that caused the rate limit.
    """
    ceiling = min(self.max_delay_s, self.base_delay_s * (2 ** (attempt - 1)))
    return rng.uniform(0.0, ceiling)

  def describe(self) -> str:
    """Returns a one-line description for the console banner."""
    return (
        f"exponential {self.base_delay_s:g}s..{self.max_delay_s:g}s,"
        " full jitter"
    )


def call_with_retry(
    fn: Callable[[], _T],
    *,
    policy: RetryPolicy,
    on_retry: (
        Callable[[int, float, errors.TransientApiError], None] | None
    ) = None,
    sleep: Callable[[float], None] = time.sleep,
    rng: random.Random | None = None,
) -> _T:
  """Calls `fn`, retrying transient failures.

  Args:
    fn: Zero-argument callable to invoke.
    policy: Backoff configuration.
    on_retry: Invoked as `(attempt, delay_s, error)` before each sleep, for
      debug logging.
    sleep: Injectable sleep, so tests do not actually wait.
    rng: Injectable RNG, so jitter is deterministic in tests.

  Returns:
    Whatever `fn` returns.

  Raises:
    errors.ApiError: The last transient error once retries are exhausted, or
      any permanent error immediately.
  """
  rng = rng or random.Random()
  last: errors.TransientApiError | None = None

  for attempt in range(1, policy.retries + 2):
    try:
      return fn()
    except errors.TransientApiError as e:
      last = e
      if attempt > policy.retries:
        break
      delay = policy.delay_for(attempt, rng=rng)
      if on_retry:
        on_retry(attempt, delay, e)
      sleep(delay)

  assert last is not None
  raise last
