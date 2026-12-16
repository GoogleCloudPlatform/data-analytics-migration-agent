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

"""Thread pools and cancellation shared by the stages and the runner."""

from __future__ import annotations

from collections.abc import Callable, Iterator
import concurrent.futures
import contextlib
import contextvars
import threading
from typing import ParamSpec, TypeVar

from . import errors

_P = ParamSpec("_P")
_T = TypeVar("_T")


class _ContextPropagatingPool(concurrent.futures.ThreadPoolExecutor):
  """Runs each task in a copy of the submitting thread's `contextvars`.

  The console keeps what a log line is about -- the workspace -- in a context
  variable. Several workspaces are dumped at once, each fanning its items out
  over a pool of its own, and without this a download thread would log under
  no workspace at all.
  """

  def submit(
      self, fn: Callable[_P, _T], /, *args: _P.args, **kwargs: _P.kwargs
  ) -> concurrent.futures.Future[_T]:
    context = contextvars.copy_context()
    return super().submit(context.run, fn, *args, **kwargs)


@contextlib.contextmanager
def thread_pool(
    max_workers: int, *, name: str
) -> Iterator[concurrent.futures.ThreadPoolExecutor]:
  """Yields a `ThreadPoolExecutor` that cancels queued work on the way out.

  A plain `with ThreadPoolExecutor(...)` exits through `shutdown(wait=True)`,
  so a Ctrl-C or SIGTERM (which `cli.main` turns into `KeyboardInterrupt`)
  raised while the results are being collected waits for every queued task to
  run first -- thousands of downloads, in the worst case. Here any exception
  cancels what has not started. Tasks already running, at most one per worker,
  are waited for only when unwinding from a stop request
  (`errors.RunCancelledError`), when they are about to stop too; on anything
  else, such as a Ctrl-C on the main thread, they are left to finish behind.

  Tasks run in a copy of the submitter's `contextvars` context, so they log
  under the same workspace as the code that queued them.

  Args:
    max_workers: The pool size; values below 1 are treated as 1.
    name: Prefix for the worker thread names.

  Yields:
    The executor.
  """
  pool = _ContextPropagatingPool(
      max_workers=max(1, max_workers), thread_name_prefix=name
  )
  try:
    yield pool
  except errors.RunCancelledError:
    # A stop request on a worker thread, unwinding a workspace. Its other
    # tasks see the same request at their next call, so waiting for them is
    # short -- and keeps them from outliving the workspace, writing files
    # after the runner has reported it stopped and while the interpreter
    # would block on them at exit, out of reach of a second Ctrl-C.
    pool.shutdown(wait=True, cancel_futures=True)
    raise
  except BaseException:
    pool.shutdown(wait=False, cancel_futures=True)
    raise
  pool.shutdown(wait=True)


class CancelToken:
  """A run-wide stop request that worker threads check between API calls.

  Python delivers signals to the main thread only, and offers no way to stop
  another thread. So the runner catches the Ctrl-C and sets this, and each
  worker notices it at the next API call or retry backoff and unwinds through
  its own `finally` blocks -- which is where temporary warehouses are deleted.
  """

  def __init__(self) -> None:
    """Initializes the token, not yet cancelled."""
    self._event = threading.Event()

  def cancel(self) -> None:
    """Asks every worker to stop at its next opportunity."""
    self._event.set()

  def check(self) -> None:
    """Raises if the run is stopping.

    Raises:
      errors.RunCancelledError: If `cancel` has been called.
    """
    if self._event.is_set():
      raise errors.RunCancelledError()

  def sleep(self, seconds: float) -> None:
    """Sleeps like `time.sleep`, but wakes up as soon as the run stops.

    A retry backoff can be a minute long; a stop request should not have to
    wait it out.

    Args:
      seconds: How long to sleep.

    Raises:
      errors.RunCancelledError: If `cancel` is called before or during the
        sleep.
    """
    if self._event.wait(max(0.0, seconds)):
      raise errors.RunCancelledError()
