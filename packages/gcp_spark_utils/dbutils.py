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

"""Lazy `dbutils` facade and the stdlib-only `builtins.dbutils` startup hook."""

from __future__ import annotations

import builtins
import threading
from typing import Any, TYPE_CHECKING

if TYPE_CHECKING:
  from . import api as gcp_api  # pylint: disable=g-import-not-at-top

_PUBLIC_ATTRS: frozenset[str] = frozenset({
    'fs',
    'jobs',
    'mapper',
    'notebook',
    'secrets',
    'widgets',
})
_lock = threading.Lock()
_default_dbutils: gcp_api.GcpUtils | None = None


def get_dbutils() -> gcp_api.GcpUtils:
  """Returns the active notebook-scoped or lazily created default GcpUtils."""
  from . import notebook as gcp_notebook  # pylint: disable=g-import-not-at-top

  active = gcp_notebook.get_active_dbutils()
  if active is not None:
    return active
  global _default_dbutils
  instance = _default_dbutils
  if instance is None:
    with _lock:
      instance = _default_dbutils
      if instance is None:
        from . import api as gcp_api  # pylint: disable=g-import-not-at-top

        instance = gcp_api.GcpUtils()
        _default_dbutils = instance
  return instance


def reset_dbutils() -> None:
  """Discards the default GcpUtils, so next use re-reads the configuration."""
  global _default_dbutils
  with _lock:
    _default_dbutils = None


class _LazyDbutilsProxy:
  """Defers importing `gcp_spark_utils.api` until user code accesses `dbutils.<attr>`."""

  def __getattr__(self, name: str) -> Any:
    if name not in _PUBLIC_ATTRS:
      raise AttributeError(
          f'{type(self).__name__!r} object has no attribute {name!r}'
      )
    return getattr(get_dbutils(), name)

  def __dir__(self) -> list[str]:
    return sorted(_PUBLIC_ATTRS)

  def __repr__(self) -> str:
    return '<LazyDbutilsProxy>'


def install_builtins() -> None:
  """Installs a lazy `builtins.dbutils` proxy unless one is already set."""
  if 'dbutils' not in builtins.__dict__:
    setattr(builtins, 'dbutils', _LazyDbutilsProxy())


def __getattr__(name: str) -> Any:  # pylint: disable=invalid-name
  if name in _PUBLIC_ATTRS:
    return getattr(get_dbutils(), name)
  raise AttributeError(f'module {__name__!r} has no attribute {name!r}')


def __dir__() -> list[str]:  # pylint: disable=invalid-name
  return sorted(set(globals()) | _PUBLIC_ATTRS)
