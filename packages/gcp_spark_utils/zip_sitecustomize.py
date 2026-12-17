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

"""Chaining `sitecustomize.py` payload placed at the root of `gcp_spark_utils.zip`."""

import importlib
import importlib.machinery
import importlib.util
import os
import sys

_ENABLED_VALUES: frozenset[str] = frozenset({'1', 'true', 'yes', 'on'})
# Origins of `sitecustomize` modules that are running, shared by every copy of
# this payload in the process, so chained hooks never run twice.
_ACTIVE_CHAIN_ATTR = '_gcp_spark_utils_active_sitecustomize_origins'


def _normalize_origin(path: str | None) -> str | None:
  if path is None:
    return None
  return os.path.normcase(os.path.realpath(path))


def _chain_downstream_sitecustomize() -> None:
  """Executes the next `sitecustomize` after this one on `sys.path`."""
  self_origin = _normalize_origin(globals().get('__file__'))
  if self_origin is None:
    return

  created_guard = not hasattr(sys, _ACTIVE_CHAIN_ATTR)
  active: set[str] = getattr(sys, _ACTIVE_CHAIN_ATTR, set())
  setattr(sys, _ACTIVE_CHAIN_ATTR, active)
  added_self = self_origin not in active
  active.add(self_origin)
  try:
    seen_self = False
    for entry in list(sys.path):
      try:
        spec = importlib.machinery.PathFinder.find_spec(
            'sitecustomize', [entry]
        )
      except OSError:
        continue
      if spec is None or spec.loader is None:
        continue
      origin = _normalize_origin(spec.origin) or f'sys.path:{entry}'
      if not seen_self:
        seen_self = origin == self_origin
        continue
      if origin in active:
        continue
      active.add(origin)
      try:
        downstream = importlib.util.module_from_spec(spec)
        sys.modules[__name__] = downstream
        spec.loader.exec_module(downstream)
      finally:
        active.discard(origin)
      return
  finally:
    if added_self:
      active.discard(self_origin)
    if created_guard and not active:
      delattr(sys, _ACTIVE_CHAIN_ATTR)


def _bootstrap() -> None:
  """Chains downstream `sitecustomize`, then installs `builtins.dbutils`.

  The lazy `builtins.dbutils` proxy is installed only when
  `GCP_SPARK_UTILS_AUTO_INIT` opts in, so the hook changes nothing in
  processes that didn't ask for it.
  """
  try:
    _chain_downstream_sitecustomize()
  finally:
    try:
      raw_value = (
          os.environ.get('GCP_SPARK_UTILS_AUTO_INIT', '').strip().lower()
      )
      if raw_value in _ENABLED_VALUES:
        importlib.import_module('gcp_spark_utils.dbutils').install_builtins()
    except Exception:  # pylint: disable=broad-exception-caught
      pass


if __name__ == 'sitecustomize':
  _bootstrap()
