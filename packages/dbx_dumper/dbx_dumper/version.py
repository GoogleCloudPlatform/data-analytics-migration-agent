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

"""Single source of truth for the package version.

Kept in its own module so dumpers can read it without importing the package
root, which would be circular. `pyproject.toml` reads `__version__` from here
too (`[tool.setuptools.dynamic]`), so the wheel's name and what the tool
reports in its banner and in every `dumper-metadata.json` cannot drift apart.
"""

from __future__ import annotations

import platform

__version__ = "0.1.6"


def components() -> dict[str, str]:
  """Returns the versions recorded in a dump's provenance file.

  The Java dumper writes its full JVM dependency list here. The Python
  equivalent is shorter but serves the same purpose: given a dump and a
  question about it, say exactly what produced it.

  The SDK lookup is optional so it succeeds when `databricks-sdk` is not
  installed in the test environment.

  Returns:
    Component name to version.
  """
  found = {
      "dbx-dumper": __version__,
      "python": platform.python_version(),
  }
  try:
    import databricks.sdk.version  # pylint: disable=g-import-not-at-top  # pyrefly: ignore[missing-import]

    found["databricks-sdk"] = databricks.sdk.version.__version__
  except (ImportError, AttributeError):
    pass
  return found
