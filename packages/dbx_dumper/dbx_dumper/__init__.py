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

"""Standalone Databricks dump tool.

Dumps the structure, code, table metadata and jobs of a Databricks account to a
local directory tree. Knows nothing about migration projects or environments:
the only seam to a caller is the output directory.
"""

from .version import __version__

__all__ = ["__version__"]
