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

"""Project context configurations and path resolution for Agentic Migrations."""

import os
import pathlib

PROJECT_ROOT_ENV_VAR = "AGENTIC_MIGRATIONS_ROOT"


def get_project_root() -> pathlib.Path:
  """Returns the root directory of the Agentic Migrations project.

  Resolves the root by checking the environment variable specified by
  PROJECT_ROOT_ENV_VAR. If unpopulated, it defaults to the current working
  directory.

  Returns:
      A fully resolved absolute Path object pointing to the project root.
  """
  if env_root := os.environ.get(PROJECT_ROOT_ENV_VAR):
    return pathlib.Path(env_root).resolve()

  return pathlib.Path.cwd().resolve()
