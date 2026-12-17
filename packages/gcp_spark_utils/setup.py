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

"""Setuptools hook that ships `gcp_spark_utils_autoload.pth` at the wheel root."""

from __future__ import annotations

import pathlib

import setuptools
from setuptools.command import build_py

_PTH_FILE = 'gcp_spark_utils_autoload.pth'


class _BuildPyWithPth(build_py.build_py):
  """Copies the `.pth` startup file into purelib for regular and editable wheels."""

  def run(self) -> None:
    super().run()
    target_dir = (
        self.get_finalized_command('install').install_lib
        if self.editable_mode
        else self.build_lib
    )
    self.mkpath(target_dir)
    self.copy_file(
        str(pathlib.Path(__file__).resolve().parent / _PTH_FILE),
        str(pathlib.Path(target_dir) / _PTH_FILE),
        preserve_mode=False,
    )


CMDCLASS = {'build_py': _BuildPyWithPth}

if __name__ == '__main__':
  setuptools.setup(cmdclass=CMDCLASS)
