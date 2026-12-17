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

"""CLI wrapper to generate Spark configurations from GcpUtilsMapper definitions."""

import json
import sys
from typing import Sequence

from absl import app
from absl import flags
import fsspec

from . import mapper
from . import mapper_spark

_MAPPING_FILE = flags.DEFINE_string(
    'mapping_file',
    None,
    'Path to a single mapping JSON file.',
)
_MAPPING_DIR = flags.DEFINE_string(
    'mapping_dir',
    None,
    'Path to a directory containing mapping (*-mapping.json) JSON files.',
)
_REGION = flags.DEFINE_string(
    'region',
    None,
    'Optional region filter to narrow down imported mappings.',
)
_WORKSPACE = flags.DEFINE_string(
    'workspace',
    None,
    'Optional workspace filter to narrow down imported mappings.',
)
_ENABLE_FALLBACKS = flags.DEFINE_bool(
    'enable_fallbacks',
    False,
    'Whether to append catch-all ViewFS and RouterFS rules that send paths no'
    ' mapping covers to the local filesystem (file:///). Off by default, so'
    ' such paths fail instead of reading or writing local disk.',
)
_OUTPUT_FILE = flags.DEFINE_string(
    'output_file',
    None,
    'Path to write the output configurations. If omitted, dumps natively to'
    ' stdout.',
)
_FORMAT = flags.DEFINE_enum(
    'format',
    'json',
    ['json', 'properties'],
    'Outputs config as either a JSON dictionary, or standard Spark properties'
    ' file block.',
)


def generate_and_export_configs(
    mapping_file: str | None,
    mapping_dir: str | None,
    region: str | None,
    workspace: str | None,
    enable_fallbacks: bool,
    output_file: str | None,
    format_mode: str,
):
  """Processes mappings and outputs Spark configurations."""
  if bool(mapping_file) == bool(mapping_dir):
    raise ValueError(
        'Exactly one of mapping_file or mapping_dir must be provided.'
    )

  mapper_instance: mapper.GcpUtilsMapper = mapper.GcpUtilsMapper()

  # Load the mappings
  if mapping_file:
    mapper.load_mappings_from_file(
        mapper_instance,
        mapping_file,
        region=region,
        workspace=workspace,
    )
  elif mapping_dir:
    mapper.load_mappings_from_directory(
        mapper_instance,
        mapping_dir,
        region=region,
        workspace=workspace,
    )

  # Generate the spark configs
  configs: dict[str, str] = mapper_spark.generate_spark_configs(
      mapper_instance,
      enable_fallback_mappings=enable_fallbacks,
  )

  output_str: str
  if format_mode == 'json':
    output_str = json.dumps(configs, indent=2) + '\n'
  else:
    # 'properties' format
    lines: list[str] = [f'{k} {v}' for k, v in configs.items()]
    output_str = '\n'.join(lines) + '\n'

  # Write out either to an external file or straight to stdout
  if output_file:
    with fsspec.open(output_file, 'w', encoding='utf-8') as f:
      f.write(output_str)
  else:
    sys.stdout.write(output_str)


def main(argv: Sequence[str]):
  """Executes the mapper spark CLI script."""
  if len(argv) > 1:
    raise app.UsageError('Too many command-line arguments.')

  try:
    generate_and_export_configs(
        mapping_file=_MAPPING_FILE.value,
        mapping_dir=_MAPPING_DIR.value,
        region=_REGION.value,
        workspace=_WORKSPACE.value,
        enable_fallbacks=_ENABLE_FALLBACKS.value,
        output_file=_OUTPUT_FILE.value,
        format_mode=_FORMAT.value,
    )
  except ValueError as e:
    raise app.UsageError(str(e))


def entrypoint():
  """Entrypoint for setuptools console_scripts."""
  app.run(main)


if __name__ == '__main__':
  entrypoint()
