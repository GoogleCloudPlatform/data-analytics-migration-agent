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

"""Validate Databricks and GCP Data Analytics migration metadata files."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import enum
import sys
from typing import Any

from absl import app
from absl import flags
from absl import logging
import immutabledict
import pydantic
import yaml

from . import config_parser
from . import environments_config
from . import metadata_files_definitions


# Note: the type string literals could become domain identifiers instead of
# raw file names across the Agentic Migrations project.
@enum.unique
class MetadataFileType(enum.StrEnum):
  """Supported migration metadata file types."""

  ACCOUNT = "databricks-account.json"
  ENVIRONMENTS = "environments.yaml"
  WORKSPACES = "workspaces-migration.json"
  TABLES = "tables.config.yaml"


_LEGACY_TYPE_ALIASES: Mapping[str, MetadataFileType] = (
    immutabledict.immutabledict({
        "tables-migration.yaml": MetadataFileType.TABLES,
    })
)

_MODEL_BY_FILE_TYPE: Mapping[MetadataFileType, type[pydantic.BaseModel]] = (
    immutabledict.immutabledict({
        MetadataFileType.ACCOUNT: metadata_files_definitions.Account,
        MetadataFileType.WORKSPACES: (
            metadata_files_definitions.DatabricksWorkspacesMappings
        ),
    })
)

_FILE: flags.FlagHolder[str | None] = flags.DEFINE_string(
    "file",
    None,
    help=(
        "Path to the metadata file to validate (can also be passed as a"
        " positional argument)."
    ),
)
_TYPE: flags.FlagHolder[str] = flags.DEFINE_enum(
    "type",
    None,
    (
        *(file_type.value for file_type in MetadataFileType),
        *_LEGACY_TYPE_ALIASES.keys(),
    ),
    help="Type of metadata file to validate.",
    required=True,
)


def validate_file(*, file_path: str, file_type: MetadataFileType | str) -> bool:
  """Validates a metadata file against its corresponding Pydantic model schema.

  `${NAME}` placeholders in `environments.yaml` are resolved consistently via
  `gcp_dama_tools.variables`. Other metadata files (such as
  `tables.config.yaml`, which uses `${relation}` as a BQMS object-rewriter
  token) are validated without dotenv variable interpolation.

  Args:
    file_path: Path to the local metadata file.
    file_type: Expected metadata file type enum or canonical file name.

  Returns:
    True if validation succeeded, False otherwise.
  """
  try:
    file_type_enum = MetadataFileType(
        _LEGACY_TYPE_ALIASES.get(file_type, file_type)
    )
  except ValueError:
    logging.error("Unknown metadata file type: %r", file_type)
    return False

  try:
    if file_type_enum == MetadataFileType.ENVIRONMENTS:
      environments_config.validate_environments_file(file_path)
    elif file_type_enum == MetadataFileType.TABLES:
      with open(file_path, "r", encoding="utf-8") as f:
        config_parser.load_config(f.read())
    else:
      with open(file_path, "r", encoding="utf-8") as f:
        data: Any = yaml.safe_load(f)
      model_cls: type[pydantic.BaseModel] = _MODEL_BY_FILE_TYPE[file_type_enum]
      model_cls.model_validate(data)
    logging.info("Successfully validated %s as %s", file_path, file_type_enum)
    return True
  except (OSError, environments_config.ConfigReadError) as err:
    logging.error("Failed to read %s: %r", file_path, err)
    return False
  except (yaml.YAMLError, environments_config.ConfigSyntaxError) as err:
    logging.error("Failed to parse %s: %r", file_path, err)
    return False
  except (
      environments_config.ConfigError,
      pydantic.ValidationError,
      ValueError,
  ) as err:
    logging.error(
        "Validation failed for %s as %s: %r", file_path, file_type_enum, err
    )
    return False


def main(argv: Sequence[str]) -> None:
  """Validates the CLI arguments and executes metadata file validation."""
  if (_FILE.value is not None and len(argv) > 1) or len(argv) > 2:
    raise app.UsageError("Too many command-line arguments.")
  file_path: str | None = (
      _FILE.value
      if _FILE.value is not None
      else (argv[1] if len(argv) == 2 else None)
  )
  if not file_path:
    raise app.UsageError(
        "A metadata file path is required (--file or positional argument)."
    )
  if not validate_file(file_path=file_path, file_type=_TYPE.value):
    sys.exit(1)


def entrypoint() -> None:
  """Runs the metadata validator CLI."""
  app.run(main)


if __name__ == "__main__":
  entrypoint()
