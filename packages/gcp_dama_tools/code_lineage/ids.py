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

"""Stable IDs for lineage nodes and evidence, and table-name normalization.

Every node of the lineage graph is keyed by an ID built here, so re-running a
stage merges into existing nodes instead of creating duplicates. Examples:

  ws:1                                   workspace
  ws:1/job:42/task:load                  job task
  ws:1/nb:/etl/load_orders#t:1a2b3c4d.0  first template with that pattern
  ws:1/dbfs:/init/setup.sh               DBFS file
  ws:1/pipeline:9a1b                     DLT pipeline
  ws:1/query:7c2d                        DBSQL saved query
  adf:fac1/pl:daily/act:RunNb            ADF activity
  hms:builtin:1/sales_prod.orders        Hive metastore table
  path:abfss://c@acct.dfs.core.windows.net/orders   storage path
"""

from collections.abc import Sequence
import dataclasses
import hashlib
import json
import re

from . import model

# Catalog names that refer to the workspace's Hive metastore and are dropped.
_DEFAULT_CATALOGS: frozenset[str] = frozenset(
    {"hive_metastore", "spark_catalog"}
)
_DEFAULT_DATABASE = "default"
_MAX_TABLE_NAME_PARTS = 3
_URI_SCHEME: re.Pattern[str] = re.compile(r"^([A-Za-z][A-Za-z0-9+.-]*):")
_EVIDENCE_ID_LENGTH = 32
_PATH_ID_LENGTH = 16
_TEMPLATE_HASH_LENGTH = 8
# The URI scheme and the local mount point of DBFS paths.
_DBFS_SCHEME = "dbfs:"
_DBFS_MOUNT = "/dbfs"
# Optional prefix of workspace paths in job settings (`/Workspace/etl/a`).
_WORKSPACE_PREFIX = "/Workspace"
_REPEATED_SLASHES: re.Pattern[str] = re.compile(r"/{2,}")
# Evidence fields that do not identify the observation: re-recording it in a
# later stage run must give the same ID, so the stored row is reactivated.
_NON_IDENTIFYING_EVIDENCE_FIELDS: frozenset[str] = frozenset(
    {"status", "evidence_id", "stage_run_id"}
)


def _component(value: int | str, label: str) -> str:
  """Returns `str(value)`, raising ValueError if it is not a usable ID part.

  Args:
    value: The ID component.
    label: Name of the component, for the error message.

  Raises:
    ValueError: If `value` is not an int or str (bools included), or is empty
      or blank after `str()`. Other types are rejected at runtime because
      `str()` would turn them into plausible-looking IDs such as `ws:None`
      or `ws:1.0`.
  """
  if isinstance(value, bool) or not isinstance(value, (int, str)):
    raise ValueError(f"{label} must be an int or str, got {value!r}")
  text = str(value)
  if not text.strip():
    raise ValueError(f"{label} must not be empty, got {value!r}")
  return text


def _require_str(value: str, label: str) -> str:
  """Returns `value`, raising ValueError if it is not a string.

  Guards builders that call string methods before `_component`, so untyped
  callers get a ValueError instead of an AttributeError or TypeError.

  Args:
    value: The value to check.
    label: The argument name used in the error message.
  """
  if not isinstance(value, str):
    raise ValueError(f"{label} must be a str, got {value!r}")
  return value


def workspace(workspace_id: int | str) -> str:
  """Returns the ID of a Databricks workspace, e.g. `ws:1`."""
  return f"ws:{_component(workspace_id, 'workspace_id')}"


def job(workspace_id: int | str, job_id: int | str) -> str:
  """Returns the ID of a Databricks job, e.g. `ws:1/job:42`."""
  return f"{workspace(workspace_id)}/job:{_component(job_id, 'job_id')}"


def task(workspace_id: int | str, job_id: int | str, task_key: str) -> str:
  """Returns the ID of a job task, e.g. `ws:1/job:42/task:load`."""
  return f"{job(workspace_id, job_id)}/task:{_component(task_key, 'task_key')}"


def code_unit(workspace_id: int | str, path: str) -> str:
  """Returns the ID of a notebook or file, e.g. `ws:1/nb:/etl/load_orders`.

  `%` and `#` in the path are percent-encoded, so a path such as `/a#t:x.0`
  cannot collide with the ID of a template of `/a`.

  Args:
    workspace_id: Workspace the code unit lives in.
    path: Absolute workspace path of the code unit.

  Raises:
    ValueError: If a component is empty or `path` does not start with `/`.
  """
  path_text = _component(path, "path")
  if not path_text.startswith("/"):
    raise ValueError(f"Code unit path must start with '/', got {path_text!r}")
  return f"{workspace(workspace_id)}/nb:{_escape_path(path_text)}"


def _escape_path(path: str) -> str:
  """Returns `path` with `%` and `#` percent-encoded; see `code_unit`."""
  return path.replace("%", "%25").replace("#", "%23")


def code_unit_path(node_id: str) -> str | None:
  """Returns the workspace path encoded in a `ws:<ws>/nb:<path>` ID, or None."""
  prefix, sep, escaped = node_id.partition("/nb:")
  if not sep or not prefix.startswith("ws:") or not escaped.startswith("/"):
    return None
  return escaped.replace("%23", "#").replace("%25", "%")


def normalize_dbfs_path(path: str) -> str:
  """Returns a DBFS path in the `/a` form that the DBFS REST API accepts.

  Accepts `dbfs:/a`, the local mount form `/dbfs/a` (which the API rejects)
  and `/a`. Surrounding whitespace and trailing slashes are removed, and runs
  of slashes become one, so `dbfs:///a//b/` gives `/a/b`. Because unprefixed
  `/dbfs/a` is treated as the mount form, callers passing an already-normalized
  `/a` path again should prefix it with `dbfs:` to preserve a top-level `/dbfs`
  folder.

  Args:
    path: The DBFS path, in any of the three forms.

  Raises:
    ValueError: If `path` is not a string, is empty, or is relative.
  """
  text = _REPEATED_SLASHES.sub("/", _require_str(path, "path").strip())
  if not text:
    raise ValueError(f"DBFS path must not be empty, got {path!r}")
  if text.startswith(_DBFS_SCHEME):
    text = text.removeprefix(_DBFS_SCHEME)
  elif text == _DBFS_MOUNT or text.startswith(f"{_DBFS_MOUNT}/"):
    text = text.removeprefix(_DBFS_MOUNT) or "/"
  if not text.startswith("/"):
    raise ValueError(f"DBFS path must be absolute, got {path!r}")
  return text.rstrip("/") or "/"


def dbfs_file(workspace_id: int | str, path: str) -> str:
  """Returns the ID of a DBFS file, e.g. `ws:1/dbfs:/init/setup.sh`.

  The three path forms of `normalize_dbfs_path` give the same ID. `%` and `#`
  are percent-encoded, as in `code_unit`.

  Args:
    workspace_id: Workspace whose DBFS holds the file.
    path: The DBFS path, as `dbfs:/a`, `/dbfs/a` or `/a`.

  Raises:
    ValueError: If a component is empty or `path` is relative.
  """
  escaped = _escape_path(normalize_dbfs_path(path))
  return f"{workspace(workspace_id)}/dbfs:{escaped}"


def dlt_pipeline(workspace_id: int | str, pipeline_id: str) -> str:
  """Returns a DLT pipeline ID (`ws:1/pipeline:<id>`), escaped as code units."""
  pipeline_text = _escape_path(_component(pipeline_id, "pipeline_id"))
  return f"{workspace(workspace_id)}/pipeline:{pipeline_text}"


def query(workspace_id: int | str, query_id: int | str) -> str:
  """Returns the ID of a DBSQL saved query, e.g. `ws:1/query:<id>`."""
  return f"{workspace(workspace_id)}/query:{_component(query_id, 'query_id')}"


def normalize_workspace_path(path: str) -> str:
  """Returns a workspace path in the form that `code_unit` IDs use.

  Each run of slashes becomes one slash, and then the optional `/Workspace`
  prefix is removed: `/Workspace/etl/a`, `//Workspace/etl/a` and `/etl/a` all
  give `/etl/a`, and `//Users/a//b` gives `/Users/a/b`. `.`/`..` segments and
  a trailing slash are kept. Only one `/Workspace` prefix is removed, so that
  a nested `Workspace` folder is kept: call it once per raw path.

  Args:
    path: An absolute workspace path.

  Raises:
    ValueError: If `path` is not a string or is not absolute.
  """
  text = _REPEATED_SLASHES.sub("/", _require_str(path, "path").strip())
  if not text.startswith("/"):
    raise ValueError(f"Workspace path must be absolute, got {path!r}")
  if text == _WORKSPACE_PREFIX or text.startswith(f"{_WORKSPACE_PREFIX}/"):
    return text.removeprefix(_WORKSPACE_PREFIX) or "/"
  return text


def normalize_template_pattern(pattern: str) -> str:
  """Returns `pattern` stripped, with each run of whitespace made one space.

  Args:
    pattern: Text of a SQL/path template.

  Raises:
    ValueError: If `pattern` is not a string.
  """
  if not isinstance(pattern, str):
    raise ValueError(f"Template pattern must be a str, got {pattern!r}")
  return " ".join(pattern.split())


def template(code_unit_id: str, pattern: str, ordinal: int) -> str:
  """Returns the ID of a SQL/path template in a code unit, `...#t:<hash>.<k>`.

  The ID hashes the normalized pattern (see `normalize_template_pattern`), so
  it stays the same when other code in the unit changes, and editing the
  pattern gives a new ID instead of re-targeting the old one.

  Args:
    code_unit_id: ID of the code unit, from `code_unit`.
    pattern: Text of the template, e.g. `SELECT * FROM {db}.orders`.
    ordinal: 0-based position of this occurrence among the code unit's templates
      with the same normalized pattern, in source order.

  Raises:
    ValueError: If `code_unit_id` is empty, `pattern` is not a string or is
      blank, or `ordinal` is not an int (bools included) or is negative.
  """
  normalized = _component(normalize_template_pattern(pattern), "pattern")
  if isinstance(ordinal, bool) or not isinstance(ordinal, int):
    raise ValueError(f"Template ordinal must be an int, got {ordinal!r}")
  if ordinal < 0:
    raise ValueError(f"Template ordinal must be non-negative, got {ordinal}")
  digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()
  code_unit_text = _component(code_unit_id, "code_unit_id")
  return f"{code_unit_text}#t:{digest[:_TEMPLATE_HASH_LENGTH]}.{ordinal}"


def param(code_unit_id: str, name: str) -> str:
  """Returns the ID of a code unit parameter, e.g. `...#param:db`."""
  code_unit_text = _component(code_unit_id, "code_unit_id")
  return f"{code_unit_text}#param:{_component(name, 'name')}"


def adf_pipeline(factory: str, pipeline: str) -> str:
  """Returns the ID of an ADF pipeline, e.g. `adf:fac1/pl:daily`."""
  factory_text = _component(factory, "factory")
  return f"adf:{factory_text}/pl:{_component(pipeline, 'pipeline')}"


def adf_activity(factory: str, pipeline: str, activity: str) -> str:
  """Returns the ID of an ADF activity, e.g. `adf:fac1/pl:daily/act:RunNb`."""
  pipeline_id = adf_pipeline(factory, pipeline)
  return f"{pipeline_id}/act:{_component(activity, 'activity')}"


def external_orchestrator(workspace_id: int | str, principal: str) -> str:
  """Returns the ID of an outside caller, e.g. `ws:1/ext:<principal>`."""
  principal_text = _component(principal, "principal")
  return f"{workspace(workspace_id)}/ext:{principal_text}"


def dataset_table(
    metastore_key: str, name: str, current_db: str | None = None
) -> str:
  """Returns the ID of a metastore table, e.g. `hms:builtin:1/db.orders`.

  Args:
    metastore_key: Key of the metastore, from one of the `metastore_*` builders.
    name: Table name as written in code; normalized with `normalize_table_name`.
    current_db: Current database for unqualified names, or None for `default`.

  Raises:
    ValueError: If `metastore_key` is empty or `name` is malformed.
  """
  key_text = _component(metastore_key, "metastore_key")
  return f"hms:{key_text}/{normalize_table_name(name, current_db)}"


def dataset_path(uri: str) -> str:
  """Returns the ID of a storage path, e.g. `path:abfss://c@a/orders`.

  Surrounding whitespace and trailing slashes are removed and the URI scheme
  is lower-cased; the rest of the URI is case-sensitive and kept as is.

  Args:
    uri: Storage URI or path.

  Raises:
    ValueError: If `uri` is not a string or is empty after stripping.
  """
  stripped = _component(_require_str(uri, "uri").strip().rstrip("/"), "uri")
  normalized = _URI_SCHEME.sub(
      lambda match: f"{match.group(1).lower()}:", stripped, count=1
  )
  return f"path:{normalized}"


def metastore_builtin(workspace_id: int | str) -> str:
  """Returns the key of a workspace's built-in metastore, `builtin:<ws>`."""
  return f"builtin:{_component(workspace_id, 'workspace_id')}"


def metastore_uc(metastore_id: str) -> str:
  """Returns the key of a Unity Catalog metastore, `uc:<metastore_id>`."""
  return f"uc:{_component(metastore_id, 'metastore_id')}"


def metastore_jdbc(host_port_db: str) -> str:
  """Returns the key of an external JDBC metastore, `jdbc:<host:port/db>`."""
  return f"jdbc:{_component(host_port_db, 'host_port_db')}"


def metastore_thrift(host_port: str) -> str:
  """Returns the key of a Thrift metastore, `thrift:<host:port>`."""
  return f"thrift:{_component(host_port, 'host_port')}"


def metastore_glue(catalog_id: int | str, region: str) -> str:
  """Returns the key of an AWS Glue catalog, `glue:<catalog_id>/<region>`."""
  catalog_text = _component(catalog_id, "catalog_id")
  return f"glue:{catalog_text}/{_component(region, 'region')}"


def metastore_jdbc_secret(workspace_id: int | str, scope: str, key: str) -> str:
  """Returns the key of a JDBC metastore read from a secret.

  The key is `jdbc_secret:<ws>/<scope>/<key>`; the URL itself stays in the
  secret. Secret scopes belong to a workspace, and two workspaces may use the
  same scope and key for different metastores.

  Args:
    workspace_id: The workspace that reads the secret.
    scope: The Databricks secret scope.
    key: The key of the secret within `scope`.
  """
  ws_text = _component(workspace_id, "workspace_id")
  scope_text = _component(scope, "scope")
  return f"jdbc_secret:{ws_text}/{scope_text}/{_component(key, 'key')}"


def metastore_unknown(workspace_id: int | str) -> str:
  """Returns the key of a metastore that could not be identified."""
  return f"unknown:{_component(workspace_id, 'workspace_id')}"


def split_identifier(name: str, label: str = "table name") -> list[str]:
  """Splits a dotted identifier on dots outside backticks.

  Args:
    name: Identifier such as `` db.`my.table` ``.
    label: What the identifier is, for error messages.

  Returns:
    The parts, with whitespace and backticks removed and lower-cased.

  Raises:
    ValueError: If `name` is not a string, a backtick is unbalanced, or a part
      is empty.
  """
  raw_parts: list[str] = []
  current: list[str] = []
  in_backticks = False
  for char in _require_str(name, label):
    if char == "`":
      in_backticks = not in_backticks
    elif char == "." and not in_backticks:
      raw_parts.append("".join(current))
      current = []
      continue
    current.append(char)
  if in_backticks:
    raise ValueError(f"Unbalanced backtick in {label} {name!r}")
  raw_parts.append("".join(current))
  parts = [part.strip().replace("`", "").lower() for part in raw_parts]
  if not all(parts):
    raise ValueError(f"Empty part in {label} {name!r}")
  return parts


def _quote_part(part: str) -> str:
  """Backtick-quotes a part that contains a dot, so the result stays unique."""
  return f"`{part}`" if "." in part else part


def normalize_table_name(name: str, current_db: str | None = None) -> str:
  """Returns the canonical `db.table` (or `catalog.db.table`) form of a name.

  The name is lower-cased and backticks are removed (a part that contains a
  dot keeps its backticks). A leading `hive_metastore.` or `spark_catalog.`
  is dropped, and an unqualified name gets the current database.

  Args:
    name: Table name as written in code, e.g. `` `Sales`.Orders ``.
    current_db: Database set by `USE`, optionally catalog-qualified, or None (or
      empty) for `default`.

  Returns:
    The normalized name, e.g. `sales.orders`.

  Raises:
    ValueError: If `name` or `current_db` is not a string, is empty or
      malformed, or `name` has more than three parts.
  """
  parts = split_identifier(_require_str(name, "name"))
  if current_db is not None:
    _require_str(current_db, "current_db")
  if len(parts) == 1:
    parts = (
        split_identifier(current_db or _DEFAULT_DATABASE, "current database")
        + parts
    )
  if len(parts) > _MAX_TABLE_NAME_PARTS:
    raise ValueError(
        f"Table name {name!r} (current database {current_db!r}) has more"
        f" than {_MAX_TABLE_NAME_PARTS} parts"
    )
  if len(parts) == _MAX_TABLE_NAME_PARTS and parts[0] in _DEFAULT_CATALOGS:
    parts = parts[1:]
  return ".".join(_quote_part(part) for part in parts)


def _sha256_hex(value: object) -> str:
  """Returns the SHA-256 hex digest of the canonical JSON form of `value`."""
  canonical = json.dumps(value, sort_keys=True, separators=(",", ":"))
  return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def evidence_id(evidence: model.Evidence) -> str:
  """Returns the deterministic content hash that identifies `evidence`.

  All fields except `status`, `evidence_id` and `stage_run_id` take part, so
  adding the same observation twice, even in another stage run, yields the
  same ID.

  Args:
    evidence: The evidence record.

  Raises:
    TypeError: If the payload is not JSON-serializable.
  """
  identifying = {
      field.name: getattr(evidence, field.name)
      for field in dataclasses.fields(evidence)
      if field.name not in _NON_IDENTIFYING_EVIDENCE_FIELDS
  }
  return _sha256_hex(identifying)[:_EVIDENCE_ID_LENGTH]


def invocation_path_id(entry_id: str, steps: Sequence[str]) -> str:
  """Returns the deterministic ID of an invocation path, e.g. `p:1a2b...`.

  Args:
    entry_id: Node ID of the entry point.
    steps: Node IDs on the path, in order; the order changes the ID.

  Raises:
    ValueError: If `entry_id` or a step is empty, None or a bool, or `steps`
      is a single string instead of a sequence of node IDs.
  """
  if isinstance(steps, str):
    raise ValueError(f"steps must be a sequence of node IDs, got {steps!r}")
  entry_text = _component(entry_id, "entry_id")
  step_texts = [_component(step, "step") for step in steps]
  return f"p:{_sha256_hex([entry_text, step_texts])[:_PATH_ID_LENGTH]}"
