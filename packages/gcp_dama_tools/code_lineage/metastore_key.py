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

"""Metastore keys of compute entities, from Spark settings and init scripts.

Resolves the settings of one compute entity (cluster, job cluster, DLT pipeline
or SQL warehouse configuration) to an `ids.metastore_*` key and the setting it
came from (design §5.1). Cluster specs are used as stored; policies are never
merged into them.
"""

from collections.abc import Iterable, Mapping, Sequence
import dataclasses
import enum
import re
import types
from typing import NamedTuple
import urllib.parse

from . import ids

GLUE_ENABLED = "spark.databricks.hive.metastore.glueCatalog.enabled"
GLUE_CATALOG_ID = "spark.hadoop.hive.metastore.glue.catalogid"
AWS_REGION = "spark.hadoop.aws.region"
THRIFT_URIS = "spark.hadoop.hive.metastore.uris"
JDBC_URL = "spark.hadoop.javax.jdo.option.ConnectionURL"
METASTORE_CONF_KEYS = (
    GLUE_ENABLED,
    GLUE_CATALOG_ID,
    AWS_REGION,
    THRIFT_URIS,
    JDBC_URL,
)

# Flags that explain a key or a gap in its sources. `CONFLICTING_SETTINGS` is
# a prefix: one `conflicting_settings:<conf_key>` flag per losing setting.
UNREADABLE_INIT_SCRIPTS = "unreadable_init_scripts"
CONFLICTING_SETTINGS = "conflicting_settings"
GLUE_DEFAULT_CATALOG = "glue_default_catalog"
SECRET_REFERENCE = "secret_reference"
TEMPLATED_VALUE = "templated_value"
UNPARSEABLE_VALUE = "unparseable_value"

_READABLE_LOCATIONS = frozenset({"workspace", "dbfs"})
# Access modes on which Databricks does not run global init scripts.
_NO_GLOBAL_SCRIPT_MODES = frozenset(
    {"USER_ISOLATION", "DATA_SECURITY_MODE_STANDARD"}
)
_SPARK_CONF_LOCATION = "spark_conf"
_DEFAULT_GLUE_CATALOG = "default"
_UNKNOWN_REGION = "unknown"
_THRIFT_DEFAULT_PORT = 9083
_JDBC_DEFAULT_PORTS: Mapping[str, int] = types.MappingProxyType(
    {"mysql": 3306, "mariadb": 3306, "postgresql": 5432}
)
_SQLSERVER_DEFAULT_PORT = 1433
_KEYS_PATTERN = "|".join(map(re.escape, METASTORE_CONF_KEYS))
# One line can hold a setting in four forms; the branches below try them in
# order, and the value groups at the end say which form matched:
#   1. `key value` (spark-defaults), only at the start of a line, so that
#      prose such as `echo "set <key> to x"` is not a setting.
#   2. `key=value` or `"key" = "value"`: an optional quote around the key
#      alone (`key_quote`, closed right after the key), then `=`.
#   3. `--conf "key=value with spaces"`: a quote opened before the key that
#      closes after the value; the value is captured as `spanned`.
#   4. After forms 1 and 2, the value is `"..."` or `'...'` (spaces kept) or a
#      bare token up to the next space.
_SETTING_IN_LINE = re.compile(
    rf"""
    (?:
        # Form 1.
        ^\s*(?P<line_quote>["']?)(?P<line_key>{_KEYS_PATTERN})(?P=line_quote)
        \s+(?!=)
      |
        (?<![\w.])(?P<key_quote>["'])?(?P<key>{_KEYS_PATTERN})
        (?:
            # Form 2: if a quote opened, it must close right here.
            (?(key_quote)(?P=key_quote))\s*=\s*
          | # Form 3: only when a quote opened and did not close after the key.
            (?(key_quote)=(?P<spanned>[^"']+)(?P=key_quote)|(?!))
        )
    )
    # Form 4: skipped when form 3 already captured the value.
    (?(spanned)|
        (?:"(?P<double_quoted>[^"]+)"|'(?P<single_quoted>[^']+)'
          |(?P<bare>[^"'\s]+))
    )
    """,
    re.VERBOSE,
)
_WHOLE_SECRET = re.compile(r"\{\{\s*secrets/([^/{}\s]+)/([^/{}\s]+)\s*\}\}")
_SECRET_MARKER = re.compile(r"\{\{\s*secrets/")
# `{{...}}`, `$VAR` and `${VAR}`. Anywhere in a value, a password included, a
# `$` followed by a letter, `_` or `{` counts as a template; other `$` do not.
_TEMPLATE_MARKER = re.compile(r"\{\{|\$\{?[A-Za-z_]")
# Matched against the whole URL, so that text the pattern does not expect
# (e.g. a password with `/`, several hosts, or `address=(...)`) makes the URL
# unparseable instead of leaking into the key or giving a wrong one.
_JDBC_HOST_DB = re.compile(
    r"jdbc:(mysql|mariadb|postgresql)://(?:[^@/]*@)?([A-Za-z0-9._-]+)"
    r"(?::(\d+))?/([^/?;@]+)(?:[?;].*)?",
    re.IGNORECASE,
)
# Whole URL; a named instance (`host\inst`) is not supported, so unparseable.
_JDBC_SQLSERVER = re.compile(
    r"jdbc:sqlserver://([^;:/\\]+)(?::(\d+))?(;.*)?", re.IGNORECASE
)
_SQLSERVER_DATABASE = re.compile(
    r";\s*(?:databaseName|database)\s*=\s*([^;]+)", re.IGNORECASE
)
_SQLSERVER_PORT = re.compile(r";\s*portNumber\s*=\s*(\d+)", re.IGNORECASE)


class SettingKind(enum.StrEnum):
  """Where a setting came from; a later-declared kind overrides an earlier."""

  GLOBAL_INIT_SCRIPT = "global_init_script"
  PIPELINE_CONFIGURATION = "pipeline_configuration"
  SPARK_CONF = "spark_conf"
  PIPELINE_CLUSTER = "pipeline_cluster"
  INIT_SCRIPT = "init_script"
  WAREHOUSE_CONFIG = "warehouse_config"


_KIND_RANK: Mapping[SettingKind, int] = types.MappingProxyType(
    {kind: rank for rank, kind in enumerate(SettingKind)}
)


class _ScriptEntry(NamedTuple):
  """A script to read settings from; `text` is None if it was not readable."""

  location: str
  text: str | None
  kind: SettingKind


@dataclasses.dataclass(frozen=True)
class Setting:
  """A metastore setting of a compute entity.

  `value` is left out of the repr, as a JDBC URL can hold credentials.

  Attributes:
    conf_key: The Spark conf key, one of `METASTORE_CONF_KEYS`.
    value: The raw value, as written in the source.
    kind: Where the setting came from; decides its precedence.
    location: Where it was read: `spark_conf`, an `InitScriptRef.location` or a
      `GlobalInitScript.location`.
  """

  conf_key: str
  value: str = dataclasses.field(repr=False)
  kind: SettingKind
  location: str


@dataclasses.dataclass(frozen=True)
class InitScriptRef:
  """An `init_scripts` entry of a cluster spec.

  Attributes:
    location_type: The entry's key, e.g. `workspace`, `dbfs`, `s3`, `abfss`,
      `gcs`, `volumes` or `file`; `unknown` for a malformed entry.
    path: The entry's `destination`, or "" if it has none.
    readable: Whether S0 can read the script (workspace and DBFS only).
  """

  location_type: str
  path: str
  readable: bool

  @property
  def location(self) -> str:
    """Returns `<location_type>:<path>`, not repeating a scheme in `path`."""
    prefix = f"{self.location_type}:"
    return f"{prefix}{self.path.removeprefix(prefix)}"


@dataclasses.dataclass(frozen=True)
class GlobalInitScript:
  """A global init script of a workspace.

  `text` is left out of the repr, as a script can hold credentials.

  Attributes:
    script_id: The script ID.
    position: The run order; lower runs first.
    enabled: Whether the script runs on new clusters.
    text: The decoded script, or None if it could not be read.
  """

  script_id: str
  position: int
  enabled: bool
  text: str | None = dataclasses.field(repr=False)

  @property
  def location(self) -> str:
    """Returns `global:<script_id>`."""
    return f"global:{self.script_id}"


@dataclasses.dataclass(frozen=True)
class MetastoreKey:
  """The resolved metastore key of one compute entity.

  Attributes:
    key: The key, from an `ids.metastore_*` builder.
    setting: The setting the key came from; None for `builtin:`.
    flags: Sorted flags (the module's flag constants, and
      `conflicting_settings:<conf_key>`) explaining the key or gaps in its
      sources.
  """

  key: str
  setting: Setting | None
  flags: tuple[str, ...]

  def source_attrs(self, compute: str) -> dict[str, str | list[str] | None]:
    """Returns the `metastore_key_source` attrs for a `compute` kind."""
    setting = self.setting
    return {
        "compute": compute,
        "setting": setting.kind.value if setting else None,
        "conf_key": setting.conf_key if setting else None,
        "location": setting.location if setting else None,
        "flags": list(self.flags),
    }


def init_script_refs(spec: Mapping[str, object]) -> list[InitScriptRef]:
  """Returns a cluster spec's init scripts; malformed entries are unreadable."""
  entries = spec.get("init_scripts")
  if not isinstance(entries, list):
    return []
  refs: list[InitScriptRef] = []
  for entry in entries:
    targets = (
        entry.items()
        if isinstance(entry, Mapping) and entry
        else [("unknown", None)]
    )
    for location_type, target in targets:
      destination = (
          target.get("destination") if isinstance(target, Mapping) else None
      )
      path = destination if isinstance(destination, str) else ""
      readable = bool(path) and location_type in _READABLE_LOCATIONS
      refs.append(InitScriptRef(str(location_type), path, readable))
  return refs


def extract_init_script_settings(
    text: str, location: str, kind: SettingKind
) -> list[Setting]:
  """Returns the metastore settings in a script, skipping `#` comment lines.

  Args:
    text: The script.
    location: Where the script is, e.g. an `InitScriptRef.location`; copied into
      each `Setting.location`.
    kind: The `SettingKind` of every setting found.
  """
  settings: list[Setting] = []
  for line in text.splitlines():
    if not line.lstrip().startswith("#"):
      settings += [
          Setting(_matched_key(match), _matched_value(match), kind, location)
          for match in _SETTING_IN_LINE.finditer(line)
      ]
  return settings


def _matched_key(match: re.Match[str]) -> str:
  """Returns the conf key of a `_SETTING_IN_LINE` match."""
  return match["line_key"] or match["key"]


def _matched_value(match: re.Match[str]) -> str:
  """Returns the value of a `_SETTING_IN_LINE` match, without its quotes."""
  return (
      match["spanned"]
      or match["double_quoted"]
      or match["single_quoted"]
      or match["bare"]
  )


def global_scripts_apply(data_security_mode: object) -> bool:
  """Returns whether global init scripts run in this cluster access mode."""
  return data_security_mode not in _NO_GLOBAL_SCRIPT_MODES


def cluster_settings(
    spec: Mapping[str, object],
    *,
    global_scripts: Sequence[GlobalInitScript],
    script_texts: Mapping[str, str],
) -> tuple[list[Setting], tuple[str, ...]]:
  """Returns the metastore settings of a cluster spec and their flags.

  The settings are, in order: the enabled global scripts by `position`
  (unless the access mode skips them), `spark_conf`, then the cluster's init
  scripts. A missing or unreadable script adds `UNREADABLE_INIT_SCRIPTS`.

  Args:
    spec: A cluster or job cluster spec, as stored.
    global_scripts: The workspace's global init scripts.
    script_texts: The readable cluster scripts, by `InitScriptRef.location`.
  """
  global_entries: list[_ScriptEntry] = []
  if global_scripts_apply(spec.get("data_security_mode")):
    global_entries = [
        _ScriptEntry(
            script.location, script.text, SettingKind.GLOBAL_INIT_SCRIPT
        )
        for script in sorted(global_scripts, key=lambda script: script.position)
        if script.enabled
    ]
  cluster_entries = [
      _ScriptEntry(
          ref.location,
          script_texts.get(ref.location) if ref.readable else None,
          SettingKind.INIT_SCRIPT,
      )
      for ref in init_script_refs(spec)
  ]
  spark_conf = spec.get("spark_conf")
  conf: Mapping[str, object] = (
      spark_conf if isinstance(spark_conf, Mapping) else {}
  )
  conf_settings = [
      Setting(key, str(value), SettingKind.SPARK_CONF, _SPARK_CONF_LOCATION)
      for key, value in conf.items()
      if key in METASTORE_CONF_KEYS
  ]
  settings = (
      _script_settings(global_entries)
      + conf_settings
      + _script_settings(cluster_entries)
  )
  entries = global_entries + cluster_entries
  unread = any(entry.text is None for entry in entries)
  flags = (UNREADABLE_INIT_SCRIPTS,) if unread else ()
  return settings, flags


def _script_settings(entries: Iterable[_ScriptEntry]) -> list[Setting]:
  """Returns the settings of the readable scripts, in order."""
  settings: list[Setting] = []
  for entry in entries:
    if entry.text is not None:
      settings += extract_init_script_settings(
          entry.text, entry.location, entry.kind
      )
  return settings


def resolve(
    workspace_id: int | str,
    settings: Iterable[Setting],
    *,
    serverless: bool = False,
    flags: Iterable[str] = (),
) -> MetastoreKey:
  """Returns the metastore key of a compute entity.

  Per conf key, the setting of the highest `SettingKind` applies; on a tie,
  the later one. Precedence is glue > thrift > jdbc > builtin; each losing
  setting adds a `conflicting_settings:<conf_key>` flag. A JDBC URL that is a
  whole `{{secrets/<scope>/<key>}}` gives `jdbc_secret:`. A partial secret, a
  templated or an unparseable value (including the Glue flag, catalog and
  region) gives `unknown:` with a flag.

  Args:
    workspace_id: The workspace of the compute entity.
    settings: Its settings, in the order they are applied.
    serverless: Whether it is serverless compute, which uses `builtin:`.
    flags: Flags to keep, e.g. from `cluster_settings`.
  """
  flag_set = set(flags)
  effective = _effective_settings(settings)
  candidates = [
      effective.get(key) for key in (GLUE_ENABLED, THRIFT_URIS, JDBC_URL)
  ]
  present = [
      setting
      for setting in candidates
      if setting is not None and _selects_metastore(setting)
  ]
  if serverless or not present:
    builtin = ids.metastore_builtin(workspace_id)
    return MetastoreKey(builtin, None, tuple(sorted(flag_set)))
  winner, *losers = present
  flag_set.update(f"{CONFLICTING_SETTINGS}:{lost.conf_key}" for lost in losers)
  key, key_flag = _key_of(workspace_id, winner, effective)
  if key_flag:
    flag_set.add(key_flag)
  return MetastoreKey(key, winner, tuple(sorted(flag_set)))


def _effective_settings(settings: Iterable[Setting]) -> dict[str, Setting]:
  """Returns per conf key the setting of the highest kind; a tie goes later."""
  winners: dict[str, Setting] = {}
  for setting in settings:
    current = winners.get(setting.conf_key)
    if current is None or _KIND_RANK[setting.kind] >= _KIND_RANK[current.kind]:
      winners[setting.conf_key] = setting
  return winners


def _selects_metastore(setting: Setting) -> bool:
  """Returns whether a glue, thrift or JDBC setting selects its metastore.

  A templated, secret or unparseable Glue flag counts, so that it gives
  `unknown:` with a flag instead of silently falling back to `builtin:`.

  Args:
    setting: The effective setting of `GLUE_ENABLED`, `THRIFT_URIS` or
      `JDBC_URL`.
  """
  value = setting.value.strip()
  if setting.conf_key != GLUE_ENABLED:
    return bool(value)
  return bool(value) and value.lower() != "false"


def _unusable_flag(value: str) -> str | None:
  """Returns the flag of a value holding a secret or template, else None."""
  if _SECRET_MARKER.search(value):
    return SECRET_REFERENCE
  if _TEMPLATE_MARKER.search(value):
    return TEMPLATED_VALUE
  return None


def _key_of(
    workspace_id: int | str, setting: Setting, effective: Mapping[str, Setting]
) -> tuple[str, str | None]:
  """Returns the key that the winning `setting` selects, and a flag if any."""
  value = setting.value.strip()
  secret = _WHOLE_SECRET.fullmatch(value)
  if setting.conf_key == JDBC_URL and secret:
    scope, key = secret.groups()
    return ids.metastore_jdbc_secret(workspace_id, scope, key), None
  is_glue = setting.conf_key == GLUE_ENABLED
  catalog = _value_of(effective, GLUE_CATALOG_ID) if is_glue else ""
  region = _value_of(effective, AWS_REGION) if is_glue else ""
  for part in (value, catalog, region):
    if flag := _unusable_flag(part):
      return ids.metastore_unknown(workspace_id), flag
  if is_glue and value.lower() == "true":
    return _glue_key(catalog, region)
  if setting.conf_key == THRIFT_URIS and (hosts := _thrift_hosts(value)):
    return ids.metastore_thrift(hosts), None
  if setting.conf_key == JDBC_URL and (host_db := _parse_jdbc_url(value)):
    return ids.metastore_jdbc(host_db), None
  return ids.metastore_unknown(workspace_id), UNPARSEABLE_VALUE


def _value_of(effective: Mapping[str, Setting], conf_key: str) -> str:
  """Returns the stripped value of a conf key, or "" if it is not set."""
  setting = effective.get(conf_key)
  return setting.value.strip() if setting else ""


def _glue_key(catalog: str, region: str) -> tuple[str, str | None]:
  """Returns the Glue key, defaulting the catalog (flagged) and region."""
  region_id = region or _UNKNOWN_REGION
  if catalog:
    return ids.metastore_glue(catalog, region_id), None
  return (
      ids.metastore_glue(_DEFAULT_GLUE_CATALOG, region_id),
      GLUE_DEFAULT_CATALOG,
  )


def _parse_jdbc_url(url: str) -> str | None:
  """Returns `host:port/db` of a JDBC URL, or None for an unsupported form."""
  return _parse_host_db_url(url) or _parse_sqlserver_url(url)


def _parse_host_db_url(url: str) -> str | None:
  """Returns `host:port/db` of a mysql, mariadb or postgresql URL, or None."""
  match = _JDBC_HOST_DB.fullmatch(url)
  if not match:
    return None
  scheme, host, port, database = match.groups()
  port = port or str(_JDBC_DEFAULT_PORTS[scheme.lower()])
  return f"{host.lower()}:{port}/{database}"


def _parse_sqlserver_url(url: str) -> str | None:
  """Returns `host:port/db` of a sqlserver URL, or None without a database."""
  match = _JDBC_SQLSERVER.fullmatch(url)
  if not match:
    return None
  host, port, properties = match.groups(default="")
  database_match = _SQLSERVER_DATABASE.search(properties)
  database = database_match.group(1).strip() if database_match else ""
  if not database:
    return None
  if not port:
    port_match = _SQLSERVER_PORT.search(properties)
    port = port_match.group(1) if port_match else str(_SQLSERVER_DEFAULT_PORT)
  return f"{host.lower()}:{port}/{database}"


def _thrift_hosts(uris: str) -> str | None:
  """Returns sorted unique `host:port`s of thrift URIs, or None if malformed."""
  entries: set[str] = set()
  for uri in filter(None, (part.strip() for part in uris.split(","))):
    try:
      parts = urllib.parse.urlsplit(uri)
      port = parts.port or _THRIFT_DEFAULT_PORT
    except ValueError:  # A malformed netloc, or a port outside 0-65535.
      return None
    if parts.scheme.lower() != "thrift" or not parts.hostname:
      return None
    entries.add(f"{parts.hostname}:{port}")
  return ",".join(sorted(entries)) or None
