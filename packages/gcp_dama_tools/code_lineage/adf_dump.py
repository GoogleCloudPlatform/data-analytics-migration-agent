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

"""Reads the assessment's Azure Data Factory (ADF) extractor dump offline.

`read_adf_dump` is the only code that opens the extractor's JSONL files (folder
or zip). Secrets in every string become `SECRET_MARKER` on read. Records are
keyed by their tags, never by `id`, whose case can differ; pipeline activities
are flattened, and runs are reduced to per-pipeline aggregates while streaming.
Customer-data noise is counted and warned as `<file>:<line>` without record
content; a dump that cannot be read raises `Error`, and so does a zip member or
line over a size cap. Symlinks in a dump folder are warned and never followed.
The reader never writes to the store.
"""

import collections
from collections.abc import Callable, Iterable, Iterator, Mapping
import contextlib
import dataclasses
import datetime
import enum
import functools
import io
import itertools
import json
import os
import pathlib
import re
import stat
import types
from typing import IO
import zipfile
import zlib

from . import json_values  # Relative imports for standalone package execution.

# Version 5: S0 also purges S4's code and mount locations, so stores that
# version 4 upgraded lose the S4 rows it kept.
READER_VERSION = "5"
MAX_WARNINGS = 100
# Uncompressed bytes per zip member and in total (not parsed-record memory).
MAX_MEMBER_BYTES = 8 * 1024 * 1024 * 1024
MAX_TOTAL_BYTES = 32 * 1024 * 1024 * 1024
# Characters per JSONL line.
MAX_LINE_CHARS = 64 * 1024 * 1024
# Older Pythons read LZMA and bzip2 members unbounded, so they are refused.
_BOUNDED_ZIP_METHODS = frozenset({zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED})
_SYMLINK_WARNING = "symlink, not followed"
SECRET_MARKER = "[REDACTED_SECRET]"
_MAX_JSON_TEXT_DEPTH = 3  # Nesting levels of JSON text scrubbed decoded.
_ADF_PREFIX = "adf_"
_FACTORY_FIELDS = ("SubscriptionId", "ResourceGroup", "DataFactoryName")
# A key's separator: plain, URL-encoded once or twice, an HTML entity or a JSON
# escape.
_SEPARATORS = ("=", "%3d", "%253d", "&#61;", "\\u003d")
_SEP = f"(?:{'|'.join(map(re.escape, _SEPARATORS))})"
# Lower-cased JSON key endings that name a secret, compared with `-`, `_` and
# `.` dropped (`sqlPassword`, `x-functions-key`, `API_KEY`,
# `fs.s3a.secret.key`); also line needles.
_SECRET_KEY_NAMES = tuple("""
    password passwd pwd passphrase credential credentials secret token apikey
    accesskey secretkey accountkey privatekey authkey encryptionkey signingkey
    functionskey functionkey subscriptionkey serviceprincipalkey authorization
    """.split())
_DROP_KEY_SEPARATORS = str.maketrans("", "", "-_.")
# Lower-cased ABFS Spark conf keys (also after `spark.hadoop.`) whose value is a
# storage key, client secret or SAS token; the account comes after the prefix.
_SECRET_CONF_PREFIXES = (
    "fs.azure.account.key.",
    "fs.azure.account.oauth2.client.secret.",
    "fs.azure.account.oauth2.refresh.token.",
    "fs.azure.account.oauth2.user.password.",
    "fs.azure.sas.",
)
# The `fs.azure.sas.` key (also per account) whose value is a class name.
_SAS_PROVIDER_KEY = "fs.azure.sas.token.provider.type"
# The lower-cased keys through which a secret's value is looked up.
_VALUE_KEYS = ("defaultvalue", "value")
# An ADF expression: one `@{...}` (quote-aware, so `}` in a string literal is
# fine), or a call `@name(...)` followed only by `.name`, `?.name` or `[...]`.
# Anything else after them, or an unclosed `@{`/`@name(`, makes it a literal.
_ADF_EXPRESSION = re.compile(
    r"@(?:\{(?:[^}']++|'[^']*+')*+\}"
    r"|[A-Za-z_]\w*\(.*\)(?:\??\.[A-Za-z_]\w*|\[[^\[\])]*\])*+)\Z",
    re.DOTALL,
)
# A whole Databricks secret reference, as `metastore_key` reads it.
_SECRET_REF = re.compile(r"\{\{\s*secrets/[^/{}\s]+/[^/{}\s]+\s*\}\}")
# A URL query or form parameter: its prefix (`?`, `&`, `;`, encoded once or
# twice or as `\u0026`, or the start of a string, a blank or a quote), then,
# after the name and separator, its value up to `&` (also encoded).
_ENCODED_QUERY_PREFIXES = ("%26", "%3f", "%2526", "%253f", "\\u0026")
_QUERY_PREFIX = (
    r"(?:[?&;]|"
    + "|".join(map(re.escape, _ENCODED_QUERY_PREFIXES))
    + r"""|(?<![^\s"']))"""
)
# Its complement: any other character before a key.
_NOT_QUERY_PREFIX = r"""(?<=.)(?<![?&;\s"'])""" + "".join(
    f"(?<!{re.escape(prefix)})" for prefix in _ENCODED_QUERY_PREFIXES
)
_QUERY_VALUE = r"""(?:\\u002b|(?!%26|%2526)[^&;\s"'\\])+"""
_QUERY_NAMES = ("client_secret", "code", "access_token", "api_key")
# A connection-string secret key and its separator. `Password` also ends
# `ConnectionPassword` and dotted config keys (`spark.jdbc.password=`); a SQL
# column (`ON f.AccountKey = a.AccountKey`) over-redacts, never leaks.
# A bare `client_secret=` after a query prefix is left to the URL/form pattern,
# which stops at `&`; after any other character (`oauth_`, `,`), or spaced or
# quoted (also JSON-escaped), it is matched here.
_CONN_KEY = (
    r"(?:(?:AccountKey|SharedAccessKey|SharedAccessSignature|Password|Passwd"
    rf"|Pwd|AccessKey|{_NOT_QUERY_PREFIX}client_Secret|(?<!client_)Secret)"
    r"[^\S\r\n]*"
    + _SEP
    + r"|client_secret(?:[^\S\r\n]+"
    + _SEP
    + r"|"
    + _SEP
    + r"""(?=[^\S\r\n]|["'{]|\\["']|\\u00(?:22|27)|%(?:2[27]|7b))))"""
)
_CONN_NEEDLES = tuple(
    "accountkey sharedaccess password passwd pwd accesskey secret".split()
)
# After a quote: optionally `;`, then the next key. A backslash before such a
# quote is no escape but ends its value (`Password="a\";AccountKey=...`), so a
# misread escape cannot swallow the next secret. Possessive blanks keep a run of
# blanks after an escaped quote linear.
_THEN_KEY = r"[^\S\r\n]*+(?:;[^\S\r\n]*+)?" + _CONN_KEY
# A quoted value, inner quotes doubled or backslash-escaped: plain (`"`, `'`)
# or in JSON text (`\"`, `\u0022`, `\u0027`; an escaped backslash before
# another or before the quote is one pair). The closing quote is neither half
# of a doubled quote nor followed by a word character, so an escape reading
# cannot close on the opening quote of a later value.
_QUOTED = (
    "(?:"
    + "|".join((
        *(
            rf"{q}(?:{q}{q}|\\(?!{q}{_THEN_KEY})[^\r\n]|\\(?={q}{_THEN_KEY})"
            rf"|[^{q}\\\r\n])+{q}(?!{q})"
            for q in ('"', "'")
        ),
        *(
            rf"\\{q}(?:\\\\(?:\\\\|\\{q}(?!{_THEN_KEY}))"
            rf"|\\\\(?!\\\\|\\{q}(?!{_THEN_KEY}))|\\{q}\\{q}"
            rf"|\\(?!{q})[^\\\"\r\n]|[^\"\\\r\n])+\\{q}(?!\\{q})"
            for q in ('"', "u0022", "u0027")
        ),
    ))
    + r")(?!\w)"
)
# An ODBC braced value (`}}` escaped; `{` and `;` are ordinary characters). It
# ends at a separator before another key (`;`, `&`, space, a quote, `%3B` or a
# `\u0022`/`\u0027`/`\u003b` escape), so an unclosed `{` cannot swallow the next
# secret. Its possessive 1024-character bound (a 128-character password even
# with every character `\u00XX`-escaped) caps what a failed attempt scans, so
# many unclosed `{` on one line still scrub in linear time.
_BRACED = (
    r"\{(?:(?!(?:[;&\s\"']|%3b|\\u00(?:22|27|3b))"
    + _CONN_KEY
    + r")(?:\}\}|[^}\r\n])){1,1024}+\}(?!\})"
)
# A URL-encoded quoted or braced value (`%22`, `%27`, `%7B`) runs to the next
# `&`, space or quote: it over-redacts the rest of the encoded string.
_PCT_QUOTED = r"%(?:2[27]|7b)[^&\s\"']+"
# Else a bare value (also after an unclosed quote) up to `;`, `%3B` or an
# escaped quote. A raw quote inside it is kept in the value unless a JSON string
# closer (`,` `:` `}` `]`) or the end follows, so JSON text with a duplicate key
# stays valid. A quote followed by `, name(` ends an ADF string literal before a
# function-call argument (`@concat('Pwd=', activity('A'))`), so it is no
# opener; only an unclosed value starting with `, name(` is exempt, and any
# other quote the patterns misread over-redacts, never leaks.
_BARE_CHAR = r"""(?:\\\\|\\(?!\\|["']|u00(?:22|27|3b))|(?!%3b)[^;"'\\\r\n])"""
_BARE = (
    r"""(?:\\["']|["'](?![^\S\r\n]*,[^\S\r\n]*[A-Za-z_]\w*\()"""
    r"|\\u00(?:22|27)|\{)?(?!\s)"
    + _BARE_CHAR
    + r"(?:"
    + _BARE_CHAR
    + r"""|["'](?!\s*(?:[,:}\]]|$)))*"""
)
# Secret kind: (lowercase substring prechecks, pattern), applied in this order,
# so a whole `SharedAccessSignature=` value is replaced only once. A pattern's
# groups are the key part it keeps; the rest of the match is the value.
_SECRETS = types.MappingProxyType({
    "connection_string": (
        _CONN_NEEDLES,
        re.compile(
            rf"({_CONN_KEY}[^\S\r\n]*)"
            rf"(?:{_QUOTED}|{_BRACED}|{_PCT_QUOTED}|{_BARE})",
            re.IGNORECASE,
        ),
    ),
    "databricks_token": (
        ("dapi", "dose"),
        # Also after an encoded separator (`%20`, `\u003d`) or escape (`\n`).
        re.compile(
            r"(?:(?<=%[0-9a-f]{2})|(?<=\\u00[0-9a-f]{2})|(?<=\\[nrtbf])"
            r"|(?<![A-Za-z0-9]))"
            r"(?:dapi|dose)[0-9a-f]{32,}(?:-\d+)?(?![A-Za-z0-9])",
            re.IGNORECASE,
        ),
    ),
    "url_signature": (
        tuple(f"sig{sep}" for sep in _SEPARATORS),
        re.compile(rf"({_QUERY_PREFIX}sig{_SEP}){_QUERY_VALUE}", re.IGNORECASE),
    ),
    "client_secret": (
        # Entra client secrets: 3 characters, a digit, then `Q~` (or `Q%7E`).
        ("q~", "q%7e"),
        re.compile(
            r"(?:[A-Za-z0-9_\-.~]|%7[eE]){3}\dQ(?:~|%7[eE])"
            r"(?:[A-Za-z0-9_\-.~]|%7[eE]){31,34}"
        ),
    ),
    "query_secret": (
        tuple(
            name + sep
            for name, sep in itertools.product(_QUERY_NAMES, _SEPARATORS)
        ),
        re.compile(
            rf"({_QUERY_PREFIX}(?:{'|'.join(_QUERY_NAMES)}){_SEP})"
            + _QUERY_VALUE,
            re.IGNORECASE,
        ),
    ),
    # The password of URL userinfo, up to the authority's last `@` (the user may
    # hold `@`, as in `user@server`). Neither part holds `;`, so a JDBC
    # `host:port;user=name@server` is no userinfo.
    "url_userinfo": (
        ("://",),
        re.compile(r"""(://[^\s/?#:;"'\\]*:)[^\s/?#;"'\\]+(?=@)"""),
    ),
    # A whole `Bearer` token or `Basic` base64 credential with a digit (or `+`,
    # `=` in base64), so names and paths such as `Basic Copy_Orders`,
    # `Bearer Token_Refresh` or `Basic Validation/01_ingest` keep their text. A
    # `Bearer` token whose start an earlier pattern replaced loses its tail.
    "authorization": (
        ("bearer", "basic"),
        re.compile(
            r"(\b(?i:bearer)[^\S\r\n]+)"
            rf"(?:{re.escape(SECRET_MARKER)}[A-Za-z0-9\-._~+]+=*"
            r"|(?=[A-Za-z0-9\-._~+]*\d)[A-Za-z0-9\-._~+]{8,}=*)"
            r"(?![A-Za-z0-9\-._~+/=])"
            r"|(\b(?i:basic)[^\S\r\n]+)"
            r"(?=[A-Za-z0-9+/]*[0-9+=])[A-Za-z0-9+/]{8,}={0,2}"
            r"(?![A-Za-z0-9\-._~+/=])"
        ),
    ),
})
_SECRET_NEEDLES = tuple(
    itertools.chain.from_iterable(needles for needles, _ in _SECRETS.values())
)
# Lower-cased text that makes a line worth scrubbing: a pattern's needle, a JSON
# escape (`\u`, or `\/` hiding `://` at any escaping depth), a `SecureString` or
# an ABFS conf key.
_PRECHECK_NEEDLES = (
    "\\u",
    "\\/",
    "securestring",
    *_SECRET_CONF_PREFIXES,
    *_SECRET_NEEDLES,
)
# Variable parts of a parameter value, masked when parameter sets are compared.
_MASKS = (
    (
        "<guid>",
        re.compile(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"),
    ),
    (
        "<date>",
        re.compile(
            r"""
            \d{4}-\d{2}-\d{2}  # Date,
            (?:[T\ ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?  # then time and fraction,
            (?:Z|[+-]\d{2}:?\d{2})?)?  # then offset.
            """,
            re.VERBOSE,
        ),
    ),
    ("<num>", re.compile(r"\d{6,}")),
)
# Nested activity lists of `IfCondition`, `ForEach`/`Until`, then `Switch`,
# whose `cases` come between `activities` and `defaultActivities`.
_BRANCHES = ("ifTrueActivities", "ifFalseActivities", "activities")
_DEFAULT_BRANCH = "defaultActivities"


class Error(ValueError):
  """The ADF dump is missing, unreadable or ambiguous."""


class Kind(enum.StrEnum):
  """A file kind of the ADF dump, named like its file without `adf_`."""

  FACTORIES = "factories"
  LINKED_SERVICES = "linked_services"
  PIPELINES = "pipelines"
  DATASETS = "datasets"
  TRIGGERS = "triggers"
  INTEGRATION_RUNTIMES = "integration_runtimes"
  DATAFLOWS = "dataflows"
  PIPELINE_RUNS = "pipeline_runs"


_DEFINITION_KINDS = tuple(kind for kind in Kind if kind != Kind.PIPELINE_RUNS)
_FILE_PATTERN = re.compile(
    rf"(?:{_ADF_PREFIX})?(?P<kind>{'|'.join(Kind)})"
    r"(?:_(?P<part>\d{3,}))?\.jsonl"
)
# The field holding a record's object name, when it is not `name`.
_NAME_FIELDS = types.MappingProxyType({
    Kind.FACTORIES: "DataFactoryName",
    Kind.PIPELINE_RUNS: "pipelineName",
})


@dataclasses.dataclass(frozen=True, order=True, slots=True)
class FactoryKey:
  """A data factory, by its tags in the case the definitions use."""

  subscription_id: str
  resource_group: str
  factory: str


@dataclasses.dataclass(frozen=True, order=True, slots=True)
class ObjectKey:
  """An object of a data factory; a factory's own name is its factory name."""

  factory: FactoryKey
  name: str


@dataclasses.dataclass(frozen=True, slots=True)
class Definition:
  """A definition record as read, with `id`, `type`, `properties` and extras."""

  key: ObjectKey
  record: Mapping[str, object]


@dataclasses.dataclass(frozen=True, slots=True)
class Activity:
  """A pipeline activity at any nesting level.

  Attributes:
    pipeline: The pipeline that holds the activity.
    name: The activity's name; None if the record has none.
    type: The activity's type, e.g. `DatabricksNotebook`; None if it has none.
    parent: The name of the enclosing control activity; None at the top level.
    branch: Where in `parent` the activity sits: `ifTrueActivities`,
      `ifFalseActivities`, `activities`, `case:<value>` (`case` when missing) or
      `defaultActivities`; None at the top level.
    depth: The nesting level, 0 at the top level.
    definition: The activity record as read, nested activities included.
  """

  pipeline: ObjectKey
  name: str | None
  type: str | None
  parent: str | None
  branch: str | None
  depth: int
  definition: Mapping[str, object]


@dataclasses.dataclass(frozen=True, slots=True)
class ParameterSet:
  """Runs of a pipeline whose parameters are equal once masked.

  Attributes:
    masked: The parameters with dates, GUIDs and long numbers masked.
    run_count: The runs with these masked parameters.
    example: The parameters of the latest of these runs by `runStart`, as read.
    example_run_start: The `runStart` of `example`; None if no run of the set
      has a readable `runStart`.
  """

  masked: Mapping[str, str]
  run_count: int
  example: Mapping[str, str]
  example_run_start: datetime.datetime | None


@dataclasses.dataclass(frozen=True, slots=True)
class PipelineRuns:
  """The runs of one pipeline, reduced.

  Attributes:
    run_count: Total matched runs of the pipeline.
    first_run_start: Earliest readable `runStart` among the pipeline's runs;
      None if no run has a readable `runStart`.
    last_run_start: Latest readable `runStart` among the pipeline's runs; None
      if no run has a readable `runStart`.
    parameter_sets: Distinct masked parameter sets, most frequent first (then by
      masked form).
  """

  run_count: int
  first_run_start: datetime.datetime | None
  last_run_start: datetime.datetime | None
  parameter_sets: tuple[ParameterSet, ...]


@dataclasses.dataclass
class AdfDumpReport:
  """What `read_adf_dump` read; written as JSON.

  Attributes:
    files: The files read per kind, the base file first, then numbered parts.
    records: The definitions kept per kind.
    bad_lines: Lines that are not JSON, per file.
    skipped_records: Records without their key fields, per kind.
    duplicate_keys: Records whose key an earlier record of the kind has (the
      first one is kept), per kind.
    secrets_replaced: Secrets replaced by `SECRET_MARKER`, per secret kind.
    secrets_by_record_kind: `secrets_replaced` per record kind.
    runs_total: Runs with their key fields.
    runs_matched: Runs of a pipeline that the dump defines.
    runs_unmatched: Runs of a pipeline that the dump does not define.
    unmatched_pipelines: The undefined pipelines that have runs.
    parameter_sets: Distinct masked parameter sets, summed over pipelines.
    bad_timestamps: Matched runs without a readable `runStart`.
    warnings: Missing files and skipped lines, as `<file>:<line>: <problem>`,
      capped at `MAX_WARNINGS`.
    warnings_omitted: Warnings dropped after `warnings` reached `MAX_WARNINGS`.
  """

  files: dict[str, list[str]] = dataclasses.field(default_factory=dict)
  records: dict[str, int] = dataclasses.field(default_factory=dict)
  bad_lines: collections.Counter[str] = dataclasses.field(
      default_factory=collections.Counter
  )
  skipped_records: collections.Counter[str] = dataclasses.field(
      default_factory=collections.Counter
  )
  duplicate_keys: collections.Counter[str] = dataclasses.field(
      default_factory=collections.Counter
  )
  secrets_replaced: collections.Counter[str] = dataclasses.field(
      default_factory=collections.Counter
  )
  secrets_by_record_kind: dict[str, collections.Counter[str]] = (
      dataclasses.field(default_factory=dict)
  )
  runs_total: int = 0
  runs_matched: int = 0
  runs_unmatched: int = 0
  unmatched_pipelines: int = 0
  parameter_sets: int = 0
  bad_timestamps: int = 0
  warnings: list[str] = dataclasses.field(default_factory=list)
  warnings_omitted: int = 0

  def warn(self, message: str) -> None:
    """Records `message`, capping `warnings` at `MAX_WARNINGS`."""
    if len(self.warnings) < MAX_WARNINGS:
      self.warnings.append(message)
    else:
      self.warnings_omitted += 1

  def to_json(self) -> str:
    """Returns the report as deterministic JSON, with sorted keys."""
    report = {"reader_version": READER_VERSION, **vars(self)}
    return json.dumps(report, indent=2, sort_keys=True) + "\n"


@dataclasses.dataclass(frozen=True, slots=True)
class AdfDump:
  """The definitions, activities, runs and report of an ADF dump.

  Each definition kind is a mapping in key order; `activities` holds the
  flattened activities of each pipeline, depth first. `runs` holds the reduced
  runs of each defined pipeline that has runs; `unmatched_runs` counts the runs
  of each pipeline key that the dump does not define.
  """

  factories: Mapping[ObjectKey, Definition]
  linked_services: Mapping[ObjectKey, Definition]
  pipelines: Mapping[ObjectKey, Definition]
  datasets: Mapping[ObjectKey, Definition]
  triggers: Mapping[ObjectKey, Definition]
  integration_runtimes: Mapping[ObjectKey, Definition]
  dataflows: Mapping[ObjectKey, Definition]
  activities: Mapping[ObjectKey, tuple[Activity, ...]]
  runs: Mapping[ObjectKey, PipelineRuns]
  unmatched_runs: Mapping[ObjectKey, int]
  report: AdfDumpReport


def read_adf_dump(path: str | os.PathLike[str]) -> AdfDump:
  """Reads an ADF extractor dump with no network call.

  Files are `[adf_]<kind>[_<part>].jsonl`; other files are ignored. Every
  record has its secrets replaced before it is keyed. Runs are joined to their
  pipeline on the tagged keys and `pipelineName`, and only aggregates are kept.

  Args:
    path: A folder with the dump's files, or the extractor's zip with them at
      its root or under its one top-level folder.

  Returns:
    The definitions, keyed and flattened, the reduced runs and the report.

  Raises:
    Error: If `path` is missing or neither a folder nor a zip, has no dump
      file, a kind has files under both namings, a file cannot be read, or a
      zip member or line is over `MAX_MEMBER_BYTES`, `MAX_TOTAL_BYTES` or
      `MAX_LINE_CHARS`.
  """
  root = pathlib.Path(path)
  report = AdfDumpReport()
  keyed = _KeyedRecords(report)
  with _dump_files(root, report) as files:
    _group_files_by_kind(files, root, report)
    # Key the records, runs last so that every pipeline is known.
    for kind in (*_DEFINITION_KINDS, Kind.PIPELINE_RUNS):
      records = itertools.chain.from_iterable(
          _jsonl_records(files[name], name, kind, root, report)
          for name in report.files.get(kind, [])
      )
      for name, line_no, record in records:
        keyed.add(kind, name, line_no, record)
  # Summarize the report.
  definitions, unmatched = keyed.definitions, keyed.unmatched
  runs = {key: tally.result() for key, tally in sorted(keyed.tallies.items())}
  report.records = {kind: len(definitions[kind]) for kind in _DEFINITION_KINDS}
  for counts in report.secrets_by_record_kind.values():
    report.secrets_replaced.update(counts)
  report.runs_matched = sum(r.run_count for r in runs.values())
  report.runs_unmatched = unmatched.total()
  report.runs_total = report.runs_matched + report.runs_unmatched
  report.unmatched_pipelines = len(unmatched)
  report.parameter_sets = sum(len(r.parameter_sets) for r in runs.values())
  by_kind = {
      kind: types.MappingProxyType(dict(sorted(definitions[kind].items())))
      for kind in _DEFINITION_KINDS
  }
  activities: dict[ObjectKey, tuple[Activity, ...]] = {}
  for key, pipeline in by_kind[Kind.PIPELINES].items():
    properties = json_values.as_mapping(pipeline.record.get("properties"))
    activities[key] = tuple(_flatten(key, properties.get("activities")))
  return AdfDump(
      factories=by_kind[Kind.FACTORIES],
      linked_services=by_kind[Kind.LINKED_SERVICES],
      pipelines=by_kind[Kind.PIPELINES],
      datasets=by_kind[Kind.DATASETS],
      triggers=by_kind[Kind.TRIGGERS],
      integration_runtimes=by_kind[Kind.INTEGRATION_RUNTIMES],
      dataflows=by_kind[Kind.DATAFLOWS],
      activities=types.MappingProxyType(activities),
      runs=types.MappingProxyType(runs),
      unmatched_runs=types.MappingProxyType(dict(sorted(unmatched.items()))),
      report=report,
  )


def _group_files_by_kind(
    names: Iterable[str], root: pathlib.Path, report: AdfDumpReport
) -> None:
  """Sets `report.files`: each kind's base file first, then parts by number."""
  parts: collections.defaultdict[Kind, list[tuple[int, str]]] = (
      collections.defaultdict(list)
  )
  for name in names:
    if match := _FILE_PATTERN.fullmatch(name):
      part = int(match["part"]) if match["part"] else -1
      parts[Kind(match["kind"])].append((part, name))
  for kind in Kind:
    kind_names = [name for _, name in sorted(parts[kind])]
    if len({name.startswith(_ADF_PREFIX) for name in kind_names}) > 1:
      raise Error(
          f"ADF dump {root} has {kind} files under both namings:"
          f" {', '.join(kind_names)}"
      )
    if kind_names:
      report.files[kind] = kind_names
    else:
      report.warn(f"no {kind} file")
  if not report.files:
    links = sum(w.endswith(_SYMLINK_WARNING) for w in report.warnings)
    hint = f" ({links} symlink(s) not followed)" if links else ""
    raise Error(f"ADF dump {root} has no [adf_]<kind>.jsonl file{hint}")


def scrub_secrets(value: object) -> tuple[object, collections.Counter[str]]:
  """Replaces the secret part of every string in `value` with `SECRET_MARKER`.

  Replaced are the values of connection-string secrets (`AccountKey=`,
  `AccessKey=`, `SharedAccessKey=`, `SharedAccessSignature=`, `Password=`,
  `Passwd=`, `Pwd=`, `ClientSecret=` and other `Secret=`), Databricks
  `dapi`/`dose` tokens, the `sig=`, `client_secret=`, `code=`, `access_token=`
  and `api_key=` values of a URL or form, Entra client secrets, the password of
  URL userinfo and `Bearer`/`Basic` credentials; the rest of each string is
  kept. Then a literal string is replaced whole when it is secret by its key: a
  secret-named key (`sqlPassword`, `x-functions-key`, an ABFS
  `fs.azure.account.key.<account>` conf key), the `value` or `defaultValue` of
  one or of a `SecureString` object, or an item of a list under one. Kept are
  empty strings, the marker, ADF expressions (not as an opaque `SecureString`
  value) and whole `{{secrets/...}}` refs. A string that is itself JSON text (an
  object or array, such as an Object run parameter) is scrubbed as its decoded
  value and, only if that replaced a secret, re-encoded, so redaction cannot
  break its syntax; other strings, and JSON text with a duplicate key (which
  decoding would drop), go through the patterns.

  Args:
    value: A JSON value: a string, or a mapping or list that may hold strings.

  Returns:
    The value with its secrets replaced, and the replacements per secret kind.
  """
  counts: collections.Counter[str] = collections.Counter()
  return _scrub(value, 0, counts), counts


def _scrub(
    item: object,
    depth: int,
    counts: collections.Counter[str],
    under_secret_key: bool = False,
    opaque: bool = False,
) -> object:
  """Scrubs every string of a JSON value, adding the replacements to `counts`."""
  if isinstance(item, str):
    return _scrub_text(item, depth, counts, under_secret_key, opaque)
  if isinstance(item, Mapping):
    # A `SecureString` object holds an opaque secret value under any key name:
    # never JSON text or an expression, unlike a `dbCredentials` object.
    secure = _is_secure_string(item)
    return {
        _scrub(key, depth, counts): _scrub(
            child,
            depth,
            counts,
            _is_secret_key(key, under_secret_key or secure),
            secure and _is_value_key(key),
        )
        for key, child in item.items()
    }
  if isinstance(item, list):
    return [
        _scrub(child, depth, counts, under_secret_key, opaque) for child in item
    ]
  return item


def _is_secure_string(item: Mapping[object, object]) -> bool:
  """Whether a JSON object is typed `SecureString` (in any case)."""
  kind = item.get("type") or item.get("Type")
  return isinstance(kind, str) and kind.lower() == "securestring"


def _is_value_key(key: object) -> bool:
  """Whether `key` is `value` or `defaultValue`, in any case."""
  return isinstance(key, str) and key.lower() in _VALUE_KEYS


def _is_secret_key(key: object, holds_secret: bool) -> bool:
  """Whether `key` names a secret or, in a secret's object, holds its value."""
  if not isinstance(key, str):
    return False
  if holds_secret and _is_value_key(key):
    return True
  lowered = key.lower()
  conf = lowered.removeprefix("spark.hadoop.")
  if conf.startswith(_SECRET_CONF_PREFIXES) and not conf.startswith(
      _SAS_PROVIDER_KEY
  ):
    return True
  return lowered.translate(_DROP_KEY_SEPARATORS).endswith(_SECRET_KEY_NAMES)


def _should_replace_whole(text: str, opaque: bool) -> bool:
  """False for empty text, the marker, refs and (unless opaque) expressions."""
  return (
      bool(text)
      and text != SECRET_MARKER
      and not _SECRET_REF.fullmatch(text)
      and (opaque or not _ADF_EXPRESSION.match(text))
  )


def _may_hold_secret(lowered: str) -> bool:
  """Whether lower-cased text has a needle or a secret key name."""
  if any(needle in lowered for needle in _PRECHECK_NEEDLES):
    return True
  squashed = lowered.translate(_DROP_KEY_SEPARATORS)
  return any(name in squashed for name in _SECRET_KEY_NAMES)


def _scrub_text(
    text: str,
    depth: int,
    counts: collections.Counter[str],
    under_secret_key: bool = False,
    opaque: bool = False,
) -> str:
  """Scrubs lossless JSON text as its decoded value, other text by pattern."""
  lowered = text.lower()
  if (
      depth < _MAX_JSON_TEXT_DEPTH
      and not opaque
      and text.lstrip().startswith(("{", "["))
      and (under_secret_key or _may_hold_secret(lowered))
  ):
    found: collections.Counter[str] = collections.Counter()
    try:
      decoded = _scrub(
          json.loads(text, object_pairs_hook=_unique_keys),
          depth + 1,
          found,
          under_secret_key,
      )
    except (ValueError, RecursionError):  # Not lossless JSON text, too deep.
      pass
    else:
      counts.update(found)
      # Re-encoded only when a secret was replaced, else kept exactly.
      return json.dumps(decoded, ensure_ascii=False) if found else text
  for secret_kind, (needles, pattern) in _SECRETS.items():
    if not any(needle in lowered for needle in needles):
      continue
    redaction = _Redaction()
    text = pattern.sub(redaction, text)
    if redaction.count:
      counts[secret_kind] += redaction.count
  # Under a secret's key, a literal the patterns left is replaced whole.
  if under_secret_key and _should_replace_whole(text, opaque):
    counts["secret_key"] += 1
    return SECRET_MARKER
  return text


@dataclasses.dataclass
class _Redaction:
  """A `re.sub` callback that replaces and counts values not yet the marker."""

  count: int = 0

  def __call__(self, match: re.Match[str]) -> str:
    """Keeps the match's key part (its groups) and replaces its value."""
    key = "".join(group for group in match.groups() if group)
    if match[0][len(key) :] == SECRET_MARKER:  # Replaced by an earlier pattern.
      return match[0]
    self.count += 1
    return key + SECRET_MARKER


def _unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
  """Builds a decoded JSON object; raises ValueError on a duplicate key."""
  decoded = dict(pairs)
  if len(decoded) != len(pairs):  # Decoding would drop a value unscrubbed.
    raise ValueError("duplicate key in JSON text")
  return decoded


def mask_value(value: str) -> str:
  """Masks the GUIDs, ISO dates and timestamps, and 6+ digit runs of `value`."""
  for marker, pattern in _MASKS:
    value = pattern.sub(marker, value)
  return value


@dataclasses.dataclass(slots=True)
class _SetTally:
  """The runs of one masked parameter set while they stream."""

  run_count: int
  example: dict[str, str]
  example_run_start: datetime.datetime | None


@dataclasses.dataclass
class _RunTally:
  """The runs of one pipeline, aggregated while they stream."""

  run_count: int = 0
  first: datetime.datetime | None = None
  last: datetime.datetime | None = None
  sets: dict[tuple[tuple[str, str], ...], _SetTally] = dataclasses.field(
      default_factory=dict
  )

  def add(self, start: datetime.datetime | None, parameters: object) -> None:
    """Counts a run that started at `start` (None if unknown)."""
    self.run_count += 1
    if start is not None:
      self.first = start if self.first is None else min(self.first, start)
      self.last = start if self.last is None else max(self.last, start)
    # Object and array parameters arrive as JSON strings; others are encoded.
    example = {
        name: (
            value
            if isinstance(value, str)
            else json.dumps(value, sort_keys=True)
        )
        for name, value in json_values.as_mapping(parameters).items()
    }
    form = tuple(sorted((k, mask_value(v)) for k, v in example.items()))
    entry = self.sets.get(form)
    if entry is None:
      self.sets[form] = _SetTally(1, example, start)
      return
    entry.run_count += 1
    latest = entry.example_run_start
    if start is not None and (latest is None or start > latest):
      entry.example, entry.example_run_start = example, start

  def result(self) -> PipelineRuns:
    """Returns the runs, their parameter sets most frequent first."""
    sets = sorted(self.sets.items(), key=lambda s: (-s[1].run_count, s[0]))
    return PipelineRuns(
        self.run_count,
        self.first,
        self.last,
        tuple(
            ParameterSet(
                dict(form), e.run_count, e.example, e.example_run_start
            )
            for form, e in sets
        ),
    )


@dataclasses.dataclass
class _KeyedRecords:
  """The records of a dump keyed so far; the first definition of a key wins."""

  report: AdfDumpReport
  definitions: dict[Kind, dict[ObjectKey, Definition]] = dataclasses.field(
      default_factory=lambda: {kind: {} for kind in _DEFINITION_KINDS}
  )
  tallies: collections.defaultdict[ObjectKey, _RunTally] = dataclasses.field(
      default_factory=lambda: collections.defaultdict(_RunTally)
  )
  unmatched: collections.Counter[ObjectKey] = dataclasses.field(
      default_factory=collections.Counter
  )

  def add(
      self, kind: Kind, name: str, line_no: int, record: Mapping[str, object]
  ) -> None:
    """Keys `record` from line `line_no` of file `name`, or counts why not."""
    fields = (*_FACTORY_FIELDS, _NAME_FIELDS.get(kind, "name"))
    subscription, group, factory, object_name = (
        json_values.as_text(record.get(field)) for field in fields
    )
    if not (subscription and group and factory and object_name):
      self.report.skipped_records[kind] += 1
      self.report.warn(f"{name}:{line_no}: missing key fields")
      return
    key = ObjectKey(FactoryKey(subscription, group, factory), object_name)
    if kind == Kind.PIPELINE_RUNS:
      self._add_run(key, name, line_no, record)
    elif key in self.definitions[kind]:
      self.report.duplicate_keys[kind] += 1
      self.report.warn(f"{name}:{line_no}: duplicate {kind} key")
    else:
      self.definitions[kind][key] = Definition(key, record)

  def _add_run(
      self,
      key: ObjectKey,
      name: str,
      line_no: int,
      record: Mapping[str, object],
  ) -> None:
    """Tallies run `record` under its pipeline, or counts it unmatched."""
    if key not in self.definitions[Kind.PIPELINES]:
      self.unmatched[key] += 1
      return
    try:
      start = datetime.datetime.fromisoformat(str(record.get("runStart")))
    except ValueError:
      start = None
    if start is None or start.tzinfo is None:  # Naive cannot be ordered.
      start = None
      self.report.bad_timestamps += 1
      self.report.warn(f"{name}:{line_no}: unreadable runStart")
    self.tallies[key].add(start, record.get("parameters"))


@dataclasses.dataclass
class _ZipMembers:
  """Opens the members of a dump zip within the uncompressed-size caps."""

  archive: zipfile.ZipFile
  root: pathlib.Path
  total: int = 0

  def open(self, name: str, info: zipfile.ZipInfo) -> IO[bytes]:
    """Opens member `name`; raises `Error` if it passes a size cap."""
    if info.compress_type not in _BOUNDED_ZIP_METHODS:
      raise Error(
          f"ADF dump {self.root}: {name} uses zip compression method"
          f" {info.compress_type}; only stored and deflate are read"
      )
    size = info.file_size
    if size > MAX_MEMBER_BYTES:
      raise Error(
          f"ADF dump {self.root}: {name} is {size:,} bytes uncompressed, over"
          f" MAX_MEMBER_BYTES ({MAX_MEMBER_BYTES:,})"
      )
    self.total += size
    if self.total > MAX_TOTAL_BYTES:
      raise Error(
          f"ADF dump {self.root}: reading {name} passes MAX_TOTAL_BYTES"
          f" ({MAX_TOTAL_BYTES:,}) uncompressed"
      )
    # zipfile never reads a member past its recorded `file_size`.
    return self.archive.open(info)


def _folder_openers(
    root: pathlib.Path, report: AdfDumpReport
) -> dict[str, Callable[[], IO[bytes]]]:
  """Returns an opener per regular file of dump folder `root`, by name."""
  openers: dict[str, Callable[[], IO[bytes]]] = {}
  try:
    for entry in sorted(root.iterdir()):
      if entry.is_symlink():  # Never followed: it may point outside the dump.
        report.warn(f"{entry.name}: {_SYMLINK_WARNING}")
      elif entry.is_file():
        openers[entry.name] = functools.partial(entry.open, "rb")
  except OSError as e:
    raise Error(f"Cannot read ADF dump {root}: {e}") from e
  return openers


@contextlib.contextmanager
def _dump_files(
    root: pathlib.Path, report: AdfDumpReport
) -> Iterator[Mapping[str, Callable[[], IO[bytes]]]]:
  """Yields an opener per file of the dump folder or zip, by base name.

  A symlink in a dump folder is warned in `report` and skipped; a zip member
  opener raises `Error` past `MAX_MEMBER_BYTES` or `MAX_TOTAL_BYTES`.
  """
  try:
    is_dir = stat.S_ISDIR(root.stat().st_mode)
  except FileNotFoundError as e:
    raise Error(f"ADF dump not found: {root}") from e
  except OSError as e:
    raise Error(f"Cannot read ADF dump {root}: {e}") from e
  if is_dir:
    yield _folder_openers(root, report)
    return
  try:
    archive = zipfile.ZipFile(root)
  except zipfile.BadZipFile as e:
    raise Error(f"ADF dump {root} is not a folder or a zip: {e}") from e
  except OSError as e:
    raise Error(f"Cannot read ADF dump {root}: {e}") from e
  with archive:
    members: list[tuple[str, zipfile.ZipInfo]] = []
    for info in archive.infolist():
      normalized = info.filename.replace("\\", "/")
      while normalized.startswith(("/", "./")):
        normalized = normalized.removeprefix("./").lstrip("/")
      if not normalized or normalized.endswith("/"):
        continue
      members.append((normalized, info))
    flat = [name for name, _ in members if "/" not in name]
    folders = {name.partition("/")[0] for name, _ in members if "/" in name}
    folders.discard("__MACOSX")  # Resource forks of a zip made on macOS.
    prefix = ""
    if len(folders) == 1 and not any(map(_FILE_PATTERN.fullmatch, flat)):
      prefix = f"{folders.pop()}/"
    capped = _ZipMembers(archive, root)
    openers: dict[str, Callable[[], IO[bytes]]] = {}
    for name, info in members:
      base = name.removeprefix(prefix)
      if name.startswith(prefix) and "/" not in base:
        openers[base] = functools.partial(capped.open, base, info)
    yield openers


def _jsonl_records(
    open_file: Callable[[], IO[bytes]],
    name: str,
    kind: Kind,
    root: pathlib.Path,
    report: AdfDumpReport,
) -> Iterator[tuple[str, int, Mapping[str, object]]]:
  """Yields `(name, line number, scrubbed record)` per JSON line of `kind`."""
  try:
    with io.TextIOWrapper(open_file(), encoding="utf-8") as text:
      # Reads one character past the cap, so a longer line is caught.
      lines = iter(functools.partial(text.readline, MAX_LINE_CHARS + 1), "")
      yield from _scrubbed_lines(lines, name, kind, root, report)
  except (
      OSError,
      EOFError,
      RuntimeError,
      UnicodeDecodeError,
      zipfile.BadZipFile,
      zlib.error,
  ) as e:  # Corrupt, encrypted or unsupported zip members raise these.
    raise Error(f"Cannot read {name} of ADF dump {root}: {e}") from e


def _scrubbed_lines(
    lines: Iterable[str],
    name: str,
    kind: Kind,
    root: pathlib.Path,
    report: AdfDumpReport,
) -> Iterator[tuple[str, int, Mapping[str, object]]]:
  """Yields the scrubbed JSON lines of file `name`; counts the other lines."""
  for line_no, line in enumerate(lines, start=1):
    if len(line.removesuffix("\n")) > MAX_LINE_CHARS:
      raise Error(
          f"ADF dump {root}: {name}:{line_no}: line longer than"
          f" MAX_LINE_CHARS ({MAX_LINE_CHARS:,})"
      )
    if not line.strip():
      continue
    try:
      value = json.loads(line)
    except json.JSONDecodeError:
      report.bad_lines[name] += 1
      report.warn(f"{name}:{line_no}: not JSON")
      continue
    # A secret needs a needle or a secret key name in the line, or a JSON
    # escape (`\u`, `\/`) that hides one.
    if _may_hold_secret(line.lower()):
      value, counts = scrub_secrets(value)
      if counts:
        report.secrets_by_record_kind.setdefault(
            kind, collections.Counter()
        ).update(counts)
    yield name, line_no, json_values.as_mapping(value)


def _flatten(
    pipeline: ObjectKey,
    activities: object,
    parent: str | None = None,
    branch: str | None = None,
    depth: int = 0,
) -> Iterator[Activity]:
  """Yields `activities` and the activities nested in them, depth first."""
  for value in json_values.as_list(activities):
    activity = json_values.as_mapping(value)
    name = json_values.as_text(activity.get("name"))
    yield Activity(
        pipeline=pipeline,
        name=name,
        type=json_values.as_text(activity.get("type")),
        parent=parent,
        branch=branch,
        depth=depth,
        definition=activity,
    )
    nested = json_values.as_mapping(activity.get("typeProperties"))
    cases = map(
        json_values.as_mapping, json_values.as_list(nested.get("cases"))
    )
    branches = [
        *((key, nested.get(key)) for key in _BRANCHES),
        *(
            (
                (
                    f"case:{raw}"
                    if isinstance(raw := case.get("value"), str)
                    else "case"
                ),
                case.get("activities"),
            )
            for case in cases
        ),
        (_DEFAULT_BRANCH, nested.get(_DEFAULT_BRANCH)),
    ]
    for label, children in branches:
      yield from _flatten(pipeline, children, name, label, depth + 1)
