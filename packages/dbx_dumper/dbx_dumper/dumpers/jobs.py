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

"""The `jobs` stage: dumps job definitions and their table lineage.

Ported from `dump_jobs.py`, with one correctness fix: the original issued a raw
`GET /api/2.1/jobs/list` and read `jobs` from the first page only. Against a
real workspace of 51 jobs that silently captured roughly the first 20. The port
uses the SDK's paginating iterator.
"""

from __future__ import annotations

import collections
from collections.abc import Mapping, Sequence
import concurrent.futures
import dataclasses
import enum
import json
import pathlib
import re
import time
from typing import Any, ClassVar

from .. import concurrency
from .. import console as console_lib
from .. import ephemeral as ephemeral_lib
from .. import errors
from .. import layout as layout_lib
from .. import lineage as lineage_lib
from .. import models
from .. import ports
from .. import selection
from .. import version
from .. import warehouses as warehouses_lib
from . import base

# A Databricks secret reference, matched in full so that it cannot shield
# plaintext written after it.
_SECRET_REFERENCE = r"\{\{secrets/[^{}/\s]+/[^{}\s]+\}\}"
_SECRET_REFERENCE_PATTERN = re.compile(_SECRET_REFERENCE)

# Keys are normalized (camelCase split, non-alphanumerics collapsed to "_")
# before matching, and the match is anchored to the end of the key. Anchoring
# matters: an unanchored substring search redacts benign keys such as
# `max_tokens`, `tokenizer_path` or `access_token_count`.
_SENSITIVE_KEY_SUFFIX_PATTERN = re.compile(
    r"(?:^|_)(?:"
    r"password|passwd|pwd|passphrase|credential|credentials|"
    r"secret|token|apikey|accesskey|secretkey|accountkey|privatekey|"
    r"sharedaccesskey|"
    r"(?:private|secret|access|account|api|auth|encryption|signing)_key"
    r")$"
)
# Hadoop's Azure settings put the storage account after the sensitive part
# (`fs.azure.account.key.<account>.dfs.core.windows.net`), and a cluster's
# `spark_conf` prefixes them with `spark.hadoop.`, so they need a rule of
# their own. `fs.azure.sas.token.provider.type` (global or account-scoped) names
# a class, not a token.
_SENSITIVE_AZURE_KEY_PATTERN = re.compile(
    r"^(?:spark_hadoop_)?fs_azure_(?:"
    r"account_key|account_oauth2_client_secret|account_oauth2_refresh_token|"
    r"account_oauth2_user_password|encryption_encoded_client_provided_key|"
    r"sas(?!_token_provider_type(?:_|$))"
    r")(?:_|$)"
)
_CAMEL_BOUNDARY_PATTERN = re.compile(r"(?<=[a-z0-9])(?=[A-Z])")
_NON_WORD_PATTERN = re.compile(r"[^0-9a-z]+")
# Single-argument `--flag=value`, `--conf=k=v`, or `-c=k=v` list items, plus
# bare `name=value` strings (such as the item after `--conf` or an env-style
# entry). Callers strip trailing whitespace with `rstrip()` before `.fullmatch`
# so the greedy value capture stays linear-time.
_FLAG_ASSIGNMENT_PATTERN = re.compile(
    r"""
    (
      \s*                             # optional leading whitespace
      (?:(?:--conf|-c)\s*=\s*|-{1,2}) # `--conf=`, `-c=`, or `-`/`--` flag
      ([A-Za-z_][\w.-]*)              # flag or config key name
      \s*=\s*                         # assignment operator
    )
    (.*)                              # value (trailing whitespace stripped)
    """,
    re.VERBOSE | re.DOTALL,
)
_BARE_ASSIGNMENT_PATTERN = re.compile(
    r"""
    (
      \s*                             # optional leading whitespace
      ([A-Za-z_][\w.-]*)              # setting or environment variable name
      \s*=\s*                         # assignment operator
    )
    (.*)                              # value (trailing whitespace stripped)
    """,
    re.VERBOSE | re.DOTALL,
)
_EXTRA_PAIR_PATTERN = re.compile(r"[;&\s][A-Za-z_][\w.-]*\s*=")
_ASSIGNMENT_DELIM_PATTERN = re.compile(r"[;&\s]")
# `spark-submit` treats `-c` as `--conf`. Kept fail-closed: an invocation such
# as `bash -c "PASSWORD=x ./run.sh"` also loses the tail after `PASSWORD=`,
# matching the fail-closed tradeoff on `follows_sensitive_flag`.
_CONF_FLAGS = frozenset(("--conf", "-c"))
_PAIR_NAME_KEYS = frozenset(("name", "key"))
_PAIR_VALUE_KEYS = frozenset(("default", "value"))
# A command-line flag whose value is the next item of a parameter list.
_FLAG_PATTERN = re.compile(r"--?[A-Za-z][\w.-]*")
_QUOTED_OR_ESCAPED_VALUE = r"""
  (?P<eq>\\["'])(?P<eqv>.*?)(?P=eq)   # backslash-escaped `\"...\"` or `\'...\'`
  | "(?P<dq>(?:\\.|[^"\\])*)"         # double-quoted string with escapes
  | '(?P<sq>(?:\\.|[^'\\])*)'         # single-quoted string with escapes
"""
# JVM `-Dkey=value` system properties (e.g. in `extraJavaOptions` or Spark
# parameters), including right after `=` (such as
# `spark.driver.extraJavaOptions=-D...`).
_JAVA_PROP_PATTERN = re.compile(
    rf"""
    (?<![A-Za-z0-9._-])               # do not start mid-identifier or flag
    (?P<prefix>-D(?P<key>[A-Za-z_][\w.-]*)=)
    (?:
      {_QUOTED_OR_ESCAPED_VALUE}
      | (?P<uv>[^\s"']+)              # unquoted JVM property value
    )
    """,
    re.VERBOSE | re.DOTALL,
)
# Inline `key=value` pairs inside larger strings. Keys are matched first and
# values are consumed only when the key is sensitive, so a non-sensitive outer
# assignment (such as `cmd="token=..."` or `--url=password=...`) never hides a
# nested credential.
_INLINE_KEY_PATTERN = re.compile(
    r"""
    (?<![\w.-])-*                     # start of token (linear); allow `--`
    (?P<key>[A-Za-z0-9_][\w.-]*)      # parameter or config key
    \s*=\s*                           # assignment operator
    """,
    re.VERBOSE,
)
_INLINE_VALUE_PATTERN = re.compile(
    rf"""
    {_QUOTED_OR_ESCAPED_VALUE}
    | (?P<uv>[^;&"'\s]+)              # unquoted value up to delimiter
    """,
    re.VERBOSE | re.DOTALL,
)
# Fallback suffixes for unseparated inline compounds (e.g. `dbpassword=`,
# `DBPASSWORD=`) not split by `_normalize_key`. `sig` requires a separator or
# camelCase boundary so unrelated suffixes like `dsig=` stay intact. Note:
# quoted SQL literals such as `WHERE sig='A'` are also redacted.
_INLINE_SENSITIVE_FALLBACK_PATTERN = re.compile(
    r"""
    (?:
      (?i:password|pwd|accountkey|sharedaccesskey|sharedaccesssignature|
          secret|token)
      | (?:(?<![A-Za-z0-9])|(?<=[a-z0-9])(?=[A-Z]))(?i:sig)
    )\Z
    """,
    re.VERBOSE,
)
# `scheme://user:secret@` anywhere in a token. Anchoring to the start of a
# `[a-z0-9+.-]+` run via the negative lookbehind keeps scanning linear while
# still matching prefixed URIs like `-https://...` or `foo_https://...`. As in
# `lineage`, a colon is required (keeping `abfss://container@account`), `@` is
# allowed in usernames (e.g. Azure DB `user@server:pass@host`), `[` and
# authority/list delimiters (`?`, `#`, `,`) are excluded (keeping IPv6 literals
# and pathless URLs with colons before an email), and numeric `host:port` is
# kept before common URL delimiters (inherent RFC 3986 ambiguity: a raw
# password starting with digits followed immediately by one of those delimiters
# is skipped).
_URI_TOKEN_PATTERN = re.compile(r"""[^\s"'`]+""")
_URI_USERINFO_PATTERN = re.compile(
    rf"""(?i)
    (?<![a-z0-9+.-])                  # anchor at start of scheme run (linear)
    (
      [0-9+.-]*[a-z][a-z0-9+.-]*://   # scheme, allowing `-https://` prefix
      (?:
        {_SECRET_REFERENCE}           # secret reference used as username
        | [^/:\s\[\]"'`;?#,]*         # literal username (allows `@`)
      ):
    )
    (?!\d+(?:[/?#;,"'&)\]\}}]|$))     # keep numeric `host:port`
    (
      (?:{_SECRET_REFERENCE}[^@\s"'`]*|[^@\s"'`]+)
      (?:@[^@/\s"'`,;?#]*)*           # allow unencoded `@` inside authority
    )@
    """,
    re.VERBOSE,
)
_REDACTED = "<REDACTED_SECRET>"


class _StringContext(enum.Enum):
  """Where a string sits, controlling bare `name=value` splitting."""

  STANDALONE = enum.auto()
  LIST_ITEM = enum.auto()
  CONF_VALUE = enum.auto()


def _normalize_key(key: Any) -> str:
  """Lowercases a mapping key and collapses its separators to underscores."""
  normalized = _CAMEL_BOUNDARY_PATTERN.sub("_", str(key)).lower()
  return _NON_WORD_PATTERN.sub("_", normalized).strip("_")


def _is_sensitive_key(key: Any) -> bool:
  """Reports whether a mapping key names a credential rather than a setting."""
  normalized = _normalize_key(key)
  return bool(
      _SENSITIVE_KEY_SUFFIX_PATTERN.search(normalized)
      or _SENSITIVE_AZURE_KEY_PATTERN.match(normalized)
  )


def _is_secret_reference(value: Any) -> bool:
  """Reports whether a value is one Databricks `{{secrets/...}}` reference."""
  return isinstance(value, str) and bool(
      _SECRET_REFERENCE_PATTERN.fullmatch(value.strip())
  )


def redact_secrets(payload: Any) -> Any:
  """Recursively scrubs plaintext secret values from job definitions.

  Replaces values under credential keys, credential `name=value` pairs and
  command-line flags, `user:password@` in URLs, and Databricks tokens.
  Databricks secret references (e.g. `{{secrets/scope/key}}`) are preserved so
  downstream migration skills know which secret scope to map. Keys that merely
  point at a secret rather than holding one (`secret_scope`, `credential_name`)
  are preserved for the same reason.

  Args:
    payload: Any JSON-decoded fragment of a job definition.

  Returns:
    A copy of `payload` with credential-bearing values replaced.
  """
  if isinstance(payload, dict):
    has_sensitive_name = any(
        _is_sensitive_key(payload[name_key])
        for name_key in _PAIR_NAME_KEYS
        if name_key in payload
    )
    redacted: dict[str, Any] = {}
    for k, v in payload.items():
      if _is_secret_reference(v):
        redacted[k] = v
      elif _is_sensitive_key(k) or (
          has_sensitive_name and k in _PAIR_VALUE_KEYS
      ):
        # Applied regardless of the value's type: a list or mapping under a
        # credential key holds credentials too.
        redacted[k] = _REDACTED
      else:
        redacted[k] = redact_secrets(v)
    return redacted
  if isinstance(payload, list):
    redacted_items: list[Any] = []
    follows_sensitive_flag = False
    next_context = _StringContext.LIST_ITEM
    for item in payload:
      if follows_sensitive_flag and not _is_secret_reference(item):
        redacted_items.append(_REDACTED)
      elif isinstance(item, str):
        redacted_items.append(_redact_string(item, context=next_context))
      else:
        redacted_items.append(redact_secrets(item))
      # Intentionally fail-closed without CLI flag-arity metadata: skipping
      # `--`-prefixed items or resetting after consumption would leak secrets
      # like `["--password", "--my-secret"]` or
      # `["--password", "--token", "secret"]`, at the cost of redacting the next
      # token after a boolean flag such as `--use-token`.
      follows_sensitive_flag = (
          isinstance(item, str)
          and bool(_FLAG_PATTERN.fullmatch(item))
          and _is_sensitive_key(item)
      )
      next_context = (
          _StringContext.CONF_VALUE
          if isinstance(item, str) and item in _CONF_FLAGS
          else _StringContext.LIST_ITEM
      )
    return redacted_items
  if isinstance(payload, str):
    return _redact_string(payload)
  return payload


def _redact_assignment(value: str, context: _StringContext) -> str | None:
  """Redacts a single `name=value` string, or returns None if not applicable."""
  stripped = value.rstrip()
  trailing = value[len(stripped) :]
  if (
      context is not _StringContext.STANDALONE
      and not stripped.lstrip().startswith("-D")
  ):
    match = _FLAG_ASSIGNMENT_PATTERN.fullmatch(stripped)
    if match:
      prefix, key, rhs = match.groups()
      if _is_secret_reference(rhs):
        return value
      return (
          f"{prefix}{_REDACTED}{trailing}"
          if rhs and _is_sensitive_key(key)
          else None
      )
  match = _BARE_ASSIGNMENT_PATTERN.fullmatch(stripped)
  if not match:
    return None
  prefix, key, rhs = match.groups()
  if not rhs:
    return None
  if context is _StringContext.STANDALONE:
    if _ASSIGNMENT_DELIM_PATTERN.search(rhs):
      return None
  elif context is _StringContext.LIST_ITEM:
    quoted = rhs[0] == rhs[-1] and rhs[0] in ("'", '"')
    if not quoted and (
        " " in rhs or "\t" in rhs or _EXTRA_PAIR_PATTERN.search(rhs)
    ):
      return None
  if _is_secret_reference(rhs):
    return value
  if _is_sensitive_key(key):
    return f"{prefix}{_REDACTED}{trailing}"
  return None


def _replace_uri_password(match: re.Match[str]) -> str:
  """Replaces the password half of a URI unless it is one secret reference."""
  if _is_secret_reference(match.group(2)):
    return match.group(0)
  return f"{match.group(1)}{_REDACTED}@"


def _scrub_uri_token(token_match: re.Match[str]) -> str:
  """Scrubs userinfo up to the last `@` of one whitespace-free token."""
  token = token_match.group(0)
  head, at, tail = token.rpartition("@")
  # NOMUTANTS(LCR): Fast-path; _URI_USERINFO_PATTERN needs "://" before "@".
  if not at or "://" not in head:
    return token
  return _URI_USERINFO_PATTERN.sub(_replace_uri_password, head + at) + tail


def _redact_value_match(match: re.Match[str], prefix: str = "") -> str:
  """Replaces a quoted, escaped-quoted, or unquoted value capture group."""
  for quote, name in (
      ('"', "dq"),
      ("'", "sq"),
      (match.group("eq"), "eqv"),
      ("", "uv"),
  ):
    raw = match.group(name)
    if raw and not _is_secret_reference(raw):
      return f"{prefix}{quote}{_REDACTED}{quote}"
  return match.group(0)


def _redact_java_prop(match: re.Match[str]) -> str:
  """Replaces the value of a sensitive `-Dkey=value` JVM property."""
  if not _is_sensitive_key(match.group("key")):
    return match.group(0)
  return _redact_value_match(match, prefix=match.group("prefix"))


def _redact_inline_secrets(value: str) -> str:
  """Redacts sensitive `key=value` pairs embedded inside a larger string."""
  # NOMUTANTS(LCR): Fast-path; _INLINE_KEY_PATTERN requires "=".
  if "=" not in value:
    return value
  parts: list[str] = []
  cursor = 0
  for key_match in _INLINE_KEY_PATTERN.finditer(value):
    if key_match.start() < cursor:
      continue
    key = key_match.group("key")
    if not _is_sensitive_key(
        key
    ) and not _INLINE_SENSITIVE_FALLBACK_PATTERN.search(key):
      continue
    val_match = _INLINE_VALUE_PATTERN.match(value, key_match.end())
    if val_match is None:
      continue
    parts.append(value[cursor : key_match.end()])
    parts.append(_redact_value_match(val_match))
    cursor = val_match.end()
  return "".join(parts) + value[cursor:]


def _redact_string(
    value: str, *, context: _StringContext = _StringContext.STANDALONE
) -> str:
  """Replaces the credentials written inside a string."""
  if _is_secret_reference(value):
    return value
  assigned = _redact_assignment(value, context)
  if assigned:
    return assigned
  # URI userinfo runs before inline `key=value` so passwords containing `pwd=`
  # do not eat `@host:port/db` (safe because `;` terminates numeric ports).
  # NOMUTANTS(LCR): Fast-path; _scrub_uri_token leaves other text unchanged.
  if "@" in value and "://" in value:
    value = _URI_TOKEN_PATTERN.sub(_scrub_uri_token, value)
  value = _JAVA_PROP_PATTERN.sub(_redact_java_prop, value)
  value = _redact_inline_secrets(value)
  return console_lib.DATABRICKS_TOKEN_PATTERN.sub(_REDACTED, value)


@dataclasses.dataclass
class _JobOutcome:
  """Result of dumping one job definition."""

  job_id: str
  path: pathlib.Path | None = None
  error: str | None = None


@dataclasses.dataclass(frozen=True)
class _SqlLineageResult:
  """Outcome of querying `system.access.table_lineage` on a SQL warehouse.

  `always_warn` reports `reason` even when the REST fallback recovered lineage.
  `raw_rows` is set only for a workspace-scoped query and becomes
  `system_table_lineage.jsonl`.
  """

  by_table: dict[str, set[str]] | None = None
  raw_rows: list[dict[str, str | None]] | None = None
  reason: str = ""
  always_warn: bool = False


def _lineage_warnings(
    sql_result: _SqlLineageResult,
    rest_lineage: Mapping[str, set[str]],
    rest_failures: Sequence[tuple[str, str]],
    outcome_count: int,
) -> list[str]:
  """Formats stage warnings when SQL lineage was not collected.

  Returns no warning when SQL was skipped (`not sql_result.always_warn`) and
  REST fallback populated lineage without errors; a single combined warning when
  every job's REST call failed; or the SQL reason followed by one warning per
  failed REST job.

  Args:
    sql_result: Outcome of `_query_system_table_lineage`.
    rest_lineage: Table-to-job lineage collected from the REST fallback.
    rest_failures: `(job_id, error_message)` pairs from the REST fallback.
    outcome_count: Total number of dumped jobs attempted via REST.

  Returns:
    Stage warning strings to append to `DumpResult.warnings`.
  """
  if not rest_failures:
    # Warn when an explicit SQL attempt failed, or when neither path found any
    # lineage edges.
    if sql_result.always_warn or not rest_lineage:
      prefix = (
          "SQL lineage unavailable" if rest_lineage else "lineage unavailable"
      )
      return [f"{prefix}: {sql_result.reason}"]
    return []

  if len(rest_failures) == outcome_count:
    sample_error = rest_failures[0][1]
    return [
        f"lineage unavailable: {sql_result.reason}; REST fallback failed:"
        f" {sample_error}"
    ]

  warnings = [f"SQL lineage unavailable: {sql_result.reason}"]
  for failed_job_id, message in rest_failures:
    warnings.append(f"job {failed_job_id}: lineage unavailable: {message}")
  return warnings


def _choose_lineage_warehouse(
    workspace: str,
    *,
    available: Mapping[str, warehouses_lib.SQLWarehouse],
    configured: str | None,
    requested: str | None,
    auto_create: bool,
) -> warehouses_lib.WarehouseChoice:
  """Picks a SQL warehouse for the lineage query without auto-starting one.

  Delegates selection precedence (`--warehouse`,
  `hiveMetastore.dumpWarehouseId`,
  live `RUNNING` warehouse, or `--auto_create_warehouse`) and billing/missing-ID
  diagnostics to `warehouses.resolve`. Automatic selection (`"auto"`) never
  starts a stopped warehouse.

  Args:
    workspace: Workspace name for diagnostic messages.
    available: Live warehouses in the workspace, keyed by ID.
    configured: `hiveMetastore.dumpWarehouseId` from `databricks-account.json`.
    requested: `--warehouse` flag value, if any.
    auto_create: Whether `--auto_create_warehouse` is enabled.

  Returns:
    The resolved `warehouses.WarehouseChoice`.
  """
  known = warehouses_lib.describe_all(available)
  return warehouses_lib.resolve(
      workspace,
      available=available,
      requested=requested,
      configured=configured,
      auto_create=auto_create,
      messages=warehouses_lib.StageMessages(
          action="querying system.access.table_lineage",
          skip_hint=(
              'Set {source} to "auto" (or omit --jobs) to avoid'
              " starting a stopped warehouse for job lineage."
          ),
          no_warehouse_error=(
              f"workspace {workspace!r} has no SQL warehouse to query"
              " system.access.table_lineage (pass --auto_create_warehouse to"
              " create a temporary one)"
          ),
          no_running_error=(
              "no SQL warehouse is currently RUNNING to query"
              f" system.access.table_lineage (available: {known}; start a"
              " warehouse, pass --warehouse=<id> to allow starting it, or pass"
              " --auto_create_warehouse)"
          ),
      ),
  )


class JobsDumper:
  """Dumps job definitions and lineage for a workspace."""

  name: ClassVar[str] = "jobs"
  granularity: ClassVar[str] = base.WORKSPACE_GRANULARITY
  requires: ClassVar[tuple[str, ...]] = ("accounts",)

  def dump(
      self, ctx: base.DumpContext, ref: selection.WorkspaceRef
  ) -> base.DumpResult:
    """Dumps every job in the workspace and writes `jobs_lineage.json`."""
    started = time.monotonic()
    result = base.DumpResult(stage=self.name, ref=str(ref))

    # Deliberately not caught; see the note in `code.py`. A missing credential
    # is the access check's business, and silently skipping the workspace here
    # is what made an incomplete dump look like a complete one.
    client = base.workspace_client(ctx, ref)

    def list_all() -> list[ports.JsonDict]:
      # Pages through every job in one `ctx.call`, so a stop request is
      # checked per job rather than only when the listing starts.
      listed: list[ports.JsonDict] = []
      for job in client.list_jobs():
        ctx.cancel.check()
        listed.append(job)
      return listed

    try:
      jobs = ctx.call(f"{ref.name}: jobs.list", list_all)
    except errors.ApiError as e:
      result.fail(str(e))
      result.duration_s = time.monotonic() - started
      return result

    job_ids = [str(j["job_id"]) for j in jobs if j.get("job_id") is not None]

    if ctx.settings.dry_run:
      ctx.console.debug("%d jobs would be dumped", len(job_ids))
      result.duration_s = time.monotonic() - started
      return result

    ctx.console.info("Dumping %d jobs...", len(job_ids))
    jobs_dir = ctx.layout.jobs_dir(ref.account.dir_name, ref.region, ref.name)
    layout_lib.win_long_path(jobs_dir).mkdir(
        parents=True, exist_ok=True, mode=0o700
    )

    done = 0
    seen_job_stems: set[str] = set()
    job_targets: list[tuple[str, str]] = []
    for job_id in job_ids:
      base_stem = layout_lib.sanitize_component(job_id)
      stem = base_stem
      counter = 2
      while stem.lower() in seen_job_stems:
        stem = f"{base_stem}_{counter}"
        counter += 1
      seen_job_stems.add(stem.lower())
      job_targets.append((job_id, stem))

    outcomes: list[_JobOutcome] = []
    with concurrency.thread_pool(
        ctx.settings.max_concurrency, name="dbx-jobs"
    ) as pool:
      futures = {
          pool.submit(
              self._dump_job, ctx, client, jobs_dir, job_id, safe_job_id
          ): job_id
          for job_id, safe_job_id in job_targets
      }
      for future in concurrent.futures.as_completed(futures):
        job_id = futures[future]
        done += 1
        try:
          outcome = future.result()
        except Exception as e:  # pylint: disable=broad-exception-caught
          result.degrade(f"job {job_id}: {e}")
          ctx.console.heartbeat(done, len(job_ids), "jobs", verb="Dumped")
          continue
        if outcome.error:
          result.degrade(f"job {outcome.job_id}: {outcome.error}")
        else:
          result.items_written += 1
          outcomes.append(outcome)
          if outcome.path is not None:
            result.paths.append(outcome.path)
        ctx.console.heartbeat(done, len(job_ids), "jobs", verb="Dumped")

    job_ids_by_table, raw_rows = self._collect_lineage(
        ctx, ref, client, outcomes, job_ids, result
    )

    lineage_path = ctx.layout.jobs_lineage_file(
        ref.account.dir_name, ref.region, ref.name
    )
    layout_lib.win_long_path(lineage_path).write_text(
        json.dumps(
            {k: sorted(v) for k, v in sorted(job_ids_by_table.items())},
            indent=2,
        )
        + "\n",
        encoding="utf-8",
        newline="\n",
    )
    result.paths.append(lineage_path)

    runtime_lineage_path = ctx.layout.system_table_lineage_file(
        ref.account.dir_name, ref.region, ref.name
    )
    if raw_rows is None:
      # A file from an earlier dump would disagree with this run's lineage.
      layout_lib.win_long_path(runtime_lineage_path).unlink(missing_ok=True)
    else:
      layout_lib.write_bytes_atomic(
          runtime_lineage_path,
          "".join(json.dumps(row) + "\n" for row in raw_rows).encode("utf-8"),
      )
      result.paths.append(runtime_lineage_path)

    self._write_metadata(ctx, ref, result)
    result.duration_s = time.monotonic() - started
    return result

  def _dump_job(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      jobs_dir: pathlib.Path,
      job_id: str,
      safe_job_id: str | None = None,
  ) -> _JobOutcome:
    """Fetches and writes one redacted job definition."""
    outcome = _JobOutcome(job_id=job_id)

    try:
      details = ctx.call(f"jobs.get({job_id})", lambda: client.get_job(job_id))
    except errors.ApiError as e:
      outcome.error = str(e)
      return outcome

    try:
      if safe_job_id is None:
        safe_job_id = layout_lib.sanitize_component(job_id)
      path = jobs_dir / f"{safe_job_id}.json"
      sanitized_details = redact_secrets(details)
      layout_lib.win_long_path(path).write_text(
          json.dumps(sanitized_details, indent=2) + "\n",
          encoding="utf-8",
          newline="\n",
      )
      outcome.path = path
    except (OSError, ValueError) as e:
      outcome.error = str(e)
      return outcome

    return outcome

  def _collect_lineage(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      client: ports.WorkspacePort,
      outcomes: Sequence[_JobOutcome],
      job_ids: Sequence[str],
      result: base.DumpResult,
  ) -> tuple[dict[str, set[str]], list[dict[str, str | None]] | None]:
    """Collects table-to-job lineage via SQL, falling back to REST.

    Losing lineage never discards the job definitions already written on disk;
    any failure is surfaced through `result.warnings`.

    Args:
      ctx: Run context.
      ref: Workspace being dumped.
      client: Workspace client.
      outcomes: Successfully dumped job outcomes.
      job_ids: All job IDs listed in the workspace.
      result: Stage result receiving lineage warnings.

    Returns:
      Mapping from table full name to the set of job IDs touching it, and the
      normalized raw SQL rows for `system_table_lineage.jsonl` (None unless a
      workspace-scoped SQL query succeeded).
    """
    sql_result = self._query_system_table_lineage(
        ctx, ref, client, job_ids, result
    )
    if sql_result.by_table is not None:
      return sql_result.by_table, sql_result.raw_rows

    rest_lineage, rest_failures = (
        self._collect_rest_lineage(ctx, client, outcomes)
        if outcomes
        else ({}, [])
    )
    result.warnings.extend(
        _lineage_warnings(
            sql_result, rest_lineage, rest_failures, len(outcomes)
        )
    )
    return rest_lineage, None

  def _query_system_table_lineage(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      client: ports.WorkspacePort,
      job_ids: Sequence[str],
      result: base.DumpResult,
  ) -> _SqlLineageResult:
    """Queries `system.access.table_lineage` on a SQL warehouse if reachable."""
    try:
      available = warehouses_lib.from_listing(
          ctx.call(f"{ref.name}: warehouses.list", client.list_warehouses)
      )
    except errors.ApiError as e:
      return _SqlLineageResult(
          reason=f"cannot list SQL warehouses ({e})", always_warn=True
      )

    try:
      configured = base.configured_warehouse_id(ctx, ref)
    except errors.ConfigError as e:
      return _SqlLineageResult(
          reason=f"cannot read databricks-account.json ({e})", always_warn=True
      )

    choice = _choose_lineage_warehouse(
        ref.name,
        available=available,
        configured=configured,
        requested=ctx.settings.warehouse,
        auto_create=ctx.settings.auto_create_warehouse,
    )
    if choice.create:
      return self._query_system_table_lineage_on_temp_warehouse(
          ctx, ref, client, job_ids, result
      )

    if choice.warehouse is None:
      return _SqlLineageResult(
          reason=choice.error or "", always_warn=choice.explicit_invalid
      )

    if choice.warning:
      result.warnings.append(choice.warning)
    return self._run_lineage_query(
        ctx, ref, client, choice.warehouse, job_ids, result
    )

  def _query_system_table_lineage_on_temp_warehouse(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      client: ports.WorkspacePort,
      job_ids: Sequence[str],
      result: base.DumpResult,
  ) -> _SqlLineageResult:
    """Leases a temporary SQL warehouse for the table lineage query."""
    try:
      with base.lease_temporary_warehouse(
          ctx, ref, client, result, purpose="for job lineage"
      ) as (_, warehouse):
        return self._run_lineage_query(
            ctx, ref, client, warehouse, job_ids, result
        )
    except ephemeral_lib.EphemeralWarehouseError as e:
      return _SqlLineageResult(
          reason=(
              "could not create temporary SQL warehouse for"
              f" system.access.table_lineage ({e})"
          ),
          always_warn=True,
      )

  def _lineage_query(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      client: ports.WorkspacePort,
      result: base.DumpResult,
  ) -> tuple[str, bool]:
    """Returns the lineage query and whether it filters on workspace_id."""
    try:
      raw_id = ctx.call(f"{ref.name}: workspace.id", client.workspace_id)
    except errors.ApiError as e:
      result.warnings.append(
          f"workspace ID unavailable ({e}); querying"
          " system.access.table_lineage without a workspace_id filter"
      )
      return lineage_lib.SYSTEM_TABLE_LINEAGE_QUERY, False
    if not raw_id:
      result.warnings.append(
          "workspace ID unavailable; querying"
          " system.access.table_lineage without a workspace_id filter"
      )
      return lineage_lib.SYSTEM_TABLE_LINEAGE_QUERY, False
    try:
      return lineage_lib.system_table_lineage_query(raw_id.strip()), True
    except ValueError:
      result.warnings.append(
          f"workspace ID {raw_id!r} is not numeric; querying"
          " system.access.table_lineage without a workspace_id filter"
      )
      return lineage_lib.SYSTEM_TABLE_LINEAGE_QUERY, False

  def _run_lineage_query(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      client: ports.WorkspacePort,
      warehouse: warehouses_lib.SQLWarehouse,
      job_ids: Sequence[str],
      result: base.DumpResult,
  ) -> _SqlLineageResult:
    """Executes the `system.access.table_lineage` query on `warehouse`."""
    query, scoped = self._lineage_query(ctx, ref, client, result)
    ctx.console.info(
        "Reading system.access.table_lineage on SQL warehouse %s (%s, state"
        " %s)",
        warehouse.id,
        warehouse.name or "unnamed",
        warehouse.state or "unknown",
    )
    try:
      rows = ctx.call(
          f"{ref.name}: system.access.table_lineage",
          lambda: client.execute_statement(
              query,
              warehouse_id=warehouse.id,
              sleep=ctx.cancel.sleep,
          ),
      )
    except errors.ApiError as e:
      return _SqlLineageResult(
          reason=f"system.access.table_lineage query failed ({e})",
          always_warn=True,
      )

    raw_rows: list[dict[str, str | None]] | None = None
    if scoped:
      raw_rows = lineage_lib.normalize_system_table_lineage_rows(rows)
    else:
      # Unscoped rows span every workspace on the metastore; job rows are
      # filtered below, but notebook, pipeline and query rows cannot be.
      result.warnings.append(
          "system.access.table_lineage was read without a workspace_id"
          " filter; not writing system_table_lineage.jsonl"
      )
    return _SqlLineageResult(
        by_table=lineage_lib.extract_system_table_lineage(
            rows, valid_job_ids=job_ids
        ),
        raw_rows=raw_rows,
    )

  def _collect_rest_lineage(
      self,
      ctx: base.DumpContext,
      client: ports.WorkspacePort,
      outcomes: Sequence[_JobOutcome],
  ) -> tuple[dict[str, set[str]], list[tuple[str, str]]]:
    """Fetches per-job lineage over REST when SQL lineage is unavailable."""
    by_table: dict[str, set[str]] = collections.defaultdict(set)
    failures_by_job: dict[str, str] = {}

    def fetch_one(outcome: _JobOutcome) -> set[str]:
      raw = ctx.call(
          f"lineage({outcome.job_id})",
          lambda: client.get_job_lineage(outcome.job_id),
      )
      return lineage_lib.extract(raw, {}, outcome.job_id).all_tables

    with concurrency.thread_pool(
        ctx.settings.max_concurrency, name="dbx-job-lineage"
    ) as pool:
      futures = {
          pool.submit(fetch_one, outcome): outcome.job_id
          for outcome in outcomes
      }
      for future in concurrent.futures.as_completed(futures):
        job_id = futures[future]
        try:
          tables = future.result()
        except errors.ApiError as e:
          failures_by_job[job_id] = str(e)
          continue
        except Exception as e:  # pylint: disable=broad-exception-caught
          failures_by_job[job_id] = f"unexpected lineage failure: {e!r}"
          continue
        for table in tables:
          by_table[table].add(job_id)

    ordered_failures = [
        (outcome.job_id, failures_by_job[outcome.job_id])
        for outcome in outcomes
        if outcome.job_id in failures_by_job
    ]
    return dict(by_table), ordered_failures

  def _write_metadata(
      self,
      ctx: base.DumpContext,
      ref: selection.WorkspaceRef,
      result: base.DumpResult,
  ) -> None:
    """Writes or updates the workspace-level dumper-metadata.json."""
    workspace_dir = ctx.layout.workspace_dir(
        ref.account.dir_name, ref.region, ref.name
    )
    existing = layout_lib.read_metadata(workspace_dir)
    scopes: list[str] = sorted(
        set(existing.scopes if existing else []) | {self.name}
    )
    profile, principal = base.credential_fields(ref)
    partial, notes = base.merged_status(existing, result)
    path = layout_lib.write_metadata(
        workspace_dir,
        models.DumperMetadata(
            kind="workspace",
            id=existing.id if existing else ref.name,
            name=ref.name,
            host=ref.host,
            profile=profile,
            principal=principal,
            region=ref.region,
            account_id=ref.account.account_id,
            dumped_at=models.utc_now_iso(),
            dumper_version=version.__version__,
            scopes=scopes,
            partial=partial,
            notes=notes,
        ),
    )
    result.paths.append(path)
