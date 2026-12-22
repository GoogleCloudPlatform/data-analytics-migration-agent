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

"""Adds Unity Catalog table and column tags to tables-raw.jsonl.

Runs one SQL query per catalog against system.information_schema.table_tags
and one against system.information_schema.column_tags. Column tags keep only
metadata tags: governed tags (tag policies and Databricks system tags) belong
to the migration of governance policies, not to BigQuery column descriptions.
"""

import collections
from collections.abc import Iterable, Mapping, Sequence
import itertools
import json
import os
import pathlib
import reprlib
import shutil
import sys
import tempfile
import time
from typing import Any
import urllib.parse

from absl import app
from absl import flags
from absl import logging

from . import databricks_cli
from . import databricks_pagination

_TABLES_JSONL: flags.FlagHolder[str] = flags.DEFINE_string(
    'tables_jsonl',
    None,
    help='Path to tables-raw.jsonl to enrich with table and column tags.',
    required=True,
)
_PROFILE: flags.FlagHolder[str] = flags.DEFINE_string(
    'profile',
    None,
    help='Databricks CLI profile name.',
    required=True,
)
_WAREHOUSE_ID: flags.FlagHolder[str] = flags.DEFINE_string(
    'warehouse_id',
    None,
    help='Databricks SQL warehouse ID used to execute the tag queries.',
    required=True,
)
_CATALOGS: flags.FlagHolder[list[str]] = flags.DEFINE_multi_string(
    'catalog',
    [],
    help=(
        'Catalog name to query (repeatable). If omitted, all catalogs found'
        ' in --tables_jsonl are queried.'
    ),
)

_TABLE_TAGS_QUERY = (
    'SELECT schema_name, table_name, tag_name, tag_value'
    ' FROM system.information_schema.table_tags'
    ' WHERE catalog_name = :catalog'
    ' ORDER BY schema_name, table_name, tag_name'
)
_COLUMN_TAGS_QUERY = (
    'SELECT schema_name, table_name, column_name, tag_name, tag_value'
    ' FROM system.information_schema.column_tags'
    ' WHERE catalog_name = :catalog'
    ' ORDER BY schema_name, table_name, column_name, tag_name'
)
# Read when the profile cannot call the Tag Policies API.
_GOVERNED_TAGS_QUERY = (
    'SELECT DISTINCT tag_key FROM system.tags.governed_tags'
    ' WHERE deleted_at IS NULL'
)
_TAG_POLICIES_PATH = '/api/2.1/tag-policies'
_TAG_POLICIES_KEY = 'tag_policies'
_TAG_POLICIES_PAGE_SIZE = 1000  # The largest page the API returns.
# Databricks system governed tags (for example class.email_address) start with
# one of these prefixes; other tag keys cannot contain a period.
_SYSTEM_GOVERNED_TAG_PREFIXES = ('system.', 'class.', 'sap.', 'ai.')
_STATEMENTS_PATH = '/api/2.0/sql/statements'
_HIVE_METASTORE_CATALOG = 'hive_metastore'
_FINAL_STATES = frozenset({'SUCCEEDED', 'FAILED', 'CANCELED', 'CLOSED'})
_MAX_POLLS = 120  # Max polling attempts for the warehouse query.
# The wait between polls starts at _INITIAL_POLL_DELAY_SECONDS and grows by
# _POLL_BACKOFF_FACTOR after every poll, up to _MAX_POLL_DELAY_SECONDS.
_INITIAL_POLL_DELAY_SECONDS = 2.0
_POLL_BACKOFF_FACTOR = 1.5
_MAX_POLL_DELAY_SECONDS = 10.0


class TagFetchError(RuntimeError):
  """The tags could not be read."""


def _submit_tag_query(
    statement: str,
    parameters: Mapping[str, str],
    *,
    warehouse_id: str,
    profile: str,
) -> dict[str, Any]:
  """Starts a tag query and returns the first response.

  Args:
    statement: SQL statement of the query.
    parameters: Values of the named parameters of `statement`.
    warehouse_id: Databricks SQL warehouse that runs the query.
    profile: Databricks CLI profile.

  Returns:
    The response of the Statement Execution API, with a statement ID.

  Raises:
    TagFetchError: If the response has no statement ID.
    databricks_cli.Error: If the request fails.
  """
  response = databricks_cli.run_databricks_api(
      'POST',
      _STATEMENTS_PATH,
      databricks_profile=profile,
      body={
          'warehouse_id': warehouse_id,
          'statement': statement,
          'parameters': [
              {'name': name, 'value': value}
              for name, value in parameters.items()
          ],
          'wait_timeout': '30s',
          'disposition': 'INLINE',
          'format': 'JSON_ARRAY',
      },
  )
  if not response.get('statement_id'):
    raise TagFetchError(f'Tag query returned no statement_id: {response}')
  return response


def _wait_for_tag_query(
    response: dict[str, Any], *, profile: str
) -> dict[str, Any]:
  """Polls the tag query until it finishes and returns the final response.

  Args:
    response: Response of the request that started the query.
    profile: Databricks CLI profile.

  Returns:
    The response of the finished query.

  Raises:
    TagFetchError: If the query did not succeed (including when it is still
      running after the last poll) or its result is truncated.
    databricks_cli.Error: If a poll fails.
  """
  statement_id = response['statement_id']
  for attempt in range(_MAX_POLLS):
    if response.get('status', {}).get('state') in _FINAL_STATES:
      break
    time.sleep(
        min(
            _MAX_POLL_DELAY_SECONDS,
            _INITIAL_POLL_DELAY_SECONDS * (_POLL_BACKOFF_FACTOR**attempt),
        )
    )
    response = databricks_cli.run_databricks_api(
        'GET', f'{_STATEMENTS_PATH}/{statement_id}', databricks_profile=profile
    )
  status = response.get('status', {})
  if status.get('state') != 'SUCCEEDED':
    raise TagFetchError(f'Tag query did not succeed: {status}')
  if response.get('manifest', {}).get('truncated'):
    raise TagFetchError('Tag query result is truncated.')
  return response


def _read_result_rows(
    response: Mapping[str, Any], *, profile: str
) -> list[Any]:
  """Returns the rows of every result chunk of a finished tag query.

  Args:
    response: Response of the finished query.
    profile: Databricks CLI profile.

  Returns:
    The rows of all chunks.

  Raises:
    TagFetchError: If a result chunk cannot be read.
  """
  first_chunk: Mapping[str, Any] = response.get('result') or {}

  def fetch_chunk(next_link: str | None) -> Mapping[str, Any]:
    if next_link is None:
      return first_chunk
    return databricks_cli.run_databricks_api(
        'GET', next_link, databricks_profile=profile
    )

  try:
    pages = databricks_pagination.fetch_all_pages(
        fetch_chunk,
        list_keys=('data_array',),
        next_token_key='next_chunk_internal_link',
    )
  except (databricks_cli.Error, databricks_pagination.PaginationError) as err:
    raise TagFetchError(f'Failed to read all tag result chunks: {err}') from err
  return pages['data_array']


def _group_tags_by_table(
    rows: Iterable[Sequence[Any]],
) -> dict[str, dict[str, str]]:
  """Groups (schema, table, tag_name, tag_value) rows by lowercase table."""
  tags: collections.defaultdict[str, dict[str, str]] = collections.defaultdict(
      dict
  )
  for schema, table, tag_name, tag_value in rows:
    tags[f'{schema}.{table}'.lower()][tag_name] = tag_value or ''
  return dict(tags)


def _execute_sql_rows(
    statement: str,
    *,
    parameters: Mapping[str, str],
    warehouse_id: str,
    profile: str,
) -> list[Any]:
  """Runs a tag query on the SQL warehouse and returns all its rows.

  Args:
    statement: SQL statement of the query.
    parameters: Values of the named parameters of `statement`.
    warehouse_id: Databricks SQL warehouse that runs the query.
    profile: Databricks CLI profile.

  Returns:
    The rows of every result chunk.

  Raises:
    TagFetchError: If the query fails or its rows cannot be read.
  """
  try:
    response = _wait_for_tag_query(
        _submit_tag_query(
            statement, parameters, warehouse_id=warehouse_id, profile=profile
        ),
        profile=profile,
    )
  except databricks_cli.Error as err:
    raise TagFetchError(f'Tag query failed: {err}') from err
  return _read_result_rows(response, profile=profile)


def fetch_table_tags(
    catalog: str, *, warehouse_id: str, profile: str
) -> dict[str, dict[str, str]]:
  """Returns {'schema.table': {'tag_name': 'tag_value'}} for one catalog.

  Args:
    catalog: Unity Catalog name.
    warehouse_id: Databricks SQL warehouse that runs the query.
    profile: Databricks CLI profile.

  Raises:
    TagFetchError: If the tags cannot be read.
  """
  rows = _execute_sql_rows(
      _TABLE_TAGS_QUERY,
      # catalog_name is stored in lowercase and compared case-sensitively.
      parameters={'catalog': catalog.lower()},
      warehouse_id=warehouse_id,
      profile=profile,
  )
  return _group_tags_by_table(rows)


def _fetch_tag_policy_keys(*, profile: str) -> frozenset[str]:
  """Returns the tag key of every tag policy, read from the Tag Policies API.

  Args:
    profile: Databricks CLI profile.

  Raises:
    TagFetchError: If a page cannot be read, is not an empty object or a list of
      policies (with an optional next page token), or a policy has no tag key.
  """

  def fetch_page(page_token: str | None) -> Mapping[str, Any]:
    query: dict[str, str | int] = {'page_size': _TAG_POLICIES_PAGE_SIZE}
    if page_token:
      query[databricks_pagination.PAGE_TOKEN_PARAM] = page_token
    page = databricks_cli.run_databricks_api(
        'GET',
        f'{_TAG_POLICIES_PATH}?{urllib.parse.urlencode(query)}',
        databricks_profile=profile,
    )
    # Reading any other page as "no tag policies" would let governed tags into
    # BigQuery column descriptions.
    if not isinstance(page.get(_TAG_POLICIES_KEY, []), list) or (
        page.keys()
        - {_TAG_POLICIES_KEY, databricks_pagination.NEXT_PAGE_TOKEN_KEY}
    ):
      raise TagFetchError(
          f'Unexpected Tag Policies API response: {reprlib.repr(page)}'
      )
    return page

  try:
    policies = databricks_pagination.fetch_all_pages(
        fetch_page, list_keys=(_TAG_POLICIES_KEY,)
    )[_TAG_POLICIES_KEY]
  except (databricks_cli.Error, databricks_pagination.PaginationError) as err:
    raise TagFetchError(f'Tag Policies API failed: {err}') from err
  keys: set[str] = set()
  for policy in policies:
    match policy:
      case {'tag_key': str() as tag_key} if tag_key:
        keys.add(tag_key)
      case _:
        raise TagFetchError(f'Tag policy without a tag_key: {policy!r}')
  return frozenset(keys)


def fetch_governed_tag_keys(
    *, warehouse_id: str, profile: str
) -> frozenset[str]:
  """Returns the keys of the governed tags (tag policies) of the account.

  Reads the Tag Policies API, or system.tags.governed_tags on the SQL warehouse
  if the API cannot be read (for example, without permission) or answers with an
  unexpected response. The keys are case-sensitive. An account without tag
  policies has no keys; the system governed tags are recognized by their prefix
  in `fetch_column_tags` anyway.

  Args:
    warehouse_id: Databricks SQL warehouse that runs the fallback query.
    profile: Databricks CLI profile.

  Raises:
    TagFetchError: If neither the API nor the table can be read.
  """
  try:
    return _fetch_tag_policy_keys(profile=profile)
  except TagFetchError as api_err:
    logging.warning(
        '%s; reading governed tags from system.tags.governed_tags instead.',
        api_err,
    )
    try:
      rows = _execute_sql_rows(
          _GOVERNED_TAGS_QUERY,
          parameters={},
          warehouse_id=warehouse_id,
          profile=profile,
      )
    except TagFetchError as sql_err:
      raise TagFetchError(
          f'{api_err}; system.tags.governed_tags query failed: {sql_err}'
      ) from sql_err
    return frozenset(row[0] for row in rows if row and row[0])


def _is_governed(tag_name: str, governed_tag_keys: frozenset[str]) -> bool:
  """Returns whether a tag key is a tag policy or a Databricks system tag."""
  return tag_name in governed_tag_keys or tag_name.lower().startswith(
      _SYSTEM_GOVERNED_TAG_PREFIXES
  )


def fetch_column_tags(
    catalog: str,
    *,
    warehouse_id: str,
    profile: str,
    governed_tag_keys: frozenset[str],
) -> tuple[dict[str, dict[str, dict[str, str]]], int]:
  """Returns the metadata (non-governed) column tags of one catalog.

  A tag is governed if its key is in `governed_tag_keys` (case-sensitive, like
  Unity Catalog tag keys) or starts with a system governed tag prefix (in any
  case).

  Args:
    catalog: Unity Catalog name.
    warehouse_id: Databricks SQL warehouse that runs the query.
    profile: Databricks CLI profile.
    governed_tag_keys: Keys of the governed tags of the account.

  Returns:
    {'schema.table': {'column': {'tag_name': 'tag_value'}}}, with lowercase
    table and column names, and the number of column tags that the query
    returned, governed ones included.

  Raises:
    TagFetchError: If the tags cannot be read.
  """
  rows = _execute_sql_rows(
      _COLUMN_TAGS_QUERY,
      # catalog_name is stored in lowercase and compared case-sensitively.
      parameters={'catalog': catalog.lower()},
      warehouse_id=warehouse_id,
      profile=profile,
  )
  tags: collections.defaultdict[str, dict[str, dict[str, str]]] = (
      collections.defaultdict(dict)
  )
  governed_count = 0
  for schema, table, column, tag_name, tag_value in rows:
    if _is_governed(tag_name, governed_tag_keys):
      governed_count += 1
      continue
    column_tags = tags[f'{schema}.{table}'.lower()].setdefault(
        column.lower(), {}
    )
    column_tags[tag_name] = tag_value or ''
  logging.info(
      'Column tags of %s: kept %d metadata tags, dropped %d governed tags.',
      catalog,
      len(rows) - governed_count,
      governed_count,
  )
  return dict(tags), len(rows)


def _write_jsonl_atomically(
    path: pathlib.Path, records: Iterable[Mapping[str, Any]]
) -> None:
  """Writes `records` to `path` through a temporary file in the same directory.

  `path` is replaced only after every record is written, so an interrupted or
  failed write leaves the original file untouched.

  Args:
    path: JSONL file to replace.
    records: Records to write, one JSON object per line.
  """
  fd, tmp_name = tempfile.mkstemp(
      prefix=f'.{path.name}.', suffix='.tmp', dir=path.parent
  )
  tmp_path = pathlib.Path(tmp_name)
  try:
    with os.fdopen(fd, 'w', encoding='utf-8') as f:
      for record in records:
        f.write(f'{json.dumps(record)}\n')
    if path.exists():
      shutil.copymode(path, tmp_path)
    tmp_path.replace(path)
  except BaseException:
    tmp_path.unlink(missing_ok=True)
    raise


def _record_columns(record: Mapping[str, Any]) -> list[dict[str, Any]]:
  """Returns the column objects of a tables-raw.jsonl record."""
  columns = record.get('columns')
  if not isinstance(columns, list):
    return []
  return [column for column in columns if isinstance(column, dict)]


def _set_tags(obj: dict[str, Any], tags: Mapping[str, str] | None) -> bool:
  """Sets or removes `obj['tags']`; returns whether `obj` has tags now."""
  if tags:
    obj['tags'] = dict(tags)
    return True
  obj.pop('tags', None)
  return False


def _set_column_tags(
    record: Mapping[str, Any], tags_by_column: Mapping[str, dict[str, str]]
) -> bool:
  """Sets or removes the `tags` of each column; returns whether any got tags."""
  updated = False
  for column in _record_columns(record):
    name = str(column.get('name') or '').lower()
    updated |= _set_tags(column, tags_by_column.get(name))
  return updated


def _drop_governed_column_tags(
    records: Iterable[Mapping[str, Any]], governed_tag_keys: frozenset[str]
) -> None:
  """Removes governed tags from the column tags that the records already have.

  Column tags kept from an earlier run, or of catalogs that were not queried,
  can have a key that became a tag policy since.

  Args:
    records: Records read from tables-raw.jsonl; updated in place.
    governed_tag_keys: Keys of the governed tags of the account.
  """
  for column in itertools.chain.from_iterable(map(_record_columns, records)):
    tags = column.get('tags')
    if isinstance(tags, Mapping):
      _set_tags(
          column,
          {
              name: value
              for name, value in tags.items()
              if not _is_governed(name, governed_tag_keys)
          },
      )


def attach_tags_to_tables_jsonl(
    tables_jsonl_path: pathlib.Path,
    records: Sequence[dict[str, Any]],
    tags_by_catalog: Mapping[str, Mapping[str, dict[str, str]]],
    column_tags_by_catalog: Mapping[
        str, Mapping[str, Mapping[str, dict[str, str]]]
    ],
) -> int:
  """Attaches fetched tags to the records and rewrites tables-raw.jsonl.

  Args:
    tables_jsonl_path: Path to tables-raw.jsonl.
    records: Records read from tables-raw.jsonl; updated in place.
    tags_by_catalog: Mapping of lowercase catalog_name to {'schema.table':
      {'tag_name': 'tag_value'}}. Records of catalogs that are not in it are
      left unchanged; in the other catalogs, tables without tags lose any `tags`
      left from an earlier run.
    column_tags_by_catalog: Mapping of lowercase catalog_name to
      {'schema.table': {'column': {'tag_name': 'tag_value'}}}, with lowercase
      column names, matched case-insensitively like Databricks column names.
      Columns of catalogs that are not in it are left unchanged; in the other
      catalogs, columns without tags lose any `tags` left from an earlier run.

  Returns:
    Number of records that got table tags or column tags.
  """
  updated_count = 0
  for record in records:
    catalog = str(record.get('catalog_name') or '').lower()
    schema = str(record.get('schema_name') or '').lower()
    table = str(record.get('name') or '').lower()
    table_key = f'{schema}.{table}'
    updated = False
    if catalog in tags_by_catalog:
      updated = _set_tags(record, tags_by_catalog[catalog].get(table_key))
    if catalog in column_tags_by_catalog:
      updated |= _set_column_tags(
          record, column_tags_by_catalog[catalog].get(table_key, {})
      )
    if updated:
      updated_count += 1

  _write_jsonl_atomically(tables_jsonl_path, records)
  return updated_count


def _discover_catalogs(records: Iterable[Mapping[str, Any]]) -> list[str]:
  """Returns the lowercase catalog names of `records`, without hive_metastore.

  Args:
    records: Records read from tables-raw.jsonl.

  Returns:
    Each catalog name once, in the order of its first record.
  """
  names = (
      record['catalog_name'].lower()
      for record in records
      if isinstance(record.get('catalog_name'), str) and record['catalog_name']
  )
  return [
      name for name in dict.fromkeys(names) if name != _HIVE_METASTORE_CATALOG
  ]


def _has_tags(records: Iterable[Mapping[str, Any]], catalog: str) -> bool:
  """Returns whether a record of `catalog` has `tags` from an earlier run."""
  return any(
      record.get('tags')
      and str(record.get('catalog_name') or '').lower() == catalog.lower()
      for record in records
  )


def _has_column_tags(
    records: Iterable[Mapping[str, Any]], catalog: str
) -> bool:
  """Returns whether a column of `catalog` has `tags` from an earlier run."""
  for record in records:
    if str(record.get('catalog_name') or '').lower() == catalog.lower() and any(
        column.get('tags') for column in _record_columns(record)
    ):
      return True
  return False


def main(argv: Sequence[str]) -> None:
  """CLI entry point for fetching table and column tags into tables-raw.jsonl."""
  if len(argv) > 1:
    raise app.UsageError('Too many command-line arguments.')

  jsonl_path = pathlib.Path(_TABLES_JSONL.value)
  if not jsonl_path.is_file():
    logging.error('File not found: %s', jsonl_path)
    sys.exit(1)
  # Iterate over the file instead of using str.splitlines(), which also splits
  # on U+2028 and U+2029 inside JSON strings.
  with jsonl_path.open(encoding='utf-8') as f:
    records = [json.loads(line) for line in f if line.strip()]

  catalogs = list(_CATALOGS.value) or _discover_catalogs(records)

  # Column tags are dumped only if the governed ones can be recognized, so that
  # no governed tag ever reaches a BigQuery column description.
  governed_tag_keys: frozenset[str] | None = None
  if catalogs:
    try:
      governed_tag_keys = fetch_governed_tag_keys(
          warehouse_id=_WAREHOUSE_ID.value, profile=_PROFILE.value
      )
    except TagFetchError as e:
      logging.warning(
          'Column tags not dumped: governed tags could not be read (%s). Grant'
          ' the profile access to GET %s or SELECT on'
          ' system.tags.governed_tags, then run again.',
          e,
          _TAG_POLICIES_PATH,
      )

  tags_by_catalog: dict[str, Mapping[str, dict[str, str]]] = {}
  column_tags_by_catalog: dict[
      str, Mapping[str, Mapping[str, dict[str, str]]]
  ] = {}
  failed_count = 0
  for catalog in catalogs:
    try:
      catalog_tags = fetch_table_tags(
          catalog, warehouse_id=_WAREHOUSE_ID.value, profile=_PROFILE.value
      )
    except TagFetchError as e:
      logging.warning('Table and column tags not dumped for %s: %s', catalog, e)
      failed_count += 1
      continue
    if catalog_tags:
      tags_by_catalog[catalog.lower()] = catalog_tags
    elif _has_tags(records, catalog):
      # The query returns no rows, not an error, when the profile cannot read
      # the catalog, so the tags of the earlier run are kept.
      logging.warning(
          'No tags found for %s; keeping its tags from the earlier run. The'
          ' profile may lack privileges on the catalog.',
          catalog,
      )
    if governed_tag_keys is None:
      continue
    try:
      column_tags, column_tag_count = fetch_column_tags(
          catalog,
          warehouse_id=_WAREHOUSE_ID.value,
          profile=_PROFILE.value,
          governed_tag_keys=governed_tag_keys,
      )
    except TagFetchError as e:
      logging.warning('Column tags not dumped for %s: %s', catalog, e)
      continue
    if column_tag_count:
      # Even if every tag is governed: the profile can read the catalog, so
      # column tags of an earlier run that are gone now must be removed.
      column_tags_by_catalog[catalog.lower()] = column_tags
    elif _has_column_tags(records, catalog):
      logging.warning(
          'No column tags found for %s; keeping its column tags from the'
          ' earlier run. The profile may lack privileges on the catalog.',
          catalog,
      )
  if catalogs and failed_count == len(catalogs):
    logging.error(
        'Tags could not be fetched for any of the %d catalogs.', len(catalogs)
    )
    sys.exit(1)

  if governed_tag_keys is not None:
    _drop_governed_column_tags(records, governed_tag_keys)
  attach_tags_to_tables_jsonl(
      jsonl_path, records, tags_by_catalog, column_tags_by_catalog
  )


def entrypoint() -> None:
  """CLI entry point."""
  app.run(main)


if __name__ == '__main__':
  entrypoint()
