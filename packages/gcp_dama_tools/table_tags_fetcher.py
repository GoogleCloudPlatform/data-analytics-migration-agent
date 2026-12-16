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

"""Adds Unity Catalog table tags to tables-raw.jsonl.

Runs one SQL query per catalog against system.information_schema.table_tags.
"""

import collections
from collections.abc import Iterable, Mapping, Sequence
import json
import os
import pathlib
import shutil
import sys
import tempfile
import time
from typing import Any

from absl import app
from absl import flags
from absl import logging

from . import databricks_cli
from . import databricks_pagination

_TABLES_JSONL: flags.FlagHolder[str] = flags.DEFINE_string(
    'tables_jsonl',
    None,
    help='Path to tables-raw.jsonl to enrich with table tags.',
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
    help='Databricks SQL warehouse ID used to execute the tag query.',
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

_QUERY = (
    'SELECT schema_name, table_name, tag_name, tag_value'
    ' FROM system.information_schema.table_tags'
    ' WHERE catalog_name = :catalog'
    ' ORDER BY schema_name, table_name, tag_name'
)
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
  """The table tags could not be read."""


def _submit_tag_query(
    catalog: str, *, warehouse_id: str, profile: str
) -> dict[str, Any]:
  """Starts the tag query for `catalog` and returns the first response.

  Args:
    catalog: Unity Catalog name.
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
          'statement': _QUERY,
          # catalog_name is stored in lowercase and compared case-sensitively.
          'parameters': [{'name': 'catalog', 'value': catalog.lower()}],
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
    The (schema_name, table_name, tag_name, tag_value) rows of all chunks.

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
  try:
    response = _wait_for_tag_query(
        _submit_tag_query(catalog, warehouse_id=warehouse_id, profile=profile),
        profile=profile,
    )
  except databricks_cli.Error as err:
    raise TagFetchError(f'Tag query failed: {err}') from err
  return _group_tags_by_table(_read_result_rows(response, profile=profile))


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


def attach_tags_to_tables_jsonl(
    tables_jsonl_path: pathlib.Path,
    records: Sequence[dict[str, Any]],
    tags_by_catalog: Mapping[str, Mapping[str, dict[str, str]]],
) -> int:
  """Attaches fetched tags to the records and rewrites tables-raw.jsonl.

  Args:
    tables_jsonl_path: Path to tables-raw.jsonl.
    records: Records read from tables-raw.jsonl; updated in place.
    tags_by_catalog: Mapping of lowercase catalog_name to {'schema.table':
      {'tag_name': 'tag_value'}}. Records of catalogs that are not in it are
      left unchanged; in the other catalogs, tables without tags lose any `tags`
      left from an earlier run.

  Returns:
    Number of table records updated with tags.
  """
  updated_count = 0
  for record in records:
    catalog = str(record.get('catalog_name') or '').lower()
    if catalog not in tags_by_catalog:
      continue
    schema = str(record.get('schema_name') or '').lower()
    table = str(record.get('name') or '').lower()
    table_tags = tags_by_catalog[catalog].get(f'{schema}.{table}')
    if table_tags:
      record['tags'] = dict(table_tags)
      updated_count += 1
    else:
      record.pop('tags', None)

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


def main(argv: Sequence[str]) -> None:
  """CLI entry point for fetching table tags into tables-raw.jsonl."""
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

  tags_by_catalog: dict[str, Mapping[str, dict[str, str]]] = {}
  failed_count = 0
  for catalog in catalogs:
    try:
      catalog_tags = fetch_table_tags(
          catalog, warehouse_id=_WAREHOUSE_ID.value, profile=_PROFILE.value
      )
    except TagFetchError as e:
      logging.warning('Tags not dumped for %s: %s', catalog, e)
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
  if catalogs and failed_count == len(catalogs):
    logging.error(
        'Tags could not be fetched for any of the %d catalogs.', len(catalogs)
    )
    sys.exit(1)

  attach_tags_to_tables_jsonl(jsonl_path, records, tags_by_catalog)


def entrypoint() -> None:
  """CLI entry point."""
  app.run(main)


if __name__ == '__main__':
  entrypoint()
