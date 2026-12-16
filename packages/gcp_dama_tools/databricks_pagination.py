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

"""Reads every page of paginated Databricks REST API responses.

Databricks list endpoints (for example `/api/2.1/jobs/list`) return a single
page of results per call together with a `next_page_token`. Callers that only
read the first response silently drop the remaining results. The helpers in
this module keep requesting pages until the API stops returning a token and
merge the list fields of every page into a single response.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import Any, Protocol

NEXT_PAGE_TOKEN_KEY = "next_page_token"
PAGE_TOKEN_PARAM = "page_token"
_HAS_MORE_KEY = "has_more"
_DEFAULT_MAX_PAGES = 1000


class PaginationError(RuntimeError):
  """Raised when a paginated API response cannot be read completely."""


class DatabricksClient(Protocol):
  """Client exposing a Databricks `api_client` with a `do()` method.

  Matches `databricks.sdk.WorkspaceClient` structurally, without requiring
  databricks-sdk to be importable.
  """

  @property
  def api_client(self) -> Any:
    ...


def _next_page_token(
    page: Mapping[str, Any], next_token_key: str
) -> str | None:
  """Returns the token of the next page, or None if this is the last page."""
  if _HAS_MORE_KEY in page and not page[_HAS_MORE_KEY]:
    return None
  match page.get(next_token_key):
    case str() as token if token:
      return token
    case _:
      return None


def fetch_all_pages(
    fetch_page: Callable[[str | None], Mapping[str, Any]],
    *,
    list_keys: Sequence[str],
    max_pages: int = _DEFAULT_MAX_PAGES,
    next_token_key: str = NEXT_PAGE_TOKEN_KEY,
) -> dict[str, list[Any]]:
  """Fetches every page of a paginated response and merges its list fields.

  Args:
    fetch_page: Callable that takes a page token (None for the first page) and
      returns the decoded JSON response of that page.
    list_keys: Response fields holding the per-page items to merge.
    max_pages: Upper bound on the number of requests, guarding against APIs that
      never stop returning tokens.
    next_token_key: Response field holding the token of the next page, for
      example `next_chunk_internal_link` for SQL Statement Execution results.

  Returns:
    A dictionary mapping each key of `list_keys` to the items of all pages, in
    page order. Keys missing from every page map to an empty list.

  Raises:
    PaginationError: If the API repeats a page token or the last page is not
      reached within `max_pages` requests.
  """
  merged: dict[str, list[Any]] = {key: [] for key in list_keys}
  seen_tokens: set[str] = set()
  page_token: str | None = None
  for _ in range(max_pages):
    page = fetch_page(page_token)
    for key in list_keys:
      match page.get(key):
        case list() as items:
          merged[key].extend(items)
    page_token = _next_page_token(page, next_token_key)
    if page_token is None:
      return merged
    if page_token in seen_tokens:
      raise PaginationError(
          f"API returned the page token {page_token!r} more than once."
      )
    seen_tokens.add(page_token)
  raise PaginationError(
      f"Last page not reached after {max_pages} requests; results would be"
      " incomplete."
  )


def get_all_pages(
    client: DatabricksClient,
    *,
    path: str,
    list_keys: Sequence[str],
    query: Mapping[str, Any] | None = None,
    max_pages: int = _DEFAULT_MAX_PAGES,
) -> dict[str, list[Any]]:
  """Issues paginated GET requests through a Databricks WorkspaceClient.

  Args:
    client: Databricks WorkspaceClient.
    path: REST API path, without a query string.
    list_keys: Response fields holding the per-page items to merge.
    query: Query parameters sent with every request.
    max_pages: Upper bound on the number of requests.

  Returns:
    A dictionary mapping each key of `list_keys` to the items of all pages.

  Raises:
    PaginationError: If the last page cannot be reached.
  """
  base_query: dict[str, Any] = dict(query or {})

  def _fetch_page(page_token: str | None) -> Mapping[str, Any]:
    page_query = dict(base_query)
    if page_token:
      page_query[PAGE_TOKEN_PARAM] = page_token
    return client.api_client.do(method="GET", path=path, query=page_query)

  return fetch_all_pages(_fetch_page, list_keys=list_keys, max_pages=max_pages)
