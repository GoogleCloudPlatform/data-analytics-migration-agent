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

"""Thin wrappers for the Databricks REST APIs that the S0 skeleton reads.

`SkeletonApi` fetches jobs, clusters, policy compliance, DLT pipelines, global
init scripts, SQL warehouses and saved queries through any
`workspace_api.JsonClient`, following page tokens. It returns the raw JSON;
the S0 loader turns it into nodes and evidence (design §5.1).
"""

import base64
from collections.abc import Mapping
import urllib.parse

from . import json_values
from . import rest_retry
from . import workspace_api

_JOBS_LIST_PATH = "/api/2.2/jobs/list"
_JOBS_GET_PATH = "/api/2.2/jobs/get"
_CLUSTERS_LIST_PATH = "/api/2.1/clusters/list"
_CLUSTERS_GET_PATH = "/api/2.1/clusters/get"
_CLUSTER_COMPLIANCE_PATH = "/api/2.0/policies/clusters/get-compliance"
_JOB_COMPLIANCE_PATH = "/api/2.0/policies/jobs/get-compliance"
_PIPELINES_PATH = "/api/2.0/pipelines"
_GLOBAL_INIT_SCRIPTS_PATH = "/api/2.0/global-init-scripts"
_WAREHOUSE_CONFIG_PATH = "/api/2.0/sql/config/warehouses"
_WAREHOUSES_PATH = "/api/2.0/sql/warehouses"
_QUERIES_PATH = "/api/2.0/sql/queries"
# The largest `limit` of `jobs/list`; the default is 20.
_JOBS_PAGE_SIZE = "100"
# `jobs/get` and `jobs/list` return at most this many entries per job array;
# `jobs/get` pages through the rest with `page_token`.
_JOB_ARRAY_LIMIT = 100
_JOB_ARRAY_FIELDS = ("tasks", "job_clusters", "environments", "parameters")
_NEXT_PAGE_TOKEN = "next_page_token"


class SkeletonApi:
  """Fetches the raw JSON of the objects that the S0 skeleton loads.

  Every method raises `rest_retry.ApiError` if a request fails, and
  `rest_retry.PermanentApiError` if a list response is malformed or repeats a
  page token. `list_*` methods follow every page.
  """

  def __init__(self, client: workspace_api.JsonClient):
    """Initializes the API over `client`, which may be shared by threads."""
    self._client = client

  def list_jobs(self) -> list[dict[str, object]]:
    """Returns every job, with its first 100 tasks and job clusters."""
    return self._paginate(
        _JOBS_LIST_PATH,
        "jobs",
        {"expand_tasks": "true", "limit": _JOBS_PAGE_SIZE},
    )

  def get_job(self, job_id: str) -> dict[str, object]:
    """Returns job `job_id`, with each settings array merged across pages.

    `tasks`, `job_clusters`, `environments` and `parameters` hold at most 100
    entries per page; an array that is exhausted comes back empty on later
    pages. The result has no `next_page_token`.

    Args:
      job_id: The job ID.

    Returns:
      The `jobs/get` payload with the complete settings arrays.
    """
    job = self._client.get_json(_JOBS_GET_PATH, {"job_id": job_id})
    settings = dict(json_values.as_mapping(job.get("settings")))
    page = job
    seen_tokens: set[str] = set()
    while token := _next_token(page, seen_tokens, _JOBS_GET_PATH):
      page = self._client.get_json(
          _JOBS_GET_PATH, {"job_id": job_id, "page_token": token}
      )
      page_settings = json_values.as_mapping(page.get("settings"))
      for field in _JOB_ARRAY_FIELDS:
        if field in settings or field in page_settings:
          settings[field] = _entries(
              settings, field, _JOBS_GET_PATH
          ) + _entries(page_settings, field, _JOBS_GET_PATH)
    merged = {
        key: value for key, value in job.items() if key != _NEXT_PAGE_TOKEN
    }
    merged["settings"] = settings
    return merged

  def full_job(self, job: Mapping[str, object]) -> Mapping[str, object]:
    """Returns `job` from `list_jobs`, fetched in full if it was truncated.

    Args:
      job: A job of `list_jobs`.

    Returns:
      `job` itself, or the `get_job` payload when `job` has `has_more` set or
      at least 100 tasks.

    Raises:
      rest_retry.PermanentApiError: If a truncated job has no `job_id`.
    """
    tasks = json_values.as_list(
        json_values.as_mapping(job.get("settings")).get("tasks")
    )
    if len(tasks) < _JOB_ARRAY_LIMIT and not json_values.is_true(
        job.get("has_more")
    ):
      return job
    job_id = json_values.as_text(job.get("job_id"))
    if job_id is None:
      raise rest_retry.PermanentApiError(
          "Truncated job without a job_id", path=_JOBS_LIST_PATH
      )
    return self.get_job(job_id)

  def list_clusters(self) -> list[dict[str, object]]:
    """Returns every all-purpose and job cluster."""
    return self._paginate(_CLUSTERS_LIST_PATH, "clusters")

  def get_cluster(self, cluster_id: str) -> dict[str, object]:
    """Returns cluster `cluster_id`."""
    return self._client.get_json(_CLUSTERS_GET_PATH, {"cluster_id": cluster_id})

  def cluster_compliance(self, cluster_id: str) -> dict[str, object]:
    """Returns the policy compliance of cluster `cluster_id`."""
    return self._client.get_json(
        _CLUSTER_COMPLIANCE_PATH, {"cluster_id": cluster_id}
    )

  def job_compliance(self, job_id: str) -> dict[str, object]:
    """Returns the policy compliance of the job clusters of job `job_id`."""
    return self._client.get_json(_JOB_COMPLIANCE_PATH, {"job_id": job_id})

  def list_pipelines(self) -> list[dict[str, object]]:
    """Returns the status of every DLT pipeline."""
    return self._paginate(_PIPELINES_PATH, "statuses")

  def get_pipeline(self, pipeline_id: str) -> dict[str, object]:
    """Returns DLT pipeline `pipeline_id`, with its `spec`."""
    return self._client.get_json(_object_path(_PIPELINES_PATH, pipeline_id))

  def list_global_init_scripts(self) -> list[dict[str, object]]:
    """Returns the global init scripts, without their text."""
    return self._paginate(_GLOBAL_INIT_SCRIPTS_PATH, "scripts")

  def get_global_init_script(self, script_id: str) -> dict[str, object]:
    """Returns global init script `script_id`, with `script` decoded to text.

    Args:
      script_id: The script ID.

    Returns:
      The payload, with the base64 `script` replaced by its UTF-8 text.

    Raises:
      rest_retry.PermanentApiError: If `script` is missing or is not
        base64-encoded UTF-8.
    """
    api_path = _object_path(_GLOBAL_INIT_SCRIPTS_PATH, script_id)
    payload = self._client.get_json(api_path)
    encoded = payload.get("script")
    if not isinstance(encoded, str):
      raise rest_retry.PermanentApiError(
          f"Corrupt global init script {script_id}: no script", path=api_path
      )
    try:
      text = base64.b64decode(encoded, validate=True).decode("utf-8")
    except ValueError as error:  # binascii.Error or UnicodeDecodeError.
      raise rest_retry.PermanentApiError(
          f"Corrupt global init script {script_id}: {error}", path=api_path
      ) from error
    return {**payload, "script": text}

  def warehouse_config(self) -> dict[str, object]:
    """Returns the workspace-wide SQL warehouse configuration."""
    return self._client.get_json(_WAREHOUSE_CONFIG_PATH)

  def list_warehouses(self) -> list[dict[str, object]]:
    """Returns every SQL warehouse."""
    return self._paginate(_WAREHOUSES_PATH, "warehouses")

  def list_queries(self) -> list[dict[str, object]]:
    """Returns every saved query."""
    return self._paginate(_QUERIES_PATH, "results")

  def get_query(self, query_id: str) -> dict[str, object]:
    """Returns saved query `query_id`, with its `query_text`."""
    return self._client.get_json(_object_path(_QUERIES_PATH, query_id))

  def _paginate(
      self, path: str, key: str, params: Mapping[str, str] | None = None
  ) -> list[dict[str, object]]:
    """Returns the `key` entries of every page of `GET <path>`.

    Args:
      path: The API path.
      key: The field of each page that holds its entries.
      params: The query parameters of every page.

    Returns:
      The entries of all pages, in order.
    """
    entries: list[dict[str, object]] = []
    page_params = dict(params or {})
    seen_tokens: set[str] = set()
    while True:
      payload = self._client.get_json(path, page_params)
      entries += _entries(payload, key, path)
      token = _next_token(payload, seen_tokens, path)
      if token is None:
        return entries
      page_params = {**(params or {}), "page_token": token}


def _entries(
    payload: Mapping[str, object], key: str, path: str
) -> list[dict[str, object]]:
  """Returns the JSON objects in `payload[key]`; a missing key gives none.

  Args:
    payload: A response, or a part of one.
    key: The field that holds a list of JSON objects.
    path: The API path, for the error.

  Returns:
    The objects, in order.

  Raises:
    rest_retry.PermanentApiError: If `payload[key]` is not a list of objects.
  """
  entries = payload.get(key, [])
  if not isinstance(entries, list) or not all(
      isinstance(entry, dict) for entry in entries
  ):
    raise rest_retry.PermanentApiError(
        f"Malformed {key!r} in the response", path=path
    )
  return entries


def _next_token(
    payload: Mapping[str, object], seen_tokens: set[str], path: str
) -> str | None:
  """Returns the `next_page_token` of `payload`, or None on the last page.

  `workspace_api.WorkspaceApi.list_repos` follows tokens the same way (but
  sends them as `next_page_token`); keep the two in sync.

  Args:
    payload: A response.
    seen_tokens: The tokens already followed; the new token is added.
    path: The API path, for the error.

  Returns:
    The token of the next page, or None.

  Raises:
    rest_retry.PermanentApiError: If the token was already followed.
  """
  token = payload.get(_NEXT_PAGE_TOKEN)
  if not isinstance(token, str) or not token:
    return None
  if token in seen_tokens:
    raise rest_retry.PermanentApiError(
        f"Response repeats page token {token!r}", path=path
    )
  seen_tokens.add(token)
  return token


def _object_path(collection_path: str, object_id: str) -> str:
  """Returns the API path of one object, with its ID escaped."""
  return f"{collection_path}/{urllib.parse.quote(object_id, safe='')}"
