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

"""Authenticated, rate-limited and retrying REST client for Databricks.

`RestClient` sends GET requests to one workspace. Every attempt waits for the
shared `rest_retry.RateLimiter`, and transient failures (429, 5xx, connection
errors) are retried by `rest_retry.call_with_retry`. A 401 refreshes the token
once.

`ProfileTokenProvider` reads the bearer token of a `~/.databrickscfg` profile.
Profiles without a `token` (OAuth or CLI logins) fall back to
`databricks auth token --profile <name>`. The profile parsing is ported from
the `dbx-dumper` tool (`config.py`); the CLI fallback is new.
"""

from collections.abc import Callable, Mapping
import configparser
import dataclasses
import datetime
import http
import json
import os
import pathlib
import random
import shlex
import ssl
import subprocess
import threading
import time
import types
from typing import Protocol
import urllib.parse

import requests
from requests import adapters
from requests import auth
from requests import certs

from . import rest_retry

_DEFAULT_CONFIG_PATH = "~/.databrickscfg"
# Overrides the default config path, as in the Databricks CLI and SDK.
_CONFIG_FILE_ENV = "DATABRICKS_CONFIG_FILE"
# Disables configparser's magic `[DEFAULT]` section: the Databricks CLI writes
# `[DEFAULT]` as an ordinary profile, which configparser would otherwise hide
# and graft onto every other profile.
_NO_DEFAULT_SECTION = "\x00code_lineage_no_default_section"
_CLI_TIMEOUT_S = 60.0
# A CLI token is refreshed this long before its expiry.
_TOKEN_EXPIRY_MARGIN_S = 60.0
# How much of a non-JSON error body goes into an error message.
_MAX_ERROR_BODY_CHARS = 500
# `requests` errors for a connection that failed, timed out or dropped while
# the body was read; every other `requests.RequestException` is permanent.
# `requests.ConnectionError` subclasses for a local TLS or proxy setup problem,
# which retrying does not fix.
_PERMANENT_CONNECTION_ERRORS = (
    requests.exceptions.SSLError,
    requests.exceptions.ProxyError,
)
_TRANSIENT_REQUESTS_ERRORS = (
    requests.ConnectionError,
    requests.Timeout,
    requests.exceptions.ChunkedEncodingError,
    requests.exceptions.ContentDecodingError,
)
# The TLS 1.2 cipher suites allowed: forward secret (ECDHE or DHE) and AEAD
# (AES-GCM or ChaCha20-Poly1305). `SSLContext.set_ciphers` only affects TLS 1.2
# and older, so the TLS 1.3 suites, all forward secret and AEAD, stay enabled.
_TLS12_PFS_AEAD_CIPHERS = ":".join((
    "ECDHE-ECDSA-AES256-GCM-SHA384",
    "ECDHE-RSA-AES256-GCM-SHA384",
    "ECDHE-ECDSA-CHACHA20-POLY1305",
    "ECDHE-RSA-CHACHA20-POLY1305",
    "ECDHE-ECDSA-AES128-GCM-SHA256",
    "ECDHE-RSA-AES128-GCM-SHA256",
    "DHE-RSA-AES256-GCM-SHA384",
    "DHE-RSA-CHACHA20-POLY1305",
    "DHE-RSA-AES128-GCM-SHA256",
))


@dataclasses.dataclass(frozen=True)
class Response:
  """One HTTP response.

  Attributes:
    status: The HTTP status code.
    headers: The response headers. Names may be in any case; look them up with
      `header()`.
    body: The raw response body.
  """

  status: int
  headers: Mapping[str, str]
  body: bytes

  def header(self, name: str) -> str | None:
    """Returns header `name`, matched case-insensitively, or None if absent."""
    wanted = name.lower()
    return next(
        (value for key, value in self.headers.items() if key.lower() == wanted),
        None,
    )


class Transport(Protocol):
  """Sends one HTTP GET request."""

  def get(
      self,
      url: str,
      *,
      headers: Mapping[str, str],
      params: Mapping[str, str] | None,
      timeout_s: float,
  ) -> Response:
    """Returns the response, whatever its status.

    Args:
      url: The full request URL.
      headers: The request headers.
      params: Query parameters, if any.
      timeout_s: Timeout of the request.

    Raises:
      rest_retry.TransientApiError: If no response arrived (connection error,
        timeout, or a connection dropped while reading the body).
      rest_retry.PermanentApiError: If the request cannot be sent at all (for
        example an invalid URL), or the URL does not use https.
    """
    ...


def _tls_context() -> ssl.SSLContext:
  """Returns a new client context for TLS 1.2+ with PFS AEAD ciphers only.

  Certificates are trusted if they chain to the OS trust store or to the CA
  bundle of `requests` (certifi). The bundle is loaded here because `requests`
  does not pass it to urllib3 for an adapter with its own `ssl_context`.
  """
  context = ssl.create_default_context()
  context.load_verify_locations(cafile=certs.where())
  context.minimum_version = ssl.TLSVersion.TLSv1_2
  context.options |= ssl.OP_NO_COMPRESSION
  context.verify_mode = ssl.CERT_REQUIRED
  context.check_hostname = True
  context.set_ciphers(_TLS12_PFS_AEAD_CIPHERS)
  return context


class _HeaderAuth(auth.AuthBase):
  """Keeps the caller's `Authorization` header.

  Passing any `auth` stops `requests` from replacing the header with
  credentials from `~/.netrc`.
  """

  def __init__(self, authorization: str | None):
    """Initializes the auth with the header value to keep, if any."""
    self._authorization = authorization

  def __call__(
      self, request: requests.PreparedRequest
  ) -> requests.PreparedRequest:
    if self._authorization is not None and request.headers is not None:
      request.headers["Authorization"] = self._authorization
    return request


class _TlsAdapter(adapters.HTTPAdapter):
  """An `HTTPAdapter` that allows only TLS 1.2+ with PFS AEAD ciphers.

  The package also ships as a pure-Python distribution that relies on the
  host's Python and OpenSSL, whose defaults may still allow older protocols or
  weaker ciphers. So every pool manager and proxy manager of this adapter uses
  the adapter's own `_tls_context()`. Certificate verification stays on: urllib3
  sets the context's `verify_mode` from the `cert_reqs` that `requests` passes,
  which is `CERT_REQUIRED` because `RequestsTransport` does not disable
  `verify`.
  """

  def __init__(self, *, pool_connections: int, pool_maxsize: int) -> None:
    """Initializes the adapter; arguments go to `HTTPAdapter`."""
    # Set first: `HTTPAdapter.__init__` calls `init_poolmanager`.
    self._ssl_context = _tls_context()
    super().__init__(
        pool_connections=pool_connections, pool_maxsize=pool_maxsize
    )

  def init_poolmanager(
      self,
      connections: int,
      maxsize: int,
      block: bool = adapters.DEFAULT_POOLBLOCK,
      **pool_kwargs: object,
  ) -> None:
    """See base class."""
    # Overwritten rather than defaulted, so the context cannot be swapped out.
    pool_kwargs["ssl_context"] = self._ssl_context
    super().init_poolmanager(connections, maxsize, block=block, **pool_kwargs)

  def proxy_manager_for(
      self, proxy: str, **proxy_kwargs: object
  ) -> adapters.PoolManager:
    """See base class."""
    proxy_kwargs["ssl_context"] = self._ssl_context
    return super().proxy_manager_for(proxy, **proxy_kwargs)


class RequestsTransport:
  """A `Transport` over one pooled `requests.Session`.

  Redirects are not followed: on a redirect `requests` would drop the bearer
  token or apply `~/.netrc` credentials, and the Databricks REST API does not
  redirect. Only https URLs are sent, over TLS 1.2 or later with forward-secret
  AEAD ciphers.
  """

  def __init__(
      self, *, pool_size: int = 8, session: requests.Session | None = None
  ):
    """Initializes the transport.

    Args:
      pool_size: Connections kept per host; set it to the number of worker
        threads that share this transport.
      session: The session to send through; None means a new one.
    """
    self._session = requests.Session() if session is None else session
    adapter = _TlsAdapter(pool_connections=pool_size, pool_maxsize=pool_size)
    self._session.mount("https://", adapter)

  def __enter__(self) -> "RequestsTransport":
    return self

  def __exit__(
      self,
      exc_type: type[BaseException] | None,
      exc_value: BaseException | None,
      traceback: types.TracebackType | None,
  ) -> None:
    self.close()

  def close(self) -> None:
    """Closes the session and its pooled connections."""
    self._session.close()

  def get(
      self,
      url: str,
      *,
      headers: Mapping[str, str],
      params: Mapping[str, str] | None,
      timeout_s: float,
  ) -> Response:
    """See base class."""
    if urllib.parse.urlsplit(url).scheme != "https":
      # Never send the bearer token in cleartext.
      raise rest_retry.PermanentApiError(
          f"Refusing non-https URL: {url!r}", path=url
      )
    try:
      response = self._session.get(
          url,
          headers=dict(headers),
          params=None if params is None else dict(params),
          timeout=timeout_s,
          auth=_HeaderAuth(headers.get("Authorization")),
          allow_redirects=False,
      )
    except _PERMANENT_CONNECTION_ERRORS as error:
      raise rest_retry.PermanentApiError(
          f"{type(error).__name__}: {error}", path=url
      ) from error
    except _TRANSIENT_REQUESTS_ERRORS as error:
      raise rest_retry.TransientApiError(
          f"{type(error).__name__}: {error}", path=url
      ) from error
    except requests.RequestException as error:
      raise rest_retry.PermanentApiError(
          f"{type(error).__name__}: {error}", path=url
      ) from error
    return Response(response.status_code, response.headers, response.content)


class TokenProvider(Protocol):
  """Supplies the bearer token for one workspace."""

  def token(self) -> str:
    """Returns a token that is valid now."""
    ...

  def invalidate(self, stale_token: str) -> None:
    """Drops the cached token if it is still `stale_token`.

    Several threads can get a 401 for the same stale token; only the first
    invalidation drops it, so the token is fetched once.

    Args:
      stale_token: The token that the server rejected.
    """
    ...


class ProfileTokenProvider:
  """Thread-safe `TokenProvider` for one `~/.databrickscfg` profile.

  A `token` in the profile is used as is. Otherwise the token comes from
  `databricks auth token --profile <name>` and is cached until
  `_TOKEN_EXPIRY_MARGIN_S` before its expiry (or until the expiry itself, for
  a token that arrives with less time left than that).
  """

  def __init__(
      self,
      profile: str,
      *,
      config_path: str | None = None,
      run: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
      clock: Callable[[], float] = time.time,
  ):
    """Initializes the provider; nothing is read until `token()`.

    Args:
      profile: The profile (section) name in the config file.
      config_path: The Databricks config file; `~` is expanded. None means
        `$DATABRICKS_CONFIG_FILE` if set, else `~/.databrickscfg`.
      run: Runs the Databricks CLI, like `subprocess.run`; injectable for tests.
      clock: Current time in seconds since the epoch; injectable for tests.
    """
    self._profile = profile
    self._config_path = pathlib.Path(
        config_path or os.environ.get(_CONFIG_FILE_ENV) or _DEFAULT_CONFIG_PATH
    ).expanduser()
    self._run = run
    self._clock = clock
    self._lock = threading.Lock()
    self._token: str | None = None
    # When the cached token is fetched again; None means never.
    self._refresh_at: float | None = None

  def token(self) -> str:
    """Returns the cached token, or fetches a new one.

    Raises:
      rest_retry.PermanentApiError: If the config file or profile is missing or
        unreadable, or the CLI fails or prints no token.
    """
    with self._lock:
      token = self._token
      if token is None or self._expired():
        token, expires_at = self._fetch()
        self._token = token
        self._refresh_at = self._refresh_deadline(expires_at)
      return token

  def invalidate(self, stale_token: str) -> None:
    """See base class."""
    with self._lock:
      if self._token == stale_token:
        self._token = None
        self._refresh_at = None

  def _expired(self) -> bool:
    return self._refresh_at is not None and self._clock() >= self._refresh_at

  def _refresh_deadline(self, expires_at: float | None) -> float | None:
    """Returns when to refresh a token that expires at `expires_at`."""
    if expires_at is None:
      return None
    early = expires_at - _TOKEN_EXPIRY_MARGIN_S
    # A token with less than the margin left is kept until it expires, so
    # that every call does not rerun the CLI.
    return early if early > self._clock() else expires_at

  def _fetch(self) -> tuple[str, float | None]:
    profile_token = self._read_profile().get("token")
    if profile_token:
      return profile_token, None
    return self._token_from_cli()

  def _read_profile(self) -> configparser.SectionProxy:
    """Returns this provider's section of the config file."""
    try:
      text = self._config_path.read_text(encoding="utf-8-sig")
    except FileNotFoundError as error:
      raise rest_retry.PermanentApiError(
          f"Databricks config not found at {self._config_path}"
      ) from error
    except (OSError, UnicodeDecodeError) as error:
      raise rest_retry.PermanentApiError(
          f"Cannot read Databricks config {self._config_path}: {error}"
      ) from error
    # Databricks config values are literal: no `%` interpolation.
    parser = configparser.ConfigParser(
        default_section=_NO_DEFAULT_SECTION, interpolation=None
    )
    try:
      parser.read_string(text, source=str(self._config_path))
    except configparser.Error as error:
      raise rest_retry.PermanentApiError(
          f"Cannot parse Databricks config {self._config_path}: {error}"
      ) from error
    if not parser.has_section(self._profile):
      raise rest_retry.PermanentApiError(
          f"Profile {self._profile!r} not found in {self._config_path}"
      )
    return parser[self._profile]

  def _token_from_cli(self) -> tuple[str, float | None]:
    """Returns the CLI's token for this profile and its expiry, if known."""
    command = ["databricks", "auth", "token", "--profile", self._profile]
    command_text = shlex.join(command)
    try:
      result = self._run(
          command,
          capture_output=True,
          text=True,
          check=False,
          timeout=_CLI_TIMEOUT_S,
          # The CLI must read the same config file as this provider.
          env={**os.environ, _CONFIG_FILE_ENV: str(self._config_path)},
      )
    except (OSError, subprocess.TimeoutExpired) as error:
      raise rest_retry.PermanentApiError(
          f"Cannot run `{command_text}`: {error}"
      ) from error
    stderr = result.stderr.strip()
    if result.returncode != 0:
      raise rest_retry.PermanentApiError(
          f"`{command_text}` failed (exit {result.returncode}): {stderr}"
      )
    payload = _json_object(result.stdout) or {}
    access_token = payload.get("access_token")
    if not isinstance(access_token, str) or not access_token:
      # stdout is left out on purpose: it may hold a partial token.
      raise rest_retry.PermanentApiError(
          f"`{command_text}` printed no access_token: {stderr}"
      )
    return access_token, _parse_expiry(payload.get("expiry"))


def _parse_expiry(value: object) -> float | None:
  """Returns an RFC 3339 expiry as epoch seconds, or None if unparseable."""
  if not isinstance(value, str):
    return None
  try:
    # Accepts Go's nanosecond fractions (truncated to microseconds) and "Z".
    expiry = datetime.datetime.fromisoformat(value)
  except ValueError:
    return None
  if expiry.tzinfo is None:
    expiry = expiry.replace(tzinfo=datetime.timezone.utc)
  return expiry.timestamp()


class RestClient:
  """Sends authenticated GET requests to one Databricks workspace."""

  def __init__(
      self,
      host: str,
      token_provider: TokenProvider,
      *,
      rate_limiter: rest_retry.RateLimiter,
      retry_policy: rest_retry.RetryPolicy,
      transport: Transport,
      timeout_s: float = 60.0,
      sleep: Callable[[float], None] = time.sleep,
      rng: random.Random | None = None,
  ):
    """Initializes the client.

    Args:
      host: The workspace URL or bare hostname, e.g.
        `adb-1.2.azuredatabricks.net`.
      token_provider: Supplies the bearer token.
      rate_limiter: Acquired once per HTTP attempt; share one per workspace.
      retry_policy: How transient failures are retried.
      transport: Sends the HTTP requests.
      timeout_s: Timeout of one HTTP attempt.
      sleep: Sleeps between retries; injectable for tests.
      rng: Source of the retry jitter; None means an unseeded `random.Random`.

    Raises:
      ValueError: If `host` has a scheme other than `https://`.
    """
    host = host.strip().rstrip("/")
    if "://" not in host:
      host = f"https://{host}"
    if not host.startswith("https://"):
      # Never send the bearer token in cleartext.
      raise ValueError(f"Databricks host must use https: {host!r}")
    self._base_url = host
    self._token_provider = token_provider
    self._rate_limiter = rate_limiter
    self._retry_policy = retry_policy
    self._transport = transport
    self._timeout_s = timeout_s
    self._sleep = sleep
    self._rng = rng

  def get_json(
      self, path: str, params: Mapping[str, str] | None = None
  ) -> dict[str, object]:
    """Sends `GET <host><path>` and returns the JSON object it answers.

    Args:
      path: The API path, e.g. `/api/2.0/workspace/list`.
      params: Query parameters, if any.

    Returns:
      The decoded JSON object. Its values are untyped; callers check the fields
      they read.

    Raises:
      rest_retry.TransientApiError: If transient failures used up the retries.
      rest_retry.PermanentApiError: On a permanent failure, a second 401, or a
        response that is not a JSON object.
    """
    response = rest_retry.call_with_retry(
        lambda: self._attempt(path, params),
        policy=self._retry_policy,
        sleep=self._sleep,
        rng=self._rng,
    )
    payload = _json_object(response.body)
    if payload is None:
      raise rest_retry.PermanentApiError(
          "Response is not a JSON object", status=response.status, path=path
      )
    return payload

  def _attempt(self, path: str, params: Mapping[str, str] | None) -> Response:
    """Sends one request, refreshing the token once on a 401."""
    token = self._token_provider.token()
    response = self._send(path, params, token)
    if response.status == http.HTTPStatus.UNAUTHORIZED:
      self._token_provider.invalidate(token)
      response = self._send(path, params, self._token_provider.token())
    if not 200 <= response.status < 300:
      raise _api_error(path, response)
    return response

  def _send(
      self, path: str, params: Mapping[str, str] | None, token: str
  ) -> Response:
    """Sends one rate-limited HTTP request with `token`."""
    self._rate_limiter.acquire()
    try:
      return self._transport.get(
          f"{self._base_url}/{path.lstrip('/')}",
          headers={"Authorization": f"Bearer {token}"},
          params=params,
          timeout_s=self._timeout_s,
      )
    except rest_retry.ApiError as error:
      # Transports report the full URL; errors name the API path.
      error.path = path
      raise


def _api_error(path: str, response: Response) -> rest_retry.ApiError:
  """Builds the error for a non-2xx response from its Databricks error body."""
  text = response.body.decode("utf-8", errors="replace")
  payload = _json_object(text) or {}
  error_code = payload.get("error_code")
  message = payload.get("message")
  if not isinstance(message, str) or not message:
    message = text.strip()[:_MAX_ERROR_BODY_CHARS] or "no response body"
  error_class = rest_retry.classify_status(response.status)
  return error_class(
      message,
      status=response.status,
      path=path,
      error_code=error_code if isinstance(error_code, str) else None,
      retry_after_s=rest_retry.parse_retry_after(
          response.header("Retry-After")
      ),
  )


def _json_object(text: str | bytes) -> dict[str, object] | None:
  """Returns `text` decoded as a JSON object, or None if it is not one."""
  try:
    payload = json.loads(text)
  except ValueError:
    return None
  return payload if isinstance(payload, dict) else None
