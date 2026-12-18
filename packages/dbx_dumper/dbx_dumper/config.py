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

"""Reads `~/.databrickscfg` directly.

The old scripts shelled out to `databricks auth profiles -o json`. The tool is
shipped to customers who install only our wheel, so the CLI cannot be assumed
to exist. The file format is plain INI, so `configparser` is sufficient and
removes the dependency entirely.

Profiles carry their credential material rather than just their name, because
one credential can be valid for more than one host. An account-level service
principal authenticates to the account API *and* to every workspace it has been
added to, using the same client id and secret against a different host, which
is what lets a customer configure one profile instead of one per workspace.
`Credential` is that resolved answer: which host, and what to authenticate with.
"""

from __future__ import annotations

import configparser
import dataclasses
import os
import pathlib
import urllib.parse

from . import errors

_DEFAULT_CONFIG_PATH = "~/.databrickscfg"
_ACCOUNTS_HOST_PREFIX = "accounts."

# Environment variables the Databricks SDK itself honours. Read here too so a
# CI job or container can run with no file on disk at all.
_ENV_HOST = "DATABRICKS_HOST"
_ENV_ACCOUNT_ID = "DATABRICKS_ACCOUNT_ID"
_ENV_CLIENT_ID = "DATABRICKS_CLIENT_ID"
_ENV_CLIENT_SECRET = "DATABRICKS_CLIENT_SECRET"
_ENV_TOKEN = "DATABRICKS_TOKEN"
_ENV_PROFILE_NAME = "(environment)"

# How much of a client id to show when naming a principal in the console. Enough
# to tell two service principals apart in a log, not enough to be a credential.
_PRINCIPAL_DIGEST_LEN = 8

# A section name that cannot occur in a real `~/.databrickscfg`, used to disable
# `configparser`'s magic `[DEFAULT]` section. See `load_profiles`.
_NO_DEFAULT_SECTION = "\x00dbx_dumper_no_default_section"


def normalize_host(host: str) -> str:
  """Reduces a host URL or bare hostname to a comparable netloc.

  Args:
    host: A URL such as `https://adb-123.4.azuredatabricks.net/`, or a bare
      hostname.

  Returns:
    The lowercased netloc, or an empty string if `host` is empty.
  """
  if not host:
    return ""
  stripped = host.strip().lower()
  url = stripped if "://" in stripped else f"https://{stripped}"
  return urllib.parse.urlparse(url).netloc


@dataclasses.dataclass(frozen=True)
class Credential:
  """How to authenticate to one host.

  Two shapes, distinguished by `borrowed_from`:

  * **Native** -- the host has a profile of its own, and the SDK is handed the
    profile name so that whatever it contains (a PAT, a CLI login, an SP) is
    honoured without this tool having to understand it.
  * **Borrowed** -- the host has no profile, and an account profile's OAuth
    credentials are used against it explicitly. Only possible for credentials
    that are not bound to the host that issued them; see
    `Profile.is_host_independent`.
  """

  host: str
  profile: str | None = None
  client_id: str | None = None
  client_secret: str | None = dataclasses.field(default=None, repr=False)
  azure_tenant_id: str | None = None
  # Name of the profile the credentials came from, when they were not this
  # host's own. Presence of this is what makes the credential "borrowed".
  borrowed_from: str | None = None

  @property
  def is_borrowed(self) -> bool:
    """Whether these credentials belong to a different host's profile."""
    return self.borrowed_from is not None

  @property
  def key(self) -> str:
    """A stable cache key, so one client is built per distinct target."""
    if self.is_borrowed:
      return f"{normalize_host(self.host)}@{self.borrowed_from}"
    return f"profile:{self.profile}"

  @property
  def principal(self) -> str | None:
    """A short, non-secret identifier for the authenticating principal."""
    client_id = self.client_id
    if not client_id:
      return None
    return f"service principal {client_id[:_PRINCIPAL_DIGEST_LEN]}…"

  def describe(self) -> str:
    """Names this credential for the console.

    The tool has to say which credential it used for each workspace: with one
    service principal covering an entire account, "it worked" and "it worked
    for the workspace I expected" stop being the same statement.

    Returns:
      A short human-readable description.
    """
    if not self.is_borrowed:
      return f"profile {self.profile!r}"
    principal = self.principal
    origin = f"account credential from profile {self.borrowed_from!r}"
    return f"{origin} ({principal})" if principal else origin


@dataclasses.dataclass(frozen=True)
class Profile:
  """One `[section]` of `~/.databrickscfg`."""

  name: str
  host: str
  account_id: str | None = None
  token: str | None = dataclasses.field(default=None, repr=False)
  client_id: str | None = None
  client_secret: str | None = dataclasses.field(default=None, repr=False)
  azure_client_id: str | None = None
  azure_client_secret: str | None = dataclasses.field(default=None, repr=False)
  azure_tenant_id: str | None = None
  auth_type: str | None = None

  @property
  def netloc(self) -> str:
    """The profile host reduced to a comparable netloc."""
    return normalize_host(self.host)

  @property
  def is_account(self) -> bool:
    """Whether this profile addresses the account API rather than a workspace.

    A profile is account-level if its host is an `accounts.*` control-plane
    URL, or if it has no host and carries an `account_id`. A profile with a
    workspace host is a workspace profile even when it also carries
    `account_id` (which `databricks auth login` writes automatically).
    """
    if self.netloc:
      return self.netloc.startswith(_ACCOUNTS_HOST_PREFIX)
    return bool(self.account_id)

  @property
  def is_host_independent(self) -> bool:
    """Whether these credentials can be presented to a host other than `host`.

    True only for OAuth machine-to-machine credentials -- a service principal's
    client id and secret -- which are exchanged for a token scoped to whatever
    host they are sent to. An account-level service principal therefore reaches
    every workspace it has been added to.

    False for everything else, and deliberately so:

    * A personal access token is minted *by* one workspace and is meaningless
      anywhere else.
    * A browser/CLI login (`auth_type = databricks-cli`) caches a token per
      host; the account token is not a workspace token.

    This is what makes borrowing safe to do without asking. The population it
    changes behaviour for is exactly the population for which it works, so a
    customer using per-workspace tokens today sees no change at all.
    """
    if self.client_id and self.client_secret:
      return True
    return bool(self.azure_client_id and self.azure_client_secret)

  def own_credential(self) -> Credential:
    """Returns the credential for this profile's own host."""
    return Credential(
        host=self.host,
        profile=self.name,
        client_id=self.client_id or self.azure_client_id,
    )

  def credential_for(self, host: str) -> Credential | None:
    """Returns a credential addressing `host` with this profile's secrets.

    Args:
      host: The workspace host to authenticate to.

    Returns:
      A borrowed credential, or None when these credentials are bound to the
      host that issued them.
    """
    if not self.is_host_independent:
      return None
    return Credential(
        host=host,
        client_id=self.client_id or self.azure_client_id,
        client_secret=self.client_secret or self.azure_client_secret,
        azure_tenant_id=self.azure_tenant_id,
        borrowed_from=self.name,
    )


def config_path(override: str | None = None) -> pathlib.Path:
  """Resolves the config file path, honouring `DATABRICKS_CONFIG_FILE`."""
  if override:
    return pathlib.Path(override).expanduser()
  env = os.environ.get("DATABRICKS_CONFIG_FILE")
  if env:
    return pathlib.Path(env).expanduser()
  return pathlib.Path(_DEFAULT_CONFIG_PATH).expanduser()


def profile_from_env() -> Profile | None:
  """Builds a profile from `DATABRICKS_*` environment variables.

  The SDK reads these itself, but this tool resolves credentials before it
  builds any client -- it has to decide which credential covers which host --
  so it has to see them too. Without this, the single-service-principal setup
  would still require a file on disk purely so the tool had something to read.

  Returns:
    The profile, or None when the environment does not define a host.
  """
  host = os.environ.get(_ENV_HOST)
  if not host:
    return None
  return Profile(
      name=_ENV_PROFILE_NAME,
      host=host,
      account_id=os.environ.get(_ENV_ACCOUNT_ID) or None,
      token=os.environ.get(_ENV_TOKEN) or None,
      client_id=os.environ.get(_ENV_CLIENT_ID) or None,
      client_secret=os.environ.get(_ENV_CLIENT_SECRET) or None,
  )


def load_profiles(path: str | None = None) -> list[Profile]:
  """Loads every profile from the Databricks config file.

  Args:
    path: Optional explicit path. Defaults to `DATABRICKS_CONFIG_FILE` or
      `~/.databrickscfg`.

  Returns:
    Profiles in file order, or a single profile synthesised from the
    environment when there is no config file.

  Raises:
    ConfigError: If the file is missing and the environment defines nothing,
      or if the file cannot be parsed.
  """
  resolved = config_path(path)
  if not resolved.exists():
    # An explicit --config_file that does not exist is a typo, not an
    # invitation to fall back to the environment and dump something else.
    if path is None:
      from_env = profile_from_env()
      if from_env is not None:
        return [from_env]
    raise errors.ConfigError(
        f"Databricks config not found at {resolved}. Run `databricks"
        " configure`, create the file manually, or set DATABRICKS_HOST with"
        " either DATABRICKS_TOKEN or DATABRICKS_CLIENT_ID and"
        " DATABRICKS_CLIENT_SECRET."
    )

  # `configparser` treats `[DEFAULT]` as a magic section: it is absent from
  # `sections()` and every one of its keys is inherited by every other section.
  # The Databricks CLI writes `[DEFAULT]` as an ordinary profile, so leaving the
  # default behaviour in place both hides that profile and silently grafts its
  # host and credentials onto every sibling. Naming the default section
  # something unwritable disables the mechanism entirely. Values are literal,
  # as the Databricks CLI writes them: with `%` interpolation, a secret holding
  # `%` fails to load with an error that quotes the rest of the secret.
  parser = configparser.ConfigParser(
      default_section=_NO_DEFAULT_SECTION, interpolation=None
  )
  try:
    parser.read(resolved, encoding="utf-8-sig")
  except configparser.MissingSectionHeaderError as e:
    # This error and `ParsingError` quote the offending lines, which can hold a
    # token, so only line numbers are reported and the error is not chained.
    raise errors.ConfigError(
        f"Failed to parse {resolved}: line {e.lineno} comes before the first"
        " [profile] header."
    ) from None
  except configparser.ParsingError as e:
    line_numbers = ", ".join(str(lineno) for lineno, _ in e.errors)
    noun = "line" if len(e.errors) == 1 else "lines"
    raise errors.ConfigError(
        f"Failed to parse {resolved}: invalid syntax on {noun} {line_numbers}"
        " (expected a [profile] header or a `key = value` setting)."
    ) from None
  except configparser.Error as e:
    raise errors.ConfigError(f"Failed to parse {resolved}: {e}") from e
  except UnicodeDecodeError as e:
    # `str(e)` and `from None`: `repr(e)` and `e.object` carry the raw bytes of
    # the 8 KiB chunk being decoded (the whole file for typical configs).
    raise errors.ConfigError(
        f"{resolved} is not valid UTF-8: {e}. Re-save the file as UTF-8, or"
        " recreate it with `databricks configure`."
    ) from None

  profiles = []
  for section in parser.sections():
    values = parser[section]
    profiles.append(
        Profile(
            name=section,
            host=values.get("host", ""),
            account_id=values.get("account_id") or None,
            token=values.get("token") or None,
            client_id=values.get("client_id") or None,
            client_secret=values.get("client_secret") or None,
            azure_client_id=values.get("azure_client_id") or None,
            azure_client_secret=values.get("azure_client_secret") or None,
            azure_tenant_id=values.get("azure_tenant_id") or None,
            auth_type=values.get("auth_type") or None,
        )
    )
  return profiles


def account_profiles(profiles: list[Profile]) -> list[Profile]:
  """Filters to account-level profiles."""
  return [p for p in profiles if p.is_account]


def workspace_profiles(profiles: list[Profile]) -> list[Profile]:
  """Filters to workspace-level profiles."""
  return [p for p in profiles if not p.is_account]


def profiles_by_netloc(profiles: list[Profile]) -> dict[str, Profile]:
  """Indexes profiles by normalized host.

  Where several profiles share a host the first wins, matching the behaviour of
  the original `validate_cli_profiles.py`.
  """
  index: dict[str, Profile] = {}
  for profile in profiles:
    if profile.netloc and profile.netloc not in index:
      index[profile.netloc] = profile
  return index


class CredentialResolver:
  """Decides which credential addresses a given workspace host.

  One place, because the rule is the tool's whole authentication contract and
  it is consulted from four: planning, discovery's workspace probe, preflight
  and every workspace stage. Precedence is deliberately "the host's own profile
  first": a customer who has both a service principal and a workspace token
  configured meant something by writing the token down.
  """

  def __init__(
      self, profiles: list[Profile], *, account_profile: Profile | None = None
  ):
    """Builds a resolver.

    Args:
      profiles: Every profile from the config file.
      account_profile: The account profile whose credentials may be borrowed for
        workspaces that have none of their own. None disables borrowing.
    """
    self._by_netloc = profiles_by_netloc(workspace_profiles(profiles))
    self._account = account_profile

  @property
  def can_borrow(self) -> bool:
    """Whether the account credential is reusable for other hosts."""
    return self._account is not None and self._account.is_host_independent

  def for_host(self, host: str) -> Credential | None:
    """Returns the credential to use for `host`.

    Args:
      host: The workspace host.

    Returns:
      A credential, or None when nothing configured can authenticate to that
      host. None is a hard error at preflight, never a silent skip.
    """
    profile = self._by_netloc.get(normalize_host(host))
    if profile is not None:
      return profile.own_credential()
    if self._account is None:
      return None
    return self._account.credential_for(host)
