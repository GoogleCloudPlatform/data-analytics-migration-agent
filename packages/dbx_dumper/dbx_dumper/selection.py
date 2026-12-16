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

"""Resolves what to dump: which accounts, and which of their workspaces.

Accounts are an *input*: the caller names them and they are matched against
`~/.databrickscfg` or existing `databricks-account.json` files on disk.
Nothing here reads `environments.yaml`.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import dataclasses
import pathlib

from . import config
from . import errors
from . import layout
from . import models

ALL = "all"
NO_ACCOUNT_PROFILE = "(none)"


@dataclasses.dataclass(frozen=True)
class AccountRef:
  """An account selected for dumping."""

  account_id: str
  profile: str
  host: str
  dir_name: str

  def __str__(self) -> str:
    return f"{self.account_id} (profile: {self.profile})"


@dataclasses.dataclass(frozen=True)
class WorkspaceRef:
  """A workspace selected for dumping.

  `credential` is None when nothing in the configuration can authenticate to
  this workspace's host: no profile matches it, and the account credential is
  bound to its own host and cannot be borrowed. That is a failure to be
  reported by preflight, not a workspace to be quietly passed over -- a dump
  that silently omits a workspace is indistinguishable from a dump of an
  account that never had it.
  """

  account: AccountRef
  region: str
  name: str
  host: str
  credential: config.Credential | None

  def __str__(self) -> str:
    return f"{self.account.account_id} / {self.region} / {self.name}"


def resolve_account_dir_name(
    account_id: str, existing: Mapping[str, pathlib.Path]
) -> str:
  """Returns the directory name to use for an account.

  Defaults to the account ID. If the account was dumped before under a
  different (possibly user-renamed) directory, that directory is reused.

  Args:
    account_id: Canonical Databricks account ID.
    existing: Mapping from account ID to existing directory path.
  """
  previous = existing.get(account_id)
  return previous.name if previous is not None else account_id


def _workspace_account_profiles(
    profiles: Sequence[config.Profile],
) -> list[config.Profile]:
  """Returns the first workspace profile per `account_id`."""
  # `databricks auth login` against a workspace host writes `account_id` into
  # the workspace profile. When no dedicated `accounts.*` profile is configured,
  # this allows `select_accounts` to still resolve the `AccountRef` for
  # workspace-only dumps.
  seen_ids: set[str] = set()
  fallback: list[config.Profile] = []
  for profile in profiles:
    if (
        not profile.is_account
        and profile.account_id
        and profile.account_id not in seen_ids
    ):
      seen_ids.add(profile.account_id)
      fallback.append(profile)
  return fallback


def _account_file_exists(lay: layout.Layout, dir_name: str) -> bool:
  """Returns whether `dir_name` is a valid child dir with an account file."""
  try:
    if layout.sanitize_component(dir_name) != dir_name:
      return False
    return layout.win_long_path(lay.account_file(dir_name)).exists()
  except ValueError:
    # Symlinks escaping output_dir, or names that cannot be sanitized,
    # are not account directories managed by dbx-dumper.
    return False


def _on_disk_account_refs(
    output_dir: pathlib.Path, existing: Mapping[str, pathlib.Path]
) -> dict[str, AccountRef]:
  """Finds accounts that already have a `databricks-account.json` on disk."""
  lay = layout.Layout(output_dir)
  refs: dict[str, AccountRef] = {}
  claimed_dirs: set[str] = set()
  for account_id, path in existing.items():
    claimed_dirs.add(path.name)
    if _account_file_exists(lay, path.name):
      refs[account_id] = AccountRef(
          account_id=account_id,
          profile=NO_ACCOUNT_PROFILE,
          host="",
          dir_name=path.name,
      )
  long_out = layout.win_long_path(output_dir)
  if long_out.exists():
    for child in sorted(long_out.iterdir()):
      if not child.is_dir() or child.name in claimed_dirs or child.name in refs:
        continue
      if _account_file_exists(lay, child.name):
        refs[child.name] = AccountRef(
            account_id=child.name,
            profile=NO_ACCOUNT_PROFILE,
            host="",
            dir_name=child.name,
        )
  return refs


def _profile_to_account_ref(
    profile: config.Profile, existing: Mapping[str, pathlib.Path]
) -> AccountRef:
  """Builds an `AccountRef` from a profile, reusing any existing directory."""
  # An accounts.* profile without account_id can still be used; the real ID
  # is filled in from the API once the client connects.
  account_id = profile.account_id or profile.name
  return AccountRef(
      account_id=account_id,
      profile=profile.name,
      host=profile.host,
      dir_name=resolve_account_dir_name(account_id, existing),
  )


def _select_requested_accounts(
    requested: Sequence[str],
    primary: Sequence[config.Profile],
    ws_with_account: Sequence[config.Profile],
    on_disk: Mapping[str, AccountRef],
    existing: Mapping[str, pathlib.Path],
) -> list[AccountRef]:
  """Resolves explicit account ID or profile-name tokens in order."""
  fallback = _workspace_account_profiles(ws_with_account)
  selected: list[AccountRef] = []
  seen: set[str] = set()
  for token in requested:
    matches = [p for p in primary if token in (p.account_id, p.name)]
    if not matches:
      matches = [p for p in fallback if token == p.account_id]
    if not matches:
      matches = [p for p in ws_with_account if token == p.name]
    if matches:
      for profile in matches:
        dedupe_key = (
            profile.name
            if profile.is_account
            else f"ws_acct:{profile.account_id}"
        )
        if dedupe_key not in seen:
          seen.add(dedupe_key)
          selected.append(_profile_to_account_ref(profile, existing))
      continue
    if (ref := on_disk.get(token)) is not None:
      key = f"{NO_ACCOUNT_PROFILE}:{ref.account_id}"
      if key not in seen:
        seen.add(key)
        selected.append(ref)
      continue
    all_candidates = [*primary, *fallback]
    known = ", ".join(
        sorted({p.account_id or p.name for p in all_candidates} | set(on_disk))
    )
    raise errors.ConfigError(
        f"No account profile matches {token!r}. Configured accounts: {known}."
    )
  return selected


def select_accounts(
    profiles: list[config.Profile],
    requested: list[str],
    *,
    output_dir: pathlib.Path,
) -> list[AccountRef]:
  """Matches requested accounts against configured profiles or existing dumps.

  Args:
    profiles: All profiles from `~/.databrickscfg`.
    requested: Account IDs, profile names, or `["all"]`.
    output_dir: Dump root, consulted to reuse existing account directories.

  Returns:
    The selected accounts: account profiles in config-file order, else
    workspace profiles carrying `account_id`, else accounts that already have a
    `databricks-account.json` under `output_dir`.

  Raises:
    ConfigError: If no profile carries an account and no account file exists on
      disk, or a requested account matches none of them.
  """
  primary = config.account_profiles(profiles)
  ws_with_account = [p for p in profiles if not p.is_account and p.account_id]
  fallback = _workspace_account_profiles(ws_with_account)
  existing = layout.find_account_dirs(output_dir)
  on_disk = _on_disk_account_refs(output_dir, existing)

  if not primary and not fallback and not on_disk:
    raise errors.ConfigError(
        "No account-level profile or workspace profile with `account_id` found"
        " in the Databricks config, and no existing `databricks-account.json`"
        f" found under {output_dir}."
    )

  if requested == [ALL]:
    if primary:
      return [_profile_to_account_ref(p, existing) for p in primary]
    if fallback:
      return [_profile_to_account_ref(p, existing) for p in fallback]
    return list(on_disk.values())

  return _select_requested_accounts(
      requested, primary, ws_with_account, on_disk, existing
  )


def account_profile_of(
    account: AccountRef, profiles: Sequence[config.Profile]
) -> config.Profile | None:
  """Finds the profile an account was selected through."""
  for profile in profiles:
    if profile.name == account.profile:
      return profile
  return None


def has_account_profile(
    account: AccountRef, profiles: Sequence[config.Profile]
) -> bool:
  """Returns whether `account` is backed by an account-level profile.

  Returns False for on-disk-only refs (`NO_ACCOUNT_PROFILE`) and for refs
  selected through a workspace-host profile. If `account.profile` is not
  found in `profiles`, returns True so the account client can attempt
  authentication and report any configuration error.

  Args:
    account: Selected account reference.
    profiles: Configured profiles from `~/.databrickscfg`.
  """
  if account.profile == NO_ACCOUNT_PROFILE:
    return False
  profile = account_profile_of(account, profiles)
  return profile is None or profile.is_account


def credential_resolver(
    account: AccountRef, profiles: list[config.Profile]
) -> config.CredentialResolver:
  """Builds the resolver for one account's workspaces."""
  return config.CredentialResolver(
      profiles, account_profile=account_profile_of(account, profiles)
  )


def select_workspaces(
    account: AccountRef,
    account_model: models.Account,
    profiles: list[config.Profile],
    *,
    requested_workspaces: list[str],
    requested_regions: list[str],
) -> list[WorkspaceRef]:
  """Enumerates the workspaces to dump for one account.

  Args:
    account: The owning account.
    account_model: Parsed `databricks-account.json`.
    profiles: All profiles from `~/.databrickscfg`.
    requested_workspaces: Workspace names, or `["all"]`.
    requested_regions: Region names, or `["all"]`.

  Returns:
    Matching workspaces in (region, name) order, including any whose
    credential could not be resolved. Those are returned rather than dropped
    so that preflight can report them by name.
  """
  resolver = credential_resolver(account, profiles)
  want_all_ws = requested_workspaces == [ALL]
  want_all_regions = requested_regions == [ALL]

  result: list[WorkspaceRef] = []
  for region in sorted(account_model.root):
    if not want_all_regions and region not in requested_regions:
      continue
    region_model = account_model.root[region]
    for name in sorted(region_model.workspaces):
      if not want_all_ws and name not in requested_workspaces:
        continue
      info = region_model.workspaces[name]
      result.append(
          WorkspaceRef(
              account=account,
              region=region,
              name=name,
              host=info.host,
              credential=resolver.for_host(info.host),
          )
      )
  return result


def unknown_workspace_names(
    account_model: models.Account, requested: list[str]
) -> list[str]:
  """Returns requested workspace names that do not exist in the account.

  Silently dumping nothing because of a typo is the failure mode this guards
  against.
  """
  if requested == [ALL]:
    return []
  known = {
      name
      for region in account_model.root.values()
      for name in region.workspaces
  }
  return sorted(set(requested) - known)


def unknown_region_names(
    account_model: models.Account, requested: list[str]
) -> list[str]:
  """Returns requested region names that do not exist in the account."""
  if requested == [ALL]:
    return []
  return sorted(set(requested) - set(account_model.root))
