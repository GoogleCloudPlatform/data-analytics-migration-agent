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

"""File system utilities for GCP."""

from collections.abc import Mapping
import datetime
import posixpath
from typing import Any, NamedTuple
import urllib.parse

from fsspec import core as fsspec_core
from fsspec import generic

from . import mapper as gcp_mapper

_DIR_MARKER = '.keep'

# The pylint disable is needed because the class attributes and method names are
# intentionally kept the same as the Databricks dbutils.fs API for ease of
# migration.

# The implementation details are locked by Databricks dbutils.fs API. We
# cannot change types to more descriptive ones or use properties instead of
# methods for isDir/isFile.


# pylint: disable=invalid-name
class FileInfo(NamedTuple):
  """File metadata.

  Replicates Databricks dbutils.fs.FileInfo.

  Attributes:
    path: The full path to the file or directory.
    name: The name of the file or directory.
    size: The size of the file in bytes, or 0 for directories.
    modificationTime: The last modification time in milliseconds since the
      epoch.
  """

  path: str
  name: str
  size: int
  modificationTime: int

  # noinspection PyPep8Naming
  def isDir(self) -> bool:
    """Checks if the FileInfo represents a directory.

    Returns:
      True if the name ends with '/', False otherwise.
    """
    return self.name.endswith('/')

  # noinspection PyPep8Naming
  def isFile(self) -> bool:
    """Checks if the FileInfo represents a file.

    Returns:
      True if the name does not end with '/', False otherwise.
    """
    return not self.isDir()


class MountInfo(NamedTuple):
  """Mount point metadata.

  Replicates Databricks dbutils.fs.MountInfo.

  Attributes:
    mountPoint: The path where the storage is mounted.
    source: The source URL of the storage.
    encryptionType: The type of encryption used, if any.
  """

  mountPoint: str
  source: str
  encryptionType: str | None


# pylint: enable=invalid-name


def _is_dir(data: Mapping[str, Any], path: str) -> bool:
  if path.endswith('/'):
    return True
  return data.get('type') == 'directory'


def _strip_trailing_slash(name_or_path: str) -> str:
  if name_or_path.endswith('/'):
    return name_or_path[:-1]
  return name_or_path


def _sanitize_folder_path(name_or_path: str, is_dir: bool) -> str:
  """Ensures that folder paths end with a slash.

  Args:
    name_or_path: The name or path to sanitize.
    is_dir: Whether the path represents a directory.

  Returns:
    The sanitized path.
  """
  if is_dir:
    return name_or_path if name_or_path.endswith('/') else name_or_path + '/'
  else:
    return _strip_trailing_slash(name_or_path)


def _epoch_from_mtime(file_descriptor: Mapping[str, Any]) -> int:
  """Source `mtime` from the file descriptor.

  Args:
    file_descriptor: The file descriptor dictionary.

  Returns:
    The modification time in milliseconds since the epoch.
  """
  mtime = file_descriptor.get('mtime')
  if mtime is None:
    return 0
  if isinstance(mtime, float):
    return int(mtime * 1000)
  if isinstance(mtime, datetime.datetime):
    return int(mtime.timestamp() * 1000)
  raise ValueError(f'Unsupported mtime type: {type(mtime)!r}')


def _is_not_marker_file(data: Mapping[str, Any]) -> bool:
  return posixpath.basename(data.get('name', '')) != _DIR_MARKER


def _get_parent(p: str) -> str | None:
  """Returns the parent directory of a path, handling URL schemes carefully."""
  parsed = urllib.parse.urlsplit(p)
  if not parsed.scheme:
    parent = posixpath.dirname(p)
    return None if parent in (p, '') else parent
  if parsed.path in ('', '/'):
    return None
  parent_path = posixpath.dirname(parsed.path)
  if parent_path == '/':
    parent_path = ''
  return urllib.parse.urlunsplit(
      (parsed.scheme, parsed.netloc, parent_path, '', '')
  )


def _fileinfo(data: Mapping[str, Any]) -> FileInfo:
  path: str = data['name']
  is_dir: bool = _is_dir(data, path)
  name: str = posixpath.basename(_strip_trailing_slash(path))
  return FileInfo(
      path=_sanitize_folder_path(path, is_dir),
      name=_sanitize_folder_path(name, is_dir),
      size=data['size'],
      modificationTime=_epoch_from_mtime(data),
  )


class GcpUtilsFS:
  """Utility methods - implementation of Databricks dbutils.fs API."""

  _fs: generic.GenericFileSystem
  _mapper: gcp_mapper.GcpUtilsMapper

  def __init__(
      self,
      mapper: gcp_mapper.GcpUtilsMapper | None = None,
      fs: generic.GenericFileSystem | None = None,
  ):
    """Initializes the GcpUtilsFS.

    Args:
      mapper: An optional GcpUtilsMapper instance. If None, a default
        GcpUtilsMapper will be used.
      fs: An optional fsspec filesystem instance. If None, a generic
        GenericFileSystem will be used.
    """
    self._fs = generic.GenericFileSystem() if fs is None else fs
    self._mapper = gcp_mapper.GcpUtilsMapper() if mapper is None else mapper

  def _ensure_dir_with_markers(self, path: str) -> None:
    """Ensures the directory exists, creating .keep files in any new level."""
    if not path or self._fs.exists(path):
      return

    paths_to_create = []
    current: str | None = path
    while current and not self._fs.exists(current):
      paths_to_create.append(current)
      current = _get_parent(current)

    if paths_to_create:
      self._fs.makedirs(path, exist_ok=True)
      for p in paths_to_create:
        self._fs.pipe_file(posixpath.join(p, _DIR_MARKER), b'')

  def ls(self, path: str) -> list[FileInfo]:
    """Lists the contents of a directory.

    Replicates Databricks dbutils.fs.ls.

    Args:
      path: The path to the directory.

    Returns:
      A list of FileInfo objects, one for each file or directory within the
      specified path.
    """
    path = self._mapper.gcp_from_dbx_path(path)
    return list(map(_fileinfo, filter(_is_not_marker_file, self._fs.ls(path))))

  def mkdirs(self, path: str) -> bool:
    """Creates the specified directory and any necessary parent directories.

    Replicates Databricks dbutils.fs.mkdirs.

    Args:
      path: The path to create.

    Returns:
      True if successful.
    """
    self._ensure_dir_with_markers(self._mapper.gcp_from_dbx_path(path))
    return True

  def rm(self, path: str, recurse: bool = False) -> bool:
    """Removes a file or directory.

    Replicates Databricks dbutils.fs.rm.

    Args:
      path: The path to remove.
      recurse: If True, recursively removes directories and their contents.

    Returns:
      True if successful.
    """
    path = self._mapper.gcp_from_dbx_path(path)
    if not self._fs.exists(path):
      return False
    if not recurse and self._fs.isdir(path):
      files = self._fs.ls(path)
      recurse = not any(map(_is_not_marker_file, files))
    self._fs.rm(path, recursive=recurse)
    return True

  def _fallback_transfer_file(
      self, from_path: str, to_path: str, *, move: bool
  ) -> None:
    """Transfers a file when GenericFileSystem raises FileNotFoundError.

    Prefers a direct server-side call on the concrete fsspec filesystem when
    both URIs belong to the same filesystem (e.g., gs:// -> gs://) so large
    objects are not buffered in driver memory.

    Args:
      from_path: The resolved GCP source URI.
      to_path: The resolved GCP destination URI.
      move: Whether to move (remove source) instead of copying.
    """
    try:
      src_fs, src = fsspec_core.url_to_fs(from_path)
      dst_fs, dst = fsspec_core.url_to_fs(to_path)
    except (ImportError, ValueError, OSError):
      src_fs = dst_fs = None
      src = dst = ''
    if src_fs is not None and src_fs == dst_fs:
      if move:
        src_fs.mv(src, dst)
      else:
        src_fs.copy(src, dst)
      return
    self._fs.pipe_file(to_path, self._fs.cat_file(from_path))
    if move:
      self._fs.rm(from_path, recursive=False)

  def mv(self, from_path: str, to_path: str, recurse: bool = False) -> bool:
    """Moves a file or directory.

    Replicates Databricks dbutils.fs.mv.

    Args:
      from_path: The source path.
      to_path: The destination path.
      recurse: If True, moves directories and their contents.

    Returns:
      True if successful.
    """
    from_path = self._mapper.gcp_from_dbx_path(from_path)
    to_path = self._mapper.gcp_from_dbx_path(to_path)
    if self._fs.isdir(to_path) or to_path.endswith('/'):
      to_path = posixpath.join(to_path, posixpath.basename(from_path))
    self._ensure_dir_with_markers(posixpath.dirname(to_path))
    if self._fs.isdir(from_path):
      if not recurse:
        return False
      self._fs.rsync(from_path, to_path)
      self._fs.rm(from_path, recursive=True)
    else:
      try:
        self._fs.mv(from_path, to_path, recursive=False)
      except FileNotFoundError:
        if not self._fs.exists(from_path):
          raise
        self._fallback_transfer_file(from_path, to_path, move=True)
    return True

  def cp(self, from_path: str, to_path: str, recurse: bool = False) -> bool:
    """Copies a file or directory.

    Replicates Databricks dbutils.fs.cp.

    Args:
      from_path: The source path.
      to_path: The destination path.
      recurse: If True, copies directories and their contents.

    Returns:
      True if successful.

    Raises:
      ValueError: If from_path is a directory and recurse is False.
    """
    from_path = self._mapper.gcp_from_dbx_path(from_path)
    to_path = self._mapper.gcp_from_dbx_path(to_path)
    if self._fs.isdir(from_path) and not recurse:
      raise ValueError('Cannot copy a directory when recurse=False')
    if recurse:
      self._ensure_dir_with_markers(posixpath.dirname(to_path))
      self._fs.rsync(from_path, to_path)
    else:
      if self._fs.isdir(to_path) or to_path.endswith('/'):
        to_path = posixpath.join(to_path, posixpath.basename(from_path))
      self._ensure_dir_with_markers(posixpath.dirname(to_path))
      try:
        self._fs.copy(from_path, to_path, recursive=False)
      except FileNotFoundError:
        if not self._fs.exists(from_path):
          raise
        self._fallback_transfer_file(from_path, to_path, move=False)
    return True

  def put(self, path: str, contents: str, overwrite: bool = False) -> bool:
    """Writes the given string contents to a file.

    Replicates Databricks dbutils.fs.put.

    Args:
      path: The target file path.
      contents: The string data to write.
      overwrite: If True, replaces the existing file if it exists.

    Returns:
      True if successful.
    """
    path = self._mapper.gcp_from_dbx_path(path)
    if not overwrite and self._fs.exists(path):
      return False
    parent = posixpath.dirname(path)
    if parent:
      self._ensure_dir_with_markers(parent)
    self._fs.pipe_file(path, contents.encode('utf-8'))
    return True

  def head(self, path: str, max_bytes: int = 65536) -> str:
    """Reads the beginning of a file.

    Replicates Databricks dbutils.fs.head.

    Args:
      path: The file path.
      max_bytes: The maximum number of bytes to read.

    Returns:
      The file contents as a string.
    """
    path = self._mapper.gcp_from_dbx_path(path)
    if self._fs.size(path) == 0:
      return ''
    return self._fs.cat_file(path, end=max_bytes).decode('utf-8')

  # noinspection PyUnusedLocal
  def mount(
      self,
      source: str,
      mount_point: str,
      encryption_type: str | None = '',
      owner: str | None = None,
      extra_configs: Mapping[str, str] | None = None,
  ) -> bool:
    """Mounts a cloud storage source to a directory in the filesystem.

    Replicates Databricks dbutils.fs.mount.

    Args:
      source: The cloud URI (e.g., gs://bucket/path).
      mount_point: The path where the source will be mounted.
      encryption_type: Optional encryption type.
      owner: Optional owner.
      extra_configs: Additional configuration, e.g., credentials.

    Returns:
      True if successful.
    """
    raise NotImplementedError('This function is not yet implemented.')

  # pylint: disable=invalid-name
  # noinspection PyPep8Naming
  # noinspection PyMethodMayBeStatic
  # noinspection PyUnusedLocal
  def updateMount(
      self,
      source: str,
      mount_point: str,
      encryption_type: str | None = None,
      owner: str | None = None,
      extra_configs: dict[str, str] | None = None,
  ) -> bool:
    """Updates the configuration of an existing mount.

    Replicates Databricks dbutils.fs.updateMount.

    Args:
      source: The cloud URI.
      mount_point: The path of the existing mount.
      encryption_type: Optional encryption type.
      owner: Optional owner.
      extra_configs: Additional configuration.

    Returns:
      True if successful.
    """
    raise NotImplementedError('This function is not yet implemented.')

  # pylint: enable=invalid-name

  def unmount(self, mount_point: str) -> bool:
    """Removes a mount point.

    Replicates Databricks dbutils.fs.unmount.

    Args:
      mount_point: The path of the mount to remove.

    Returns:
      True if successful.
    """
    raise NotImplementedError('This function is not yet implemented.')

  def mounts(self) -> list[MountInfo]:
    """Lists all current mount points.

    Replicates Databricks dbutils.fs.mounts.

    Returns:
      A list of MountInfo objects.
    """
    raise NotImplementedError('This function is not yet implemented.')

  # pylint: disable=invalid-name
  # noinspection PyPep8Naming
  # noinspection PyMethodMayBeStatic
  def refreshMounts(self) -> bool:
    """Forces a refresh of the mount cache.

    Replicates Databricks dbutils.fs.refreshMounts.

    Returns:
      True if successful.
    """
    return True

  # Note(1): The cache... methods are not implemented in Databricks, they should
  # raise NotImplementedError when called
  # Note(2): We must keep @staticmethod to be consistent with the Databricks
  # API.

  # pylint: disable=g-bad-decorator

  # noinspection PyPep8Naming
  @staticmethod
  def cacheFiles(*files) -> list[str]:
    """Caches the files at the specified paths to the local SSDs.

    Replicates Databricks dbutils.fs.cacheFiles.

    Args:
      *files: List of file paths to cache.

    Returns:
      List of successfully cached files.
    """
    raise NotImplementedError('Not implemented')

  # noinspection PyPep8Naming
  @staticmethod
  def cacheTable(name: str) -> list[str]:
    """Caches all files associated with a Spark table or view.

    Replicates Databricks dbutils.fs.cacheTable.

    Args:
      name: The name of the table to cache.

    Returns:
      List of cached files.
    """
    raise NotImplementedError('Not implemented')

  # noinspection PyPep8Naming
  @staticmethod
  def uncacheFiles(*files):
    """Removes the specified file paths from the local cache.

    Replicates Databricks dbutils.fs.uncacheFiles.

    Args:
      *files: List of file paths to uncache.
    """
    raise NotImplementedError('Not implemented')

  # noinspection PyPep8Naming
  @staticmethod
  def uncacheTable(name: str):
    """Removes all cached files for a specific table from the local cache.

    Replicates Databricks dbutils.fs.uncacheTable.

    Args:
      name: The name of the table to uncache.
    """
    raise NotImplementedError('Not implemented')

  # pylint: enable=g-bad-decorator


# pylint: enable=invalid-name
