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

"""Spark configurations and bootstrapper for GcpUtils mappings."""

import collections
import logging
import re
from typing import Any
import urllib.parse

from . import mapper

_VIEWFS_BASE_CONFIG = {
    'spark.hadoop.fs.viewfs.impl': 'org.apache.hadoop.fs.viewfs.ViewFileSystem',
    'spark.hadoop.fs.defaultFS': 'viewfs:///',
}

_VIEWFS_FALLBACK_CONFIG = {
    'spark.hadoop.fs.viewfs.mounttable.default.linkFallback': 'file:///'
}

_ROUTERFS_MAP_PREFIX = 'spark.hadoop.routerfs.mapping'
_MOUNT_POINT_RE = re.compile(r'/mnt(?:/[A-Za-z0-9_-][A-Za-z0-9._-]*)+')
# Hadoop expands `${...}` in configuration values, and a Java properties file
# treats `\` as an escape and CR or LF as the end of an entry.
_UNSAFE_CONF_VALUE_RE = re.compile(r'[\x00-\x1f\x7f\\]|\$\{')


def _validate_hadoop_conf_inputs(mapping: mapper.FilesystemMapping) -> None:
  """Checks mapping fields before they become Hadoop configuration keys.

  Args:
    mapping: The filesystem mapping to check.

  Raises:
    ValueError: If a field holds a control character, a backslash or `${`, if
      `source_mount` isn't a `/mnt/...` path of plain segments, or if RouterFS
      can't route the `source_uri` scheme.
  """
  for field_name, value in (
      ('source_mount', mapping.source_mount),
      ('source_uri', mapping.source_uri),
      ('gcp_uri', mapping.gcp_uri),
  ):
    if _UNSAFE_CONF_VALUE_RE.search(value):
      raise ValueError(
          f'Mapping {field_name} {value!r} contains a control character, a'
          " backslash or '${', which Spark configuration doesn't allow."
      )
  if mapping.source_mount and not _MOUNT_POINT_RE.fullmatch(
      mapping.source_mount
  ):
    raise ValueError(
        f'Mapping source_mount {mapping.source_mount!r} must be /mnt/<name>'
        " with segments of letters, digits, '.', '_' or '-', no segment"
        " starting with '.', and no trailing '/'."
    )
  scheme = urllib.parse.urlparse(mapping.source_uri).scheme
  if scheme and scheme not in mapper.ROUTERFS_SOURCE_URI_SCHEMES:
    raise ValueError(
        f'Mapping source_uri {mapping.source_uri!r} uses the {scheme!r}'
        ' scheme, which Spark configuration can only route for'
        f' {", ".join(sorted(mapper.ROUTERFS_SOURCE_URI_SCHEMES))}.'
    )


def generate_spark_configs(
    mapper_instance: mapper.GcpUtilsMapper,
    enable_fallback_mappings: bool = False,
) -> dict[str, str]:
  """Generates Spark properties for ViewFS and RouterFileSystem.

  Args:
      mapper_instance: An instance of GcpUtilsMapper holding the mappings.
      enable_fallback_mappings: Whether to add catch-all rules that send paths
        no mapping covers to the local filesystem (`file:///`). Off by default,
        so such paths fail instead of reading or writing local disk.

  Returns:
      A dictionary of configurations ready to be set in Spark.

  Raises:
      ValueError: If a mapping can't be expressed safely as Spark configuration
        (see `_validate_hadoop_conf_inputs`).
  """
  configs = {}
  # Trigger lazy auto-loading before reading mappings.
  mapper_instance.ensure_auto_loaded()
  mappings = mapper_instance._mappings  # pylint: disable=protected-access
  for m in mappings:
    _validate_hadoop_conf_inputs(m)
  viewfs_mappings = [m for m in mappings if m.source_mount]
  # Keep the last mapping per source URI: lookups let later mappings win ties,
  # while RouterFS would use the lowest index.
  routerfs_mappings = list(
      {m.source_uri: m for m in mappings if m.source_uri}.values()
  )

  # Setup ViewFS if there are source_mount maps
  if viewfs_mappings:
    configs.update(_VIEWFS_BASE_CONFIG)
    configs.update({
        f'spark.hadoop.fs.viewfs.mounttable.default.link.{m.source_mount}': (
            m.gcp_uri
        )
        for m in viewfs_mappings
    })
    if enable_fallback_mappings:
      configs.update(_VIEWFS_FALLBACK_CONFIG)

  # Setup RouterFS if there are explicit source_uri schemas
  if not routerfs_mappings:
    return configs

  scheme_groups = collections.defaultdict(list)
  for m in routerfs_mappings:
    if scheme := urllib.parse.urlparse(m.source_uri).scheme:
      scheme_groups[scheme].append(m)

  for scheme, grp_mappings in scheme_groups.items():
    configs[f'spark.hadoop.fs.{scheme}.impl'] = (
        'io.lakefs.routerfs.RouterFileSystem'
    )

    # Sort descending by length of source_uri to prioritize longest prefixes
    grp_mappings.sort(key=lambda x: len(x.source_uri), reverse=True)
    for idx, m in enumerate(grp_mappings, 1):
      configs[f'{_ROUTERFS_MAP_PREFIX}.{scheme}.{idx}.replace'] = m.source_uri
      configs[f'{_ROUTERFS_MAP_PREFIX}.{scheme}.{idx}.with'] = m.gcp_uri

    if enable_fallback_mappings:
      # Use index len + 1 so it evaluates as lowest priority match
      idx = len(grp_mappings) + 1
      configs[f'{_ROUTERFS_MAP_PREFIX}.{scheme}.{idx}.replace'] = f'{scheme}:/'
      configs[f'{_ROUTERFS_MAP_PREFIX}.{scheme}.{idx}.with'] = 'file:///'

  return configs


def apply_mappings_to_spark(
    mapper_instance: mapper.GcpUtilsMapper,
    spark: Any,
    enable_fallback_mappings: bool = False,
    propagate_to_jvm: bool = True,
) -> None:
  """Applies GcpUtilsMapper configurations to a Spark session dynamically.

  Args:
      mapper_instance: An instance of GcpUtilsMapper.
      spark: The PySpark SparkSession. Typed as `Any` to avoid enforcing a
        strict `pyspark` dependency on environments that only need this
        library's core utilities.
      enable_fallback_mappings: Whether to add catch-all rules that send paths
        no mapping covers to the local filesystem (`file:///`). Off by default,
        so such paths fail instead of reading or writing local disk.
      propagate_to_jvm: Whether to attempt applying configurations directly to
        the underlying Hadoop JVM configuration and flushing the fs cache.

  Raises:
      TypeError: If the provided spark instance is invalid or mocked
      incorrectly.
      ValueError: If a mapping can't be expressed safely as Spark configuration
        (see `_validate_hadoop_conf_inputs`).
  """
  if not hasattr(spark, 'conf'):
    raise TypeError(
        'The provided spark instance is invalid. Expected a native PySpark '
        'SparkSession possessing a `conf` attribute.'
    )

  configs = generate_spark_configs(
      mapper_instance, enable_fallback_mappings=enable_fallback_mappings
  )

  # 1. Apply to standard Spark configuration wrapper
  for k, v in configs.items():
    spark.conf.set(k, v)

  if not propagate_to_jvm:
    return

  if (
      not hasattr(spark, 'sparkContext')
      or not hasattr(spark.sparkContext, '_jsc')
      or not hasattr(spark.sparkContext, '_jvm')
  ):
    logging.warning(
        'sparkContext, _jsc, or _jvm attributes not found. Skipping JVM '
        'Hadoop properties propagation.'
    )
    return

  # 2. Apply directly to JVM Hadoop Configuration to ensure deep propagation
  try:
    hadoop_conf = spark.sparkContext._jsc.hadoopConfiguration()  # pylint: disable=protected-access
    for k, v in configs.items():
      hadoop_conf.set(k.removeprefix('spark.hadoop.'), v)

    # Flush the Hadoop FileSystem cache so new hooks bind properly
    spark.sparkContext._jvm.org.apache.hadoop.fs.FileSystem.closeAll()  # pylint: disable=protected-access
  except Exception as ex:  # pylint: disable=broad-exception-caught
    logging.warning(
        'Failed to flush JVM Hadoop properties directly, '
        'FileSystem cache might be stale: %s',
        ex,
    )
