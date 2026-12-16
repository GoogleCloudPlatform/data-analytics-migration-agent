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


def generate_spark_configs(
    mapper_instance: mapper.GcpUtilsMapper,
    enable_fallback_mappings: bool = True,
) -> dict[str, str]:
  """Generates Spark properties for ViewFS and RouterFileSystem.

  Args:
      mapper_instance: An instance of GcpUtilsMapper holding the mappings.
      enable_fallback_mappings: Whether to insert generic catch-all fallbacks.

  Returns:
      A dictionary of configurations ready to be set in Spark.
  """
  configs = {}
  # Trigger lazy auto-loading before reading mappings.
  mapper_instance.ensure_auto_loaded()
  mappings = mapper_instance._mappings  # pylint: disable=protected-access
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
    enable_fallback_mappings: bool = True,
    propagate_to_jvm: bool = True,
) -> None:
  """Applies GcpUtilsMapper configurations to a Spark session dynamically.

  Args:
      mapper_instance: An instance of GcpUtilsMapper.
      spark: The PySpark SparkSession. Typed as `Any` to avoid enforcing a
        strict `pyspark` dependency on environments that only need this
        library's core utilities.
      enable_fallback_mappings: Whether to insert generic catch-all fallbacks.
      propagate_to_jvm: Whether to attempt applying configurations directly to
        the underlying Hadoop JVM configuration and flushing the fs cache.

  Raises:
      TypeError: If the provided spark instance is invalid or mocked
      incorrectly.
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
