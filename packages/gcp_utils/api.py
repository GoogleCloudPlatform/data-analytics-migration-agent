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

"""GcpUtils wrapper for all GCP-related utilities."""

from __future__ import annotations

import copy
import importlib
import threading
from typing import Any, TYPE_CHECKING

from . import fs as gcp_fs
from . import jobs as gcp_jobs
from . import mapper as gcp_mapper
from . import notebook as gcp_notebook
from . import widgets as gcp_widgets

if TYPE_CHECKING:
  from . import secrets as gcp_secrets  # pylint: disable=g-import-not-at-top
else:
  try:
    from . import secrets as gcp_secrets  # pylint: disable=g-import-not-at-top
  except ImportError:  # pragma: no cover
    gcp_secrets = None


class GcpUtils:
  """GcpUtils wrapper for all GCP-related utilities."""

  _fs: gcp_fs.GcpUtilsFS
  _mapper: gcp_mapper.GcpUtilsMapper
  _widgets: gcp_widgets.Widgets
  _notebook: gcp_notebook.Notebook
  _jobs: gcp_jobs.GcpUtilsJobs
  _spark: Any
  _secrets_box: list[gcp_secrets.GcpUtilsSecrets | None]
  _secrets_lock: threading.Lock

  def __init__(
      self,
      *,
      mapper: gcp_mapper.GcpUtilsMapper | None = None,
      fs: gcp_fs.GcpUtilsFS | None = None,
      widgets: gcp_widgets.Widgets | None = None,
      notebook: gcp_notebook.Notebook | None = None,
      jobs: gcp_jobs.GcpUtilsJobs | None = None,
      secrets: gcp_secrets.GcpUtilsSecrets | None = None,
      spark: Any = None,
      context: gcp_widgets.WidgetContext | None = None,
  ) -> None:
    """Initializes the GcpUtils facade.

    Args:
      mapper: Optional GcpUtilsMapper instance. Defaults to a new instance that
        loads the mappings that the runtime configures on its first lookup.
      fs: Optional GcpUtilsFS instance. Defaults to a new instance using mapper.
      widgets: Optional Widgets instance. Defaults to a new instance using
        context.
      notebook: Optional Notebook instance. Defaults to a new instance using
        context and spark.
      jobs: Optional GcpUtilsJobs instance. Defaults to a new instance.
      secrets: Optional GcpUtilsSecrets instance. Defaults to a new instance
        that loads the secret mappings that the runtime configures on its first
        lookup.
      spark: Optional SparkSession instance whose Spark properties configure
        that loading. When omitted, the active SparkSession is used.
      context: Optional WidgetContext instance. Defaults to the global default
        context.
    """
    self._spark = spark
    self._secrets_lock = threading.Lock()
    # A one-element list, so the copy.copy() in _create_child_utils shares the
    # lazily created GcpUtilsSecrets between a parent and its children.
    self._secrets_box = [secrets]

    if mapper is None:
      self._mapper = gcp_mapper.GcpUtilsMapper()
      self._mapper._enable_auto_load(spark)  # pylint: disable=protected-access
    else:
      self._mapper = mapper

    self._fs = gcp_fs.GcpUtilsFS(mapper=self._mapper) if fs is None else fs
    self._jobs = gcp_jobs.GcpUtilsJobs() if jobs is None else jobs

    if context is not None:
      widget_context: gcp_widgets.WidgetContext = context
    elif widgets is not None and hasattr(widgets, "_context"):
      widget_context = widgets._context
    elif notebook is not None and hasattr(notebook, "_context"):
      widget_context = notebook._context
    else:
      widget_context = gcp_widgets.get_default_context()
    self._widgets = (
        gcp_widgets.Widgets(context=widget_context)
        if widgets is None
        else widgets
    )
    if notebook is None:
      self._notebook = gcp_notebook.Notebook(
          context=widget_context,
          spark=spark,
          api_factory=self._create_child_utils,
      )
    else:
      self._notebook = notebook

  def _create_child_utils(
      self,
      child_spark: Any,
      child_context: gcp_widgets.WidgetContext,
  ) -> "GcpUtils":
    """Creates a child that shares mappings and secrets with its parent."""
    child = copy.copy(self)
    # pylint: disable=protected-access
    child._widgets = gcp_widgets.Widgets(context=child_context)
    child._notebook = gcp_notebook.Notebook(
        context=child_context,
        spark=child_spark,
        api_factory=child._create_child_utils,
    )
    # pylint: enable=protected-access
    return child

  @property
  def fs(self) -> gcp_fs.GcpUtilsFS:
    """The GcpUtilsFS instance."""
    return self._fs

  @property
  def mapper(self) -> gcp_mapper.GcpUtilsMapper:
    """The GcpUtilsMapper instance."""
    return self._mapper

  @property
  def widgets(self) -> gcp_widgets.Widgets:
    """The Widgets instance."""
    return self._widgets

  @property
  def notebook(self) -> gcp_notebook.Notebook:
    """The Notebook instance."""
    return self._notebook

  @property
  def jobs(self) -> gcp_jobs.GcpUtilsJobs:
    """The GcpUtilsJobs instance."""
    return self._jobs

  @property
  def secrets(self) -> gcp_secrets.GcpUtilsSecrets:
    """The GcpUtilsSecrets instance."""
    instance = self._secrets_box[0]
    if instance is None:
      with self._secrets_lock:
        instance = self._secrets_box[0]
        if instance is None:
          secrets_mod = gcp_secrets or importlib.import_module(
              ".secrets", package=__package__
          )
          instance = secrets_mod.GcpUtilsSecrets()
          # pylint: disable-next=protected-access
          instance.secret_mappings._enable_auto_load(self._spark)
          self._secrets_box[0] = instance
    return instance
