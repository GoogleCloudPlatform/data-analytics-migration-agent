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

"""The stage implementations that the `lineage` command runs.

Each stage registers itself in `registered_stages`; a full run skips stages
without an implementation, and selecting one explicitly is a usage error.
"""

from . import dataset_matching
from . import model
from . import pipeline
from . import run_evidence
from . import skeleton_loader
from . import static_binding
from . import static_parse


def registered_stages() -> dict[model.StageName, pipeline.Stage]:
  """Returns the implemented stages, keyed by the stage each one implements."""
  return {
      model.StageName.S0_SKELETON: skeleton_loader.SkeletonStage(),
      model.StageName.S1_STATIC_PARSE: static_parse.StaticParseStage(),
      model.StageName.S2_STATIC_BINDING: static_binding.StaticBindingStage(),
      model.StageName.S3_RUN_EVIDENCE: run_evidence.RunEvidenceStage(),
      model.StageName.S4_DATASET_MATCHING: (
          dataset_matching.DatasetMatchingStage()
      ),
  }
