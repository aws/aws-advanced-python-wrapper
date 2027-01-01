#  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
#
#  Licensed under the Apache License, Version 2.0 (the "License").
#  You may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

from __future__ import annotations

import os
from typing import Callable, List

# Collecting an inherited mysql-connector connection in the child ends the parent's server session.
_kept_objects: List[object] = []


def register_after_fork(reset: Callable[[], None]) -> None:
    # Only the forking thread survives a fork, so the child replaces monitors, pools and locks that parent threads ran or held.
    if hasattr(os, "register_at_fork"):
        os.register_at_fork(after_in_child=reset)


def keep_after_fork(*objects: object) -> None:
    _kept_objects.extend(objects)
