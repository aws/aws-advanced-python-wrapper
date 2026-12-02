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

from typing import ClassVar, Optional


class AttemptState:
    """What the failover helper and the conftest share about the current test attempt.

    The container imports these utils under two package names, so every user imports this module as
    ``tests.integration.container.utils.attempt_state`` to get the one copy.
    """

    # The timeit.default_timer() value at which pytest-timeout ends the attempt
    deadline: ClassVar[Optional[float]] = None
    slow_failover_sec: ClassVar[Optional[float]] = None

    @classmethod
    def reset(cls, deadline: Optional[float]) -> None:
        cls.deadline = deadline
        cls.slow_failover_sec = None
