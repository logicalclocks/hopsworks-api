#
#  Copyright 2021. Logical Clocks AB
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
#
from __future__ import annotations

import json
from typing import Any

import humps
from hsfs import util


class PreparedStatementParameter:
    def __init__(
        self,
        name: str | None = None,
        index: int | None = None,
        type: str | None = None,
        href: str | None = None,
        **kwargs,
    ) -> None:
        self._name = name
        self._index = index
        # the type of the key column
        self._type = type

    @classmethod
    def from_response_json(
        cls, json_dict: dict[str, Any]
    ) -> PreparedStatementParameter:
        json_decamelized = humps.decamelize(json_dict)
        return cls(**json_decamelized)

    def update_from_response_json(
        self, json_dict: dict[str, Any]
    ) -> PreparedStatementParameter:
        json_decamelized = humps.decamelize(json_dict)
        self.__init__(**json_decamelized)
        return self

    def json(self) -> str:
        return json.dumps(self, cls=util.Encoder)

    def to_dict(self) -> dict[str, Any]:
        return {"name": self._name, "index": self._index, "type": self._type}

    def __repr__(self) -> str:
        return humps.decamelize(json.dumps(self.to_dict(), sort_keys=True, indent=4))

    @property
    def name(self) -> str | None:
        return self._name

    @property
    def index(self) -> int | None:
        return self._index

    @property
    def type(self) -> str | None:
        return self._type

    @name.setter
    def name(self, name: str | None) -> None:
        self._name = name

    @index.setter
    def prepared_statement_index(self, index: int | None) -> None:
        self._index = index
