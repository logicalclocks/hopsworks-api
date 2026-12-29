#
#   Copyright 2023 Hopsworks AB
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
from __future__ import annotations

import json
from typing import Any

import humps
from hopsworks_apigen import public
from hsfs import feature_group as fg_mod
from hsfs import util


@public
class ServingKey:
    def __init__(
        self,
        feature_name: str,
        join_index: int,
        feature_group: dict[str, Any]
        | fg_mod.FeatureGroup
        | fg_mod.ExternalFeatureGroup
        | None = None,
        required: bool = True,
        prefix: str = "",
        join_on: list[str] | str | None = None,
        ignore_prefix: bool = False,
        **kwargs,
    ):
        self._feature_name = feature_name
        self._feature_group = feature_group
        self._required = required
        self._prefix = prefix or ""  # incoming prefix can be `None`
        self._join_on = join_on
        self._join_index = join_index
        self._ignore_prefix = ignore_prefix

    @classmethod
    def from_response_json(cls, json_dict) -> ServingKey | None:
        # late import, otherwise will result circular import
        from hsfs.feature_group import FeatureGroupBase

        if json_dict is None:
            return None
        json_decamelized = humps.decamelize(json_dict)
        return cls(
            feature_name=json_decamelized.get("feature_name", None),
            join_index=json_decamelized.get("join_index", None),
            feature_group=FeatureGroupBase.from_response_json(
                json_decamelized.get("feature_group", None)
            ),
            required=json_decamelized.get("required", True),
            prefix=json_decamelized.get("prefix", ""),
            join_on=json_decamelized.get("join_on", None),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "feature_name": self._feature_name,
            "join_index": self._join_index,
            "feature_group_id": (
                self._feature_group.id if self._feature_group is not None else None
            ),
            "_feature_group_name": (
                self._feature_group.name if self._feature_group is not None else None
            ),
            "feature_group_version": (
                self._feature_group.version if self._feature_group is not None else None
            ),
            "required": self._required,
            "prefix": self._prefix,
            "join_on": self._join_on,
        }

    def __repr__(self) -> str:
        return json.dumps(self, cls=util.Encoder)

    @public
    @property
    def required_serving_key(self) -> str:
        if self._required:
            if self._ignore_prefix:
                return self._feature_name
            return self._prefix + self._feature_name
        return self._join_on

    def _value_in(self, entry: dict[str, Any]) -> Any:
        """Value of this key in a lookup entry, under its required name or else its feature name.

        The required name wins whenever the entry has it, also with a value such as `0` or `""`.
        Returns `None` when the entry has neither name.
        """
        if self.required_serving_key in entry:
            return entry[self.required_serving_key]
        return entry.get(self._feature_name)

    @public
    @property
    def feature_name(self) -> str:
        return self._feature_name

    @public
    @property
    def join_index(self) -> int:
        return self._join_index

    @public
    @property
    def feature_group(self) -> fg_mod.FeatureGroup | fg_mod.ExternalFeatureGroup:
        return self._feature_group

    @public
    @property
    def required(self) -> bool:
        return self._required

    @public
    @property
    def prefix(self) -> str:
        return self._prefix

    @public
    @property
    def join_on(self) -> list[str] | str:
        return self._join_on
