#
#   Copyright 2026 Hopsworks AB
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
from datetime import datetime, timezone

import humps
from hopsworks_apigen import public
from hopsworks_common import util


@public
class DeploymentTracingConfig:
    """Tracing configuration for a serving deployment.

    Parameters:
        enabled: Whether tracing is enabled.
        otel_tracing_storage: Where traces are stored: `online`, or `both` for the online and the offline feature store.
            `None` leaves it to Hopsworks, which stores an agent deployment's traces in both and a model deployment's online.
            An agent deployment's online traces expire, after seven days unless the cluster is configured otherwise, and only the online ones are shown in the UI and read by evaluation; the offline copy is kept.
            `offline` is retired and means `both`.
        input_token_price_per_million_tokens: Optional input token price used to
            compute trace cost metrics.
        output_token_price_per_million_tokens: Optional output token price used to
            compute trace cost metrics.
        sampling_percentage: Percentage of a model deployment's requests to trace, from 0 to 100, for example `0.01` for one in 10,000.
            `None` traces 10%; every request is still counted in the transformation metrics.
            Agent deployments ignore it.
        active: Whether a model deployment created with tracing records it right now.
            `None` means it does.
            Change it on a running deployment with [`Deployment.set_tracing`][hsml.deployment.Deployment.set_tracing], which needs no restart.
        duration_days: Days a model deployment's tracing stays on each time it is switched on or the deployment starts, from 1.
            `None` keeps it on for 7 days.
            Hopsworks then switches it off and records when in `expired_at`.
            A longer period stores more traces in the online feature store.
    """

    STORAGE_ONLINE = "online"
    STORAGE_OFFLINE = "offline"
    STORAGE_BOTH = "both"
    VALID_STORAGES = (STORAGE_ONLINE, STORAGE_OFFLINE, STORAGE_BOTH)

    def __init__(
        self,
        enabled: bool | None = None,
        otel_tracing_storage: str | None = None,
        input_token_price_per_million_tokens: float | None = None,
        output_token_price_per_million_tokens: float | None = None,
        sampling_percentage: float | None = None,
        active: bool | None = None,
        duration_days: int | None = None,
    ):
        self._enabled = enabled
        self._active = active
        self._paused_reason = None
        self._duration_days = self._validate_duration_days(duration_days)
        self._active_until = None
        self._expired_at = None
        self._sampling_percentage = self._validate_sampling_percentage(
            sampling_percentage
        )
        self._otel_tracing_storage = self._validate_otel_tracing_storage(
            otel_tracing_storage
        )

        self._input_token_price_per_million_tokens = (
            input_token_price_per_million_tokens
        )
        self._output_token_price_per_million_tokens = (
            output_token_price_per_million_tokens
        )

    @public
    def describe(self):
        """Print a JSON description of the tracing configuration."""
        util._pretty_print(self)

    @classmethod
    def _validate_otel_tracing_storage(cls, otel_tracing_storage: str | None):
        if otel_tracing_storage is None:
            return None
        if otel_tracing_storage not in cls.VALID_STORAGES:
            raise ValueError(
                "Tracing storage '{}' is not valid. Possible values are '{}'".format(
                    otel_tracing_storage, ", ".join(cls.VALID_STORAGES)
                )
            )
        return otel_tracing_storage

    @classmethod
    def _validate_sampling_percentage(cls, sampling_percentage: float | None):
        if sampling_percentage is not None and not 0 <= sampling_percentage <= 100:
            raise ValueError(
                f"sampling_percentage must be between 0 and 100, got {sampling_percentage}."
            )
        return sampling_percentage

    @classmethod
    def _validate_duration_days(cls, duration_days: int | None):
        if duration_days is not None and duration_days < 1:
            raise ValueError(f"duration_days must be at least 1, got {duration_days}.")
        return duration_days

    @classmethod
    def from_response_json(cls, json_dict):
        json_decamelized = humps.decamelize(json_dict)
        return cls.from_json(json_decamelized)

    @classmethod
    def from_json(cls, json_decamelized):
        kwargs = cls.extract_fields_from_json(json_decamelized)
        # Validated on write only: a value stored before the range check must not make the deployment unreadable.
        sampling_percentage = kwargs.pop("sampling_percentage", None)
        paused_reason = kwargs.pop("paused_reason", None)
        active_until = kwargs.pop("active_until", None)
        expired_at = kwargs.pop("expired_at", None)
        config = DeploymentTracingConfig(**kwargs)
        config._sampling_percentage = sampling_percentage
        config._paused_reason = paused_reason
        config._active_until = active_until
        config._expired_at = expired_at
        return config

    @classmethod
    def extract_fields_from_json(cls, json_decamelized):
        config = (
            json_decamelized.pop("tracing")
            if "tracing" in json_decamelized
            else json_decamelized.pop("tracing_config")
            if "tracing_config" in json_decamelized
            else json_decamelized
        )

        kwargs = {}
        kwargs["enabled"] = util._extract_field_from_json(config, "enabled")
        kwargs["otel_tracing_storage"] = util._extract_field_from_json(
            config, "otel_tracing_storage"
        )
        input_price = util._extract_field_from_json(
            config, "input_token_price_per_million_tokens"
        )
        if input_price is None:
            input_price = util._extract_field_from_json(
                config, "otel_input_token_price_per_million"
            )
        kwargs["input_token_price_per_million_tokens"] = input_price

        output_price = util._extract_field_from_json(
            config, "output_token_price_per_million_tokens"
        )
        if output_price is None:
            output_price = util._extract_field_from_json(
                config, "otel_output_token_price_per_million"
            )
        kwargs["output_token_price_per_million_tokens"] = output_price
        kwargs["sampling_percentage"] = util._extract_field_from_json(
            config, "sampling_percentage"
        )
        kwargs["active"] = util._extract_field_from_json(config, "active")
        kwargs["paused_reason"] = util._extract_field_from_json(config, "paused_reason")
        kwargs["duration_days"] = util._extract_field_from_json(config, "duration_days")
        kwargs["active_until"] = util._extract_field_from_json(config, "active_until")
        kwargs["expired_at"] = util._extract_field_from_json(config, "expired_at")
        return kwargs

    def update_from_response_json(self, json_dict):
        updated = self.from_response_json(json_dict)
        self.__dict__.update(updated.__dict__)
        return self

    def json(self):
        return json.dumps(self, cls=util.Encoder)

    def to_dict(self):
        json = {}
        # Left out when not chosen, so Hopsworks picks the store for the kind of deployment.
        if self._otel_tracing_storage is not None:
            json["otelTracingStorage"] = self._otel_tracing_storage
        if self._enabled is not None:
            json["enabled"] = self._enabled
        if self._input_token_price_per_million_tokens is not None:
            json["otelInputTokenPricePerMillion"] = (
                self._input_token_price_per_million_tokens
            )
        if self._output_token_price_per_million_tokens is not None:
            json["otelOutputTokenPricePerMillion"] = (
                self._output_token_price_per_million_tokens
            )
        if self._sampling_percentage is not None:
            json["samplingPercentage"] = self._sampling_percentage
        if self._active is not None:
            json["active"] = self._active
        # Sent back as read, so saving a deployment does not lift a pause Hopsworks set.
        if self._paused_reason is not None:
            json["pausedReason"] = self._paused_reason
        if self._duration_days is not None:
            json["durationDays"] = self._duration_days
        # Sent back as read, so saving a deployment keeps its tracing period.
        if self._active_until is not None:
            json["activeUntil"] = self._active_until
        if self._expired_at is not None:
            json["expiredAt"] = self._expired_at
        return json

    @public
    @property
    def enabled(self):
        """Whether tracing is enabled."""
        return self._enabled

    @enabled.setter
    def enabled(self, enabled: bool | None):
        self._enabled = enabled

    @public
    @property
    def active(self):
        """Whether a model deployment created with tracing records it right now; `None` means it does."""
        return self._active

    @active.setter
    def active(self, active: bool | None):
        self._active = active

    @public
    @property
    def paused_reason(self) -> str | None:
        """Why Hopsworks paused tracing on a model or feature view deployment, overriding `active`, or `None`.

        `"DISK_NEARLY_FULL"`: the online feature store's disk tablespace is nearly full.
        `"MEMORY_NEARLY_FULL"`: the online feature store's RonDB DataMemory is nearly full.
        Tracing resumes by itself once both have room again.
        """
        return self._paused_reason

    @public
    @property
    def duration_days(self) -> int | None:
        """Days a model deployment's tracing stays on each time it is switched on; `None` means 7."""
        return self._duration_days

    @duration_days.setter
    def duration_days(self, duration_days: int | None):
        self._duration_days = self._validate_duration_days(duration_days)

    @public
    @property
    def active_until(self) -> datetime | None:
        """When Hopsworks switches a model deployment's tracing off, in UTC; `None` before it is first switched on."""
        return self._from_epoch_ms(self._active_until)

    @public
    @property
    def expired_at(self) -> datetime | None:
        """When Hopsworks switched tracing off because its `duration_days` ran out, in UTC, or `None`.

        Cleared when tracing is switched on again.
        """
        return self._from_epoch_ms(self._expired_at)

    @staticmethod
    def _from_epoch_ms(epoch_ms: int | None) -> datetime | None:
        if epoch_ms is None:
            return None
        return datetime.fromtimestamp(epoch_ms / 1000, tz=timezone.utc)

    @public
    @property
    def otel_tracing_storage(self):
        """Where traces are stored, or `None` when Hopsworks chooses."""
        return self._otel_tracing_storage

    @otel_tracing_storage.setter
    def otel_tracing_storage(self, otel_tracing_storage: str | None):
        self._otel_tracing_storage = self._validate_otel_tracing_storage(
            otel_tracing_storage
        )

    @public
    @property
    def input_token_price_per_million_tokens(self):
        """Optional input token price used to compute trace cost metrics."""
        return self._input_token_price_per_million_tokens

    @input_token_price_per_million_tokens.setter
    def input_token_price_per_million_tokens(
        self, input_token_price_per_million_tokens: float | None
    ):
        self._input_token_price_per_million_tokens = (
            input_token_price_per_million_tokens
        )

    @public
    @property
    def output_token_price_per_million_tokens(self):
        """Optional output token price used to compute trace cost metrics."""
        return self._output_token_price_per_million_tokens

    @output_token_price_per_million_tokens.setter
    def output_token_price_per_million_tokens(
        self, output_token_price_per_million_tokens: float | None
    ):
        self._output_token_price_per_million_tokens = (
            output_token_price_per_million_tokens
        )

    @public
    @property
    def sampling_percentage(self):
        """Percentage of a model deployment's requests that are traced; `None` traces 10%."""
        return self._sampling_percentage

    @sampling_percentage.setter
    def sampling_percentage(self, sampling_percentage: float | None):
        self._sampling_percentage = self._validate_sampling_percentage(
            sampling_percentage
        )

    def __repr__(self):
        return (
            "DeploymentTracingConfig("
            f"enabled: {self._enabled!r}, "
            f"otel_tracing_storage: {self._otel_tracing_storage!r}, "
            f"input_token_price_per_million_tokens: "
            f"{self._input_token_price_per_million_tokens!r}, "
            f"output_token_price_per_million_tokens: "
            f"{self._output_token_price_per_million_tokens!r}, "
            f"sampling_percentage: {self._sampling_percentage!r}, "
            f"active: {self._active!r}, "
            f"paused_reason: {self._paused_reason!r}, "
            f"duration_days: {self._duration_days!r}, "
            f"active_until: {self.active_until!r}, "
            f"expired_at: {self.expired_at!r})"
        )
