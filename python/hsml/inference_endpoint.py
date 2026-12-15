#
#   Copyright 2022 Logical Clocks AB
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
from __future__ import annotations

import random

import humps
from hopsworks_common import util
from hopsworks_common.constants import INFERENCE_ENDPOINTS


class InferenceEndpointPort:
    """Port of an inference endpoint.

    Parameters:
        name:
            Name of the port.
            It typically defines the purpose of the port (e.g., HTTP, HTTPS, STATUS-PORT, TLS)
        number: Port number.
    """

    def __init__(self, name: str, number: int, **kwargs):
        self._name = name
        self._number = number

    @classmethod
    def from_response_json(cls, json_dict):
        json_decamelized = humps.decamelize(json_dict)
        return cls.from_json(json_decamelized)

    @classmethod
    def from_json(cls, json_decamelized):
        return InferenceEndpointPort(**cls.extract_fields_from_json(json_decamelized))

    @classmethod
    def extract_fields_from_json(cls, json_decamelized):
        kwargs = {}
        kwargs["name"] = util._extract_field_from_json(json_decamelized, "name")
        kwargs["number"] = util._extract_field_from_json(json_decamelized, "number")
        return kwargs

    def to_dict(self):
        return {"name": self._name, "number": self._number}

    @property
    def name(self):
        """Name of the inference endpoint port."""
        return self._name

    @property
    def number(self):
        """Port number of the inference endpoint port."""
        return self._number

    def __repr__(self):
        return f"InferenceEndpointPort(name: {self._name!r})"


#: The name of the port each protocol is served on.
_PORT_OF_SCHEME = {
    "http": INFERENCE_ENDPOINTS.PORT_NAME_HTTP,
    "https": INFERENCE_ENDPOINTS.PORT_NAME_HTTPS,
}


class InferenceEndpoint:
    """Inference endpoint available in the current project for model inference.

    Parameters:
        type: Type of inference endpoint (e.g., NODE, KUBE_CLUSTER, LOAD_BALANCER).
        hosts: List of hosts of the inference endpoint.
        ports: List of ports of the inference endpoint.
        scheme: The protocol the endpoint is reached over, `http` or `https`, as Hopsworks states it.
        url: The base URL of the endpoint, as Hopsworks states it.
    """

    def __init__(
        self,
        type: str,
        hosts: list[str],
        ports: list[InferenceEndpointPort] | None,
        scheme: str | None = None,
        url: str | None = None,
        **kwargs,
    ):
        self._type = type
        self._hosts = hosts
        self._ports = ports
        self._scheme = scheme
        self._url = url

    def _get_scheme(self) -> str:
        """The protocol to reach the endpoint over.

        Hopsworks says which since 5.3; for an older one it is worked out from the ports, as before: `https` when the endpoint has a port by that name, else `http`.
        """
        if self._scheme in _PORT_OF_SCHEME:
            return self._scheme
        https = self._get_port(INFERENCE_ENDPOINTS.PORT_NAME_HTTPS)
        return "https" if https is not None else "http"

    def _get_scheme_port(self) -> InferenceEndpointPort | None:
        """The port of the protocol the endpoint is reached over."""
        return self._get_port(_PORT_OF_SCHEME[self._get_scheme()])

    def _get_any_host(self):
        """Get any host available."""
        return random.choice(self._hosts) if self._hosts is not None else None

    def _get_port(self, name):
        """Get port by name.

        Parameters:
            name: name of the port to retrieve
        """
        if self._ports is not None:
            for port in self._ports:
                if port.name == name:
                    return port
        return None

    @classmethod
    def from_response_json(cls, json_dict):
        json_decamelized = humps.decamelize(json_dict)
        if isinstance(json_decamelized, list):
            if len(json_decamelized) == 0:
                return []
            return [cls.from_json(endpoint) for endpoint in json_decamelized]
        if "count" in json_decamelized:
            if json_decamelized["count"] == 0:
                return []
            return [cls.from_json(endpoint) for endpoint in json_decamelized["items"]]
        return cls.from_json(json_decamelized)

    @classmethod
    def from_json(cls, json_decamelized):
        return InferenceEndpoint(**cls.extract_fields_from_json(json_decamelized))

    @classmethod
    def extract_fields_from_json(cls, json_decamelized):
        kwargs = {}
        kwargs["type"] = util._extract_field_from_json(json_decamelized, "type")
        kwargs["hosts"] = util._extract_field_from_json(json_decamelized, "hosts")
        kwargs["ports"] = util._extract_field_from_json(
            obj=json_decamelized, fields="ports", as_instance_of=InferenceEndpointPort
        )
        kwargs["scheme"] = util._extract_field_from_json(json_decamelized, "scheme")
        kwargs["url"] = util._extract_field_from_json(json_decamelized, "url")
        return kwargs

    def to_dict(self):
        return {
            "type": self._type,
            "hosts": self._hosts,
            "ports": [port.to_dict() for port in self._ports or []],
            "scheme": self._scheme,
            "url": self._url,
        }

    @property
    def type(self):
        """Type of inference endpoint."""
        return self._type

    @property
    def hosts(self):
        """Hosts of the inference endpoint."""
        return self._hosts

    @property
    def ports(self):
        """Ports of the inference endpoint."""
        return self._ports

    @property
    def scheme(self) -> str | None:
        """The protocol the endpoint is reached over, `http` or `https`; `None` from a Hopsworks that does not state it."""
        return self._scheme

    @property
    def url(self) -> str | None:
        """The base URL of the endpoint, such as `https://inference.example.com`; `None` from a Hopsworks that does not state it."""
        return self._url

    def __repr__(self):
        return f"InferenceEndpoint(type: {self._type!r})"


def _get_endpoint_by_type(endpoints, type) -> InferenceEndpoint:
    for endpoint in endpoints:
        if endpoint.type == type:
            return endpoint
    return None
