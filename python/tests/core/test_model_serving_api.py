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

import pytest
from hsml.constants import INFERENCE_ENDPOINTS
from hsml.core.model_serving_api import ModelServingApi
from hsml.inference_endpoint import InferenceEndpoint, InferenceEndpointPort


def _endpoint(endpoint_type, ports):
    return InferenceEndpoint(
        type=endpoint_type,
        hosts=["host.example"],
        ports=[InferenceEndpointPort(name, number) for name, number in ports],
    )


class TestIstioInitIfAvailable:
    # Regression tests for hsml.core.model_serving_api.ModelServingApi._istio_init_if_available.
    # The external-LB branch used to dereference a None endpoint when the cluster had no
    # load balancer configured; the fallback print path must be reachable.

    @pytest.fixture
    def api(self, mocker):
        api = ModelServingApi()
        mocker.patch.object(api, "_serving_api")
        return api

    @pytest.fixture(autouse=True)
    def _istio_stubs(self, mocker):
        mocker.patch(
            "hsml.core.model_serving_api.client._is_kserve_installed", return_value=True
        )
        mocker.patch(
            "hsml.core.model_serving_api.client.istio._get_instance", return_value=None
        )
        self.istio_init = mocker.patch("hsml.core.model_serving_api.client.istio.init")

    def test_skips_when_kserve_not_installed(self, mocker, api):
        mocker.patch(
            "hsml.core.model_serving_api.client._is_kserve_installed",
            return_value=False,
        )

        api._istio_init_if_available()

        api._serving_api._get_inference_endpoints.assert_not_called()
        self.istio_init.assert_not_called()

    def test_skips_when_istio_already_initialized(self, mocker, api):
        mocker.patch(
            "hsml.core.model_serving_api.client.istio._get_instance",
            return_value=object(),
        )

        api._istio_init_if_available()

        api._serving_api._get_inference_endpoints.assert_not_called()
        self.istio_init.assert_not_called()

    # internal (non-external) client

    def test_internal_uses_kube_cluster_http_port(self, mocker, api):
        mocker.patch(
            "hsml.core.model_serving_api.client._is_external", return_value=False
        )
        api._serving_api._get_inference_endpoints.return_value = [
            _endpoint(
                INFERENCE_ENDPOINTS.ENDPOINT_TYPE_KUBE_CLUSTER,
                [(INFERENCE_ENDPOINTS.PORT_NAME_HTTP, 80)],
            )
        ]

        api._istio_init_if_available()

        self.istio_init.assert_called_once_with("host.example", 80)

    def test_internal_raises_when_kube_cluster_missing(self, mocker, api):
        mocker.patch(
            "hsml.core.model_serving_api.client._is_external", return_value=False
        )
        api._serving_api._get_inference_endpoints.return_value = [
            _endpoint(
                INFERENCE_ENDPOINTS.ENDPOINT_TYPE_LOAD_BALANCER,
                [(INFERENCE_ENDPOINTS.PORT_NAME_HTTP, 80)],
            )
        ]

        with pytest.raises(ValueError, match="KUBE_CLUSTER"):
            api._istio_init_if_available()
        self.istio_init.assert_not_called()

    # external client

    def test_external_load_balancer_https_preferred(self, mocker, api):
        mocker.patch(
            "hsml.core.model_serving_api.client._is_external", return_value=True
        )
        fake_client = mocker.MagicMock()
        fake_client._project_name = "proj"
        fake_client._auth._token = "tok"
        mocker.patch(
            "hsml.core.model_serving_api.client._get_instance", return_value=fake_client
        )
        api._serving_api._get_inference_endpoints.return_value = [
            _endpoint(
                INFERENCE_ENDPOINTS.ENDPOINT_TYPE_LOAD_BALANCER,
                [
                    (INFERENCE_ENDPOINTS.PORT_NAME_HTTP, 80),
                    (INFERENCE_ENDPOINTS.PORT_NAME_HTTPS, 443),
                ],
            )
        ]

        api._istio_init_if_available()

        self.istio_init.assert_called_once_with(
            "host.example", 443, "proj", "tok", scheme="https", url=None
        )

    def test_external_load_balancer_falls_back_to_http(self, mocker, api):
        mocker.patch(
            "hsml.core.model_serving_api.client._is_external", return_value=True
        )
        fake_client = mocker.MagicMock()
        fake_client._project_name = "proj"
        fake_client._auth._token = "tok"
        mocker.patch(
            "hsml.core.model_serving_api.client._get_instance", return_value=fake_client
        )
        api._serving_api._get_inference_endpoints.return_value = [
            _endpoint(
                INFERENCE_ENDPOINTS.ENDPOINT_TYPE_LOAD_BALANCER,
                [(INFERENCE_ENDPOINTS.PORT_NAME_HTTP, 80)],
            )
        ]

        api._istio_init_if_available()

        self.istio_init.assert_called_once_with(
            "host.example", 80, "proj", "tok", scheme="http", url=None
        )

    def test_external_no_load_balancer_falls_back_without_crashing(
        self, mocker, capsys, api
    ):
        # Regression: previously raised AttributeError: 'NoneType' object has no attribute 'get_port'
        # when the cluster had no LOAD_BALANCER inference endpoint configured.
        mocker.patch(
            "hsml.core.model_serving_api.client._is_external", return_value=True
        )
        api._serving_api._get_inference_endpoints.return_value = [
            _endpoint(
                INFERENCE_ENDPOINTS.ENDPOINT_TYPE_KUBE_CLUSTER,
                [(INFERENCE_ENDPOINTS.PORT_NAME_HTTP, 80)],
            )
        ]

        api._istio_init_if_available()

        self.istio_init.assert_not_called()
        assert "External IP not configured" in capsys.readouterr().out


class TestGet:
    @pytest.fixture
    def api(self, mocker):
        mocker.patch("hsml.core.model_serving_api.dataset_api.DatasetApi")
        mocker.patch("hsml.core.model_serving_api.serving_api.ServingApi")
        mocker.patch(
            "hsml.core.model_serving_api.client._get_instance",
            return_value=mocker.Mock(_project_name="proj", _project_id=7),
        )
        return ModelServingApi()

    def test_passes_the_project_namespace_through(self, api):
        ms = api._get("pre-created-ns")

        assert ms.project_name == "proj"
        assert ms.project_id == 7
        assert ms.project_namespace == "pre-created-ns"

    def test_namespace_is_optional(self, api):
        ms = api._get()

        assert ms.project_namespace is None


class TestTheStatedAddressReachesEveryClient:
    """What Hopsworks states for the endpoint is what the REST client and the gRPC channel use."""

    @pytest.fixture
    def external(self, mocker):
        mocker.patch(
            "hsml.core.model_serving_api.client._is_kserve_installed", return_value=True
        )
        mocker.patch(
            "hsml.core.model_serving_api.client.istio._get_instance", return_value=None
        )
        mocker.patch(
            "hsml.core.model_serving_api.client._is_external", return_value=True
        )
        fake_client = mocker.MagicMock()
        fake_client._project_name = "proj"
        fake_client._auth._token = "tok"
        mocker.patch(
            "hsml.core.model_serving_api.client._get_instance", return_value=fake_client
        )
        api = ModelServingApi()
        mocker.patch.object(api, "_serving_api")
        return api

    def test_the_base_url_is_the_one_hopsworks_states(self, mocker, external):
        init = mocker.patch("hsml.core.model_serving_api.client.istio.init")
        external._serving_api._get_inference_endpoints.return_value = [
            InferenceEndpoint(
                type=INFERENCE_ENDPOINTS.ENDPOINT_TYPE_LOAD_BALANCER,
                hosts=["fd00::120"],
                ports=[InferenceEndpointPort(INFERENCE_ENDPOINTS.PORT_NAME_HTTPS, 443)],
                scheme="https",
                url="https://[fd00::120]",
            )
        ]
        external._istio_init_if_available()
        init.assert_called_once_with(
            "fd00::120", 443, "proj", "tok", scheme="https", url="https://[fd00::120]"
        )

    def test_an_endpoint_with_no_ports_is_refused_by_what_it_is(self, mocker, external):
        mocker.patch("hsml.core.model_serving_api.client.istio.init")
        external._serving_api._get_inference_endpoints.return_value = [
            InferenceEndpoint(
                type=INFERENCE_ENDPOINTS.ENDPOINT_TYPE_LOAD_BALANCER,
                hosts=["host.example"],
                ports=None,
                scheme="https",
            )
        ]
        with pytest.raises(ValueError, match="host.example.*no https port"):
            external._istio_init_if_available()

    def _external_client(self, **kwargs):
        from hopsworks_common.client.istio import external as istio_external

        return istio_external.Client(
            kwargs.pop("host", "host.example"),
            kwargs.pop("port", 443),
            "proj",
            "tok",
            **kwargs,
        )

    def test_the_rest_client_uses_the_stated_url_and_builds_one_without_it(self):
        stated = self._external_client(
            scheme="https", url="https://inference.example.com"
        )
        assert stated._base_url == "https://inference.example.com"
        older = self._external_client(port=80, scheme="http")
        assert older._base_url == "http://host.example:80"
        # an IPv6 address goes in brackets, as in the URL Hopsworks states
        v6 = self._external_client(host="fd00::120", scheme="https")
        assert v6._base_url == "https://[fd00::120]:443"

    @pytest.mark.parametrize(
        ("scheme", "port", "secure"), [("https", 443, True), ("http", 80, False)]
    )
    def test_the_grpc_channel_speaks_what_the_endpoint_is_reached_over(
        self, mocker, scheme, port, secure
    ):
        grpc = pytest.importorskip("grpc")
        made = mocker.patch(
            "hopsworks_common.client.istio.base.GRPCInferenceServerClient"
        )
        client = self._external_client(port=port, scheme=scheme)
        client._create_grpc_channel("/v1/ns/model")
        made.assert_called_once_with(
            url=f"host.example:{port}",
            path_prefix="/v1/ns/model",
            serving_api_key="tok",
            secure=secure,
            trust_store_path=None,
            verify=False,
        )
        # and the channel itself is the kind asked for
        from hopsworks_common.client.istio.grpc import inference_client

        tls = mocker.patch.object(grpc, "secure_channel")
        plain = mocker.patch.object(grpc, "insecure_channel")
        mocker.patch.object(inference_client, "GRPCInferenceServiceStub")
        inference_client.GRPCInferenceServerClient(
            url=f"host.example:{port}", serving_api_key="tok", secure=secure
        )
        assert tls.called is secure
        assert plain.called is not secure

    def test_the_grpc_channel_trusts_the_trust_store_the_client_was_given(
        self, mocker, tmp_path
    ):
        grpc = pytest.importorskip("grpc")
        from hopsworks_common.client.istio.grpc import inference_client

        store = tmp_path / "ca.pem"
        store.write_bytes(b"-----BEGIN CERTIFICATE-----\n")
        credentials = mocker.patch.object(grpc, "ssl_channel_credentials")
        mocker.patch.object(grpc, "secure_channel")
        mocker.patch.object(inference_client, "GRPCInferenceServiceStub")
        inference_client.GRPCInferenceServerClient(
            url="host.example:443",
            serving_api_key="tok",
            secure=True,
            trust_store_path=str(store),
        )
        credentials.assert_called_once_with(
            root_certificates=b"-----BEGIN CERTIFICATE-----\n"
        )

    def test_a_client_set_up_without_verification_trusts_what_the_gateway_presents(
        self, mocker
    ):
        grpc = pytest.importorskip("grpc")
        from hopsworks_common.client.istio.grpc import inference_client

        presented = mocker.patch.object(
            inference_client, "_presented_certificate", return_value=b"PEM"
        )
        credentials = mocker.patch.object(grpc, "ssl_channel_credentials")
        mocker.patch.object(grpc, "secure_channel")
        mocker.patch.object(inference_client, "GRPCInferenceServiceStub")
        inference_client.GRPCInferenceServerClient(
            url="10.0.0.120:443", serving_api_key="tok", secure=True, verify=False
        )
        presented.assert_called_once_with("10.0.0.120:443")
        credentials.assert_called_once_with(root_certificates=b"PEM")
        # verified by default: the system's authorities, nothing fetched
        presented.reset_mock()
        credentials.reset_mock()
        inference_client.GRPCInferenceServerClient(
            url="10.0.0.120:443", serving_api_key="tok", secure=True
        )
        presented.assert_not_called()
        credentials.assert_called_once_with(root_certificates=None)

    def test_an_unverified_channel_checks_the_certificate_against_a_name_it_carries(
        self, mocker
    ):
        grpc = pytest.importorskip("grpc")
        import datetime
        import ipaddress

        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import ec
        from cryptography.x509.oid import NameOID
        from hopsworks_common.client.istio.grpc import inference_client

        def certificate(names, common="gateway"):
            key = ec.generate_private_key(ec.SECP256R1())
            subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common)])
            now = datetime.datetime.now(datetime.timezone.utc)
            builder = (
                x509.CertificateBuilder()
                .subject_name(subject)
                .issuer_name(subject)
                .public_key(key.public_key())
                .serial_number(x509.random_serial_number())
                .not_valid_before(now)
                .not_valid_after(now + datetime.timedelta(days=1))
            )
            if names:
                builder = builder.add_extension(
                    x509.SubjectAlternativeName(names), critical=False
                )
            return builder.sign(key, hashes.SHA256()).public_bytes(
                serialization.Encoding.PEM
            )

        named = certificate([x509.DNSName("inference.example.com")])
        assert inference_client._certificate_name(named) == "inference.example.com"
        wildcard = certificate([x509.DNSName("*.example.com")])
        assert inference_client._certificate_name(wildcard) == "gateway.example.com"
        address = certificate([x509.IPAddress(ipaddress.ip_address("10.0.0.120"))])
        assert inference_client._certificate_name(address) == "10.0.0.120"
        assert inference_client._certificate_name(certificate([])) == "gateway"
        assert inference_client._certificate_name(b"not a certificate") is None

        # the client was given the load balancer's address; the certificate names a DNS name
        mocker.patch.object(
            inference_client, "_presented_certificate", return_value=named
        )
        channel = mocker.patch.object(grpc, "secure_channel")
        mocker.patch.object(grpc, "ssl_channel_credentials")
        mocker.patch.object(inference_client, "GRPCInferenceServiceStub")
        inference_client.GRPCInferenceServerClient(
            url="10.0.0.120:443", serving_api_key="tok", secure=True, verify=False
        )
        options = dict(channel.call_args.kwargs["options"])
        assert options["grpc.ssl_target_name_override"] == "inference.example.com"
        # a verified channel checks the name it was given
        inference_client.GRPCInferenceServerClient(
            url="inference.example.com:443", serving_api_key="tok", secure=True
        )
        options = dict(channel.call_args.kwargs["options"])
        assert "grpc.ssl_target_name_override" not in options

    def test_the_gateway_is_given_a_bounded_time_to_present_its_certificate(
        self, mocker
    ):
        import ssl

        from hopsworks_common.client.istio.grpc import inference_client

        fetch = mocker.patch.object(ssl, "get_server_certificate", return_value="PEM")
        assert inference_client._presented_certificate("[fd00::120]:443") == b"PEM"
        fetch.assert_called_once_with(
            ("fd00::120", 443), timeout=inference_client.CERTIFICATE_TIMEOUT_S
        )
