#
#   Copyright 2024 Hopsworks AB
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

import grpc
from hopsworks_apigen import also_available_as
from hopsworks_common.client.istio.grpc.proto.grpc_predict_v2_pb2_grpc import (
    GRPCInferenceServiceStub,
)
from hopsworks_common.client.istio.utils.infer_type import InferRequest, InferResponse


@also_available_as("hsml.client.istio.grpc.inference_client._PathPrefixInterceptor")
class _PathPrefixInterceptor(grpc.UnaryUnaryClientInterceptor):
    """Interceptor that prepends a path prefix to gRPC method calls for path-based routing."""

    def __init__(self, path_prefix: str):
        self._path_prefix = path_prefix

    def intercept_unary_unary(self, continuation, client_call_details, request):
        new_method = self._path_prefix + client_call_details.method
        new_details = _ClientCallDetails(
            method=new_method,
            timeout=client_call_details.timeout,
            metadata=client_call_details.metadata,
            credentials=client_call_details.credentials,
            wait_for_ready=client_call_details.wait_for_ready,
            compression=client_call_details.compression,
        )
        return continuation(new_details, request)


@also_available_as("hsml.client.istio.grpc.inference_client._ClientCallDetails")
class _ClientCallDetails(
    grpc.ClientCallDetails,
):
    """Implementation of grpc.ClientCallDetails for use by interceptors."""

    def __init__(
        self, method, timeout, metadata, credentials, wait_for_ready, compression
    ):
        self.method = method
        self.timeout = timeout
        self.metadata = metadata
        self.credentials = credentials
        self.wait_for_ready = wait_for_ready
        self.compression = compression


#: How long the gateway may take to present its certificate, in seconds.
CERTIFICATE_TIMEOUT_S = 10


def _presented_certificate(url: str) -> bytes:
    """The certificate the server at `host:port` presents, as PEM."""
    import ssl

    host, _, port = url.rpartition(":")
    return ssl.get_server_certificate(
        (host.strip("[]"), int(port)), timeout=CERTIFICATE_TIMEOUT_S
    ).encode()


def _certificate_name(pem: bytes) -> str | None:
    """A name the certificate is issued for: a DNS name, else an address, else its common name.

    None when it cannot be read; the channel then checks the name it was given.
    """
    try:
        from cryptography import x509
        from cryptography.x509.oid import NameOID

        certificate = x509.load_pem_x509_certificate(pem)
        try:
            names = certificate.extensions.get_extension_for_class(
                x509.SubjectAlternativeName
            ).value
            for name in names.get_values_for_type(x509.DNSName):
                # a wildcard covers any one label in its place
                return name.replace("*", "gateway", 1)
            for address in names.get_values_for_type(x509.IPAddress):
                return str(address)
        except x509.ExtensionNotFound:
            pass
        common = certificate.subject.get_attributes_for_oid(NameOID.COMMON_NAME)
        return str(common[0].value) if common else None
    except Exception:  # noqa: BLE001 -- an unreadable certificate names nothing
        return None


@also_available_as("hsml.client.istio.grpc.inference_client.GRPCInferenceServerClient")
class GRPCInferenceServerClient:
    def __init__(
        self,
        url,
        serving_api_key,
        path_prefix=None,
        secure=False,
        trust_store_path=None,
        verify=True,
    ):
        channel_opt = [
            ("grpc.max_send_message_length", -1),
            ("grpc.max_receive_message_length", -1),
        ]

        # Authentication is done via API Key in the Authorization header
        if secure:
            # the gateway terminates TLS: verified against the trust store the
            # client was given, else the system's certificate authorities
            roots = None
            if trust_store_path:
                with open(trust_store_path, "rb") as trust_store:
                    roots = trust_store.read()
            elif not verify:
                # gRPC has no switch for an unverified TLS channel. A client set
                # up without verification trusts the certificate the gateway
                # presents, which is what its REST requests amount to.
                # Its REST requests skip the name check as well, so the channel
                # checks the certificate against a name it carries: a gateway
                # whose certificate names a DNS name is reached at its load
                # balancer's address all the same.
                roots = _presented_certificate(url)
                name = _certificate_name(roots)
                if name:
                    channel_opt.append(("grpc.ssl_target_name_override", name))
            self._channel = grpc.secure_channel(
                url,
                grpc.ssl_channel_credentials(root_certificates=roots),
                options=channel_opt,
            )
        else:
            self._channel = grpc.insecure_channel(url, options=channel_opt)

        # Apply path prefix interceptor for path-based routing
        if path_prefix:
            self._channel = grpc.intercept_channel(
                self._channel, _PathPrefixInterceptor(path_prefix)
            )

        self._client_stub = GRPCInferenceServiceStub(self._channel)
        self._serving_api_key = serving_api_key

    def __enter__(self):
        return self

    def __exit__(self, type, value, traceback):
        self.close()

    def __del__(self):
        """It is called during object garbage collection."""
        self.close()

    def close(self):
        """Close the client. Future calls to server will result in an Error."""
        self._channel.close()

    def infer(self, infer_request: InferRequest, headers=None, client_timeout=None):
        headers = {} if headers is None else headers
        headers["authorization"] = "ApiKey " + self._serving_api_key
        metadata = headers.items()

        # convert the InferRequest to a ModelInferRequest message
        request = infer_request.to_grpc()

        try:
            # send request
            model_infer_response = self._client_stub.ModelInfer(
                request=request, metadata=metadata, timeout=client_timeout
            )
        except grpc.RpcError as rpc_error:
            raise rpc_error

        # convert back the ModelInferResponse message to InferResponse
        return InferResponse.from_grpc(model_infer_response)
