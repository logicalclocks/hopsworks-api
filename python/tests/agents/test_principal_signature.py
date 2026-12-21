"""The gateway's signature over the caller: a principal header alone is not proof."""

import base64
import time

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from hopsworks_agents.protocol import scope


#: The vector the authenticator's and the backend's tests pin: the seed stays in
#: the Hopsworks namespace, the pods get only the public key.
SEED = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8"
PUBLIC_KEY = "A6EHv_POEL4dcN0Y50vAmWfk1jCbpQ1fHdyGZBJVMbg"
SIGNATURE = "lIWMCtDpLgbUhET0tN0KIa2hxOMRHcebJoduau2fMIFYq11JRFEjOeprt91-97k541we4t8S83r3eJGC2rQEDw"
AUDIENCE = "proj1/agent"


def b64(raw):
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()


def unb64(text):
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def sign(principal, kind, at, audience=AUDIENCE, seed=SEED):
    key = Ed25519PrivateKey.from_private_bytes(unb64(seed))
    message = f"{scope.SIGNATURE_CONTEXT}\n{audience}\n{principal}\n{kind}\n{at}"
    return b64(key.sign(message.encode()))


def headers(principal="user:alice", kind="apikey", at=None, signature=None):
    at = int(time.time()) if at is None else at
    return {
        scope.PRINCIPAL_HEADER: principal,
        scope.AUTH_KIND_HEADER: kind,
        scope.TIME_HEADER: str(at),
        scope.SIGNATURE_HEADER: sign(principal, kind, at)
        if signature is None
        else signature,
    }


@pytest.fixture
def keyed(monkeypatch):
    monkeypatch.setenv(scope.PRINCIPAL_KEY_ENV, PUBLIC_KEY)
    monkeypatch.setenv(scope.PRINCIPAL_AUDIENCE_ENV, AUDIENCE)


def test_the_shared_vector_is_what_the_authenticator_signs():
    assert sign("user:alice", "apikey", 1700000000) == SIGNATURE
    public = Ed25519PrivateKey.from_private_bytes(unb64(SEED)).public_key()
    raw = public.public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw
    )
    assert b64(raw) == PUBLIC_KEY


def test_the_shared_vector_verifies_with_the_public_key(keyed, monkeypatch):
    monkeypatch.setattr(scope.time, "time", lambda: 1700000000)
    vector = headers(at=1700000000, signature=SIGNATURE)
    assert scope._header_principal(vector) == "user:alice"


def test_a_signed_principal_is_the_caller(keyed):
    assert scope._header_principal(headers()) == "user:alice"


# built when the case runs, not when it is collected: a time taken at collection
# drifts back into the window while the rest of the suite runs
@pytest.mark.parametrize(
    "forged",
    [
        # no signature at all: a workload that reached the pod around the gateway
        lambda: {scope.PRINCIPAL_HEADER: "user:alice"},
        # another caller's signature, replayed for a different principal
        lambda: {**headers(principal="user:bob"), scope.PRINCIPAL_HEADER: "user:alice"},
        # the auth kind changed after signing
        lambda: {**headers(), scope.AUTH_KIND_HEADER: "jwt"},
        # signed for another deployment: replayed from where it was valid
        lambda: headers(
            signature=sign(
                "user:alice", "apikey", int(time.time()), audience="proj1/other"
            )
        ),
        # signed with another key, as anyone holding only the public key must
        lambda: headers(
            signature=sign("user:alice", "apikey", int(time.time()), seed="B" * 43)
        ),
        # too old, or from the future
        lambda: headers(at=int(time.time()) - scope.SIGNATURE_MAX_AGE_S - 5),
        lambda: headers(at=int(time.time()) + scope.SIGNATURE_MAX_AGE_S + 5),
        # garbage in the time or the signature
        lambda: {**headers(), scope.TIME_HEADER: "soon"},
        lambda: {**headers(), scope.SIGNATURE_HEADER: "not base64!"},
    ],
    ids=[
        "unsigned",
        "replayed",
        "kind",
        "other_deployment",
        "other_key",
        "old",
        "future",
        "garbage_time",
        "garbage_signature",
    ],
)
def test_an_unsigned_or_forged_principal_is_no_caller(keyed, forged):
    assert scope._header_principal(forged()) is None


def test_a_request_held_through_a_cold_start_is_still_its_callers(keyed, monkeypatch):
    # the gateway signs when the request arrives and holds it while a
    # deployment scaled to zero starts: the platform says for how long
    held = headers(at=int(time.time()) - 700)
    assert scope._header_principal(held) is None
    monkeypatch.setenv(scope.SIGNATURE_MAX_AGE_ENV, "900")
    assert scope._header_principal(held) == "user:alice"
    # older than that, or ahead of the clock by more than the allowance: no
    assert scope._header_principal(headers(at=int(time.time()) - 905)) is None
    ahead = headers(at=int(time.time()) + scope.SIGNATURE_MAX_AGE_S + 5)
    assert scope._header_principal(ahead) is None


@pytest.mark.parametrize("value", ["soon", "-1", "10"])
def test_a_max_age_that_is_no_number_or_too_short_is_the_default(
    keyed, monkeypatch, value
):
    monkeypatch.setenv(scope.SIGNATURE_MAX_AGE_ENV, value)
    assert scope._header_principal(headers(at=int(time.time()) - 200)) == "user:alice"
    assert scope._header_principal(headers(at=int(time.time()) - 305)) is None


def test_without_the_audience_nothing_verifies(keyed, monkeypatch):
    # the key alone cannot say which deployment a signature is for
    monkeypatch.delenv(scope.PRINCIPAL_AUDIENCE_ENV)
    assert scope._header_principal(headers()) is None


def test_an_unreadable_key_verifies_nothing(keyed, monkeypatch):
    monkeypatch.setenv(scope.PRINCIPAL_KEY_ENV, "%%%")
    assert scope._header_principal(headers()) is None


def test_on_a_deployment_a_forged_principal_is_refused(keyed, monkeypatch):
    monkeypatch.setenv("DEPLOYMENT_ID", "42")
    with pytest.raises(scope.PrincipalRequired):
        scope._principal_of({scope.PRINCIPAL_HEADER: "user:alice"})
    assert scope._principal_of(headers()) == "user:alice"


def test_without_the_key_the_header_is_taken_as_it_comes(monkeypatch):
    # an older platform, or a local run: nothing to verify with
    monkeypatch.delenv(scope.PRINCIPAL_KEY_ENV, raising=False)
    assert scope._header_principal({scope.PRINCIPAL_HEADER: "user:alice"}) == (
        "user:alice"
    )
