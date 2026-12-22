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
"""Embed text with Hopsworks embedding deployments, as the caller.

Two deployments serve the same model: one for agent queries, one for builds
and refreshes. Each is named by configuration, never by a key.

    HOPSABLE_EMBEDDING_PROJECT           the project serving the deployments
    HOPSABLE_EMBEDDING_MODEL             the model name sent in each request, and the one each answer must report
    HOPSABLE_EMBEDDING_IMAGE_MODEL       the same for the image model, which serves images and texts in one vector space
    HOPSABLE_EMBEDDING_DEPLOYMENT        the query deployment, default ``embedder``
    HOPSABLE_EMBEDDING_BUILD_DEPLOYMENT  the build deployment, default ``embedderbuild``
    (the image model's deployments are ``embedderimage`` for queries and ``embedderimagebuild`` for builds)
    HOPSABLE_EMBEDDING_QUERY_DEADLINE_S  seconds one query call may take in all, default 30
    HOPSABLE_EMBEDDING_BUILD_DEADLINE_S  seconds one build call may take in all, default 600

The call goes through the Istio ingress the way ``deployment.predict`` does,
with the caller's own credentials: in a job or a deployment that is its
serving API key (``Authorization: ApiKey``); outside a cluster it falls back to
the Hopsworks inference route of the serving project. No other key is read.

The request is OpenAI's embeddings body inside KServe's envelope. For the
image model an input is also ``{"image": "<base64 JPEG>"}``, a JPEG of exactly
224 by 224 pixels and at most 64 KiB (:func:`jpeg_224` makes one)::

    {"instances": [{"model": "<model>", "input": ["text", ...]}]}
    {"predictions": [{"model": "<model>", "data": [{"embedding": [...]}, ...]}]}

A busy pod answers 429 with ``Retry-After`` at once. That, and a connection that
failed before a byte was sent, are the only retried failures: with the
``Retry-After`` wait plus jitter, or an exponential backoff when that is longer,
inside one deadline that counts the time each attempt took. Every attempt is
one HTTP request: the transport underneath does not retry.

``hops fg embed`` writes groups with :func:`embed_texts` or :func:`embed_prepared`, and the agent ``hops
agent init --search`` writes embeds its queries with :func:`embed_query`.
"""

from __future__ import annotations

import io
import json
import os
import random
import time
from base64 import b64encode
from types import SimpleNamespace
from typing import TYPE_CHECKING

import requests
from hopsworks_apigen import public


if TYPE_CHECKING:
    from collections.abc import Callable, Sequence


PROJECT_ENV = "HOPSABLE_EMBEDDING_PROJECT"
DEPLOYMENT_ENV = "HOPSABLE_EMBEDDING_DEPLOYMENT"
BUILD_DEPLOYMENT_ENV = "HOPSABLE_EMBEDDING_BUILD_DEPLOYMENT"
MODEL_ENV = "HOPSABLE_EMBEDDING_MODEL"
IMAGE_MODEL_ENV = "HOPSABLE_EMBEDDING_IMAGE_MODEL"
QUERY_DEADLINE_ENV = "HOPSABLE_EMBEDDING_QUERY_DEADLINE_S"
BUILD_DEADLINE_ENV = "HOPSABLE_EMBEDDING_BUILD_DEADLINE_S"

DEFAULT_QUERY_DEPLOYMENT = "embedder"
DEFAULT_BUILD_DEPLOYMENT = "embedderbuild"
IMAGE_QUERY_DEPLOYMENT = "embedderimage"
IMAGE_BUILD_DEPLOYMENT = "embedderimagebuild"

#: What the image deployments accept: a JPEG of IMAGE_SIDE by IMAGE_SIDE pixels, at most IMAGE_MAX_BYTES decoded.
IMAGE_SIDE = 224
IMAGE_MAX_BYTES = 64 * 1024
#: JPEG qualities tried in turn until the image fits IMAGE_MAX_BYTES.
IMAGE_QUALITIES = (90, 80, 70, 60, 50, 40, 30, 20, 10)

#: Texts per request, as the deployments cap them: the query one takes 8, the build one 64.
QUERY_BATCH = 8
BUILD_BATCH = 64
#: Seconds one call may take in all, attempts and waits included.
QUERY_DEADLINE_S = 30.0
BUILD_DEADLINE_S = 600.0
#: Seconds to connect for one attempt; the read waits for what is left of the deadline.
CONNECT_TIMEOUT_S = 10.0
#: Backoff between attempts: the first wait, doubling up to the cap, before jitter.
BACKOFF_FIRST_S = 0.5
BACKOFF_MAX_S = 8.0
#: Jitter added to each wait, as a fraction of it.
JITTER = 0.25
#: Wait used when a 429 carries no usable Retry-After.
RETRY_AFTER_DEFAULT_S = 1.0

_routes: dict[tuple[str, str], tuple] = {}


class EmbedError(RuntimeError):
    """An embedding call did not complete; it names the deployment and the last status."""


@public
def endpoint(
    project: str | None = None,
    deployment: str | None = None,
    model: str | None = None,
    *,
    build: bool = False,
    image: bool = False,
) -> tuple[str, str, str]:
    """The (project, deployment, model) to embed with: the arguments, else the environment.

    The deployment is the query one, or the build one with ``build``; each has a
    default. With ``image`` the model comes from ``HOPSABLE_EMBEDDING_IMAGE_MODEL``
    and the deployments are ``embedderimage`` and ``embedderimagebuild``.

    Raises:
        ValueError: The project or the model is neither passed nor set in the environment.
    """
    if image:
        deployment = deployment or (
            IMAGE_BUILD_DEPLOYMENT if build else IMAGE_QUERY_DEPLOYMENT
        )
        model_env = IMAGE_MODEL_ENV
    elif build:
        deployment = (
            deployment
            or os.environ.get(BUILD_DEPLOYMENT_ENV)
            or DEFAULT_BUILD_DEPLOYMENT
        )
        model_env = MODEL_ENV
    else:
        deployment = (
            deployment or os.environ.get(DEPLOYMENT_ENV) or DEFAULT_QUERY_DEPLOYMENT
        )
        model_env = MODEL_ENV
    project = project or os.environ.get(PROJECT_ENV)
    model = model or os.environ.get(model_env)
    missing = [
        name
        for name, value in ((PROJECT_ENV, project), (model_env, model))
        if not value
    ]
    if missing:
        raise ValueError(
            "No embedding endpoint is configured: set " + ", ".join(missing) + "."
        )
    return project, deployment, model


@public
def embed_texts(
    texts: list[str],
    *,
    project: str | None = None,
    deployment: str | None = None,
    model: str | None = None,
) -> list[list[float]]:
    """One vector per text, in order, from the build deployment, for builds and refreshes.

    Texts go in requests of ``BUILD_BATCH``, each with its own deadline
    (``BUILD_DEADLINE_S``). An answer with another count of vectors, or from
    another model, raises, so a vector is never paired with the wrong text.

    Raises:
        ValueError: No endpoint is configured, or the answer is not one vector per text of the model.
        EmbedError: The deployment stayed busy past the deadline, or refused the call.
    """
    return _embed(
        texts,
        endpoint(project, deployment, model, build=True),
        BUILD_BATCH,
        _deadline(BUILD_DEADLINE_ENV, BUILD_DEADLINE_S),
    )


@public
def embed_prepared(
    items: Sequence,
    prepare: Callable[[list], list],
    *,
    project: str | None = None,
    deployment: str | None = None,
    model: str | None = None,
) -> list[list[float]]:
    """One vector per item, in order, from the build deployment, with each batch made as its request is sent.

    ``prepare`` turns up to ``BUILD_BATCH`` items into as many inputs (texts or
    ``{"image": ...}`` dicts). It runs once per request, after the one before
    it was answered, so the files behind a large list are read at the pace of
    the deployment and never ahead of it. Pass the image model's endpoint to
    embed images.

    Raises:
        ValueError: No endpoint is configured, or the answer is not one vector per item of the model.
        EmbedError: The deployment stayed busy past the deadline, or refused the call.
    """
    return _embed(
        items,
        endpoint(project, deployment, model, build=True),
        BUILD_BATCH,
        _deadline(BUILD_DEADLINE_ENV, BUILD_DEADLINE_S),
        prepare,
    )


@public
def embed_query(
    text: str,
    *,
    project: str | None = None,
    deployment: str | None = None,
    model: str | None = None,
) -> list[float]:
    """The vector of one query text from the query deployment, within ``QUERY_DEADLINE_S``.

    ``model`` names the model a group was built with. The image model, as
    ``HOPSABLE_EMBEDDING_IMAGE_MODEL`` names it, goes to ``embedderimage``;
    any other model goes to the text query deployment.

    Raises:
        ValueError: No endpoint is configured, or the answer is not one vector of the model.
        EmbedError: The deployment stayed busy past the deadline, or refused the call.
    """
    image = bool(model) and model == os.environ.get(IMAGE_MODEL_ENV)
    return _embed(
        [text],
        endpoint(project, deployment, model, image=image),
        QUERY_BATCH,
        _deadline(QUERY_DEADLINE_ENV, QUERY_DEADLINE_S),
    )[0]


@public
def embed_images(
    paths: Sequence[str | os.PathLike],
    *,
    project: str | None = None,
    deployment: str | None = None,
    model: str | None = None,
) -> list[list[float]]:
    """One vector per image file, in order, from the image query deployment, for an app.

    Each file is read, resized to 224 by 224 and sent as a JPEG, ``QUERY_BATCH``
    files a request, each read just before its request. The vectors share a
    space with the texts of :func:`embed_query`, so an image finds texts and a
    text finds images.

    Raises:
        ValueError: No endpoint is configured, a file is not an image, or the answer is not one vector per image.
        EmbedError: The deployment stayed busy past the deadline, or refused the call.
    """

    def prepare(chunk: list) -> list[dict]:
        out = []
        for path in chunk:
            with open(path, "rb") as f:
                out.append(image_input(jpeg_224(f.read())))
        return out

    return _embed(
        list(paths),
        endpoint(project, deployment, model, image=True),
        QUERY_BATCH,
        _deadline(QUERY_DEADLINE_ENV, QUERY_DEADLINE_S),
        prepare,
    )


def jpeg_224(data: bytes | object) -> bytes:
    """A JPEG of exactly 224 by 224 pixels and at most 64 KiB, from an image's bytes or a Pillow image.

    The picture is squeezed to the square the way the model's own processor
    does, not cropped. The quality drops in steps until the file fits.

    Raises:
        ValueError: The bytes are not an image Pillow reads, or no quality fits the limit.
    """
    try:
        from PIL import Image  # noqa: PLC0415 - Pillow is needed by image callers only
    except ImportError:
        raise ValueError(
            "Embedding images needs Pillow in this Python environment; it is not installed."
        ) from None
    try:
        picture = (
            Image.open(io.BytesIO(data))
            if isinstance(data, bytes | bytearray)
            else data
        )
        picture = picture.convert("RGB").resize(
            (IMAGE_SIDE, IMAGE_SIDE), Image.Resampling.BICUBIC
        )
    except (OSError, ValueError, Image.DecompressionBombError) as exc:
        raise ValueError(f"The input is not an image Pillow can read: {exc}") from exc
    for quality in IMAGE_QUALITIES:
        out = io.BytesIO()
        picture.save(out, "JPEG", quality=quality)
        if out.tell() <= IMAGE_MAX_BYTES:
            return out.getvalue()
    raise ValueError(
        f"The image does not fit {IMAGE_MAX_BYTES} bytes as a {IMAGE_SIDE} by {IMAGE_SIDE} JPEG."
    )


def image_input(jpeg: bytes) -> dict:
    """The request input of one JPEG made by :func:`jpeg_224`."""
    return {"image": b64encode(jpeg).decode("ascii")}


def _deadline(env: str, default: float) -> float:
    raw = os.environ.get(env)
    if not raw:
        return default
    try:
        value = float(raw)
    except ValueError:
        raise ValueError(f"{env} must be a number of seconds, got {raw!r}.") from None
    if value <= 0:
        raise ValueError(f"{env} must be positive, got {raw!r}.")
    return value


def _embed(
    items: Sequence,
    target: tuple[str, str, str],
    batch: int,
    deadline_s: float,
    prepare: Callable[[list], list] | None = None,
) -> list[list[float]]:
    project, deployment, model = target
    vectors: list[list[float]] = []
    for start in range(0, len(items), batch):
        chunk = list(items[start : start + batch])
        if prepare is not None:
            chunk = prepare(chunk)
        answer = _predict(
            project,
            deployment,
            {"instances": [{"model": model, "input": chunk}]},
            deadline_s,
        )
        vectors.extend(_vectors(answer, len(chunk), model))
    return vectors


def _vectors(answer: dict, count: int, model: str) -> list[list[float]]:
    try:
        prediction = answer["predictions"][0]
        data = prediction["data"]
    except (KeyError, IndexError, TypeError):
        raise ValueError(
            "The embedding deployment answered without predictions[0].data."
        ) from None
    if prediction.get("model") != model:
        raise ValueError(
            f"The embedding deployment reports model {prediction.get('model')!r}, not {model!r}."
        )
    if len(data) != count:
        raise ValueError(
            f"The embedding deployment returned {len(data)} vectors for {count} texts."
        )
    if all("index" in item for item in data):
        data = sorted(data, key=lambda item: item["index"])
    return [list(item["embedding"]) for item in data]


def _predict(project: str, deployment: str, body: dict, deadline_s: float) -> dict:
    """POST ``body``; retried only on a 429 or a connection that never sent, inside ``deadline_s`` in all."""
    from hopsworks_common.client.base import _never_sent
    from hopsworks_common.client.exceptions import RestAPIError

    payload = json.dumps(body)
    start = time.monotonic()
    deadline = start + deadline_s
    attempt = 0
    last = "no attempt"
    while True:
        left = deadline - time.monotonic()
        if left <= 0:
            raise EmbedError(
                f"Embedding deployment {deployment!r} gave no answer in {deadline_s:g} s: last {last}."
            )
        wait = 0.0
        try:
            return _send(project, deployment, payload, left, deadline)
        except (RestAPIError, requests.HTTPError) as exc:
            response = exc.response
            status = getattr(response, "status_code", None)
            if status != 429:
                raise EmbedError(
                    f"Embedding deployment {deployment!r} answered HTTP {status}: not retried."
                ) from exc
            last = "HTTP 429"
            wait = _retry_after(response)
        except requests.exceptions.ConnectionError as exc:
            if not _never_sent(exc):
                raise EmbedError(
                    f"Embedding deployment {deployment!r} dropped the connection after the request went out: not retried."
                ) from exc
            last = f"connection error ({type(exc).__name__})"
        # A read timeout, or an error answer at or past the deadline.
        except requests.exceptions.Timeout as exc:
            raise EmbedError(
                f"Embedding deployment {deployment!r} did not answer within the deadline of {deadline_s:g} s."
            ) from exc
        pause = max(wait, min(BACKOFF_MAX_S, BACKOFF_FIRST_S * 2**attempt))
        pause += random.uniform(0, JITTER * pause)
        attempt += 1
        if time.monotonic() + pause >= deadline:
            raise EmbedError(
                f"Embedding deployment {deployment!r} stayed unavailable for {deadline_s:g} s: last {last}."
            )
        time.sleep(pause)


def _retry_after(response) -> float:
    try:
        return max(0.0, float(response.headers.get("Retry-After")))
    except (TypeError, ValueError, AttributeError):
        return RETRY_AFTER_DEFAULT_S


def _send(
    project: str, deployment: str, payload: str, left: float, deadline: float
) -> dict:
    """One HTTP request.

    With ``timeout`` the client sends once. Under ``deadline`` every socket
    wait is clipped to the time left; an error answer raises ``RestAPIError``,
    or ``requests.exceptions.Timeout`` once the deadline has passed. The session
    is a plain ``requests`` one, whose adapters retry nothing.
    """
    from hopsworks_common import client

    namespace, name, project_id = _route(project, deployment)
    istio = client.istio._get_instance()
    if istio is not None:
        from hsml.core.serving_api import ServingApi

        path = ServingApi()._get_istio_inference_path(
            SimpleNamespace(project_namespace=namespace, name=name, model_server=None)
        )
        sender, with_base = istio, False
    else:
        path = ["project", project_id, "inference", "models", name + ":predict"]
        sender, with_base = client._get_instance(), True
    return sender._send_request(
        "POST",
        path,
        headers={"content-type": "application/json"},
        data=payload,
        with_base_path_params=with_base,
        timeout=(min(CONNECT_TIMEOUT_S, left), left),
        deadline=deadline,
    )


def _route(project: str, deployment: str) -> tuple[str, str, int]:
    """The path segment the ingress routes the serving project by, the deployment and the project id, read once per process.

    The segment is the project's backing name, read from the project; the
    deployment is named as configured, never looked up in the caller's project.
    """
    key = (project, deployment)
    if key not in _routes:
        from hopsworks_common import client

        info = client._get_instance()._send_request(
            "GET", ["project", "getProjectInfo", project]
        )
        # A backend without backing names returns none; there the segment is the project name.
        backing = info.get("backingName") or info["projectName"]
        _routes[key] = (backing, deployment, info["projectId"])
    return _routes[key]
