"""The embedding client: which deployment each call uses, and how it waits on a busy one.

The transport is a real ``hopsworks_common`` client over a real ``requests``
session whose ``send`` is the one patched point, so every test counts the HTTP
attempts the call made.
"""

from __future__ import annotations

import base64
import io
import json
from types import SimpleNamespace
from unittest import mock

import pytest
import requests
from hopsworks.cli import embed_run
from hopsworks_agents import embed
from hopsworks_common.client import base


MODEL = "bge_small_en_v1_5"
IMAGE_MODEL = "siglip2_base_patch16_224"


def _response(status, body=None, headers=None):
    r = requests.Response()
    r.status_code = status
    r.reason = "x"
    r.raw = mock.MagicMock()
    r._content = json.dumps(body if body is not None else {}).encode()
    r.headers.update(headers or {})
    r.headers["Content-Type"] = "application/json"
    return r


def _ok(count=1, model=MODEL):
    data = [{"index": i, "embedding": [float(i)]} for i in range(count)]
    return _response(200, {"predictions": [{"model": model, "data": data}]})


class Clock:
    """A monotonic clock that only moves when a test says so, or when the call sleeps."""

    def __init__(self):
        self.now = 1000.0
        self.slept = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.slept.append(seconds)
        self.now += seconds


@pytest.fixture
def wire(monkeypatch):
    """The sent requests (URL, body), the scripted answers, and the clock."""
    monkeypatch.setattr(embed, "_routes", {})
    monkeypatch.setattr(embed.random, "uniform", lambda a, b: 0.0)
    monkeypatch.setenv("HOPSABLE_EMBEDDING_PROJECT", "serving")
    monkeypatch.setenv("HOPSABLE_EMBEDDING_MODEL", MODEL)
    for name in (
        "DEPLOYMENT",
        "BUILD_DEPLOYMENT",
        "QUERY_DEADLINE_S",
        "BUILD_DEADLINE_S",
    ):
        monkeypatch.delenv(f"HOPSABLE_EMBEDDING_{name}", raising=False)
    clock = Clock()
    monkeypatch.setattr(embed.time, "monotonic", clock.monotonic)
    monkeypatch.setattr(embed.time, "sleep", clock.sleep)
    monkeypatch.setattr(base.time, "monotonic", clock.monotonic)

    client = object.__new__(base.Client)
    client._base_url = "https://ingress"
    client._auth = None
    client._verify = False
    client._session = requests.Session()
    client._retry_window = 600.0
    client._connected = True
    sent: list[tuple[str, dict]] = []
    script: list = []
    wire = SimpleNamespace(
        sent=sent, script=script, clock=clock, client=client, attempt_s=0.0
    )

    def send(prepped, **kwargs):
        sent.append((prepped.url, json.loads(prepped.body)))
        timeout = kwargs["timeout"]
        read_timeout = (
            timeout[1] if isinstance(timeout, tuple) else timeout.read_timeout
        )
        if wire.attempt_s > read_timeout:
            clock.now += read_timeout
            raise requests.exceptions.ReadTimeout("read timed out")
        clock.now += wire.attempt_s
        answer = script.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer(prepped) if callable(answer) else answer

    client._session.send = send
    route = mock.MagicMock()
    route._send_request.return_value = {
        "projectId": 1, "projectName": "serving", "backingName": "back",
    }  # fmt: skip
    with (
        mock.patch("hopsworks_common.client._get_instance", return_value=route),
        mock.patch("hopsworks_common.client.istio._get_instance", return_value=client),
    ):
        yield wire


def test_a_query_goes_to_the_query_deployment_in_batches_of_eight(wire):
    wire.script.append(_ok())
    assert embed.embed_query("q") == [0.0]
    assert wire.sent[0][0].endswith("/embedder:predict")
    assert embed.QUERY_BATCH == 8


def test_a_build_goes_to_the_build_deployment_in_batches_of_64(wire):
    wire.script += [_ok(64), _ok(64), _ok(2)]
    vectors = embed.embed_texts([str(i) for i in range(130)])
    assert len(vectors) == 130
    assert [len(body["instances"][0]["input"]) for _, body in wire.sent] == [64, 64, 2]
    assert all(url.endswith("/embedderbuild:predict") for url, _ in wire.sent)


def test_the_deployments_follow_their_environment(wire, monkeypatch):
    monkeypatch.setenv("HOPSABLE_EMBEDDING_DEPLOYMENT", "q2")
    monkeypatch.setenv("HOPSABLE_EMBEDDING_BUILD_DEPLOYMENT", "b2")
    wire.script += [_ok(), _ok()]
    embed.embed_query("q")
    embed.embed_texts(["t"])
    assert [u.rsplit("/", 1)[1] for u, _ in wire.sent] == ["q2:predict", "b2:predict"]


def test_another_model_in_the_answer_raises(wire):
    wire.script.append(_ok(model="other"))
    with pytest.raises(ValueError, match="reports model 'other'"):
        embed.embed_query("q")


def test_a_429_is_retried_after_retry_after_and_then_succeeds(wire):
    wire.script += [_response(429, headers={"Retry-After": "3"}), _ok()]
    assert embed.embed_query("q") == [0.0]
    assert len(wire.sent) == 2
    assert wire.clock.slept == [3.0]


def test_backoff_grows_when_retry_after_is_shorter(wire):
    wire.script += [_response(429, headers={"Retry-After": "0"})] * 3 + [_ok()]
    embed.embed_query("q")
    assert wire.clock.slept == [0.5, 1.0, 2.0]


def test_the_deadline_counts_the_time_an_attempt_takes(wire):
    wire.attempt_s = 12.0
    wire.script += [_response(429, headers={"Retry-After": "1"})] * 5
    with pytest.raises(
        embed.EmbedError, match=r"'embedder'.*within the deadline of 30 s"
    ):
        embed.embed_query("q")
    # 12 s + 1 s wait + 12 s + 1 s wait leave 4 s: the third attempt is cut at the deadline.
    assert len(wire.sent) == 3
    assert wire.clock.now - 1000.0 == 30.0


def test_an_error_answer_at_the_deadline_is_an_embed_error(wire):
    # The transport turns a non-2xx answer at or past the deadline into a plain Timeout.
    wire.attempt_s = 30.0
    wire.script += [_response(429, headers={"Retry-After": "1"})]
    with pytest.raises(
        embed.EmbedError, match=r"'embedder'.*within the deadline of 30 s"
    ):
        embed.embed_query("q")
    assert len(wire.sent) == 1


def test_a_build_call_has_its_own_longer_deadline(wire, monkeypatch):
    monkeypatch.setenv("HOPSABLE_EMBEDDING_BUILD_DEADLINE_S", "5")
    wire.attempt_s = 3.0
    wire.script += [_response(429, headers={"Retry-After": "1"})] * 5
    with pytest.raises(
        embed.EmbedError, match=r"'embedderbuild'.*within the deadline of 5 s"
    ):
        embed.embed_texts(["t"])
    assert len(wire.sent) == 2
    assert wire.clock.now - 1000.0 == 5.0
    assert embed.BUILD_DEADLINE_S == 600.0 and embed.QUERY_DEADLINE_S == 30.0


def test_a_busy_deployment_past_the_deadline_names_the_last_status(wire):
    wire.script += [_response(429, headers={"Retry-After": "20"})] * 3
    with pytest.raises(embed.EmbedError, match=r"'embedder'.*30 s.*last HTTP 429"):
        embed.embed_query("q")
    assert len(wire.sent) == 2


def test_a_500_is_not_retried(wire):
    wire.script.append(_response(500, {"error": "bad"}))
    with pytest.raises(embed.EmbedError, match=r"'embedder'.*HTTP 500"):
        embed.embed_query("q")
    assert len(wire.sent) == 1 and wire.clock.slept == []


@pytest.mark.parametrize("status", [502, 503, 504])
def test_a_gateway_error_is_not_retried_by_the_transport_or_by_us(wire, status):
    wire.script.append(_response(status))
    with pytest.raises(embed.EmbedError):
        embed.embed_query("q")
    assert len(wire.sent) == 1


def test_a_connection_that_never_sent_is_retried(wire):
    import urllib3

    refused = requests.exceptions.ConnectionError(
        mock.Mock(reason=urllib3.exceptions.NewConnectionError(None, "refused"))
    )
    wire.script += [refused, _ok()]
    assert embed.embed_query("q") == [0.0]
    assert len(wire.sent) == 2


def test_a_connection_dropped_after_sending_is_not_retried(wire):
    wire.script.append(requests.exceptions.ConnectionError("reset by peer"))
    with pytest.raises(embed.EmbedError, match="after the request went out"):
        embed.embed_query("q")
    assert len(wire.sent) == 1


def test_one_call_of_ours_is_one_attempt_at_the_session(wire):
    adapter = wire.client._session.get_adapter("https://ingress/")
    assert adapter.max_retries.total == 0
    wire.script.append(_ok())
    embed.embed_query("q")
    assert len(wire.sent) == 1


@pytest.fixture
def image_wire(wire, monkeypatch):
    monkeypatch.setenv("HOPSABLE_EMBEDDING_IMAGE_MODEL", IMAGE_MODEL)
    return wire


def _picture(size=(640, 360), mode="RGB", noise=False):
    from PIL import Image

    if noise:
        import numpy as np

        data = np.random.default_rng(1).integers(0, 256, (*size[::-1], 3), np.uint8)
        return Image.fromarray(data)
    return Image.new(
        mode, size, (200, 30, 30, 255) if mode == "RGBA" else (200, 30, 30)
    )


def _png(**kwargs) -> bytes:
    out = io.BytesIO()
    _picture(**kwargs).save(out, "PNG")
    return out.getvalue()


def test_the_image_model_has_its_own_variable_and_deployments(image_wire):
    assert embed.endpoint(image=True) == ("serving", "embedderimage", IMAGE_MODEL)
    assert embed.endpoint(build=True, image=True) == (
        "serving",
        "embedderimagebuild",
        IMAGE_MODEL,
    )
    assert embed.endpoint() == ("serving", "embedder", MODEL)


def test_the_image_endpoint_needs_the_image_model_and_not_the_text_one(wire):
    with pytest.raises(ValueError, match="HOPSABLE_EMBEDDING_IMAGE_MODEL") as raised:
        embed.endpoint(build=True, image=True)
    assert "HOPSABLE_EMBEDDING_MODEL" not in str(raised.value)


@pytest.mark.parametrize(
    "kwargs", [{}, {"size": (90, 1200)}, {"mode": "RGBA"}, {"size": (224, 224)}]
)
def test_an_image_becomes_a_224_square_jpeg_under_64_kib(kwargs):
    from PIL import Image

    jpeg = embed.jpeg_224(_png(**kwargs))
    picture = Image.open(io.BytesIO(jpeg))
    assert (picture.format, picture.size, picture.mode) == ("JPEG", (224, 224), "RGB")
    assert len(jpeg) <= 64 * 1024


def test_a_pillow_image_is_taken_as_it_is():
    from PIL import Image

    jpeg = embed.jpeg_224(_picture((50, 80)))
    assert Image.open(io.BytesIO(jpeg)).size == (224, 224)


def test_a_jpeg_over_the_limit_lowers_the_quality_until_it_fits(monkeypatch):
    # A noisy 224 by 224 picture is 45 KB at the first quality, under the real limit,
    # so the limit is lowered to make the steps run.
    from PIL import Image

    noisy = _picture((224, 224), noise=True)
    first = io.BytesIO()
    noisy.save(first, "JPEG", quality=embed.IMAGE_QUALITIES[0])
    monkeypatch.setattr(embed, "IMAGE_MAX_BYTES", 30_000)
    assert first.tell() > embed.IMAGE_MAX_BYTES
    jpeg = embed.jpeg_224(noisy)
    assert len(jpeg) <= 30_000
    assert Image.open(io.BytesIO(jpeg)).size == (224, 224)
    monkeypatch.setattr(embed, "IMAGE_MAX_BYTES", 1_000)
    with pytest.raises(ValueError, match="does not fit"):
        embed.jpeg_224(noisy)


def test_bytes_that_are_not_an_image_are_refused():
    with pytest.raises(ValueError, match="not an image"):
        embed.jpeg_224(b"not an image at all")


def test_image_files_go_to_the_image_query_deployment_eight_a_call(
    image_wire, tmp_path
):
    paths = []
    for i in range(10):
        path = tmp_path / f"{i}.png"
        path.write_bytes(_png(size=(100 + i, 80)))
        paths.append(path)
    image_wire.script += [_ok(8, IMAGE_MODEL), _ok(2, IMAGE_MODEL)]
    vectors = embed.embed_images(paths)
    assert len(vectors) == 10
    assert all(url.endswith("/embedderimage:predict") for url, _ in image_wire.sent)
    assert [len(b["instances"][0]["input"]) for _, b in image_wire.sent] == [8, 2]
    first = image_wire.sent[0][1]["instances"][0]
    assert first["model"] == IMAGE_MODEL
    from PIL import Image

    sent = Image.open(io.BytesIO(base64.b64decode(first["input"][0]["image"])))
    assert (sent.format, sent.size) == ("JPEG", (224, 224))


def test_image_files_need_the_image_model_variable(wire, tmp_path):
    path = tmp_path / "a.png"
    path.write_bytes(_png())
    with pytest.raises(ValueError, match="HOPSABLE_EMBEDDING_IMAGE_MODEL"):
        embed.embed_images([path])
    assert wire.sent == []


def test_a_file_that_is_not_an_image_is_refused_before_it_is_sent(image_wire, tmp_path):
    path = tmp_path / "a.txt"
    path.write_text("words")
    with pytest.raises(ValueError, match="not an image"):
        embed.embed_images([path])
    assert image_wire.sent == []


def test_a_batch_is_prepared_only_after_the_one_before_was_answered(wire):
    wire.script += [_ok(64), _ok(64), _ok(2)]
    seen = []

    def prepare(chunk):
        seen.append((len(chunk), len(wire.sent)))
        return [str(i) for i in chunk]

    vectors = embed.embed_prepared(list(range(130)), prepare)
    assert len(vectors) == 130
    assert seen == [(64, 0), (64, 1), (2, 2)]
    assert all(url.endswith("/embedderbuild:predict") for url, _ in wire.sent)


def test_a_query_of_the_image_model_goes_to_the_image_query_deployment(image_wire):
    image_wire.script += [_ok(1, IMAGE_MODEL), _ok(1, MODEL)]
    embed.embed_query("A Red Car", model=IMAGE_MODEL)
    embed.embed_query("a red car", model=MODEL)
    (url_image, body_image), (url_text, body_text) = image_wire.sent
    assert url_image.endswith("/embedderimage:predict")
    assert body_image == {"instances": [{"model": IMAGE_MODEL, "input": ["A Red Car"]}]}
    assert url_text.endswith("/embedder:predict")
    assert body_text["instances"][0]["model"] == MODEL


def test_search_reads_the_model_from_the_description_of_the_group(image_wire):
    from hopsworks.cli.commands import fg as fg_commands

    def group(model):
        return SimpleNamespace(
            name="pics_emb",
            description=embed_run.description(
                "pics", 1, "path", model, 768, "pics_emb"
            ),
        )

    image_wire.script += [_ok(1, IMAGE_MODEL), _ok(1, MODEL)]
    fg_commands._embed_query(group(IMAGE_MODEL), "red car")
    fg_commands._embed_query(group(MODEL), "red car")
    assert [u.rsplit("/", 1)[1] for u, _ in image_wire.sent] == [
        "embedderimage:predict",
        "embedder:predict",
    ]


def test_search_by_text_refuses_a_group_hops_fg_embed_did_not_make(wire):
    import click
    from hopsworks.cli.commands import fg as fg_commands

    other = SimpleNamespace(name="plain", description="my table")
    with pytest.raises(click.ClickException, match="pass --vector"):
        fg_commands._embed_query(other, "red car")
    assert wire.sent == []


def test_fg_search_by_text_embeds_with_the_model_of_the_group_and_searches(
    image_wire, mock_project
):
    import json as _json

    from click.testing import CliRunner
    from hopsworks.cli.main import cli

    group = mock.MagicMock()
    group.name = "pics_emb"
    group.description = embed_run.description(
        "pics", 1, "path", IMAGE_MODEL, 768, "pics_emb"
    )
    group.find_neighbors.return_value = [(0.91, ("a", 0, "a.png"))]
    mock_project.get_feature_store.return_value.get_feature_group.return_value = group
    image_wire.script.append(_ok(1, IMAGE_MODEL))
    result = CliRunner().invoke(
        cli, ["--json", "fg", "search", "pics_emb", "A Red Car", "--k", "3"]
    )
    assert result.exit_code == 0, result.output
    (url, body) = image_wire.sent[0]
    assert url.endswith("/embedderimage:predict")
    assert body == {"instances": [{"model": IMAGE_MODEL, "input": ["A Red Car"]}]}
    group.find_neighbors.assert_called_once_with(embedding=[0.0], col=None, k=3)
    assert _json.loads(result.stdout) == [{"score": 0.91, "row": ["a", 0, "a.png"]}]


def test_a_build_of_images_reads_each_batch_as_its_request_is_sent(
    image_wire, tmp_path
):
    from hopsworks.cli.embed_media import Media

    pics = tmp_path / "pics"
    pics.mkdir()
    for i in range(70):
        (pics / f"{i}.png").write_bytes(_png(size=(40 + i, 30)))
    media = Media("image", tmp_path)
    items = [item for i in range(70) for item in media.measure(f"pics/{i}.png")]
    image_wire.script += [_ok(64, IMAGE_MODEL), _ok(6, IMAGE_MODEL)]
    reads = []
    original = media.load

    def load(batch):
        reads.append((len(batch), len(image_wire.sent)))
        return original(batch)

    vectors = embed.embed_prepared(
        items, load, deployment="embedderimagebuild", model=IMAGE_MODEL
    )
    assert len(vectors) == 70
    assert reads == [(64, 0), (6, 1)]
    assert all(
        url.endswith("/embedderimagebuild:predict") for url, _ in image_wire.sent
    )
    sent = image_wire.sent[0][1]["instances"][0]["input"]
    assert len(sent) == 64 and all(list(i) == ["image"] for i in sent)
