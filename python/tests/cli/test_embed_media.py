"""The images and videos of ``hops fg embed --image`` and ``--video``: how they are fetched, hashed, sampled and read.

Images are made with Pillow. Videos are made here with OpenCV's writer and read
by the decoder under test; a test that needs a decoder that is not installed
is skipped, and the one that needs none checks the message.
"""

from __future__ import annotations

import base64
import hashlib
import io
import socket
import sys
from types import SimpleNamespace

import pyarrow as pa
import pytest
from hopsworks.cli import embed_media, embed_run
from hopsworks.cli.embed_media import Item, Media, MediaError


def _png(color=(200, 30, 30), size=(300, 200)) -> bytes:
    from PIL import Image

    out = io.BytesIO()
    Image.new("RGB", size, color).save(out, "PNG")
    return out.getvalue()


def _decoded(input_: dict):
    from PIL import Image

    return Image.open(io.BytesIO(base64.b64decode(input_["image"])))


def _resolver(*addresses):
    def resolve(host, port, type=0):  # noqa: A002 - the name getaddrinfo gives it
        return [(socket.AF_INET, type, 6, "", (a, port)) for a in addresses]

    return resolve


# --- which addresses a job may fetch from -------------------------------------


@pytest.mark.parametrize(
    "address",
    [
        "127.0.0.1",
        "10.1.2.3",
        "172.16.0.9",
        "192.168.1.1",
        "169.254.169.254",
        "100.64.0.1",
        "0.0.0.0",
        "224.0.0.1",
        "::1",
        "fe80::1",
        "fd00::1",
        "::ffff:10.0.0.1",
        "::ffff:127.0.0.1",
        "fe80::1%eth0",
        "not an address",
    ],
)
def test_an_address_that_is_not_public_is_refused(address):
    assert embed_media.public_address(address) is False


@pytest.mark.parametrize("address", ["93.184.216.34", "8.8.8.8", "2606:2800:220:1::1"])
def test_a_public_address_is_allowed(address):
    assert embed_media.public_address(address) is True


def test_a_url_is_checked_before_anything_connects():
    assert embed_media.checked_target(
        "https://img.example.com/a/b.png?x=1", _resolver("93.184.216.34")
    ) == ("img.example.com", 443, "/a/b.png?x=1", ("93.184.216.34",))


def test_the_checked_addresses_come_ipv4_first():
    found = _resolver("2606:2800:220:1::1", "93.184.216.34", "8.8.8.8")
    assert embed_media.checked_target("https://img.example.com/a", found)[3] == (
        "8.8.8.8",
        "93.184.216.34",
        "2606:2800:220:1::1",
    )


def test_a_port_that_is_not_one_is_refused_as_a_media_error():
    with pytest.raises(MediaError, match="port"):
        embed_media.checked_target("https://img.example.com:99999/a?token=secret")


def test_a_fetch_tries_the_next_checked_address_when_one_does_not_answer():
    asked = []

    def request(host, port, target, address, timeout_s):
        asked.append(address)
        if ":" not in address and address.startswith("8."):
            raise OSError("no route to host")
        return Answer(body=b"abc")

    out = io.BytesIO()
    embed_media.fetch(
        "https://img.example.com/a.png",
        out,
        10,
        5,
        resolve=_resolver("93.184.216.34", "8.8.8.8"),
        request=request,
    )
    assert out.getvalue() == b"abc"
    assert asked == ["8.8.8.8", "93.184.216.34"]


@pytest.mark.parametrize(
    ("url", "found", "message"),
    [
        ("http://img.example.com/a.png", ["93.184.216.34"], "only https"),
        ("ftp://img.example.com/a.png", ["93.184.216.34"], "only https"),
        ("https://user:pw@img.example.com/a.png", ["93.184.216.34"], "user name"),
        ("https://img.example.com/a.png", ["10.0.0.5"], "not public"),
        ("https://img.example.com/a.png", ["93.184.216.34", "127.0.0.1"], "not public"),
        ("https://127.0.0.1/a.png", ["127.0.0.1"], "not public"),
        ("https://[::1]/a.png", ["::1"], "not public"),
        ("https://169.254.169.254/latest/meta-data", ["169.254.169.254"], "not public"),
        ("https:///a.png", [], "only https"),
    ],
)
def test_a_url_that_is_not_https_or_not_public_is_refused(url, found, message):
    with pytest.raises(MediaError, match=message):
        embed_media.checked_target(url, _resolver(*found))


def test_literal_private_hosts_are_refused_with_the_real_resolver():
    for url in ("https://127.0.0.1/a.png", "https://10.0.0.1/a.png", "https://[::1]/"):
        with pytest.raises(MediaError, match="not public"):
            embed_media.checked_target(url)


def test_the_error_of_a_url_leaves_out_its_query():
    with pytest.raises(MediaError) as raised:
        embed_media.checked_target(
            "http://img.example.com/a.png?token=secret", _resolver("93.184.216.34")
        )
    assert "secret" not in str(raised.value)


# --- the fetch ----------------------------------------------------------------


class Answer:
    def __init__(self, status=200, body=b"", headers=None):
        self.status = status
        self.headers = headers or {}
        self._body = body
        self.released = False

    def stream(self, size):
        for start in range(0, len(self._body), size):
            yield self._body[start : start + size]

    def release_conn(self):
        self.released = True


class Transport:
    """The wire of a fetch: the answers in order, and the (host, address) of each request."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.asked = []

    def __call__(self, host, port, target, address, timeout_s):
        self.asked.append((host, port, target, address))
        return self.answers.pop(0)


PUBLIC = _resolver("93.184.216.34")


def _fetch(url, transport, max_bytes=1000, resolve=PUBLIC, clock=None, timeout_s=30):
    out = io.BytesIO()
    embed_media.fetch(
        url, out, max_bytes, timeout_s, resolve=resolve, request=transport, clock=clock
    )
    return out.getvalue()


def test_a_fetch_connects_to_the_address_it_checked():
    transport = Transport(Answer(body=b"abc"))
    assert _fetch("https://img.example.com/a.png", transport) == b"abc"
    assert transport.asked == [("img.example.com", 443, "/a.png", "93.184.216.34")]
    assert transport.answers == []


def test_a_redirect_to_an_https_public_url_is_followed():
    transport = Transport(
        Answer(302, headers={"Location": "/b.png"}),
        Answer(body=b"abc"),
    )
    assert _fetch("https://img.example.com/a.png", transport) == b"abc"
    assert [t for _, _, t, _ in transport.asked] == ["/a.png", "/b.png"]


def test_every_answer_is_released():
    first, second = Answer(302, headers={"Location": "/b"}), Answer(body=b"x")
    _fetch("https://img.example.com/a", Transport(first, second))
    assert first.released and second.released


def test_a_redirect_to_http_is_refused():
    transport = Transport(
        Answer(301, headers={"Location": "http://img.example.com/a.png"})
    )
    with pytest.raises(MediaError, match="only https"):
        _fetch("https://img.example.com/a.png", transport)


def test_a_redirect_to_a_private_address_is_refused_before_it_connects():
    def resolve(host, port, type=0):  # noqa: A002
        address = "10.0.0.7" if host == "inside.example.com" else "93.184.216.34"
        return _resolver(address)(host, port, type)

    transport = Transport(
        Answer(302, headers={"Location": "https://inside.example.com/secret"})
    )
    with pytest.raises(MediaError, match="not public"):
        _fetch("https://img.example.com/a.png", transport, resolve=resolve)
    assert [h for h, *_ in transport.asked] == ["img.example.com"]


def test_a_redirect_to_a_literal_metadata_address_is_refused():
    def resolve(host, port, type=0):  # noqa: A002
        address = "169.254.169.254" if host[0].isdigit() else "93.184.216.34"
        return _resolver(address)(host, port, type)

    transport = Transport(
        Answer(302, headers={"Location": "https://169.254.169.254/latest/meta-data/"})
    )
    with pytest.raises(MediaError, match="not public"):
        _fetch("https://img.example.com/a.png", transport, resolve=resolve)
    assert [h for h, *_ in transport.asked] == ["img.example.com"]


def test_redirects_stop_after_three():
    hops = [Answer(302, headers={"Location": f"/{i}"}) for i in range(5)]
    transport = Transport(*hops)
    with pytest.raises(MediaError, match="3 redirects"):
        _fetch("https://img.example.com/a", transport)
    assert len(transport.asked) == embed_media.MAX_REDIRECTS + 1


def test_a_redirect_without_a_location_is_an_error():
    with pytest.raises(MediaError, match="without a Location"):
        _fetch("https://img.example.com/a", Transport(Answer(302)))


def test_an_answer_that_is_not_200_is_an_error():
    with pytest.raises(MediaError, match="HTTP 404"):
        _fetch("https://img.example.com/a", Transport(Answer(404)))


def test_a_declared_length_over_the_limit_is_refused_before_any_byte_is_read():
    answer = Answer(body=b"x" * 10, headers={"Content-Length": "5000"})
    out = io.BytesIO()
    with pytest.raises(MediaError, match="over the limit of 1000"):
        embed_media.fetch(
            "https://img.example.com/a",
            out,
            1000,
            30,
            resolve=PUBLIC,
            request=Transport(answer),
        )
    assert out.getvalue() == b""


def test_a_body_over_the_limit_stops_the_fetch_whatever_it_declared():
    with pytest.raises(MediaError, match="over the limit of 1000"):
        _fetch("https://img.example.com/a", Transport(Answer(body=b"x" * 3000)))


def test_a_fetch_past_its_time_is_stopped():
    now = iter([0.0, 0.0, 100.0])
    with pytest.raises(MediaError, match="took more than 30 s"):
        _fetch(
            "https://img.example.com/a",
            Transport(Answer(body=b"x" * 10)),
            clock=lambda: next(now),
        )


def test_a_transport_failure_names_the_url_without_its_query():
    def broken(*args):
        raise OSError("connection reset")

    with pytest.raises(
        MediaError, match=r"Could not fetch https://img.example.com/a: connection reset"
    ) as raised:
        embed_media.fetch(
            "https://img.example.com/a?token=secret",
            io.BytesIO(),
            1000,
            30,
            resolve=PUBLIC,
            request=broken,
        )
    assert "secret" not in str(raised.value)


# --- images -------------------------------------------------------------------


@pytest.fixture
def mount(tmp_path):
    root = tmp_path / "hopsfs"
    (root / "Resources" / "pics").mkdir(parents=True)
    return root


def test_an_image_is_hashed_by_its_bytes_and_read_as_a_224_jpeg(mount):
    data = _png()
    (mount / "Resources/pics/a.png").write_bytes(data)
    media = Media("image", mount)
    (item,) = media.measure("Resources/pics/a.png")
    assert item == Item("Resources/pics/a.png", hashlib.sha256(data).hexdigest())
    (loaded,) = media.load([item])
    picture = _decoded(loaded)
    assert (picture.format, picture.size) == ("JPEG", (224, 224))


def test_a_path_is_taken_from_the_project_root_with_or_without_a_leading_slash(mount):
    (mount / "Resources/pics/a.png").write_bytes(_png())
    media = Media("image", mount)
    (plain,) = media.measure("Resources/pics/a.png")
    (slashed,) = media.measure("/Resources/pics/./a.png")
    assert slashed.sha == plain.sha


@pytest.mark.parametrize(
    "ref", ["../outside.png", "Resources/../../outside.png", "", "/"]
)
def test_a_path_out_of_the_project_is_refused(mount, ref):
    (mount.parent / "outside.png").write_bytes(_png())
    with pytest.raises(MediaError, match="not a path inside|leaves the project"):
        Media("image", mount).measure(ref)


def test_a_link_out_of_the_project_is_refused(mount):
    (mount.parent / "outside.png").write_bytes(_png())
    (mount / "Resources/pics/link.png").symlink_to(mount.parent / "outside.png")
    with pytest.raises(MediaError, match="leaves the project"):
        Media("image", mount).measure("Resources/pics/link.png")


def test_a_missing_file_is_named(mount):
    with pytest.raises(MediaError, match="'Resources/pics/none.png' is not a file"):
        Media("image", mount).measure("Resources/pics/none.png")


def test_an_image_over_the_size_limit_is_refused(mount, monkeypatch):
    (mount / "Resources/pics/a.png").write_bytes(_png())
    monkeypatch.setattr(embed_media, "IMAGE_FILE_MAX_BYTES", 10)
    with pytest.raises(MediaError, match="over the limit of 10 bytes"):
        Media("image", mount).measure("Resources/pics/a.png")


def test_a_file_that_is_not_an_image_stops_the_load_naming_it(mount):
    path = mount / "Resources/pics/a.txt"
    path.write_text("words")
    media = Media("image", mount)
    (item,) = media.measure("Resources/pics/a.txt")
    with pytest.raises(MediaError, match="Resources/pics/a.txt: .*not an image"):
        media.load([item])


def test_an_image_that_changed_between_the_two_reads_stops_the_run(mount):
    path = mount / "Resources/pics/a.png"
    path.write_bytes(_png((1, 2, 3)))
    media = Media("image", mount)
    (item,) = media.measure("Resources/pics/a.png")
    path.write_bytes(_png((9, 9, 9)))
    with pytest.raises(MediaError, match="changed while the run read it"):
        media.load([item])


def test_an_image_url_goes_through_the_fetch_with_the_image_limits():
    calls = []

    def fetcher(url, out, max_bytes, timeout_s):
        calls.append((url, max_bytes, timeout_s))
        out.write(_png())

    media = Media("image", None, fetcher=fetcher)
    (item,) = media.measure("https://img.example.com/a.png")
    (loaded,) = media.load([item])
    assert _decoded(loaded).size == (224, 224)
    assert (
        calls
        == [
            (
                "https://img.example.com/a.png",
                embed_media.IMAGE_FILE_MAX_BYTES,
                embed_media.IMAGE_FETCH_TIMEOUT_S,
            )
        ]
        * 2
    )


def test_an_http_url_in_a_column_is_refused():
    with pytest.raises(MediaError, match="only https"):
        Media("image", None).measure("http://img.example.com/a.png")


# --- videos -------------------------------------------------------------------


def _video(path, seconds=5, fps=5, size=(64, 48)):
    """A real mp4 whose frame at second s is the gray level 40 * (s + 1)."""
    cv2 = pytest.importorskip("cv2")
    import numpy as np

    writer = cv2.VideoWriter(str(path), cv2.VideoWriter_fourcc(*"mp4v"), fps, size)
    assert writer.isOpened()
    for i in range(seconds * fps):
        writer.write(np.full((size[1], size[0], 3), 40 * (i // fps + 1), np.uint8))
    writer.release()
    return path


def test_a_video_is_sampled_one_frame_every_second_by_default(mount):
    _video(mount / "Resources/pics/v.mp4")
    items = Media("video", mount).measure("Resources/pics/v.mp4")
    assert [i.at_s for i in items] == [0.0, 1.0, 2.0, 3.0, 4.0]
    assert len({i.sha for i in items}) == 5


def test_frames_follow_frame_every_and_stop_at_max_frames(mount):
    _video(mount / "Resources/pics/v.mp4")
    assert [
        i.at_s
        for i in Media("video", mount, frame_every=2).measure("Resources/pics/v.mp4")
    ] == [0.0, 2.0, 4.0]
    assert len(Media("video", mount, max_frames=3).measure("Resources/pics/v.mp4")) == 3


def test_a_frame_is_the_picture_at_its_second(mount):
    _video(mount / "Resources/pics/v.mp4")
    media = Media("video", mount)
    items = media.measure("Resources/pics/v.mp4")
    loaded = media.load([items[0], items[3]])
    media.close()
    levels = [_decoded(i).convert("L").getpixel((112, 112)) for i in loaded]
    assert levels[0] == pytest.approx(40, abs=14)
    assert levels[1] == pytest.approx(160, abs=14)
    assert _decoded(loaded[0]).size == (224, 224)


def test_a_rerun_hashes_the_same_and_another_video_or_spacing_hashes_differently(mount):
    _video(mount / "Resources/pics/v.mp4")
    _video(mount / "Resources/pics/w.mp4", seconds=4)
    first = Media("video", mount).measure("Resources/pics/v.mp4")
    assert first == Media("video", mount).measure("Resources/pics/v.mp4")
    other = Media("video", mount).measure("Resources/pics/w.mp4")
    assert {i.sha for i in first}.isdisjoint({i.sha for i in other})
    spaced = Media("video", mount, frame_every=2).measure("Resources/pics/v.mp4")
    assert spaced[1].sha != first[1].sha and spaced[1].at_s == 2.0


def test_a_video_that_changed_between_the_two_reads_stops_the_run(mount):
    path = _video(mount / "Resources/pics/v.mp4")
    media = Media("video", mount)
    items = media.measure("Resources/pics/v.mp4")
    _video(path, seconds=4)
    with pytest.raises(MediaError, match="changed while the run read it"):
        media.load(items[:2])
    media.close()


def test_a_video_url_is_fetched_once_for_all_the_batches_of_its_frames(mount, tmp_path):
    source = _video(tmp_path / "remote.mp4")
    fetched = []

    def fetcher(url, out, max_bytes, timeout_s):
        fetched.append((url, max_bytes, timeout_s))
        out.write(source.read_bytes())

    media = Media("video", mount, fetcher=fetcher)
    items = media.measure("https://img.example.com/v.mp4")
    assert len(items) == 5
    fetched.clear()
    media.load(items[:2])
    media.load(items[2:])
    media.close()
    assert fetched == [
        (
            "https://img.example.com/v.mp4",
            embed_media.VIDEO_FETCH_MAX_BYTES,
            embed_media.VIDEO_FETCH_TIMEOUT_S,
        )
    ]


def test_the_copy_of_a_fetched_video_is_deleted_when_the_loads_end(mount, tmp_path):
    import os

    source = _video(tmp_path / "remote.mp4")
    seen = []

    def fetcher(url, out, max_bytes, timeout_s):
        seen.append(out.name)
        out.write(source.read_bytes())

    media = Media("video", mount, fetcher=fetcher)
    items = media.measure("https://img.example.com/v.mp4")
    seen.clear()
    media.load(items[:1])
    assert os.path.exists(seen[0])
    media.close()
    assert not os.path.exists(seen[0])


def test_a_file_that_is_not_a_video_is_refused(mount):
    pytest.importorskip("cv2")
    (mount / "Resources/pics/v.mp4").write_bytes(b"this is not a video")
    with pytest.raises(MediaError, match="not a video"):
        Media("video", mount).measure("Resources/pics/v.mp4")


def test_pyav_reads_the_same_frames_when_opencv_is_missing(mount, monkeypatch):
    pytest.importorskip("av")
    _video(mount / "Resources/pics/v.mp4")
    monkeypatch.setitem(sys.modules, "cv2", None)
    media = Media("video", mount)
    items = media.measure("Resources/pics/v.mp4")
    assert [i.at_s for i in items] == [0.0, 1.0, 2.0, 3.0, 4.0]
    loaded = media.load([items[0], items[3]])
    media.close()
    levels = [_decoded(i).convert("L").getpixel((112, 112)) for i in loaded]
    assert levels[0] == pytest.approx(40, abs=14)
    assert levels[1] == pytest.approx(160, abs=14)


def test_with_no_decoder_the_error_names_what_is_missing(mount, monkeypatch):
    (mount / "Resources/pics/v.mp4").write_bytes(b"x")
    monkeypatch.setitem(sys.modules, "cv2", None)
    monkeypatch.setitem(sys.modules, "av", None)
    with pytest.raises(MediaError) as raised:
        Media("video", mount).measure("Resources/pics/v.mp4")
    assert "opencv-python-headless" in str(raised.value) and "av (PyAV)" in str(
        raised.value
    )


# --- the rows of a run --------------------------------------------------------


class Recorder:
    """A Media whose reads are recorded, over files that need no decoder."""

    def __init__(self, frames=None):
        self.frames = frames or {}
        self.read = []

    def measure(self, ref):
        self.read.append(ref)
        return self.frames.get(ref) or [Item(ref, "sha-" + ref)]


def _batches(rows, names=("id", "path")):
    columns = list(zip(*rows, strict=True))
    return [pa.record_batch([pa.array(list(c)) for c in columns], names=list(names))]


def test_each_row_becomes_an_image_keyed_by_doc_and_zero():
    out = embed_run.media_rows(
        _batches([("a", "x.png"), ("b", "y.png")]),
        "pics",
        ["id"],
        "path",
        Recorder(),
        10,
    )
    assert out == {
        ("a", 0): Item("x.png", "sha-x.png"),
        ("b", 0): Item("y.png", "sha-y.png"),
    }


def test_each_frame_of_a_video_is_a_chunk_of_its_row():
    frames = {"v.mp4": [Item("v.mp4", f"s{i}", float(i)) for i in range(3)]}
    out = embed_run.media_rows(
        _batches([("a", "v.mp4")]), "clips", ["id"], "path", Recorder(frames), 10
    )
    assert sorted(out) == [("a", 0), ("a", 1), ("a", 2)]
    assert out[("a", 2)].at_s == 2.0


def test_a_row_with_no_reference_is_skipped_and_still_counts_as_a_row():
    media = Recorder()
    out = embed_run.media_rows(
        _batches([("a", None), ("b", "  "), ("c", "z.png")]),
        "pics",
        ["id"],
        "path",
        media,
        10,
    )
    assert list(out) == [("c", 0)] and media.read == ["z.png"]
    with pytest.raises(embed_run.EmbedError, match="rows count too"):
        embed_run.media_rows(
            _batches([("a", None), ("b", None), ("c", None)]),
            "pics",
            ["id"],
            "path",
            media,
            2,
        )


def test_a_source_over_the_image_maximum_is_refused_naming_nothing_written():
    rows = [(str(i), f"{i}.png") for i in range(4)]
    media = Recorder()
    with pytest.raises(embed_run.EmbedError) as raised:
        embed_run.media_rows(_batches(rows), "pics", ["id"], "path", media, 3)
    assert "over the supported input of 3 images and frames" in str(raised.value)
    assert "Nothing was written or deleted" in str(raised.value)
    assert media.read == ["0.png", "1.png", "2.png"], (
        "the file past the limit is never read"
    )


def test_frames_count_toward_the_image_maximum():
    frames = {"v.mp4": [Item("v.mp4", f"s{i}", float(i)) for i in range(5)]}
    with pytest.raises(embed_run.EmbedError, match="over the supported input of 4"):
        embed_run.media_rows(
            _batches([("a", "v.mp4")]), "clips", ["id"], "path", Recorder(frames), 4
        )


def test_the_default_image_maximum_is_half_the_text_chunk_maximum():
    assert embed_run.MAX_IMAGES == 25_000
    assert embed_run.MAX_IMAGES * 768 == embed_run.MAX_CHUNKS * 384


def test_the_maximum_follows_its_hopsworks_variable(monkeypatch):
    seen = []
    monkeypatch.setattr(
        embed_run,
        "variable_int",
        lambda name, default: seen.append((name, default)) or 7,
    )
    assert embed_run.image_limit() == 7
    assert seen == [("platform_jobs_embed_max_images", 25_000)]


def test_an_unchanged_image_is_not_embedded_again_and_a_changed_one_is():
    want = {("a", 0): Item("x.png", "h1"), ("b", 0): Item("y.png", "h2")}
    held = {("a", 0): "h1", ("b", 0): "old"}
    online = {
        ("a", 0): embed_run.Doc("h1", 3, False),
        ("b", 0): embed_run.Doc("old", 3, False),
    }
    assert embed_run.rewrite_set(want, held, online, []) == embed_run.Rewrite(
        changed=[("b", 0)]
    )
    check = embed_run.converged(want, embed_run.Rewrite(changed=[("b", 0)]), 4, [])
    assert check(("b", 0), embed_run.Doc("h2", 4, False))
    assert not check(("b", 0), embed_run.Doc("old", 4, False))


def test_the_row_of_an_image_holds_its_reference_and_the_row_of_a_frame_its_second():
    image = embed_run._row(("a", 0), Item("x.png", "h1"), [0.1], "t")
    assert image == {
        "doc_id": "a",
        "chunk_ix": 0,
        "text": "x.png",
        "embedding": [0.1],
        "content_sha": "h1",
        "embedded_at": "t",
    }
    frame = embed_run._row(("a", 2), Item("v.mp4", "h2", 2.0), [0.1], "t")
    assert frame["at_s"] == 2.0 and frame["text"] == "v.mp4"
    text = embed_run._row(("a", 0), "words", [0.1], "t")
    assert "at_s" not in text and text["content_sha"] == embed_run.sha("words")


def test_the_frame_rows_infer_the_group_schema():
    from hsfs.engine import python

    rows = [
        embed_run._row(
            ("a", i),
            Item("v.mp4", f"h{i}", float(i)),
            [0.1, 0.2],
            __import__("datetime").datetime.now(),
        )
        for i in range(2)
    ]
    features = python.Engine()._parse_schema_feature_group(
        embed_run.upsert_frame(rows), "HUDI"
    )
    assert {f.name: f.type for f in features}["at_s"] == "double"


def test_group_shape_is_part_of_what_a_rerun_reuses():
    from hopsworks.cli.commands import embed as embed_command

    def group(*columns, model="m", dimension=768):
        return SimpleNamespace(
            description=embed_run.description("s", 1, "c", model, dimension, "g"),
            features=[SimpleNamespace(name=c) for c in columns],
        )

    plain = group("doc_id", "chunk_ix")
    framed = group("doc_id", "chunk_ix", "at_s")
    assert embed_command._holds(plain, "m", 768) is True
    assert embed_command._holds(plain, "m", 768, video=True) is False
    assert embed_command._holds(framed, "m", 768, video=True) is True
    assert embed_command._holds(framed, "m", 768) is False
    assert embed_command._holds(plain, "other", 768) is False


# --- addresses that carry an IPv4 address -------------------------------------


@pytest.mark.parametrize(
    "address",
    [
        "64:ff9b::a9fe:a9fe",
        "64:ff9b::7f00:1",
        "64:ff9b::a00:1",
        "2002:a9fe:a9fe::1",
        "2002:7f00:1::1",
        "::a9fe:a9fe",
        "::7f00:1",
        "::ffff:169.254.169.254",
    ],
)
def test_an_ipv6_address_that_carries_a_private_ipv4_one_is_refused(address):
    assert embed_media.public_address(address) is False


@pytest.mark.parametrize("address", ["64:ff9b::5db8:d822", "2002:5db8:d822::1"])
def test_an_ipv6_address_that_carries_a_public_ipv4_one_is_allowed(address):
    assert embed_media.public_address(address) is True


@pytest.mark.parametrize(
    "url",
    [
        "https://[64:ff9b::a9fe:a9fe]/latest/meta-data",
        "https://[2002:a9fe:a9fe::1]/",
        "https://[::ffff:169.254.169.254]/",
        "https://0x7f.1/",
        "https://2130706433/",
        "https://localhost/",
    ],
)
def test_literal_and_numeric_hosts_are_refused_with_the_real_resolver(url):
    with pytest.raises(MediaError, match="not public|Could not resolve"):
        embed_media.checked_target(url)


# --- references in messages and rows keep their query out ---------------------


def test_the_messages_and_the_row_of_a_signed_url_leave_out_its_query():
    signed = "https://img.example.com/a/b.png?X-Amz-Signature=secret#frag"
    assert embed_media.shown_ref(signed) == "https://img.example.com/a/b.png"
    assert embed_media.shown_ref("Resources/a.png") == "Resources/a.png"
    row = embed_run._row(("a", 0), Item(signed, "h1"), [0.1], "t")
    assert row["text"] == "https://img.example.com/a/b.png"


def test_a_signed_image_url_that_changed_or_is_not_an_image_is_named_without_its_query():
    signed = "https://img.example.com/a.png?token=secret"
    bodies = iter([_png(), _png((1, 2, 3)), b"not an image"])

    def fetcher(url, out, max_bytes, timeout_s):
        out.write(next(bodies))

    media = Media("image", None, fetcher=fetcher)
    (item,) = media.measure(signed)
    with pytest.raises(MediaError, match="changed while the run read it") as changed:
        media.load([item])
    assert "secret" not in str(changed.value)
    (item,) = Media("image", None, fetcher=fetcher).measure(signed)
    bad = Item(signed, hashlib.sha256(b"not an image").hexdigest())
    media = Media("image", None, fetcher=lambda u, o, m, t: o.write(b"not an image"))
    with pytest.raises(MediaError, match="not an image") as refused:
        media.load([bad])
    assert "secret" not in str(refused.value)
    assert item.ref == signed


def test_a_signed_video_url_that_is_not_a_video_is_named_without_its_query(mount):
    pytest.importorskip("cv2")
    media = Media(
        "video",
        mount,
        fetcher=lambda u, o, m, t: o.write(b"this is not a video"),
    )
    with pytest.raises(MediaError, match="not a video") as raised:
        media.measure("https://img.example.com/v.mp4?token=secret")
    assert "secret" not in str(raised.value)


# --- the real transport, against a real TLS server ----------------------------


@pytest.fixture
def tls_server(tmp_path, monkeypatch):
    """A TLS server on 127.0.0.1 whose certificate is for img.example.com, signed by a CA the process trusts."""
    import datetime
    import ssl
    import threading
    import time

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    def issue(name, subject_key, issuer, issuer_key, ca):
        now = datetime.datetime.now(datetime.timezone.utc)
        builder = (
            x509.CertificateBuilder()
            .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, name)]))
            .issuer_name(issuer)
            .public_key(subject_key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(minutes=1))
            .not_valid_after(now + datetime.timedelta(hours=1))
            .add_extension(x509.BasicConstraints(ca=ca, path_length=None), True)
            .add_extension(
                x509.SubjectKeyIdentifier.from_public_key(subject_key.public_key()),
                False,
            )
            .add_extension(
                x509.AuthorityKeyIdentifier.from_issuer_public_key(
                    issuer_key.public_key()
                ),
                False,
            )
        )
        if ca:
            builder = builder.add_extension(
                x509.KeyUsage(
                    False, False, False, False, False, True, True, False, False
                ),
                True,
            )
        else:
            builder = builder.add_extension(
                x509.SubjectAlternativeName([x509.DNSName(name)]), False
            )
        return builder.sign(issuer_key, hashes.SHA256())

    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test ca")])
    ca = issue("test ca", ca_key, ca_name, ca_key, True)
    leaf_key = ec.generate_private_key(ec.SECP256R1())
    leaf = issue(
        "img.example.com",
        leaf_key,
        ca.subject,
        ca_key,
        False,
    )
    pem = serialization.Encoding.PEM
    (tmp_path / "ca.pem").write_bytes(ca.public_bytes(pem))
    (tmp_path / "leaf.pem").write_bytes(leaf.public_bytes(pem))
    (tmp_path / "leaf.key").write_bytes(
        leaf_key.private_bytes(
            pem,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    monkeypatch.setenv("SSL_CERT_FILE", str(tmp_path / "ca.pem"))
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(tmp_path / "leaf.pem", tmp_path / "leaf.key")
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(8)
    listener.settimeout(0.2)
    state = SimpleNamespace(
        port=listener.getsockname()[1], mode="body", hosts=[], stop=False
    )

    def serve(raw):
        try:
            with context.wrap_socket(raw, server_side=True) as conn:
                head = b""
                while b"\r\n\r\n" not in head:
                    head += conn.recv(4096)
                for line in head.decode().split("\r\n"):
                    if line.lower().startswith("host:"):
                        state.hosts.append(line.split(":", 1)[1].strip())
                if state.mode == "headers":
                    for byte in b"HTTP/1.1 200 OK\r\nX-Slow: " + b"x" * 300:
                        conn.sendall(bytes([byte]))
                        time.sleep(0.1)
                elif state.mode == "short":
                    conn.sendall(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 50\r\nConnection: close\r\n\r\nhello"
                    )
                elif state.mode == "drip":
                    conn.sendall(b"HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n")
                    for _ in range(300):
                        conn.sendall(b"x")
                        time.sleep(0.1)
                else:
                    conn.sendall(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello"
                    )
        except OSError:
            pass

    def accept():
        while not state.stop:
            try:
                raw, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            threading.Thread(target=serve, args=(raw,), daemon=True).start()

    thread = threading.Thread(target=accept, daemon=True)
    thread.start()
    yield state
    state.stop = True
    thread.join(2)
    listener.close()


def _to_the_server(state, address="127.0.0.1"):
    """The real transport, with the one change that the checked address is the local server."""

    def request(host, port, target, _address, timeout_s):
        return embed_media._request(host, port, target, address, timeout_s)

    return request


def _fetch_from(state, mode, timeout_s=30, name="img.example.com"):
    state.mode = mode
    out = io.BytesIO()
    embed_media.fetch(
        f"https://{name}:{state.port}/a.png?token=secret",
        out,
        1000,
        timeout_s,
        resolve=PUBLIC,
        request=_to_the_server(state),
    )
    return out.getvalue()


def test_the_real_transport_connects_to_the_checked_address_and_names_the_host(
    tls_server,
):
    assert _fetch_from(tls_server, "body") == b"hello"
    assert tls_server.hosts == [f"img.example.com:{tls_server.port}"]


def test_the_real_transport_refuses_a_certificate_of_another_name(tls_server):
    with pytest.raises(MediaError, match="Could not fetch") as raised:
        _fetch_from(tls_server, "body", name="other.example.com")
    assert "secret" not in str(raised.value)
    assert tls_server.hosts == []


def test_a_server_that_drips_bytes_cannot_hold_a_fetch_past_its_deadline(tls_server):
    import time

    started = time.monotonic()
    with pytest.raises(MediaError, match="took more than 1 s"):
        _fetch_from(tls_server, "drip", timeout_s=1)
    assert time.monotonic() - started < 5


def test_a_server_that_drips_its_headers_cannot_hold_a_fetch_past_its_deadline(
    tls_server,
):
    import time

    started = time.monotonic()
    with pytest.raises(MediaError, match="took more than 1 s"):
        _fetch_from(tls_server, "headers", timeout_s=1)
    assert time.monotonic() - started < 5


def test_a_body_shorter_than_its_stated_length_is_refused(tls_server):
    with pytest.raises(MediaError, match="ended after 5 of 50 bytes|Could not read"):
        _fetch_from(tls_server, "short")
