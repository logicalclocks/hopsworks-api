"""The images and videos behind ``hops fg embed --image`` and ``--video``, read in the group's job.

A source column holds one reference per row: a path in the project, relative
to the project root and read through the HopsFS mount, or an ``https`` URL. A
run reads each reference twice. :meth:`Media.measure` reads it to hash it, so a
rerun embeds only what changed, and keeps nothing. :meth:`Media.load` reads it
again, only for what changed, and only the batch whose request is about to be
sent, so the reads follow the pace of the embedding deployment.

A video is sampled at one frame every ``frame_every`` seconds, at most
``max_frames`` of them. Its frames are the keys ``(doc_id, 0)``, ``(doc_id, 1)``
and on, and a frame's hash is the video's hash with the frame's second.

A URL is fetched here and nowhere else: the embedding deployments fetch
nothing. The fetch takes ``https`` only, refuses an address that is not public
(also after each redirect), connects to the address it checked, and is bounded
in bytes, seconds and redirects.
"""

from __future__ import annotations

import contextlib
import hashlib
import ipaddress
import math
import socket
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urljoin, urlsplit


if TYPE_CHECKING:
    from collections.abc import Callable, Iterator

#: Largest image file, local or fetched.
IMAGE_FILE_MAX_BYTES = 50 * 1024 * 1024
#: Largest video a URL may deliver; a video in the project is not limited here.
VIDEO_FETCH_MAX_BYTES = 1024 * 1024 * 1024
#: Seconds one fetch may take in all, and for the connection alone.
IMAGE_FETCH_TIMEOUT_S = 120.0
VIDEO_FETCH_TIMEOUT_S = 900.0
CONNECT_TIMEOUT_S = 10.0
#: Seconds the server may stay silent in the middle of an answer.
IDLE_TIMEOUT_S = 30.0
MAX_REDIRECTS = 3
BLOCK = 1 << 20
REDIRECT_STATUS = (301, 302, 303, 307, 308)
DEFAULT_FRAME_EVERY_S = 1.0
DEFAULT_MAX_FRAMES = 300


class MediaError(Exception):
    """An item could not be read; the message names it."""


@dataclass(frozen=True)
class Item:
    """One image, or one frame of a video, as the run sees it: where it is, its hash and its second."""

    ref: str
    sha: str
    at_s: float | None = None


# --- the URL fetch ------------------------------------------------------------


def _shown(url: str) -> str:
    """The URL without its query or fragment, which may hold a token, for messages."""
    parts = urlsplit(url)
    return f"{parts.scheme}://{parts.hostname or ''}{parts.path}"


def shown_ref(ref: str) -> str:
    """A source reference for messages and stored rows: a URL loses its query and fragment."""
    return _shown(ref) if "://" in ref else ref


_NAT64 = ipaddress.ip_network("64:ff9b::/96")
_IPV4_COMPATIBLE = ipaddress.ip_network("::/96")


def public_address(address: str) -> bool:
    """Whether `address` is one a user's job may fetch from: global, and not multicast.

    An IPv6 address that carries an IPv4 one (mapped, NAT64, 6to4 or the
    deprecated IPv4-compatible form) is public only when the IPv4 address is.
    """
    try:
        ip = ipaddress.ip_address(address)
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address):
        if ip in _IPV4_COMPATIBLE:
            return False
        embedded = ip.ipv4_mapped or ip.sixtofour
        if embedded is None and ip in _NAT64:
            embedded = ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
        if embedded is not None:
            return public_address(str(embedded))
    return ip.is_global and not ip.is_multicast


def checked_target(url: str, resolve: Callable = socket.getaddrinfo) -> tuple:
    """(host, port, request target, addresses) of an https `url` whose every address is public.

    The addresses returned are the ones a connection goes to, IPv4 first, so
    the name is not resolved a second time after the check.
    """
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        raise MediaError(f"{_shown(url)} is not an https URL: only https is fetched.")
    if parts.username or parts.password:
        raise MediaError(f"{_shown(url)} carries a user name or password: not fetched.")
    try:
        port = parts.port or 443
    except ValueError as exc:
        raise MediaError(f"{_shown(url)} has a port that is not one: {exc}.") from exc
    try:
        found = resolve(parts.hostname, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise MediaError(f"Could not resolve {parts.hostname}: {exc}.") from exc
    addresses = sorted({entry[4][0] for entry in found}, key=lambda a: (":" in a, a))
    if not addresses or not all(public_address(a) for a in addresses):
        raise MediaError(
            f"{parts.hostname} resolves to an address that is not public: not fetched."
        )
    target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    return parts.hostname, port, target, tuple(addresses)


class _Answer:
    """The answer of one GET, with the timer that cuts its socket at the request's deadline."""

    def __init__(self, response: Any, holder: list, timer: Any):
        self._response, self._holder, self._timer = response, holder, timer
        self.status = response.status
        self.headers = response.headers

    def read1(self, size: int) -> bytes:
        return self._response.read1(size)

    def release_conn(self) -> None:
        self._timer.cancel()
        _cut(self._holder)


def _cut(holder: list) -> None:
    """End every blocked read and write on the socket in `holder`, then close it."""
    sock = holder[0]
    with contextlib.suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)
    with contextlib.suppress(OSError):
        sock.close()


def _request(host: str, port: int, target: str, address: str, timeout_s: float) -> Any:
    """One GET to `address` that checks the certificate for `host`; the body is not read yet.

    A timer cuts the socket `timeout_s` after the connect starts, so a server
    that is slow in the handshake, the headers or the body cannot hold the
    request past it. Each single read also ends after IDLE_TIMEOUT_S.
    """
    import http.client  # noqa: PLC0415
    import ssl  # noqa: PLC0415
    import threading  # noqa: PLC0415

    raw = socket.create_connection(
        (address, port), timeout=min(timeout_s, CONNECT_TIMEOUT_S)
    )
    holder = [raw]
    timer = threading.Timer(timeout_s, _cut, args=(holder,))
    timer.daemon = True
    timer.start()
    try:
        raw.settimeout(min(timeout_s, IDLE_TIMEOUT_S))
        # The handshake runs after the timer can reach the TLS socket, which takes the plain one's place.
        holder[0] = ssl.create_default_context().wrap_socket(
            raw, server_hostname=host, do_handshake_on_connect=False
        )
        holder[0].do_handshake()
        connection = http.client.HTTPConnection(host, port)
        connection.sock = holder[0]
        connection.request(
            "GET", target, headers={"Host": host if port == 443 else f"{host}:{port}"}
        )
        return _Answer(connection.getresponse(), holder, timer)
    except BaseException:
        timer.cancel()
        _cut(holder)
        raise


def _blocks(response: Any) -> Iterator[bytes]:
    """The body in the pieces the socket delivers, so a server that drips bytes cannot hold a read past the deadline."""
    read1 = getattr(response, "read1", None)
    if read1 is None:
        yield from response.stream(BLOCK)
        return
    while block := read1(BLOCK):
        yield block


def fetch(
    url: str,
    out: Any,
    max_bytes: int,
    timeout_s: float,
    resolve: Callable = socket.getaddrinfo,
    request: Callable = _request,
    clock: Callable[[], float] | None = None,
) -> None:
    """Write the body of `url` to the binary file `out`.

    Redirects are followed up to MAX_REDIRECTS times, each one checked as the
    first URL was. Each checked address of a host is tried in turn. Past
    `max_bytes` or `timeout_s`, counted from the first connect to the last
    byte, the fetch stops with an error.
    """
    clock = clock or time.monotonic
    deadline = clock() + timeout_s
    late = f"took more than {timeout_s:g} s."
    current = url
    for _ in range(MAX_REDIRECTS + 1):
        host, port, target, addresses = checked_target(current, resolve)
        response, failure = None, None
        for address in addresses:
            left = deadline - clock()
            if left <= 0:
                break
            try:
                response = request(host, port, target, address, left)
                break
            except Exception as exc:  # noqa: BLE001 - any transport failure names the URL
                failure = exc
        if response is None:
            if failure is None:
                break
            if clock() >= deadline:
                raise MediaError(f"{_shown(current)} {late}") from failure
            raise MediaError(
                f"Could not fetch {_shown(current)}: {failure}."
            ) from failure
        try:
            if response.status in REDIRECT_STATUS:
                location = response.headers.get("Location")
                if not location:
                    raise MediaError(
                        f"{_shown(current)} redirected without a Location."
                    )
                current = urljoin(current, location)
                continue
            if response.status != 200:
                raise MediaError(f"{_shown(current)} answered HTTP {response.status}.")
            size = response.headers.get("Content-Length", "")
            if size.isdigit() and int(size) > max_bytes:
                raise MediaError(
                    f"{_shown(current)} is {size} bytes, over the limit of {max_bytes}."
                )
            total = 0
            try:
                for block in _blocks(response):
                    total += len(block)
                    if total > max_bytes:
                        raise MediaError(
                            f"{_shown(current)} is over the limit of {max_bytes} bytes."
                        )
                    if clock() > deadline:
                        raise MediaError(f"{_shown(current)} {late}")
                    out.write(block)
            except MediaError:
                raise
            except Exception as exc:  # noqa: BLE001
                if clock() >= deadline:
                    raise MediaError(f"{_shown(current)} {late}") from exc
                raise MediaError(f"Could not read {_shown(current)}: {exc}.") from exc
            # A socket cut at the deadline can read as an early end of the body.
            if clock() >= deadline:
                raise MediaError(f"{_shown(current)} {late}")
            if size.isdigit() and total != int(size):
                raise MediaError(
                    f"{_shown(current)} ended after {total} of {size} bytes."
                )
            return
        finally:
            response.release_conn()
    raise MediaError(
        f"{_shown(url)} did not end in a file within {MAX_REDIRECTS} redirects or {timeout_s:g} s."
    )


# --- the video decoders -------------------------------------------------------


class _Cv2Video:
    def __init__(self, cv2: Any, path: Path, ref: str):
        self.cv2 = cv2
        self.cap = cv2.VideoCapture(str(path))
        self.fps = self.cap.get(cv2.CAP_PROP_FPS)
        self.frames = self.cap.get(cv2.CAP_PROP_FRAME_COUNT)
        if not self.cap.isOpened() or self.fps <= 0 or self.frames <= 0:
            self.cap.release()
            raise MediaError(f"{shown_ref(ref)} is not a video the decoder can read.")
        self.duration = self.frames / self.fps

    def frame_at(self, seconds: float) -> Any:
        from PIL import Image  # noqa: PLC0415

        index = min(round(seconds * self.fps), int(self.frames) - 1)
        self.cap.set(self.cv2.CAP_PROP_POS_FRAMES, index)
        ok, frame = self.cap.read()
        if not ok:
            raise MediaError(f"The decoder has no frame at {seconds:g} s.")
        return Image.fromarray(frame[:, :, ::-1])

    def close(self) -> None:
        self.cap.release()


class _AvVideo:
    def __init__(self, av: Any, path: Path, ref: str):
        self.av = av
        try:
            # PyAV's open reads a media file; a plain name keeps it out of the text-encoding check of open().
            open_media = av.open
            self.container = open_media(str(path))
            self.stream = self.container.streams.video[0]
        except (av.error.FFmpegError, IndexError) as exc:
            raise MediaError(
                f"{shown_ref(ref)} is not a video the decoder can read."
            ) from exc
        seconds = (
            self.container.duration / av.time_base if self.container.duration else 0
        )
        if seconds <= 0 and self.stream.duration:
            seconds = float(self.stream.duration * self.stream.time_base)
        if seconds <= 0:
            self.close()
            raise MediaError(f"{shown_ref(ref)} is not a video the decoder can read.")
        self.duration = seconds

    def frame_at(self, seconds: float) -> Any:
        self.container.seek(int(seconds * self.av.time_base), backward=True)
        for frame in self.container.decode(self.stream):
            if frame.time is None or frame.time >= seconds - 1e-3:
                return frame.to_image()
        raise MediaError(f"The decoder has no frame at {seconds:g} s.")

    def close(self) -> None:
        self.container.close()


def open_video(path: Path, ref: str) -> Any:
    """A decoder over the video at `path`: OpenCV when the environment has it, else PyAV.

    Raises:
        MediaError: Neither library is installed, or the file is not a video.
    """
    try:
        import cv2  # noqa: PLC0415
    except ImportError:
        cv2 = None
    if cv2 is not None:
        return _Cv2Video(cv2, path, ref)
    try:
        import av  # noqa: PLC0415
    except ImportError:
        raise MediaError(
            "Embedding videos needs a video decoder in the job's Python environment: "
            "install opencv-python-headless (cv2) or av (PyAV). Neither is installed."
        ) from None
    return _AvVideo(av, path, ref)


# --- one run's reads ----------------------------------------------------------


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(BLOCK), b""):
            digest.update(block)
    return digest.hexdigest()


class Media:
    """The reads of one run: `kind` is "image" or "video"; `mount` is the HopsFS mount of the project."""

    def __init__(
        self,
        kind: str,
        mount: Path,
        frame_every: float = DEFAULT_FRAME_EVERY_S,
        max_frames: int = DEFAULT_MAX_FRAMES,
        fetcher: Callable = fetch,
    ):
        self.kind = kind
        self.mount = mount
        self.frame_every = frame_every
        self.max_frames = max_frames
        self.fetcher = fetcher
        self._stack = contextlib.ExitStack()
        self._open_ref: str | None = None
        self._video: Any = None
        self._digest = ""

    # pass one: hashes and frame counts, nothing kept

    def measure(self, ref: str) -> list[Item]:
        """The items of one source reference: one image, or the sampled frames of a video."""
        if self.kind == "image":
            return [Item(ref, hashlib.sha256(self._image_bytes(ref)).hexdigest())]
        with contextlib.ExitStack() as stack:
            path, digest = stack.enter_context(self._video_file(ref))
            video = open_video(path, ref)
            try:
                duration = video.duration
            finally:
                video.close()
        count = min(self.max_frames, max(1, math.ceil(duration / self.frame_every)))
        return [
            Item(
                ref,
                hashlib.sha256(f"{digest}@{at}".encode()).hexdigest(),
                at,
            )
            for at in (round(ix * self.frame_every, 6) for ix in range(count))
        ]

    # pass two: the inputs of one request, read when it is about to be sent

    def load(self, items: list[Item]) -> list[dict]:
        """The request inputs of `items`, read now; an item that changed since the first pass stops the run."""
        from hopsworks_agents import embed as embed_client  # noqa: PLC0415

        out = []
        for item in items:
            if self.kind == "image":
                data = self._image_bytes(item.ref)
                if hashlib.sha256(data).hexdigest() != item.sha:
                    raise MediaError(
                        f"{shown_ref(item.ref)} changed while the run read it: run again."
                    )
                picture = data
            else:
                picture = self._frame(item)
            try:
                out.append(embed_client.image_input(embed_client.jpeg_224(picture)))
            except ValueError as exc:
                raise MediaError(f"{shown_ref(item.ref)}: {exc}") from exc
        return out

    def close(self) -> None:
        """Release the video the loads kept open, and its downloaded copy."""
        if self._video is not None:
            self._video.close()
        self._video = None
        self._open_ref = None
        self._stack.close()
        self._stack = contextlib.ExitStack()

    def _frame(self, item: Item) -> Any:
        if self._open_ref != item.ref:
            self.close()
            path, digest = self._stack.enter_context(self._video_file(item.ref))
            self._video = open_video(path, item.ref)
            self._open_ref = item.ref
            self._digest = digest
        if (
            hashlib.sha256(f"{self._digest}@{item.at_s}".encode()).hexdigest()
            != item.sha
        ):
            raise MediaError(
                f"{shown_ref(item.ref)} changed while the run read it: run again."
            )
        return self._video.frame_at(item.at_s)

    # where a reference is

    def _local(self, ref: str) -> Path:
        parts = [p for p in ref.strip().split("/") if p not in ("", ".")]
        if not parts or ".." in parts:
            raise MediaError(f"'{ref}' is not a path inside the project.")
        path = (self.mount / "/".join(parts)).resolve()
        if not path.is_relative_to(self.mount.resolve()):
            raise MediaError(f"'{ref}' leaves the project: give a path inside it.")
        if not path.is_file():
            raise MediaError(f"'{ref}' is not a file in the project.")
        return path

    @staticmethod
    def _is_url(ref: str) -> bool:
        return "://" in ref

    def _image_bytes(self, ref: str) -> bytes:
        if self._is_url(ref):
            from io import BytesIO  # noqa: PLC0415

            out = BytesIO()
            self.fetcher(ref, out, IMAGE_FILE_MAX_BYTES, IMAGE_FETCH_TIMEOUT_S)
            return out.getvalue()
        path = self._local(ref)
        if path.stat().st_size > IMAGE_FILE_MAX_BYTES:
            raise MediaError(
                f"'{ref}' is over the limit of {IMAGE_FILE_MAX_BYTES} bytes."
            )
        return path.read_bytes()

    @contextlib.contextmanager
    def _video_file(self, ref: str) -> Iterator[tuple[Path, str]]:
        """(a local path of the video, its sha256): the file in the project, or a copy fetched for the length of the block."""
        if not self._is_url(ref):
            path = self._local(ref)
            yield path, sha256_file(path)
            return
        with tempfile.TemporaryDirectory(prefix="hopsable-embed-") as tmp:
            path = Path(tmp) / "video"
            with open(path, "wb") as f:
                self.fetcher(ref, f, VIDEO_FETCH_MAX_BYTES, VIDEO_FETCH_TIMEOUT_S)
            yield path, sha256_file(path)
