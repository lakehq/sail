# SPDX-License-Identifier: Apache-2.0

"""Real Docker cloud-storage services (Azurite, fake-gcs-server) and thin test proxies.

Provides reusable container fixtures and minimal HTTP reverse proxies for testing
Sail against real Azure Blob, Google Cloud Storage, and Silo S3/STS endpoints:

- ``azurite_service``: Real Azurite container with SharedKey management helpers and
  genuine Azure Blob Service SAS (``sv=2021-08-06``) token generation.
- ``fake_gcs_service`` + ``gcs_bearer_proxy``: Real ``fake-gcs-server`` container
  fronted by a thin Bearer-token enforcing reverse proxy.
- ``s3_passthrough_proxy``: Thin SigV4-preserving HTTP/1.1 reverse proxy with
  request recording and one-shot pre-forward hooks for concurrency/fault tests.
- ``namespaced_s3_proxy``: Thin S3 path-style proxy remapping a virtual bucket
  onto a prefixed backend bucket for multi-endpoint cache-isolation tests.
- ``assume_silo_role``: Issues real prefix-scoped STS credentials from Silo.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import hmac
import http.client
import json
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from email.utils import formatdate
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, parse_qsl, quote, unquote, urlencode, urlsplit
from xml.sax.saxutils import escape as xml_escape

import boto3
import requests
from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import HttpWaitStrategy

from pysail.testing._dev.containers.silo_sts import (
    SILO_ADMIN_PASSWORD,
    SILO_ADMIN_USER,
    SILO_REGION,
    published_host,
    pull_image,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from testcontainers.core.network import Network

AZURITE_IMAGE = "mcr.microsoft.com/azure-storage/azurite:latest"
AZURITE_ACCOUNT = "devstoreaccount1"
AZURITE_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
AZURITE_ALIAS = "azurite"
AZURITE_PORT = 10000
_AZURE_API_VERSION = "2021-08-06"

FAKE_GCS_IMAGE = "fsouza/fake-gcs-server:latest"
FAKE_GCS_ALIAS = "fake-gcs"
FAKE_GCS_PORT = 4443

_REQ_HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-connection",
        "te",
        "trailers",
        "upgrade",
        "proxy-authenticate",
        "proxy-authorization",
        "expect",
        "transfer-encoding",
    }
)
_RESP_HOP_BY_HOP = frozenset({"transfer-encoding", "connection", "keep-alive"})
_GCS_XML_HOST = "storage.googleapis.com"
_GCS_UNAUTHORIZED_BODY = json.dumps(
    {
        "error": {
            "code": HTTPStatus.UNAUTHORIZED,
            "message": "Invalid Credentials",
            "errors": [{"domain": "global", "reason": "authError", "message": "Invalid Credentials"}],
        }
    }
).encode("utf-8")

# Tuple of (method, path, bearer_token, status_code).
GcsProxyRecord = tuple[str, str, str | None, int]
# Tuple of (method, bucket, key, status_code).
S3ProxyRecord = tuple[str, str, str, int]
S3BeforeForwardPredicate = Callable[[str, str, str], bool]
S3BeforeForwardCallback = Callable[[str, str, str, bytes], None]
S3RespondOverride = tuple[int, bytes, str]


def read_request_body(handler: BaseHTTPRequestHandler) -> bytes:
    """Read an HTTP/1.1 request body supporting both Content-Length and chunked encoding."""
    if "chunked" in (handler.headers.get("Transfer-Encoding") or "").lower():
        chunks: list[bytes] = []
        while True:
            line = handler.rfile.readline().strip()
            if not line:
                break
            size = int(line.split(b";", 1)[0], 16)
            if size == 0:
                while handler.rfile.readline() not in {b"\r\n", b"\n", b""}:
                    pass
                break
            chunks.append(handler.rfile.read(size))
            handler.rfile.readline()
        return b"".join(chunks)
    length = int(handler.headers.get("Content-Length") or 0)
    return handler.rfile.read(length) if length else b""


def forward_http_request(
    handler: BaseHTTPRequestHandler,
    upstream_host: str,
    upstream_port: int,
    body: bytes,
    *,
    override_host: str | None = None,
    location_rewriter: Callable[[str], str] | None = None,
    on_status: Callable[[int], None] | None = None,
) -> int:
    """Forward an HTTP/1.1 request to upstream and relay its response with exact framing."""
    conn = http.client.HTTPConnection(upstream_host, upstream_port, timeout=30)
    try:
        conn.putrequest(handler.command, handler.path, skip_host=True, skip_accept_encoding=True)
        skip = _REQ_HOP_BY_HOP | ({"host", "content-length"} if override_host is not None else set())
        if override_host is not None:
            conn.putheader("Host", override_host)
        has_content_length = False
        for key, value in handler.headers.items():
            lower = key.lower()
            if lower in skip:
                continue
            if lower == "content-length":
                has_content_length = True
            conn.putheader(key, value)
        if not has_content_length and (body or handler.command in {"POST", "PUT", "PATCH"}):
            conn.putheader("Content-Length", str(len(body)))
        conn.endheaders(body or None)

        resp = conn.getresponse()
        is_head = handler.command == "HEAD"
        no_body = is_head or resp.status in {HTTPStatus.NO_CONTENT, HTTPStatus.NOT_MODIFIED}
        resp_body = b"" if no_body else resp.read()
        if no_body:
            resp.read()

        # Record before flushing the response so callers see the entry immediately on return.
        if on_status is not None:
            on_status(resp.status)

        handler.send_response(resp.status, resp.reason)
        for key, value in resp.getheaders():
            lower = key.lower()
            if lower in _RESP_HOP_BY_HOP or (lower == "content-length" and not is_head):
                continue
            out_value = location_rewriter(value) if lower == "location" and location_rewriter is not None else value
            handler.send_header(key, out_value)
        if not no_body:
            handler.send_header("Content-Length", str(len(resp_body)))
        handler.end_headers()
        if resp_body:
            handler.wfile.write(resp_body)
        return resp.status
    finally:
        conn.close()


@contextlib.contextmanager
def serve_local_http(handler_cls: type[BaseHTTPRequestHandler]) -> Iterator[str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_cls)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@dataclass
class AzuriteService:
    """Running Azurite Azure Blob Storage service with SharedKey and SAS helpers."""

    host_endpoint: str
    internal_endpoint: str | None = None
    account: str = AZURITE_ACCOUNT
    key: str = AZURITE_KEY

    def _hmac_sha256(self, string_to_sign: str) -> str:
        digest = hmac.new(base64.b64decode(self.key), string_to_sign.encode("utf-8"), hashlib.sha256).digest()
        return base64.b64encode(digest).decode("ascii")

    def _signed_request(
        self,
        method: str,
        rel_path: str,
        *,
        query: dict[str, str] | None = None,
        extra_headers: dict[str, str] | None = None,
        data: bytes = b"",
    ) -> requests.Response:
        headers: dict[str, str] = {"x-ms-date": formatdate(usegmt=True), "x-ms-version": _AZURE_API_VERSION}
        if extra_headers:
            headers.update(extra_headers)
        content_length = str(len(data)) if data else ""
        if data:
            headers["Content-Length"] = content_length

        canonical_headers = "".join(
            f"{k.lower()}:{v.strip()}\n"
            for k, v in sorted(headers.items(), key=lambda kv: kv[0].lower())
            if k.lower().startswith("x-ms-")
        )
        # Azurite path-style endpoints include /{account} in the URI path, so SharedKey
        # canonicalized resource prepends /{account} again per Azure Storage Emulator rules.
        canonical_resource = f"/{self.account}/{self.account}{rel_path}"
        if query:
            canonical_resource += "".join(f"\n{k.lower()}:{v}" for k, v in sorted(query.items()))

        string_to_sign = (
            f"{method}\n\n\n{content_length}\n\n{headers.get('Content-Type', '')}\n\n\n\n\n\n\n"
            f"{canonical_headers}{canonical_resource}"
        )
        headers["Authorization"] = f"SharedKey {self.account}:{self._hmac_sha256(string_to_sign)}"
        return requests.request(
            method,
            f"{self.host_endpoint}{rel_path}",
            params=query,
            headers=headers,
            data=data,
            timeout=30,
        )

    def create_container(self, container: str) -> None:
        resp = self._signed_request("PUT", f"/{container}", query={"restype": "container"})
        if resp.status_code != HTTPStatus.CONFLICT:
            resp.raise_for_status()

    def put_blob(self, container: str, blob: str, data: bytes) -> None:
        encoded = quote(blob.lstrip("/"), safe="/")
        resp = self._signed_request(
            "PUT",
            f"/{container}/{encoded}",
            extra_headers={"x-ms-blob-type": "BlockBlob"},
            data=data,
        )
        resp.raise_for_status()

    def get_blob(self, container: str, blob: str) -> bytes | None:
        encoded = quote(blob.lstrip("/"), safe="/")
        resp = self._signed_request("GET", f"/{container}/{encoded}")
        if resp.status_code == HTTPStatus.NOT_FOUND:
            return None
        resp.raise_for_status()
        return resp.content

    def delete_blob(self, container: str, blob: str) -> None:
        encoded = quote(blob.lstrip("/"), safe="/")
        resp = self._signed_request("DELETE", f"/{container}/{encoded}")
        if resp.status_code != HTTPStatus.NOT_FOUND:
            resp.raise_for_status()

    def generate_container_sas(
        self,
        container: str,
        *,
        permissions: str = "racwdl",
        expiry_seconds: int = 3600,
        rscd: str | None = None,
        leading_question: bool = False,
    ) -> str:
        """Compute a genuine Azure Blob Service SAS (``sv=2021-08-06``, ``sr=c``)."""
        expiry = (datetime.now(timezone.utc) + timedelta(seconds=expiry_seconds)).strftime("%Y-%m-%dT%H:%M:%SZ")
        string_to_sign = "\n".join(
            [
                permissions,
                "",  # signedStart
                expiry,
                f"/blob/{self.account.lower()}/{container}",
                "",  # signedIdentifier
                "",  # signedIP
                "",  # signedProtocol
                _AZURE_API_VERSION,
                "c",  # signedResource (container)
                "",  # signedSnapshotTime
                "",  # signedEncryptionScope
                "",  # rscc
                rscd or "",
                "",  # rsce
                "",  # rscl
                "",  # rsct
            ]
        )
        params: list[tuple[str, str]] = [
            ("sv", _AZURE_API_VERSION),
            ("sr", "c"),
            ("sp", permissions),
            ("se", expiry),
        ]
        if rscd is not None:
            params.append(("rscd", rscd))
        params.append(("sig", self._hmac_sha256(string_to_sign)))
        token = "&".join(f"{k}={quote(v, safe='')}" for k, v in params)
        return f"?{token}" if leading_question else token


@contextlib.contextmanager
def azurite_service(
    network: Network | None = None,
    *,
    containers: Iterable[str] = (),
) -> Iterator[AzuriteService]:
    """Start a real Azurite Blob Storage container and create requested containers."""
    pull_image(AZURITE_IMAGE)
    container = (
        DockerContainer(AZURITE_IMAGE)
        .with_command(f"azurite-blob --blobHost 0.0.0.0 --blobPort {AZURITE_PORT} --loose --skipApiVersionCheck")
        .with_exposed_ports(AZURITE_PORT)
    )
    internal_endpoint: str | None = None
    if network is not None:
        container = container.with_network(network).with_network_aliases(AZURITE_ALIAS)
        internal_endpoint = f"http://{AZURITE_ALIAS}:{AZURITE_PORT}/{AZURITE_ACCOUNT}"

    with container:
        host_endpoint = (
            f"http://{published_host(container)}:{container.get_exposed_port(AZURITE_PORT)}/{AZURITE_ACCOUNT}"
        )
        deadline = time.monotonic() + 60.0
        while True:
            try:
                requests.get(host_endpoint, timeout=2)
            except requests.RequestException:
                if time.monotonic() >= deadline:
                    msg = f"timed out waiting for Azurite at {host_endpoint}"
                    raise TimeoutError(msg) from None
                time.sleep(0.2)
            else:
                break

        service = AzuriteService(host_endpoint=host_endpoint, internal_endpoint=internal_endpoint)
        for name in containers:
            service.create_container(name)
        yield service


@dataclass
class FakeGcsService:
    """Running ``fake-gcs-server`` service with bucket and object helpers."""

    host_endpoint: str
    internal_endpoint: str | None = None

    def create_bucket(self, bucket: str) -> None:
        resp = requests.post(
            f"{self.host_endpoint}/storage/v1/b",
            params={"project": "test-project"},
            json={"name": bucket},
            timeout=30,
        )
        if resp.status_code != HTTPStatus.CONFLICT:
            resp.raise_for_status()

    def put_object(self, bucket: str, key: str, data: bytes) -> None:
        resp = requests.post(
            f"{self.host_endpoint}/upload/storage/v1/b/{quote(bucket, safe='')}/o",
            params={"uploadType": "media", "name": key},
            headers={"Content-Type": "application/octet-stream"},
            data=data,
            timeout=30,
        )
        resp.raise_for_status()

    def get_object(self, bucket: str, key: str) -> bytes | None:
        resp = requests.get(
            f"{self.host_endpoint}/storage/v1/b/{quote(bucket, safe='')}/o/{quote(key, safe='')}",
            params={"alt": "media"},
            timeout=30,
        )
        if resp.status_code == HTTPStatus.NOT_FOUND:
            return None
        resp.raise_for_status()
        return resp.content

    def delete_object(self, bucket: str, key: str) -> None:
        resp = requests.delete(
            f"{self.host_endpoint}/storage/v1/b/{quote(bucket, safe='')}/o/{quote(key, safe='')}",
            timeout=30,
        )
        if resp.status_code != HTTPStatus.NOT_FOUND:
            resp.raise_for_status()


@contextlib.contextmanager
def fake_gcs_service(
    network: Network | None = None,
    *,
    buckets: Iterable[str] = (),
) -> Iterator[FakeGcsService]:
    """Start a real ``fake-gcs-server`` container and create requested buckets."""
    pull_image(FAKE_GCS_IMAGE)
    container = (
        DockerContainer(FAKE_GCS_IMAGE)
        .with_command(f"-scheme http -port {FAKE_GCS_PORT} -backend memory")
        .with_exposed_ports(FAKE_GCS_PORT)
        .waiting_for(HttpWaitStrategy(FAKE_GCS_PORT, "/storage/v1/b").with_startup_timeout(60))
    )
    internal_endpoint: str | None = None
    if network is not None:
        container = container.with_network(network).with_network_aliases(FAKE_GCS_ALIAS)
        internal_endpoint = f"http://{FAKE_GCS_ALIAS}:{FAKE_GCS_PORT}"

    with container:
        host_endpoint = f"http://{published_host(container)}:{container.get_exposed_port(FAKE_GCS_PORT)}"
        service = FakeGcsService(host_endpoint=host_endpoint, internal_endpoint=internal_endpoint)
        for name in buckets:
            service.create_bucket(name)
        yield service


@dataclass
class GcsBearerProxy:
    """Bearer-token enforcing reverse proxy in front of ``fake-gcs-server``."""

    endpoint: str
    _lock: threading.Lock = field(default_factory=threading.Lock)
    _records: list[GcsProxyRecord] = field(default_factory=list)

    def _record(self, entry: GcsProxyRecord) -> None:
        with self._lock:
            self._records.append(entry)

    def records(self) -> list[GcsProxyRecord]:
        with self._lock:
            return list(self._records)

    def clear(self) -> None:
        with self._lock:
            self._records.clear()


@contextlib.contextmanager
def gcs_bearer_proxy(
    upstream_endpoint: str,
    *,
    valid_tokens: Callable[[], set[str]] | set[str],
) -> Iterator[GcsBearerProxy]:
    """Forward GCS requests to ``upstream_endpoint`` after verifying ``Authorization: Bearer``.

    Translates the GCS XML write/delete/multipart requests emitted by Rust ``object_store``
    into ``fake-gcs-server``'s JSON API so all objects are persisted in the real Docker
    container while ``GET``, ``HEAD``, ``LIST`` (``list-type=2``), and JSON API traffic
    passes straight through with ``Host: storage.googleapis.com``.
    """
    parsed = urlsplit(upstream_endpoint)
    upstream_host = parsed.hostname or "127.0.0.1"
    upstream_port = parsed.port or 80
    upstream_netloc = parsed.netloc
    upstream_base = upstream_endpoint.rstrip("/")
    proxy_holder: list[GcsBearerProxy] = []
    uploads_lock = threading.Lock()
    uploads: dict[str, tuple[str, str, dict[int, bytes]]] = {}

    def _rewrite_location(value: str) -> str:
        loc = urlsplit(value)
        if loc.scheme in {"http", "https"} and (
            loc.netloc == upstream_netloc or loc.hostname == _GCS_XML_HOST or loc.port in {upstream_port, FAKE_GCS_PORT}
        ):
            suffix = loc.path + (f"?{loc.query}" if loc.query else "")
            return f"{proxy_holder[0].endpoint}{suffix}"
        return value

    def _upload_to_fake_gcs(bucket: str, key: str, data: bytes, content_type: str) -> tuple[int, str, str]:
        resp = requests.post(
            f"{upstream_base}/upload/storage/v1/b/{quote(bucket, safe='')}/o",
            params={"uploadType": "media", "name": key},
            headers={"Content-Type": content_type},
            data=data,
            timeout=30,
        )
        if resp.status_code >= HTTPStatus.BAD_REQUEST:
            return resp.status_code, "", "1"
        meta = resp.json() if resp.content else {}
        etag = str(meta.get("etag") or hashlib.md5(data, usedforsecurity=False).hexdigest()).strip('"')
        gen = str(meta.get("generation") or "1")
        return int(HTTPStatus.OK), etag, gen

    def _send_simple(
        handler: BaseHTTPRequestHandler,
        token: str | None,
        status: int,
        body: bytes = b"",
        *,
        content_type: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        proxy_holder[0]._record((handler.command, handler.path, token, status))  # noqa: SLF001
        handler.send_response(status)
        if content_type is not None:
            handler.send_header("Content-Type", content_type)
        if headers:
            for k, v in headers.items():
                handler.send_header(k, v)
        if status not in {HTTPStatus.NO_CONTENT, HTTPStatus.NOT_MODIFIED}:
            handler.send_header("Content-Length", str(len(body)))
        handler.end_headers()
        if handler.command != "HEAD" and body:
            handler.wfile.write(body)

    def _handle_xml_write_or_delete(handler: BaseHTTPRequestHandler, token: str, body: bytes) -> bool:
        if handler.path.startswith(("/storage/", "/upload/")):
            return False
        split = urlsplit(handler.path)
        bucket_raw, _, key_raw = split.path.lstrip("/").partition("/")
        bucket, key = unquote(bucket_raw), unquote(key_raw)
        if not bucket or not key:
            return False
        qs = parse_qs(split.query, keep_blank_values=True)
        ctype = handler.headers.get("Content-Type") or "application/octet-stream"

        if handler.command == "POST" and "uploads" in qs:
            upload_id = uuid.uuid4().hex
            with uploads_lock:
                uploads[upload_id] = (bucket, key, {})
            xml = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                f"<InitiateMultipartUploadResult><Bucket>{xml_escape(bucket)}</Bucket>"
                f"<Key>{xml_escape(key)}</Key><UploadId>{upload_id}</UploadId></InitiateMultipartUploadResult>"
            ).encode()
            _send_simple(handler, token, int(HTTPStatus.OK), xml, content_type="application/xml")
            return True

        if "uploadId" in qs:
            upload_id = qs["uploadId"][0]
            if handler.command == "PUT" and "partNumber" in qs:
                part_num = int(qs["partNumber"][0])
                with uploads_lock:
                    entry = uploads.get(upload_id)
                    if entry is None:
                        _send_simple(handler, token, int(HTTPStatus.NOT_FOUND))
                        return True
                    entry[2][part_num] = body
                etag = hashlib.md5(body, usedforsecurity=False).hexdigest()
                _send_simple(handler, token, int(HTTPStatus.OK), headers={"ETag": f'"{etag}"'})
                return True
            if handler.command == "POST":
                with uploads_lock:
                    entry = uploads.pop(upload_id, None)
                if entry is None:
                    _send_simple(handler, token, int(HTTPStatus.NOT_FOUND))
                    return True
                u_bucket, u_key, parts = entry
                assembled = b"".join(parts[n] for n in sorted(parts))
                status, etag, gen = _upload_to_fake_gcs(u_bucket, u_key, assembled, ctype)
                if status != HTTPStatus.OK:
                    _send_simple(handler, token, status)
                    return True
                loc = f"{proxy_holder[0].endpoint}/{quote(u_bucket, safe='')}/{quote(u_key, safe='')}"
                xml = (
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    f"<CompleteMultipartUploadResult><Location>{xml_escape(loc)}</Location>"
                    f"<Bucket>{xml_escape(u_bucket)}</Bucket><Key>{xml_escape(u_key)}</Key>"
                    f'<ETag>"{xml_escape(etag)}"</ETag></CompleteMultipartUploadResult>'
                ).encode()
                _send_simple(
                    handler,
                    token,
                    int(HTTPStatus.OK),
                    xml,
                    content_type="application/xml",
                    headers={"ETag": f'"{etag}"', "x-goog-generation": gen},
                )
                return True
            if handler.command == "DELETE":
                with uploads_lock:
                    uploads.pop(upload_id, None)
                _send_simple(handler, token, int(HTTPStatus.NO_CONTENT))
                return True

        if handler.command == "PUT":
            if handler.headers.get("x-goog-if-generation-match") == "0":
                exists = requests.get(
                    f"{upstream_base}/storage/v1/b/{quote(bucket, safe='')}/o/{quote(key, safe='')}",
                    timeout=30,
                )
                if exists.status_code == HTTPStatus.OK:
                    _send_simple(handler, token, int(HTTPStatus.PRECONDITION_FAILED))
                    return True
            payload = body
            copy_src = handler.headers.get("x-goog-copy-source")
            if copy_src:
                src_b_raw, _, src_k_raw = copy_src.lstrip("/").partition("/")
                src_resp = requests.get(
                    f"{upstream_base}/storage/v1/b/{quote(unquote(src_b_raw), safe='')}/o/{quote(unquote(src_k_raw), safe='')}",
                    params={"alt": "media"},
                    timeout=30,
                )
                if src_resp.status_code != HTTPStatus.OK:
                    _send_simple(handler, token, src_resp.status_code)
                    return True
                payload = src_resp.content
            status, etag, gen = _upload_to_fake_gcs(bucket, key, payload, ctype)
            headers = {"ETag": f'"{etag}"', "x-goog-generation": gen} if status == HTTPStatus.OK else None
            _send_simple(handler, token, status, headers=headers)
            return True

        if handler.command == "DELETE":
            resp = requests.delete(
                f"{upstream_base}/storage/v1/b/{quote(bucket, safe='')}/o/{quote(key, safe='')}",
                timeout=30,
            )
            out_status = int(HTTPStatus.NO_CONTENT) if resp.status_code == HTTPStatus.OK else resp.status_code
            _send_simple(handler, token, out_status)
            return True

        return False

    class BearerHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _forward(self) -> None:
            body = read_request_body(self)
            scheme, _, raw_token = (self.headers.get("Authorization") or "").partition(" ")
            token = raw_token.strip() if scheme.lower() == "bearer" and raw_token.strip() else None
            allowed = valid_tokens() if callable(valid_tokens) else valid_tokens
            if token is None or token not in allowed:
                _send_simple(
                    self,
                    token,
                    int(HTTPStatus.UNAUTHORIZED),
                    _GCS_UNAUTHORIZED_BODY,
                    content_type="application/json",
                    headers={"WWW-Authenticate": 'Bearer realm="https://accounts.google.com/"'},
                )
                return

            if _handle_xml_write_or_delete(self, token, body):
                return

            forward_http_request(
                self,
                upstream_host,
                upstream_port,
                body,
                override_host=_GCS_XML_HOST,
                location_rewriter=_rewrite_location,
                on_status=lambda status: proxy_holder[0]._record((self.command, self.path, token, status)),  # noqa: SLF001
            )

        do_GET = _forward  # noqa: N815
        do_POST = _forward  # noqa: N815
        do_PUT = _forward  # noqa: N815
        do_DELETE = _forward  # noqa: N815
        do_HEAD = _forward  # noqa: N815
        do_PATCH = _forward  # noqa: N815

    with serve_local_http(BearerHandler) as endpoint:
        proxy = GcsBearerProxy(endpoint=endpoint)
        proxy_holder.append(proxy)
        yield proxy


@dataclass
class S3PassthroughProxy:
    """SigV4-preserving HTTP/1.1 reverse proxy with request recording, pre-forward hooks, and one-shot overrides."""

    endpoint: str
    _lock: threading.RLock = field(default_factory=threading.RLock)
    _records: list[S3ProxyRecord] = field(default_factory=list)
    _hooks: list[tuple[S3BeforeForwardPredicate, S3BeforeForwardCallback]] = field(default_factory=list)
    _response_overrides: list[tuple[S3BeforeForwardPredicate, S3RespondOverride]] = field(default_factory=list)

    def _record(self, entry: S3ProxyRecord) -> None:
        with self._lock:
            self._records.append(entry)

    def _pop_hook(self, method: str, bucket: str, key: str) -> S3BeforeForwardCallback | None:
        with self._lock:
            for idx, (predicate, callback) in enumerate(self._hooks):
                if predicate(method, bucket, key):
                    self._hooks.pop(idx)
                    return callback
        return None

    def _pop_response_override(self, method: str, bucket: str, key: str) -> S3RespondOverride | None:
        with self._lock:
            for idx, (predicate, override) in enumerate(self._response_overrides):
                if predicate(method, bucket, key):
                    self._response_overrides.pop(idx)
                    return override
        return None

    def clear(self) -> None:
        with self._lock:
            self._records.clear()

    def clear_hooks(self) -> None:
        with self._lock:
            self._hooks.clear()
            self._response_overrides.clear()

    def records(self) -> list[S3ProxyRecord]:
        with self._lock:
            return list(self._records)

    def count(
        self,
        *,
        method: str | None = None,
        bucket: str | None = None,
        key: str | None = None,
        key_prefix: str | None = None,
        status: int | None = None,
    ) -> int:
        with self._lock:
            return sum(
                1
                for m, b, k, s in self._records
                if (method is None or m == method)
                and (bucket is None or b == bucket)
                and (key is None or k == key)
                and (key_prefix is None or k.startswith(key_prefix))
                and (status is None or s == status)
            )

    def add_before_forward(
        self,
        predicate_or_method_key: S3BeforeForwardPredicate | tuple[str, str],
        callback: S3BeforeForwardCallback,
    ) -> None:
        """Register a one-shot hook invoked before forwarding a matching request to S3."""
        if isinstance(predicate_or_method_key, tuple):
            target_method, target_key = predicate_or_method_key

            def _match(m: str, _b: str, k: str) -> bool:
                return m.upper() == target_method.upper() and k == target_key

            predicate: S3BeforeForwardPredicate = _match
        else:
            predicate = predicate_or_method_key
        with self._lock:
            self._hooks.append((predicate, callback))

    def add_respond_once(
        self,
        predicate: S3BeforeForwardPredicate,
        status: int,
        body: bytes = b"",
        *,
        content_type: str = "application/xml",
    ) -> None:
        """Register a one-shot synthetic HTTP response for a matching S3 request."""
        with self._lock:
            self._response_overrides.append((predicate, (status, body, content_type)))


@contextlib.contextmanager
def s3_passthrough_proxy(upstream_s3_endpoint: str) -> Iterator[S3PassthroughProxy]:
    """Start a transparent SigV4-preserving HTTP/1.1 reverse proxy in front of real S3."""
    parsed = urlsplit(upstream_s3_endpoint)
    upstream_host = parsed.hostname or "127.0.0.1"
    upstream_port = parsed.port or 80
    proxy_holder: list[S3PassthroughProxy] = []

    class S3ProxyHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _forward(self) -> None:
            body = read_request_body(self)
            raw_path = urlsplit(self.path).path.lstrip("/")
            parts = raw_path.split("/", 1)
            bucket = unquote(parts[0]) if parts and parts[0] else ""
            key = unquote(parts[1]) if len(parts) > 1 else ""

            hook = proxy_holder[0]._pop_hook(self.command, bucket, key)  # noqa: SLF001
            if hook is not None:
                hook(self.command, bucket, key, body)

            override = proxy_holder[0]._pop_response_override(self.command, bucket, key)  # noqa: SLF001
            if override is not None:
                status, resp_body, content_type = override
                proxy_holder[0]._record((self.command, bucket, key, status))  # noqa: SLF001
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(resp_body)))
                self.end_headers()
                if self.command != "HEAD" and resp_body:
                    self.wfile.write(resp_body)
                return

            # Preserve incoming Host, Authorization, If-None-Match, If-Match, and x-amz-*
            # headers verbatim so AWS SigV4 verification succeeds on upstream S3.
            forward_http_request(
                self,
                upstream_host,
                upstream_port,
                body,
                on_status=lambda status: proxy_holder[0]._record((self.command, bucket, key, status)),  # noqa: SLF001
            )

        do_GET = _forward  # noqa: N815
        do_POST = _forward  # noqa: N815
        do_PUT = _forward  # noqa: N815
        do_DELETE = _forward  # noqa: N815
        do_HEAD = _forward  # noqa: N815

    with serve_local_http(S3ProxyHandler) as endpoint:
        proxy = S3PassthroughProxy(endpoint=endpoint)
        proxy_holder.append(proxy)
        yield proxy


@contextlib.contextmanager
def namespaced_s3_proxy(
    upstream_endpoint: str,
    real_bucket: str,
    virtual_bucket: str,
    backend_prefix: str,
    required_access_key: str,
    *,
    upstream_access_key: str = SILO_ADMIN_USER,
    upstream_secret_key: str = SILO_ADMIN_PASSWORD,
    region: str = SILO_REGION,
) -> Iterator[str]:
    """Thin S3 path-style proxy mapping ``/{virtual_bucket}/...`` onto ``/{real_bucket}/{backend_prefix}/...``.

    Verifies the caller signed with ``required_access_key`` (returning HTTP 403 otherwise)
    and re-signs requests for ``upstream_endpoint`` so two endpoints can serve distinct data
    at the exact same ``s3://{virtual_bucket}/...`` URI.
    """
    prefix_with_slash = f"{backend_prefix.strip('/')}/"
    v_prefix = f"/{virtual_bucket}"

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _handle(self) -> None:
            auth = self.headers.get("Authorization", "")
            if f"Credential={required_access_key}/" not in auth:
                err = b"<Error><Code>AccessDenied</Code><Message>Unauthorized endpoint key</Message></Error>"
                self.send_response(HTTPStatus.FORBIDDEN)
                self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(err)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(err)
                return

            split = urlsplit(self.path)
            raw_path = split.path
            query_params = parse_qsl(split.query, keep_blank_values=True)
            if raw_path in {v_prefix, f"{v_prefix}/"}:
                upstream_path = f"/{real_bucket}"
                rewritten: list[tuple[str, str]] = []
                saw_prefix = False
                for k, v in query_params:
                    if k == "prefix":
                        rewritten.append((k, f"{prefix_with_slash}{v.lstrip('/')}"))
                        saw_prefix = True
                    else:
                        rewritten.append((k, v))
                if not saw_prefix:
                    rewritten.append(("prefix", prefix_with_slash))
                upstream_query = urlencode(rewritten)
            elif raw_path.startswith(f"{v_prefix}/"):
                upstream_path = f"/{real_bucket}/{prefix_with_slash}{raw_path[len(v_prefix) + 1 :]}"
                upstream_query = split.query
            else:
                upstream_path = raw_path
                upstream_query = split.query

            upstream_url = f"{upstream_endpoint.rstrip('/')}{upstream_path}"
            if upstream_query:
                upstream_url = f"{upstream_url}?{upstream_query}"

            req_body = read_request_body(self) or None
            fwd_headers = {
                k: self.headers[k] for k in ("Content-Type", "Range", "If-Match", "If-None-Match") if k in self.headers
            }
            aws_req = AWSRequest(method=self.command, url=upstream_url, data=req_body or b"", headers=fwd_headers)
            S3SigV4Auth(Credentials(upstream_access_key, upstream_secret_key), "s3", region).add_auth(aws_req)
            resp = requests.request(
                self.command,
                upstream_url,
                data=req_body,
                headers=dict(aws_req.headers.items()),
                timeout=30,
            )
            content = resp.content
            if self.command == "GET" and resp.status_code == HTTPStatus.OK and raw_path in {v_prefix, f"{v_prefix}/"}:
                content = content.replace(f"<Key>{prefix_with_slash}".encode(), b"<Key>").replace(
                    f"<Prefix>{prefix_with_slash}".encode(), b"<Prefix>"
                )
            self.send_response(resp.status_code)
            for k, v in resp.headers.items():
                if k.lower() not in {"transfer-encoding", "connection", "content-length"}:
                    self.send_header(k, v)
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if self.command != "HEAD" and content:
                self.wfile.write(content)

        do_GET = _handle  # noqa: N815
        do_PUT = _handle  # noqa: N815
        do_POST = _handle  # noqa: N815
        do_DELETE = _handle  # noqa: N815
        do_HEAD = _handle  # noqa: N815

    with serve_local_http(Handler) as endpoint:
        yield endpoint


def assume_silo_role(
    silo_endpoint: str,
    bucket: str,
    prefix: str = "",
    *,
    writable: bool = True,
    duration_seconds: int = 900,
    role_arn: str = "arn:aws:iam::000000000000:role/sail-vended-test",
    session_name: str = "sail-test",
    admin_user: str = SILO_ADMIN_USER,
    admin_password: str = SILO_ADMIN_PASSWORD,
    region: str = SILO_REGION,
) -> dict[str, Any]:
    """Issue real prefix-scoped temporary STS credentials from Silo."""
    norm = prefix.strip("/")
    object_actions = ["s3:GetObject"]
    if writable:
        object_actions.extend(
            ["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        )
    list_statement: dict[str, Any] = {
        "Effect": "Allow",
        "Action": ["s3:ListBucket"],
        "Resource": f"arn:aws:s3:::{bucket}",
    }
    if norm:
        list_statement["Condition"] = {"StringLike": {"s3:prefix": [norm, f"{norm}/*"]}}
        object_resource: str | list[str] = [f"arn:aws:s3:::{bucket}/{norm}", f"arn:aws:s3:::{bucket}/{norm}/*"]
    else:
        object_resource = f"arn:aws:s3:::{bucket}/*"

    policy = {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Action": ["s3:GetBucketLocation"], "Resource": f"arn:aws:s3:::{bucket}"},
            list_statement,
            {"Effect": "Allow", "Action": object_actions, "Resource": object_resource},
        ],
    }
    sts = boto3.client(
        "sts",
        endpoint_url=silo_endpoint,
        aws_access_key_id=admin_user,
        aws_secret_access_key=admin_password,
        region_name=region,
    )
    creds = sts.assume_role(
        RoleArn=role_arn,
        RoleSessionName=session_name,
        Policy=json.dumps(policy),
        DurationSeconds=duration_seconds,
    )["Credentials"]
    return {
        "access_key_id": creds["AccessKeyId"],
        "secret_access_key": creds["SecretAccessKey"],
        "session_token": creds["SessionToken"],
        "expiration_ms": int(creds["Expiration"].timestamp() * 1000),
    }
