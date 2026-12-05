# SPDX-License-Identifier: Apache-2.0

"""Docker-free stdlib HTTP harness for S3, GCS, and Azure Blob / ADLS object storage.

Implements a single thread-safe in-memory ``ThreadingHTTPServer`` bound to ``127.0.0.1:0``
compatible with ``object_store-0.14.2`` across all three cloud backends:

- **S3** (``AWS_ENDPOINT_URL`` + ``AWS_ALLOW_HTTP=true``): path-style and RFC 6761
  ``<bucket>.localhost`` virtual-hosted style, SigV4 AKID/region/session-token inspection,
  ListObjectsV1/V2 XML, Range GET, conditional PUT (``If-None-Match`` / ``If-Match``),
  Multipart Upload, single & bulk DELETE.
- **GCS** (``GOOGLE_BASE_URL``): Bearer token inspection, percent-encoded object paths,
  ``x-goog-if-generation-match``, ListObjectsV2 XML, Range GET, Multipart Upload, DELETE.
- **Azure Blob / ADLS** (``AZURE_STORAGE_ENDPOINT`` + ``AZURE_ALLOW_HTTP=true``):
  SAS query parameter inspection, ``BlockBlob`` PUT (with ``If-None-Match`` / ``If-Match``),
  ``comp=block`` / ``comp=blocklist`` multipart upload, ``restype=container&comp=list`` XML,
  Range GET, DELETE, and ``comp=batch`` bulk delete.

Supports per-prefix ACL enforcement, deterministic HTTP fault injection (including atomic
``412 Precondition Failed`` hooks), deterministic ``threading.Event`` concurrency barriers,
and exact HTTP request counters.
"""

from __future__ import annotations

import base64
import hashlib
import re
import threading
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from email.utils import formatdate
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any, Literal
from xml.sax.saxutils import escape as xml_escape

if TYPE_CHECKING:
    from collections.abc import Callable
    from typing import Self

CloudProtocol = Literal["s3", "gcs", "azure"]

_SIGV4_CREDENTIAL_RE = re.compile(r"Credential=([^/\s,]+)/[^/\s,]+/([^/\s,]+)/")
_AZURE_CONTROL_PARAMS = frozenset(
    {
        "restype",
        "comp",
        "prefix",
        "delimiter",
        "marker",
        "maxresults",
        "startFrom",
        "blockid",
        "timeout",
        "include",
    }
)


@dataclass(frozen=True)
class RequestAuth:
    """Parsed authentication metadata from an incoming cloud storage HTTP request."""

    protocol: CloudProtocol
    s3_access_key_id: str | None = None
    s3_region: str | None = None
    s3_session_token: str | None = None
    gcs_bearer_token: str | None = None
    azure_sas_params: tuple[tuple[str, str], ...] = ()
    raw_authorization: str | None = None

    def azure_sas_dict(self) -> dict[str, str]:
        return dict(self.azure_sas_params)


@dataclass(frozen=True)
class RecordedCloudRequest:
    """Immutable record of a single HTTP request handled by ``CloudHttpHarness``."""

    protocol: CloudProtocol
    method: str
    host: str
    raw_path: str
    query: str
    bucket: str
    key: str
    list_prefix: str | None
    status: int
    auth: RequestAuth
    headers: dict[str, str]


@dataclass(frozen=True)
class CloudAclRule:
    """Authorization rule matching requests to a specific cloud bucket and prefix."""

    protocol: CloudProtocol
    bucket: str
    key_prefix: str = ""
    s3_access_key_id: str | None = None
    s3_session_token: str | None = None
    s3_region: str | None = None
    gcs_bearer_token: str | None = None
    azure_sas_required: dict[str, str] | None = None
    methods: frozenset[str] | None = None
    bucket_case_sensitive: bool = True

    def matches(self, req: _ParsedRequest) -> bool:
        if req.protocol != self.protocol:
            return False
        if self.bucket_case_sensitive:
            if req.bucket != self.bucket:
                return False
        elif req.bucket.lower() != self.bucket.lower():
            return False
        if self.methods is not None and req.method not in self.methods:
            return False
        target = req.effective_path
        if self.key_prefix and not _prefix_matches(target, self.key_prefix):
            return False
        if self.protocol == "s3":
            if self.s3_access_key_id is not None and req.auth.s3_access_key_id != self.s3_access_key_id:
                return False
            if self.s3_session_token is not None and req.auth.s3_session_token != self.s3_session_token:
                return False
            if self.s3_region is not None and req.auth.s3_region != self.s3_region:
                return False
        elif self.protocol == "gcs":
            if self.gcs_bearer_token is not None and req.auth.gcs_bearer_token != self.gcs_bearer_token:
                return False
        elif self.protocol == "azure" and self.azure_sas_required is not None:
            actual = req.auth.azure_sas_dict()
            for key, expected in self.azure_sas_required.items():
                if actual.get(key) != expected:
                    return False
        return True


@dataclass
class FaultRule:
    """Deterministic HTTP fault rule evaluated before normal object handling."""

    predicate: Callable[[_ParsedRequest], bool]
    status: int
    body: bytes = b""
    content_type: str = "application/xml"
    headers: dict[str, str] = field(default_factory=dict)
    remaining: int | None = 1
    on_match: Callable[[CloudHttpHarness, _ParsedRequest], None] | None = None


@dataclass
class BarrierRule:
    """Deterministic synchronization barrier pausing a matching HTTP request mid-flight."""

    predicate: Callable[[_ParsedRequest], bool]
    entered: threading.Event = field(default_factory=threading.Event)
    release: threading.Event = field(default_factory=threading.Event)
    remaining: int | None = 1


@dataclass
class _StoredObject:
    data: bytes
    etag: str
    last_modified_http: str
    last_modified_iso: str
    content_type: str = "application/octet-stream"


@dataclass
class _ParsedRequest:
    protocol: CloudProtocol
    method: str
    host: str
    raw_path: str
    query: str
    query_params: dict[str, list[str]]
    bucket: str
    key: str
    list_prefix: str | None
    auth: RequestAuth
    headers: dict[str, str]
    body: bytes

    @property
    def effective_path(self) -> str:
        if self.list_prefix is not None:
            return self.list_prefix
        return self.key


def _prefix_matches(target: str, prefix: str) -> bool:
    clean_prefix = prefix.strip("/")
    clean_target = target.strip("/")
    if not clean_prefix:
        return True
    return clean_target == clean_prefix or clean_target.startswith(f"{clean_prefix}/")


def _parse_sigv4(auth_header: str | None) -> tuple[str | None, str | None]:
    if not auth_header:
        return None, None
    match = _SIGV4_CREDENTIAL_RE.search(auth_header)
    if match is None:
        return None, None
    return match.group(1), match.group(2)


def _now_timestamps() -> tuple[str, str]:
    http_ts = formatdate(usegmt=True)
    # RFC 3339 UTC timestamp for S3/GCS ListObjects XML.
    import datetime  # noqa: PLC0415

    iso_ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    return http_ts, iso_ts


def _make_etag(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()  # noqa: S324


def _parse_range(header_value: str | None, total_len: int) -> tuple[int, int] | None:
    if not header_value or not header_value.lower().startswith("bytes="):
        return None
    spec = header_value.split("=", 1)[1].split(",", 1)[0].strip()
    start_s, _, end_s = spec.partition("-")
    if not start_s and end_s:
        suffix = int(end_s)
        if suffix <= 0:
            return None
        start = max(0, total_len - suffix)
        end = total_len - 1
    else:
        start = int(start_s)
        end = int(end_s) if end_s else total_len - 1
        end = min(end, total_len - 1)
    if start < 0 or start > end or start >= total_len:
        return None
    return start, end


class CloudHttpHarness:
    """In-memory multi-cloud (S3, GCS, Azure) HTTP object store for testing."""

    def __init__(self, *, strict_auth: bool = True) -> None:
        self._lock = threading.RLock()
        self._strict_auth = strict_auth
        self._objects: dict[tuple[str, str], _StoredObject] = {}
        self._s3_uploads: dict[str, tuple[str, str, dict[int, tuple[str, bytes]]]] = {}
        self._azure_blocks: dict[tuple[str, str], dict[str, bytes]] = {}
        self._acl_rules: list[CloudAclRule] = []
        self._faults: list[FaultRule] = []
        self._barriers: list[BarrierRule] = []
        self._requests: list[RecordedCloudRequest] = []
        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @property
    def port(self) -> int:
        assert self._server is not None
        return self._server.server_port

    @property
    def endpoint(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> Self:
        harness = self

        class _Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def _dispatch(self) -> None:
                harness._handle_http(self)  # noqa: SLF001

            do_GET = _dispatch  # noqa: N815
            do_HEAD = _dispatch  # noqa: N815
            do_PUT = _dispatch  # noqa: N815
            do_POST = _dispatch  # noqa: N815
            do_DELETE = _dispatch  # noqa: N815

            def log_message(self, *_args: Any) -> None:
                pass

        self._server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        if self._server is not None:
            self._server.shutdown()
            self._server.server_close()
            self._server = None
        if self._thread is not None:
            self._thread.join(timeout=10)
            self._thread = None

    def __enter__(self) -> Self:
        return self.start()

    def __exit__(self, *_exc: object) -> None:
        self.stop()

    # -- Direct object manipulation helpers ---------------------------------

    def put_object(
        self,
        bucket: str,
        key: str,
        data: bytes,
        *,
        content_type: str = "application/octet-stream",
        last_modified_http: str | None = None,
        last_modified_iso: str | None = None,
    ) -> str:
        clean_key = key.lstrip("/")
        default_http, default_iso = _now_timestamps()
        etag = _make_etag(data)
        with self._lock:
            self._objects[(bucket, clean_key)] = _StoredObject(
                data=data,
                etag=etag,
                last_modified_http=last_modified_http or default_http,
                last_modified_iso=last_modified_iso or default_iso,
                content_type=content_type,
            )
        return etag

    def get_object(self, bucket: str, key: str) -> bytes | None:
        with self._lock:
            obj = self._objects.get((bucket, key.lstrip("/")))
            return obj.data if obj is not None else None

    def delete_object(self, bucket: str, key: str) -> bool:
        with self._lock:
            return self._objects.pop((bucket, key.lstrip("/")), None) is not None

    def list_keys(self, bucket: str, prefix: str = "") -> list[str]:
        clean_prefix = prefix.lstrip("/")
        with self._lock:
            return sorted(
                key for (b, key) in self._objects if b == bucket and (not clean_prefix or key.startswith(clean_prefix))
            )

    def clear_objects(self) -> None:
        with self._lock:
            self._objects.clear()
            self._s3_uploads.clear()
            self._azure_blocks.clear()

    # -- Auth / ACL / Fault / Barrier configuration -------------------------

    def set_strict_auth(self, *, enabled: bool) -> None:
        with self._lock:
            self._strict_auth = enabled

    def add_acl(self, rule: CloudAclRule) -> None:
        with self._lock:
            self._acl_rules.append(rule)

    def clear_acls(self) -> None:
        with self._lock:
            self._acl_rules.clear()

    def add_fault(self, rule: FaultRule) -> None:
        with self._lock:
            self._faults.append(rule)

    def clear_faults(self) -> None:
        with self._lock:
            self._faults.clear()

    def add_barrier(self, predicate: Callable[[_ParsedRequest], bool], *, remaining: int | None = 1) -> BarrierRule:
        barrier = BarrierRule(predicate=predicate, remaining=remaining)
        with self._lock:
            self._barriers.append(barrier)
        return barrier

    def clear_barriers(self) -> None:
        with self._lock:
            for barrier in self._barriers:
                barrier.release.set()
            self._barriers.clear()

    # -- Request inspection / counters --------------------------------------

    def requests(self) -> list[RecordedCloudRequest]:
        with self._lock:
            return list(self._requests)

    def count(
        self,
        *,
        method: str | None = None,
        protocol: CloudProtocol | None = None,
        bucket: str | None = None,
        prefix: str | None = None,
        status: int | None = None,
    ) -> int:
        with self._lock:
            total = 0
            for req in self._requests:
                if method is not None and req.method != method:
                    continue
                if protocol is not None and req.protocol != protocol:
                    continue
                if bucket is not None and req.bucket != bucket:
                    continue
                if prefix is not None and not req.key.startswith(prefix):
                    continue
                if status is not None and req.status != status:
                    continue
                total += 1
            return total

    def clear_requests(self) -> None:
        with self._lock:
            self._requests.clear()

    def reset(self, *, clear_objects: bool = True) -> None:
        with self._lock:
            if clear_objects:
                self._objects.clear()
                self._s3_uploads.clear()
                self._azure_blocks.clear()
            self._acl_rules.clear()
            self._faults.clear()
            self.clear_barriers()
            self._requests.clear()

    # -- HTTP request parsing & dispatch ------------------------------------

    def _parse_request(self, handler: BaseHTTPRequestHandler) -> _ParsedRequest:
        headers = {k.lower(): v for k, v in handler.headers.items()}
        content_len = int(headers.get("content-length", "0"))
        body = handler.rfile.read(content_len) if content_len > 0 else b""
        parsed = urllib.parse.urlsplit(handler.path)
        raw_path = parsed.path
        query = parsed.query
        qsl = urllib.parse.parse_qsl(query, keep_blank_values=True)
        query_params: dict[str, list[str]] = {}
        for k, v in qsl:
            query_params.setdefault(k, []).append(v)

        host = headers.get("host", "")
        auth_header = headers.get("authorization")

        # Detect protocol from wire headers & query parameters.
        is_azure = (
            any(k.startswith("x-ms-") for k in headers)
            or "restype" in query_params
            or "comp" in query_params
            or ("sv" in query_params and "sig" in query_params)
            or (auth_header is not None and auth_header.startswith("SharedKey"))
        )
        is_gcs = (not is_azure) and (
            (auth_header is not None and auth_header.startswith("Bearer "))
            or any(k.startswith("x-goog-") for k in headers)
        )
        protocol: CloudProtocol = "azure" if is_azure else ("gcs" if is_gcs else "s3")

        if protocol == "azure":
            sas_pairs = tuple((k, v) for k, v in qsl if k not in _AZURE_CONTROL_PARAMS)
            auth = RequestAuth(protocol="azure", azure_sas_params=sas_pairs, raw_authorization=auth_header)
            stripped = raw_path.lstrip("/")
            bucket_raw, _, key_raw = stripped.partition("/")
            bucket = urllib.parse.unquote(bucket_raw)
            key = urllib.parse.unquote(key_raw)
            is_list = handler.command == "GET" and query_params.get("comp") == ["list"]
            list_prefix = query_params.get("prefix", [""])[0] if is_list else None
        elif protocol == "gcs":
            bearer = auth_header[len("Bearer ") :] if auth_header and auth_header.startswith("Bearer ") else None
            auth = RequestAuth(protocol="gcs", gcs_bearer_token=bearer, raw_authorization=auth_header)
            stripped = raw_path.lstrip("/")
            bucket_raw, _, key_raw = stripped.partition("/")
            bucket = urllib.parse.unquote(bucket_raw)
            key = urllib.parse.unquote(key_raw)
            is_list = handler.command == "GET" and (not key_raw) and ("list-type" in query_params or not key)
            list_prefix = query_params.get("prefix", [""])[0] if is_list else None
        else:
            akid, region = _parse_sigv4(auth_header)
            auth = RequestAuth(
                protocol="s3",
                s3_access_key_id=akid,
                s3_region=region,
                s3_session_token=headers.get("x-amz-security-token"),
                raw_authorization=auth_header,
            )
            host_only = host.split(":", 1)[0]
            if host_only.lower().endswith(".localhost"):
                bucket = host_only[: -len(".localhost")]
                key_raw = raw_path.lstrip("/")
            else:
                stripped = raw_path.lstrip("/")
                bucket_raw, _, key_raw = stripped.partition("/")
                bucket = urllib.parse.unquote(bucket_raw)
            key = urllib.parse.unquote(key_raw)
            is_list = (
                handler.command == "GET"
                and not key_raw
                and ("list-type" in query_params or "prefix" in query_params or not key)
            )
            list_prefix = query_params.get("prefix", [""])[0] if is_list else None

        return _ParsedRequest(
            protocol=protocol,
            method=handler.command,
            host=host,
            raw_path=raw_path,
            query=query,
            query_params=query_params,
            bucket=bucket,
            key=key,
            list_prefix=list_prefix,
            auth=auth,
            headers=headers,
            body=body,
        )

    def _is_authorized(self, req: _ParsedRequest) -> bool:
        if not self._strict_auth:
            return True
        return any(rule.matches(req) for rule in self._acl_rules)

    def _match_barrier(self, req: _ParsedRequest) -> BarrierRule | None:
        with self._lock:
            for barrier in self._barriers:
                if barrier.remaining is not None and barrier.remaining <= 0:
                    continue
                if barrier.predicate(req):
                    if barrier.remaining is not None:
                        barrier.remaining -= 1
                    return barrier
        return None

    def _match_fault(self, req: _ParsedRequest) -> FaultRule | None:
        with self._lock:
            for fault in self._faults:
                if fault.remaining is not None and fault.remaining <= 0:
                    continue
                if fault.predicate(req):
                    if fault.remaining is not None:
                        fault.remaining -= 1
                    return fault
        return None

    def _send(
        self,
        handler: BaseHTTPRequestHandler,
        req: _ParsedRequest,
        status: int,
        body: bytes = b"",
        *,
        headers: dict[str, str] | None = None,
        content_type: str | None = None,
    ) -> None:
        with self._lock:
            self._requests.append(
                RecordedCloudRequest(
                    protocol=req.protocol,
                    method=req.method,
                    host=req.host,
                    raw_path=req.raw_path,
                    query=req.query,
                    bucket=req.bucket,
                    key=req.key,
                    list_prefix=req.list_prefix,
                    status=status,
                    auth=req.auth,
                    headers=req.headers,
                )
            )
        handler.send_response(status)
        if content_type is not None:
            handler.send_header("Content-Type", content_type)
        if headers:
            for k, v in headers.items():
                handler.send_header(k, v)
        if "Content-Length" not in (headers or {}):
            handler.send_header("Content-Length", str(len(body)))
        handler.end_headers()
        if req.method != "HEAD" and body:
            handler.wfile.write(body)

    def _handle_http(self, handler: BaseHTTPRequestHandler) -> None:
        req = self._parse_request(handler)

        barrier = self._match_barrier(req)
        if barrier is not None:
            barrier.entered.set()
            barrier.release.wait(timeout=30.0)

        fault = self._match_fault(req)
        if fault is not None:
            if fault.on_match is not None:
                fault.on_match(self, req)
            self._send(handler, req, fault.status, fault.body, headers=fault.headers, content_type=fault.content_type)
            return

        is_bulk_delete = req.method == "POST" and (
            (req.protocol != "azure" and "delete" in req.query_params)
            or (req.protocol == "azure" and req.query_params.get("comp") == ["batch"])
        )
        if not is_bulk_delete:
            with self._lock:
                authorized = self._is_authorized(req)
            if not authorized:
                err_body = (
                    b'<?xml version="1.0" encoding="UTF-8"?>'
                    b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"
                )
                self._send(handler, req, 403, err_body, content_type="application/xml")
                return

        if req.protocol == "azure":
            self._handle_azure(handler, req)
        else:
            self._handle_s3_or_gcs(handler, req)

    # -- S3 & GCS handler ---------------------------------------------------

    def _handle_s3_or_gcs(self, handler: BaseHTTPRequestHandler, req: _ParsedRequest) -> None:
        method = req.method
        qp = req.query_params
        extra_base = {"x-goog-generation": "1"} if req.protocol == "gcs" else {}

        # Bulk delete: POST /{bucket}?delete
        if method == "POST" and "delete" in qp:
            self._handle_s3_bulk_delete(handler, req)
            return

        # Multipart initiate: POST /{bucket}/{key}?uploads
        if method == "POST" and "uploads" in qp:
            upload_id = uuid.uuid4().hex
            with self._lock:
                self._s3_uploads[upload_id] = (req.bucket, req.key, {})
            xml = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<InitiateMultipartUploadResult>"
                f"<Bucket>{xml_escape(req.bucket)}</Bucket>"
                f"<Key>{xml_escape(req.key)}</Key>"
                f"<UploadId>{upload_id}</UploadId>"
                "</InitiateMultipartUploadResult>"
            ).encode()
            self._send(handler, req, 200, xml, headers=extra_base, content_type="application/xml")
            return

        # Multipart upload part: PUT /{bucket}/{key}?partNumber=N&uploadId=ID
        if method == "PUT" and "uploadId" in qp and "partNumber" in qp:
            upload_id = qp["uploadId"][0]
            part_num = int(qp["partNumber"][0])
            etag = _make_etag(req.body)
            with self._lock:
                entry = self._s3_uploads.get(upload_id)
                if entry is None:
                    self._send(handler, req, 404, b"<Error><Code>NoSuchUpload</Code></Error>")
                    return
                entry[2][part_num] = (etag, req.body)
            self._send(handler, req, 200, b"", headers={**extra_base, "ETag": f'"{etag}"'})
            return

        # Multipart complete: POST /{bucket}/{key}?uploadId=ID
        if method == "POST" and "uploadId" in qp:
            upload_id = qp["uploadId"][0]
            with self._lock:
                entry = self._s3_uploads.pop(upload_id, None)
            if entry is None:
                self._send(handler, req, 404, b"<Error><Code>NoSuchUpload</Code></Error>")
                return
            bucket, key, parts = entry
            assembled = b"".join(parts[n][1] for n in sorted(parts))
            etag = self.put_object(bucket, key, assembled)
            xml = (
                '<?xml version="1.0" encoding="UTF-8"?>'
                "<CompleteMultipartUploadResult>"
                f"<Location>{xml_escape(self.endpoint)}/{xml_escape(bucket)}/{xml_escape(key)}</Location>"
                f"<Bucket>{xml_escape(bucket)}</Bucket>"
                f"<Key>{xml_escape(key)}</Key>"
                f'<ETag>"{etag}"</ETag>'
                "</CompleteMultipartUploadResult>"
            ).encode()
            self._send(
                handler, req, 200, xml, headers={**extra_base, "ETag": f'"{etag}"'}, content_type="application/xml"
            )
            return

        # Multipart abort: DELETE /{bucket}/{key}?uploadId=ID
        if method == "DELETE" and "uploadId" in qp:
            upload_id = qp["uploadId"][0]
            with self._lock:
                self._s3_uploads.pop(upload_id, None)
            self._send(handler, req, 204, b"", headers=extra_base)
            return

        # List objects: GET /{bucket}?list-type=2...
        if method == "GET" and req.list_prefix is not None:
            self._handle_s3_list(handler, req)
            return

        # Object GET / HEAD
        if method in ("GET", "HEAD"):
            with self._lock:
                obj = self._objects.get((req.bucket, req.key))
            if obj is None:
                self._send(
                    handler,
                    req,
                    404,
                    b'<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code></Error>',
                    content_type="application/xml",
                )
                return
            base_hdrs = {
                **extra_base,
                "ETag": f'"{obj.etag}"',
                "Last-Modified": obj.last_modified_http,
                "Accept-Ranges": "bytes",
            }
            range_hdr = req.headers.get("range")
            if method == "HEAD":
                base_hdrs["Content-Length"] = str(len(obj.data))
                self._send(handler, req, 200, b"", headers=base_hdrs, content_type=obj.content_type)
                return
            if range_hdr:
                bounds = _parse_range(range_hdr, len(obj.data))
                if bounds is None:
                    self._send(handler, req, 416, b"", headers=base_hdrs)
                    return
                start, end = bounds
                chunk = obj.data[start : end + 1]
                base_hdrs["Content-Range"] = f"bytes {start}-{end}/{len(obj.data)}"
                self._send(handler, req, 206, chunk, headers=base_hdrs, content_type=obj.content_type)
                return
            self._send(handler, req, 200, obj.data, headers=base_hdrs, content_type=obj.content_type)
            return

        # Object PUT (single shot)
        if method == "PUT":
            with self._lock:
                existing = self._objects.get((req.bucket, req.key))
                if_none_match = req.headers.get("if-none-match")
                if_match = req.headers.get("if-match")
                goog_gen_match = req.headers.get("x-goog-if-generation-match")
                if (if_none_match == "*" or goog_gen_match == "0") and existing is not None:
                    self._send(
                        handler,
                        req,
                        412,
                        b"<Error><Code>PreconditionFailed</Code></Error>",
                        content_type="application/xml",
                    )
                    return
                if if_match is not None and (existing is None or if_match.strip('"') != existing.etag):
                    self._send(
                        handler,
                        req,
                        412,
                        b"<Error><Code>PreconditionFailed</Code></Error>",
                        content_type="application/xml",
                    )
                    return
                etag = self.put_object(
                    req.bucket,
                    req.key,
                    req.body,
                    content_type=req.headers.get("content-type", "application/octet-stream"),
                )
            self._send(handler, req, 200, b"", headers={**extra_base, "ETag": f'"{etag}"'})
            return

        # Object DELETE
        if method == "DELETE":
            self.delete_object(req.bucket, req.key)
            self._send(handler, req, 204, b"", headers=extra_base)
            return

        self._send(handler, req, 405, b"")

    def _handle_s3_list(self, handler: BaseHTTPRequestHandler, req: _ParsedRequest) -> None:
        prefix = req.list_prefix or ""
        delimiter = req.query_params.get("delimiter", [None])[0]
        start_after = req.query_params.get("start-after", [None])[0] or req.query_params.get("marker", [None])[0]
        with self._lock:
            items = sorted(
                ((k, obj) for (b, k), obj in self._objects.items() if b == req.bucket and k.startswith(prefix)),
                key=lambda pair: pair[0],
            )
        contents: list[tuple[str, _StoredObject]] = []
        common_prefixes: set[str] = set()
        for key, obj in items:
            if start_after is not None and key <= start_after:
                continue
            if delimiter:
                rest = key[len(prefix) :]
                idx = rest.find(delimiter)
                if idx != -1:
                    common_prefixes.add(prefix + rest[: idx + len(delimiter)])
                    continue
            contents.append((key, obj))
        parts = [
            '<?xml version="1.0" encoding="UTF-8"?>',
            '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">',
            f"<Name>{xml_escape(req.bucket)}</Name>",
            f"<Prefix>{xml_escape(prefix)}</Prefix>",
            f"<KeyCount>{len(contents)}</KeyCount>",
            "<IsTruncated>false</IsTruncated>",
        ]
        for key, obj in contents:
            parts.append(
                "<Contents>"
                f"<Key>{xml_escape(key)}</Key>"
                f"<LastModified>{obj.last_modified_iso}</LastModified>"
                f'<ETag>"{obj.etag}"</ETag>'
                f"<Size>{len(obj.data)}</Size>"
                "</Contents>"
            )
        parts.extend(
            f"<CommonPrefixes><Prefix>{xml_escape(cp)}</Prefix></CommonPrefixes>" for cp in sorted(common_prefixes)
        )
        parts.append("</ListBucketResult>")
        self._send(handler, req, 200, "".join(parts).encode(), content_type="application/xml")

    def _handle_s3_bulk_delete(self, handler: BaseHTTPRequestHandler, req: _ParsedRequest) -> None:
        root = ET.fromstring(req.body)  # noqa: S314
        deleted_keys: list[str] = []
        denied_keys: list[str] = []
        for elem in root.iter():
            if elem.tag.endswith("Key") and elem.text is not None:
                key = elem.text.lstrip("/")
                sub_req = _ParsedRequest(
                    protocol=req.protocol,
                    method="DELETE",
                    host=req.host,
                    raw_path=f"/{req.bucket}/{key}",
                    query="",
                    query_params={},
                    bucket=req.bucket,
                    key=key,
                    list_prefix=None,
                    auth=req.auth,
                    headers=req.headers,
                    body=b"",
                )
                with self._lock:
                    allowed = self._is_authorized(sub_req)
                if allowed:
                    self.delete_object(req.bucket, key)
                    deleted_keys.append(key)
                else:
                    denied_keys.append(key)
        parts = ['<?xml version="1.0" encoding="UTF-8"?><DeleteResult>']
        parts.extend(f"<Deleted><Key>{xml_escape(key)}</Key></Deleted>" for key in deleted_keys)
        parts.extend(
            f"<Error><Key>{xml_escape(key)}</Key><Code>AccessDenied</Code><Message>Access Denied</Message></Error>"
            for key in denied_keys
        )
        parts.append("</DeleteResult>")
        self._send(handler, req, 200, "".join(parts).encode(), content_type="application/xml")

    # -- Azure Blob / ADLS handler ------------------------------------------

    def _handle_azure(self, handler: BaseHTTPRequestHandler, req: _ParsedRequest) -> None:
        method = req.method
        qp = req.query_params
        comp = qp.get("comp", [None])[0]

        # List blobs: GET /{container}?restype=container&comp=list
        if method == "GET" and comp == "list":
            self._handle_azure_list(handler, req)
            return

        # Bulk delete batch: POST /{container}?restype=container&comp=batch
        if method == "POST" and comp == "batch":
            self._handle_azure_batch_delete(handler, req)
            return

        # Stage block: PUT /{container}/{key}?comp=block&blockid=...
        if method == "PUT" and comp == "block":
            block_id = qp.get("blockid", [""])[0]
            with self._lock:
                self._azure_blocks.setdefault((req.bucket, req.key), {})[block_id] = req.body
            self._send(handler, req, 201, b"", headers={"x-ms-request-server-encrypted": "true"})
            return

        # Commit block list: PUT /{container}/{key}?comp=blocklist
        if method == "PUT" and comp == "blocklist":
            root = ET.fromstring(req.body)  # noqa: S314
            block_ids = [elem.text for elem in root if elem.text is not None]
            with self._lock:
                staged = self._azure_blocks.pop((req.bucket, req.key), {})
            chunks: list[bytes] = []
            for bid in block_ids:
                data = staged.get(bid)
                if data is None:
                    # Handle URL/base64 normalization differences cleanly.
                    decoded = base64.b64decode(bid).decode("utf-8", errors="ignore")
                    data = staged.get(decoded, b"")
                chunks.append(data)
            assembled = b"".join(chunks)
            etag = self.put_object(req.bucket, req.key, assembled)
            http_ts, _ = _now_timestamps()
            self._send(
                handler,
                req,
                201,
                b"",
                headers={"ETag": f'"{etag}"', "Last-Modified": http_ts, "x-ms-version-id": "1"},
            )
            return

        # Single-shot BlockBlob PUT
        if method == "PUT":
            with self._lock:
                existing = self._objects.get((req.bucket, req.key))
                if req.headers.get("if-none-match") == "*" and existing is not None:
                    self._send(handler, req, 412, b"<Error><Code>BlobAlreadyExists</Code></Error>")
                    return
                if_match = req.headers.get("if-match")
                if if_match is not None and (existing is None or if_match.strip('"') != existing.etag):
                    self._send(handler, req, 412, b"<Error><Code>ConditionNotMet</Code></Error>")
                    return
                etag = self.put_object(
                    req.bucket,
                    req.key,
                    req.body,
                    content_type=req.headers.get("content-type", "application/octet-stream"),
                )
            http_ts, _ = _now_timestamps()
            self._send(
                handler,
                req,
                201,
                b"",
                headers={"ETag": f'"{etag}"', "Last-Modified": http_ts, "x-ms-version-id": "1"},
            )
            return

        # GET / HEAD blob
        if method in ("GET", "HEAD"):
            with self._lock:
                obj = self._objects.get((req.bucket, req.key))
            if obj is None:
                self._send(
                    handler,
                    req,
                    404,
                    b'<?xml version="1.0" encoding="utf-8"?><Error><Code>BlobNotFound</Code></Error>',
                    content_type="application/xml",
                )
                return
            base_hdrs = {
                "ETag": f'"{obj.etag}"',
                "Last-Modified": obj.last_modified_http,
                "Accept-Ranges": "bytes",
                "x-ms-blob-type": "BlockBlob",
                "x-ms-version-id": "1",
            }
            if method == "HEAD":
                base_hdrs["Content-Length"] = str(len(obj.data))
                self._send(handler, req, 200, b"", headers=base_hdrs, content_type=obj.content_type)
                return
            range_hdr = req.headers.get("range") or req.headers.get("x-ms-range")
            if range_hdr:
                bounds = _parse_range(range_hdr, len(obj.data))
                if bounds is None:
                    self._send(handler, req, 416, b"", headers=base_hdrs)
                    return
                start, end = bounds
                chunk = obj.data[start : end + 1]
                base_hdrs["Content-Range"] = f"bytes {start}-{end}/{len(obj.data)}"
                self._send(handler, req, 206, chunk, headers=base_hdrs, content_type=obj.content_type)
                return
            self._send(handler, req, 200, obj.data, headers=base_hdrs, content_type=obj.content_type)
            return

        # DELETE blob
        if method == "DELETE":
            existed = self.delete_object(req.bucket, req.key)
            if not existed:
                self._send(handler, req, 404, b"<Error><Code>BlobNotFound</Code></Error>")
                return
            self._send(handler, req, 202, b"")
            return

        self._send(handler, req, 405, b"")

    def _handle_azure_list(self, handler: BaseHTTPRequestHandler, req: _ParsedRequest) -> None:
        prefix = req.list_prefix or ""
        delimiter = req.query_params.get("delimiter", [None])[0]
        start_from = req.query_params.get("startFrom", [None])[0]
        with self._lock:
            items = sorted(
                ((k, obj) for (b, k), obj in self._objects.items() if b == req.bucket and k.startswith(prefix)),
                key=lambda pair: pair[0],
            )
        blobs: list[tuple[str, _StoredObject]] = []
        prefixes: set[str] = set()
        for key, obj in items:
            if start_from is not None and key < start_from:
                continue
            if delimiter:
                rest = key[len(prefix) :]
                idx = rest.find(delimiter)
                if idx != -1:
                    prefixes.add(prefix + rest[: idx + len(delimiter)])
                    continue
            blobs.append((key, obj))
        parts = ['<?xml version="1.0" encoding="utf-8"?><EnumerationResults><Blobs>']
        for key, obj in blobs:
            parts.append(
                "<Blob>"
                f"<Name>{xml_escape(key)}</Name>"
                "<Properties>"
                f"<Last-Modified>{obj.last_modified_http}</Last-Modified>"
                f"<Content-Length>{len(obj.data)}</Content-Length>"
                f"<Content-Type>{xml_escape(obj.content_type)}</Content-Type>"
                f'<Etag>"{obj.etag}"</Etag>'
                "</Properties>"
                "</Blob>"
            )
        parts.extend(f"<BlobPrefix><Name>{xml_escape(cp)}</Name></BlobPrefix>" for cp in sorted(prefixes))
        parts.append("</Blobs></EnumerationResults>")
        self._send(handler, req, 200, "".join(parts).encode(), content_type="application/xml")

    def _handle_azure_batch_delete(self, handler: BaseHTTPRequestHandler, req: _ParsedRequest) -> None:
        ct = req.headers.get("content-type", "")
        boundary_match = re.search(r"boundary=([^\s;]+)", ct)
        if boundary_match is None:
            self._send(handler, req, 400, b"missing boundary")
            return
        in_boundary = boundary_match.group(1).strip('"').encode()
        resp_boundary = f"batchresponse_{uuid.uuid4().hex[:12]}"
        raw_parts = req.body.split(b"--" + in_boundary)
        out_chunks: list[bytes] = []
        for raw_part in raw_parts:
            if not raw_part or raw_part.startswith(b"--"):
                continue
            text = raw_part.decode("utf-8", errors="replace")
            cid_match = re.search(r"(?im)^Content-ID:\s*(\d+)", text)
            del_match = re.search(r"(?m)^DELETE\s+(\S+)\s+HTTP/1\.1", text)
            if cid_match is None or del_match is None:
                continue
            cid = cid_match.group(1)
            sub_url = urllib.parse.urlsplit(del_match.group(1))
            stripped = sub_url.path.lstrip("/")
            sub_bucket_raw, _, sub_key_raw = stripped.partition("/")
            sub_bucket = urllib.parse.unquote(sub_bucket_raw)
            sub_key = urllib.parse.unquote(sub_key_raw)
            sub_qsl = urllib.parse.parse_qsl(sub_url.query, keep_blank_values=True)
            sub_sas = tuple((k, v) for k, v in sub_qsl if k not in _AZURE_CONTROL_PARAMS)
            sub_req = _ParsedRequest(
                protocol="azure",
                method="DELETE",
                host=req.host,
                raw_path=sub_url.path,
                query=sub_url.query,
                query_params={},
                bucket=sub_bucket,
                key=sub_key,
                list_prefix=None,
                auth=RequestAuth(protocol="azure", azure_sas_params=sub_sas or req.auth.azure_sas_params),
                headers=req.headers,
                body=b"",
            )
            with self._lock:
                allowed = self._is_authorized(sub_req)
            if allowed:
                self.delete_object(sub_bucket, sub_key)
                status_line = "HTTP/1.1 202 Accepted"
            else:
                status_line = "HTTP/1.1 403 Forbidden"
            out_chunks.append(
                (
                    f"--{resp_boundary}\r\n"
                    "Content-Type: application/http\r\n"
                    f"Content-ID: {cid}\r\n"
                    "\r\n"
                    f"{status_line}\r\n"
                    "Content-Length: 0\r\n"
                    "\r\n"
                ).encode()
            )
        out_chunks.append(f"--{resp_boundary}--\r\n".encode())
        body = b"".join(out_chunks)
        self._send(
            handler,
            req,
            202,
            body,
            content_type=f"multipart/mixed; boundary={resp_boundary}",
        )
