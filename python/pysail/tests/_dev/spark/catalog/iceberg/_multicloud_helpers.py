# SPDX-License-Identifier: Apache-2.0

"""Shared real-Docker multi-cloud Iceberg REST stack (Silo + fake-gcs-server + Azurite).

Starts a real ``apache/iceberg-rest-fixture:1.10.1`` container configured with
``org.apache.iceberg.io.ResolvingFileIO`` talking to real Docker containers for:

- Google Cloud Storage: ``fsouza/fake-gcs-server`` fronted by ``gcs_bearer_proxy``
- Azure Blob/ADLS Storage: ``mcr.microsoft.com/azure-storage/azurite`` with real HMAC-SHA256 SAS
- Optional S3/STS: ``pgsty/silo`` with real ``assume_silo_role`` STS credentials and audit webhook

A thin JSON vending proxy sits in front of ``iceberg-rest-fixture:1.10.1`` strictly to:
1. Strip Docker-internal server-side storage settings from ``/v1/config`` and table ``config``.
2. Translate ``gcs://`` <-> ``gs://`` in catalog JSON because Iceberg's ``ResolvingFileIO``
   only maps ``gs://`` (while Sail supports both ``gs://`` and ``gcs://``).
3. Attach per-table real vended ``storage-credentials`` (real Silo STS, real Bearer tokens
   enforced by ``gcs_bearer_proxy``, or real Azurite HMAC-SHA256 SAS tokens).
"""

from __future__ import annotations

import contextlib
import json
import threading
import time
import urllib.parse
from collections.abc import Callable
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any

import requests
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from pysail.testing._dev.containers.cloud_storage import (
    AZURITE_ACCOUNT,
    AZURITE_KEY,
    AzuriteService,
    FakeGcsService,
    GcsBearerProxy,
    assume_silo_role,
    azurite_service,
    fake_gcs_service,
    gcs_bearer_proxy,
)
from pysail.testing._dev.containers.silo_sts import (
    SILO_ADMIN_PASSWORD,
    SILO_ADMIN_USER,
    SILO_INTERNAL_ENDPOINT,
    SILO_REGION,
    VENDED_ACCESS_DELEGATION,
    SiloStsService,
    published_host,
    pull_image,
    silo_sts_service,
)
from pysail.tests._dev.spark.catalog.iceberg.conftest import ACCESS_DELEGATION

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

ICEBERG_REST_IMAGE = "apache/iceberg-rest-fixture:1.10.1"
_STRIP_CONFIG_PREFIXES = ("s3.", "adls.", "gcs.", "client.", "io-impl")

VendResolver = Callable[[str, str, str], list[dict[str, Any]] | None]


def _rewrite_scheme_recursive(value: Any, old_prefix: str, new_prefix: str) -> Any:
    if isinstance(value, dict):
        return {k: _rewrite_scheme_recursive(v, old_prefix, new_prefix) for k, v in value.items()}
    if isinstance(value, list):
        return [_rewrite_scheme_recursive(v, old_prefix, new_prefix) for v in value]
    if isinstance(value, str) and value.startswith(old_prefix):
        return new_prefix + value[len(old_prefix) :]
    return value


def _strip_server_storage_props(props: dict[str, Any]) -> None:
    for key in [k for k in props if k.startswith(_STRIP_CONFIG_PREFIXES)]:
        props.pop(key, None)


def _split_rest_path(raw_path: str) -> list[str]:
    clean = urllib.parse.urlsplit(raw_path).path
    return [urllib.parse.unquote(p) for p in clean.strip("/").split("/") if p]


def _future_ms(delta_ms: int = 3_600_000) -> int:
    return int(time.time() * 1000) + delta_ms


def _azure_container_from_location(location: str) -> str:
    rest = location.split("://", 1)[1]
    authority = rest.split("/", 1)[0]
    container, _, _ = authority.partition("@")
    return container


def _s3_bucket_and_prefix(location: str) -> tuple[str, str]:
    rest = location.split("://", 1)[1]
    bucket, _, key_prefix = rest.partition("/")
    return bucket, key_prefix.strip("/")


class MultiCloudVendingProxy:
    """Thin Iceberg REST vending proxy in front of real ``iceberg-rest-fixture:1.10.1``."""

    def __init__(
        self,
        url: str,
        target: str,
        default_resolver: VendResolver,
    ) -> None:
        self.url = url
        self.target = target
        self._default_resolver = default_resolver
        self._lock = threading.Lock()
        self._table_resolvers: dict[tuple[str, str], VendResolver] = {}
        self._gcs_alias_tables: set[tuple[str, str]] = set()
        self._table_locations: dict[tuple[str, str], str] = {}

    def set_table_resolver(self, namespace: str, table: str, resolver: VendResolver) -> None:
        with self._lock:
            self._table_resolvers[(namespace, table)] = resolver

    def clear_table_resolver(self, namespace: str, table: str) -> None:
        with self._lock:
            self._table_resolvers.pop((namespace, table), None)

    def mark_gcs_alias(self, namespace: str, table: str) -> None:
        with self._lock:
            self._gcs_alias_tables.add((namespace, table))

    def is_gcs_alias(self, namespace: str, table: str) -> bool:
        with self._lock:
            return (namespace, table) in self._gcs_alias_tables

    def remember_location(self, namespace: str, table: str, location: str) -> None:
        with self._lock:
            self._table_locations[(namespace, table)] = location

    def resolve_credentials(self, namespace: str, table: str, location: str) -> list[dict[str, Any]] | None:
        with self._lock:
            resolver = self._table_resolvers.get((namespace, table), self._default_resolver)
        return resolver(namespace, table, location)

    def resolve_location(self, namespace: str, table: str) -> str | None:
        with self._lock:
            loc = self._table_locations.get((namespace, table))
        if loc is not None:
            return loc
        quoted_ns = urllib.parse.quote(namespace, safe="")
        quoted_tbl = urllib.parse.quote(table, safe="")
        resp = requests.get(f"{self.target}/v1/namespaces/{quoted_ns}/tables/{quoted_tbl}", timeout=30)
        if resp.status_code != 200:
            return None
        loc = resp.json().get("metadata", {}).get("location")
        if isinstance(loc, str):
            if self.is_gcs_alias(namespace, table) and loc.startswith("gs://"):
                loc = "gcs://" + loc.removeprefix("gs://")
            self.remember_location(namespace, table, loc)
            return loc
        return None


@contextlib.contextmanager
def _multicloud_vending_proxy(
    target: str,
    default_resolver: VendResolver,
) -> Iterator[MultiCloudVendingProxy]:
    proxy_holder: list[MultiCloudVendingProxy] = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args: object) -> None:
            pass

        def _send_json(self, status: int, content: bytes, *, head_only: bool = False) -> None:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(content)))
            self.end_headers()
            if not head_only and content:
                self.wfile.write(content)

        def _handle(self) -> None:
            proxy = proxy_holder[0]
            body = self.rfile.read(int(self.headers.get("content-length", "0")))
            parsed_body = json.loads(body) if body else None
            parts = _split_rest_path(self.path)
            delegation = self.headers.get(ACCESS_DELEGATION)

            # Serve GET /v1/namespaces/{ns}/tables/{table}/credentials directly.
            if (
                self.command == "GET"
                and len(parts) == 6
                and parts[0] == "v1"
                and parts[1] == "namespaces"
                and parts[3] == "tables"
                and parts[5] == "credentials"
            ):
                ns, tbl = parts[2], parts[4]
                loc = proxy.resolve_location(ns, tbl)
                if loc is None:
                    err = {
                        "error": {
                            "message": f"Table does not exist: {ns}.{tbl}",
                            "type": "NoSuchTableException",
                            "code": 404,
                        }
                    }
                    self._send_json(404, json.dumps(err).encode())
                    return
                creds = proxy.resolve_credentials(ns, tbl, loc) or []
                self._send_json(200, json.dumps({"storage-credentials": creds}).encode())
                return

            # Track tables created with `gcs://` alias and rewrite `gcs://` -> `gs://` for ResolvingFileIO.
            create_table_name: str | None = None
            if (
                self.command == "POST"
                and len(parts) == 4
                and parts[0] == "v1"
                and parts[1] == "namespaces"
                and parts[3] == "tables"
                and isinstance(parsed_body, dict)
                and isinstance(parsed_body.get("name"), str)
            ):
                create_table_name = parsed_body["name"]
                loc_val = parsed_body.get("location")
                if isinstance(loc_val, str) and loc_val.startswith("gcs://"):
                    proxy.mark_gcs_alias(parts[2], create_table_name)

            forward_body = body or None
            if parsed_body is not None:
                rewritten_req = _rewrite_scheme_recursive(parsed_body, "gcs://", "gs://")
                forward_body = json.dumps(rewritten_req).encode()

            forward_headers = {"Content-Type": "application/json"}
            if delegation is not None:
                forward_headers[ACCESS_DELEGATION] = delegation

            resp = requests.request(
                self.command,
                target + self.path,
                data=forward_body,
                headers=forward_headers,
                timeout=30,
            )

            content = resp.content
            if resp.status_code == 200 and content:
                if self.command == "GET" and parts == ["v1", "config"]:
                    payload = resp.json()
                    for section in ("defaults", "overrides"):
                        if isinstance(payload.get(section), dict):
                            _strip_server_storage_props(payload[section])
                    content = json.dumps(payload).encode()
                elif (
                    len(parts) in {4, 5}
                    and parts[0] == "v1"
                    and parts[1] == "namespaces"
                    and parts[3] == "tables"
                    and self.command in {"GET", "POST"}
                ):
                    ns = parts[2]
                    tbl = parts[4] if len(parts) == 5 else create_table_name
                    if tbl is not None:
                        payload = resp.json()
                        if proxy.is_gcs_alias(ns, tbl):
                            payload = _rewrite_scheme_recursive(payload, "gs://", "gcs://")
                        if isinstance(payload.get("config"), dict):
                            _strip_server_storage_props(payload["config"])
                        loc = payload.get("metadata", {}).get("location")
                        if isinstance(loc, str):
                            proxy.remember_location(ns, tbl, loc)
                        if delegation == VENDED_ACCESS_DELEGATION and isinstance(loc, str):
                            creds = proxy.resolve_credentials(ns, tbl, loc)
                            if creds:
                                payload["storage-credentials"] = creds
                            else:
                                payload.pop("storage-credentials", None)
                        else:
                            payload.pop("storage-credentials", None)
                        content = json.dumps(payload).encode()

            self._send_json(resp.status_code, content, head_only=self.command == "HEAD")

        do_GET = _handle  # noqa: N815
        do_POST = _handle  # noqa: N815
        do_DELETE = _handle  # noqa: N815
        do_HEAD = _handle  # noqa: N815

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    proxy = MultiCloudVendingProxy(
        url=f"http://127.0.0.1:{server.server_port}",
        target=target,
        default_resolver=default_resolver,
    )
    proxy_holder.append(proxy)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield proxy
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=10)


@dataclass
class MultiCloudStack:
    """Running multi-cloud Docker stack: fake-gcs + gcs_bearer_proxy + Azurite + optional Silo + Iceberg REST."""

    catalog_proxy: MultiCloudVendingProxy
    fake_gcs: FakeGcsService
    gcs_proxy: GcsBearerProxy
    gcs_valid_tokens: set[str]
    gcs_default_token: str
    azurite: AzuriteService
    silo: SiloStsService | None

    def poisoned_cloud_envs(self) -> dict[str, str]:
        """Return Sail server env vars pointing at real GCS proxy & Azurite with poisoned ambient credentials."""
        return {
            "GOOGLE_BASE_URL": self.gcs_proxy.endpoint,
            "GOOGLE_SERVICE_ACCOUNT_KEY": "/nonexistent/poison-sa.json",
            "GOOGLE_SKIP_SIGNATURE": "true",
            "AZURE_STORAGE_ENDPOINT": self.azurite.host_endpoint,
            "AZURE_ALLOW_HTTP": "true",
            "AZURE_STORAGE_ACCOUNT_KEY": "cG9pc29uLWtleQ==",
            "AZURE_STORAGE_ACCESS_KEY": "cG9pc29uLWtleQ==",
            "AZURE_STORAGE_SAS_TOKEN": "sv=poison&sig=poison",
            "AZURE_SKIP_SIGNATURE": "true",
        }


@contextlib.contextmanager
def multicloud_iceberg_stack(
    *,
    gcs_buckets: Iterable[str] = ("gcsbkt", "gcslower"),
    azure_containers: Iterable[str] = ("azcont", "wasbcont", "azlower"),
    gcs_default_token: str = "real-gcs-vended-bearer-token",  # noqa: S107
    with_silo: bool = False,
    silo_bucket: str = "icebergdata",
) -> Iterator[MultiCloudStack]:
    """Start real Docker multi-cloud storage + ``apache/iceberg-rest-fixture:1.10.1`` + vending proxy."""
    pull_image(ICEBERG_REST_IMAGE)
    valid_tokens: set[str] = {gcs_default_token}

    network = Network()
    network.create()
    try:
        with contextlib.ExitStack() as stack:
            silo: SiloStsService | None = None
            if with_silo:
                silo = stack.enter_context(silo_sts_service(network, bucket=silo_bucket))

            fake_gcs = stack.enter_context(fake_gcs_service(network, buckets=gcs_buckets))
            gcs_proxy = stack.enter_context(gcs_bearer_proxy(fake_gcs.host_endpoint, valid_tokens=lambda: valid_tokens))
            azurite = stack.enter_context(azurite_service(network, containers=azure_containers))

            assert fake_gcs.internal_endpoint is not None
            assert azurite.internal_endpoint is not None

            warehouse = f"s3://{silo_bucket}/wh" if silo is not None else "gs://gcsbkt/wh"
            rest_container = (
                DockerContainer(ICEBERG_REST_IMAGE)
                .with_exposed_ports(8181)
                .with_env("CATALOG_CATALOG__IMPL", "org.apache.iceberg.jdbc.JdbcCatalog")
                .with_env("CATALOG_URI", "jdbc:sqlite:file:/tmp/iceberg_rest_mode=memory")
                .with_env("CATALOG_WAREHOUSE", warehouse)
                .with_env("CATALOG_IO__IMPL", "org.apache.iceberg.io.ResolvingFileIO")
                .with_env("CATALOG_GCS_SERVICE_HOST", fake_gcs.internal_endpoint)
                .with_env("CATALOG_GCS_NO__AUTH", "true")
                .with_env("CATALOG_GCS_PROJECT__ID", "test-project")
                .with_env(
                    "CATALOG_ADLS_CONNECTION__STRING_DEVSTOREACCOUNT1_DFS_CORE_WINDOWS_NET",
                    azurite.internal_endpoint,
                )
                .with_env(
                    "CATALOG_ADLS_CONNECTION__STRING_DEVSTOREACCOUNT1_BLOB_CORE_WINDOWS_NET",
                    azurite.internal_endpoint,
                )
                .with_env("CATALOG_ADLS_AUTH_SHARED__KEY_ACCOUNT_NAME", AZURITE_ACCOUNT)
                .with_env("CATALOG_ADLS_AUTH_SHARED__KEY_ACCOUNT_KEY", AZURITE_KEY)
                .with_network(network)
                .with_network_aliases("iceberg-rest-mc")
                .waiting_for(
                    LogMessageWaitStrategy("INFO org.eclipse.jetty.server.Server - Started ").with_startup_timeout(120)
                )
            )
            if silo is not None:
                rest_container = (
                    rest_container.with_env("AWS_ACCESS_KEY_ID", SILO_ADMIN_USER)
                    .with_env("AWS_SECRET_ACCESS_KEY", SILO_ADMIN_PASSWORD)
                    .with_env("AWS_REGION", SILO_REGION)
                    .with_env("CATALOG_S3_ENDPOINT", SILO_INTERNAL_ENDPOINT)
                    .with_env("CATALOG_S3_PATH__STYLE__ACCESS", "true")
                )

            stack.enter_context(rest_container)
            rest_endpoint = f"http://{published_host(rest_container)}:{rest_container.get_exposed_port(8181)}"

            def _default_resolver(_ns: str, _tbl: str, location: str) -> list[dict[str, Any]] | None:
                exp = str(_future_ms())
                if location.startswith(("gs://", "gcs://")):
                    return [
                        {
                            "prefix": location,
                            "config": {
                                "gcs.oauth2.token": gcs_default_token,
                                "gcs.oauth2.token-expires-at": exp,
                            },
                        }
                    ]
                if location.startswith(("abfs://", "abfss://", "wasb://", "wasbs://")):
                    cont = _azure_container_from_location(location)
                    sas = azurite.generate_container_sas(cont, leading_question=True)
                    return [
                        {
                            "prefix": location,
                            "config": {
                                f"adls.sas-token.{AZURITE_ACCOUNT}.dfs.core.windows.net": sas,
                                f"adls.sas-token-expires-at-ms.{AZURITE_ACCOUNT}.dfs.core.windows.net": exp,
                                f"adls.sas-token.{AZURITE_ACCOUNT}.blob.core.windows.net": sas,
                                f"adls.sas-token-expires-at-ms.{AZURITE_ACCOUNT}.blob.core.windows.net": exp,
                            },
                        }
                    ]
                if silo is not None and location.startswith(("s3://", "s3a://", "s3n://")):
                    bucket, key_prefix = _s3_bucket_and_prefix(location)
                    sts = assume_silo_role(silo.host_endpoint, bucket, prefix=key_prefix)
                    return [
                        {
                            "prefix": location,
                            "config": {
                                "s3.access-key-id": sts["access_key_id"],
                                "s3.secret-access-key": sts["secret_access_key"],
                                "s3.session-token": sts["session_token"],
                                "s3.session-token-expires-at-ms": str(sts["expiration_ms"]),
                                "s3.endpoint": silo.host_endpoint,
                                "client.region": SILO_REGION,
                                "s3.path-style-access": "true",
                            },
                        }
                    ]
                return None

            proxy = stack.enter_context(_multicloud_vending_proxy(rest_endpoint, _default_resolver))
            yield MultiCloudStack(
                catalog_proxy=proxy,
                fake_gcs=fake_gcs,
                gcs_proxy=gcs_proxy,
                gcs_valid_tokens=valid_tokens,
                gcs_default_token=gcs_default_token,
                azurite=azurite,
                silo=silo,
            )
    finally:
        network.remove()
