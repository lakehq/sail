# SPDX-License-Identifier: Apache-2.0

"""Shared Unity Catalog container fixtures."""

from __future__ import annotations

import threading
import time
from typing import TYPE_CHECKING

import pytest
import requests
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

import docker
from pysail.testing._dev.containers.unity_defaults import (
    DEFAULT_CATALOG,
    UNITY_CATALOG_SERVERS,
    UnityCatalogServer,
)
from pysail.testing.resources import resource

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path


# Socket timeout for non-streaming Docker API calls (for example, checking the local image cache).
_DOCKER_CLIENT_TIMEOUT_SECONDS = 30
# Wall-clock budgets for pulling an image. `docker-py`'s pull API passes `timeout=None` to
# `requests`, and slow registry progress streams would reset a per-read socket timeout anyway,
# so each attempt is bounded by a wall-clock deadline and retried within the overall budget.
_IMAGE_PULL_ATTEMPT_TIMEOUT_SECONDS = 60.0
_IMAGE_PULL_TOTAL_TIMEOUT_SECONDS = 180.0
_IMAGE_PULL_MAX_ATTEMPTS = 3
_IMAGE_PULL_BACKOFF_SECONDS = 2.0


def _has_local_image(image: str) -> bool:
    client = docker.from_env(timeout=_DOCKER_CLIENT_TIMEOUT_SECONDS)
    try:
        client.images.get(image)
    except docker.errors.ImageNotFound:
        return False
    else:
        return True
    finally:
        client.close()


def _pull_image_once(image: str, timeout: float) -> None:
    """Run one image pull attempt bounded by a wall-clock timeout."""
    cancelled = threading.Event()
    errors: list[Exception] = []

    def _run() -> None:
        client = docker.from_env(timeout=_DOCKER_CLIENT_TIMEOUT_SECONDS)
        try:
            stream = client.api.pull(image, stream=True, decode=True)
            try:
                for event in stream:
                    if cancelled.is_set():
                        return
                    if isinstance(event, dict) and "error" in event:
                        error_detail = event.get("errorDetail")
                        message = (
                            error_detail.get("message")
                            if isinstance(error_detail, dict) and error_detail.get("message")
                            else str(event["error"])
                        )
                        errors.append(docker.errors.APIError(message))
                        return
            finally:
                stream.close()
            if not cancelled.is_set():
                client.images.get(image)
        except Exception as exc:  # noqa: BLE001
            if not cancelled.is_set():
                errors.append(exc)
        finally:
            client.close()

    thread = threading.Thread(target=_run, name=f"docker-pull-{image}", daemon=True)
    thread.start()
    thread.join(timeout=timeout)
    if thread.is_alive():
        cancelled.set()
        msg = f"timed out pulling Docker image {image!r} after {timeout:.0f}s"
        raise TimeoutError(msg)
    if errors:
        raise errors[0]


def pull_image(
    image: str,
    *,
    attempt_timeout: float = _IMAGE_PULL_ATTEMPT_TIMEOUT_SECONDS,
    total_timeout: float = _IMAGE_PULL_TOTAL_TIMEOUT_SECONDS,
    max_attempts: int = _IMAGE_PULL_MAX_ATTEMPTS,
) -> None:
    """Ensure ``image`` is available locally, pulling with wall-clock deadlines and retries."""
    if _has_local_image(image):
        return

    deadline = time.monotonic() + total_timeout
    last_error: Exception | None = None
    for attempt in range(max_attempts):
        if attempt > 0:
            if _has_local_image(image):
                return
            backoff = _IMAGE_PULL_BACKOFF_SECONDS * (2 ** (attempt - 1))
            remaining_before_sleep = deadline - time.monotonic()
            if remaining_before_sleep <= 0:
                break
            time.sleep(min(backoff, remaining_before_sleep))
            if _has_local_image(image):
                return

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        try:
            _pull_image_once(image, min(attempt_timeout, remaining))
        except (docker.errors.DockerException, requests.RequestException, TimeoutError) as exc:
            last_error = exc
        else:
            return

    if _has_local_image(image):
        return
    msg = f"failed to pull Docker image {image!r} after {max_attempts} attempts within {total_timeout:.0f}s"
    if last_error is not None:
        raise RuntimeError(msg) from last_error
    raise RuntimeError(msg)


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        if "unity_container" in getattr(item, "fixturenames", ()) and item.get_closest_marker("timeout") is None:
            # The pytest timeout includes pulling the image, creating the container and waiting for Unity.
            item.add_marker(pytest.mark.timeout(300))


@pytest.fixture(scope="session", params=UNITY_CATALOG_SERVERS, ids=lambda server: server.id)
def unity_server(request: pytest.FixtureRequest) -> UnityCatalogServer:
    """Return the Unity Catalog server image, so that every test runs against each image."""
    return request.param


@pytest.fixture(scope="session")
def unity_storage_root(tmp_path_factory: pytest.TempPathFactory, unity_server: UnityCatalogServer) -> Path:
    """Return the host path mounted for managed Unity Catalog table storage."""
    return tmp_path_factory.mktemp(f"unity_storage_root_{unity_server.id}")


@pytest.fixture(scope="session")
@resource(name="unity", weight=10)
def unity_container(
    tmp_path_factory: pytest.TempPathFactory,
    unity_server: UnityCatalogServer,
    unity_storage_root: Path,
) -> Generator[DockerContainer, None, None]:
    """Start a Unity Catalog container with its embedded H2 backend."""
    tmp_dir = tmp_path_factory.mktemp(f"unity_{unity_server.id}")
    server_config = "server.env=dev\nserver.authorization=disable\nserver.managed-table.enabled=true\n"
    server_path = tmp_dir / "server.properties"
    server_path.write_text(server_config)

    container = (
        DockerContainer(unity_server.image)
        .with_exposed_ports(8080)
        .with_volume_mapping(str(server_path), "/home/unitycatalog/etc/conf/server.properties", "ro")
        .with_volume_mapping(str(unity_storage_root), str(unity_storage_root), "rw")
        .waiting_for(
            LogMessageWaitStrategy(
                "###################################################################"
            ).with_startup_timeout(120)
        )
    )
    # A pull that hangs fails here, before the timeout of the test. The failure is the
    # failure of every test of the server, and the server is not started again for them.
    pull_image(unity_server.image)
    with container:
        yield container


@pytest.fixture(scope="session")
def unity_rest_url(unity_container: DockerContainer) -> str:
    """Return the host-accessible Unity Catalog REST API URL."""
    host = unity_container.get_container_host_ip()
    port = unity_container.get_exposed_port(8080)
    return f"http://{host}:{port}/api/2.1/unity-catalog"


@pytest.fixture(scope="session")
def unity_catalog_initialized(unity_rest_url: str, unity_storage_root: Path) -> None:
    """Create the test catalog in Unity Catalog via its REST API."""
    url = f"{unity_rest_url}/catalogs"
    payload = {
        "name": DEFAULT_CATALOG,
        "comment": "Main catalog for testing",
        "storage_root": str(unity_storage_root),
    }
    max_retries = 10
    for attempt in range(max_retries):
        try:
            response = requests.post(url, json=payload, timeout=10)
            if response.status_code in (200, 201, 409):
                return
            response.raise_for_status()
        except Exception:
            if attempt == max_retries - 1:
                raise
            time.sleep(2)
        else:
            return
