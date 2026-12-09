# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S105, S608

"""Real-Docker multi-cloud Unity Catalog vended-credential tests (GCS & Azure).

Tests Sail end-to-end against real OSS Unity Catalog (`uc-0.7.0`), real `fake-gcs-server`
fronted by `gcs_bearer_proxy` (enforcing `Authorization: Bearer`), and real Azurite
(natively validating genuine HMAC-SHA256 Azure Blob Service SAS tokens):
- GCS `gs://` + `gcs://` alias + real Bearer-authenticated write & read + GCS case isolation
- Azure `abfss://` -> `abfs://`, `wasbs://` -> `wasb://` + genuine SAS write & read + Azure case isolation.
"""

from __future__ import annotations

import json
import uuid
from typing import TYPE_CHECKING, Any

import pytest
import requests
from pyspark.sql import Row
from testcontainers.core.container import DockerContainer
from testcontainers.core.wait_strategies import LogMessageWaitStrategy

from pysail.testing._dev.containers.cloud_storage import (
    AZURITE_ACCOUNT,
    azurite_service,
    fake_gcs_service,
    gcs_bearer_proxy,
)
from pysail.testing._dev.containers.unity import pull_image
from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity.vended._delta_seed import (
    SCHEMA_ID_VAL,
    build_delta_v0_files,
    create_unity_catalog,
    create_unity_schema,
    finalize_unity_managed_delta_table,
    future_ms,
    parse_bucket_prefix,
    rewrite_table_location,
    stage_unity_table,
    upload_files,
)
from pysail.tests._dev.spark.catalog.unity.vended.conftest import (
    _wait_for,
    unity_rbac_proxy,
    unity_vended_server,
)

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

pytestmark = pytest.mark.timeout(600)

_UNITY_IMAGE = "unitycatalog/unitycatalog:v0.7.0"
_GCS_VALID_TOKEN = "real-docker-uc-gcs-bearer-token"


@pytest.fixture(scope="module", autouse=True)
def spark_doctest() -> None:
    """Skip default `spark` / `sail_mode` autouse parametrization; tests manage isolated servers directly."""


@pytest.fixture(scope="module")
def multicloud_unity_url(tmp_path_factory: pytest.TempPathFactory) -> Generator[str, None, None]:
    """Start a real `uc-0.7.0` container for multi-cloud managed Delta tables (GCS & Azure)."""
    tmp_dir: Path = tmp_path_factory.mktemp("unity_multicloud")
    storage_root = tmp_dir / "root"
    storage_root.mkdir(parents=True, exist_ok=True)
    properties = tmp_dir / "server.properties"
    properties.write_text("server.env=dev\nserver.authorization=disable\nserver.managed-table.enabled=true\n")
    pull_image(_UNITY_IMAGE)
    container = (
        DockerContainer(_UNITY_IMAGE)
        .with_exposed_ports(8080)
        .with_volume_mapping(str(properties), "/home/unitycatalog/etc/conf/server.properties", "ro")
        .with_volume_mapping(str(storage_root), str(storage_root), "rw")
        .waiting_for(
            LogMessageWaitStrategy(
                "###################################################################"
            ).with_startup_timeout(120)
        )
    )
    with container:
        url = f"http://{container.get_container_host_ip()}:{container.get_exposed_port(8080)}/api/2.1/unity-catalog"
        _wait_for(f"{url}/catalogs")
        for path, payload in (
            ("catalogs", {"name": DEFAULT_CATALOG, "storage_root": str(storage_root)}),
            ("schemas", {"name": "default", "catalog_name": DEFAULT_CATALOG}),
        ):
            requests.post(f"{url}/{path}", json=payload, timeout=30).raise_for_status()
        yield url


def test_unity_vended_gcs_schemes_and_case_isolation(multicloud_unity_url: str):
    """Verify GCS against real uc-0.7.0 + real fake-gcs-server + gcs_bearer_proxy:
    - `gs://` read & write with vended `gcs.oauth-token` (zero ambient GCP creds)
    - `gcs://` alias (registered canonically as `gs://` in uc-0.7.0, scheme rewritten in thin proxy)
    - GCS bucket-case isolation (`gs://GcsLower/...` fails closed on `gs://gcslower/...`;
      invalid uppercase decoy ignored when paired with valid lowercase credential).
    """
    suffix = uuid.uuid4().hex[:6]
    cat_main = f"gcs_main_{suffix}"
    cat_lower = f"gcs_lower_{suffix}"
    db = f"gcs_{suffix}"
    create_unity_catalog(multicloud_unity_url, cat_main, "gs://uc-gcs-bucket/root")
    create_unity_catalog(multicloud_unity_url, cat_lower, "gs://gcslower/root")
    create_unity_schema(multicloud_unity_url, db, catalog=cat_main)
    create_unity_schema(multicloud_unity_url, db, catalog=cat_lower)

    with (
        fake_gcs_service(buckets=("uc-gcs-bucket", "gcslower")) as gcs,
        gcs_bearer_proxy(gcs.host_endpoint, valid_tokens={_GCS_VALID_TOKEN}) as gcs_proxy,
    ):

        def _seed_gcs(uc_catalog: str, tname: str, rows: dict[str, list[Any]]) -> str:
            tid, stg_loc = stage_unity_table(multicloud_unity_url, db, tname, catalog=uc_catalog)
            bucket, rel_prefix = parse_bucket_prefix(stg_loc)
            files = build_delta_v0_files(catalog_managed=False, initial_rows=rows, data_schema=SCHEMA_ID_VAL)
            upload_files(lambda k, b: gcs.put_object(bucket, k, b), rel_prefix, files)
            finalize_unity_managed_delta_table(multicloud_unity_url, db, tname, tid, stg_loc, catalog=uc_catalog)
            return stg_loc.rstrip("/")

        loc_gs = _seed_gcs(cat_main, "t_gs", {"id": [10], "val": ["gs"]})
        loc_gcs = _seed_gcs(cat_main, "t_gcs", {"id": [12], "val": ["gcs"]})
        loc_case_fail = _seed_gcs(cat_lower, "t_case_fail", {"id": [13], "val": ["fail"]})
        loc_case_ok = _seed_gcs(cat_lower, "t_case_ok", {"id": [14], "val": ["ok"]})
        gcs.put_object("uc-gcs-bucket", f"{db}/unvended.json", b'{"id": 1}\n')

        def _table_tx(path: str, data: dict[str, Any]) -> dict[str, Any]:
            if path.endswith((".t_gcs", "/t_gcs")):
                return rewrite_table_location(data, loc_gcs.replace("gs://", "gcs://", 1))
            return data

        def _cred_tx(path: str, op: str, status: int, body: bytes) -> tuple[int, bytes]:
            effective_op = op or "READ"
            if "/t_gs/" in path:
                creds = [
                    {
                        "prefix": loc_gs,
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"gcs.oauth-token": _GCS_VALID_TOKEN},
                    }
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            if "/t_gcs/" in path:
                creds = [
                    {
                        "prefix": loc_gcs,
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"gcs.oauth-token": _GCS_VALID_TOKEN},
                    }
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            if "/t_case_fail/" in path:
                # Valid GCS bearer token scoped to mismatched uppercase bucket name -> MUST fail closed!
                creds = [
                    {
                        "prefix": loc_case_fail.replace("gs://gcslower/", "gs://GcsLower/", 1),
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"gcs.oauth-token": _GCS_VALID_TOKEN},
                    }
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            if "/t_case_ok/" in path:
                creds = [
                    {
                        "prefix": loc_case_ok.replace("gs://gcslower/", "gs://GcsLower/", 1),
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"gcs.oauth-token": "INVALID-UPPER-GCS-DECOY"},
                    },
                    {
                        "prefix": loc_case_ok,
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"gcs.oauth-token": _GCS_VALID_TOKEN},
                    },
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            return status, body

        with (
            unity_rbac_proxy(
                multicloud_unity_url,
                table_response_transform=_table_tx,
                credentials_response_transform=_cred_tx,
            ) as proxy,
            unity_vended_server(
                proxy.unity_url,
                mode="local",
                extra_catalogs=[
                    f'{{name="gcs_main", type="unity", uri="{proxy.unity_url}", '
                    f'default_catalog="{cat_main}", vended_credentials=true}}',
                    f'{{name="gcs_lower", type="unity", uri="{proxy.unity_url}", '
                    f'default_catalog="{cat_lower}", vended_credentials=true}}',
                ],
                extra_envs={"GOOGLE_BASE_URL": gcs_proxy.endpoint},
            ) as remote_gcs,
            spark_session_factory(remote_gcs) as sessions,
        ):
            session = sessions.create()

            # Negative control: zero ambient GCS credentials cannot read an unvended object.
            with pytest.raises(Exception):  # noqa: B017, PT011
                session.read.json(f"gs://uc-gcs-bucket/{db}/unvended.json").collect()

            # 1. Canonical gs:// read + write persisted into real fake-gcs-server via Bearer token.
            gcs_proxy.clear()
            assert session.sql(f"SELECT id, val FROM gcs_main.{db}.t_gs").collect() == [Row(id=10, val="gs")]
            session.sql(f"INSERT INTO gcs_main.{db}.t_gs VALUES (11, 'gs_written')")
            assert session.sql(f"SELECT id, val FROM gcs_main.{db}.t_gs ORDER BY id").collect() == [
                Row(id=10, val="gs"),
                Row(id=11, val="gs_written"),
            ]
            recs = gcs_proxy.records()
            assert any(method == "GET" and tok == _GCS_VALID_TOKEN and status == 200 for method, _, tok, status in recs)
            assert any(method == "PUT" and tok == _GCS_VALID_TOKEN and status == 200 for method, _, tok, status in recs)

            # 2. gcs:// alias location matches canonical gs:// credential prefix.
            assert session.sql(f"SELECT id, val FROM gcs_main.{db}.t_gcs").collect() == [Row(id=12, val="gcs")]

            # 3. GCS bucket-case isolation: uppercase prefix fails closed; lowercase wins over uppercase decoy.
            with pytest.raises(Exception, match=r"(?i)does not cover|401|unauthorized|credential|metadata|missing"):
                session.sql(f"SELECT * FROM gcs_lower.{db}.t_case_fail").collect()
            assert session.sql(f"SELECT id, val FROM gcs_lower.{db}.t_case_ok").collect() == [Row(id=14, val="ok")]


def test_unity_vended_azure_schemes_and_case_isolation(multicloud_unity_url: str):
    """Verify Azure against real uc-0.7.0 + real Azurite with genuine HMAC-SHA256 SAS tokens:
    - `abfss://` table location matching `abfs://` credential prefix (read & write, zero ambient creds)
    - `wasbs://` alias (registered canonically as `abfss://` in uc-0.7.0, scheme rewritten in thin proxy)
      matching `wasb://` credential prefix with leading `?` SAS token
    - Azure container-case isolation (`abfs://AzLower@...` fails closed on `abfss://azlower@...`;
      invalid uppercase decoy ignored when paired with valid lowercase SAS token).
    """
    suffix = uuid.uuid4().hex[:6]
    cat_main = f"az_main_{suffix}"
    cat_wasb = f"az_wasb_{suffix}"
    cat_lower = f"az_lower_{suffix}"
    db = f"az_{suffix}"
    dfs_host = f"{AZURITE_ACCOUNT}.dfs.core.windows.net"
    blob_host = f"{AZURITE_ACCOUNT}.blob.core.windows.net"

    create_unity_catalog(multicloud_unity_url, cat_main, f"abfss://azcont@{dfs_host}/root")
    create_unity_catalog(multicloud_unity_url, cat_wasb, f"abfss://wasbcont@{dfs_host}/root")
    create_unity_catalog(multicloud_unity_url, cat_lower, f"abfss://azlower@{dfs_host}/root")
    for uc_cat in (cat_main, cat_wasb, cat_lower):
        create_unity_schema(multicloud_unity_url, db, catalog=uc_cat)

    with azurite_service(containers=("azcont", "wasbcont", "azlower")) as azurite:
        azcont_sas = azurite.generate_container_sas("azcont", permissions="racwdl")
        wasbcont_sas = azurite.generate_container_sas("wasbcont", permissions="rl", leading_question=True)
        azlower_sas = azurite.generate_container_sas("azlower", permissions="rl")

        def _seed_azure(uc_catalog: str, tname: str, rows: dict[str, list[Any]]) -> str:
            tid, stg_loc = stage_unity_table(multicloud_unity_url, db, tname, catalog=uc_catalog)
            container, rel_prefix = parse_bucket_prefix(stg_loc)
            files = build_delta_v0_files(catalog_managed=False, initial_rows=rows, data_schema=SCHEMA_ID_VAL)
            upload_files(lambda k, b: azurite.put_blob(container, k, b), rel_prefix, files)
            finalize_unity_managed_delta_table(multicloud_unity_url, db, tname, tid, stg_loc, catalog=uc_catalog)
            return stg_loc.rstrip("/")

        loc_abfss = _seed_azure(cat_main, "t_abfss", {"id": [20], "val": ["abfss"]})
        loc_az_alias_canonical = _seed_azure(cat_main, "t_az_alias", {"id": [25], "val": ["az_scheme"]})
        loc_az_alias = loc_az_alias_canonical.replace("abfss://", "az://", 1)
        loc_wasbs_canonical = _seed_azure(cat_wasb, "t_wasbs", {"id": [22], "val": ["wasbs"]})
        loc_wasbs_alias = loc_wasbs_canonical.replace(
            f"abfss://wasbcont@{dfs_host}/", f"wasbs://wasbcont@{blob_host}/", 1
        )
        loc_case_fail = _seed_azure(cat_lower, "t_case_fail", {"id": [23], "val": ["fail"]})
        loc_case_ok = _seed_azure(cat_lower, "t_case_ok", {"id": [24], "val": ["ok"]})
        azurite.put_blob("azcont", f"{db}/unvended.json", b'{"id": 1}\n')

        def _table_tx(path: str, data: dict[str, Any]) -> dict[str, Any]:
            if path.endswith((".t_az_alias", "/t_az_alias")):
                return rewrite_table_location(data, loc_az_alias)
            if path.endswith((".t_wasbs", "/t_wasbs")):
                return rewrite_table_location(data, loc_wasbs_alias)
            return data

        def _cred_tx(path: str, op: str, status: int, body: bytes) -> tuple[int, bytes]:
            effective_op = op or "READ"
            if "/t_abfss/" in path:
                creds = [
                    {
                        "prefix": loc_abfss.replace("abfss://", "abfs://", 1),
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"azure.sas-token": azcont_sas},
                    }
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            if "/t_az_alias/" in path:
                creds = [
                    {
                        "prefix": loc_az_alias_canonical,
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"azure.sas-token": azcont_sas},
                    }
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            if "/t_wasbs/" in path:
                creds = [
                    {
                        "prefix": loc_wasbs_alias.replace("wasbs://", "wasb://", 1),
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"azure.sas-token": wasbcont_sas},
                    }
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            if "/t_case_fail/" in path:
                # Genuine Azurite SAS scoped to mismatched uppercase container -> MUST fail closed!
                creds = [
                    {
                        "prefix": loc_case_fail.replace("abfss://azlower@", "abfs://AzLower@", 1),
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"azure.sas-token": azlower_sas},
                    }
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            if "/t_case_ok/" in path:
                creds = [
                    {
                        "prefix": loc_case_ok.replace("abfss://azlower@", "abfs://AzLower@", 1),
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {
                            "azure.sas-token": "sv=2021-08-06&sr=c&sp=rl&se=2099-01-01T00:00:00Z&sig=INVALID%3D"
                        },
                    },
                    {
                        "prefix": loc_case_ok.replace("abfss://", "abfs://", 1),
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"azure.sas-token": azlower_sas},
                    },
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            return status, body

        with (
            unity_rbac_proxy(
                multicloud_unity_url,
                table_response_transform=_table_tx,
                credentials_response_transform=_cred_tx,
            ) as proxy,
            unity_vended_server(
                proxy.unity_url,
                mode="local",
                extra_catalogs=[
                    f'{{name="az_main", type="unity", uri="{proxy.unity_url}", '
                    f'default_catalog="{cat_main}", vended_credentials=true}}',
                    f'{{name="az_wasb", type="unity", uri="{proxy.unity_url}", '
                    f'default_catalog="{cat_wasb}", vended_credentials=true}}',
                    f'{{name="az_lower", type="unity", uri="{proxy.unity_url}", '
                    f'default_catalog="{cat_lower}", vended_credentials=true}}',
                ],
                extra_envs={
                    "AZURE_STORAGE_ENDPOINT": azurite.host_endpoint,
                    "AZURE_ALLOW_HTTP": "true",
                },
            ) as remote_az,
            spark_session_factory(remote_az) as sessions,
        ):
            session = sessions.create()

            # Negative control: zero ambient Azure credentials cannot read an unvended blob.
            with pytest.raises(Exception):  # noqa: B017, PT011
                session.read.json(f"abfss://azcont@{dfs_host}/{db}/unvended.json").collect()

            # 1. abfss:// table location matches abfs:// prefix; genuine HMAC-SHA256 SAS read & write!
            assert session.sql(f"SELECT id, val FROM az_main.{db}.t_abfss").collect() == [Row(id=20, val="abfss")]
            session.sql(f"INSERT INTO az_main.{db}.t_abfss VALUES (21, 'az_written')")
            assert session.sql(f"SELECT id, val FROM az_main.{db}.t_abfss ORDER BY id").collect() == [
                Row(id=20, val="abfss"),
                Row(id=21, val="az_written"),
            ]

            # 2. az:// and wasbs:// aliases match abfss:// and wasb:// vended SAS credentials!
            assert session.sql(f"SELECT id, val FROM az_main.{db}.t_az_alias").collect() == [
                Row(id=25, val="az_scheme")
            ]
            assert session.sql(f"SELECT id, val FROM az_wasb.{db}.t_wasbs").collect() == [Row(id=22, val="wasbs")]

            # 3. Azure container-case isolation: uppercase prefix fails closed; lowercase wins over decoy.
            with pytest.raises(Exception, match=r"(?i)does not cover|403|401|forbidden|credential|missing|auth"):
                session.sql(f"SELECT * FROM az_lower.{db}.t_case_fail").collect()
            assert session.sql(f"SELECT id, val FROM az_lower.{db}.t_case_ok").collect() == [Row(id=24, val="ok")]


def test_unity_vended_path_style_https_gcs_azure_cross_scheme_and_onelake_hosts(multicloud_unity_url: str):
    """Verify path-style HTTPS cloud URLs, cross-scheme logical_cloud_cover_depth specificity,
    BucketPrefixObjectStore multi-commit list_with_offset, and 4/5-label OneLake HTTPS normalization."""
    suffix = uuid.uuid4().hex[:6]
    cat_gcs = f"gcs_https_{suffix}"
    cat_az = f"az_https_{suffix}"
    db = f"https_{suffix}"
    dfs_host = f"{AZURITE_ACCOUNT}.dfs.core.windows.net"
    blob_host = f"{AZURITE_ACCOUNT}.blob.core.windows.net"

    create_unity_catalog(multicloud_unity_url, cat_gcs, "gs://uc-gcs-bucket/root")
    create_unity_catalog(multicloud_unity_url, cat_az, f"abfss://azcont@{dfs_host}/root")
    create_unity_schema(multicloud_unity_url, db, catalog=cat_gcs)
    create_unity_schema(multicloud_unity_url, db, catalog=cat_az)

    with (
        fake_gcs_service(buckets=("uc-gcs-bucket",)) as gcs,
        gcs_bearer_proxy(gcs.host_endpoint, valid_tokens={_GCS_VALID_TOKEN}) as gcs_proxy,
        azurite_service(containers=("azcont", "wsguid")) as azurite,
    ):
        azcont_sas = azurite.generate_container_sas("azcont", permissions="racwdl")
        wsguid_sas = azurite.generate_container_sas("wsguid", permissions="racwdl")

        # 1. Seed path-style HTTPS GCS table (`https://storage.googleapis.com/uc-gcs-bucket/...`).
        tid_gcs, stg_gcs = stage_unity_table(multicloud_unity_url, db, "t_gcs_https", catalog=cat_gcs)
        bkt_gcs, rel_gcs = parse_bucket_prefix(stg_gcs)
        upload_files(
            lambda k, b: gcs.put_object(bkt_gcs, k, b),
            rel_gcs,
            build_delta_v0_files(
                catalog_managed=False, initial_rows={"id": [1], "val": ["g0"]}, data_schema=SCHEMA_ID_VAL
            ),
        )
        finalize_unity_managed_delta_table(multicloud_unity_url, db, "t_gcs_https", tid_gcs, stg_gcs, catalog=cat_gcs)
        loc_gcs_https = f"https://storage.googleapis.com/{bkt_gcs}/{rel_gcs.strip('/')}"

        # 2. Seed path-style HTTPS Azure Blob table (`https://<acct>.blob.core.windows.net/azcont/...`).
        tid_az, stg_az = stage_unity_table(multicloud_unity_url, db, "t_az_https", catalog=cat_az)
        cont_az, rel_az = parse_bucket_prefix(stg_az)
        upload_files(
            lambda k, b: azurite.put_blob(cont_az, k, b),
            rel_az,
            build_delta_v0_files(
                catalog_managed=False, initial_rows={"id": [10], "val": ["a0"]}, data_schema=SCHEMA_ID_VAL
            ),
        )
        finalize_unity_managed_delta_table(multicloud_unity_url, db, "t_az_https", tid_az, stg_az, catalog=cat_az)
        loc_az_https = f"https://{blob_host}/{cont_az}/{rel_az.strip('/')}"

        # 3. Seed 4-label (`onelake.fabric.microsoft.com`) and 5-label (`<acct>.onelake.fabric.microsoft.com`) tables.
        rel_ol4 = f"lh4_{suffix}.Lakehouse/Tables/t_ol4"
        upload_files(
            lambda k, b: azurite.put_blob("wsguid", k, b),
            rel_ol4,
            build_delta_v0_files(
                catalog_managed=False, initial_rows={"id": [40], "val": ["ol4"]}, data_schema=SCHEMA_ID_VAL
            ),
        )
        tid_ol4, stg_ol4 = stage_unity_table(multicloud_unity_url, db, "t_ol4", catalog=cat_az)
        finalize_unity_managed_delta_table(multicloud_unity_url, db, "t_ol4", tid_ol4, stg_ol4, catalog=cat_az)
        loc_ol4_https = f"https://onelake.fabric.microsoft.com/wsguid/{rel_ol4}"

        rel_ol5 = f"lh5_{suffix}.Lakehouse/Tables/t_ol5"
        upload_files(
            lambda k, b: azurite.put_blob("wsguid", k, b),
            rel_ol5,
            build_delta_v0_files(
                catalog_managed=False, initial_rows={"id": [50], "val": ["ol5"]}, data_schema=SCHEMA_ID_VAL
            ),
        )
        tid_ol5, stg_ol5 = stage_unity_table(multicloud_unity_url, db, "t_ol5", catalog=cat_az)
        finalize_unity_managed_delta_table(multicloud_unity_url, db, "t_ol5", tid_ol5, stg_ol5, catalog=cat_az)
        loc_ol5_https = f"https://{AZURITE_ACCOUNT}.onelake.fabric.microsoft.com/wsguid/{rel_ol5}"

        def _table_tx(path: str, data: dict[str, Any]) -> dict[str, Any]:
            if path.endswith((".t_gcs_https", "/t_gcs_https")):
                return rewrite_table_location(data, loc_gcs_https)
            if path.endswith((".t_az_https", "/t_az_https")):
                return rewrite_table_location(data, loc_az_https)
            if path.endswith((".t_ol4", "/t_ol4")):
                return rewrite_table_location(data, loc_ol4_https)
            if path.endswith((".t_ol5", "/t_ol5")):
                return rewrite_table_location(data, loc_ol5_https)
            return data

        def _cred_tx(path: str, op: str, status: int, body: bytes) -> tuple[int, bytes]:
            effective_op = op or "READ"
            if "/t_gcs_https/" in path:
                # Shallower HTTPS bucket-root decoy must lose to deeper `gs://` prefix via logical_cloud_cover_depth.
                creds = [
                    {
                        "prefix": f"https://storage.googleapis.com/{bkt_gcs}",
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"gcs.oauth-token": "INVALID-SHALLOW-DECOY"},
                    },
                    {
                        "prefix": f"gs://{bkt_gcs}/root",
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"gcs.oauth-token": _GCS_VALID_TOKEN},
                    },
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            if "/t_az_https/" in path:
                # Cross-scheme `abfss://azcont@ACCT.dfs.../root` covers `https://acct.blob.../azcont/root/...`
                # and beats shallower `https://acct.blob.../azcont` decoy.
                creds = [
                    {
                        "prefix": f"https://{blob_host}/{cont_az}",
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {
                            "azure.sas-token": "sv=2021-08-06&sr=c&sp=rl&se=2099-01-01T00:00:00Z&sig=INVALID%3D"
                        },
                    },
                    {
                        "prefix": f"abfss://{cont_az}@{AZURITE_ACCOUNT.upper()}.dfs.core.windows.net/root",
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"azure.sas-token": azcont_sas},
                    },
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            if "/t_ol4/" in path:
                creds = [
                    {
                        "prefix": f"abfss://wsguid@onelake.dfs.fabric.microsoft.com/lh4_{suffix}.Lakehouse",
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"azure.sas-token": wsguid_sas},
                    }
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            if "/t_ol5/" in path:
                creds = [
                    {
                        "prefix": f"abfss://wsguid@{AZURITE_ACCOUNT}.dfs.fabric.microsoft.com/lh5_{suffix}.Lakehouse",
                        "operation": effective_op,
                        "expiration-time-ms": future_ms(),
                        "config": {"azure.sas-token": wsguid_sas},
                    }
                ]
                return 200, json.dumps({"storage-credentials": creds}).encode("utf-8")
            return status, body

        with (
            unity_rbac_proxy(
                multicloud_unity_url,
                table_response_transform=_table_tx,
                credentials_response_transform=_cred_tx,
            ) as proxy,
            unity_vended_server(
                proxy.unity_url,
                mode="local",
                extra_catalogs=[
                    f'{{name="gcs_https", type="unity", uri="{proxy.unity_url}", '
                    f'default_catalog="{cat_gcs}", vended_credentials=true}}',
                    f'{{name="az_https", type="unity", uri="{proxy.unity_url}", '
                    f'default_catalog="{cat_az}", vended_credentials=true}}',
                ],
                extra_envs={
                    "GOOGLE_BASE_URL": gcs_proxy.endpoint,
                    "AZURE_STORAGE_ENDPOINT": azurite.host_endpoint,
                    "AZURE_ALLOW_HTTP": "true",
                },
            ) as remote_https,
            spark_session_factory(remote_https) as sessions,
        ):
            session = sessions.create()

            # Path-style HTTPS GCS: read + 2 sequential commits exercise BucketPrefixObjectStore::list_with_offset!
            assert session.sql(f"SELECT id, val FROM gcs_https.{db}.t_gcs_https").collect() == [Row(id=1, val="g0")]
            session.sql(f"INSERT INTO gcs_https.{db}.t_gcs_https VALUES (2, 'g1')")
            session.sql(f"INSERT INTO gcs_https.{db}.t_gcs_https VALUES (3, 'g2')")
            assert session.sql(f"SELECT id, val FROM gcs_https.{db}.t_gcs_https ORDER BY id").collect() == [
                Row(id=1, val="g0"),
                Row(id=2, val="g1"),
                Row(id=3, val="g2"),
            ]

            # Path-style HTTPS Azure Blob covered by uppercase `@ACCT.dfs...` `abfss://` prefix:
            # read, sequential writes, cross-scheme self-reading append (`isBlindAppend: false`),
            # and `DELETE` + `VACUUM` single-blob SAS deletion through `BucketPrefixObjectStore::delete_stream`!
            rel_az_clean = rel_az.strip("/")
            v0_raw = azurite.get_blob(cont_az, f"{rel_az_clean}/_delta_log/00000000000000000000.json")
            assert v0_raw is not None
            v0_add_path = next(
                json.loads(line)["add"]["path"]
                for line in v0_raw.decode("utf-8").splitlines()
                if "add" in json.loads(line)
            )
            assert azurite.get_blob(cont_az, f"{rel_az_clean}/{v0_add_path}") is not None

            assert session.sql(f"SELECT id, val FROM az_https.{db}.t_az_https").collect() == [Row(id=10, val="a0")]
            session.sql(f"INSERT INTO az_https.{db}.t_az_https VALUES (11, 'a1')")
            session.sql(f"INSERT INTO az_https.{db}.t_az_https VALUES (12, 'a2')")
            session.sql(
                f"INSERT INTO az_https.{db}.t_az_https "
                f"SELECT id + 100, val FROM delta.`abfss://{cont_az}@{dfs_host}/{rel_az_clean}` WHERE id = 10"
            )
            v3_raw = azurite.get_blob(cont_az, f"{rel_az_clean}/_delta_log/00000000000000000003.json")
            assert v3_raw is not None
            v3_ci = next(
                json.loads(line)["commitInfo"]
                for line in v3_raw.decode("utf-8").splitlines()
                if "commitInfo" in json.loads(line)
            )
            assert v3_ci["isBlindAppend"] is False

            session.sql("SET spark.databricks.delta.retentionDurationCheck.enabled = false")
            session.sql(f"DELETE FROM az_https.{db}.t_az_https WHERE id = 10")
            session.sql(f"VACUUM az_https.{db}.t_az_https RETAIN 0 HOURS")
            assert azurite.get_blob(cont_az, f"{rel_az_clean}/{v0_add_path}") is None
            assert session.sql(f"SELECT id, val FROM az_https.{db}.t_az_https ORDER BY id").collect() == [
                Row(id=11, val="a1"),
                Row(id=12, val="a2"),
                Row(id=110, val="a0"),
            ]

            # 4-label and 5-label OneLake HTTPS locations normalize cleanly and support read + write commits!
            assert session.sql(f"SELECT id, val FROM az_https.{db}.t_ol4").collect() == [Row(id=40, val="ol4")]
            session.sql(f"INSERT INTO az_https.{db}.t_ol4 VALUES (41, 'ol4_w')")
            assert session.sql(f"SELECT id, val FROM az_https.{db}.t_ol4 ORDER BY id").collect() == [
                Row(id=40, val="ol4"),
                Row(id=41, val="ol4_w"),
            ]

            assert session.sql(f"SELECT id, val FROM az_https.{db}.t_ol5").collect() == [Row(id=50, val="ol5")]
            session.sql(f"INSERT INTO az_https.{db}.t_ol5 VALUES (51, 'ol5_w')")
            assert session.sql(f"SELECT id, val FROM az_https.{db}.t_ol5 ORDER BY id").collect() == [
                Row(id=50, val="ol5"),
                Row(id=51, val="ol5_w"),
            ]
