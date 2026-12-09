# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Shared E2E assertions for real Iceberg REST + Silo STS vended-credentials tests."""

from __future__ import annotations

import urllib.parse
import uuid
from typing import TYPE_CHECKING, Any

import pytest
import requests

from pysail.testing._dev.containers.silo_sts import VENDED_ACCESS_DELEGATION
from pysail.tests._dev.spark.catalog.iceberg.conftest import ACCESS_DELEGATION

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

    from pyspark.sql import SparkSession

    from pysail.testing._dev.containers.silo_sts import SiloStsService


def unique_name(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def fetch_raw_table(
    base_v1_url: str,
    namespace: str,
    table: str,
    *,
    headers: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    quoted_ns = urllib.parse.quote(namespace, safe="")
    quoted_table = urllib.parse.quote(table, safe="")
    req_headers = {**(headers or {}), ACCESS_DELEGATION: VENDED_ACCESS_DELEGATION}
    response = requests.get(
        f"{base_v1_url.rstrip('/')}/namespaces/{quoted_ns}/tables/{quoted_table}",
        headers=req_headers,
        timeout=30,
    )
    response.raise_for_status()
    return response.json()


def fetch_raw_credentials(
    base_v1_url: str,
    namespace: str,
    table: str,
    *,
    headers: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    quoted_ns = urllib.parse.quote(namespace, safe="")
    quoted_table = urllib.parse.quote(table, safe="")
    response = requests.get(
        f"{base_v1_url.rstrip('/')}/namespaces/{quoted_ns}/tables/{quoted_table}/credentials",
        headers=dict(headers) if headers is not None else None,
        timeout=30,
    )
    response.raise_for_status()
    return response.json()


def assert_real_sts_credentials(
    response_json: dict[str, Any],
    *,
    admin_user: str,
    context: str,
) -> None:
    """Assert that an Iceberg REST response contains real temporary S3 STS credentials."""
    vended_entries = response_json.get("storage-credentials") or []
    assert vended_entries, f"expected storage-credentials in {context}: {response_json}"
    vended_cfg = vended_entries[0].get("config") or {}
    assert vended_cfg.get("s3.session-token"), f"expected STS s3.session-token in {context}: {vended_cfg}"
    assert vended_cfg.get("s3.access-key-id") not in {None, "", admin_user}, (
        f"expected temporary non-admin s3.access-key-id in {context}: {vended_cfg}"
    )
    assert vended_cfg.get("s3.session-token-expires-at-ms") or vended_cfg.get("expiration-time"), (
        f"expected STS expiration timestamp in {context}: {vended_cfg}"
    )


def exercise_vended_crud_lifecycle(
    spark: SparkSession,
    new_session: SparkSession,
    silo: SiloStsService,
    *,
    prefix: str,
    load_raw_table: Callable[[str, str], dict[str, Any]],
    load_raw_credentials: Callable[[str, str], dict[str, Any]] | None = None,
    extra_tblproperties: str = "",
) -> None:
    """Run full Iceberg DDL/DML lifecycle with zero ambient creds and Silo STS audit verification."""
    # Pre-vending negative control: Sail has zero ambient AWS credentials, so direct S3 reads must fail.
    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.read.json(silo.control_path).collect()

    ns = unique_name(prefix)
    t1_name = unique_name("tbl_a")
    t2_name = unique_name("tbl_b")
    t2_renamed_name = unique_name("tbl_b_renamed")
    t1 = f"sail.{ns}.{t1_name}"
    t2 = f"sail.{ns}.{t2_name}"
    t2_renamed = f"sail.{ns}.{t2_renamed_name}"

    tblprops_clause = f"TBLPROPERTIES ({extra_tblproperties})" if extra_tblproperties else ""
    t1_props = f"'custom.k'='v1', {extra_tblproperties}" if extra_tblproperties else "'custom.k'='v1'"

    mark = len(silo.settled_audit_events())
    spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()
    try:
        # CREATE TABLE + SHOW TBLPROPERTIES.
        spark.sql(f"CREATE TABLE {t1} (id BIGINT, name STRING) USING iceberg TBLPROPERTIES ({t1_props})").collect()
        props = {row[0]: row[1] for row in spark.sql(f"SHOW TBLPROPERTIES {t1}").collect()}
        assert props.get("custom.k") == "v1", props

        # Verify the catalog server vends real temporary STS credentials on loadTable and /credentials.
        assert_real_sts_credentials(
            load_raw_table(ns, t1_name),
            admin_user=silo.admin_user,
            context=f"{prefix} loadTable",
        )
        if load_raw_credentials is not None:
            assert_real_sts_credentials(
                load_raw_credentials(ns, t1_name),
                admin_user=silo.admin_user,
                context=f"{prefix} loadCredentials",
            )

        # INSERT + SELECT.
        spark.sql(f"INSERT INTO {t1} VALUES (1, 'a'), (2, 'b'), (3, 'c')").collect()
        assert [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {t1} ORDER BY id").collect()] == [
            (1, "a"),
            (2, "b"),
            (3, "c"),
        ]

        # Post-vending negative control: vended STS prefix must not grant access to sibling prefixes.
        with pytest.raises(Exception):  # noqa: B017, PT011
            spark.read.json(silo.control_path).collect()

        # CTAS + fresh-session read (zero pre-installed routes).
        spark.sql(
            f"CREATE TABLE {t2} USING iceberg {tblprops_clause} AS SELECT id, name FROM {t1} WHERE id >= 2"
        ).collect()
        assert [(r.id, r.name) for r in new_session.sql(f"SELECT id, name FROM {t2} ORDER BY id").collect()] == [
            (2, "b"),
            (3, "c"),
        ]

        # UPDATE + DELETE.
        spark.sql(f"UPDATE {t1} SET name = 'b_updated' WHERE id = 2").collect()
        spark.sql(f"DELETE FROM {t1} WHERE id = 3").collect()
        assert [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {t1} ORDER BY id").collect()] == [
            (1, "a"),
            (2, "b_updated"),
        ]

        # REPLACE TABLE (RTAS) + empty REPLACE TABLE.
        spark.sql(
            f"REPLACE TABLE {t1} USING iceberg {tblprops_clause} AS SELECT 10 AS id, 'replaced' AS name"
        ).collect()
        assert [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {t1}").collect()] == [(10, "replaced")]

        spark.sql(f"REPLACE TABLE {t1} (id BIGINT, label STRING) USING iceberg {tblprops_clause}").collect()
        assert spark.sql(f"SELECT id, label FROM {t1}").collect() == []
        spark.sql(f"INSERT INTO {t1} VALUES (11, 'fresh')").collect()
        assert [(r.id, r.label) for r in spark.sql(f"SELECT id, label FROM {t1}").collect()] == [(11, "fresh")]

        # RENAME TABLE + verify old name is gone and new name remains readable and writable.
        spark.sql(f"ALTER TABLE {t2} RENAME TO {t2_renamed}").collect()
        assert [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {t2_renamed} ORDER BY id").collect()] == [
            (2, "b"),
            (3, "c"),
        ]
        spark.sql(f"INSERT INTO {t2_renamed} VALUES (4, 'd')").collect()
        assert [(r.id, r.name) for r in spark.sql(f"SELECT id, name FROM {t2_renamed} ORDER BY id").collect()] == [
            (2, "b"),
            (3, "c"),
            (4, "d"),
        ]
        with pytest.raises(Exception, match=r"(?i)(not found|does not exist)"):
            spark.table(t2).collect()

        # DROP TABLE + DROP NAMESPACE CASCADE.
        spark.sql(f"DROP TABLE {t1}").collect()
        assert not spark.catalog.tableExists(t1)
        spark.sql(f"DROP NAMESPACE sail.{ns} CASCADE").collect()
        assert not spark.catalog.tableExists(t2_renamed)

        # Verify via Silo audit webhook that all Sail Parquet PutObject/GetObject requests used
        # real temporary STS access keys (never static storeadmin) with distinct keys across tables.
        events = silo.settled_audit_events()[mark:]
        silo.assert_sts_parquet_audit(events, min_distinct_keys=2)
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()


def exercise_vended_cross_table_isolation(
    spark: SparkSession,
    new_session: SparkSession,
    silo: SiloStsService,
    *,
    prefix: str,
    extra_tblproperties: str = "",
) -> None:
    """Verify two tables have isolated vended STS keys and dropping one does not disturb the other."""
    ns = unique_name(prefix)
    tbl_a = f"sail.{ns}.{unique_name('alpha')}"
    tbl_b = f"sail.{ns}.{unique_name('beta')}"
    tblprops_clause = f"TBLPROPERTIES ({extra_tblproperties})" if extra_tblproperties else ""

    mark = len(silo.settled_audit_events())
    spark.sql(f"CREATE NAMESPACE sail.{ns}").collect()
    try:
        spark.sql(f"CREATE TABLE {tbl_a} (id BIGINT, label STRING) USING iceberg {tblprops_clause}").collect()
        spark.sql(f"CREATE TABLE {tbl_b} (id BIGINT, label STRING) USING iceberg {tblprops_clause}").collect()
        spark.sql(f"INSERT INTO {tbl_a} VALUES (100, 'a1'), (101, 'a2')").collect()
        spark.sql(f"INSERT INTO {tbl_b} VALUES (200, 'b1'), (201, 'b2')").collect()

        assert [(r.id, r.label) for r in new_session.sql(f"SELECT id, label FROM {tbl_a} ORDER BY id").collect()] == [
            (100, "a1"),
            (101, "a2"),
        ]
        assert [(r.id, r.label) for r in new_session.sql(f"SELECT id, label FROM {tbl_b} ORDER BY id").collect()] == [
            (200, "b1"),
            (201, "b2"),
        ]

        # Dropping table A must not disturb table B's vended access in either session.
        spark.sql(f"DROP TABLE {tbl_a}").collect()
        assert not spark.catalog.tableExists(tbl_a)
        new_session.sql(f"INSERT INTO {tbl_b} VALUES (202, 'b3')").collect()
        assert [(r.id, r.label) for r in new_session.sql(f"SELECT id, label FROM {tbl_b} ORDER BY id").collect()] == [
            (200, "b1"),
            (201, "b2"),
            (202, "b3"),
        ]

        events = silo.settled_audit_events()[mark:]
        silo.assert_sts_parquet_audit(events, min_distinct_keys=2)
    finally:
        spark.sql(f"DROP NAMESPACE IF EXISTS sail.{ns} CASCADE").collect()
