# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608
"""Managed Delta tables on storage that Sail reaches only with the credentials that Unity Catalog issues."""

from __future__ import annotations

import time
import uuid
from datetime import timedelta
from typing import TYPE_CHECKING

import pytest
import requests

from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity.vended.conftest import (
    STORE_PASSWORD,
    STORE_USER,
    rejecting_s3_endpoint,
    unity_rbac_proxy,
    unity_vended_server,
)

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from pysail.testing._dev.isolated_server import SailMode
    from pysail.tests._dev.spark.catalog.unity.vended.conftest import VendedStorage

pytestmark = pytest.mark.timeout(600)

READ = frozenset({"s3:GetObject", "s3:ListBucket"})

_FORBIDDEN_403 = (
    403,
    {"error": {"message": "Permission denied for READ_WRITE credentials", "type": "ForbiddenException", "code": 403}},
)
_NOT_IMPLEMENTED_501 = (
    501,
    {
        "error": {
            "message": "READ_WRITE credential vending is not implemented",
            "type": "NotImplementedException",
            "code": 501,
        }
    },
)


def _table(schema: str = "default") -> str:
    return f"{schema}.vended_{uuid.uuid4().hex[:8]}"


def _prefix(unity_url: str, table: str) -> str:
    response = requests.get(f"{unity_url}/tables/{DEFAULT_CATALOG}.{table}", timeout=30)
    response.raise_for_status()
    # s3://<bucket>/<prefix>
    return response.json()["storage_location"].split("/", 3)[3].rstrip("/") + "/"


def _usage(storage: VendedStorage, prefix: str, since: tuple[int, int] = (0, 0)):
    """Returns the credentials issued for the table and the storage requests for its objects, in order."""
    issued, sent = storage.settled()
    issued = [x for x in issued[since[0] :] if any(prefix in r for r in x[2])]
    return issued, [x for x in sent[since[1] :] if x[1].startswith(prefix)]


def _mark(storage: VendedStorage) -> tuple[int, int]:
    issued, sent = storage.settled()
    return len(issued), len(sent)


def _explain_text(session: SparkSession, sql: str) -> str:
    rows = session.sql(f"EXPLAIN {sql}").collect()
    return "\n".join(str(row[0]) for row in rows)


def test_tables_are_read_and_written_with_vended_credentials(
    spark: SparkSession, new_session: SparkSession, vended_storage: VendedStorage, vended_unity_url: str
):
    table, copy = _table(), _table()
    # The environment has no credentials for the storage, so an object that exists cannot be read.
    control = vended_storage.put("control/data.json", b'{"id": 1}\n')
    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.read.json(control).collect()

    spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING DELTA")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1, "a"), (2, "b")]
    spark.sql(f"CREATE TABLE {copy} USING DELTA AS SELECT * FROM {table}")
    spark.sql(f"INSERT OVERWRITE {table} VALUES (3, 'c')")
    spark.sql(f"ALTER TABLE {table} SET TBLPROPERTIES ('k' = 'v')")
    spark.sql(f"INSERT INTO {table} VALUES (4, 'd')")
    assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(3, "c"), (4, "d")]
    assert spark.sql(f"SELECT * FROM {copy} ORDER BY id").collect() == [(1, "a"), (2, "b")]

    prefix = _prefix(vended_unity_url, table)
    issued, sent = _usage(vended_storage, prefix)
    keys = {key: actions for key, actions, _ in issued}
    for operation, path, status, key in sent:
        # Each request for the table used a credential that was issued for the table only.
        assert key in keys, (operation, path, status)
        assert status != requests.codes.forbidden, (operation, path)
    assert {x[0] for x in sent} >= {"PutObject", "GetObject"}

    # Another session gets one credential for reading, and one for writing when it writes.
    mark = _mark(vended_storage)
    assert new_session.sql(f"SELECT count(*) FROM {table}").collect() == [(2,)]
    assert new_session.sql(f"SELECT max(id) FROM {table}").collect() == [(4,)]
    issued, sent = _usage(vended_storage, prefix, mark)
    assert [actions for _, actions, _ in issued] == [READ]
    assert {x[3] for x in sent} == {issued[0][0]}
    mark = _mark(vended_storage)
    new_session.sql(f"INSERT INTO {table} VALUES (5, 'e')")
    new_session.sql(f"INSERT INTO {table} VALUES (6, 'f')")
    issued, sent = _usage(vended_storage, prefix, mark)
    assert len(issued) == 1
    assert "s3:PutObject" in issued[0][1]
    assert {x[3] for x in sent if x[0] == "PutObject"} == {issued[0][0]}
    assert spark.sql(f"SELECT count(*) FROM {table}").collect() == [(4,)]


def test_table_is_created_with_the_credential_of_the_staging_table(
    spark: SparkSession, vended_storage: VendedStorage, vended_unity_url: str
):
    # The catalog issues a credential for writing when it stages the table. The table is
    # created with that credential, without asking the catalog for another one.
    for statement in ["CREATE TABLE {} (id INT) USING DELTA", "CREATE TABLE {} USING DELTA AS SELECT 1 AS id"]:
        table = _table()
        mark = _mark(vended_storage)
        spark.sql(statement.format(table))
        issued, sent = _usage(vended_storage, _prefix(vended_unity_url, table), mark)
        assert len(issued) == 1, statement
        assert "s3:PutObject" in issued[0][1]
        assert {x[3] for x in sent} == {issued[0][0]}


def test_vended_credentials_are_replaced_before_they_expire(
    new_session: SparkSession, spark: SparkSession, vended_storage: VendedStorage, vended_unity_url: str
):
    table = _table()
    spark.sql(f"CREATE TABLE {table} USING DELTA AS SELECT 1 AS id")
    prefix = _prefix(vended_unity_url, table)
    # Sail replaces a credential that expires within 5 minutes, at most once in 30 seconds.
    vended_storage.reported_lifetime = timedelta(seconds=310)
    try:
        mark = _mark(vended_storage)
        assert new_session.sql(f"SELECT * FROM {table}").collect() == [(1,)]
        first, _ = _usage(vended_storage, prefix, mark)
        assert len(first) == 1
        time.sleep(31)
        deadline = time.monotonic() + 30
        while True:
            mark = _mark(vended_storage)
            assert new_session.sql(f"SELECT * FROM {table}").collect() == [(1,)]
            _, sent = _usage(vended_storage, prefix, mark)
            keys = {x[3] for x in sent}
            # The session keeps the credential that it has until the new one arrives.
            if first[0][0] not in keys or time.monotonic() > deadline:
                break
            time.sleep(1)
        assert keys
        assert first[0][0] not in keys
        assert keys <= {key for key, _, _ in _usage(vended_storage, prefix)[0]}
    finally:
        vended_storage.reported_lifetime = timedelta(seconds=900)


def test_write_fails_when_the_vended_credential_allows_reading_only(
    new_session: SparkSession, spark: SparkSession, vended_storage: VendedStorage
):
    table = _table()
    spark.sql(f"CREATE TABLE {table} USING DELTA AS SELECT 1 AS id")
    vended_storage.deny_writes = True
    try:
        with pytest.raises(Exception, match=r"privileges|AccessDenied|Forbidden"):
            new_session.sql(f"INSERT INTO {table} VALUES (2)")
    finally:
        vended_storage.deny_writes = False
    assert spark.sql(f"SELECT * FROM {table}").collect() == [(1,)]


def test_split_rbac_warm_read_survives_declined_explain_insert_and_check_constraint(
    spark: SparkSession, sail_mode: SailMode, vended_storage: VendedStorage, vended_unity_url: str
):
    table = _table()
    spark.sql(
        f"CREATE TABLE {table} (id INT, name STRING) USING DELTA TBLPROPERTIES ('delta.constraints.pos' = 'id > 0')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    prefix = _prefix(vended_unity_url, table)

    with (
        unity_rbac_proxy(
            vended_unity_url,
            read_write_override=_FORBIDDEN_403,
            strip_table_constraints_from_metadata=True,
        ) as proxy,
        unity_vended_server(proxy.unity_url, mode=sail_mode, aws_endpoint=vended_storage.endpoint) as proxy_remote,
        spark_session_factory(proxy_remote) as sessions,
    ):
        session = sessions.create()
        # 1. Warm SELECT fetches real Silo STS READ credentials.
        mark = _mark(vended_storage)
        assert session.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1, "a"), (2, "b")]
        issued, sent = _usage(vended_storage, prefix, mark)
        assert [actions for _, actions, _ in issued] == [READ]
        warm_read_key = issued[0][0]
        assert {x[3] for x in sent if x[0] == "GetObject"} == {warm_read_key}

        # 2. Declined READ_WRITE (403) during EXPLAIN INSERT must preserve the warm Read route
        # so `_delta_log` is read and CHECK constraints stay intact in the plan.
        plan = _explain_text(session, f"INSERT INTO {table} SELECT CAST(id - 10 AS INT), 'bad' FROM range(1)")
        assert "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES" in plan, plan
        cred_calls = proxy.snapshot_credential_requests()
        assert any(op == "READ_WRITE" and status == 403 for _, op, status in cred_calls), cred_calls

        # Violating the CHECK constraint fails with the constraint error, not a storage/403 error.
        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            session.sql(f"INSERT INTO {table} VALUES (-5, 'bad')")

        # 3. Subsequent SELECT in the same session still uses the warm vended Read key (0 new READ fetches).
        read_fetches_before = sum(1 for _, op, _ in proxy.snapshot_credential_requests() if op == "READ")
        mark = _mark(vended_storage)
        assert session.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1, "a"), (2, "b")]
        _, sent_after = _usage(vended_storage, prefix, mark)
        assert {x[3] for x in sent_after if x[0] == "GetObject"} == {warm_read_key}
        assert sum(1 for _, op, _ in proxy.snapshot_credential_requests() if op == "READ") == read_fetches_before


def test_split_rbac_cold_explain_insert_preserves_check_constraints_via_read_fallback(
    spark: SparkSession, sail_mode: SailMode, vended_storage: VendedStorage, vended_unity_url: str
):
    table = _table()
    spark.sql(
        f"CREATE TABLE {table} (id INT, name STRING) USING DELTA TBLPROPERTIES ('delta.constraints.pos' = 'id > 0')"
    )
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    prefix = _prefix(vended_unity_url, table)

    with (
        unity_rbac_proxy(
            vended_unity_url,
            read_write_override=_FORBIDDEN_403,
            strip_table_constraints_from_metadata=True,
        ) as proxy,
        unity_vended_server(proxy.unity_url, mode=sail_mode, aws_endpoint=vended_storage.endpoint) as proxy_remote,
        spark_session_factory(proxy_remote) as sessions,
    ):
        session = sessions.create()
        # Cold session (no prior SELECT): READ_WRITE returns 403 -> falls back to READ (200),
        # reads `_delta_log`, and keeps CHECK constraints in EXPLAIN INSERT.
        mark = _mark(vended_storage)
        plan = _explain_text(session, f"INSERT INTO {table} SELECT CAST(id - 10 AS INT), 'bad' FROM range(1)")
        assert "DELTA_VIOLATE_CONSTRAINT_WITH_VALUES" in plan, plan
        cred_calls = [(op, status) for _, op, status in proxy.snapshot_credential_requests()]
        assert ("READ_WRITE", 403) in cred_calls, cred_calls
        assert ("READ", 200) in cred_calls, cred_calls
        issued, _ = _usage(vended_storage, prefix, mark)
        assert [actions for _, actions, _ in issued] == [READ]
        read_key = issued[0][0]

        with pytest.raises(Exception, match="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"):
            session.sql(f"INSERT INTO {table} VALUES (-5, 'bad')")

        # A valid row cannot be written without write credentials, and subsequent SELECT still succeeds.
        with pytest.raises(Exception):  # noqa: B017, PT011
            session.sql(f"INSERT INTO {table} VALUES (3, 'c')")
        mark = _mark(vended_storage)
        assert session.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1, "a"), (2, "b")]
        _, sent = _usage(vended_storage, prefix, mark)
        assert {x[3] for x in sent if x[0] == "GetObject"} == {read_key}


def test_split_rbac_warm_read_preserves_secondary_s3_endpoint_after_write_decline(
    spark: SparkSession, sail_mode: SailMode, vended_storage: VendedStorage, vended_unity_url: str
):
    table = _table()
    spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING DELTA")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    prefix = _prefix(vended_unity_url, table)

    # Ambient AWS_ENDPOINT points at an immediately-rejecting non-Silo endpoint with invalid keys;
    # only vended READ carries the real Silo `s3.endpoint`.
    with (
        rejecting_s3_endpoint() as (reject_url, reject_hits),
        unity_rbac_proxy(
            vended_unity_url,
            read_write_override=_FORBIDDEN_403,
            inject_read_s3_endpoint=vended_storage.endpoint,
        ) as proxy,
        unity_vended_server(
            proxy.unity_url,
            mode=sail_mode,
            aws_endpoint=reject_url,
            ambient_credentials=("invalid-ambient-key", "invalid-ambient-secret"),
        ) as proxy_remote,
        spark_session_factory(proxy_remote) as sessions,
    ):
        session = sessions.create()
        mark = _mark(vended_storage)
        assert session.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1, "a"), (2, "b")]
        issued, sent = _usage(vended_storage, prefix, mark)
        assert len(issued) == 1
        read_key = issued[0][0]
        assert {x[3] for x in sent if x[0] == "GetObject"} == {read_key}
        assert not reject_hits

        # Declined EXPLAIN INSERT and INSERT must NOT clobber the vended `s3.endpoint` read route.
        _explain_text(session, f"INSERT INTO {table} VALUES (3, 'c')")
        with pytest.raises(Exception):  # noqa: B017, PT011
            session.sql(f"INSERT INTO {table} VALUES (3, 'c')")

        hits_before_select = len(reject_hits)
        mark = _mark(vended_storage)
        assert session.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1, "a"), (2, "b")]
        _, sent_after = _usage(vended_storage, prefix, mark)
        assert {x[3] for x in sent_after if x[0] == "GetObject"} == {read_key}
        assert len(reject_hits) == hits_before_select


def test_cold_insert_decline_does_not_poison_subsequent_select(
    spark: SparkSession, sail_mode: SailMode, vended_storage: VendedStorage, vended_unity_url: str
):
    table = _table()
    spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING DELTA")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    prefix = _prefix(vended_unity_url, table)

    with (
        unity_rbac_proxy(vended_unity_url, read_write_override=_FORBIDDEN_403) as proxy,
        unity_vended_server(proxy.unity_url, mode=sail_mode, aws_endpoint=vended_storage.endpoint) as proxy_remote,
        spark_session_factory(proxy_remote) as sessions,
    ):
        session = sessions.create()
        with pytest.raises(Exception):  # noqa: B017, PT011
            session.sql(f"INSERT INTO {table} (no_such_col) VALUES (1)")
        with pytest.raises(Exception):  # noqa: B017, PT011
            session.sql(f"INSERT INTO {table} VALUES (99, 'x')")

        mark = _mark(vended_storage)
        assert session.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1, "a"), (2, "b")]
        issued_all, _ = _usage(vended_storage, prefix)
        read_keys = {key for key, actions, _ in issued_all if actions == READ}
        _, sent_select = _usage(vended_storage, prefix, mark)
        get_keys = {x[3] for x in sent_select if x[0] == "GetObject"}
        assert get_keys
        assert get_keys <= read_keys


def test_ambient_write_fallback_501_keeps_vended_read_split_route(
    spark: SparkSession, sail_mode: SailMode, vended_storage: VendedStorage, vended_unity_url: str
):
    table = _table()
    spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING DELTA")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    prefix = _prefix(vended_unity_url, table)

    # Sail has valid ambient Silo credentials (`STORE_USER`/`STORE_PASSWORD`), while UC returns
    # 501 for READ_WRITE and real STS credentials for READ.
    with (
        unity_rbac_proxy(vended_unity_url, read_write_override=_NOT_IMPLEMENTED_501) as proxy,
        unity_vended_server(
            proxy.unity_url,
            mode=sail_mode,
            aws_endpoint=vended_storage.endpoint,
            ambient_credentials=(STORE_USER, STORE_PASSWORD),
        ) as proxy_remote,
        spark_session_factory(proxy_remote) as sessions,
    ):
        session = sessions.create()
        # 1. Warm SELECT uses the vended STS key (never ambient STORE_USER).
        mark = _mark(vended_storage)
        assert session.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1, "a"), (2, "b")]
        issued, sent = _usage(vended_storage, prefix, mark)
        assert [actions for _, actions, _ in issued] == [READ]
        vended_read_key = issued[0][0]
        assert vended_read_key != STORE_USER
        assert {x[3] for x in sent if x[0] == "GetObject"} == {vended_read_key}

        # 2. Multi-partition INSERT falls back to ambient STORE_USER on 501 (workers execute PutObject in cluster mode).
        mark = _mark(vended_storage)
        (
            session.range(10, 14)
            .selectExpr("CAST(id AS INT) AS id", "concat('w', CAST(id AS STRING)) AS name")
            .repartition(2)
            .write.format("delta")
            .mode("append")
            .saveAsTable(table)
        )
        _, sent_write = _usage(vended_storage, prefix, mark)
        put_keys = {x[3] for x in sent_write if x[0] == "PutObject"}
        assert put_keys == {STORE_USER}, sent_write

        # 3. Subsequent SELECT reads the newly written files via the vended STS key (never STORE_USER)
        # on both driver and local-cluster workers.
        mark = _mark(vended_storage)
        rows = session.sql(f"SELECT * FROM {table} ORDER BY id").collect()
        assert rows == [(1, "a"), (2, "b"), (10, "w10"), (11, "w11"), (12, "w12"), (13, "w13")]
        _, sent_read = _usage(vended_storage, prefix, mark)
        get_keys = {x[3] for x in sent_read if x[0] == "GetObject"}
        assert get_keys == {vended_read_key}, sent_read


def test_vended_dml_replace_and_drop_lifecycle(
    spark: SparkSession, vended_storage: VendedStorage, vended_unity_url: str
):
    schema = f"vended_lc_{uuid.uuid4().hex[:8]}"
    table = f"{schema}.items"
    spark.sql(f"CREATE SCHEMA {schema}")
    try:
        mark = _mark(vended_storage)
        spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING DELTA")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        spark.sql(f"UPDATE {table} SET name = 'B' WHERE id = 2")
        spark.sql(f"DELETE FROM {table} WHERE id = 1")
        spark.sql(
            f"MERGE INTO {table} AS t USING (SELECT 3 AS id, 'C' AS name UNION ALL SELECT 4, 'd') AS s "
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT *"
        )
        assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(2, "B"), (3, "C"), (4, "d")]

        spark.sql(f"ALTER TABLE {table} ADD COLUMNS (note STRING)")
        spark.sql(f"INSERT INTO {table} VALUES (5, 'e', 'ok')")
        assert spark.sql(f"SELECT count(*) FROM {table}").collect() == [(4,)]

        # REPLACE TABLE AS SELECT on vended managed table.
        spark.sql(
            f"REPLACE TABLE {table} USING DELTA COMMENT 'replaced vended' TBLPROPERTIES ('team' = 'vended') "
            "AS SELECT CAST(id AS BIGINT) AS id, concat('r', CAST(id AS STRING)) AS label FROM range(10, 12)"
        )
        assert spark.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(10, "r10"), (11, "r11")]
        props = {row.key: row.value for row in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
        assert props["team"] == "vended"

        prefix = _prefix(vended_unity_url, table)
        issued, sent = _usage(vended_storage, prefix, mark)
        valid_keys = {key for key, _, _ in issued}
        assert valid_keys
        assert {x[3] for x in sent} <= valid_keys

        # Failed staged CTAS cleans up staging credentials and leaves table unregistered.
        failed_table = f"{schema}.failed_ctas"
        with pytest.raises(Exception, match="vended ctas failure"):
            spark.sql(
                f"CREATE TABLE {failed_table} USING DELTA AS "
                "SELECT id, CASE WHEN id = 1 THEN raise_error('vended ctas failure') ELSE 'x' END AS v FROM range(3)"
            )
        assert not spark.catalog.tableExists(failed_table)
        spark.sql(f"CREATE TABLE {failed_table} USING DELTA AS SELECT 1 AS id")
        assert spark.sql(f"SELECT * FROM {failed_table}").collect() == [(1,)]

        # Canonical 4-part DROP TABLE evicts cached routes cleanly so recreating at the same name succeeds.
        spark.sql(f"DROP TABLE sail.{DEFAULT_CATALOG}.{table}")
        spark.sql(f"CREATE TABLE {table} USING DELTA AS SELECT 42 AS id")
        assert spark.sql(f"SELECT * FROM {table}").collect() == [(42,)]
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
