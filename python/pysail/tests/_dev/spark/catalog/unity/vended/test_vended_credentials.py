# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S106, S608
"""Managed Delta tables on storage that Sail reaches only with the credentials that Unity Catalog issues."""

from __future__ import annotations

import json
import time
import uuid
from datetime import timedelta
from typing import TYPE_CHECKING, Any

import pytest
import requests

from pysail.testing._dev.containers.cloud_storage import assume_silo_role, s3_passthrough_proxy
from pysail.testing._dev.containers.unity_defaults import DEFAULT_CATALOG
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity.vended._delta_seed import (
    SCHEMA_ID_VAL,
    build_delta_v0_files,
    create_unity_schema,
    finalize_unity_managed_delta_table,
    future_ms,
    parse_bucket_prefix,
    rewrite_table_location,
    stage_unity_table,
    upload_files,
)
from pysail.tests._dev.spark.catalog.unity.vended.conftest import (
    REGION,
    STORE_PASSWORD,
    STORE_USER,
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
    # Sail proactively replaces expiring credentials once age >= min(30s, ttl/4)
    # and remaining <= min(300s, ttl/2). With a 30s reported lifetime, refresh
    # triggers after 15s while ~14s remain before expiry.
    vended_storage.reported_lifetime = timedelta(seconds=30)
    try:
        mark = _mark(vended_storage)
        assert new_session.sql(f"SELECT * FROM {table}").collect() == [(1,)]
        first, _ = _usage(vended_storage, prefix, mark)
        assert len(first) == 1
        time.sleep(16)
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

    # Ambient AWS_ENDPOINT points at a distinct S3 proxy in front of real Silo with invalid keys
    # (so real Silo returns a genuine 403 InvalidAccessKeyId if ambient creds are ever used),
    # while only vended READ carries the direct real Silo `s3.endpoint`.
    with (
        s3_passthrough_proxy(vended_storage.endpoint) as ambient_proxy,
        unity_rbac_proxy(
            vended_unity_url,
            read_write_override=_FORBIDDEN_403,
            inject_read_s3_endpoint=vended_storage.endpoint,
        ) as proxy,
        unity_vended_server(
            proxy.unity_url,
            mode=sail_mode,
            aws_endpoint=ambient_proxy.endpoint,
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
        assert not ambient_proxy.records()

        # Declined EXPLAIN INSERT and INSERT must NOT clobber the vended `s3.endpoint` read route.
        _explain_text(session, f"INSERT INTO {table} VALUES (3, 'c')")
        with pytest.raises(Exception):  # noqa: B017, PT011
            session.sql(f"INSERT INTO {table} VALUES (3, 'c')")

        hits_before_select = len(ambient_proxy.records())
        mark = _mark(vended_storage)
        assert session.sql(f"SELECT * FROM {table} ORDER BY id").collect() == [(1, "a"), (2, "b")]
        _, sent_after = _usage(vended_storage, prefix, mark)
        assert {x[3] for x in sent_after if x[0] == "GetObject"} == {read_key}
        assert len(ambient_proxy.records()) == hits_before_select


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


@pytest.mark.parametrize(
    "write_override",
    [pytest.param(_NOT_IMPLEMENTED_501, id="501"), pytest.param(_FORBIDDEN_403, id="403")],
)
def test_ambient_write_fallback_keeps_vended_read_split_route(
    spark: SparkSession,
    sail_mode: SailMode,
    vended_storage: VendedStorage,
    vended_unity_url: str,
    write_override: tuple[int, dict],
):
    table = _table()
    spark.sql(f"CREATE TABLE {table} (id INT, name STRING) USING DELTA")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')")
    prefix = _prefix(vended_unity_url, table)

    # Sail has valid ambient Silo credentials (`STORE_USER`/`STORE_PASSWORD`), while UC refuses
    # READ_WRITE (501 or 403) and issues real STS credentials for READ.
    with (
        unity_rbac_proxy(vended_unity_url, read_write_override=write_override) as proxy,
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

        # 2. Multi-partition INSERT falls back to ambient STORE_USER on 501/403 (workers execute PutObject in cluster mode).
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


def test_split_rbac_write_escalation_direct_rw_and_negative_cache_invalidation(
    spark: SparkSession, sail_mode: SailMode, vended_storage: VendedStorage, vended_unity_url: str
):
    """Verify write escalation after READ 403, cold direct READ_WRITE on INSERT (0 READ calls),
    and NotIssued negative-cache invalidation after real Silo 403 in both local and local-cluster."""
    table_esc, table_direct, table_neg_cache = _table(), _table(), _table()
    for tbl in (table_esc, table_direct, table_neg_cache):
        spark.sql(f"CREATE TABLE {tbl} (id INT, val STRING) USING DELTA")
        spark.sql(f"INSERT INTO {tbl} VALUES (1, 'init')")

    with (
        unity_rbac_proxy(vended_unity_url) as proxy,
        unity_vended_server(proxy.unity_url, mode=sail_mode, aws_endpoint=vended_storage.endpoint) as proxy_remote,
        spark_session_factory(proxy_remote) as sessions,
    ):
        session = sessions.create()

        # 1. Write escalation: READ 403 does not suppress READ_WRITE on INSERT, and the resulting
        # READ_WRITE STS credential subsequently satisfies SELECT even while READ stays 403.
        proxy.read_override = _FORBIDDEN_403
        with pytest.raises(Exception, match=r"(?i)permission denied|403|access denied|forbidden|missing"):
            session.sql(f"SELECT * FROM {table_esc}").collect()
        session.sql(f"INSERT INTO {table_esc} VALUES (4, 'escalated')")
        assert session.sql(f"SELECT id, val FROM {table_esc} ORDER BY id").collect() == [
            (1, "init"),
            (4, "escalated"),
        ]
        proxy.read_override = None

        # 2. Direct READ_WRITE: cold INSERT requests ONLY READ_WRITE (zero READ calls).
        proxy.clear_requests()
        direct_name = table_direct.split(".", 1)[1]
        session.sql(f"INSERT INTO {table_direct} VALUES (5, 'direct_rw')")
        direct_ops = [
            (op, status) for path, op, status in proxy.snapshot_credential_requests() if f"/{direct_name}/" in path
        ]
        assert direct_ops == [("READ_WRITE", 200)], (
            f"expected single READ_WRITE call for {direct_name}, got {direct_ops} "
            f"(all={proxy.snapshot_credential_requests()})"
        )
        assert session.sql(f"SELECT id, val FROM {table_direct} ORDER BY id").collect() == [
            (1, "init"),
            (5, "direct_rw"),
        ]

        # 3. NotIssued invalidation: 1-shot 400 with zero ambient creds -> real Silo returns 403 ->
        # Sail invalidates negative cache and surfaces UC's refusal reason -> immediate retry
        # fetches fresh real Silo STS credentials and succeeds.
        proxy.clear_requests()
        neg_cache_name = table_neg_cache.split(".", 1)[1]
        proxy.read_override_once = (
            400,
            {"error_code": "INVALID_PARAMETER_VALUE", "message": "server-declined-vending-reason"},
        )
        with pytest.raises(Exception, match=r"server-declined-vending-reason"):
            session.sql(f"SELECT * FROM {table_neg_cache}").collect()
        assert session.sql(f"SELECT id, val FROM {table_neg_cache}").collect() == [(1, "init")]
        neg_cache_ops = [
            (op, status) for path, op, status in proxy.snapshot_credential_requests() if f"/{neg_cache_name}/" in path
        ]
        assert neg_cache_ops == [("READ", 400), ("READ", 200)], f"expected invalidation retry, got {neg_cache_ops}"


def _s3_cred_entry(
    prefix: str,
    *,
    access_key_id: str | None,
    secret_access_key: str | None,
    session_token: str | None = None,
    endpoint: str | None = None,
    region: str | None = None,
    path_style_access: bool | str | None = None,
    operation: str = "READ",
    expiration_time_ms: int | None = None,
) -> dict[str, Any]:
    config: dict[str, Any] = {}
    if access_key_id is not None:
        config["s3.access-key-id"] = access_key_id
    if secret_access_key is not None:
        config["s3.secret-access-key"] = secret_access_key
    if session_token is not None:
        config["s3.session-token"] = session_token
    if endpoint is not None:
        config["s3.endpoint"] = endpoint
    if region is not None:
        config["client.region"] = region
    if path_style_access is not None:
        config["s3.path-style-access"] = path_style_access
    entry: dict[str, Any] = {"prefix": prefix, "operation": operation, "config": config}
    if expiration_time_ms is not None:
        entry["expiration-time-ms"] = expiration_time_ms
    return entry


def test_s3_aliases_env_keys_case_isolation_rfc3986_and_segment_boundary(
    sail_mode: SailMode, vended_storage: VendedStorage, vended_unity_url: str
):
    """Verify S3 credential routing rules against real uc-0.7.0 + real Silo STS:
    - s3a:// alias + S3-compat env-keys-only (s3.endpoint + client.region with ambient keys)
    - Invalid S3-compat incomplete keys and non-HTTP endpoint fail closed
    - Real Docker bucket-case isolation (s3://Unity/... rejected; decoy ignored in favor of s3://unity/...)
    - Longest-prefix + RFC 3986 %c3%a9 vs raw UTF-8 cafe + segment boundary (t vs t2).
    """
    db = f"s3rules_{uuid.uuid4().hex[:8]}"
    create_unity_schema(vended_unity_url, db)
    s3_admin = vended_storage.client("s3")

    def _seed_managed(tname: str, rows: dict[str, list[Any]]) -> str:
        tid, stg_loc = stage_unity_table(vended_unity_url, db, tname)
        _, rel_prefix = parse_bucket_prefix(stg_loc)
        files = build_delta_v0_files(catalog_managed=False, initial_rows=rows, data_schema=SCHEMA_ID_VAL)
        upload_files(lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b), rel_prefix, files)
        finalize_unity_managed_delta_table(vended_unity_url, db, tname, tid, stg_loc)
        return stg_loc.rstrip("/")

    # Seed genuine MANAGED Delta tables in real uc-0.7.0 + real Silo.
    loc_s3a = _seed_managed("t_s3a", {"id": [30], "val": ["s3a"]})
    loc_bad_keys = _seed_managed("t_bad_keys", {"id": [31], "val": ["bad"]})
    loc_bad_url = _seed_managed("t_bad_url", {"id": [32], "val": ["bad"]})
    loc_case_fail = _seed_managed("t_case_fail", {"id": [33], "val": ["case"]})
    loc_case_ok = _seed_managed("t_case_ok", {"id": [34], "val": ["case_ok"]})
    # Seed real Delta table at raw UTF-8 key `ext/{db}/café/t1` and segment-boundary `ext/{db}/t2`
    # in real Silo, backed by real MANAGED table entries in uc-0.7.0 with location rewritten in proxy.
    cafe_files = build_delta_v0_files(
        catalog_managed=False, initial_rows={"id": [40], "val": ["cafe"]}, data_schema=SCHEMA_ID_VAL
    )
    upload_files(lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b), f"ext/{db}/café/t1", cafe_files)
    cafe_tid, cafe_stg = stage_unity_table(vended_unity_url, db, "t_cafe")
    finalize_unity_managed_delta_table(vended_unity_url, db, "t_cafe", cafe_tid, cafe_stg)

    seg_files = build_delta_v0_files(
        catalog_managed=False, initial_rows={"id": [41], "val": ["seg"]}, data_schema=SCHEMA_ID_VAL
    )
    upload_files(lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b), f"ext/{db}/t2", seg_files)
    seg_tid, seg_stg = stage_unity_table(vended_unity_url, db, "t_seg")
    finalize_unity_managed_delta_table(vended_unity_url, db, "t_seg", seg_tid, seg_stg)

    # Part 1: Sail with valid ambient Silo creds pointing at ambient_proxy, while vended
    # s3.endpoint points at vended_s3_proxy (both forwarding to real Silo).
    with (
        s3_passthrough_proxy(vended_storage.endpoint) as ambient_proxy,
        s3_passthrough_proxy(vended_storage.endpoint) as vended_s3_proxy,
    ):
        loc_s3a_alias = loc_s3a.replace("s3://", "s3a://", 1)

        def _table_tx_s3_env(path: str, data: dict[str, Any]) -> dict[str, Any]:
            if path.endswith((".t_s3a", "/t_s3a")):
                return rewrite_table_location(data, loc_s3a_alias)
            return data

        def _cred_tx_s3_env(path: str, op: str, status: int, body: bytes) -> tuple[int, bytes]:
            if "/t_s3a/" in path:
                payload = {
                    "storage-credentials": [
                        _s3_cred_entry(
                            "s3://unity/root",
                            access_key_id=None,
                            secret_access_key=None,
                            endpoint=vended_s3_proxy.endpoint,
                            region=REGION,
                            operation=op or "READ",
                        )
                    ]
                }
                return 200, json.dumps(payload).encode("utf-8")
            if "/t_bad_keys/" in path:
                payload = {
                    "storage-credentials": [
                        _s3_cred_entry(
                            loc_bad_keys,
                            access_key_id="ONLY_AK",
                            secret_access_key=None,
                            endpoint=vended_s3_proxy.endpoint,
                            operation=op or "READ",
                        )
                    ]
                }
                return 200, json.dumps(payload).encode("utf-8")
            if "/t_bad_url/" in path:
                payload = {
                    "storage-credentials": [
                        _s3_cred_entry(
                            loc_bad_url,
                            access_key_id="ak",
                            secret_access_key="sk",
                            endpoint="ftp://invalid.example.com",
                            operation=op or "READ",
                        )
                    ]
                }
                return 200, json.dumps(payload).encode("utf-8")
            return status, body

        with (
            unity_rbac_proxy(
                vended_unity_url,
                table_response_transform=_table_tx_s3_env,
                credentials_response_transform=_cred_tx_s3_env,
            ) as proxy,
            unity_vended_server(
                proxy.unity_url,
                mode=sail_mode,
                aws_endpoint=ambient_proxy.endpoint,
                ambient_credentials=(STORE_USER, STORE_PASSWORD),
            ) as remote_s3_env,
            spark_session_factory(remote_s3_env) as sessions,
        ):
            session = sessions.create()
            # s3a:// table location matches canonical s3:// prefix and routes via vended s3.endpoint
            # using ambient STORE_USER keys without ever hitting ambient_proxy.
            assert session.sql(f"SELECT id, val FROM {db}.t_s3a").collect() == [(30, "s3a")]
            assert vended_s3_proxy.records(), "expected S3 traffic to route via vended s3.endpoint"
            assert not ambient_proxy.records(), f"expected 0 hits on ambient_proxy, got {ambient_proxy.records()}"

            # Incomplete keys and non-HTTP s3.endpoint fail closed even with valid ambient creds.
            with pytest.raises(Exception, match=r"(?i)s3\.endpoint|incomplete|not supported"):
                session.sql(f"SELECT * FROM {db}.t_bad_keys").collect()
            with pytest.raises(Exception, match=r"(?i)s3\.endpoint|incomplete|not supported"):
                session.sql(f"SELECT * FROM {db}.t_bad_url").collect()

    # Part 2: Sail with zero ambient creds against real Silo STS.
    cafe_sts = assume_silo_role(
        vended_storage.endpoint,
        "unity",
        f"ext/{db}",
        writable=False,
        admin_user=STORE_USER,
        admin_password=STORE_PASSWORD,
        region=REGION,
    )

    def _table_tx_case_utf8(path: str, data: dict[str, Any]) -> dict[str, Any]:
        if path.endswith((".t_cafe", "/t_cafe")):
            return rewrite_table_location(data, f"s3://unity/ext/{db}/caf%c3%a9/t1")
        if path.endswith((".t_seg", "/t_seg")):
            return rewrite_table_location(data, f"s3://unity/ext/{db}/t2")
        return data

    def _cred_tx_case_utf8(path: str, op: str, status: int, body: bytes) -> tuple[int, bytes]:
        if "/t_case_fail/" in path and status == 200:
            data = json.loads(body.decode("utf-8"))
            for entry in data.get("storage-credentials") or []:
                entry["prefix"] = loc_case_fail.replace("s3://unity/", "s3://Unity/", 1)
            return 200, json.dumps(data).encode("utf-8")
        if "/t_case_ok/" in path and status == 200:
            data = json.loads(body.decode("utf-8"))
            real_entries = list(data.get("storage-credentials") or [])
            decoy = _s3_cred_entry(
                loc_case_ok.replace("s3://unity/", "s3://Unity/", 1),
                access_key_id="INVALID-UPPER-DECOY",
                secret_access_key="invalid-secret",
                session_token="invalid-token",
                operation=op or "READ",
                expiration_time_ms=future_ms(),
            )
            data["storage-credentials"] = [decoy, *real_entries]
            return 200, json.dumps(data).encode("utf-8")
        if "/t_cafe/" in path:
            payload = {
                "storage-credentials": [
                    _s3_cred_entry(
                        "s3://unity/",
                        access_key_id="INVALID-ROOT-DECOY",
                        secret_access_key="invalid-secret",
                        session_token="invalid-token",
                        operation=op or "READ",
                        expiration_time_ms=future_ms(),
                    ),
                    _s3_cred_entry(
                        f"s3://unity/ext/{db}/café",
                        access_key_id=cafe_sts["access_key_id"],
                        secret_access_key=cafe_sts["secret_access_key"],
                        session_token=cafe_sts["session_token"],
                        operation=op or "READ",
                        expiration_time_ms=cafe_sts["expiration_ms"],
                    ),
                ]
            }
            return 200, json.dumps(payload).encode("utf-8")
        if "/t_seg/" in path:
            payload = {
                "storage-credentials": [
                    _s3_cred_entry(
                        f"s3://unity/ext/{db}/t",
                        access_key_id=cafe_sts["access_key_id"],
                        secret_access_key=cafe_sts["secret_access_key"],
                        session_token=cafe_sts["session_token"],
                        operation=op or "READ",
                        expiration_time_ms=cafe_sts["expiration_ms"],
                    )
                ]
            }
            return 200, json.dumps(payload).encode("utf-8")
        return status, body

    with (
        unity_rbac_proxy(
            vended_unity_url,
            table_response_transform=_table_tx_case_utf8,
            credentials_response_transform=_cred_tx_case_utf8,
        ) as proxy,
        unity_vended_server(proxy.unity_url, mode=sail_mode, aws_endpoint=vended_storage.endpoint) as remote_case_utf8,
        spark_session_factory(remote_case_utf8) as sessions,
    ):
        session = sessions.create()
        # Uppercase bucket prefix s3://Unity/... fails closed on s3://unity/...; valid lowercase
        # STS credential succeeds even when paired with an invalid uppercase decoy.
        with pytest.raises(Exception, match=r"(?i)does not cover|access denied|403|missing"):
            session.sql(f"SELECT * FROM {db}.t_case_fail").collect()
        assert session.sql(f"SELECT id, val FROM {db}.t_case_ok").collect() == [(34, "case_ok")]

        # Longest-prefix raw UTF-8 `café` beats invalid `s3://unity/` decoy and matches `%c3%a9`.
        assert session.sql(f"SELECT id, val FROM {db}.t_cafe").collect() == [(40, "cafe")]

        # Segment boundary: `.../t` must not cover `.../t2`.
        with pytest.raises(Exception, match=r"(?i)does not cover|access denied|403|missing"):
            session.sql(f"SELECT * FROM {db}.t_seg").collect()


_UNSAFE_TRAVERSAL_CASES: list[tuple[str, str]] = [
    ("s3://unity/uc/other3/tbl", "s3://unity/uc/safe3/.."),
    ("s3://unity/uc/safe2/tbl", "s3://unity/uc/other/../safe2"),
    ("s3://unity/uc/safe1/tbl", "s3://unity/uc/other/%2e%2e/safe1"),
    ("s3://unity/uc/safe1/tbl", "s3://unity/uc/other/%2E%2E/safe1"),
    ("s3://unity/uc/t1", "s3://unity/uc/./t1"),
    ("s3://unity/uc/t1", "s3://unity/uc/%2e/t1"),
    ("s3://unity/uc/t1", "s3://unity/uc//t1"),
    ("s3://unity/uc/t1", "s3://unity/uc//"),
    ("s3://unity/uc/t1", "s3://unity//"),
    ("s3://unity/uc/other5/tbl", "s3://unity/uc/safe5/.\t."),
    ("s3://unity/uc/other6/tbl", "s3://unity/uc/safe6/.\n."),
    ("s3://unity/uc/other7/tbl", "s3://unity/uc/safe7/%2e\r%2e"),
    ("s3://unity/uc/other8/tbl", "s3:\t//unity/uc/safe8/.."),
    ("s3://unity/uc/safe9/tbl", "s3://unity/uc/other/.\t./safe9"),
    ("s3://unity/uc/other3/tbl", "s3://unity/uc/safe3/..\x01"),
    ("s3://unity/uc/safe5/tbl", "s3://unity/uc/safe5/%2e%09%2e"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/other/../safe1"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/./safe1"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/other/%2e%2e/safe1"),
    ("file:///tmp/uc/safe1/tbl", r"file:\tmp\uc\other\..\safe1"),
    ("file:///tmp/uc/safe1/tbl", "file:tmp/uc/other/../safe1"),
    ("file:///tmp/uc/other_tbl", "file:/tmp/uc/safe1/..#://"),
    ("file:///tmp/uc/other_tbl", r"file:\tmp\uc\safe1\..#://"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/other/../safe1?x=a://b"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/./safe1#://"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/other/%2e%2e/safe1?x=://"),
    ("file:///tmp/uc/safe1/tbl", "file:/tmp/uc/bad%00/../safe1#://"),
    ("http://host/safe1/tbl", "http:host/other/../safe1#://"),
    ("http://host/safe1/tbl", "http:/host/other/../safe1#://"),
    ("file:///tmp/uc/safe1/tbl", r"file:\\\tmp\uc\other\..\safe1#://"),
    ("file://host/safe1/tbl", r"file:/\host/other/../safe1#://"),
    ("s3:/unity/uc/safe1/tbl", "s3:/unity/uc/other/../safe1#://"),
]


def test_rejects_all_32_whatwg_traversal_prefixes(
    sail_mode: SailMode, vended_storage: VendedStorage, vended_unity_url: str
):
    """Every one of the 32 WHATWG dot-segment, empty-segment, and control-char traversal
    credential prefixes is rejected before URL normalization against real uc-0.7.0 + real Silo STS."""
    db = f"trav_{uuid.uuid4().hex[:8]}"
    create_unity_schema(vended_unity_url, db)
    s3_admin = vended_storage.client("s3")

    # Seed real Delta tables in Silo at every distinct s3://unity/... location so that if Sail
    # ever accepted any traversal prefix, real Silo would authorize and return rows.
    # Register all 32 as genuine MANAGED tables on uc-0.7.0 so Sail always calls /credentials.
    seeded_s3_locs: set[str] = set()
    case_by_table: dict[str, tuple[str, str]] = {}
    for idx, (loc, unsafe_prefix) in enumerate(_UNSAFE_TRAVERSAL_CASES):
        tname = f"t_{idx}"
        case_by_table[tname] = (loc, unsafe_prefix)
        if loc.startswith("s3://unity/") and loc not in seeded_s3_locs:
            _, rel_prefix = parse_bucket_prefix(loc)
            files = build_delta_v0_files(
                catalog_managed=False, initial_rows={"id": [idx], "val": ["seeded"]}, data_schema=SCHEMA_ID_VAL
            )
            upload_files(lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b), rel_prefix, files)
            seeded_s3_locs.add(loc)
        tid, stg_loc = stage_unity_table(vended_unity_url, db, tname)
        finalize_unity_managed_delta_table(vended_unity_url, db, tname, tid, stg_loc)

    # Valid bucket-wide real Silo STS credential so only prefix validation blocks access.
    bucket_sts = assume_silo_role(
        vended_storage.endpoint,
        "unity",
        "",
        writable=False,
        admin_user=STORE_USER,
        admin_password=STORE_PASSWORD,
        region=REGION,
    )

    def _extract_tname(path: str) -> str | None:
        for tname in case_by_table:
            if path.endswith((f".{tname}", f"/{tname}")) or f"/{tname}/" in path:
                return tname
        return None

    rewritten_locs: set[str] = set()
    injected_unsafe: set[str] = set()

    def _table_tx(path: str, data: dict[str, Any]) -> dict[str, Any]:
        tname = _extract_tname(path)
        if tname is not None:
            loc, _ = case_by_table[tname]
            rewritten_locs.add(tname)
            return rewrite_table_location(data, loc)
        return data

    def _cred_tx(path: str, op: str, status: int, body: bytes) -> tuple[int, bytes]:
        tname = _extract_tname(path)
        if tname is not None:
            _, unsafe_prefix = case_by_table[tname]
            injected_unsafe.add(tname)
            payload = {
                "storage-credentials": [
                    _s3_cred_entry(
                        unsafe_prefix,
                        access_key_id=bucket_sts["access_key_id"],
                        secret_access_key=bucket_sts["secret_access_key"],
                        session_token=bucket_sts["session_token"],
                        operation=op or "READ",
                        expiration_time_ms=bucket_sts["expiration_ms"],
                    )
                ]
            }
            return 200, json.dumps(payload).encode("utf-8")
        return status, body

    with (
        unity_rbac_proxy(
            vended_unity_url,
            table_response_transform=_table_tx,
            credentials_response_transform=_cred_tx,
        ) as proxy,
        unity_vended_server(proxy.unity_url, mode=sail_mode, aws_endpoint=vended_storage.endpoint) as remote_trav,
        spark_session_factory(remote_trav) as sessions,
    ):
        session = sessions.create()
        for idx in range(len(_UNSAFE_TRAVERSAL_CASES)):
            with pytest.raises(
                Exception,
                match=(
                    r"(?i)does not cover|credential|access denied|403|not found|invalid"
                    r"|unable to recognise url|not allowed|missing"
                ),
            ):
                session.sql(f"SELECT * FROM {db}.t_{idx}").collect()
    assert len(rewritten_locs) == len(_UNSAFE_TRAVERSAL_CASES), (
        f"expected {len(_UNSAFE_TRAVERSAL_CASES)} location rewrites, got {len(rewritten_locs)}"
    )
    assert len(injected_unsafe) == len(_UNSAFE_TRAVERSAL_CASES), (
        f"expected all {len(_UNSAFE_TRAVERSAL_CASES)} unsafe prefixes injected, got {len(injected_unsafe)}"
    )


def test_case_insensitive_owner_eviction_on_drop_table(
    sail_mode: SailMode, vended_storage: VendedStorage, vended_unity_url: str
):
    """Installing credentials via mixed-case identifier and dropping via lowercase identifier
    evicts the vended store immediately (verified via real Silo 403 on probe.json)."""
    suffix = uuid.uuid4().hex[:6]
    schema_lower = f"default_{suffix}"
    schema_mixed = f"Default_{suffix.upper()}"
    table_lower = "mixedcaseitems"
    table_mixed = "MixedCaseItems"

    with (
        unity_rbac_proxy(vended_unity_url, lowercase_table_lookup_paths=True) as proxy,
        unity_vended_server(proxy.unity_url, mode=sail_mode, aws_endpoint=vended_storage.endpoint) as remote_ci,
        spark_session_factory(remote_ci) as sessions,
    ):
        setup_session = sessions.create()
        setup_session.sql(f"CREATE SCHEMA {schema_lower}")
        setup_session.sql(f"CREATE TABLE {schema_lower}.{table_lower} USING DELTA AS SELECT 77 AS id, 'ci' AS val")

        table_info = requests.get(
            f"{vended_unity_url}/tables/{DEFAULT_CATALOG}.{schema_lower}.{table_lower}", timeout=30
        )
        table_info.raise_for_status()
        table_loc = table_info.json()["storage_location"].rstrip("/")
        _, table_prefix = parse_bucket_prefix(table_loc)
        probe_key = f"{table_prefix}/probe.json"
        probe_url = vended_storage.put(probe_key, b'{"probe": 1}\n')

        # Fresh session with no cached credentials: query via mixed-case identifier installs vended creds.
        session = sessions.create()
        assert session.sql(f"SELECT id, val FROM {schema_mixed}.{table_mixed}").collect() == [(77, "ci")]
        assert session.read.json(probe_url).collect() == [(1,)]

        # Drop using all-lowercase schema & table name -> MUST evict vended credentials immediately!
        session.sql(f"DROP TABLE {schema_lower}.{table_lower}")
        # Confirm probe.json still exists on real Silo so the failure below is genuine Silo 403, not 404.
        vended_storage.client("s3").head_object(Bucket="unity", Key=probe_key)
        with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|missing|credential"):
            session.read.json(probe_url).collect()

        setup_session.sql(f"DROP SCHEMA IF EXISTS {schema_lower} CASCADE")


def test_split_not_issued_cold_rw_and_r_403_recovers_on_next_write(
    spark: SparkSession,
    sail_mode: SailMode,
    vended_storage: VendedStorage,
    vended_unity_url: str,
):
    """When a cold write sees READ_WRITE=403 and fallback READ=403 (installing split NotIssued)
    and then fails on ambient S3 read, granting credentials must allow the very next INSERT in
    the same session to succeed immediately in both local and local-cluster modes."""
    table = _table()
    spark.sql(f"CREATE TABLE {table} (id INT, val STRING) USING DELTA")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'init')")

    with (
        unity_rbac_proxy(
            vended_unity_url,
            read_write_override=_FORBIDDEN_403,
            read_override=_FORBIDDEN_403,
        ) as proxy,
        unity_vended_server(
            proxy.unity_url,
            mode=sail_mode,
            aws_endpoint=vended_storage.endpoint,
            ambient_credentials=("INVALID-AMBIENT-KEY", "invalid-secret"),
        ) as remote_split,
        spark_session_factory(remote_split) as sessions,
    ):
        session = sessions.create()
        # Cold INSERT fails on RW=403 -> fallback R=403 -> ambient S3 403 during read phase.
        with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|did not issue"):
            session.sql(f"INSERT INTO {table} VALUES (2, 'blocked')").collect()
        cred_calls = proxy.snapshot_credential_requests()
        assert any(op == "READ_WRITE" and status == 403 for _, op, status in cred_calls), cred_calls
        assert any(op == "READ" and status == 403 for _, op, status in cred_calls), cred_calls

        # Grant both READ_WRITE and READ credentials: immediate next INSERT (no intervening SELECT,
        # no waiting 300s) MUST recover and commit cleanly.
        proxy.read_write_override = None
        proxy.read_override = None
        session.sql(f"INSERT INTO {table} VALUES (2, 'recovered')").collect()
        assert session.sql(f"SELECT id, val FROM {table} ORDER BY id").collect() == [(1, "init"), (2, "recovered")]


def test_vended_credentials_default_disabled_skips_uc_vending_and_uses_ambient_credentials(
    spark: SparkSession,
    sail_mode: SailMode,
    vended_storage: VendedStorage,
    vended_unity_url: str,
):
    """When `vended_credentials` is omitted (default false), Sail skips UC credential vending
    (`GET /delta/v1/.../credentials` and `POST /temporary-table-credentials` == 0) and accesses
    storage directly with ambient credentials."""
    table = _table()
    ctas_table = _table()
    spark.sql(f"CREATE TABLE {table} (id INT, val STRING) USING DELTA")
    spark.sql(f"INSERT INTO {table} VALUES (1, 'init')")
    prefix = _prefix(vended_unity_url, table)

    with (
        unity_rbac_proxy(vended_unity_url) as proxy,
        unity_vended_server(
            proxy.unity_url,
            mode=sail_mode,
            aws_endpoint=vended_storage.endpoint,
            ambient_credentials=(STORE_USER, STORE_PASSWORD),
            vended_credentials=None,
        ) as remote_default,
        spark_session_factory(remote_default) as sessions,
    ):
        session = sessions.create()
        mark = _mark(vended_storage)
        assert session.sql(f"SELECT id, val FROM {table} ORDER BY id").collect() == [(1, "init")]
        session.sql(f"INSERT INTO {table} VALUES (2, 'ambient')").collect()
        assert session.sql(f"SELECT id, val FROM {table} ORDER BY id").collect() == [(1, "init"), (2, "ambient")]
        session.sql(f"CREATE TABLE {ctas_table} USING DELTA AS SELECT id, val FROM {table}").collect()
        assert session.sql(f"SELECT id, val FROM {ctas_table} ORDER BY id").collect() == [(1, "init"), (2, "ambient")]

        assert proxy.snapshot_credential_requests() == [], proxy.snapshot_credential_requests()
        issued, sent = _usage(vended_storage, prefix, mark)
        assert issued == [], f"expected no STS credentials issued for {table}, got {issued}"
        assert sent, f"expected ambient storage requests for {table}"
        assert {entry[3] for entry in sent} == {STORE_USER}, sent

    # Negative control: with default `vended_credentials=false` and zero ambient credentials,
    # Sail still skips UC credential vending and fails on storage access.
    with (
        unity_rbac_proxy(vended_unity_url) as proxy_no_ambient,
        unity_vended_server(
            proxy_no_ambient.unity_url,
            mode=sail_mode,
            aws_endpoint=vended_storage.endpoint,
            vended_credentials=None,
        ) as remote_no_ambient,
        spark_session_factory(remote_no_ambient) as sessions,
    ):
        session = sessions.create()
        with pytest.raises(Exception, match=r"(?i)403|access denied|forbidden|missing|credential|denied"):
            session.sql(f"SELECT * FROM {table}").collect()
        assert proxy_no_ambient.snapshot_credential_requests() == [], proxy_no_ambient.snapshot_credential_requests()


def test_external_delta_empty_replace_skips_vended_credentials_request(
    sail_mode: SailMode,
    vended_storage: VendedStorage,
    vended_unity_url: str,
):
    """Empty DDL CREATE OR REPLACE TABLE / REPLACE TABLE on an external Unity Catalog Delta table
    with `vended_credentials = true` must issue 0 `/credentials` requests and use ambient credentials."""
    table = _table()
    ext_prefix = f"ext/replace_ext_{uuid.uuid4().hex[:8]}"
    location = f"s3://unity/{ext_prefix}"

    with (
        unity_rbac_proxy(vended_unity_url) as proxy,
        unity_vended_server(
            proxy.unity_url,
            mode=sail_mode,
            aws_endpoint=vended_storage.endpoint,
            ambient_credentials=(STORE_USER, STORE_PASSWORD),
            vended_credentials=True,
        ) as remote_ext,
        spark_session_factory(remote_ext) as sessions,
    ):
        session = sessions.create()
        session.sql(f"CREATE TABLE {table} (id INT, val STRING) USING DELTA LOCATION '{location}'").collect()
        session.sql(f"INSERT INTO {table} VALUES (1, 'init')").collect()
        assert session.sql(f"SELECT id, val FROM {table}").collect() == [(1, "init")]

        # Empty DDL CREATE OR REPLACE TABLE and REPLACE TABLE on the external table must not
        # request storage credentials from Unity Catalog.
        proxy.clear_requests()
        mark = _mark(vended_storage)
        session.sql(
            f"CREATE OR REPLACE TABLE {table} (id INT, val STRING) USING DELTA "
            f"LOCATION '{location}' TBLPROPERTIES ('phase' = 'cor')"
        ).collect()
        assert session.sql(f"SELECT id, val FROM {table}").collect() == []
        session.sql(
            f"REPLACE TABLE {table} (id INT, val STRING) USING DELTA "
            f"LOCATION '{location}' TBLPROPERTIES ('phase' = 'rep')"
        ).collect()
        assert proxy.snapshot_credential_requests() == [], proxy.snapshot_credential_requests()

        session.sql(f"INSERT INTO {table} VALUES (2, 'replaced')").collect()
        assert session.sql(f"SELECT id, val FROM {table}").collect() == [(2, "replaced")]
        assert proxy.snapshot_credential_requests() == [], proxy.snapshot_credential_requests()

        issued, sent = _usage(vended_storage, f"{ext_prefix}/", mark)
        assert issued == [], f"expected no STS credentials issued for external table {table}, got {issued}"
        assert sent, f"expected ambient storage requests for external table {table}"
        assert {entry[3] for entry in sent} == {STORE_USER}, sent
        session.sql(f"DROP TABLE {table}").collect()


def test_v1_missing_delta_log_s3_write_and_replace_leave_zero_objects(
    spark: SparkSession,
    sail_mode: SailMode,
    vended_storage: VendedStorage,
    vended_unity_url: str,
):
    """Deleting `_delta_log/` in Silo S3 on `/delta/v1` managed tables (v0 & v1) must cause SELECT,
    INSERT, saveAsTable(overwrite), empty REPLACE, and CORTAS (same & changed schema) to fail with
    `Delta log not found at` while leaving zero objects under `_delta_log/` in S3; an external UC
    Delta table with missing `_delta_log/` keeps its documented behavior."""
    s3_admin = vended_storage.client("s3")

    def _list_log_keys(prefix: str) -> list[str]:
        resp = s3_admin.list_objects_v2(Bucket="unity", Prefix=f"{prefix}_delta_log/")
        return [obj["Key"] for obj in resp.get("Contents", [])]

    def _delete_delta_log(prefix: str) -> None:
        keys = _list_log_keys(prefix)
        assert keys, f"expected _delta_log objects under {prefix}"
        s3_admin.delete_objects(Bucket="unity", Delete={"Objects": [{"Key": k} for k in keys]})
        assert _list_log_keys(prefix) == []

    for label, seed_v1 in (("v0", False), ("v1", True)):
        table = _table()
        spark.sql(f"CREATE TABLE {table} (id INT) USING DELTA")
        if seed_v1:
            spark.sql(f"INSERT INTO {table} VALUES (1)")
        prefix = _prefix(vended_unity_url, table)
        _delete_delta_log(prefix)

        ops = [
            ("select", lambda t=table: spark.sql(f"SELECT * FROM {t}").collect()),
            ("insert", lambda t=table: spark.sql(f"INSERT INTO {t} VALUES (10)").collect()),
            (
                "saveAsTable_overwrite",
                lambda t=table: spark.sql("SELECT 20 AS id").write.format("delta").mode("overwrite").saveAsTable(t),
            ),
            ("replace_same_schema", lambda t=table: spark.sql(f"REPLACE TABLE {t} (id INT) USING DELTA").collect()),
            (
                "replace_changed_schema",
                lambda t=table: spark.sql(f"REPLACE TABLE {t} (x BIGINT) USING DELTA").collect(),
            ),
            (
                "cortas_same_schema",
                lambda t=table: spark.sql(f"CREATE OR REPLACE TABLE {t} USING DELTA AS SELECT 30 AS id").collect(),
            ),
            (
                "cortas_changed_schema",
                lambda t=table: spark.sql(
                    f"CREATE OR REPLACE TABLE {t} USING DELTA AS SELECT CAST(40 AS BIGINT) AS x"
                ).collect(),
            ),
        ]
        for op_name, fn in ops:
            with pytest.raises(Exception, match="Delta log not found at") as exc_info:
                fn()
            msg = str(exc_info.value)
            assert "does not manage the commits" not in msg, f"{label}/{op_name}: {msg}"
            assert _list_log_keys(prefix) == [], f"{label}/{op_name} wrote S3 objects: {_list_log_keys(prefix)}"

    # External UC Delta table on S3 with missing `_delta_log/` keeps documented behavior.
    ext_table = _table()
    ext_prefix = f"ext/missing_log_ext_{uuid.uuid4().hex[:8]}/"
    ext_location = f"s3://unity/{ext_prefix.rstrip('/')}"
    with (
        unity_vended_server(
            vended_unity_url,
            mode=sail_mode,
            aws_endpoint=vended_storage.endpoint,
            ambient_credentials=(STORE_USER, STORE_PASSWORD),
            vended_credentials=True,
        ) as remote_ext,
        spark_session_factory(remote_ext) as sessions,
    ):
        session = sessions.create()
        session.sql(f"CREATE TABLE {ext_table} (id INT) USING DELTA LOCATION '{ext_location}'").collect()
        _delete_delta_log(ext_prefix)

        with pytest.raises(Exception, match="cannot change the columns"):
            session.sql(f"REPLACE TABLE {ext_table} (x BIGINT) USING DELTA").collect()
        assert _list_log_keys(ext_prefix) == []

        session.sql("SELECT 7 AS id").write.format("delta").mode("overwrite").saveAsTable(ext_table)
        assert session.sql(f"SELECT id FROM {ext_table}").collect() == [(7,)]
        session.sql(f"DROP TABLE {ext_table}").collect()


def test_cold_shallow_clone_fetches_vended_read_credentials_for_non_cm_managed_delta_table(
    spark: SparkSession,
    sail_mode: SailMode,
    vended_storage: VendedStorage,
    vended_unity_url: str,
):
    """Cold-session `SHALLOW CLONE` from a Unity Catalog managed non-catalog-managed Delta table
    with `vended_credentials = true` must fetch vended READ credentials for the source table,
    while rejecting catalog-coordinated Delta tables with zero `/credentials` RPCs."""
    run_id = uuid.uuid4().hex[:8]
    db = f"vended_clone_{run_id}"
    create_unity_schema(vended_unity_url, db)
    s3_admin = vended_storage.client("s3")
    try:
        tid, stg_loc = stage_unity_table(vended_unity_url, db, "ncm_src")
        _, src_prefix_no_slash = parse_bucket_prefix(stg_loc)
        src_files = build_delta_v0_files(
            catalog_managed=False,
            table_id=None,
            initial_rows={"id": [10, 20], "val": ["x", "y"]},
            data_schema=SCHEMA_ID_VAL,
        )
        upload_files(
            lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b),
            src_prefix_no_slash,
            src_files,
        )
        finalize_unity_managed_delta_table(vended_unity_url, db, "ncm_src", tid, stg_loc)
        src_prefix = f"{src_prefix_no_slash}/"

        spark.sql(f"CREATE TABLE {db}.cm_src (id INT, val STRING) USING DELTA")

        # OSS Unity Catalog v0.7.0 requires `io.unitycatalog.tableId` on `POST /tables` for managed
        # tables; strip it from `properties` on `GET` for `ncm_src` so the test exercises a real
        # UC managed non-catalog-coordinated Delta table while keeping `cm_src` untouched.
        def _strip_ncm_table_id(path: str, data: dict[str, Any]) -> dict[str, Any]:
            if path.endswith((".ncm_src", "/ncm_src")):
                props = data.get("properties")
                if isinstance(props, dict):
                    data["properties"] = {k: v for k, v in props.items() if k.lower() != "io.unitycatalog.tableid"}
            return data

        # Ambient STS credentials cover only the clone destination prefix (zero access to `src_prefix`).
        dst_prefix = f"clone_dst/{run_id}"
        dst_sts = assume_silo_role(
            vended_storage.endpoint,
            "unity",
            dst_prefix,
            writable=True,
            admin_user=STORE_USER,
            admin_password=STORE_PASSWORD,
            region=REGION,
        )
        with (
            unity_rbac_proxy(vended_unity_url, table_response_transform=_strip_ncm_table_id) as proxy,
            unity_vended_server(
                proxy.unity_url,
                mode=sail_mode,
                aws_endpoint=vended_storage.endpoint,
                ambient_credentials=(dst_sts["access_key_id"], dst_sts["secret_access_key"]),
                extra_envs={"AWS_SESSION_TOKEN": dst_sts["session_token"]},
                vended_credentials=True,
            ) as clone_remote,
            spark_session_factory(clone_remote) as sessions,
        ):
            session = sessions.create()
            mark = _mark(vended_storage)
            proxy.clear_requests()

            clone_loc = f"s3://unity/{dst_prefix}/cold"
            session.sql(f"CREATE TABLE delta.`{clone_loc}` SHALLOW CLONE {db}.ncm_src").collect()
            rows = session.sql(f"SELECT id, val FROM delta.`{clone_loc}` ORDER BY id").collect()
            assert [tuple(row) for row in rows] == [(10, "x"), (20, "y")]

            cred_calls = proxy.snapshot_credential_requests()
            assert any("ncm_src" in path and op == "READ" and status == 200 for path, op, status in cred_calls), (
                cred_calls
            )
            issued, sent = _usage(vended_storage, src_prefix, mark)
            assert [actions for _, actions, _ in issued] == [READ]
            vended_read_key = issued[0][0]
            assert vended_read_key != dst_sts["access_key_id"]
            assert sent, f"expected storage requests on {src_prefix}"
            assert {entry[3] for entry in sent} == {vended_read_key}, sent

            # Catalog-coordinated Delta sources must fail before fetching any vended credentials.
            proxy.clear_requests()
            with pytest.raises(Exception, match="catalog-coordinated Delta tables"):
                session.sql(
                    f"CREATE TABLE delta.`s3://unity/{dst_prefix}/cm_rejected` SHALLOW CLONE {db}.cm_src"
                ).collect()
            assert proxy.snapshot_credential_requests() == [], proxy.snapshot_credential_requests()
    finally:
        spark.sql(f"DROP SCHEMA IF EXISTS {db} CASCADE")


def test_s3_path_style_https_s3a_pin_coherence_path_style_access_and_read_write_purpose(
    sail_mode: SailMode,
    vended_storage: VendedStorage,
    vended_unity_url: str,
):
    """Verify path-style `https://s3.<region>.amazonaws.com/unity/...` vended store wrapping across
    driver & worker (`sail_mode`), `s3://` <-> `s3a://` store/pin coherence, `s3.path-style-access`
    bool/string parsing (including without `s3.endpoint`), and `READ_WRITE` credential purpose on writes."""
    db = f"s3_https_{uuid.uuid4().hex[:8]}"
    create_unity_schema(vended_unity_url, db)
    s3_admin = vended_storage.client("s3")

    def _seed_table(tname: str, initial_id: int) -> tuple[str, str]:
        tid, stg_loc = stage_unity_table(vended_unity_url, db, tname)
        _, rel = parse_bucket_prefix(stg_loc)
        files = build_delta_v0_files(
            catalog_managed=False, initial_rows={"id": [initial_id], "val": [tname]}, data_schema=SCHEMA_ID_VAL
        )
        upload_files(lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b), rel, files)
        finalize_unity_managed_delta_table(vended_unity_url, db, tname, tid, stg_loc)
        return stg_loc.rstrip("/"), rel.strip("/")

    _, rel_https = _seed_table("t_https", 100)
    _, rel_ds = _seed_table("t_dualstack", 150)
    loc_ps_true_b, _ = _seed_table("t_ps_true_bool", 201)
    loc_ps_true_s, _ = _seed_table("t_ps_true_str", 202)
    loc_ps_false_b, _ = _seed_table("t_ps_false_bool", 203)
    loc_ps_false_no_ep, _ = _seed_table("t_ps_false_no_ep", 204)

    loc_https = f"https://s3.{REGION}.amazonaws.com/unity/{rel_https}"
    loc_ds = f"https://s3.dualstack.{REGION}.amazonaws.com/unity/{rel_ds}"
    sts_https = assume_silo_role(
        vended_storage.endpoint,
        "unity",
        rel_https,
        writable=True,
        admin_user=STORE_USER,
        admin_password=STORE_PASSWORD,
        region=REGION,
    )
    sts_ds = assume_silo_role(
        vended_storage.endpoint,
        "unity",
        rel_ds,
        writable=True,
        admin_user=STORE_USER,
        admin_password=STORE_PASSWORD,
        region=REGION,
    )
    sts_bucket_ro = assume_silo_role(
        vended_storage.endpoint,
        "unity",
        "",
        writable=False,
        admin_user=STORE_USER,
        admin_password=STORE_PASSWORD,
        region=REGION,
    )

    def _table_tx(path: str, data: dict[str, Any]) -> dict[str, Any]:
        if path.endswith((".t_https", "/t_https")):
            return rewrite_table_location(data, loc_https)
        if path.endswith((".t_dualstack", "/t_dualstack")):
            return rewrite_table_location(data, loc_ds)
        return data

    def _cred_tx(path: str, op: str, status: int, body: bytes) -> tuple[int, bytes]:
        eff_op = op or "READ"
        if "/t_https/" in path:
            # Cross-scheme `s3a://unity/<rel_https>` covers `https://s3.<region>.amazonaws.com/unity/<rel_https>`
            # and wins over shallower `s3://unity/` decoy via logical_cloud_cover_depth.
            payload = {
                "storage-credentials": [
                    _s3_cred_entry(
                        "s3://unity",
                        access_key_id="INVALID-SHALLOW-DECOY",
                        secret_access_key="invalid",
                        session_token="invalid",
                        endpoint=vended_storage.endpoint,
                        region=REGION,
                        operation=eff_op,
                        expiration_time_ms=future_ms(),
                    ),
                    _s3_cred_entry(
                        f"s3a://unity/{rel_https}",
                        access_key_id=sts_https["access_key_id"],
                        secret_access_key=sts_https["secret_access_key"],
                        session_token=sts_https["session_token"],
                        endpoint=vended_storage.endpoint,
                        region=REGION,
                        operation=eff_op,
                        expiration_time_ms=sts_https["expiration_ms"],
                    ),
                ]
            }
            return 200, json.dumps(payload).encode("utf-8")
        if "/t_dualstack/" in path:
            payload = {
                "storage-credentials": [
                    _s3_cred_entry(
                        f"s3://unity/{rel_ds}",
                        access_key_id=sts_ds["access_key_id"],
                        secret_access_key=sts_ds["secret_access_key"],
                        session_token=sts_ds["session_token"],
                        endpoint=vended_storage.endpoint,
                        region=REGION,
                        operation=eff_op,
                        expiration_time_ms=sts_ds["expiration_ms"],
                    )
                ]
            }
            return 200, json.dumps(payload).encode("utf-8")
        if "/t_ps_true_bool/" in path:
            payload = {
                "storage-credentials": [
                    _s3_cred_entry(
                        loc_ps_true_b,
                        access_key_id=sts_bucket_ro["access_key_id"],
                        secret_access_key=sts_bucket_ro["secret_access_key"],
                        session_token=sts_bucket_ro["session_token"],
                        endpoint=vended_storage.endpoint,
                        region=REGION,
                        path_style_access=True,
                        operation=eff_op,
                        expiration_time_ms=sts_bucket_ro["expiration_ms"],
                    )
                ]
            }
            return 200, json.dumps(payload).encode("utf-8")
        if "/t_ps_true_str/" in path:
            payload = {
                "storage-credentials": [
                    _s3_cred_entry(
                        loc_ps_true_s,
                        access_key_id=sts_bucket_ro["access_key_id"],
                        secret_access_key=sts_bucket_ro["secret_access_key"],
                        session_token=sts_bucket_ro["session_token"],
                        endpoint=vended_storage.endpoint,
                        region=REGION,
                        path_style_access="true",
                        operation=eff_op,
                        expiration_time_ms=sts_bucket_ro["expiration_ms"],
                    )
                ]
            }
            return 200, json.dumps(payload).encode("utf-8")
        if "/t_ps_false_bool/" in path:
            payload = {
                "storage-credentials": [
                    _s3_cred_entry(
                        loc_ps_false_b,
                        access_key_id=sts_bucket_ro["access_key_id"],
                        secret_access_key=sts_bucket_ro["secret_access_key"],
                        session_token=sts_bucket_ro["session_token"],
                        endpoint="http://s3-vh.invalid:9000",
                        region=REGION,
                        path_style_access=False,
                        operation=eff_op,
                        expiration_time_ms=sts_bucket_ro["expiration_ms"],
                    )
                ]
            }
            return 200, json.dumps(payload).encode("utf-8")
        if "/t_ps_false_no_ep/" in path:
            # Omit both `s3.endpoint` and `client.region`, setting ONLY `"s3.path-style-access": "false"`.
            # `S3Endpoint` must still be constructed so virtual-hosted addressing (`unity.s3-env-vh.invalid`) is used!
            payload = {
                "storage-credentials": [
                    _s3_cred_entry(
                        loc_ps_false_no_ep,
                        access_key_id=sts_bucket_ro["access_key_id"],
                        secret_access_key=sts_bucket_ro["secret_access_key"],
                        session_token=sts_bucket_ro["session_token"],
                        endpoint=None,
                        region=None,
                        path_style_access="false",
                        operation=eff_op,
                        expiration_time_ms=sts_bucket_ro["expiration_ms"],
                    )
                ]
            }
            return 200, json.dumps(payload).encode("utf-8")
        return status, body

    with (
        unity_rbac_proxy(
            vended_unity_url,
            table_response_transform=_table_tx,
            credentials_response_transform=_cred_tx,
        ) as proxy,
        unity_vended_server(
            proxy.unity_url,
            mode=sail_mode,
            aws_endpoint="http://s3-env-vh.invalid:9000",
        ) as remote_s3_https,
        spark_session_factory(remote_s3_https) as sessions,
    ):
        session = sessions.create()
        proxy.clear_requests()

        # 1. Cold INSERT on `t_https` requests `READ_WRITE` credentials and commits through
        #    `BucketPrefixObjectStore` on both driver and worker (`sail_mode`).
        session.sql(f"INSERT INTO {db}.t_https VALUES (101, 'w1')").collect()
        cred_ops = [
            op for path, op, status in proxy.snapshot_credential_requests() if "/t_https/" in path and status == 200
        ]
        assert "READ_WRITE" in cred_ops, cred_ops
        session.sql(f"INSERT INTO {db}.t_https VALUES (102, 'w2')").collect()
        assert session.sql(f"SELECT id, val FROM {db}.t_https ORDER BY id").collect() == [
            (100, "t_https"),
            (101, "w1"),
            (102, "w2"),
        ]
        https_joined = session.sql(
            f"SELECT a.id, b.val FROM delta.`{loc_https}` a JOIN {db}.t_https b ON a.id = b.id ORDER BY a.id"
        ).collect()
        assert [tuple(r) for r in https_joined] == [(100, "t_https"), (101, "w1"), (102, "w2")]

        # Single-statement cross-scheme self-reading append (`https://s3...` catalog table reading `s3a://`)
        # shares the pinned Delta snapshot and records `isBlindAppend: false` in `commitInfo`.
        session.sql(
            f"INSERT INTO {db}.t_https SELECT id + 1000, val FROM delta.`s3a://unity/{rel_https}` WHERE id = 100"
        ).collect()
        v3_body = (
            s3_admin.get_object(Bucket="unity", Key=f"{rel_https}/_delta_log/00000000000000000003.json")["Body"]
            .read()
            .decode("utf-8")
        )
        v3_commit_info = next(
            json.loads(line)["commitInfo"] for line in v3_body.splitlines() if "commitInfo" in json.loads(line)
        )
        assert v3_commit_info["isBlindAppend"] is False
        assert session.sql(f"SELECT id, val FROM {db}.t_https ORDER BY id").collect() == [
            (100, "t_https"),
            (101, "w1"),
            (102, "w2"),
            (1100, "t_https"),
        ]

        # 5-label AWS path-style dualstack HTTPS URL (`https://s3.dualstack.<region>.amazonaws.com/unity/...`)
        # routes to bucket `unity` instead of matching the 5-label S3 Express wildcard.
        assert session.sql(f"SELECT id, val FROM {db}.t_dualstack").collect() == [(150, "t_dualstack")]
        session.sql(f"INSERT INTO {db}.t_dualstack VALUES (151, 'ds_ok')").collect()
        assert session.sql(f"SELECT id, val FROM {db}.t_dualstack ORDER BY id").collect() == [
            (150, "t_dualstack"),
            (151, "ds_ok"),
        ]

        # 2. `s3.path-style-access` = True / "true" succeeds against path-style Silo endpoint, and
        #    `s3://` and `s3a://` paths to that same Delta table share the vended route & snapshot pin!
        assert session.sql(f"SELECT id, val FROM {db}.t_ps_true_bool").collect() == [(201, "t_ps_true_bool")]
        assert session.sql(f"SELECT id, val FROM {db}.t_ps_true_str").collect() == [(202, "t_ps_true_str")]
        s3_uri = loc_ps_true_b
        s3a_uri = loc_ps_true_b.replace("s3://", "s3a://", 1)
        joined = session.sql(
            f"SELECT a.id, b.val FROM delta.`{s3_uri}` a JOIN delta.`{s3a_uri}` b ON a.id = b.id ORDER BY a.id"
        ).collect()
        assert [tuple(r) for r in joined] == [(201, "t_ps_true_bool")]

        # 3. `s3.path-style-access` = False / "false" (with or without `s3.endpoint`) activates
        #    virtual-hosted `{bucket}.{domain}` addressing!
        with pytest.raises(Exception, match=r"(?i)unity\.s3-vh\.invalid"):
            session.sql(f"SELECT id, val FROM {db}.t_ps_false_bool").collect()
        with pytest.raises(Exception, match=r"(?i)unity\.s3-env-vh\.invalid"):
            session.sql(f"SELECT id, val FROM {db}.t_ps_false_no_ep").collect()


def test_cold_optimize_and_vacuum_read_write_purpose_and_501_ambient_fallback(
    spark: SparkSession,
    sail_mode: SailMode,
    vended_storage: VendedStorage,
    vended_unity_url: str,
):
    """Cold `OPTIMIZE` and `VACUUM` request `READ_WRITE` credentials in a single RPC (no prior `READ` RPC),
    and fall back to ambient S3 write credentials when Unity Catalog returns 501 for `READ_WRITE`."""
    s3_admin = vended_storage.client("s3")

    def _seed_managed_table() -> str:
        qualified = _table()
        schema, tname = qualified.split(".", 1)
        tid, stg_loc = stage_unity_table(vended_unity_url, schema, tname)
        _, rel = parse_bucket_prefix(stg_loc)
        files = build_delta_v0_files(catalog_managed=False, initial_rows=None, data_schema=SCHEMA_ID_VAL)
        upload_files(lambda k, b: s3_admin.put_object(Bucket="unity", Key=k, Body=b), rel, files)
        finalize_unity_managed_delta_table(vended_unity_url, schema, tname, tid, stg_loc)
        return qualified

    tbl_vended = _seed_managed_table()
    spark.sql(f"INSERT INTO {tbl_vended} VALUES (1, 'a')")
    spark.sql(f"INSERT INTO {tbl_vended} VALUES (2, 'b')")

    # 1. Vended `READ_WRITE` = 200 (zero ambient credentials): cold OPTIMIZE and cold VACUUM each
    #    issue a single `READ_WRITE` credential request with zero redundant `READ` requests.
    with (
        unity_rbac_proxy(vended_unity_url) as proxy_rw,
        unity_vended_server(proxy_rw.unity_url, mode=sail_mode, aws_endpoint=vended_storage.endpoint) as remote_rw,
        spark_session_factory(remote_rw) as sessions_rw,
    ):
        opt_sess = sessions_rw.create()
        proxy_rw.clear_requests()
        opt_sess.sql(f"OPTIMIZE {tbl_vended}").collect()
        opt_ops = [op for _, op, st in proxy_rw.snapshot_credential_requests() if st == 200]
        assert opt_ops == ["READ_WRITE"], opt_ops

        vac_sess = sessions_rw.create()
        vac_sess.sql("SET spark.databricks.delta.retentionDurationCheck.enabled = false").collect()
        proxy_rw.clear_requests()
        vac_sess.sql(f"VACUUM {tbl_vended} RETAIN 0 HOURS").collect()
        vac_ops = [op for _, op, st in proxy_rw.snapshot_credential_requests() if st == 200]
        assert vac_ops == ["READ_WRITE"], vac_ops
        assert vac_sess.sql(f"SELECT id, val FROM {tbl_vended} ORDER BY id").collect() == [(1, "a"), (2, "b")]

    # 2. Split-RBAC `READ_WRITE` = 501, `READ` = 200 with valid ambient S3 write credentials:
    #    cold OPTIMIZE and cold VACUUM fall back cleanly and preserve table data.
    tbl_split = _seed_managed_table()
    spark.sql(f"INSERT INTO {tbl_split} VALUES (10, 'x')")
    spark.sql(f"INSERT INTO {tbl_split} VALUES (20, 'y')")

    with (
        unity_rbac_proxy(vended_unity_url, read_write_override=_NOT_IMPLEMENTED_501) as proxy_501,
        unity_vended_server(
            proxy_501.unity_url,
            mode=sail_mode,
            aws_endpoint=vended_storage.endpoint,
            ambient_credentials=(STORE_USER, STORE_PASSWORD),
        ) as remote_501,
        spark_session_factory(remote_501) as sessions_501,
    ):
        opt_sess_501 = sessions_501.create()
        proxy_501.clear_requests()
        opt_sess_501.sql(f"OPTIMIZE {tbl_split}").collect()
        opt_calls_501 = [(op, st) for _, op, st in proxy_501.snapshot_credential_requests()]
        assert ("READ_WRITE", 501) in opt_calls_501, opt_calls_501
        assert ("READ", 200) in opt_calls_501, opt_calls_501

        vac_sess_501 = sessions_501.create()
        vac_sess_501.sql("SET spark.databricks.delta.retentionDurationCheck.enabled = false").collect()
        proxy_501.clear_requests()
        vac_sess_501.sql(f"VACUUM {tbl_split} RETAIN 0 HOURS").collect()
        vac_calls_501 = [(op, st) for _, op, st in proxy_501.snapshot_credential_requests()]
        assert ("READ_WRITE", 501) in vac_calls_501, vac_calls_501
        assert ("READ", 200) in vac_calls_501, vac_calls_501
        assert vac_sess_501.sql(f"SELECT id, val FROM {tbl_split} ORDER BY id").collect() == [(10, "x"), (20, "y")]
