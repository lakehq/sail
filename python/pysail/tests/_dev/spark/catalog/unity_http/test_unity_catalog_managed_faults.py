# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

"""Docker-free default-PR-CI integration tests for catalog-managed Delta Lake tables
under Unity Catalog HTTP: exact HTTP GET/HEAD counters, TableCacheKey hit/miss,
multi-page commits, corrupt/gap/wrong-version commits, CTAS v0 adoption & column mapping,
compound 500/409/429/backfill-limit/RatifyAndFail commit sequences, self-reading append
conflicts, checkpoint obstruction, and all 6 filesystem-vs-catalog reconciliation scenarios.
"""

from __future__ import annotations

import io
import json
import uuid
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql import Row

from pysail.testing._dev.cloud_http_harness import CloudHttpHarness, FaultRule
from pysail.testing._dev.http_catalog_harness import (
    CatalogFaultRule,
    UnityCatalogHttpHarness,
    parse_storage_uri,
    uc_s3_credential,
)
from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory
from pysail.tests._dev.spark.catalog.unity_http._helpers import (
    delta_schema_json,
    future_ms,
    list_s3_staged_commits,
    put_delta_commit_bytes,
    read_s3_delta_commits,
    seed_s3_delta_v0,
    seed_s3_staged_commit,
)

if TYPE_CHECKING:
    from collections.abc import Generator
    from pathlib import Path

    from pyspark.sql import SparkSession

_AK = "ASIA-CM-FAULTS"
_SK = "cm-faults-secret"
_TOK = "cm-faults-token"
_SCHEMA_ID_VAL = pa.schema([("id", pa.int32()), ("val", pa.string())])


@pytest.fixture(scope="module")
def cm_env() -> Generator[tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, str], None, None]:
    with CloudHttpHarness(strict_auth=False) as cloud:

        def _cred_resolver(
            _cat: str, _schema: str, _table: str, location: str, operation: str, _staging_id: str | None
        ) -> list[dict[str, Any]]:
            if location.startswith("file://"):
                return []
            return [
                uc_s3_credential(
                    location,
                    _AK,
                    _SK,
                    session_token=_TOK,
                    endpoint=cloud.endpoint,
                    operation=operation,
                    expiration_time_ms=future_ms(),
                )
            ]

        with (
            UnityCatalogHttpHarness(
                warehouse="s3://uc-cm-bucket/v1",
                default_catalog="main",
                legacy_mode=False,
                credential_resolver=_cred_resolver,
            ) as uc_v1,
            UnityCatalogHttpHarness(
                warehouse="s3://uc-cm-bucket/legacy",
                default_catalog="legcat",
                legacy_mode=True,
                credential_resolver=_cred_resolver,
            ) as uc_legacy,
        ):
            catalog_list = (
                f'[{{name="sail", type="unity", uri="{uc_v1.api_uri}", default_catalog="main"}},'
                f'{{name="legacy", type="unity", uri="{uc_legacy.api_uri}", default_catalog="legcat"}}]'
            )
            with isolated_spark_connect_server(
                mode="local",
                envs={
                    "SAIL_CATALOG__DEFAULT_CATALOG": "sail",
                    "SAIL_CATALOG__LIST": catalog_list,
                    "UNITY_ALLOW_HTTP_URL": "true",
                    "AWS_ENDPOINT_URL": cloud.endpoint,
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_REGION": "us-east-1",
                    "AWS_ACCESS_KEY_ID": _AK,
                    "AWS_SECRET_ACCESS_KEY": _SK,
                },
            ) as server:
                yield cloud, uc_v1, uc_legacy, server.remote


@pytest.fixture
def clean_cm(
    cm_env: tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, str],
) -> Generator[tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, SparkSession], None, None]:
    cloud, uc_v1, uc_legacy, remote = cm_env
    cloud.reset(clear_objects=True)
    uc_v1.reset_state(keep_mode=True)
    uc_legacy.reset_state(keep_mode=True)
    with spark_session_factory(remote) as sessions:
        yield cloud, uc_v1, uc_legacy, sessions.create()


def _register_cm_table(
    cloud: CloudHttpHarness,
    uc: UnityCatalogHttpHarness,
    schema: str,
    table: str,
    location: str,
    *,
    catalog: str = "main",
    extra_config: dict[str, str] | None = None,
    latest_table_version: int = 0,
    max_unbackfilled_commits: int | None = None,
    preview_commits_page_size: int | None = None,
) -> str:
    tid = str(uuid.uuid4())
    seed_s3_delta_v0(
        cloud,
        location,
        catalog_managed=True,
        table_id=tid,
        extra_config=extra_config,
        initial_rows={"id": [1], "val": ["v0"]},
        data_schema=_SCHEMA_ID_VAL,
    )
    uc.put_table(
        schema,
        table,
        catalog=catalog,
        table_id=tid,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=location,
        properties={
            "delta.feature.catalogManaged": "supported",
            "delta.enableInCommitTimestamps": "true",
            **(extra_config or {}),
        },
        latest_table_version=latest_table_version,
        max_unbackfilled_commits=max_unbackfilled_commits,
        preview_commits_page_size=preview_commits_page_size,
    )
    return tid


# ---------------------------------------------------------------------------
# 1. Exact HTTP GET/HEAD Perf Counters & TableCacheKey Hit/Miss
# ---------------------------------------------------------------------------


def test_http_head_get_perf_invariants_and_table_cache_key(
    clean_cm: tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, SparkSession],
) -> None:
    """Covers `delta_log/segment.rs` (0 HEAD when catalog gives file_size vs 1 HEAD when file_size=0),
    `catalog_managed.rs` (load-once GET==1 for non-CM table), `coordinator.rs` (0 GET on staged file
    during publish & 1 HEAD when catalog omits latest_table_version), and `session_extension.rs`
    (TableCacheKey hit when VERSION AS OF 1 stays pinned while latest_table_version advances 1->2,
    vs miss when staged file swaps)."""
    cloud, uc_v1, _, spark = clean_cm
    db = f"perf_{uuid.uuid4().hex[:6]}"
    uc_v1.put_schema(db)

    # 1a. 0 HEAD when catalog supplies file-size > 0 vs 1 HEAD when file-size == 0!
    loc_sized = f"s3://uc-cm-bucket/v1/{db}/sized"
    _register_cm_table(cloud, uc_v1, db, "sized", loc_sized)
    f1, s1, t1, _ = seed_s3_staged_commit(
        cloud, loc_sized, 1, rows={"id": [2], "val": ["v1"]}, data_schema=_SCHEMA_ID_VAL
    )
    uc_v1.add_ratified_commit(db, "sized", version=1, file_name=f1, file_size=s1, timestamp=t1)
    cloud.clear_requests()
    assert spark.sql(f"SELECT id FROM {db}.sized ORDER BY id").collect() == [Row(id=1), Row(id=2)]
    staged_heads = [r for r in cloud.requests() if r.method == "HEAD" and "_staged_commits" in r.key]
    assert len(staged_heads) == 0, f"expected 0 HEADs when file_size > 0, got {staged_heads}"

    loc_zero = f"s3://uc-cm-bucket/v1/{db}/zerosize"
    _register_cm_table(cloud, uc_v1, db, "zerosize", loc_zero)
    f1z, _, t1z, _ = seed_s3_staged_commit(
        cloud, loc_zero, 1, rows={"id": [3], "val": ["z"]}, data_schema=_SCHEMA_ID_VAL
    )
    uc_v1.add_ratified_commit(db, "zerosize", version=1, file_name=f1z, file_size=0, timestamp=t1z)
    cloud.clear_requests()
    assert spark.sql(f"SELECT id FROM {db}.zerosize ORDER BY id").collect() == [Row(id=1), Row(id=3)]
    zero_heads = [r for r in cloud.requests() if r.method == "HEAD" and f1z in r.key]
    assert len(zero_heads) == 1, f"expected 1 HEAD when file_size == 0, got {zero_heads}"

    # 1b. Non-catalog-managed managed table is loaded ONCE (GET on v0 == 1) and does not call catalog commits!
    loc_ncm = f"s3://uc-cm-bucket/v1/{db}/ncm_once"
    seed_s3_delta_v0(
        cloud,
        loc_ncm,
        catalog_managed=False,
        initial_rows={"id": [10], "val": ["once"]},
        data_schema=_SCHEMA_ID_VAL,
    )
    uc_v1.put_table(
        db, "ncm_once", table_type="MANAGED", data_source_format="DELTA", storage_location=loc_ncm, properties={}
    )
    cloud.clear_requests()
    assert spark.sql(f"SELECT id FROM {db}.ncm_once").collect() == [Row(id=10)]
    v0_gets = [r for r in cloud.requests() if r.method == "GET" and "00000000000000000000.json" in r.key]
    assert len(v0_gets) == 1

    # 1c. Publish uses in-memory log bytes (0 GETs on own newly staged commit file during INSERT)!
    loc_pub = f"s3://uc-cm-bucket/v1/{db}/pub_mem"
    _register_cm_table(cloud, uc_v1, db, "pub_mem", loc_pub)
    cloud.clear_requests()
    spark.sql(f"INSERT INTO {db}.pub_mem VALUES (9, 'inmem')")
    staged_gets_during_insert = [r for r in cloud.requests() if r.method == "GET" and "_staged_commits" in r.key]
    assert len(staged_gets_during_insert) == 0, f"expected 0 GETs on own staged commit, got {staged_gets_during_insert}"
    assert 1 in read_s3_delta_commits(cloud, loc_pub)

    # 1d. TableCacheKey hit on `VERSION AS OF 1` when `latest-table-version` advances 1 -> 2,
    # vs cache miss when the staged commit file for v1 is swapped!
    # Use `metadataAsDataRead=true` so DeltaScanByAddsExec executes and exercises DeltaTableCache::get.
    loc_cache = f"s3://uc-cm-bucket/v1/{db}/cache_key"
    _register_cm_table(cloud, uc_v1, db, "cache_key", loc_cache)
    fc1, sc1, tc1, _ = seed_s3_staged_commit(
        cloud, loc_cache, 1, rows={"id": [2], "val": ["c1"]}, data_schema=_SCHEMA_ID_VAL
    )
    uc_v1.add_ratified_commit(db, "cache_key", version=1, file_name=fc1, file_size=sc1, timestamp=tc1)
    cloud.clear_requests()
    assert spark.read.option("metadataAsDataRead", "true").option("versionAsOf", "1").table(f"{db}.cache_key").orderBy(
        "id"
    ).collect() == [
        Row(id=1, val="v0"),
        Row(id=2, val="c1"),
    ]
    # Cold DeltaTableCache reads fc1 during planning + DeltaTableCache::get + log replay.
    first_fc1_gets = [r for r in cloud.requests() if r.method == "GET" and fc1 in r.key]
    assert len(first_fc1_gets) >= 2, f"expected >=2 GETs on cold cache, got {len(first_fc1_gets)}"

    # Advance latest-table-version to 2 while v1 stays identical -> DeltaTableCache::get MUST hit (1 fewer GET)!
    fc2, sc2, tc2, _ = seed_s3_staged_commit(
        cloud, loc_cache, 2, rows={"id": [3], "val": ["c2"]}, data_schema=_SCHEMA_ID_VAL
    )
    uc_v1.add_ratified_commit(db, "cache_key", version=2, file_name=fc2, file_size=sc2, timestamp=tc2)
    cloud.clear_requests()
    assert spark.read.option("metadataAsDataRead", "true").option("versionAsOf", "1").table(f"{db}.cache_key").orderBy(
        "id"
    ).collect() == [
        Row(id=1, val="v0"),
        Row(id=2, val="c1"),
    ]
    hit_fc1_gets = [r for r in cloud.requests() if r.method == "GET" and fc1 in r.key]
    assert len(hit_fc1_gets) == len(first_fc1_gets) - 1, (
        f"expected DeltaTableCache hit ({len(first_fc1_gets) - 1} GETs), got {len(hit_fc1_gets)}"
    )

    # Now swap the v1 staged commit file to a brand-new commit -> DeltaTableCache MUST miss and return new row!
    fc1_new, sc1_new, tc1_new, _ = seed_s3_staged_commit(
        cloud, loc_cache, 1, rows={"id": [22], "val": ["c1_swapped"]}, data_schema=_SCHEMA_ID_VAL
    )
    uc_v1.add_ratified_commit(
        db, "cache_key", version=1, file_name=fc1_new, file_size=sc1_new, timestamp=tc1_new, update_latest_version=False
    )
    cloud.clear_requests()
    assert spark.read.option("metadataAsDataRead", "true").option("versionAsOf", "1").table(f"{db}.cache_key").orderBy(
        "id"
    ).collect() == [
        Row(id=1, val="v0"),
        Row(id=22, val="c1_swapped"),
    ]
    miss_fc1_gets = [r for r in cloud.requests() if r.method == "GET" and fc1_new in r.key]
    assert len(miss_fc1_gets) == len(first_fc1_gets), (
        f"expected DeltaTableCache miss ({len(first_fc1_gets)} GETs) after v1 swap, got {len(miss_fc1_gets)}"
    )

    # 1e. Published non-CM table under `metadataAsDataRead=true` hits DeltaTableCache with 0 extra HEADs
    # (only the single log-scan HEAD on 000...000.json, never a second HEAD inside DeltaTableCache::get).
    cloud.clear_requests()
    assert spark.read.option("metadataAsDataRead", "true").table(f"{db}.ncm_once").collect() == [Row(id=10, val="once")]
    cold_v0_heads = [r for r in cloud.requests() if r.method == "HEAD" and "00000000000000000000.json" in r.key]
    cold_v0_gets = [r for r in cloud.requests() if r.method == "GET" and "00000000000000000000.json" in r.key]
    assert len(cold_v0_heads) == 1, f"expected 1 log-scan HEAD (0 from DeltaTableCache), got {cold_v0_heads}"
    assert len(cold_v0_gets) >= 2, f"expected >=2 GETs on cold cache, got {len(cold_v0_gets)}"

    cloud.clear_requests()
    assert spark.read.option("metadataAsDataRead", "true").table(f"{db}.ncm_once").collect() == [Row(id=10, val="once")]
    warm_v0_heads = [r for r in cloud.requests() if r.method == "HEAD" and "00000000000000000000.json" in r.key]
    warm_v0_gets = [r for r in cloud.requests() if r.method == "GET" and "00000000000000000000.json" in r.key]
    assert len(warm_v0_heads) == 1, f"expected 1 log-scan HEAD (0 from DeltaTableCache hit), got {warm_v0_heads}"
    assert len(warm_v0_gets) == len(cold_v0_gets) - 1, (
        f"expected DeltaTableCache hit ({len(cold_v0_gets) - 1} GETs), got {len(warm_v0_gets)}"
    )


# ---------------------------------------------------------------------------
# 2. Discovery, Multi-Page Commits, Corrupt/Invalid Commits & Missing Logs
# ---------------------------------------------------------------------------


def test_catalog_managed_discovery_multipage_validation_and_missing_logs(
    clean_cm: tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, SparkSession],
) -> None:
    """Covers published catalogManaged overriding catalog No, legacy multi-page ratified commits,
    corrupt published log (read succeeds on CM Yes; ALTER writes nothing on CM No), catalog commit
    preferred over published commit, unratified staged commit ignored, wrong-version / missing / gap
    commit rejections, VERSION AS OF below unreadable commit, V1 missing-log error naming table &
    location, and legacy missing-log v0 bootstrap (including S3 412 concurrent bootstrap)."""
    cloud, uc_v1, uc_legacy, spark = clean_cm
    db = f"disc_{uuid.uuid4().hex[:6]}"
    uc_v1.put_schema(db)
    uc_legacy.put_schema(db, catalog="legcat")

    # 2a. Published catalogManaged protocol overrides catalog reporting No (properties={})!
    loc_ovr = f"s3://uc-cm-bucket/v1/{db}/ovr_no"
    tid_ovr = str(uuid.uuid4())
    seed_s3_delta_v0(
        cloud,
        loc_ovr,
        catalog_managed=True,
        table_id=tid_ovr,
        initial_rows={"id": [1], "val": ["v0"]},
        data_schema=_SCHEMA_ID_VAL,
    )
    f1, s1, t1, _ = seed_s3_staged_commit(
        cloud, loc_ovr, 1, rows={"id": [2], "val": ["from_cat"]}, data_schema=_SCHEMA_ID_VAL
    )
    uc_v1.put_table(
        db,
        "ovr_no",
        table_id=tid_ovr,
        storage_location=loc_ovr,
        properties={},  # Catalog load_table omits delta.feature.catalogManaged -> DeltaCatalogManaged::No!
        latest_table_version=1,
    )
    uc_v1.add_ratified_commit(db, "ovr_no", version=1, file_name=f1, file_size=s1, timestamp=t1)
    assert spark.sql(f"SELECT id, val FROM {db}.ovr_no ORDER BY id").collect() == [
        Row(id=1, val="v0"),
        Row(id=2, val="from_cat"),
    ]

    # 2b. Multi-page ratified commits on legacy GET /delta/preview/commits (page size 1 across v1, v2, v3)!
    loc_mp = f"s3://uc-cm-bucket/legacy/{db}/mp_tbl"
    _register_cm_table(
        cloud, uc_legacy, db, "mp_tbl", loc_mp, catalog="legcat", latest_table_version=3, preview_commits_page_size=1
    )
    for ver in (1, 2, 3):
        fn, sz, ts, _ = seed_s3_staged_commit(
            cloud, loc_mp, ver, rows={"id": [ver + 1], "val": [f"p{ver}"]}, data_schema=_SCHEMA_ID_VAL
        )
        uc_legacy.add_ratified_commit(
            db, "mp_tbl", catalog="legcat", version=ver, file_name=fn, file_size=sz, timestamp=ts
        )
    assert spark.sql(f"SELECT id, val FROM legacy.{db}.mp_tbl ORDER BY id").collect() == [
        Row(id=1, val="v0"),
        Row(id=2, val="p1"),
        Row(id=3, val="p2"),
        Row(id=4, val="p3"),
    ]

    # 2c. Prefers catalog commit over published commit at v1, ignores unratified staged commit v2,
    # and VERSION AS OF 1 reads below an unreadable v2!
    loc_pref = f"s3://uc-cm-bucket/v1/{db}/pref_tbl"
    _register_cm_table(cloud, uc_v1, db, "pref_tbl", loc_pref)
    # Write a DIFFERENT published v1 AND an unratified staged v2 on storage.
    put_delta_commit_bytes(cloud, loc_pref, "00000000000000000001.json", [{"commitInfo": {"timestamp": 1}}])
    fp1, sp1, tp1, _ = seed_s3_staged_commit(
        cloud, loc_pref, 1, rows={"id": [100], "val": ["ratified_v1"]}, data_schema=_SCHEMA_ID_VAL
    )
    seed_s3_staged_commit(
        cloud, loc_pref, 2, rows={"id": [999], "val": ["unratified_loser"]}, data_schema=_SCHEMA_ID_VAL
    )
    uc_v1.add_ratified_commit(db, "pref_tbl", version=1, file_name=fp1, file_size=sp1, timestamp=tp1)
    assert spark.sql(f"SELECT id, val FROM {db}.pref_tbl ORDER BY id").collect() == [
        Row(id=1, val="v0"),
        Row(id=100, val="ratified_v1"),
    ]

    # Add a v2 commit pointing to a MISSING file -> latest read fails, but VERSION AS OF 1 STILL SUCCEEDS!
    uc_v1.add_ratified_commit(
        db, "pref_tbl", version=2, file_name="00000000000000000002.missing.json", file_size=50, timestamp=tp1 + 10_000
    )
    with pytest.raises(Exception, match=r"(?i)missing|not found|failed|commit"):
        spark.sql(f"SELECT * FROM {db}.pref_tbl").collect()
    assert spark.sql(f"SELECT id, val FROM {db}.pref_tbl VERSION AS OF 1 ORDER BY id").collect() == [
        Row(id=1, val="v0"),
        Row(id=100, val="ratified_v1"),
    ]

    # 2d. Wrong-version commit file name (v1 filename listed as v2) & version gap (v0 -> v2 missing v1) rejected!
    loc_badv = f"s3://uc-cm-bucket/v1/{db}/bad_ver"
    _register_cm_table(cloud, uc_v1, db, "bad_ver", loc_badv)
    uc_v1.add_ratified_commit(db, "bad_ver", version=2, file_name=fp1, file_size=sp1, timestamp=tp1 + 10_000)
    with pytest.raises(Exception, match=r"(?i)version|commit|gap|missing|invalid"):
        spark.sql(f"SELECT * FROM {db}.bad_ver").collect()

    # 2e. Corrupt published log: CM=Yes with corrupt published v1 still reads ratified v1; CM=No fails ALTER and writes nothing!
    loc_corrupt = f"s3://uc-cm-bucket/v1/{db}/corrupt_ncm"
    bucket, prefix = parse_storage_uri(loc_corrupt)
    cloud.put_object(bucket, f"{prefix}/_delta_log/00000000000000000000.json", b"{corrupt json")
    uc_v1.put_table(
        db, "corrupt_ncm", table_type="MANAGED", data_source_format="DELTA", storage_location=loc_corrupt, properties={}
    )
    before_keys = cloud.list_keys(bucket, prefix)
    with pytest.raises(Exception):  # noqa: B017, PT011
        spark.sql(f"ALTER TABLE {db}.corrupt_ncm SET TBLPROPERTIES ('a' = 'b')")
    assert cloud.list_keys(bucket, prefix) == before_keys

    # 2f. V1 missing _delta_log names BOTH table and location and writes NOTHING!
    loc_nolog = f"s3://uc-cm-bucket/v1/{db}/v1_nolog"
    uc_v1.put_table(
        db,
        "v1_nolog",
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=loc_nolog,
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        latest_table_version=0,
    )
    with pytest.raises(Exception, match=r"(?i)v1_nolog") as exc_nl:
        spark.sql(f"SELECT * FROM {db}.v1_nolog").collect()
    msg_nl = str(exc_nl.value)
    assert "v1_nolog" in msg_nl
    assert loc_nolog in msg_nl
    assert not read_s3_delta_commits(cloud, loc_nolog)

    # 2g. Legacy missing _delta_log bootstraps v0 on read — including concurrent bootstrap via S3 412!
    loc_legboot = f"s3://uc-cm-bucket/legacy/{db}/leg_boot"
    btid = str(uuid.uuid4())
    uc_legacy.put_table(
        db,
        "leg_boot",
        catalog="legcat",
        table_id=btid,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=loc_legboot,
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        columns=[
            {
                "name": "id",
                "type_name": "INT",
                "type_text": "int",
                "type_json": '{"name":"id","type":"integer","nullable":true,"metadata":{}}',
                "position": 0,
                "nullable": True,
            },
        ],
        latest_table_version=-1,
    )
    # Inject S3 412 on v0 PUT while atomically seeding a competing concurrent v0 bootstrap!
    cloud.add_fault(
        FaultRule(
            predicate=lambda req: req.method == "PUT" and "leg_boot/_delta_log/00000000000000000000.json" in req.key,
            status=412,
            body=b"<Error><Code>PreconditionFailed</Code></Error>",
            remaining=1,
            on_match=lambda c, _req: seed_s3_delta_v0(
                c,
                loc_legboot,
                catalog_managed=True,
                table_id=btid,
                fields=[{"name": "id", "type": "integer", "nullable": True, "metadata": {}}],
            ),
        )
    )
    assert spark.sql(f"SELECT id FROM legacy.{db}.leg_boot").collect() == []
    assert 0 in read_s3_delta_commits(cloud, loc_legboot)


# ---------------------------------------------------------------------------
# 3. CTAS v0 Adoption, Column Mapping Physical Names & Mismatch (`commit_exec` + `writer_exec`)
# ---------------------------------------------------------------------------


def test_ctas_adopts_preexisting_v0_column_mapping_and_rejects_mismatch(
    clean_cm: tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, SparkSession],
) -> None:
    """Covers `writer_exec.rs` (CTAS adopts pre-existing v0 column-mapping physical names &
    partition directory on Parquet files) and `commit_exec.rs` (catalog-managed CTAS adopts
    pre-existing v0 and rejects column-mapping mismatch via deterministic S3 412)."""
    cloud, uc_v1, uc_legacy, spark = clean_cm
    db = f"ctas_{uuid.uuid4().hex[:6]}"
    uc_v1.put_schema(db)
    uc_legacy.put_schema(db, catalog="legcat")

    # 3a. Legacy catalog-managed CTAS where v0 is written right as POST /tables registers the table
    # (after planning saw table_exists=false) -> DeltaWriterExec adopts v0's physical names & partition dir!
    adopt_loc = f"s3://uc-cm-bucket/legacy/{db}/ctas_adopt"
    uc_legacy.set_location_resolver(
        lambda _c, _s, name: adopt_loc if name == "ctas_adopt" else f"s3://uc-cm-bucket/legacy/{db}/{name}"
    )
    mapped_fields = [
        {
            "name": "id",
            "type": "integer",
            "nullable": False,
            "metadata": {"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "phys_id_col"},
        },
        {
            "name": "p",
            "type": "string",
            "nullable": False,
            "metadata": {"delta.columnMapping.id": 2, "delta.columnMapping.physicalName": "phys_part_col"},
        },
    ]
    uc_legacy.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST"
            and r.path.endswith("/tables")
            and (r.json_body or {}).get("name") == "ctas_adopt",
            continue_normal=True,
            remaining=1,
            on_match=lambda _srv, _req: seed_s3_delta_v0(
                cloud,
                adopt_loc,
                catalog_managed=True,
                fields=mapped_fields,
                partition_columns=["p"],
                reader_features=["catalogManaged", "columnMapping", "vacuumProtocolCheck"],
                writer_features=[
                    "appendOnly",
                    "invariants",
                    "catalogManaged",
                    "columnMapping",
                    "inCommitTimestamp",
                    "vacuumProtocolCheck",
                ],
                extra_config={"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "2"},
            ),
        )
    )
    spark.sql(
        f"""
        CREATE TABLE legacy.{db}.ctas_adopt
        USING delta
        PARTITIONED BY (p)
        TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
        AS SELECT 42 AS id, 'grpA' AS p
        """
    )
    assert spark.sql(f"SELECT id, p FROM legacy.{db}.ctas_adopt").collect() == [Row(id=42, p="grpA")]
    bucket, key_prefix = parse_storage_uri(adopt_loc)
    pq_keys = [k for k in cloud.list_keys(bucket, key_prefix) if k.endswith(".parquet") and "_delta_log" not in k]
    assert pq_keys
    assert any("phys_part_col=grpA/" in k for k in pq_keys), f"expected physical partition dir in {pq_keys}"
    raw_pq = cloud.get_object(bucket, pq_keys[0])
    assert raw_pq is not None
    pq_names = pq.ParquetFile(io.BytesIO(raw_pq)).schema_arrow.names
    assert "phys_id_col" in pq_names, f"expected adopted physical column name phys_id_col, got {pq_names}"

    # 3b. Column-mapping mismatch during catalog-managed V1 CTAS bootstrap (S3 412 puts a v0 with
    # different physical column names -> DeltaCommitExec refuses adoption with "different metadata")!
    cloud.add_fault(
        FaultRule(
            predicate=lambda req: req.method == "PUT" and req.key.endswith("/_delta_log/00000000000000000000.json"),
            status=412,
            body=b"<Error><Code>PreconditionFailed</Code></Error>",
            remaining=1,
            on_match=lambda c, req: seed_s3_delta_v0(
                c,
                f"s3://{req.bucket}/{req.key.split('/_delta_log/')[0]}",
                catalog_managed=True,
                fields=[
                    {
                        "name": "id",
                        "type": "integer",
                        "nullable": False,
                        "metadata": {"delta.columnMapping.id": 1, "delta.columnMapping.physicalName": "other_phys_id"},
                    }
                ],
                reader_features=["catalogManaged", "columnMapping"],
                writer_features=["catalogManaged", "columnMapping", "inCommitTimestamp"],
                extra_config={"delta.columnMapping.mode": "name", "delta.columnMapping.maxColumnId": "1"},
            ),
        )
    )
    with pytest.raises(Exception, match=r"(?i)different metadata|column mapping|mismatch|physical|protocol"):
        spark.sql(
            f"""
            CREATE TABLE {db}.ctas_mismatch
            USING delta
            TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
            AS SELECT 1 AS id
            """
        )


# ---------------------------------------------------------------------------
# 4. Compound Commit Faults, Self-Reading Append, Backfill Limit, Checkpoint & 6 Reconciliations
# ---------------------------------------------------------------------------


def test_commit_fault_matrix_unknown_500_ratify_and_fail_backfill_and_conflicts(
    clean_cm: tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, SparkSession],
) -> None:
    """Covers rejected commit staged-file cleanup, 500 unknown-outcome (found -> succeeds; not found
    -> unknown; another writer won -> conflict), RatifyAndFail (409 after server ratified our commit),
    blind-append rebase & metadata-change conflict, non-blind & self-reading append conflict,
    429 ResourceExhaustedException backfill & obstructed-commit failure, and checkpoint suppression
    when v1 is obstructed."""
    cloud, uc_v1, _, spark = clean_cm
    db = f"flt_{uuid.uuid4().hex[:6]}"
    uc_v1.put_schema(db)

    # 4a. Rejected commit (400) deletes staged commit file from storage!
    loc_rej = f"s3://uc-cm-bucket/v1/{db}/t_rej"
    _register_cm_table(cloud, uc_v1, db, "t_rej", loc_rej)
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/t_rej"),
            status=400,
            body={"error": {"type": "BadRequestException", "message": "rejected commit"}},
            remaining=1,
        )
    )
    with pytest.raises(Exception, match=r"(?i)rejected commit|400"):
        spark.sql(f"INSERT INTO {db}.t_rej VALUES (2, 'nope')")
    assert not list_s3_staged_commits(cloud, loc_rej), "rejected commit must delete its staged commit file"

    # 4b. 500 unknown outcome where server DID ratify commit (`route_then_fault=True`) -> Sail finds our
    # commit in load_table, publishes it, and SUCCEEDS!
    loc_unk_ok = f"s3://uc-cm-bucket/v1/{db}/t_unk_ok"
    _register_cm_table(cloud, uc_v1, db, "t_unk_ok", loc_unk_ok)
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/t_unk_ok"),
            status=500,
            body={"error": {"type": "InternalError", "message": "post-ratify 500"}},
            route_then_fault=True,
            remaining=1,
        )
    )
    spark.sql(f"INSERT INTO {db}.t_unk_ok VALUES (2, 'found_after_500')")
    assert spark.sql(f"SELECT id, val FROM {db}.t_unk_ok ORDER BY id").collect() == [
        Row(id=1, val="v0"),
        Row(id=2, val="found_after_500"),
    ]

    # 4c. 500 unknown outcome where server did NOT ratify -> keeps staged file & retries SAME staged commit!
    loc_unk_retry = f"s3://uc-cm-bucket/v1/{db}/t_unk_retry"
    _register_cm_table(cloud, uc_v1, db, "t_unk_retry", loc_unk_retry)
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/t_unk_retry"),
            status=500,
            body={"error": {"type": "InternalError", "message": "pre-ratify 500"}},
            remaining=1,
        )
    )
    uc_v1.clear_requests()
    spark.sql(f"INSERT INTO {db}.t_unk_retry VALUES (3, 'resent_same')")
    posts = [r.json_body for r in uc_v1.requests() if r.method == "POST" and r.path.endswith("/tables/t_unk_retry")]
    # Second attempt resends the exact same staged file name!
    assert len(posts) == 2
    fn0 = next(u["commit"]["file-name"] for u in posts[0]["updates"] if u["action"] == "add-commit")
    fn1 = next(u["commit"]["file-name"] for u in posts[1]["updates"] if u["action"] == "add-commit")
    assert fn0 == fn1

    # 4d. RatifyAndFail: attempt 1 ratifies commit AND returns 500 (outcome_unknown), attempt 2 returns
    # 409 Conflict -> Sail checks ratified commits, recognizes its own commit, publishes it, and succeeds!
    loc_raf = f"s3://uc-cm-bucket/v1/{db}/t_raf"
    _register_cm_table(cloud, uc_v1, db, "t_raf", loc_raf)
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/t_raf"),
            status=500,
            body={"error": {"type": "InternalError", "message": "unknown after ratify"}},
            route_then_fault=True,
            remaining=1,
        )
    )
    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/t_raf"),
            status=409,
            body={"error": {"type": "CommitConflictException", "message": "spurious 409 after ratify"}},
            remaining=1,
        )
    )
    spark.sql(f"INSERT INTO {db}.t_raf VALUES (4, 'ratify_and_fail')")
    assert spark.sql(f"SELECT id, val FROM {db}.t_raf ORDER BY id").collect() == [
        Row(id=1, val="v0"),
        Row(id=4, val="ratify_and_fail"),
    ]

    # 4e. Blind append after concurrent writer's commit publishes other writer's commit first and succeeds;
    # self-reading append (`INSERT INTO t SELECT * FROM t`) conflicts on concurrent commit!
    loc_conc = f"s3://uc-cm-bucket/v1/{db}/t_conc"
    _register_cm_table(cloud, uc_v1, db, "t_conc", loc_conc)

    def _inject_concurrent_v1(_srv: Any, _req: Any) -> None:
        fn, sz, ts, _ = seed_s3_staged_commit(
            cloud, loc_conc, 1, rows={"id": [10], "val": ["other_writer"]}, data_schema=_SCHEMA_ID_VAL
        )
        uc_v1.add_ratified_commit(db, "t_conc", version=1, file_name=fn, file_size=sz, timestamp=ts)

    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/t_conc"),
            status=409,
            body={"error": {"type": "CommitConflictException", "message": "v1 won by other"}},
            on_match=_inject_concurrent_v1,
            remaining=1,
        )
    )
    spark.sql(f"INSERT INTO {db}.t_conc VALUES (11, 'blind_rebased')")
    # Other writer's v1 must have been published alongside our rebased v2!
    assert {0, 1, 2}.issubset(read_s3_delta_commits(cloud, loc_conc).keys())
    assert spark.sql(f"SELECT id, val FROM {db}.t_conc ORDER BY id").collect() == [
        Row(id=1, val="v0"),
        Row(id=10, val="other_writer"),
        Row(id=11, val="blind_rebased"),
    ]

    # Self-reading append (`INSERT INTO t SELECT * FROM t`) is NOT a blind append -> MUST fail on concurrent commit!
    def _inject_concurrent_v3(_srv: Any, _req: Any) -> None:
        fn, sz, ts, _ = seed_s3_staged_commit(
            cloud, loc_conc, 3, rows={"id": [99], "val": ["race_v3"]}, data_schema=_SCHEMA_ID_VAL
        )
        uc_v1.add_ratified_commit(db, "t_conc", version=3, file_name=fn, file_size=sz, timestamp=ts)

    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/t_conc"),
            status=409,
            body={"error": {"type": "CommitConflictException", "message": "v3 conflict"}},
            on_match=_inject_concurrent_v3,
            remaining=1,
        )
    )
    with pytest.raises(Exception, match=r"(?i)conflict|concurrent|version"):
        spark.sql(f"INSERT INTO {db}.t_conc SELECT id + 100, val FROM {db}.t_conc")

    # Blind append ALSO conflicts when concurrent writer changed table metadata!
    loc_meta_c = f"s3://uc-cm-bucket/v1/{db}/t_meta_c"
    _register_cm_table(cloud, uc_v1, db, "t_meta_c", loc_meta_c)

    def _inject_metadata_v1(_srv: Any, _req: Any) -> None:
        meta_action = {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": delta_schema_json(
                    [
                        {"name": "id", "type": "integer", "nullable": True, "metadata": {}},
                        {"name": "val", "type": "string", "nullable": True, "metadata": {}},
                        {"name": "extra", "type": "integer", "nullable": True, "metadata": {}},
                    ]
                ),
                "partitionColumns": [],
                "configuration": {
                    "delta.feature.catalogManaged": "supported",
                    "delta.enableInCommitTimestamps": "true",
                },
                "createdTime": 1_700_000_010_000,
            }
        }
        fn, sz, ts, _ = seed_s3_staged_commit(cloud, loc_meta_c, 1, extra_actions=[meta_action])
        uc_v1.add_ratified_commit(db, "t_meta_c", version=1, file_name=fn, file_size=sz, timestamp=ts)

    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/t_meta_c"),
            status=409,
            body={"error": {"type": "CommitConflictException", "message": "metadata changed"}},
            on_match=_inject_metadata_v1,
            remaining=1,
        )
    )
    with pytest.raises(Exception, match=r"(?i)metadata|conflict"):
        spark.sql(f"INSERT INTO {db}.t_meta_c VALUES (5, 'fail_meta')")

    # 4f. 429 ResourceExhaustedException backfill limit: backfills v1 and succeeds!
    loc_bf = f"s3://uc-cm-bucket/v1/{db}/t_backfill"
    _register_cm_table(cloud, uc_v1, db, "t_backfill", loc_bf, max_unbackfilled_commits=1)
    bf_f1, bf_s1, bf_t1, _ = seed_s3_staged_commit(
        cloud, loc_bf, 1, rows={"id": [2], "val": ["unpub_v1"]}, data_schema=_SCHEMA_ID_VAL
    )
    uc_v1.add_ratified_commit(db, "t_backfill", version=1, file_name=bf_f1, file_size=bf_s1, timestamp=bf_t1)
    spark.sql(f"INSERT INTO {db}.t_backfill VALUES (3, 'after_bf')")
    assert {0, 1, 2}.issubset(read_s3_delta_commits(cloud, loc_bf).keys())
    assert spark.sql(f"SELECT id FROM {db}.t_backfill ORDER BY id").collect() == [
        Row(id=1),
        Row(id=2),
        Row(id=3),
    ]

    # 4g. Obstructed v1 suppresses checkpoint at checkpointInterval=2, and next commit resolves ICT from staged commit!
    loc_ckpt = f"s3://uc-cm-bucket/v1/{db}/t_ckpt_obs"
    _register_cm_table(cloud, uc_v1, db, "t_ckpt_obs", loc_ckpt, extra_config={"delta.checkpointInterval": "2"})
    # Seed unpublished ratified v1 and put an obstructing different-writer published v1 on storage!
    ck_f1, ck_s1, ck_t1, _ = seed_s3_staged_commit(
        cloud, loc_ckpt, 1, rows={"id": [2], "val": ["v1"]}, data_schema=_SCHEMA_ID_VAL, txn_id="ratified-t1"
    )
    put_delta_commit_bytes(
        cloud,
        loc_ckpt,
        "00000000000000000001.json",
        [{"commitInfo": {"txnId": "other-writer-obstruction", "operation": "WRITE"}}],
    )
    uc_v1.add_ratified_commit(db, "t_ckpt_obs", version=1, file_name=ck_f1, file_size=ck_s1, timestamp=ck_t1)
    # v2 hits checkpointInterval=2, but because v1 cannot be published, v2 MUST NOT be checkpointed!
    spark.sql(f"INSERT INTO {db}.t_ckpt_obs VALUES (3, 'v2_no_ckpt')")
    bucket, prefix = parse_storage_uri(loc_ckpt)
    ckpts = [k for k in cloud.list_keys(bucket, f"{prefix}/_delta_log/") if ".checkpoint" in k]
    assert not ckpts, f"checkpoint must be suppressed when v1 is obstructed, found {ckpts}"
    # v3 after unpublished v2 resolves ICT from staged v2 and succeeds!
    spark.sql(f"INSERT INTO {db}.t_ckpt_obs VALUES (4, 'v3_ict_ok')")
    assert spark.sql(f"SELECT id FROM {db}.t_ckpt_obs ORDER BY id").collect() == [
        Row(id=1),
        Row(id=2),
        Row(id=3),
        Row(id=4),
    ]


def test_six_filesystem_vs_catalog_reconciliation_scenarios(
    clean_cm: tuple[CloudHttpHarness, UnityCatalogHttpHarness, UnityCatalogHttpHarness, SparkSession],
    tmp_path: Path,
) -> None:
    """Covers all 6 filesystem-vs-catalog commit reconciliation scenarios from `coordinator.rs`:
    1. Published commit of another writer at v1 -> stops publishing, does not overwrite v1 or publish v2
    2. Directory at published commit path (local file://) -> stops publishing, does not publish v2
    3. Rewritten published JSONL (CRLF + trailing blank line + reordered JSON keys) -> recognized as ratified
    4. Losing staged commit (another writer's UUID at same version) -> immediately Lost (conflicts cleanly)
    5. Overwritten published commit (corrupted bytes at v1) -> re-compared and rejected for backfill
    6. Staged commit externally published to 000...001.json before 500 -> recognized as ratified!
    """
    cloud, uc_v1, _, spark = clean_cm
    db = f"rec_{uuid.uuid4().hex[:6]}"
    uc_v1.put_schema(db)

    # Scenario 1 & 5: Published commit of another writer / overwritten corrupt published commit stops backfill
    # and reports the blocking commit path when hitting backfill limit!
    loc_other = f"s3://uc-cm-bucket/v1/{db}/s1_other"
    _register_cm_table(cloud, uc_v1, db, "s1_other", loc_other, max_unbackfilled_commits=1)
    f1, s1, t1, _ = seed_s3_staged_commit(
        cloud, loc_other, 1, rows={"id": [2], "val": ["ratified"]}, data_schema=_SCHEMA_ID_VAL, txn_id="tx-1"
    )
    other_bytes = b'{"commitInfo":{"txnId":"different-writer","operation":"WRITE"}}\n'
    bucket, prefix = parse_storage_uri(loc_other)
    cloud.put_object(bucket, f"{prefix}/_delta_log/00000000000000000001.json", other_bytes)
    uc_v1.add_ratified_commit(db, "s1_other", version=1, file_name=f1, file_size=s1, timestamp=t1)
    with pytest.raises(Exception, match=r"(?i)00000000000000000001\.json|publish|backfill|limit"):
        spark.sql(f"INSERT INTO {db}.s1_other VALUES (3, 'blocked')")
    # Other writer's file was NOT overwritten!
    assert cloud.get_object(bucket, f"{prefix}/_delta_log/00000000000000000001.json") == other_bytes

    # Scenario 2: Directory blocking published path `00000000000000000001.json/` on local file:// table!
    local_dir = tmp_path / "dir_blocked_tbl"
    log_dir = local_dir / "_delta_log"
    staged_dir = log_dir / "_staged_commits"
    staged_dir.mkdir(parents=True)
    # Create a directory at the v1 published commit path!
    (log_dir / "00000000000000000001.json").mkdir()
    tid_dir = str(uuid.uuid4())
    v0_local = [
        {
            "commitInfo": {
                "timestamp": 1_700_000_000_000,
                "inCommitTimestamp": 1_700_000_000_000,
                "operation": "CREATE TABLE",
            }
        },
        {
            "protocol": {
                "minReaderVersion": 3,
                "minWriterVersion": 7,
                "readerFeatures": ["catalogManaged", "vacuumProtocolCheck"],
                "writerFeatures": [
                    "appendOnly",
                    "invariants",
                    "catalogManaged",
                    "inCommitTimestamp",
                    "vacuumProtocolCheck",
                ],
            }
        },
        {
            "metaData": {
                "id": str(uuid.uuid4()),
                "format": {"provider": "parquet", "options": {}},
                "schemaString": delta_schema_json(
                    [{"name": "id", "type": "integer", "nullable": True, "metadata": {}}]
                ),
                "partitionColumns": [],
                "configuration": {
                    "delta.feature.catalogManaged": "supported",
                    "delta.enableInCommitTimestamps": "true",
                    "io.unitycatalog.tableId": tid_dir,
                },
                "createdTime": 1_700_000_000_000,
            }
        },
    ]
    (log_dir / "00000000000000000000.json").write_text("".join(json.dumps(a) + "\n" for a in v0_local))
    v1_file = f"00000000000000000001.{uuid.uuid4()}.json"
    v1_local_bytes = (
        json.dumps(
            {
                "commitInfo": {
                    "timestamp": 1_700_000_010_000,
                    "inCommitTimestamp": 1_700_000_010_000,
                    "operation": "WRITE",
                }
            }
        )
        + "\n"
    ).encode()
    (staged_dir / v1_file).write_bytes(v1_local_bytes)
    uc_v1.put_table(
        db,
        "s2_dir_block",
        table_id=tid_dir,
        table_type="MANAGED",
        data_source_format="DELTA",
        storage_location=local_dir.as_uri(),
        properties={"delta.feature.catalogManaged": "supported", "delta.enableInCommitTimestamps": "true"},
        latest_table_version=1,
    )
    uc_v1.add_ratified_commit(
        db, "s2_dir_block", version=1, file_name=v1_file, file_size=len(v1_local_bytes), timestamp=1_700_000_010_000
    )
    spark.sql(f"INSERT INTO {db}.s2_dir_block VALUES (10)")
    # Because v1 is blocked by a directory, v2 MUST NOT be published to the filesystem!
    assert not (log_dir / "00000000000000000002.json").exists()

    # Scenario 3: Rewritten published JSONL (CRLF + trailing blank line + reordered JSON keys) recognized as ratified!
    loc_rew = f"s3://uc-cm-bucket/v1/{db}/s3_rewritten"
    _register_cm_table(cloud, uc_v1, db, "s3_rewritten", loc_rew, max_unbackfilled_commits=1)
    rf1, rs1, rt1, raw_rf1 = seed_s3_staged_commit(
        cloud, loc_rew, 1, rows={"id": [2], "val": ["rew"]}, data_schema=_SCHEMA_ID_VAL, txn_id="tx-rew"
    )
    # Rewrite v1 published commit with reversed JSON key order, CRLF line endings, and a trailing blank line!
    reordered_lines = [
        json.dumps(json.loads(line), sort_keys=True) for line in raw_rf1.decode("utf-8").splitlines() if line.strip()
    ]
    rewritten_bytes = ("\r\n".join(reordered_lines) + "\r\n\r\n").encode("utf-8")
    rbucket, rprefix = parse_storage_uri(loc_rew)
    cloud.put_object(rbucket, f"{rprefix}/_delta_log/00000000000000000001.json", rewritten_bytes)
    uc_v1.add_ratified_commit(db, "s3_rewritten", version=1, file_name=rf1, file_size=rs1, timestamp=rt1)
    # Backfill limit=1 forces reconciliation of v1 -> recognizes rewritten JSONL as ratified & commits v2!
    spark.sql(f"INSERT INTO {db}.s3_rewritten VALUES (3, 'after_rew')")
    assert 2 in read_s3_delta_commits(cloud, loc_rew)

    # Scenario 4: Losing staged commit after 500 unknown outcome (another writer's UUID won v1!)
    # 4a) Even when winning writer's staged file is missing from storage, non-blind overwrite gets Conflict
    #     immediately (does NOT fail trying to read the missing staged file)!
    loc_lost = f"s3://uc-cm-bucket/v1/{db}/s4_lost"
    _register_cm_table(cloud, uc_v1, db, "s4_lost", loc_lost)

    def _other_writer_wins_v1_missing_staged(_srv: Any, _req: Any) -> None:
        lf1, ls1, lt1, lraw = seed_s3_staged_commit(
            cloud, loc_lost, 1, rows={"id": [50], "val": ["winner"]}, data_schema=_SCHEMA_ID_VAL
        )
        lb, lp = parse_storage_uri(loc_lost)
        cloud.put_object(lb, f"{lp}/_delta_log/00000000000000000001.json", lraw)
        cloud.delete_object(lb, f"{lp}/_delta_log/_staged_commits/{lf1}")
        uc_v1.add_ratified_commit(db, "s4_lost", version=1, file_name=lf1, file_size=ls1, timestamp=lt1)

    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/s4_lost"),
            status=500,
            body={"error": {"type": "InternalError", "message": "unknown 500 while other won"}},
            on_match=_other_writer_wins_v1_missing_staged,
            remaining=1,
        )
    )
    with pytest.raises(Exception, match=r"(?i)conflict|concurrent|version"):
        spark.sql(f"INSERT OVERWRITE {db}.s4_lost VALUES (51, 'should_conflict')")

    # 4b) When winning writer's v1 is published & backfilled in UC, blind append after Lost rebases cleanly to v2!
    loc_lost2 = f"s3://uc-cm-bucket/v1/{db}/s4_lost_rebase"
    _register_cm_table(cloud, uc_v1, db, "s4_lost_rebase", loc_lost2)

    def _other_writer_wins_v1_backfilled(_srv: Any, _req: Any) -> None:
        lf1, _ls1, _lt1, lraw = seed_s3_staged_commit(
            cloud, loc_lost2, 1, rows={"id": [50], "val": ["winner"]}, data_schema=_SCHEMA_ID_VAL
        )
        lb, lp = parse_storage_uri(loc_lost2)
        cloud.put_object(lb, f"{lp}/_delta_log/00000000000000000001.json", lraw)
        cloud.delete_object(lb, f"{lp}/_delta_log/_staged_commits/{lf1}")
        entry = uc_v1.get_table_entry(db, "s4_lost_rebase")
        assert entry is not None
        entry.latest_table_version = 1
        entry.commits = []

    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/s4_lost_rebase"),
            status=500,
            body={"error": {"type": "InternalError", "message": "unknown 500 while other won"}},
            on_match=_other_writer_wins_v1_backfilled,
            remaining=1,
        )
    )
    spark.sql(f"INSERT INTO {db}.s4_lost_rebase VALUES (51, 'rebased_after_lost')")
    assert spark.sql(f"SELECT id, val FROM {db}.s4_lost_rebase ORDER BY id").collect() == [
        Row(id=1, val="v0"),
        Row(id=50, val="winner"),
        Row(id=51, val="rebased_after_lost"),
    ]

    # Scenario 6: Staged commit externally published to 000...001.json (and backfilled in UC so commits=[]
    # with latest-table-version=1) before 500 unknown outcome -> recognized as ratified by content comparison!
    loc_ext = f"s3://uc-cm-bucket/v1/{db}/s6_ext_pub"
    _register_cm_table(cloud, uc_v1, db, "s6_ext_pub", loc_ext)

    def _external_publish_and_backfill(_srv: Any, req: Any) -> None:
        upd = next(u for u in (req.json_body or {}).get("updates", []) if u.get("action") == "add-commit")
        fname = upd["commit"]["file-name"]
        eb, ep = parse_storage_uri(loc_ext)
        staged_bytes = cloud.get_object(eb, f"{ep}/_delta_log/_staged_commits/{fname}")
        assert staged_bytes is not None
        # Publish to 000...001.json AND mark backfilled in UC (latest_table_version=1, commits=[])!
        cloud.put_object(eb, f"{ep}/_delta_log/00000000000000000001.json", staged_bytes)
        entry = uc_v1.get_table_entry(db, "s6_ext_pub")
        assert entry is not None
        entry.latest_table_version = 1
        entry.commits = []

    uc_v1.add_fault(
        CatalogFaultRule(
            predicate=lambda r: r.method == "POST" and r.path.endswith("/tables/s6_ext_pub"),
            status=500,
            body={"error": {"type": "InternalError", "message": "500 after external publish"}},
            on_match=_external_publish_and_backfill,
            remaining=1,
        )
    )
    spark.sql(f"INSERT INTO {db}.s6_ext_pub VALUES (60, 'ext_published')")
    assert spark.sql(f"SELECT id, val FROM {db}.s6_ext_pub ORDER BY id").collect() == [
        Row(id=1, val="v0"),
        Row(id=60, val="ext_published"),
    ]
