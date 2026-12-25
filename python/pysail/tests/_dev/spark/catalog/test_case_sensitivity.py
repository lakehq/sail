# SPDX-License-Identifier: Apache-2.0

# ruff: noqa: S608

import pytest
from pyspark.errors.exceptions.connect import AnalysisException, IllegalArgumentException, SparkRuntimeException

from pysail.testing.spark.utils.sql import escape_sql_string_literal


@pytest.fixture(autouse=True)
def reset_case_sensitive(spark):
    spark.conf.set("spark.sql.caseSensitive", "false")
    spark.sql("USE CATALOG sail")
    spark.sql("USE DATABASE default")
    yield
    spark.conf.set("spark.sql.caseSensitive", "false")
    spark.sql("USE CATALOG sail")
    spark.sql("USE DATABASE default")


def test_database_case_insensitive_and_sensitive_resolution(spark):
    try:
        spark.sql("CREATE DATABASE cs_mixed_db")
        # Duplicate case variant is rejected when caseSensitive=false
        with pytest.raises(AnalysisException):
            spark.sql("CREATE DATABASE CS_MIXED_DB").collect()
        # IF NOT EXISTS succeeds without creating a second database
        spark.sql("CREATE DATABASE IF NOT EXISTS CS_MIXED_DB")

        assert spark.catalog.databaseExists("CS_MIXED_DB")
        assert spark.catalog.databaseExists("Cs_Mixed_Db")

        spark.sql("USE CS_MIXED_DB")
        assert spark.sql("SELECT current_database()").collect()[0][0] == "cs_mixed_db"

        desc = spark.sql("DESCRIBE DATABASE CS_MIXED_DB").collect()
        assert any("cs_mixed_db" in str(r[1]) for r in desc)

        # Case-insensitive ALTER DATABASE SET DBPROPERTIES
        spark.sql("ALTER DATABASE CS_MIXED_DB SET DBPROPERTIES ('env' = 'test')")
        desc_ext = spark.sql("DESCRIBE DATABASE EXTENDED cs_mixed_db").collect()
        assert any("env" in str(r[1]) and "test" in str(r[1]) for r in desc_ext)

        # Toggle to caseSensitive=true: uppercase no longer matches
        spark.conf.set("spark.sql.caseSensitive", "true")
        assert not spark.catalog.databaseExists("CS_MIXED_DB")
        assert spark.catalog.databaseExists("cs_mixed_db")
        with pytest.raises(AnalysisException):
            spark.sql("USE CS_MIXED_DB").collect()

        # Toggle back to false via SQL RESET and drop using uppercase
        spark.sql("RESET spark.sql.caseSensitive")
        spark.sql("USE default")
        spark.sql("DROP DATABASE CS_MIXED_DB")
        assert not spark.catalog.databaseExists("cs_mixed_db")
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql("USE default")
        spark.sql("DROP DATABASE IF EXISTS cs_mixed_db CASCADE")


@pytest.mark.parametrize("fmt", ["parquet", "delta", "iceberg"])
def test_table_case_insensitive_lifecycle(spark, tmp_path, fmt):
    db = f"cs_tbl_db_{fmt}"
    loc1 = str(tmp_path / f"{fmt}_orders")
    try:
        spark.sql(f"CREATE DATABASE {db}")
        spark.sql(f"CREATE TABLE {db}.orders (id INT, name STRING) USING {fmt} LOCATION '{loc1}'")

        # Case-insensitive CREATE conflict & IF NOT EXISTS
        with pytest.raises(AnalysisException):
            spark.sql(f"CREATE TABLE {db.upper()}.ORDERS (id INT) USING {fmt}").collect()
        spark.sql(f"CREATE TABLE IF NOT EXISTS {db.upper()}.ORDERS (id INT) USING {fmt}")

        # Case-insensitive INSERT, SELECT, DESCRIBE, SHOW TABLES, spark.catalog APIs
        spark.sql(f"INSERT INTO {db.upper()}.ORDERS VALUES (1, 'alice'), (2, 'bob')")
        rows = spark.sql(f"SELECT id, name FROM {db.upper()}.Orders ORDER BY id").collect()
        assert [(r[0], r[1]) for r in rows] == [(1, "alice"), (2, "bob")]

        assert spark.catalog.tableExists(f"{db.upper()}.ORDERS")
        tbl = spark.catalog.getTable(f"{db.upper()}.ORDERS")
        assert tbl.name == "orders"

        desc = spark.sql(f"DESCRIBE TABLE {db.upper()}.ORDERS").collect()
        assert any(r[0] == "id" for r in desc)

        if fmt in ("delta", "iceberg"):
            spark.sql(f"UPDATE {db.upper()}.ORDERS SET name = 'bob2' WHERE id = 2")
            spark.sql(f"DELETE FROM {db.upper()}.ORDERS WHERE id = 1")
            spark.sql(f"ALTER TABLE {db.upper()}.ORDERS ADD COLUMNS (note STRING)")
            spark.sql(f"INSERT INTO {db.upper()}.ORDERS VALUES (3, 'carol', 'ok')")
            rows = spark.sql(f"SELECT id, name, note FROM {db}.orders ORDER BY id").collect()
            assert [(r[0], r[1], r[2]) for r in rows] == [(2, "bob2", None), (3, "carol", "ok")]

        # Toggle to caseSensitive=true: uppercase lookup fails, exact case succeeds
        spark.conf.set("spark.sql.caseSensitive", "true")
        assert not spark.catalog.tableExists(f"{db.upper()}.ORDERS")
        with pytest.raises(AnalysisException):
            spark.sql(f"SELECT * FROM {db.upper()}.ORDERS").collect()
        assert spark.sql(f"SELECT COUNT(*) FROM {db}.orders").collect()[0][0] == 2

        # Toggle back to false: case-insensitive RENAME and DROP
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"ALTER TABLE {db.upper()}.ORDERS RENAME TO orders_renamed")
        assert spark.sql(f"SELECT COUNT(*) FROM {db.upper()}.ORDERS_RENAMED").collect()[0][0] == 2

        spark.sql(f"DROP TABLE {db.upper()}.ORDERS_RENAMED")
        assert not spark.catalog.tableExists(f"{db}.orders_renamed")
        spark.sql(f"DROP TABLE IF EXISTS {db.upper()}.ORDERS_RENAMED")
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_views_and_global_temp_case_sensitivity(spark):
    db = "cs_view_db"
    try:
        spark.sql(f"CREATE DATABASE {db}")
        spark.sql(f"CREATE VIEW {db}.my_view AS SELECT 1 AS v")
        assert spark.sql(f"SELECT v FROM {db.upper()}.MY_VIEW").collect()[0][0] == 1

        spark.sql("CREATE TEMP VIEW my_temp_view AS SELECT 2 AS v")
        assert spark.sql("SELECT v FROM MY_TEMP_VIEW").collect()[0][0] == 2

        spark.sql("CREATE GLOBAL TEMP VIEW my_global_view AS SELECT 3 AS v")
        assert spark.sql("SELECT v FROM GLOBAL_TEMP.MY_GLOBAL_VIEW").collect()[0][0] == 3

        spark.conf.set("spark.sql.caseSensitive", "true")
        with pytest.raises(AnalysisException):
            spark.sql(f"SELECT v FROM {db.upper()}.MY_VIEW").collect()
        with pytest.raises(AnalysisException):
            spark.sql("SELECT v FROM MY_TEMP_VIEW").collect()
        # `global_temp` namespace itself stays case-insensitive even under caseSensitive=true
        assert spark.sql("SELECT v FROM GLOBAL_TEMP.my_global_view").collect()[0][0] == 3
        with pytest.raises(AnalysisException):
            spark.sql("SELECT v FROM GLOBAL_TEMP.MY_GLOBAL_VIEW").collect()

        spark.conf.set("spark.sql.caseSensitive", "false")
        # Case-insensitive ALTER VIEW RENAME TO (plus collision guard)
        spark.sql(f"CREATE TABLE {db}.other_tbl (id INT) USING parquet")
        with pytest.raises(AnalysisException):
            spark.sql(f"ALTER VIEW {db.upper()}.MY_VIEW RENAME TO {db}.OTHER_TBL").collect()
        spark.sql(f"ALTER VIEW {db.upper()}.MY_VIEW RENAME TO my_view_renamed")
        assert spark.sql(f"SELECT v FROM {db.upper()}.MY_VIEW_RENAMED").collect()[0][0] == 1
        spark.sql(f"DROP VIEW {db.upper()}.MY_VIEW_RENAMED")
        spark.sql("DROP VIEW MY_TEMP_VIEW")
        spark.sql("DROP VIEW GLOBAL_TEMP.MY_GLOBAL_VIEW")
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql("DROP VIEW IF EXISTS my_temp_view")
        spark.sql("DROP VIEW IF EXISTS global_temp.my_global_view")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_case_insensitive_ambiguity_and_exact_tie_break(spark, tmp_path):
    db = "cs_ambig_db"
    try:
        spark.sql(f"CREATE DATABASE {db}")
        # Create two case-distinct tables while caseSensitive=true
        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.sql(f"CREATE TABLE {db}.Foo USING parquet LOCATION '{tmp_path}/foo1' AS SELECT 1 AS v")
        spark.sql(f"CREATE TABLE {db}.FOO USING parquet LOCATION '{tmp_path}/foo2' AS SELECT 2 AS v")

        spark.conf.set("spark.sql.caseSensitive", "false")
        # Exact spellings still resolve unambiguously
        assert spark.sql(f"SELECT v FROM {db}.Foo").collect()[0][0] == 1
        assert spark.sql(f"SELECT v FROM {db}.FOO").collect()[0][0] == 2
        # A third casing that matches both is reported as ambiguous
        with pytest.raises((AnalysisException, IllegalArgumentException), match=r"(?i)ambiguous"):
            spark.sql(f"SELECT v FROM {db}.foo").collect()

        # Local and global temporary views also prefer exact matches on ties
        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.sql("CREATE TEMP VIEW TempFoo AS SELECT 1 AS v")
        spark.sql("CREATE TEMP VIEW TEMPFOO AS SELECT 2 AS v")
        spark.sql("CREATE GLOBAL TEMP VIEW GTempFoo AS SELECT 10 AS v")
        spark.sql("CREATE GLOBAL TEMP VIEW GTEMPFOO AS SELECT 20 AS v")

        spark.conf.set("spark.sql.caseSensitive", "false")
        assert spark.sql("SELECT v FROM TempFoo").collect()[0][0] == 1
        assert spark.sql("SELECT v FROM TEMPFOO").collect()[0][0] == 2
        with pytest.raises(AnalysisException, match=r"temporary view: `TempFoo`"):
            spark.sql("SHOW CREATE TABLE TempFoo").collect()
        spark.sql("CREATE OR REPLACE TEMP VIEW TempFoo AS SELECT 3 AS v")
        assert spark.sql("SELECT v FROM TempFoo").collect()[0][0] == 3
        assert spark.sql("SELECT v FROM TEMPFOO").collect()[0][0] == 2
        with pytest.raises((AnalysisException, IllegalArgumentException), match=r"(?i)ambiguous"):
            spark.sql("DROP VIEW tempfoo").collect()
        spark.sql("DROP VIEW TempFoo")
        assert spark.sql("SELECT v FROM tempfoo").collect()[0][0] == 2
        spark.sql("DROP VIEW TEMPFOO")

        assert spark.sql("SELECT v FROM global_temp.GTempFoo").collect()[0][0] == 10
        with pytest.raises((AnalysisException, IllegalArgumentException), match=r"(?i)ambiguous"):
            spark.sql("DROP VIEW global_temp.gtempfoo").collect()
        spark.sql("DROP VIEW global_temp.GTempFoo")
        assert spark.sql("SELECT v FROM global_temp.gtempfoo").collect()[0][0] == 20
        spark.sql("DROP VIEW global_temp.GTEMPFOO")
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql("DROP VIEW IF EXISTS TempFoo")
        spark.sql("DROP VIEW IF EXISTS TEMPFOO")
        spark.sql("DROP VIEW IF EXISTS global_temp.GTempFoo")
        spark.sql("DROP VIEW IF EXISTS global_temp.GTEMPFOO")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_rename_table_case_insensitive_collisions_and_same_db(spark):
    db = "cs_rename_db"
    try:
        spark.sql(f"CREATE DATABASE {db}")
        spark.sql(f"CREATE TABLE {db}.t1 (id INT) USING parquet")
        spark.sql(f"CREATE TABLE {db}.t2 (id INT) USING parquet")
        spark.sql(f"CREATE VIEW {db}.v2 AS SELECT 1 AS id")

        # Renaming onto an existing case-variant table, view, or self must fail
        with pytest.raises(AnalysisException):
            spark.sql(f"ALTER TABLE {db}.t1 RENAME TO {db}.T2").collect()
        with pytest.raises(AnalysisException):
            spark.sql(f"ALTER TABLE {db}.t1 RENAME TO {db}.V2").collect()
        with pytest.raises(AnalysisException):
            spark.sql(f"ALTER TABLE {db.upper()}.T1 RENAME TO {db.upper()}.T2").collect()
        with pytest.raises(AnalysisException):
            spark.sql(f"ALTER TABLE {db}.t1 RENAME TO {db}.T1").collect()

        # Qualified same-database rename with mismatched database casing must succeed
        spark.sql(f"ALTER TABLE {db}.t1 RENAME TO {db.upper()}.t1_mid")
        spark.sql(f"ALTER TABLE {db.upper()}.T1_MID RENAME TO {db}.t1_final")
        assert spark.catalog.tableExists(f"{db}.t1_final")
        assert not spark.catalog.tableExists(f"{db}.t1")
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


@pytest.mark.parametrize("fmt", ["delta", "iceberg"])
def test_managed_create_or_replace_preserves_location_on_case_mismatch(spark, tmp_path, fmt):
    db = f"cs_cor_db_{fmt}"
    db_dir = tmp_path / db
    try:
        spark.sql(f"CREATE DATABASE {db} LOCATION '{db_dir}'")
        spark.sql(f"CREATE TABLE {db}.items (id INT) USING {fmt}")
        spark.sql(f"INSERT INTO {db}.items VALUES (1)")
        orig_loc = {r[0]: r[1] for r in spark.sql(f"DESCRIBE TABLE EXTENDED {db}.items").collect()}["Location"]

        spark.sql(f"CREATE OR REPLACE TABLE {db.upper()}.ITEMS (id INT, note STRING) USING {fmt}")
        new_loc = {r[0]: r[1] for r in spark.sql(f"DESCRIBE TABLE EXTENDED {db}.items").collect()}["Location"]

        assert new_loc == orig_loc
        assert sorted(p.name for p in db_dir.iterdir()) == ["items"]
        assert spark.sql(f"SELECT id, note FROM {db}.items").collect() == []
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_create_if_not_exists_cross_kind_case_insensitive(spark):
    db = "cs_cross_kind_db"
    try:
        spark.sql(f"CREATE DATABASE {db}")
        spark.sql(f"CREATE TABLE {db}.t1 (id INT) USING parquet")
        spark.sql(f"CREATE VIEW {db}.v1 AS SELECT 1 AS id")

        spark.sql(f"CREATE VIEW IF NOT EXISTS {db}.t1 AS SELECT 2 AS id")
        spark.sql(f"CREATE VIEW IF NOT EXISTS {db.upper()}.T1 AS SELECT 2 AS id")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {db}.v1 (id INT) USING parquet")
        spark.sql(f"CREATE TABLE IF NOT EXISTS {db.upper()}.V1 (id INT) USING parquet")

        # Existing objects keep their original kind and definition
        assert spark.sql(f"SELECT id FROM {db}.v1").collect() == [(1,)]
        assert spark.sql(f"SELECT id FROM {db}.t1").collect() == []
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


@pytest.mark.parametrize("operation", ["create", "delta_check", "ctas", "ignore"])
def test_create_if_missing_ignores_exact_view_with_case_distinct_table(spark, tmp_path, operation):
    def create(target):
        if operation == "create":
            spark.sql(f"CREATE TABLE IF NOT EXISTS {target} (id INT) USING parquet")
        elif operation == "delta_check":
            spark.sql(
                f"CREATE TABLE IF NOT EXISTS {target} (id INT) USING delta "
                "TBLPROPERTIES ('delta.constraints.nonnegative'='id >= 0')"
            )
        elif operation == "ctas":
            spark.sql(f"CREATE TABLE IF NOT EXISTS {target} USING parquet AS SELECT 30 AS id")
        else:
            spark.sql("SELECT 30 AS id").write.mode("ignore").format("parquet").saveAsTable(target)

    db = "cs_exact_view"
    try:
        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.sql(f"CREATE DATABASE {db} LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
        spark.sql(f"CREATE TABLE {db}.Items USING parquet AS SELECT 10 AS id")
        spark.sql(f"CREATE VIEW {db}.items AS SELECT 20 AS id")

        spark.conf.set("spark.sql.caseSensitive", "false")
        create(f"{db.upper()}.items")
        with pytest.raises((AnalysisException, IllegalArgumentException), match="ambiguous"):
            create(f"{db}.ITEMS")

        assert spark.table(f"{db}.items").collect() == [(20,)]
        assert spark.table(f"{db}.Items").collect() == [(10,)]
        assert [p.name for p in tmp_path.iterdir()] == ["Items"]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


@pytest.mark.parametrize("operation", ["ctas", "ignore", "append"])
def test_create_if_missing_does_not_write_files_for_a_catalog_view(spark, tmp_path, operation):
    db = "cs_existing_view"
    try:
        spark.sql(f"CREATE DATABASE {db} LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
        spark.sql(f"CREATE VIEW {db}.items AS SELECT 1 AS id")
        target = f"{db.upper()}.ITEMS"
        if operation == "ctas":
            spark.sql(f"CREATE TABLE IF NOT EXISTS {target} USING parquet AS SELECT 2 AS id")
        else:
            writer = spark.sql("SELECT 2 AS id").write.format("parquet").option("path", str(tmp_path / "external"))
            if operation == "append":
                with pytest.raises(AnalysisException, match="view"):
                    writer.mode("append").saveAsTable(target)
            else:
                writer.mode("ignore").saveAsTable(target)

        assert spark.table(target).collect() == [(1,)]
        assert list(tmp_path.iterdir()) == []
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_create_or_replace_delta_over_view_does_not_truncate_storage(spark, tmp_path):
    db = "cs_delta_view_guard_db"
    ext_loc = str(tmp_path / "ext_delta")
    try:
        spark.sql(f"CREATE DATABASE {db}")
        spark.sql(f"CREATE TABLE {db}.ext_src (id INT) USING delta LOCATION '{ext_loc}'")
        spark.sql(f"INSERT INTO {db}.ext_src VALUES (99)")
        spark.sql(f"CREATE VIEW {db}.my_view AS SELECT 1 AS id")

        with pytest.raises(AnalysisException):
            spark.sql(
                f"CREATE OR REPLACE TABLE {db.upper()}.MY_VIEW (x STRING) USING delta LOCATION '{ext_loc}'"
            ).collect()

        # Existing Delta table at ext_loc must remain untouched
        assert spark.sql(f"SELECT id FROM {db}.ext_src").collect() == [(99,)]
        assert spark.sql(f"SELECT id FROM {db}.my_view").collect() == [(1,)]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_multilevel_namespace_case_insensitive_without_parent(spark):
    try:
        spark.sql("CREATE DATABASE cs_parent_ns.cs_child_ns")
        assert spark.catalog.databaseExists("CS_PARENT_NS.CS_CHILD_NS")
        assert spark.sql("DESCRIBE DATABASE CS_PARENT_NS.CS_CHILD_NS").collect()
        assert [r[0] for r in spark.sql("SHOW DATABASES IN CS_PARENT_NS").collect()] == ["cs_parent_ns.cs_child_ns"]
        with pytest.raises(AnalysisException):
            spark.sql("CREATE DATABASE CS_PARENT_NS.CS_CHILD_NS").collect()

        spark.sql("USE CS_PARENT_NS.CS_CHILD_NS")
        spark.sql("CREATE TABLE items (id INT) USING parquet")
        assert spark.catalog.tableExists("CS_PARENT_NS.CS_CHILD_NS.ITEMS")

        spark.sql("USE default")
        spark.sql("DROP DATABASE CS_PARENT_NS.CS_CHILD_NS CASCADE")
        assert not spark.catalog.databaseExists("cs_parent_ns.cs_child_ns")

        # 3-level namespace with materialized root adopts the root's canonical casing
        spark.sql("CREATE DATABASE CsRootNs")
        spark.sql("CREATE DATABASE csrootns.mid.leaf")
        assert [r[0] for r in spark.sql("SHOW DATABASES IN CsRootNs.mid").collect()] == ["CsRootNs.mid.leaf"]
        assert [r[0] for r in spark.sql("SHOW DATABASES IN CSROOTNS.MID").collect()] == ["CsRootNs.mid.leaf"]
        spark.sql("DROP DATABASE CSROOTNS.MID.LEAF CASCADE")
        spark.sql("DROP DATABASE CSROOTNS CASCADE")

        # Materializing an unmaterialized ancestor with different casing adopts existing prefix casing
        spark.sql("CREATE DATABASE cs_split_root.child_a")
        spark.sql("CREATE DATABASE CS_SPLIT_ROOT")
        spark.sql("CREATE DATABASE CS_SPLIT_ROOT.child_b")
        expected_children = ["cs_split_root.child_a", "cs_split_root.child_b"]
        assert sorted(r[0] for r in spark.sql("SHOW DATABASES IN cs_split_root").collect()) == expected_children
        assert sorted(r[0] for r in spark.sql("SHOW DATABASES IN CS_SPLIT_ROOT").collect()) == expected_children
        spark.sql("DROP DATABASE cs_split_root.child_a CASCADE")
        spark.sql("DROP DATABASE cs_split_root.child_b CASCADE")
        spark.sql("DROP DATABASE cs_split_root CASCADE")

        spark.sql("CREATE DATABASE cs_ml_a.cs_ml_b.cs_ml_c")
        spark.sql("CREATE DATABASE CS_ML_A.CS_ML_B")
        assert [r[0] for r in spark.sql("SHOW DATABASES IN cs_ml_a").collect()] == ["cs_ml_a.cs_ml_b"]
        assert [r[0] for r in spark.sql("SHOW DATABASES IN CS_ML_A").collect()] == ["cs_ml_a.cs_ml_b"]
        spark.sql("DROP DATABASE cs_ml_a.cs_ml_b.cs_ml_c CASCADE")
        spark.sql("DROP DATABASE cs_ml_a.cs_ml_b CASCADE")
    finally:
        spark.sql("USE default")
        spark.sql("DROP DATABASE IF EXISTS cs_parent_ns.cs_child_ns CASCADE")
        spark.sql("DROP DATABASE IF EXISTS CsRootNs.mid.leaf CASCADE")
        spark.sql("DROP DATABASE IF EXISTS CsRootNs CASCADE")
        spark.sql("DROP DATABASE IF EXISTS cs_split_root.child_a CASCADE")
        spark.sql("DROP DATABASE IF EXISTS cs_split_root.child_b CASCADE")
        spark.sql("DROP DATABASE IF EXISTS cs_split_root CASCADE")
        spark.sql("DROP DATABASE IF EXISTS cs_ml_a.cs_ml_b.cs_ml_c CASCADE")
        spark.sql("DROP DATABASE IF EXISTS cs_ml_a.cs_ml_b CASCADE")


def test_iceberg_migrate_rejects_case_colliding_backup_names(spark, tmp_path):
    db = "cs_migrate_db"
    try:
        spark.sql(f"CREATE DATABASE {db}")
        for name in ("src1", "bak1", "src2", "src3", "src3_backup_", "src4"):
            loc = str(tmp_path / name)
            spark.sql(f"CREATE TABLE {db}.{name} (id INT) USING parquet LOCATION '{loc}'")
            spark.sql(f"INSERT INTO {db}.{name} VALUES (1)")
        spark.sql(f"CREATE VIEW {db}.bak4 AS SELECT 1 AS id")

        # 1. Explicit backup colliding with existing table (different case)
        with pytest.raises((AnalysisException, SparkRuntimeException), match=r"(?i)already exists"):
            spark.sql(f"CALL sail.system.migrate(table => '{db}.src1', backup_table_name => 'BAK1')").collect()

        # 2. Explicit backup colliding with migrated source table itself (different case)
        with pytest.raises(
            (AnalysisException, IllegalArgumentException, SparkRuntimeException),
            match=r"(?i)invalid migration backup name",
        ):
            spark.sql(f"CALL sail.system.migrate(table => '{db}.src2', backup_table_name => 'SRC2')").collect()

        # 3. Default backup `{name}_BACKUP_` colliding with existing lowercase `{name}_backup_`
        with pytest.raises((AnalysisException, SparkRuntimeException), match=r"(?i)already exists"):
            spark.sql(f"CALL sail.system.migrate(table => '{db}.src3')").collect()

        # 4. Explicit backup colliding with existing view (different case)
        with pytest.raises((AnalysisException, SparkRuntimeException), match=r"(?i)already exists"):
            spark.sql(f"CALL sail.system.migrate(table => '{db}.src4', backup_table_name => 'BAK4')").collect()
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_create_or_replace_view_rejects_case_insensitive_cycles(spark):
    db1 = "cs_vcycle_direct"
    db2 = "cs_vcycle_mutual"
    db3 = "cs_vcycle_coexist"
    try:
        # 1. Direct qualified & unqualified self-cycle across case mismatch
        spark.sql(f"CREATE DATABASE {db1}")
        spark.sql(f"CREATE VIEW {db1}.v1 AS SELECT 1 AS a")
        with pytest.raises(AnalysisException, match=r"(?i)recursive"):
            spark.sql(f"CREATE OR REPLACE VIEW {db1.upper()}.V1 AS SELECT * FROM {db1}.v1").collect()
        assert spark.sql(f"SELECT a FROM {db1}.v1").collect() == [(1,)]

        spark.sql(f"USE {db1}")
        with pytest.raises(AnalysisException, match=r"(?i)recursive"):
            spark.sql("CREATE OR REPLACE VIEW V1 AS SELECT * FROM v1").collect()
        assert spark.sql(f"SELECT a FROM {db1}.v1").collect() == [(1,)]
        spark.sql("USE default")

        # 2. Mutual cycle across case mismatch (V1 -> v2 -> v1)
        spark.sql(f"CREATE DATABASE {db2}")
        spark.sql(f"CREATE VIEW {db2}.v1 AS SELECT 10 AS a")
        spark.sql(f"CREATE VIEW {db2}.v2 AS SELECT * FROM {db2}.v1")
        with pytest.raises(AnalysisException, match=r"(?i)recursive"):
            spark.sql(f"CREATE OR REPLACE VIEW {db2.upper()}.V1 AS SELECT * FROM {db2}.v2").collect()
        assert spark.sql(f"SELECT a FROM {db2}.v1").collect() == [(10,)]
        assert spark.sql(f"SELECT a FROM {db2}.v2").collect() == [(10,)]

        # 3. Coexisting distinct-case views: replacing exact-case V1 with SELECT FROM v1 is NOT a cycle,
        #    while replacing V1 with SELECT FROM V1 IS a cycle.
        spark.sql(f"CREATE DATABASE {db3}")
        spark.conf.set("spark.sql.caseSensitive", "true")
        try:
            spark.sql(f"CREATE VIEW {db3}.v1 AS SELECT 1 AS a")
            spark.sql(f"CREATE VIEW {db3}.V1 AS SELECT 2 AS a")
        finally:
            spark.conf.set("spark.sql.caseSensitive", "false")

        spark.sql(f"CREATE OR REPLACE VIEW {db3.upper()}.V1 AS SELECT * FROM {db3}.v1").collect()
        assert spark.sql(f"SELECT a FROM {db3}.v1").collect() == [(1,)]
        assert spark.sql(f"SELECT a FROM {db3}.V1").collect() == [(1,)]

        with pytest.raises(AnalysisException, match=r"(?i)recursive"):
            spark.sql(f"CREATE OR REPLACE VIEW {db3.upper()}.V1 AS SELECT * FROM {db3}.V1").collect()
        assert spark.sql(f"SELECT a FROM {db3}.V1").collect() == [(1,)]
    finally:
        spark.conf.set("spark.sql.caseSensitive", "false")
        spark.sql("USE default")
        for db in (db1, db2, db3):
            spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_unsupported_register_view_fails_fast_before_case_insensitive_checks(spark, tmp_path):
    db = "cs_unsup_reg"
    try:
        spark.sql(f"CREATE DATABASE {db}")
        tbl_loc = str(tmp_path / "existing_tbl")
        spark.sql(f"CREATE TABLE {db}.existing_tbl (id INT) USING parquet LOCATION '{tbl_loc}'")

        for target in (f"{db}.existing_tbl", f"{db.upper()}.EXISTING_TBL"):
            with pytest.raises(SparkRuntimeException, match=r"(?i)unsupported catalog capability"):
                spark.sql(
                    f"CALL sail.system.register_view(view => '{target}', metadata_file => 'file:///tmp/v.json')"
                ).collect()
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


@pytest.mark.parametrize(
    ("statement", "error"),
    [
        ("DROP TABLE IF EXISTS {db}.foo PURGE", "expects a table"),
        ("DROP VIEW IF EXISTS {db}.Foo", "expects a view"),
        ("ALTER TABLE {db}.foo RENAME TO moved", "expects a table"),
        ("ALTER VIEW {db}.Foo RENAME TO moved", "expects a view"),
        ("INSERT INTO {db}.foo VALUES (3)", "expects a table"),
        ("ALTER TABLE {db}.foo ADD COLUMNS (extra INT)", "expects a table"),
        ("DROP TABLE {db}.FOO", "ambiguous"),
        ("DROP VIEW {db}.FOO", "ambiguous"),
    ],
)
def test_table_and_view_mutations_respect_exact_spelling(spark, tmp_path, statement, error):
    db = "cs_mixed_objects"
    try:
        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.sql(f"CREATE DATABASE {db} LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
        spark.sql(f"CREATE TABLE {db}.Foo USING parquet AS SELECT 1 AS v")
        spark.sql(f"CREATE VIEW {db}.foo AS SELECT 2 AS v")

        spark.conf.set("spark.sql.caseSensitive", "false")
        with pytest.raises(AnalysisException, match=error):
            spark.sql(statement.format(db=db)).collect()

        spark.conf.set("spark.sql.caseSensitive", "true")
        assert spark.sql(f"SELECT * FROM {db}.Foo").collect() == [(1,)]
        assert spark.sql(f"SELECT * FROM {db}.foo").collect() == [(2,)]
    finally:
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


@pytest.mark.parametrize("operation", ["insert", "insertInto", "writeTo", "add_column", "rename"])
def test_temporary_view_shadows_table_for_mutations(spark, tmp_path, operation):
    def mutate():
        if operation == "insert":
            spark.sql("INSERT OVERWRITE SHADOW SELECT 30 AS id")
        elif operation == "insertInto":
            spark.sql("SELECT 30 AS id").write.insertInto("SHADOW")
        elif operation == "writeTo":
            spark.sql("SELECT 30 AS id").writeTo("SHADOW").append()
        else:
            spark.sql("ALTER TABLE SHADOW ADD COLUMNS (extra INT)")

    db = "cs_shadow_db"
    try:
        spark.sql(f"CREATE DATABASE {db} LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
        spark.sql(f"USE {db}")
        spark.sql("CREATE TABLE shadow USING parquet AS SELECT 10 AS id")
        spark.sql("CREATE TEMP VIEW SHADOW AS SELECT 20 AS id")

        if operation == "rename":
            spark.sql("ALTER TABLE ShAdOw RENAME TO moved")
            assert spark.table("moved").collect() == [(20,)]
            assert not spark.catalog.tableExists(f"{db}.moved")
            assert spark.table("shadow").collect() == [(10,)]
        else:
            error = "VIEW_WRITE_NOT_ALLOWED" if operation == "writeTo" else "EXPECT_TABLE_NOT_VIEW"
            with pytest.raises(AnalysisException, match=error):
                mutate()
            assert spark.table("shadow").collect() == [(20,)]

        assert spark.table(f"{db}.shadow").collect() == [(10,)]
        spark.sql(f"INSERT INTO {db}.SHADOW VALUES (40)")
        assert spark.table(f"{db}.shadow").orderBy("id").collect() == [(10,), (40,)]
    finally:
        spark.sql("USE default")
        spark.sql("DROP VIEW IF EXISTS SHADOW")
        spark.sql("DROP VIEW IF EXISTS moved")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_insert_into_data_source_view_does_not_write_shadowed_table(spark, tmp_path):
    db = "cs_using_db"
    location = escape_sql_string_literal(str(tmp_path / "view"))
    try:
        spark.sql(f"CREATE DATABASE {db} LOCATION '{escape_sql_string_literal(str(tmp_path / 'db'))}'")
        spark.sql(f"USE {db}")
        spark.sql("CREATE TABLE shadow USING parquet AS SELECT 10 AS id")
        spark.sql(f"INSERT OVERWRITE DIRECTORY '{location}' USING parquet SELECT 20 AS id")
        spark.sql(f"CREATE TEMP VIEW SHADOW USING parquet OPTIONS (path '{location}')")

        df = spark.sql("SELECT 30 AS id")
        df.write.insertInto("ShAdOw")
        with pytest.raises(AnalysisException, match="VIEW_WRITE_NOT_ALLOWED"):
            df.writeTo("ShAdOw").append()
        assert spark.table("shadow").orderBy("id").collect() == [(20,), (30,)]
        assert spark.table(f"{db}.shadow").collect() == [(10,)]

        # saveAsTable names a permanent table even when a temporary view shadows it.
        df.write.mode("append").saveAsTable("ShAdOw")
        assert spark.table(f"{db}.shadow").orderBy("id").collect() == [(10,), (30,)]
    finally:
        spark.sql("USE default")
        spark.sql("DROP VIEW IF EXISTS SHADOW")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


def test_persistent_view_preserves_dependency_spelling_across_case_changes(spark):
    db = "cs_view_bindings"
    try:
        spark.sql(f"CREATE DATABASE {db}")
        spark.sql(f"USE {db}")
        spark.sql("CREATE VIEW source_v AS SELECT 11 AS id")
        spark.sql("CREATE VIEW folded_v AS SELECT * FROM SOURCE_V")
        spark.conf.set("spark.sql.caseSensitive", "true")
        assert spark.table("folded_v").collect() == [(11,)]
        spark.sql("CREATE VIEW SOURCE_V AS SELECT 22 AS id")
        spark.sql("CREATE VIEW strict_v AS SELECT * FROM SOURCE_V")
        spark.sql("CREATE VIEW nested_v AS SELECT * FROM folded_v")
        spark.conf.set("spark.sql.caseSensitive", "false")
        assert spark.sql("SELECT * FROM strict_v, nested_v").collect() == [(22, 11)]
        with pytest.raises(AnalysisException, match=r"(?i)recursive"):
            spark.sql("CREATE OR REPLACE VIEW SOURCE_V AS SELECT * FROM strict_v")

        spark.sql("DROP VIEW SOURCE_V")
        for query in ("SELECT * FROM strict_v", "SELECT * FROM SOURCE_V, strict_v"):
            with pytest.raises(AnalysisException, match="TABLE_OR_VIEW_NOT_FOUND"):
                spark.sql(query).collect()
        assert spark.table("nested_v").collect() == [(11,)]
        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.sql("CREATE VIEW SOURCE_V AS SELECT 33 AS id")
        assert spark.sql("SELECT * FROM strict_v, nested_v").collect() == [(33, 11)]
    finally:
        spark.sql("USE default")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")


@pytest.mark.parametrize("source", ["CS_SOURCE", "table_changes('CS_SOURCE', 1)"])
def test_persistent_view_preserves_table_dependency(spark, tmp_path, source):
    db = "cs_bound_table"
    try:
        spark.sql(f"CREATE DATABASE {db} LOCATION '{escape_sql_string_literal(str(tmp_path))}'")
        spark.sql(f"USE {db}")
        spark.sql("CREATE TABLE cs_source (id INT) USING delta TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
        spark.sql("INSERT INTO cs_source VALUES (1)")
        spark.sql(f"CREATE VIEW bound_v AS SELECT id FROM {source}")
        spark.conf.set("spark.sql.caseSensitive", "true")
        spark.sql("INSERT INTO cs_source VALUES (2)")
        assert spark.table("bound_v").orderBy("id").collect() == [(1,), (2,)]
    finally:
        spark.sql("USE default")
        spark.sql(f"DROP DATABASE IF EXISTS {db} CASCADE")
