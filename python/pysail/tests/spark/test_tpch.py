# SPDX-License-Identifier: Apache-2.0

import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from pysail.testing.spark.utils.plan import normalize_plan_text
from pysail.testing.spark.utils.sql import format_show_string, parse_show_string


def _find_tpcgen_cli() -> str:
    candidate = Path(sys.executable).parent / ("tpcgen-cli.exe" if sys.platform == "win32" else "tpcgen-cli")
    if candidate.is_file():
        return str(candidate)
    executable = shutil.which("tpcgen-cli")
    if executable is not None:
        return executable
    msg = "tpcgen-cli executable not found"
    raise FileNotFoundError(msg)


@pytest.fixture(scope="module")
def tpch_dir(tmp_path_factory):
    output_dir = tmp_path_factory.mktemp("tpch")
    subprocess.run(
        [
            _find_tpcgen_cli(),
            "tpch",
            "parquet",
            "-s",
            "0.001",
            "--output-dir",
            str(output_dir),
            "--quiet",
        ],
        check=True,
    )
    return output_dir


@pytest.fixture(scope="module", autouse=True)
def data(spark, tpch_dir):
    tables = []
    for path in sorted(tpch_dir.glob("*.parquet")):
        table = path.stem
        spark.read.parquet(str(path)).createOrReplaceTempView(table)
        tables.append(table)
    yield
    for table in tables:
        spark.catalog.dropTempView(table)


@pytest.mark.parametrize("query", [f"q{x + 1}" for x in range(22)], ids=[f"{x + 1:02}" for x in range(22)])
@pytest.mark.spark(skip_if_jvm=True, reason="slow tests in JVM Spark")
@pytest.mark.yamlsnapshot(group="result")
def test_derived_tpch_query_result(spark, query, snapshot):
    for sql in read_sql(query):
        result = spark.sql(sql)._show_string(n=0x7FFFFFFF, truncate=False)  # noqa: SLF001
        table = format_show_string(parse_show_string(result))
        assert table == snapshot


@pytest.mark.parametrize("query", [f"q{x + 1}" for x in range(22)], ids=[f"{x + 1:02}" for x in range(22)])
@pytest.mark.spark(skip_if_jvm=True, reason="different plans in JVM Spark")
@pytest.mark.yamlsnapshot(group="plan")
def test_derived_tpch_query_plan(spark, query, snapshot):
    for sql in read_sql(query):
        # `spark.sql` will have the side effect for DDL statements.
        # This is needed so that the temporary view is created for subsequent queries.
        plan = normalize_plan_text(spark.sql(sql)._explain_string())  # noqa: SLF001
        assert plan == snapshot


def read_sql(query):
    path = Path(__file__).parent.parent.parent / "data" / "tpch" / "queries" / f"{query}.sql"
    with open(path) as f:
        text = f.read()
    for sql in text.split(";"):
        sql = sql.strip()  # noqa: PLW2901
        sql = sql.replace("create view", "create temp view")  # noqa: PLW2901
        if sql:
            yield sql


def is_ddl(sql):
    return any(x in sql for x in ("create view", "create temp view", "drop view"))
