# SPDX-License-Identifier: Apache-2.0

from __future__ import annotations

from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyarrow import ipc

from pysail.testing.spark.session import spark_connect_server, spark_session_factory

if TYPE_CHECKING:
    from pathlib import Path


def _write_arrow_file(directory: Path, table: pa.Table) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    file_path = directory / "part-0.arrow"
    with pa.OSFile(str(file_path), "wb") as sink, ipc.new_file(sink, table.schema) as writer:
        writer.write_table(table)
    return directory


@pytest.fixture(scope="module")
def cluster_remote():
    with spark_connect_server(envs={"SAIL_MODE": "local-cluster", "SAIL_CLUSTER__TASK_MAX_ATTEMPTS": "1"}) as server:
        yield server.remote


@pytest.mark.spark(version=">=4.1", reason="Uses Spark 4.1 TIME type")
@pytest.mark.parametrize("session_timezone", ["America/Los_Angeles"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_dataframe_csv_and_json_sink_options_and_to_csv_to_json_parity(spark, tmp_path: Path) -> None:
    old_time_enabled = spark.conf.get("spark.sql.timeType.enabled", "false")
    spark.conf.set("spark.sql.timeType.enabled", "true")
    try:
        df = spark.sql(
            "SELECT * FROM VALUES "
            "(1, TIMESTAMP '2020-12-12 09:12:12', TIMESTAMP_NTZ '2020-12-12 17:12:12', DATE '2020-12-12', TIME '14:30:00'), "
            "(2, TIMESTAMP '2020-12-12 09:12:12.120000', TIMESTAMP_NTZ '2020-12-12 17:12:12.120000', DATE '2024-01-15', TIME '14:30:00.120000'), "
            "(3, TIMESTAMP '2020-12-12 09:12:12.123400', TIMESTAMP_NTZ '2020-12-12 17:12:12.123400', DATE '1970-01-01', TIME '14:30:00.123400') "
            "AS t(id, ts, ntz, d, tm)"
        )
        expected = (
            df.selectExpr(
                "id",
                "to_csv(struct(id, ts, ntz, d, tm)) AS csv_line",
                "to_json(struct(id, ts, ntz, d, tm)) AS json_line",
            )
            .orderBy("id")
            .collect()
        )

        csv_dir = tmp_path / "df_csv_def"
        json_dir = tmp_path / "df_json_def"
        df.coalesce(1).orderBy("id").write.csv(str(csv_dir))
        df.coalesce(1).orderBy("id").write.json(str(json_dir))

        csv_lines = [
            line for p in sorted(csv_dir.glob("*.csv")) for line in p.read_text(encoding="utf-8").splitlines() if line
        ]
        json_lines = [
            line for p in sorted(json_dir.glob("*.json")) for line in p.read_text(encoding="utf-8").splitlines() if line
        ]
        assert csv_lines == [r.csv_line for r in expected]
        assert json_lines == [r.json_line for r in expected]
        assert "2020-12-12T09:12:12.000-08:00" in csv_lines[0]
        assert '"ts":"2020-12-12T09:12:12.000-08:00"' in json_lines[0]

        # DataFrame write.option(...) -> read.option(...) round-trip across all 5 temporal options.
        custom_opts = {
            "timeZone": "+05:30:45",
            "timestampFormat": "yyyy/MM/dd HH:mm:ss.SSSSSS XXXXX",
            "timestampNTZFormat": "yyyy/MM/dd HH:mm:ss.SSSSSS",
            "dateFormat": "dd-MM-yyyy",
            "timeFormat": "HH-mm-ss.SSSSSS",
        }
        schema = "id INT, ts TIMESTAMP, ntz TIMESTAMP_NTZ, d DATE, tm TIME(6)"
        for fmt in ("csv", "json"):
            out_dir = tmp_path / f"df_{fmt}_custom"
            writer = df.coalesce(1).orderBy("id").write.format(fmt)
            reader = spark.read.format(fmt).schema(schema)
            for k, v in custom_opts.items():
                writer = writer.option(k, v)
                reader = reader.option(k, v)
            if fmt == "csv":
                writer = writer.option("header", "true")
                reader = reader.option("header", "true")
            writer.save(str(out_dir))

            got = (
                reader.load(str(out_dir))
                .selectExpr(
                    "id",
                    "unix_micros(ts) AS ts_us",
                    "CAST(ntz AS STRING) AS ntz_s",
                    "CAST(d AS STRING) AS d_s",
                    "CAST(tm AS STRING) AS tm_s",
                )
                .orderBy("id")
                .collect()
            )
            want = (
                df.selectExpr(
                    "id",
                    "unix_micros(ts) AS ts_us",
                    "CAST(ntz AS STRING) AS ntz_s",
                    "CAST(d AS STRING) AS d_s",
                    "CAST(tm AS STRING) AS tm_s",
                )
                .orderBy("id")
                .collect()
            )
            assert [tuple(r) for r in got] == [tuple(r) for r in want]
    finally:
        spark.conf.set("spark.sql.timeType.enabled", old_time_enabled)


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Sail Arrow IPC reader for Dictionary, RunEndEncoded, Date64, and Time32 types",
)
@pytest.mark.parametrize("session_timezone", ["+05:30:45"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_arrow_encoded_and_foreign_time_csv_json_round_trip(spark, tmp_path: Path) -> None:
    ts_vals = pa.array([0, 1_705_314_030_123_456], type=pa.timestamp("us", tz="UTC"))
    ntz_vals = pa.array([1_705_314_030_123_456, 0], type=pa.timestamp("us"))
    d_vals = pa.array([0, 19_737], type=pa.date32())
    t32_s = pa.array([52_245, 0], type=pa.time32("s"))
    t32_ms = pa.array([52_245_500, 1_234], type=pa.time32("ms"))
    t64_ns = pa.array([52_245_123_456_789, 100], type=pa.time64("ns"))

    encoded_src = _write_arrow_file(
        tmp_path / "encoded_temporal_io_src",
        pa.table(
            {
                "id": pa.array([1, 2], type=pa.int32()),
                "ts_dict": pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), ts_vals),
                "ts_ree": pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int32()), ts_vals),
                "d_dict": pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), d_vals),
                "ntz_ree": pa.RunEndEncodedArray.from_arrays(pa.array([1, 2], type=pa.int32()), ntz_vals),
                "t_sec": t32_s,
                "t_ms": t32_ms,
                "t_ns": pa.DictionaryArray.from_arrays(pa.array([0, 1], type=pa.int8()), t64_ns),
            }
        ),
    )
    enc_df = spark.read.format("arrow").load(str(encoded_src))

    # 1. Default format options emit .000 / .123 millisecond timestamps and full fractional TIME.
    def_csv_dir = tmp_path / "encoded_def_csv"
    def_json_dir = tmp_path / "encoded_def_json"
    enc_df.coalesce(1).write.format("csv").option("header", "true").save(str(def_csv_dir))
    enc_df.coalesce(1).write.format("json").save(str(def_json_dir))

    def_csv_txt = "\n".join(p.read_text(encoding="utf-8") for p in def_csv_dir.glob("*.csv"))
    def_json_txt = "\n".join(p.read_text(encoding="utf-8") for p in def_json_dir.glob("*.json"))
    assert "1970-01-01T05:30:45.000+05:30:45" in def_csv_txt
    assert "1970-01-01T00:00:00.000" in def_csv_txt
    assert '"ts_dict":"1970-01-01T05:30:45.000+05:30:45"' in def_json_txt
    assert '"t_sec":"14:30:45"' in def_json_txt
    assert '"t_ms":"14:30:45.5"' in def_json_txt
    assert '"t_ns":"14:30:45.123456789"' in def_json_txt

    # 2. Microsecond timestampFormat / timestampNTZFormat preserves all 6 fractional digits on round-trip.
    us_opts = {
        "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss[.SSSSSS][XXXXX]",
        "timestampNTZFormat": "yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]",
    }
    csv_dir = tmp_path / "encoded_csv_out"
    json_dir = tmp_path / "encoded_json_out"
    enc_df.write.format("csv").option("header", "true").options(**us_opts).save(str(csv_dir))
    enc_df.write.format("json").options(**us_opts).save(str(json_dir))

    io_schema = (
        "id INT, ts_dict TIMESTAMP, ts_ree TIMESTAMP, d_dict DATE, ntz_ree TIMESTAMP_NTZ, "
        "t_sec TIME(0), t_ms TIME(3), t_ns TIME(9)"
    )
    expected_rows = [
        (1, 0, 0, "1970-01-01", "2024-01-15 10:20:30.123456", "14:30:45", "14:30:45.5", "14:30:45.123456789"),
        (
            2,
            1_705_314_030_123_456,
            1_705_314_030_123_456,
            "2024-01-15",
            "1970-01-01 00:00:00",
            "00:00:00",
            "00:00:01.234",
            "00:00:00.0000001",
        ),
    ]
    for fmt, directory, extra_opts in [
        ("csv", csv_dir, {"header": "true", **us_opts}),
        ("csv", csv_dir, {"header": "true", "multiLine": "true", **us_opts}),
        ("json", json_dir, us_opts),
    ]:
        reader = spark.read.format(fmt).schema(io_schema)
        for key, val in extra_opts.items():
            reader = reader.option(key, val)
        got = (
            reader.load(str(directory))
            .selectExpr(
                "id",
                "unix_micros(ts_dict) AS ts_d",
                "unix_micros(ts_ree) AS ts_r",
                "CAST(d_dict AS STRING) AS d_s",
                "CAST(ntz_ree AS STRING) AS ntz_s",
                "CAST(t_sec AS STRING) AS ts0",
                "CAST(t_ms AS STRING) AS ts3",
                "CAST(t_ns AS STRING) AS ts9",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in got] == expected_rows


@pytest.mark.spark(skip_if_jvm=True, reason="Sail local-cluster execution")
@pytest.mark.parametrize(
    ("tz", "expected_ts_text"),
    [
        ("America/Los_Angeles", "1969-12-31T16:00:00.000-08:00"),
        ("+05:30:45", "1970-01-01T05:30:45.000+05:30:45"),
    ],
)
def test_cluster_csv_and_json_write_honor_session_timezone_and_options(
    cluster_remote, tmp_path: Path, tz: str, expected_ts_text: str
) -> None:
    """Distributed CSV and JSON writers/readers round-trip SparkCsvSink/SparkJsonSink and
    FileTemporalOptionsNode across workers, emitting Spark 4.x .000 ISO defaults (#C2) and
    honoring per-write/per-read format overrides."""
    csv_dir = tmp_path / "cluster_csv"
    json_dir = tmp_path / "cluster_json"
    with spark_session_factory(cluster_remote) as sessions:
        spark = sessions.create()
        spark.conf.set("spark.sql.timeType.enabled", "true")
        spark.sql(f"SET TIME ZONE '{tz}'").collect()
        df = spark.sql(
            "SELECT /*+ REPARTITION(2) */ id, timestamp_seconds(0) AS ts, "
            "DATE '2024-01-15' AS d, TIMESTAMP_NTZ '2024-01-15 10:20:30' AS ntz, "
            "TIME '14:30:00.5' AS tm FROM range(2)"
        )
        df.write.option("header", "true").csv(str(csv_dir))
        df.write.json(str(json_dir))

        csv_text = "\n".join(p.read_text(encoding="utf-8") for p in sorted(csv_dir.glob("*.csv")))
        json_text = "\n".join(p.read_text(encoding="utf-8") for p in sorted(json_dir.glob("*.json")))
        assert expected_ts_text in csv_text, csv_text
        assert "2024-01-15T10:20:30.000" in csv_text, csv_text
        assert "1970-01-01T00:00:00.000Z" not in csv_text, csv_text
        assert f'"ts":"{expected_ts_text}"' in json_text, json_text
        assert '"ntz":"2024-01-15T10:20:30.000"' in json_text, json_text
        assert "1970-01-01T00:00:00.000Z" not in json_text, json_text

        schema = "id BIGINT, ts TIMESTAMP, d DATE, ntz TIMESTAMP_NTZ, tm TIME(3)"
        for fmt, out_dir, opts in [("csv", csv_dir, {"header": "true"}), ("json", json_dir, {})]:
            reader = spark.read.format(fmt).schema(schema)
            for k, v in opts.items():
                reader = reader.option(k, v)
            rows = (
                reader.load(str(out_dir))
                .repartition(2, "id")
                .selectExpr(
                    "id",
                    "unix_seconds(ts) AS ep",
                    "CAST(d AS STRING) AS ds",
                    "CAST(ntz AS STRING) AS ntzs",
                    "CAST(tm AS STRING) AS tms",
                )
                .orderBy("id")
                .collect()
            )
            assert [(r.id, r.ep, r.ds, r.ntzs, r.tms) for r in rows] == [
                (0, 0, "2024-01-15", "2024-01-15 10:20:30", "14:30:00.5"),
                (1, 0, "2024-01-15", "2024-01-15 10:20:30", "14:30:00.5"),
            ]

        # Custom per-write/per-read options over distributed worker tasks (overriding active session TZ).
        opt_json_dir = tmp_path / "cluster_json_opts"
        custom_opts = {
            "timeZone": "Asia/Kathmandu",
            "timestampFormat": "yyyy/MM/dd HH:mm:ss XXX",
            "timestampNTZFormat": "yyyy/MM/dd HH:mm:ss",
            "dateFormat": "dd-MM-yyyy",
            "timeFormat": "HH-mm-ss.SSS",
        }
        opt_df = spark.sql(
            "SELECT /*+ REPARTITION(2) */ id, timestamp_seconds(1705320000) AS ts, "
            "DATE '2024-01-15' AS d, TIMESTAMP_NTZ '2024-01-15 10:20:30' AS ntz, "
            "CAST(TIME '14:30:00.5' AS TIME(3)) AS tm FROM range(2)"
        )
        opt_df.write.options(**custom_opts).json(str(opt_json_dir))
        opt_json_text = "\n".join(p.read_text(encoding="utf-8") for p in sorted(opt_json_dir.glob("*.json")))
        assert '"ts":"2024/01/15 17:45:00 +05:45"' in opt_json_text, opt_json_text
        assert '"tm":"14-30-00.500"' in opt_json_text, opt_json_text

        opt_rows = (
            spark.read.options(**custom_opts)
            .schema(schema)
            .json(str(opt_json_dir))
            .repartition(2, "id")
            .selectExpr("id", "unix_seconds(ts) AS ep", "CAST(d AS STRING) AS ds", "CAST(tm AS STRING) AS tms")
            .orderBy("id")
            .collect()
        )
        assert [(r.id, r.ep, r.ds, r.tms) for r in opt_rows] == [
            (0, 1_705_320_000, "2024-01-15", "14:30:00.5"),
            (1, 1_705_320_000, "2024-01-15", "14:30:00.5"),
        ]


@pytest.mark.spark(
    skip_if_jvm=True,
    reason="Sail Arrow IPC reader for physical NULL outer Struct buffers and unreferenced Dictionary slots",
)
@pytest.mark.parametrize("session_timezone", ["+05:30:45"], indirect=True)
@pytest.mark.usefixtures("session_timezone")
def test_inactive_struct_and_unreferenced_dictionary_slots_and_active_json_error(spark, tmp_path: Path) -> None:
    # Row 1 has a NULL outer struct whose backing child buffers hold out-of-range Time32(-1)
    # and i64::MIN Timestamp; Dictionary columns also carry an unreferenced index-2 slot with
    # out-of-range values that neither row 0 nor row 1 references.
    i64_min = -(1 << 63)
    struct_ty = pa.struct([("ts", pa.timestamp("us", tz="UTC")), ("tm", pa.time32("s"))])
    inner_ts = pa.array([0, i64_min], type=pa.timestamp("us", tz="UTC"))
    inner_tm = pa.array([52_245, 999_999], type=pa.time32("s"))
    outer_struct = pa.StructArray.from_arrays(
        [inner_ts, inner_tm],
        fields=list(struct_ty),
        mask=pa.array([False, True], type=pa.bool_()),
    )
    dict_ts = pa.DictionaryArray.from_arrays(
        pa.array([0, None], type=pa.int8()),
        pa.array([0, 1_705_314_030_000_000, i64_min], type=pa.timestamp("us", tz="UTC")),
    )
    dict_tm = pa.DictionaryArray.from_arrays(
        pa.array([0, 1], type=pa.int8()),
        pa.array([52_245, 0, 999_999], type=pa.time32("s")),
    )

    inactive_src = _write_arrow_file(
        tmp_path / "inactive_slots_src",
        pa.table(
            {
                "id": pa.array([1, 2], type=pa.int32()),
                "s": outer_struct,
                "d_ts": dict_ts,
                "d_tm": dict_tm,
            }
        ),
    )
    df = spark.read.format("arrow").load(str(inactive_src))

    json_out = tmp_path / "inactive_slots_json"
    csv_out = tmp_path / "inactive_slots_csv"
    df.coalesce(1).write.json(str(json_out))
    df.select("id", "d_ts", "d_tm").coalesce(1).write.option("header", "true").csv(str(csv_out))

    json_txt = "\n".join(p.read_text(encoding="utf-8") for p in sorted(json_out.glob("*.json")))
    csv_txt = "\n".join(p.read_text(encoding="utf-8") for p in sorted(csv_out.glob("*.csv")))
    assert '"ts":"1970-01-01T05:30:45.000+05:30:45","tm":"14:30:45"' in json_txt
    assert "1970-01-01T05:30:45.000+05:30:45,14:30:45" in csv_txt

    # Conversely, an active non-null out-of-range Time32 value must propagate its encoding error.
    bad_src = _write_arrow_file(
        tmp_path / "active_bad_slot_src",
        pa.table({"id": pa.array([1], type=pa.int32()), "tm": pa.array([999_999], type=pa.time32("s"))}),
    )
    with pytest.raises(Exception, match="Failed to convert 999999 to temporal"):
        spark.read.format("arrow").load(str(bad_src)).write.json(str(tmp_path / "active_bad_json"))


@pytest.mark.spark(version=">=4.1", reason="Uses Spark 4.1 TIME type")
def test_empty_json_strings_yield_null_with_all_optional_formats(spark, tmp_path: Path) -> None:
    old_time_enabled = spark.conf.get("spark.sql.timeType.enabled", "false")
    spark.conf.set("spark.sql.timeType.enabled", "true")
    try:
        json_dir = tmp_path / "empty_str_opt_fmt"
        json_dir.mkdir(parents=True, exist_ok=True)
        (json_dir / "part-0.json").write_text(
            '{"id":1,"d":"","ts":"","ntz":"","tm":""}\n'
            '{"id":2,"d":"2024-06-15","ts":"2024-06-15 12:30:00","ntz":"2024-06-15 12:30:00","tm":"14:30:45"}\n',
            encoding="utf-8",
        )
        rows = (
            spark.read.schema("id INT, d DATE, ts TIMESTAMP, ntz TIMESTAMP_NTZ, tm TIME(0)")
            .options(
                timeZone="UTC",
                dateFormat="[yyyy-MM-dd]",
                timestampFormat="[yyyy-MM-dd HH:mm:ss]",
                timestampNTZFormat="[yyyy-MM-dd HH:mm:ss]",
                timeFormat="[HH:mm:ss]",
            )
            .json(str(json_dir))
            .selectExpr(
                "id",
                "CAST(d AS STRING) AS ds",
                "unix_seconds(ts) AS ep",
                "CAST(ntz AS STRING) AS ntzs",
                "CAST(tm AS STRING) AS tms",
            )
            .orderBy("id")
            .collect()
        )
        assert [tuple(r) for r in rows] == [
            (1, None, None, None, None),
            (2, "2024-06-15", 1_718_454_600, "2024-06-15 12:30:00", "14:30:45"),
        ]
    finally:
        spark.conf.set("spark.sql.timeType.enabled", old_time_enabled)


@pytest.mark.spark(version=">=4.1", reason="Uses Spark 4.1 TIME type")
def test_hive_partition_time_precision_truncation(spark, tmp_path: Path) -> None:
    old_time_enabled = spark.conf.get("spark.sql.timeType.enabled", "false")
    spark.conf.set("spark.sql.timeType.enabled", "true")
    try:
        root_dir = tmp_path / "hive_time_p2"
        part_dir = root_dir / "p=12%3A34%3A56.789"
        part_dir.mkdir(parents=True, exist_ok=True)
        (part_dir / "part-0.json").write_text('{"id":1}\n', encoding="utf-8")

        rows = (
            spark.read.schema("id INT, p TIME(2)")
            .json(str(root_dir))
            .selectExpr("id", "CAST(p AS STRING) AS ps")
            .collect()
        )
        assert [tuple(r) for r in rows] == [(1, "12:34:56.78")]
    finally:
        spark.conf.set("spark.sql.timeType.enabled", old_time_enabled)
