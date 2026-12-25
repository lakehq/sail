# SPDX-License-Identifier: Apache-2.0

"""Regression tests for Dictionary and RunEndEncoded inputs across TIME, format, and epoch UDFs."""

from pathlib import Path

import pyarrow as pa
import pytest
from pyarrow import ipc

from pysail.testing.spark.utils.common import is_jvm_spark

pytestmark = pytest.mark.skipif(
    is_jvm_spark(),
    reason="JVM Spark does not expose physical Arrow IPC table reader",
)


def _write_encoded_temporal_ipc(path: Path) -> None:
    dict_time_str = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, None, 0], type=pa.int32()),
        # Slot 2 is unreferenced malformed garbage; lifted evaluation must never touch inactive slots!
        pa.array(["09:15:30.25", "18:45:10.5", "NOT_A_TIME_UNREFERENCED"], type=pa.utf8()),
    )
    ree_large_time_str = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 3, 4], type=pa.int32()),
        pa.array(["09:15:30.25", "invalid-time", None], type=pa.large_utf8()),
    )
    dict_time64_us = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, None, 0], type=pa.int32()),
        pa.array([33_330_250_000, 67_510_500_000, 12_000_000_000], type=pa.time64("us")),
    )
    ree_time64_ns = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 3, 4], type=pa.int32()),
        pa.array([36_000_123_456_789, None, 72_000_987_654_321], type=pa.time64("ns")),
    )
    ree_epoch_s = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 3, 4], type=pa.int32()),
        pa.array([0, None, 1_705_320_000], type=pa.int64()),
    )
    dict_fmt = pa.DictionaryArray.from_arrays(
        pa.array([0, 0, 0, 1], type=pa.int16()),
        pa.array(["yyyy-MM-dd HH:mm:ss z", "yyyy-MM-dd HH:mm:ss XXX"], type=pa.utf8()),
    )

    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("dict_time_str", dict_time_str.type),
            pa.field("ree_large_time_str", ree_large_time_str.type),
            pa.field(
                "dict_time64_us",
                dict_time64_us.type,
                metadata={b"SPARK::time::precision": b"2"},
            ),
            pa.field(
                "ree_time64_ns",
                ree_time64_ns.type,
                metadata={b"SPARK::time::precision": b"9"},
            ),
            pa.field("ree_epoch_s", ree_epoch_s.type),
            pa.field("dict_fmt", dict_fmt.type),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([0, 1, 2, 3], type=pa.int32()),
            dict_time_str,
            ree_large_time_str,
            dict_time64_us,
            ree_time64_ns,
            ree_epoch_s,
            dict_fmt,
        ],
        schema=schema,
    )
    with ipc.new_file(path, schema) as writer:
        writer.write_batch(batch)


def test_encoded_dictionary_and_ree_time_format_and_epoch_udfs(spark, tmp_path):
    ipc_file = tmp_path / "encoded_temporal.arrow"
    _write_encoded_temporal_ipc(ipc_file)

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "Europe/Dublin")
        spark.read.format("arrow").load(str(ipc_file)).createOrReplaceTempView("enc_t")

        df = spark.sql(
            """
            SELECT /*+ REPARTITION(2, id) */
              id,
              CAST(to_time(dict_time_str) AS STRING) AS parsed_t,
              CAST(try_to_time(ree_large_time_str) AS STRING) AS try_parsed_t,
              time_diff('MINUTE', dict_time64_us, TIME '10:00:00') AS diff_min,
              CAST(time_trunc('HOUR', dict_time64_us) AS STRING) AS trunc_us,
              typeof(time_trunc('SECOND', ree_time64_ns)) AS trunc_ns_tp,
              CAST(dict_time64_us + INTERVAL '1' HOUR AS STRING) AS plus_1h,
              typeof(ree_time64_ns - INTERVAL '1' SECOND) AS sub_ns_tp,
              date_format(ree_time64_ns, 'HH:mm:ss.SSSSSSSSS') AS fmt_ns,
              from_unixtime(ree_epoch_s, dict_fmt) AS unix_fmt,
              time_to_millis(dict_time64_us) AS to_ms
            FROM enc_t
            ORDER BY id
            """
        )
        rows = [row.asDict() for row in df.collect()]
        assert rows == [
            {
                "id": 0,
                "parsed_t": "09:15:30.25",
                "try_parsed_t": "09:15:30.25",
                "diff_min": 44,
                "trunc_us": "09:00:00",
                "trunc_ns_tp": "time(9)",
                "plus_1h": "10:15:30.25",
                "sub_ns_tp": "time(9)",
                "fmt_ns": "10:00:00.123456789",
                "unix_fmt": "1970-01-01 01:00:00 IST",
                "to_ms": 33_330_250,
            },
            {
                "id": 1,
                "parsed_t": "18:45:10.5",
                "try_parsed_t": "09:15:30.25",
                "diff_min": -525,
                "trunc_us": "18:00:00",
                "trunc_ns_tp": "time(9)",
                "plus_1h": "19:45:10.5",
                "sub_ns_tp": "time(9)",
                "fmt_ns": "10:00:00.123456789",
                "unix_fmt": "1970-01-01 01:00:00 IST",
                "to_ms": 67_510_500,
            },
            {
                "id": 2,
                "parsed_t": None,
                "try_parsed_t": None,
                "diff_min": None,
                "trunc_us": None,
                "trunc_ns_tp": "time(9)",
                "plus_1h": None,
                "sub_ns_tp": "time(9)",
                "fmt_ns": None,
                "unix_fmt": None,
                "to_ms": None,
            },
            {
                "id": 3,
                "parsed_t": "09:15:30.25",
                "try_parsed_t": None,
                "diff_min": 44,
                "trunc_us": "09:00:00",
                "trunc_ns_tp": "time(9)",
                "plus_1h": "10:15:30.25",
                "sub_ns_tp": "time(9)",
                "fmt_ns": "20:00:00.987654321",
                "unix_fmt": "2024-01-15 12:00:00 Z",
                "to_ms": 33_330_250,
            },
        ]
    finally:
        spark.sql("DROP VIEW IF EXISTS enc_t")
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_date_format_nanosecond_timestamp_ntz_preserves_9_digits_and_rejects_zone_tokens(spark, tmp_path):
    ipc_file = tmp_path / "ns_timestamp_ntz.arrow"
    # 2024-01-15 12:00:45.123456789 and 2024-07-04 23:59:59.987654321 in wall-clock nanoseconds since epoch
    ns_jan = 1_705_320_045_123_456_789
    ns_jul = 1_720_137_599_987_654_321

    flat_ts_ns = pa.array([ns_jan, None, ns_jul], type=pa.timestamp("ns"))
    dict_ts_ns = pa.DictionaryArray.from_arrays(
        pa.array([0, None, 1], type=pa.int32()),
        pa.array([ns_jan, ns_jul], type=pa.timestamp("ns")),
    )
    ree_ts_ns = pa.RunEndEncodedArray.from_arrays(
        pa.array([1, 2, 3], type=pa.int32()),
        pa.array([ns_jan, None, ns_jul], type=pa.timestamp("ns")),
    )

    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("flat_ts_ns", flat_ts_ns.type),
            pa.field("dict_ts_ns", dict_ts_ns.type),
            pa.field("ree_ts_ns", ree_ts_ns.type),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([0, 1, 2], type=pa.int32()),
            flat_ts_ns,
            dict_ts_ns,
            ree_ts_ns,
        ],
        schema=schema,
    )
    with ipc.new_file(ipc_file, schema) as writer:
        writer.write_batch(batch)

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        spark.read.format("arrow").load(str(ipc_file)).createOrReplaceTempView("ns_ntz_t")

        rows = [
            row.asDict()
            for row in spark.sql(
                """
                SELECT
                  id,
                  date_format(flat_ts_ns, 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS') AS flat_fmt,
                  date_format(dict_ts_ns, 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS') AS dict_fmt,
                  date_format(ree_ts_ns, 'yyyy-MM-dd HH:mm:ss.SSSSSSSSS') AS ree_fmt
                FROM ns_ntz_t
                ORDER BY id
                """
            ).collect()
        ]
        assert rows == [
            {
                "id": 0,
                "flat_fmt": "2024-01-15 12:00:45.123456789",
                "dict_fmt": "2024-01-15 12:00:45.123456789",
                "ree_fmt": "2024-01-15 12:00:45.123456789",
            },
            {
                "id": 1,
                "flat_fmt": None,
                "dict_fmt": None,
                "ree_fmt": None,
            },
            {
                "id": 2,
                "flat_fmt": "2024-07-04 23:59:59.987654321",
                "dict_fmt": "2024-07-04 23:59:59.987654321",
                "ree_fmt": "2024-07-04 23:59:59.987654321",
            },
        ]

        for bad_query in (
            "SELECT date_format(flat_ts_ns, 'yyyy-MM-dd HH:mm:ss z') FROM ns_ntz_t",
            "SELECT date_format(flat_ts_ns, 'yyyy-MM-dd HH:mm:ss XXX') FROM ns_ntz_t",
        ):
            with pytest.raises(Exception, match="INVALID_PARAMETER_VALUE"):
                spark.sql(bad_query).collect()
    finally:
        spark.sql("DROP VIEW IF EXISTS ns_ntz_t")
        spark.conf.set("spark.sql.session.timeZone", prev_tz)
