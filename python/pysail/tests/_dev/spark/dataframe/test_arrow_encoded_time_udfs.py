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
