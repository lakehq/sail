# SPDX-License-Identifier: Apache-2.0

"""Non-SQL Arrow physical type tests for temporal extraction and calendar functions."""

from __future__ import annotations

from decimal import Decimal
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from pyspark.sql import functions as F  # noqa: N812

from pysail.tests._dev.spark.utils.arrow_ipc import write_arrow_table

if TYPE_CHECKING:
    from pathlib import Path

pytestmark = pytest.mark.spark(skip_if_jvm=True, reason="Sail Arrow IPC reader for non-Spark physical Arrow types")


def test_arrow_nanosecond_extract_second_and_wide_second_timestamps(spark, tmp_path: Path) -> None:
    old_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        # SPARK-57340: Timestamp(Nanosecond) & Duration(Nanosecond) preserve 9 fractional digits in EXTRACT(SECOND)
        # Wide Timestamp(Second): +-400,000 years exceeds microsecond i64 range (+-294,247 years)
        wide_sec = 400_000 * 365 * 86_400
        table = pa.table(
            {
                "id": pa.array([1], type=pa.int32()),
                "ts_ns": pa.array([45_123_456_789], type=pa.timestamp("ns", tz="UTC")),
                "dur_ns": pa.array([45_987_654_321], type=pa.duration("ns")),
                "wide": pa.array(
                    [{"ts_s": wide_sec}],
                    type=pa.struct([("ts_s", pa.timestamp("s", tz="UTC"))]),
                ),
                "d64": pa.array([86_400_000 * 31], type=pa.date64()),
            }
        )
        src = write_arrow_table(tmp_path / "arrow_trunc_extract_src", table)
        df = spark.read.format("arrow").load(str(src))
        row = df.select(
            F.expr("EXTRACT(SECOND FROM ts_ns)").alias("sec_ts_ns"),
            F.expr("EXTRACT(SECOND FROM dur_ns)").alias("sec_dur_ns"),
            F.expr("EXTRACT(YEAR FROM wide.ts_s) > 399000").alias("wide_year_ok"),
            F.last_day("d64").cast("string").alias("d64_last_day"),
        ).collect()[0]
        assert row.sec_ts_ns == Decimal("45.123456789")
        assert row.sec_dur_ns == Decimal("45.987654321")
        assert row.wide_year_ok is True
        assert row.d64_last_day == "1970-02-28"
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_tz)
