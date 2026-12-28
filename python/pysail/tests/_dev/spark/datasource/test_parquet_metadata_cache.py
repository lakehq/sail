# SPDX-License-Identifier: Apache-2.0

import json
import time

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pysail.testing._dev.isolated_server import isolated_spark_connect_server
from pysail.testing.spark.session import spark_session_factory


@pytest.mark.spark(version=">=4", reason="SparkSession.stop() releases the server session in PySpark 4+")
def test_parquet_metadata_cache_metrics(tmp_path):
    # Keep the small footer cached. A single oversized footer should be rejected.
    small = tmp_path / "small.parquet"
    large = tmp_path / "large.parquet"
    pq.write_table(pa.table({"x": range(10)}), small)
    pq.write_table(pa.table({"x": range(512)}), large, row_group_size=1)
    limit = 32 * 1024
    envs = {
        "SAIL_TELEMETRY__EXPORTER__SYSTEM__SIGNALS": '["metrics"]',
        "SAIL_TELEMETRY__METRICS_EXPORT_INTERVAL_SECS": "1",
        "SAIL_PARQUET__FILE_METADATA_CACHE__TYPE": "session",
        "SAIL_PARQUET__FILE_METADATA_CACHE__SIZE_LIMIT": str(limit),
    }
    with (
        isolated_spark_connect_server(mode="local", envs=envs) as server,
        spark_session_factory(server.remote) as sessions,
    ):
        observer = sessions.create()

        def wait_for_cache(entries, *, evicted):
            deadline = time.monotonic() + 20
            while True:
                rows = observer.sql("""
                    SELECT name, max_by(to_json(value), timestamp) AS latest,
                           max(CAST(get_json_object(to_json(value), '$.count') AS BIGINT)) AS peak
                    FROM system.telemetry.metrics
                    WHERE name LIKE 'parquet.file_metadata_cache.%'
                    GROUP BY name
                """).collect()
                samples = {row.name.rsplit(".", 1)[-1]: row for row in rows}
                if samples.keys() >= {"bytes", "entries", "evictions"}:
                    count = json.loads(samples["entries"].latest)["count"]
                    size = json.loads(samples["bytes"].latest)["count"]
                    if count == entries and (samples["evictions"].peak > 0) == evicted:
                        assert (0 < size <= limit) if entries else size == 0
                        return size
                assert time.monotonic() < deadline, rows
                time.sleep(0.2)

        reader = sessions.create()
        reader.read.parquet(str(small)).explain()
        size = wait_for_cache(1, evicted=False)
        reader.read.parquet(str(large)).explain()
        assert wait_for_cache(1, evicted=True) == size
        reader.stop()
        wait_for_cache(0, evicted=True)
