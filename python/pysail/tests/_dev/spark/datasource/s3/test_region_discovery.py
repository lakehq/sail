# SPDX-License-Identifier: Apache-2.0

"""Reading an S3 bucket must discover its region when the configured region is a different one."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

from pysail.testing.spark.session import spark_connect_server

if TYPE_CHECKING:
    from collections.abc import Generator

    from pyspark.sql import SparkSession

pytestmark = pytest.mark.integration

# The day of the Bitcoin genesis block in a public dataset on AWS. The bucket is in `us-east-2`.
_PATH = "s3://aws-public-blockchain/v1.0/btc/blocks/date=2009-01-03/"
_GENESIS_BLOCK = (0, "000000000019d6689c085ae165831e934ff763ae46a2a6c172b3f1b60a8ce26f")


@pytest.fixture(scope="module")
def remote() -> Generator[str, None, None]:
    """Start Sail server that reads S3 from AWS anonymously, with a region other than the bucket's."""
    with spark_connect_server(
        envs={
            "AWS_SKIP_SIGNATURE": "true",
            "AWS_REGION": "us-east-1",
        },
    ) as server:
        yield server.remote


def test_read_bucket_in_another_region(spark: SparkSession) -> None:
    # S3 rejects requests for the bucket in the configured region, so the read succeeds only if
    # Sail discovers the region of the bucket.
    df = spark.read.parquet(_PATH).select("number", "hash")
    assert [tuple(row) for row in df.collect()] == [_GENESIS_BLOCK]
