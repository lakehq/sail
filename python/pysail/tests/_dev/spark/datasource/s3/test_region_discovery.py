# SPDX-License-Identifier: Apache-2.0

"""Reading an S3 bucket must work whatever region is configured."""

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

# The region in the environment of the server for each case.
_REGIONS = {
    # The process caches the region that the AWS SDK loads when Sail first reads S3, so this case
    # comes first. If no test has read S3 before and there is no AWS profile, there is no region
    # and Sail asks the global endpoint before the first request. Otherwise Sail sends the first
    # request to the cached region.
    "no-region": None,
    # S3 redirects requests for the bucket in this region, so the read succeeds only if Sail
    # follows the region that S3 reports.
    "another-region": "us-east-1",
    "same-region": "us-east-2",
    # S3 rejects requests for the bucket in an opt-in region with a status of 400.
    "opt-in-region": "af-south-1",
    # The S3 endpoint of this region does not exist, so the read succeeds only if Sail asks
    # the global endpoint for the region of the bucket.
    "unresolvable-region": "us-east-9",
    # S3 reports no such bucket in these partitions, so the read succeeds only if Sail then
    # uses the bucket of the same name in the commercial partition.
    "govcloud-region": "us-gov-west-1",
    "eusc-region": "eusc-de-east-1",
}


@pytest.fixture(scope="module", params=_REGIONS.values(), ids=_REGIONS.keys())
def remote(request: pytest.FixtureRequest) -> Generator[str, None, None]:
    """Start Sail server that reads S3 from AWS anonymously, with the region of the case."""
    envs = {
        "AWS_SKIP_SIGNATURE": "true",
        # Keep the AWS SDK from waiting for the instance metadata when it looks for the region.
        "AWS_EC2_METADATA_DISABLED": "true",
    }
    if request.param is not None:
        envs["AWS_REGION"] = request.param
    with pytest.MonkeyPatch.context() as mp:
        mp.delenv("AWS_REGION", raising=False)
        mp.delenv("AWS_DEFAULT_REGION", raising=False)
        with spark_connect_server(envs=envs) as server:
            yield server.remote


def test_read_bucket(spark: SparkSession) -> None:
    df = spark.read.parquet(_PATH).select("number", "hash")
    assert [tuple(row) for row in df.collect()] == [_GENESIS_BLOCK]
