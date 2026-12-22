# SPDX-License-Identifier: Apache-2.0

import re

from pytest_bdd import parsers, scenarios, then

scenarios("features")


@then(parsers.parse('query scalar result matches "{pattern}"'))
def query_scalar_result_matches(pattern: str, query: str, spark) -> None:
    rows = spark.sql(query).collect()
    assert len(rows) == 1
    assert re.search(pattern, str(rows[0][0]))
