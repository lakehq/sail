# SPDX-License-Identifier: Apache-2.0

import os

import adbc_driver_manager
import pytest
from adbc_driver_flightsql import dbapi

from pysail.flight import FlightSqlServer


@pytest.fixture(scope="module")
def flight_uri():
    if "SAIL_FLIGHT_URI" in os.environ:
        yield os.environ["SAIL_FLIGHT_URI"]
        return

    server = FlightSqlServer(ip="127.0.0.1", port=0)
    server.start(background=True)
    host, port = server.listening_address
    uri = f"grpc://{host}:{port}"
    yield uri
    server.stop()


@pytest.fixture
def flight_connection(flight_uri):
    conn = dbapi.connect(flight_uri)
    yield conn
    conn.close()


def test_flight_server_connectivity(flight_connection):
    """Test that we can connect to the Flight SQL server."""
    # Simple connectivity test - if we got here, connection succeeded
    assert flight_connection is not None


def test_flight_execute_simple_query(flight_connection):
    """Test executing a simple SQL query via Flight SQL."""
    cur = flight_connection.cursor()
    cur.execute("SELECT * FROM (VALUES (1), (2)) AS t(one)")
    rows = cur.fetchall()

    assert len(rows) == 2
    assert rows[0] == (1,)
    assert rows[1] == (2,)
    cur.close()


def test_flight_multiple_columns(flight_connection):
    """Test query with multiple columns."""
    cur = flight_connection.cursor()
    cur.execute("SELECT 1 AS a, 2 AS b, 3 AS c")
    rows = cur.fetchall()

    assert len(rows) == 1
    assert rows[0] == (1, 2, 3)
    cur.close()


def test_flight_error_handling(flight_connection):
    """Test that errors are properly handled and reported."""
    cur = flight_connection.cursor()

    # Try an invalid query - nonexistent table should raise an error
    with pytest.raises(
        (adbc_driver_manager.ProgrammingError, adbc_driver_manager.InternalError),
        match="nonexistent_table",
    ):
        cur.execute("SELECT * FROM nonexistent_table_12345")

    cur.close()


@pytest.mark.parametrize(
    ("query", "expected_cols"),
    [
        ("SELECT 1 AS a", 1),
        ("SELECT 1 AS a, 2 AS b", 2),
        ("SELECT 1 AS a, 2 AS b, 3 AS c", 3),
    ],
)
def test_flight_column_count(flight_connection, query, expected_cols):
    """Test queries with different numbers of columns."""
    cur = flight_connection.cursor()
    cur.execute(query)
    rows = cur.fetchall()

    # Check we got at least one row
    assert len(rows) > 0

    # Check number of columns
    assert len(rows[0]) == expected_cols
    cur.close()


@pytest.mark.parametrize(
    ("query", "expected_result"),
    [
        ("SELECT concat_ws('-', 'hello', 'world') AS result", "hello-world"),
        ("SELECT concat_ws(',', 'a', 'b', 'c') AS result", "a,b,c"),
        ("SELECT concat_ws('|', 'foo', 'bar') AS result", "foo|bar"),
        ("SELECT concat_ws('', 'foo', 'bar') AS result", "foobar"),
    ],
)
def test_flight_concat_ws(flight_connection, query, expected_result):
    """Test concat_ws string function via Flight SQL."""
    cur = flight_connection.cursor()
    cur.execute(query)
    rows = cur.fetchall()

    assert len(rows) == 1
    assert len(rows[0]) == 1
    assert rows[0][0] == expected_result
    cur.close()


def test_flight_string_operations(flight_connection):
    """Test various string operations via Flight SQL."""
    test_cases = [
        ("SELECT upper('hello') AS result", "HELLO"),
        ("SELECT lower('WORLD') AS result", "world"),
        ("SELECT concat('hello', ' ', 'world') AS result", "hello world"),
    ]

    for query, expected in test_cases:
        cur = flight_connection.cursor()
        cur.execute(query)
        rows = cur.fetchall()
        assert len(rows) == 1
        assert rows[0][0] == expected
        cur.close()


def test_flight_numeric_operations(flight_connection):
    """Test numeric operations via Flight SQL."""
    test_cases = [
        ("SELECT 1 + 2 AS result", 3),
        ("SELECT 10 - 3 AS result", 7),
        ("SELECT 4 * 5 AS result", 20),
        ("SELECT 20 / 4 AS result", 5),
    ]

    for query, expected in test_cases:
        cur = flight_connection.cursor()
        cur.execute(query)
        rows = cur.fetchall()
        assert len(rows) == 1
        assert rows[0][0] == expected
        cur.close()


def test_flight_create_temp_view(flight_connection):
    """Test creating a temporary view and querying it."""
    cur = flight_connection.cursor()

    # Create a temp view
    cur.execute("CREATE OR REPLACE TEMP VIEW test_view AS SELECT 1 AS id, 'test' AS name")

    # Query the view
    cur.execute("SELECT * FROM test_view")
    rows = cur.fetchall()

    assert len(rows) == 1
    assert rows[0] == (1, "test")

    cur.close()


def test_flight_cursor_reuse(flight_connection):
    """Test that we can reuse a cursor for multiple queries."""
    cur = flight_connection.cursor()

    # First query
    cur.execute("SELECT 1 AS first")
    rows1 = cur.fetchall()
    assert rows1[0][0] == 1

    # Second query with same cursor
    cur.execute("SELECT 2 AS second")
    rows2 = cur.fetchall()
    assert rows2[0][0] == 2

    # Third query
    cur.execute("SELECT 3 AS third")
    rows3 = cur.fetchall()
    assert rows3[0][0] == 3

    cur.close()


def test_flight_multiple_cursors(flight_connection):
    """Test that we can have multiple cursors on the same connection."""
    cur1 = flight_connection.cursor()
    cur2 = flight_connection.cursor()

    # Execute different queries on different cursors
    cur1.execute("SELECT 1 AS result")
    cur2.execute("SELECT 2 AS result")

    rows1 = cur1.fetchall()
    rows2 = cur2.fetchall()

    assert rows1[0][0] == 1
    assert rows2[0][0] == 2

    cur1.close()
    cur2.close()


def test_flight_nested_time_and_timestamp_ntz_to_string_before_set_timezone(flight_connection):
    """Nested TIME and TIMESTAMP_NTZ casts to STRING must use Spark formatting even before SET timezone."""
    with flight_connection.cursor() as cur:
        cur.execute("SELECT CAST(named_struct('a', TIME '12:34:56.100000') AS STRUCT<a: STRING>)")
        assert cur.fetchall() == [({"a": "12:34:56.1"},)]

        cur.execute(
            "SELECT CAST(TIME '12:34:56.100000' AS STRING), CAST(TIMESTAMP_NTZ '2024-01-01 00:00:00' AS STRING)"
        )
        assert cur.fetchall() == [("12:34:56.1", "2024-01-01 00:00:00")]

        cur.execute(
            "SELECT CAST("
            "named_struct('t', TIME '12:34:56.100000', 'ts', TIMESTAMP_NTZ '2024-01-01 00:00:00') "
            "AS STRUCT<t: STRING, ts: STRING>)"
        )
        assert cur.fetchall() == [({"t": "12:34:56.1", "ts": "2024-01-01 00:00:00"},)]

        cur.execute("SELECT CAST(array(TIMESTAMP '2024-01-01 00:00:00') AS ARRAY<STRING>)")
        assert cur.fetchall() == [(["2024-01-01 00:00:00"],)]

        cur.execute("SELECT CAST(array(TIMESTAMP '2024-01-01 00:00:00') AS STRING)")
        assert cur.fetchall() == [("[2024-01-01 00:00:00]",)]


def test_flight_rejects_invalid_timezone_without_mutating_session(flight_uri):
    """Invalid SET timezone statements must fail before mutating shared Flight SQL session state."""
    with dbapi.connect(flight_uri) as conn1, conn1.cursor() as cur1:
        try:
            cur1.execute("SET timezone = 'Asia/Tokyo'")
            cur1.fetchall()
            cur1.execute("SELECT current_timezone()")
            assert cur1.fetchall() == [("Asia/Tokyo",)]

            for bad_stmt in [
                "SET timezone = 'ROC'",
                "SET time.zone = '+19:00'",
                "SET datafusion.execution.time_zone = 'Factory'",
            ]:
                with pytest.raises(
                    (adbc_driver_manager.ProgrammingError, adbc_driver_manager.InternalError),
                    match="INVALID_TIMEZONE",
                ):
                    cur1.execute(bad_stmt)

            with pytest.raises(
                (adbc_driver_manager.ProgrammingError, adbc_driver_manager.InternalError),
            ):
                cur1.execute("SET DATAFUSION.EXECUTION.TIME_ZONE = 'Factory'")

            # Active session setting and subsequent queries across clients must remain healthy.
            cur1.execute("SELECT current_timezone()")
            assert cur1.fetchall() == [("Asia/Tokyo",)]

            with dbapi.connect(flight_uri) as conn2, conn2.cursor() as cur2:
                cur2.execute("SELECT 1 AS x")
                assert cur2.fetchall() == [(1,)]
        finally:
            cur1.execute("RESET timezone")
            cur1.fetchall()
