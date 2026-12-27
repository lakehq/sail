# SPDX-License-Identifier: Apache-2.0

Feature: Spatial reference identifier functions

  Rule: st_srid returns the SRID of a geometry or geography

    Scenario Outline: st_srid: <case>
      When query
        """
        SELECT <expr> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                              | expr                                                                                                    | result |
        | geometry from WKB has SRID 0      | st_srid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'))                                 | 0      |
        | geography from WKB has SRID 4326  | st_srid(st_geogfromwkb(X'0101000000000000000000F03F0000000000000040'))                                 | 4326   |
        | NULL input gives NULL             | st_srid(st_geomfromwkb(CAST(NULL AS BINARY)))                                                           | NULL   |

  Rule: st_setsrid changes the SRID and keeps the WKB bytes

    Scenario Outline: st_setsrid: <case>
      When query
        """
        SELECT <expr> AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | case                                  | expr                                                                                                          | result |
        | geometry to 4326                      | st_srid(st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), 4326))                     | 4326   |
        | geometry to 3857                      | st_srid(st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), 3857))                     | 3857   |
        | geometry to 0                         | st_srid(st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), 0))                        | 0      |
        | geography to 4326                     | st_srid(st_setsrid(st_geogfromwkb(X'0101000000000000000000F03F0000000000000040'), 4326))                     | 4326   |
        | BIGINT SRID                           | st_srid(st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), CAST(4326 AS BIGINT)))    | 4326   |
        | string SRID                           | st_srid(st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), '4326'))                   | 4326   |
        | the WKB bytes are unchanged           | hex(st_asbinary(st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), 4326)))            | 0101000000000000000000F03F0000000000000040 |
        | NULL SRID gives NULL                  | st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), CAST(NULL AS INT)) IS NULL         | true   |
        | NULL geometry gives NULL              | st_setsrid(st_geomfromwkb(CAST(NULL AS BINARY)), 4326) IS NULL                                               | true   |

  Rule: invalid input is rejected like Spark

    Scenario Outline: Error: <case>
      When query
        """
        SELECT <expr> AS result
        """
      Then query error <error>

      Examples:
        | case                                  | expr                                                                                              | error                      |
        | geometry does not support SRID 4269   | st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), 4269)                   | ST_INVALID_SRID_VALUE      |
        | negative SRID                         | st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), -1)                     | ST_INVALID_SRID_VALUE      |
        | huge SRID                             | st_setsrid(st_geomfromwkb(X'0101000000000000000000F03F0000000000000040'), 99999999)               | ST_INVALID_SRID_VALUE      |
        | geography does not support SRID 3857  | st_setsrid(st_geogfromwkb(X'0101000000000000000000F03F0000000000000040'), 3857)                   | ST_INVALID_SRID_VALUE      |
        | geography does not support SRID 0     | st_setsrid(st_geogfromwkb(X'0101000000000000000000F03F0000000000000040'), 0)                      | ST_INVALID_SRID_VALUE      |
        | st_srid rejects a string              | st_srid('abc')                                                                                    | UNEXPECTED_INPUT_TYPE      |
        | st_srid rejects binary                | st_srid(X'0101000000000000000000F03F0000000000000040')                                            | UNEXPECTED_INPUT_TYPE      |
