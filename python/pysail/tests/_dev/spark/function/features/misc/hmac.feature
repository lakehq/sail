# SPDX-License-Identifier: Apache-2.0

@spark-4.3
Feature: hmac() computes a keyed-hash message authentication code

  Rule: The algorithm defaults to SHA-256

    Scenario: hmac with two arguments uses SHA-256
      When query
        """
        SELECT hex(hmac('key', 'message')) AS result
        """
      Then query result
        | result                                                           |
        | 6E9EF29B75FFFC5B7ABAE527D58FDADB2FE42E7219011976917343065F58ED4A |

  Rule: The algorithm can be selected explicitly

    Scenario Outline: hmac supports <algorithm>
      When query
        """
        SELECT hex(hmac('key', 'message', '<algorithm>')) AS result
        """
      Then query result
        | result   |
        | <result> |

      Examples:
        | algorithm | result                                                                                           |
        | SHA-224   | A0B5EECAE3F74F0561A8DA6F389F78F1A3895C8C183C31C1756D7925                                         |
        | SHA-256   | 6E9EF29B75FFFC5B7ABAE527D58FDADB2FE42E7219011976917343065F58ED4A                                 |
        | SHA-384   | 0FD3AE3237BE98C64A075B7394989FC6789F31788FADA42EADA85EE6698BDE2FEAE20B66271B67544B9062C773B2D86F |
        | SHA-512   | E477384D7CA229DD1426E64B63EBF2D36EBD6D7E669A6735424E72EA6C01D3F8B56EB39C36D8232F5427999B8D1A3F9CD1128FC69F4D75B434216810FA367E98 |
        | SHA-1     | 2088DF74D5F2146B48146CAF4965377E9D0BE3A4                                                         |
        | MD5       | 4E4748E62B463521F6775FBF921234B5                                                                 |

    Scenario Outline: hmac accepts the algorithm alias <alias>
      When query
        """
        SELECT hex(hmac('key', 'message', '<alias>')) AS result
        """
      Then query result
        | result                                                           |
        | 6E9EF29B75FFFC5B7ABAE527D58FDADB2FE42E7219011976917343065F58ED4A |

      Examples:
        | alias  |
        | sha256 |
        | SHA256 |
        | Sha-256 |

  Rule: Key and message accept string and binary values

    Scenario Outline: hmac accepts <case> inputs
      When query
        """
        SELECT hex(hmac(<key>, <message>)) AS result
        """
      Then query result
        | result                                                           |
        | 6E9EF29B75FFFC5B7ABAE527D58FDADB2FE42E7219011976917343065F58ED4A |

      Examples:
        | case          | key            | message        |
        | string        | 'key'          | 'message'      |
        | binary        | x'6b6579'      | x'6d657373616765' |
        | mixed         | 'key'          | x'6d657373616765' |

  Rule: Column and array inputs

    Scenario: hmac computes one MAC per row
      When query
        """
        SELECT k, hex(hmac(k, m)) AS result
        FROM VALUES ('key', 'message'), ('k2', 'm2') AS t(k, m)
        ORDER BY k
        """
      Then query result
        | k   | result                                                           |
        | k2  | F9ED3A62BF81368FFB0BBB470D27BBD527D2BCBE27E73A8B0D69E519A71ADCA6 |
        | key | 6E9EF29B75FFFC5B7ABAE527D58FDADB2FE42E7219011976917343065F58ED4A |

    Scenario: hmac accepts the algorithm from a column
      When query
        """
        SELECT a, hex(hmac(k, m, a)) AS result
        FROM VALUES ('key', 'message', 'SHA-1'), ('key', 'message', 'MD5') AS t(k, m, a)
        ORDER BY a
        """
      Then query result
        | a     | result                                   |
        | MD5   | 4E4748E62B463521F6775FBF921234B5         |
        | SHA-1 | 2088DF74D5F2146B48146CAF4965377E9D0BE3A4 |

  Rule: Null propagation

    Scenario Outline: hmac returns NULL for a null <case>
      When query
        """
        SELECT hex(hmac(<arguments>)) AS result
        """
      Then query result
        | result |
        | NULL   |

      Examples:
        | case                | arguments                                             |
        | key                 | CAST(NULL AS BINARY), 'message'                       |
        | message             | 'key', CAST(NULL AS BINARY)                           |
        | algorithm           | 'key', 'message', CAST(NULL AS STRING)                |
        | key with an invalid algorithm | CAST(NULL AS BINARY), 'message', 'SHA-3'     |

    Scenario: hmac propagates nulls in column inputs
      When query
        """
        SELECT hex(hmac(k, m)) AS result
        FROM VALUES ('key', 'message'), (CAST(NULL AS STRING), 'message') AS t(k, m)
        ORDER BY k IS NULL, k
        """
      Then query result
        | result                                                           |
        | 6E9EF29B75FFFC5B7ABAE527D58FDADB2FE42E7219011976917343065F58ED4A |
        | NULL                                                             |

  Rule: Invalid arguments

    Scenario: hmac rejects an unsupported algorithm
      When query
        """
        SELECT hex(hmac('key', 'message', 'SHA-3')) AS result
        """
      Then query error (?i).*unsupported.*algorithm

    Scenario: hmac rejects an empty key
      When query
        """
        SELECT hex(hmac('', 'message')) AS result
        """
      Then query error (?i).*empty key
