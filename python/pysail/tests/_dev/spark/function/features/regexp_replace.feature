# SPDX-License-Identifier: Apache-2.0

Feature: regexp_replace() replaces regular expression matches

  Rule: Capture replacement

    Scenario: extract a URL domain with an anchored capture
      When query
      """
      SELECT regexp_replace(
        'https://www.example.com/path/to/page',
        r'^https?://(?:www\.)?([^/]+)/.*$',
        '$1'
      ) AS result
      """
      Then query result
      | result      |
      | example.com |

    Scenario: group references followed by word characters and underscores
      When query
      """
      SELECT id,
             regexp_replace(f, '(^|_)rank(_|$)', '$1rank_plus$2') AS word_after,
             regexp_replace(f, '(^|_)rank(_|$)', '$1_foo$2') AS underscore_after,
             regexp_replace(f, '(^|_)rank(_|$)', '$1-x-$2') AS dash_after
      FROM VALUES (0, 'rank'), (1, 'rank_region'), (2, 'region_rank') AS t(id, f)
      ORDER BY id
      """
      Then query result ordered
      | id | word_after       | underscore_after | dash_after |
      | 0  | rank_plus        | _foo             | -x-        |
      | 1  | rank_plus_region | _foo_region      | -x-_region |
      | 2  | region_rank_plus | region__foo      | region_-x- |

    Scenario: group 0 and leading-zero capture references
      When query
      """
      SELECT regexp_replace('abc', 'b', '[$0]') AS g0_no_cap,
             regexp_replace('abc', '(b)', '[$0]') AS g0_with_cap,
             regexp_replace('xa', 'x(a)', '$00-$01-$02-$001') AS leading_zeros
      """
      Then query result
      | g0_no_cap | g0_with_cap | leading_zeros |
      | a[b]c     | a[b]c       | xa-a-xa2-a    |

    Scenario: multi-digit group references respect regex group count
      When query
      """
      SELECT regexp_replace('a', '(a)', '$10') AS lt_10,
             regexp_replace('a', '(a)', '$123') AS lt_10_extra,
             regexp_replace(
               'abcdefghijkl',
               '(a)(b)(c)(d)(e)(f)(g)(h)(i)(j)(k)(l)',
               '$10-$12-$13-$123-$012'
             ) AS ge_10
      """
      Then query result
      | lt_10 | lt_10_extra | ge_10       |
      | a0    | a23         | j-l-a3-l3-l |

    Scenario: named capture groups and unmatched optional groups
      When query
      """
      SELECT regexp_replace('123', r'(?<num>\d+)', '${num}abc') AS named,
             regexp_replace('ac', '(a)(b)?(c)', '$1-$2-$3') AS optional_group
      """
      Then query result
      | named  | optional_group |
      | 123abc | a--c           |

  Rule: Escape sequences in replacement strings

    Scenario: escaped dollar and backslash literals
      When query
      """
      SELECT regexp_replace('a', '(a)', r'\$1') AS lit_dollar_1,
             regexp_replace('a', '(a)', r'\$1foo') AS lit_dollar_word,
             regexp_replace('a', '(a)', r'\\$1') AS lit_backslash_group,
             regexp_replace('a', '(a)', r'\\1') AS lit_backslash_1,
             regexp_replace('a', '(a)', r'\1') AS escaped_1,
             regexp_replace('a', '(a)', r'\\') AS lit_backslash,
             regexp_replace('a', '(a)', r'\$') AS lit_dollar
      """
      Then query result
      | lit_dollar_1 | lit_dollar_word | lit_backslash_group | lit_backslash_1 | escaped_1 | lit_backslash | lit_dollar |
      | $1           | $1foo           | \a                  | \1              | 1         | \             | $          |

  Rule: Invalid replacement references

    Scenario Outline: invalid replacement reference fails when matched: <case>
      When query
      """
      SELECT regexp_replace('a', <pattern>, <replacement>) AS result
      """
      Then query error (?i)(no group|group name|capturing group|illegal group reference|character to be escaped|invalid_regexp_replace)

      Examples:
        | case                     | pattern        | replacement         |
        | out of range group       | '(a)'          | '$2'                |
        | group 1 with no groups   | 'a'            | '$1'                |
        | braced digit group       | '(a)'          | '${1}'              |
        | missing named group      | r'(?<num>[a-z]+)' | '${missing}'        |
        | unclosed named group     | r'(?<num>[a-z]+)' | '${num'             |
        | empty named group        | r'(?<num>[a-z]+)' | '${}'               |
        | unbraced named group     | r'(?<num>[a-z]+)' | '$num'              |
        | double dollar            | '(a)'          | '$$'                |
        | trailing dollar          | '(a)'          | '$'                 |
        | trailing backslash       | '(a)'          | r'\'                |

    Scenario: invalid replacement reference succeeds when pattern does not match
      When query
      """
      SELECT regexp_replace('zzz', '(a)', '$2') AS oob,
             regexp_replace('zzz', '(a)', '$$') AS double_dollar,
             regexp_replace('zzz', '(a)', '$') AS bare_dollar,
             regexp_replace('zzz', '(a)', r'\') AS trailing_bs,
             regexp_replace('zzz', '(a)', '${missing}') AS missing_named
      """
      Then query result
      | oob | double_dollar | bare_dollar | trailing_bs | missing_named |
      | zzz | zzz           | zzz         | zzz         | zzz           |

  Rule: Column patterns, column replacements, null handling, and implicit casts

    Scenario: pattern and replacement supplied by columns
      When query
      """
      SELECT id, regexp_replace(s, p, r) AS result
      FROM VALUES
        (0, 'rank_region', '(^|_)rank(_|$)', '$1rank_plus$2'),
        (1, 'zzz', '(a)', '$2'),
        (2, CAST(NULL AS STRING), '[', '$9'),
        (3, 'a1', r'([a-z])(\d)', r'\$1=$1,$2'),
        (4, 'region_rank', '(^|_)rank(_|$)', '$1-x-$2'),
        (5, 'abc', '(a)', CAST(NULL AS STRING))
      AS t(id, s, p, r)
      ORDER BY id
      """
      Then query result ordered
      | id | result           |
      | 0  | rank_plus_region |
      | 1  | zzz              |
      | 2  | NULL             |
      | 3  | $1=a,1           |
      | 4  | region_-x-       |
      | 5  | NULL             |

    Scenario: null arguments short-circuit without regex or replacement errors
      When query
      """
      SELECT regexp_replace(CAST(NULL AS STRING), '[', '$2') AS null_src,
             regexp_replace('abc', CAST(NULL AS STRING), '$2') AS null_pat,
             regexp_replace('abc', '[', CAST(NULL AS STRING)) AS null_rep
      """
      Then query result
      | null_src | null_pat | null_rep |
      | NULL     | NULL     | NULL     |

    Scenario: implicit string casts for atomic inputs
      When query
      """
      SELECT regexp_replace(123, r'(\d)', '$1x') AS from_int,
             regexp_replace(DATE'2024-01-02', '-', '/') AS from_date,
             regexp_replace(X'6162', '(a)', '$1z') AS from_binary
      """
      Then query result
      | from_int | from_date  | from_binary |
      | 1x2x3x   | 2024/01/02 | azb         |

  Rule: Global replacement

    Scenario: replace every unanchored match
      When query
      """
      SELECT regexp_replace('100-200', r'(\d+)', 'num') AS result
      """
      Then query result
      | result  |
      | num-num |
