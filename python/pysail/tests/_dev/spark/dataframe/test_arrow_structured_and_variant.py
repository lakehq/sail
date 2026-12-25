# SPDX-License-Identifier: Apache-2.0

"""Regression tests for Dictionary and RunEndEncoded inputs across structured and Variant UDFs."""

from pathlib import Path

import pyarrow as pa
import pytest
from pyarrow import ipc

from pysail.testing.spark.utils.common import is_jvm_spark

pytestmark = pytest.mark.skipif(
    is_jvm_spark(),
    reason="JVM Spark does not expose physical Arrow IPC table reader",
)


def _read_single_arrow_table(directory: Path) -> pa.Table:
    arrow_files = sorted(f for f in directory.glob("*.arrow") if f.stat().st_size > 0)
    assert arrow_files, f"no non-empty .arrow files written under {directory}"
    batches = []
    for f in arrow_files:
        with ipc.open_file(f) as reader:
            batches.extend(reader.get_batch(i) for i in range(reader.num_record_batches))
    return pa.Table.from_batches(batches)


def test_cast_to_variant_and_variant_to_json_peel_dictionary_and_ree(spark, tmp_path):
    seed_dir = tmp_path / "variant_seed"
    spark.sql(
        """
        SELECT id, v
        FROM VALUES
          (0, to_variant_object(named_struct('k', 42, 'ts', timestamp_micros(0)))),
          (1, parse_json('[10, 20]'))
        AS t(id, v)
        ORDER BY id
        """
    ).coalesce(1).write.format("arrow").save(str(seed_dir))

    seed_table = _read_single_arrow_table(seed_dir)
    variant_field = seed_table.schema.field("v")
    variant_values = seed_table.column("v").combine_chunks()
    assert variant_field.metadata is not None
    assert variant_field.metadata.get(b"ARROW:extension:name") == b"arrow.parquet.variant"

    # Build Dictionary- and RunEndEncoded-wrapped VARIANT columns preserving extension metadata
    # on the dictionary/values field, plus encoded primitive/string and non-variant struct/map columns.
    dict_variant = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, None, 0], type=pa.int32()),
        variant_values,
    )
    ree_variant = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 3, 4], type=pa.int32()),
        pa.StructArray.from_arrays(
            [
                pa.concat_arrays([variant_values.field(0), variant_values.slice(0, 1).field(0)]),
                pa.concat_arrays([variant_values.field(1), variant_values.slice(0, 1).field(1)]),
            ],
            fields=[variant_values.type.field(0), variant_values.type.field(1)],
            mask=pa.array([False, False, True]),
        ),
    )

    dict_json_str = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, None, 0], type=pa.int32()),
        pa.array(['{"d":"2024-01-15"}', '{"d":"1582-10-15"}', "UNREFERENCED"], type=pa.utf8()),
    )
    ree_int = pa.RunEndEncodedArray.from_arrays(
        pa.array([2, 3, 4], type=pa.int32()),
        pa.array([7, None, 99], type=pa.int64()),
    )
    plain_structs = pa.StructArray.from_arrays(
        [pa.array([1, 2], type=pa.int32())],
        names=["x"],
    )
    dict_plain_struct = pa.DictionaryArray.from_arrays(
        pa.array([0, 1, None, 0], type=pa.int32()),
        plain_structs,
    )

    # Note: Arrow DictionaryArray carries field metadata on the top-level field for extension types
    # when constructed via pa.field(..., dict_variant.type, metadata=variant_field.metadata).
    ipc_path = tmp_path / "encoded_variants.arrow"
    schema = pa.schema(
        [
            pa.field("id", pa.int32(), nullable=False),
            pa.field("dict_v", dict_variant.type, nullable=True, metadata=variant_field.metadata),
            pa.field("ree_v", ree_variant.type, nullable=True, metadata=variant_field.metadata),
            pa.field("dict_json_str", dict_json_str.type, nullable=True),
            pa.field("ree_int", ree_int.type, nullable=True),
            pa.field("dict_plain_struct", dict_plain_struct.type, nullable=True),
        ]
    )
    batch = pa.record_batch(
        [
            pa.array([0, 1, 2, 3], type=pa.int32()),
            dict_variant,
            ree_variant,
            dict_json_str,
            ree_int,
            dict_plain_struct,
        ],
        schema=schema,
    )
    with ipc.new_file(ipc_path, schema) as writer:
        writer.write_batch(batch)

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        spark.read.format("arrow").load(str(ipc_path)).createOrReplaceTempView("enc_var")

        rows = spark.sql(
            """
            SELECT
              id,
              to_json(CAST(dict_v AS VARIANT), map('timeZone', 'America/Los_Angeles')) AS cast_dict_v,
              variant_to_json(CAST(ree_v AS VARIANT), map('timeZone', '+05:30:45')) AS cast_ree_v,
              to_json(CAST(array(dict_v) AS VARIANT), map('timeZone', 'America/Los_Angeles')) AS cast_list_dict_v,
              to_json(CAST(ree_int AS VARIANT)) AS cast_ree_int,
              CAST(from_json(dict_json_str, 'd DATE') AS STRING) AS parsed_dict_json
            FROM enc_var
            ORDER BY id
            """
        ).collect()

        assert [tuple(r) for r in rows] == [
            (
                0,
                '{"k":42,"ts":"1969-12-31 16:00:00-08:00"}',
                '{"k":42,"ts":"1970-01-01 05:30:45+05:30:45"}',
                '[{"k":42,"ts":"1969-12-31 16:00:00-08:00"}]',
                "7",
                "{2024-01-15}",
            ),
            (
                1,
                "[10,20]",
                '{"k":42,"ts":"1970-01-01 05:30:45+05:30:45"}',
                "[[10,20]]",
                "7",
                "{1582-10-15}",
            ),
            (
                2,
                None,
                "[10,20]",
                "[null]",
                None,
                None,
            ),
            (
                3,
                '{"k":42,"ts":"1969-12-31 16:00:00-08:00"}',
                None,
                '[{"k":42,"ts":"1969-12-31 16:00:00-08:00"}]',
                "99",
                "{2024-01-15}",
            ),
        ]

        # Dictionary-wrapped non-variant STRUCT must still be rejected by CastToVariant.
        with pytest.raises(Exception, match=r"(?i)cannot cast.*STRUCT.*VARIANT"):
            spark.sql("SELECT CAST(dict_plain_struct AS VARIANT) FROM enc_var").collect()
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_schema_of_xml_and_json_accept_void_value_options_map(spark):
    # `map('nullValue', NULL)` has type `MAP<STRING, VOID>` (`DataType::Null` value field).
    # `schema_of_xml` stringifies null values as `"null"` (`ExprUtils`), while `schema_of_json`
    # coerces the map and rejects the null entry cleanly rather than failing options type coercion.
    xml_row = spark.sql(
        "SELECT schema_of_xml('<r><a>null</a><b>1</b></r>', map('nullValue', CAST(NULL AS STRING))) AS s"
    ).collect()
    assert xml_row[0]["s"] == "STRUCT<a: STRING, b: BIGINT>"

    with pytest.raises(Exception, match=r"(?i)null options key or value"):
        spark.sql("SELECT schema_of_json('{\"a\":1}', map('timeZone', CAST(NULL AS STRING)))").collect()


def test_arrow_float16_narrow_wide_decimals_and_list_views_in_to_csv_to_json_to_xml(spark, tmp_path):
    from decimal import Decimal

    import numpy as np

    f16_arr = pa.array(np.array([1.5, np.nan, np.inf, -np.inf], dtype=np.float16))
    d32_arr = pa.array([Decimal("12.34"), Decimal("-0.50"), Decimal("0.00"), None], type=pa.decimal32(6, 2))
    d64_arr = pa.array([Decimal("123456.789"), Decimal("-1.005"), Decimal("0.000"), None], type=pa.decimal64(12, 3))
    d256_arr = pa.array(
        [
            Decimal("1234567890123456789012345678901234567890.45"),
            Decimal("-0.05"),
            Decimal("0.00"),
            None,
        ],
        type=pa.decimal256(50, 2),
    )
    fsl_arr = pa.FixedSizeListArray.from_arrays(pa.array([1, 2, 3, 4, 5, 6, 7, 8], type=pa.int32()), 2)
    lv_arr = pa.ListViewArray.from_arrays(
        pa.array([0, 2, 3, 3], type=pa.int32()),
        pa.array([2, 1, 0, 1], type=pa.int32()),
        pa.array([10, 20, 30, 40], type=pa.int32()),
    )
    llv_arr = pa.LargeListViewArray.from_arrays(
        pa.array([0, 1, 2, 2], type=pa.int64()),
        pa.array([1, 1, 0, 1], type=pa.int64()),
        pa.array(["a", "b", "c"], type=pa.utf8()),
    )

    ipc_path = tmp_path / "arrow_structured_types.arrow"
    table = pa.table(
        {
            "id": pa.array([0, 1, 2, 3], type=pa.int32()),
            "f16": f16_arr,
            "d32": d32_arr,
            "d64": d64_arr,
            "d256": d256_arr,
            "fsl": fsl_arr,
            "lv": lv_arr,
            "llv": llv_arr,
        }
    )
    with ipc.new_file(ipc_path, table.schema) as writer:
        writer.write_table(table)

    spark.read.format("arrow").load(str(ipc_path)).createOrReplaceTempView("arrow_struct_ty")
    rows = spark.sql(
        """
        SELECT
          id,
          to_csv(struct(f16, d32, d64, d256, fsl, lv, llv)) AS csv_s,
          to_json(struct(f16, d32, d64, d256, fsl, lv, llv)) AS json_s,
          trim(BOTH ' \n\r' FROM to_xml(struct(f16, d32, d64, d256, fsl, lv, llv), map('rowTag', 'r', 'indent', ''))) AS xml_s
        FROM arrow_struct_ty
        ORDER BY id
        """
    ).collect()

    assert rows[0]["csv_s"] == (
        '1.5,12.34,123456.789,1234567890123456789012345678901234567890.45,"[1, 2]","[10, 20]",[a]'
    )
    assert rows[0]["json_s"] == (
        '{"f16":1.5,"d32":12.34,"d64":123456.789,'
        '"d256":1234567890123456789012345678901234567890.45,'
        '"fsl":[1,2],"lv":[10,20],"llv":["a"]}'
    )
    assert rows[0]["xml_s"] == (
        "<r><f16>1.5</f16><d32>12.34</d32><d64>123456.789</d64>"
        "<d256>1234567890123456789012345678901234567890.45</d256>"
        "<fsl>1</fsl><fsl>2</fsl><lv>10</lv><lv>20</lv><llv>a</llv></r>"
    )
    assert '"f16":"NaN"' in rows[1]["json_s"]
    assert '"d32":-0.50' in rows[1]["json_s"]
    assert '"d64":-1.005' in rows[1]["json_s"]
    assert '"d256":-0.05' in rows[1]["json_s"]
    assert '"f16":"Infinity"' in rows[2]["json_s"]
    assert '"f16":"-Infinity"' in rows[3]["json_s"]
