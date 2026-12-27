// SPDX-License-Identifier: Apache-2.0

#![allow(clippy::unwrap_used)]

//! Behavior tests for `from_avro`, `to_avro` and `schema_of_avro`. Expected values come from
//! Spark 4.1.4 with the `spark-avro` package.

use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, BinaryArray, BooleanArray, Date32Array, Decimal128Array,
    Float64Array, Int32Array, Int64Array, ListArray, MapBuilder, StringArray, StringBuilder,
    StructArray, TimestampMicrosecondArray,
};
use datafusion::arrow::buffer::OffsetBuffer;
use datafusion::arrow::datatypes::{DataType, Field, Fields, Int32Type, Int64Type, TimeUnit};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::prelude::{DataFrame, Expr, SessionContext, col, lit};
use datafusion_common::{Result, ScalarValue};
use datafusion_expr::ScalarUDF;
use sail_function::scalar::avro::from_avro::FromAvro;
use sail_function::scalar::avro::schema_of_avro::SchemaOfAvro;
use sail_function::scalar::avro::to_avro::ToAvro;

const REC: &str = r#"{"type":"record","name":"r","fields":[{"name":"a","type":"int"},{"name":"b","type":"string"}]}"#;

fn frame(name: &str, array: ArrayRef) -> Result<DataFrame> {
    let batch = RecordBatch::try_from_iter(vec![(name, array)])?;
    SessionContext::new().read_batch(batch)
}

fn bytes(rows: Vec<Option<Vec<u8>>>) -> Result<DataFrame> {
    frame("w", Arc::new(BinaryArray::from_iter(rows)))
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02X}")).collect()
}

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn options(mode: &str) -> Expr {
    let mut b = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    b.keys().append_value("mode");
    b.values().append_value(mode);
    b.append(true).unwrap();
    lit(ScalarValue::Map(Arc::new(b.finish())))
}

fn from_avro(args: Vec<Expr>) -> Expr {
    Arc::new(ScalarUDF::from(FromAvro::new(Arc::from("UTC")))).call(args)
}

fn to_avro(args: Vec<Expr>) -> Expr {
    Arc::new(ScalarUDF::from(ToAvro::new())).call(args)
}

async fn decode(input: &str, schema: &str) -> Result<ArrayRef> {
    let df =
        bytes(vec![Some(unhex(input))])?.select(vec![from_avro(vec![col("w"), lit(schema)])])?;
    Ok(df.collect().await?[0].column(0).clone())
}

/// The hex of each encoded row, `None` for a NULL.
async fn encode(array: ArrayRef, schema: Option<&str>) -> Result<Vec<Option<String>>> {
    let mut args = vec![col("v")];
    args.extend(schema.map(lit));
    let df = frame("v", array)?.select(vec![to_avro(args)])?;
    let batches = df.collect().await?;
    Ok(batches[0]
        .column(0)
        .as_binary::<i32>()
        .iter()
        .map(|v| v.map(hex))
        .collect())
}

async fn ddl(schema: &str) -> Result<String> {
    let df = frame("v", Arc::new(Int32Array::from(vec![1])))?.select(vec![
        Arc::new(ScalarUDF::from(SchemaOfAvro::new())).call(vec![lit(schema)]),
    ])?;
    Ok(df.collect().await?[0]
        .column(0)
        .as_string::<i32>()
        .value(0)
        .to_string())
}

fn msg<T>(r: Result<T>) -> String {
    r.err().map(|e| e.to_string()).unwrap_or_default()
}

#[tokio::test]
async fn schema_of_avro_matches_spark() -> Result<()> {
    let cases = [
        (REC, "STRUCT<a: INT NOT NULL, b: STRING NOT NULL>"),
        (
            r#"{"type":"record","name":"s","fields":[{"name":"u","type":["int","string"]}]}"#,
            "STRUCT<u: STRUCT<member0: INT, member1: STRING> NOT NULL>",
        ),
        (
            r#"{"type":"record","name":"s","fields":[{"name":"u","type":["null","int"]}]}"#,
            "STRUCT<u: INT>",
        ),
        (
            r#"{"type":"record","name":"s","fields":[{"name":"u","type":["null","int","string"]}]}"#,
            "STRUCT<u: STRUCT<member0: INT, member1: STRING>>",
        ),
        (r#""int""#, "INT"),
        (r#""long""#, "BIGINT"),
        (r#""string""#, "STRING"),
        (r#""bytes""#, "BINARY"),
        (r#""float""#, "FLOAT"),
        (r#""double""#, "DOUBLE"),
        (r#""boolean""#, "BOOLEAN"),
        (r#""null""#, "VOID"),
        (r#"{"type":"array","items":"int"}"#, "ARRAY<INT>"),
        (r#"{"type":"map","values":"long"}"#, "MAP<STRING, BIGINT>"),
        (
            r#"{"type":"enum","name":"e","symbols":["A","B"]}"#,
            "STRING",
        ),
        (r#"{"type":"fixed","name":"f","size":4}"#, "BINARY"),
        (
            r#"{"type":"bytes","logicalType":"decimal","precision":10,"scale":2}"#,
            "DECIMAL(10,2)",
        ),
        (r#"{"type":"int","logicalType":"date"}"#, "DATE"),
        (
            r#"{"type":"long","logicalType":"timestamp-micros"}"#,
            "TIMESTAMP",
        ),
        (
            r#"{"type":"long","logicalType":"timestamp-millis"}"#,
            "TIMESTAMP",
        ),
        (
            r#"{"type":"long","logicalType":"local-timestamp-micros"}"#,
            "TIMESTAMP_NTZ",
        ),
        (r#"{"type":"int","logicalType":"time-millis"}"#, "INT"),
        (r#"{"type":"string","logicalType":"uuid"}"#, "STRING"),
        (r#"["int","long"]"#, "BIGINT"),
        (r#"["null","int","long"]"#, "BIGINT"),
        (r#"["int","null"]"#, "INT"),
        (r#"["null"]"#, "STRUCT<>"),
        (r#"{"type":"record","name":"e","fields":[]}"#, "STRUCT<>"),
        (r#"{"type":"array","items":["null","int"]}"#, "ARRAY<INT>"),
        (
            r#"{"type":"record","name":"o","fields":[{"name":"i","type":{"type":"record","name":"in","fields":[{"name":"x","type":"double"}]}},{"name":"l","type":{"type":"array","items":"string"}}]}"#,
            "STRUCT<i: STRUCT<x: DOUBLE NOT NULL> NOT NULL, l: ARRAY<STRING> NOT NULL>",
        ),
        (
            r#"{"type":"record","name":"o","fields":[{"name":"a","type":{"type":"record","name":"x","fields":[{"name":"v","type":"int"}]}},{"name":"b","type":"x"}]}"#,
            "STRUCT<a: STRUCT<v: INT NOT NULL> NOT NULL, b: STRUCT<v: INT NOT NULL> NOT NULL>",
        ),
    ];
    for (schema, expected) in cases {
        assert_eq!(ddl(schema).await?, expected, "{schema}");
    }
    Ok(())
}

#[tokio::test]
async fn schema_of_avro_errors() -> Result<()> {
    assert!(msg(ddl("not json").await).contains("cannot parse"));
    let recursive =
        r#"{"type":"record","name":"n","fields":[{"name":"next","type":["null","n"]}]}"#;
    assert!(msg(ddl(recursive).await).contains("recursive reference"));
    Ok(())
}

#[tokio::test]
async fn to_avro_matches_spark_bytes() -> Result<()> {
    let s = |a: ArrayRef| encode(a, None);
    let one = |h: &str| vec![Some(h.to_string())];
    assert_eq!(s(Arc::new(Int32Array::from(vec![5]))).await?, one("0A"));
    assert_eq!(s(Arc::new(Int64Array::from(vec![-1]))).await?, one("01"));
    assert_eq!(
        s(Arc::new(StringArray::from(vec!["ab"]))).await?,
        one("046162")
    );
    assert_eq!(
        s(Arc::new(Float64Array::from(vec![1.5]))).await?,
        one("000000000000F83F")
    );
    assert_eq!(
        s(Arc::new(BooleanArray::from(vec![true]))).await?,
        one("01")
    );
    assert_eq!(
        s(Arc::new(BinaryArray::from_iter_values([vec![1_u8, 2]]))).await?,
        one("040102")
    );
    assert_eq!(
        s(Arc::new(Date32Array::from(vec![18262]))).await?,
        one("AC9D02")
    );
    let ts = TimestampMicrosecondArray::from(vec![1_577_854_800_000_000]).with_timezone("UTC");
    assert_eq!(s(Arc::new(ts)).await?, one("80D0E3AD9EC3CD05"));
    let dec = Decimal128Array::from(vec![125]).with_precision_and_scale(10, 2)?;
    assert_eq!(s(Arc::new(dec)).await?, one("000000007D"));
    // A nullable column is a union (T, null); a NULL row is a NULL result.
    assert_eq!(
        s(Arc::new(Int32Array::from(vec![Some(1), None]))).await?,
        vec![Some("0002".to_string()), None]
    );
    assert_eq!(
        s(Arc::new(StringArray::from(vec![Some("a"), None]))).await?,
        vec![Some("000261".to_string()), None]
    );
    Ok(())
}

#[tokio::test]
async fn to_avro_nested() -> Result<()> {
    let list = ListArray::try_new(
        Arc::new(Field::new("item", DataType::Int32, false)),
        OffsetBuffer::new(vec![0, 3].into()),
        Arc::new(Int32Array::from(vec![1, 2, 3])),
        None,
    )?;
    assert_eq!(
        encode(Arc::new(list), None).await?,
        vec![Some("0602040600".to_string())]
    );
    let nullable_elems = ListArray::try_new(
        Arc::new(Field::new("item", DataType::Int32, true)),
        OffsetBuffer::new(vec![0, 2].into()),
        Arc::new(Int32Array::from(vec![Some(1), None])),
        None,
    )?;
    assert_eq!(
        encode(Arc::new(nullable_elems), None).await?,
        vec![Some("0400020200".to_string())]
    );
    let fields = Fields::from(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Utf8, false),
    ]);
    let record = StructArray::new(
        fields,
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(StringArray::from(vec!["x"])),
        ],
        None,
    );
    assert_eq!(
        encode(Arc::new(record.clone()), None).await?,
        vec![Some("020278".to_string())]
    );
    assert_eq!(
        encode(Arc::new(record), Some(REC)).await?,
        vec![Some("020278".to_string())]
    );
    Ok(())
}

#[tokio::test]
async fn to_avro_with_a_schema() -> Result<()> {
    let int5 = || -> ArrayRef { Arc::new(Int32Array::from(vec![5])) };
    assert_eq!(
        encode(int5(), Some(r#"["null","int"]"#)).await?,
        vec![Some("020A".to_string())]
    );
    let b = || -> ArrayRef { Arc::new(StringArray::from(vec!["B"])) };
    let enum_schema = r#"{"type":"enum","name":"e","symbols":["A","B"]}"#;
    assert_eq!(
        encode(b(), Some(enum_schema)).await?,
        vec![Some("02".to_string())]
    );
    let bin = |v: Vec<u8>| -> ArrayRef { Arc::new(BinaryArray::from_iter_values([v])) };
    let fixed = r#"{"type":"fixed","name":"f","size":4}"#;
    assert_eq!(
        encode(bin(vec![1, 2, 3, 4]), Some(fixed)).await?,
        vec![Some("01020304".to_string())]
    );
    // Errors, as in Spark.
    assert!(
        msg(encode(int5(), Some(r#""long""#)).await)
            .contains("Cannot convert SQL type INT to Avro type \"long\"")
    );
    assert!(msg(encode(int5(), Some("not json")).await).contains("cannot parse"));
    let z: ArrayRef = Arc::new(StringArray::from(vec!["Z"]));
    assert!(msg(encode(z, Some(enum_schema)).await).contains("not defined in enum"));
    assert!(msg(encode(bin(vec![1, 2]), Some(fixed)).await).contains("2 bytes of binary data"));
    Ok(())
}

#[tokio::test]
async fn from_avro_decodes_values() -> Result<()> {
    let a = decode("0A", r#""int""#).await?;
    assert_eq!(a.as_primitive::<Int32Type>().value(0), 5);
    let a = decode("046162", r#""string""#).await?;
    assert_eq!(a.as_string::<i32>().value(0), "ab");
    let a = decode("020278", REC).await?;
    let s = a.as_struct();
    assert_eq!(s.column(0).as_primitive::<Int32Type>().value(0), 1);
    assert_eq!(s.column(1).as_string::<i32>().value(0), "x");
    // Bytes after the first datum are ignored.
    let a = decode("0200FF", r#""int""#).await?;
    assert_eq!(a.as_primitive::<Int32Type>().value(0), 1);
    let a = decode("AC9D02", r#"{"type":"int","logicalType":"date"}"#).await?;
    assert_eq!(a.data_type(), &DataType::Date32);
    let a = decode(
        "80D0E3AD9EC3CD05",
        r#"{"type":"long","logicalType":"timestamp-micros"}"#,
    )
    .await?;
    assert_eq!(
        a.data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC")))
    );
    assert_eq!(
        a.as_primitive::<datafusion::arrow::datatypes::TimestampMicrosecondType>()
            .value(0),
        1_577_854_800_000_000
    );
    let a = decode(
        "80D0E3AD9EC3CD05",
        r#"{"type":"long","logicalType":"local-timestamp-micros"}"#,
    )
    .await?;
    assert_eq!(
        a.data_type(),
        &DataType::Timestamp(TimeUnit::Microsecond, None)
    );
    let a = decode(
        "000000007D",
        r#"{"type":"fixed","name":"d","size":5,"logicalType":"decimal","precision":10,"scale":2}"#,
    )
    .await?;
    assert_eq!(
        a.as_primitive::<datafusion::arrow::datatypes::Decimal128Type>()
            .value(0),
        125
    );
    let a = decode("0602040600", r#"{"type":"array","items":"int"}"#).await?;
    assert_eq!(
        a.as_list::<i32>()
            .value(0)
            .as_primitive::<Int32Type>()
            .values()
            .to_vec(),
        vec![1, 2, 3]
    );
    let a = decode("02026B0200", r#"{"type":"map","values":"int"}"#).await?;
    assert_eq!(a.as_map().keys().as_string::<i32>().value(0), "k");
    let a = decode("02", r#"{"type":"enum","name":"e","symbols":["A","B"]}"#).await?;
    assert_eq!(a.as_string::<i32>().value(0), "B");
    let a = decode("01020304", r#"{"type":"fixed","name":"f","size":4}"#).await?;
    assert_eq!(a.as_binary::<i32>().value(0), &[1, 2, 3, 4]);
    Ok(())
}

#[tokio::test]
async fn from_avro_unions() -> Result<()> {
    let a = decode("00", r#"["null","int"]"#).await?;
    assert!(a.is_null(0));
    let a = decode("0204", r#"["null","int"]"#).await?;
    assert_eq!(a.as_primitive::<Int32Type>().value(0), 2);
    // int and long widen to BIGINT.
    let a = decode("0204", r#"["int","long"]"#).await;
    assert_eq!(a?.as_primitive::<Int64Type>().value(0), 2);
    let rec = r#"{"type":"record","name":"s","fields":[{"name":"u","type":["null","int"]}]}"#;
    let a = decode("00", rec).await?;
    assert!(a.as_struct().column(0).is_null(0));
    let a = decode("0204", rec).await?;
    assert_eq!(
        a.as_struct().column(0).as_primitive::<Int32Type>().value(0),
        2
    );
    // A union of unrelated types is a struct of its members.
    let a = decode("0402", r#"["null","int","string"]"#).await;
    assert!(a.is_err(), "int member is index 1, a string follows");
    let a = decode("0204", r#"["null","int","string"]"#).await?;
    let s = a.as_struct();
    assert_eq!(s.column(0).as_primitive::<Int32Type>().value(0), 2);
    assert!(s.column(1).is_null(0));
    Ok(())
}

#[tokio::test]
async fn from_avro_malformed_input() -> Result<()> {
    let run = |input: &'static str, schema: &'static str, mode: Option<&'static str>| async move {
        let mut args = vec![col("w"), lit(schema)];
        args.extend(mode.map(options));
        let df = bytes(vec![Some(unhex(input))])?.select(vec![from_avro(args)])?;
        Ok::<_, datafusion_common::DataFusionError>(df.collect().await?[0].column(0).clone())
    };
    // FAILFAST is the default.
    for bad in ["FF", "", "02"] {
        let m = msg(run(bad, REC, None).await);
        assert!(m.contains("Malformed records are detected"), "{bad}: {m}");
    }
    assert!(msg(run("FF", REC, Some("FAILFAST")).await).contains("FAILFAST"));
    // PERMISSIVE gives a record of NULLs for a record and a NULL otherwise.
    let a = run("FF", REC, Some("PERMISSIVE")).await?;
    let s = a.as_struct();
    assert!(!s.is_null(0));
    assert!(s.column(0).is_null(0) && s.column(1).is_null(0));
    let a = run("FF", r#""int""#, Some("PERMISSIVE")).await?;
    assert!(a.is_null(0));
    // An unknown mode behaves as PERMISSIVE.
    assert!(run("FF", r#""int""#, Some("FOO")).await?.is_null(0));
    assert!(msg(run("0A", r#""int""#, Some("DROPMALFORMED")).await).contains("DROPMALFORMED"));
    // A NULL input gives NULL.
    let df = bytes(vec![None])?.select(vec![from_avro(vec![col("w"), lit(REC)])])?;
    assert!(df.collect().await?[0].column(0).is_null(0));
    Ok(())
}

#[tokio::test]
async fn from_avro_rejects_bad_arguments() -> Result<()> {
    let df = bytes(vec![Some(vec![0])])?;
    let bad_schema = df
        .clone()
        .select(vec![from_avro(vec![col("w"), lit("nope")])]);
    assert!(msg(bad_schema).contains("cannot parse"));
    let non_const = df.clone().select(vec![from_avro(vec![col("w"), col("w")])]);
    assert!(non_const.is_err());
    let not_binary = frame("v", Arc::new(Int32Array::from(vec![1])))?
        .select(vec![from_avro(vec![col("v"), lit(REC)])]);
    assert!(not_binary.is_err() || msg(not_binary?.collect().await).contains("BINARY"));
    Ok(())
}

#[tokio::test]
async fn round_trip() -> Result<()> {
    let fields = Fields::from(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Utf8, true),
        Field::new("c", DataType::Float64, false),
    ]);
    let record = StructArray::new(
        fields,
        vec![
            Arc::new(Int32Array::from(vec![Some(1), None])),
            Arc::new(StringArray::from(vec![Some("x"), Some("y")])),
            Arc::new(Float64Array::from(vec![1.5, 2.5])),
        ],
        None,
    );
    let encoded = frame("v", Arc::new(record))?.select(vec![to_avro(vec![col("v")]).alias("w")])?;
    let schema = r#"{"type":"record","name":"topLevelRecord","fields":[{"name":"a","type":["int","null"]},{"name":"b","type":["string","null"]},{"name":"c","type":"double"}]}"#;
    let decoded = encoded.select(vec![from_avro(vec![col("w"), lit(schema)]).alias("d")])?;
    let batches = decoded.collect().await?;
    let s = batches[0].column(0).as_struct();
    assert_eq!(s.column(0).as_primitive::<Int32Type>().value(0), 1);
    assert!(s.column(0).is_null(1));
    assert_eq!(s.column(1).as_string::<i32>().value(1), "y");
    assert_eq!(
        s.column(2)
            .as_primitive::<datafusion::arrow::datatypes::Float64Type>()
            .value(1),
        2.5
    );
    Ok(())
}
