// SPDX-License-Identifier: Apache-2.0

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{Result, ScalarValue, Statistics};
use datafusion_proto::generated::datafusion_common as protobuf_common;
use prost::Message;

use crate::proto::decode::try_decode_message as decode_message;

pub(super) fn try_decode_data_type(buf: &[u8]) -> Result<DataType> {
    let arrow_type = decode_message::<protobuf_common::ArrowType>(buf)?;
    Ok((&arrow_type).try_into()?)
}

pub(super) fn try_encode_data_type(data_type: &DataType) -> Result<Vec<u8>> {
    Ok(protobuf_common::ArrowType::try_from(data_type)?.encode_to_vec())
}

pub(super) fn try_decode_scalar_value(buf: &[u8]) -> Result<ScalarValue> {
    let value = decode_message::<protobuf_common::ScalarValue>(buf)?;
    Ok((&value).try_into()?)
}

pub(super) fn try_encode_scalar_value(value: &ScalarValue) -> Result<Vec<u8>> {
    Ok(protobuf_common::ScalarValue::try_from(value)?.encode_to_vec())
}

pub(super) fn try_decode_statistics(buf: &[u8]) -> Result<Statistics> {
    let statistics = decode_message::<protobuf_common::Statistics>(buf)?;
    (&statistics).try_into()
}

pub(super) fn try_encode_statistics(statistics: &Statistics) -> Result<Vec<u8>> {
    Ok(protobuf_common::Statistics::from(statistics).encode_to_vec())
}
