// SPDX-License-Identifier: Apache-2.0

use num_enum::{IntoPrimitive, TryFromPrimitive};
use serde::{Deserialize, Serialize};

use crate::error::CommonError;

#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Serialize,
    Deserialize,
    TryFromPrimitive,
    IntoPrimitive,
)]
#[serde(rename_all = "camelCase")]
#[num_enum(error_type(name = CommonError, constructor = PySparkUdfType::invalid))]
#[repr(i32)]
pub enum PySparkUdfType {
    None = 0,
    Batched = 100,
    ArrowBatched = 101,
    ScalarPandas = 200,
    GroupedMapPandas = 201,
    GroupedAggPandas = 202,
    WindowAggPandas = 203,
    ScalarPandasIter = 204,
    MapPandasIter = 205,
    CogroupedMapPandas = 206,
    MapArrowIter = 207,
    GroupedMapPandasWithState = 208,
    GroupedMapArrow = 209,
    CogroupedMapArrow = 210,
    TransformWithStatePandas = 211,
    TransformWithStatePandasInitState = 212,
    TransformWithStatePythonRow = 213,
    TransformWithStatePythonRowInitState = 214,
    GroupedMapArrowIter = 215,
    GroupedMapPandasIter = 216,
    GroupedAggPandasIter = 217,
    ScalarArrow = 250,
    ScalarArrowIter = 251,
    GroupedAggArrow = 252,
    WindowAggArrow = 253,
    GroupedAggArrowIter = 254,
    Table = 300,
    ArrowTable = 301,
    ArrowUdtf = 302,
}

impl PySparkUdfType {
    fn invalid(v: i32) -> CommonError {
        CommonError::invalid(format!("invalid PySpark UDF type: {v}"))
    }

    pub fn is_table_function(&self) -> bool {
        matches!(
            self,
            PySparkUdfType::Table | PySparkUdfType::ArrowTable | PySparkUdfType::ArrowUdtf
        )
    }
}
