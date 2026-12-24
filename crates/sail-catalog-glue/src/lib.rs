// SPDX-License-Identifier: Apache-2.0

mod data_type;
mod hive;
mod iceberg;
mod lake_formation;
mod managed_table;
mod provider;
mod rename;

pub use provider::{GlueCatalogConfig, GlueCatalogProvider};

pub(crate) fn no_retry_config() -> aws_sdk_glue::config::Builder {
    aws_sdk_glue::config::Config::builder()
        .retry_config(aws_sdk_glue::config::retry::RetryConfig::disabled())
}
