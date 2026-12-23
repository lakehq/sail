// SPDX-License-Identifier: Apache-2.0

use sail_common::config::IcebergStatisticsConfig;

use crate::extension::SessionExtension;

/// Session-scoped Iceberg Puffin statistics settings loaded from Sail [`AppConfig`].
#[derive(Debug, Clone, Default)]
pub struct IcebergStatisticsSessionConfig {
    config: IcebergStatisticsConfig,
}

impl IcebergStatisticsSessionConfig {
    pub fn new(config: IcebergStatisticsConfig) -> Self {
        Self { config }
    }

    pub fn config(&self) -> &IcebergStatisticsConfig {
        &self.config
    }
}

impl SessionExtension for IcebergStatisticsSessionConfig {
    fn name() -> &'static str {
        "IcebergStatisticsSessionConfig"
    }
}
