// SPDX-License-Identifier: Apache-2.0

use crate::extension::SessionExtension;

/// Whether the references to a CTE definition can share one evaluation of it.
#[derive(Debug)]
pub struct SharedCteConfig {
    enabled: bool,
    cluster_mode: bool,
}

impl SharedCteConfig {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            cluster_mode: false,
        }
    }

    /// In cluster mode, worker task streams retain the rows for CTE references.
    pub fn with_cluster_mode(mut self, cluster_mode: bool) -> Self {
        self.cluster_mode = cluster_mode;
        self
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn cluster_mode(&self) -> bool {
        self.cluster_mode
    }
}

impl SessionExtension for SharedCteConfig {
    fn name() -> &'static str {
        "SharedCteConfig"
    }
}
