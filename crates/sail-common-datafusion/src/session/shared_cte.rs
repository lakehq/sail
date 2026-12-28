// SPDX-License-Identifier: Apache-2.0

use crate::extension::SessionExtension;

/// Where the physical plan retains rows for CTE references.
#[derive(Debug, Clone, Copy, Default)]
pub enum SharedCteExecution {
    #[default]
    Local,
    Workers,
    Driver,
}

/// Whether the references to a CTE definition can share one evaluation of it.
#[derive(Debug)]
pub struct SharedCteConfig {
    enabled: bool,
    execution: SharedCteExecution,
}

impl SharedCteConfig {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            execution: SharedCteExecution::Local,
        }
    }

    pub fn with_cluster_mode(mut self, cluster_mode: bool) -> Self {
        self.execution = if cluster_mode {
            SharedCteExecution::Workers
        } else {
            SharedCteExecution::Local
        };
        self
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn execution(&self) -> SharedCteExecution {
        self.execution
    }

    pub fn for_driver(&self) -> Self {
        Self {
            enabled: self.enabled,
            execution: SharedCteExecution::Driver,
        }
    }
}

impl SessionExtension for SharedCteConfig {
    fn name() -> &'static str {
        "SharedCteConfig"
    }
}
