// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::physical_plan::ExecutionPlan;
use datafusion_common::Result;

use crate::listing::source::{ListingSinkInput, WriteFormat};
use crate::listing::writer::exec::FileWriteSink;
use crate::listing::writer::{CommonWriteSettings, plan_listing_write};

#[derive(Debug, Clone)]
pub struct ArrowWriteFormat {
    pub(super) settings: CommonWriteSettings,
}

#[async_trait]
impl WriteFormat for ArrowWriteFormat {
    async fn sink(
        &self,
        ctx: &dyn Session,
        input: ListingSinkInput,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan_listing_write(
            ctx,
            input,
            FileWriteSink::Arrow,
            ".arrow".to_string(),
            self.settings,
        )
    }
}
