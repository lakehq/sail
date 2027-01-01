// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    CacheCommand, CacheTable, CommandKind, IsCached, StorageLevel, UncacheTable,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    pub(crate) fn translate_cache_command(
        &mut self,
        node: &spec::CommandNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        match node {
            spec::CommandNode::IsCached { table } => {
                let origin = self.origins.record("IsCached", plan_id);
                let table = self.intern_name(table)?;
                self.set_root_site_command(
                    CommandKind::Cache(CacheCommand::IsCached(IsCached { table })),
                    origin,
                )
            }
            spec::CommandNode::CacheTable {
                table,
                lazy,
                storage_level,
                query,
            } => {
                let origin = self.origins.record("CacheTable", plan_id);
                let table = self.intern_name(table)?;
                let storage_level = storage_level.as_ref().map(|s| StorageLevel {
                    use_disk: s.use_disk,
                    use_memory: s.use_memory,
                    use_off_heap: s.use_off_heap,
                    deserialized: s.deserialized,
                    replication: s.replication as u32,
                });
                let query = query
                    .as_deref()
                    .map(|q| self.translate_query(q))
                    .transpose()?;
                self.set_root_site_command(
                    CommandKind::Cache(CacheCommand::Cache(CacheTable {
                        table,
                        lazy: *lazy,
                        storage_level,
                        query,
                    })),
                    origin,
                )
            }
            spec::CommandNode::UncacheTable { table, if_exists } => {
                let origin = self.origins.record("UncacheTable", plan_id);
                let table = self.intern_name(table)?;
                self.set_root_site_command(
                    CommandKind::Cache(CacheCommand::Uncache(UncacheTable {
                        table,
                        if_exists: *if_exists,
                    })),
                    origin,
                )
            }
            spec::CommandNode::ClearCache => {
                let origin = self.origins.record("ClearCache", plan_id);
                self.set_root_site_command(CommandKind::Cache(CacheCommand::Clear), origin)
            }
            _ => Err(PlanServiceError::InvalidInput(
                "unexpected command variant in cache translation".to_string(),
            )),
        }
    }
}
