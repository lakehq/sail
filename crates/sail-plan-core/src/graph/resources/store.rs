// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::error::{PlanError, PlanResult};
use crate::graph::id::{FunctionId, SnapshotId, SourceId};
use crate::graph::origin::Origin;
use crate::graph::resources::{
    FunctionDefinition, PlanResources, SnapshotDefinition, SourceDefinition,
};

enum LookupMatch<Id> {
    NotFound,
    Matched(Id),
    Conflict,
}

impl PlanResources {
    pub fn new() -> Self {
        Self {
            sources: Vec::new(),
            functions: Vec::new(),
            snapshots: Vec::new(),
        }
    }

    pub fn add_source(&mut self, definition: SourceDefinition) -> PlanResult<SourceId> {
        match self.find_source(&definition) {
            LookupMatch::Matched(id) => return Ok(id),
            LookupMatch::Conflict => {
                return Err(PlanError::InvalidGraph {
                    origin: Origin::none(),
                });
            }
            LookupMatch::NotFound => {}
        }
        let next = self.sources.len();
        if next >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.sources.push(definition);
        Ok(SourceId(next as u32))
    }

    pub fn add_snapshot(&mut self, definition: SnapshotDefinition) -> PlanResult<SnapshotId> {
        if (definition.source.0 as usize) >= self.sources.len() {
            return Err(PlanError::InvalidIndex {
                origin: Origin::none(),
            });
        }
        match self.find_snapshot(&definition) {
            LookupMatch::Matched(id) => return Ok(id),
            LookupMatch::Conflict => {
                return Err(PlanError::InvalidGraph {
                    origin: Origin::none(),
                });
            }
            LookupMatch::NotFound => {}
        }
        let next = self.snapshots.len();
        if next >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.snapshots.push(definition);
        Ok(SnapshotId(next as u32))
    }

    pub fn add_function(&mut self, definition: FunctionDefinition) -> PlanResult<FunctionId> {
        match self.find_function(&definition) {
            LookupMatch::Matched(id) => return Ok(id),
            LookupMatch::Conflict => {
                return Err(PlanError::InvalidGraph {
                    origin: Origin::none(),
                });
            }
            LookupMatch::NotFound => {}
        }
        let next = self.functions.len();
        if next >= u32::MAX as usize {
            return Err(PlanError::ResourceLimit {
                origin: Origin::none(),
            });
        }
        self.functions.push(definition);
        Ok(FunctionId(next as u32))
    }

    pub fn source(&self, id: SourceId) -> Option<&SourceDefinition> {
        self.sources.get(id.0 as usize)
    }

    /// Checked lookup verifying that the snapshot belongs to the given source.
    pub fn snapshot(
        &self,
        source_id: SourceId,
        snapshot_id: SnapshotId,
    ) -> Option<&SnapshotDefinition> {
        let definition = self.snapshots.get(snapshot_id.0 as usize)?;
        if definition.source == source_id {
            Some(definition)
        } else {
            None
        }
    }

    pub fn function(&self, id: FunctionId) -> Option<&FunctionDefinition> {
        self.functions.get(id.0 as usize)
    }

    fn match_source_entry(
        existing: &SourceDefinition,
        definition: &SourceDefinition,
        index: usize,
    ) -> LookupMatch<SourceId> {
        if existing.key == definition.key {
            if existing.schema == definition.schema
                && existing.capabilities == definition.capabilities
            {
                LookupMatch::Matched(SourceId(index as u32))
            } else {
                LookupMatch::Conflict
            }
        } else {
            LookupMatch::NotFound
        }
    }

    fn find_source(&self, definition: &SourceDefinition) -> LookupMatch<SourceId> {
        for (i, existing) in self.sources.iter().enumerate() {
            let outcome = Self::match_source_entry(existing, definition, i);
            if !matches!(outcome, LookupMatch::NotFound) {
                return outcome;
            }
        }
        LookupMatch::NotFound
    }

    fn match_snapshot_entry(
        existing: &SnapshotDefinition,
        definition: &SnapshotDefinition,
        index: usize,
    ) -> LookupMatch<SnapshotId> {
        if existing.source == definition.source && existing.key == definition.key {
            if existing.metadata == definition.metadata {
                LookupMatch::Matched(SnapshotId(index as u32))
            } else {
                LookupMatch::Conflict
            }
        } else {
            LookupMatch::NotFound
        }
    }

    fn find_snapshot(&self, definition: &SnapshotDefinition) -> LookupMatch<SnapshotId> {
        for (i, existing) in self.snapshots.iter().enumerate() {
            let outcome = Self::match_snapshot_entry(existing, definition, i);
            if !matches!(outcome, LookupMatch::NotFound) {
                return outcome;
            }
        }
        LookupMatch::NotFound
    }

    fn match_function_entry(
        existing: &FunctionDefinition,
        definition: &FunctionDefinition,
        index: usize,
    ) -> LookupMatch<FunctionId> {
        if existing.key == definition.key {
            if existing.primitive == definition.primitive
                && existing.kind == definition.kind
                && existing.options == definition.options
            {
                LookupMatch::Matched(FunctionId(index as u32))
            } else {
                LookupMatch::Conflict
            }
        } else {
            LookupMatch::NotFound
        }
    }

    fn find_function(&self, definition: &FunctionDefinition) -> LookupMatch<FunctionId> {
        for (i, existing) in self.functions.iter().enumerate() {
            let outcome = Self::match_function_entry(existing, definition, i);
            if !matches!(outcome, LookupMatch::NotFound) {
                return outcome;
            }
        }
        LookupMatch::NotFound
    }
}

impl Default for PlanResources {
    fn default() -> Self {
        Self::new()
    }
}
