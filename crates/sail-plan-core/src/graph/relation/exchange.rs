// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::id::{ExpressionId, RelationId};

/// Routing strategy for an exchange producer.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ExchangeDistribution {
    Single,
    RoundRobin {
        partitions: u32,
    },
    Hash {
        keys: Vec<ExpressionId>,
        partitions: u32,
    },
}

/// Output buffering mode for an exchange producer.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ExchangeOutputMode {
    Pipelined,
    Blocking,
}

/// Consumer reading mode for an exchange reader.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum ExchangeInputMode {
    Forward,
    Merge,
    Shuffle,
    Broadcast,
    Rescale { partitions: u32 },
}

/// Placement policy for an execution stage.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum TaskPlacement {
    Driver,
    Worker,
}

/// Explicit exchange write operator.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExchangeWrite {
    pub input: RelationId,
    pub distribution: ExchangeDistribution,
    pub mode: ExchangeOutputMode,
    pub placement: TaskPlacement,
}

/// Explicit exchange read operator referring to one `ExchangeWrite` producer.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ExchangeRead {
    pub producer: RelationId,
    pub mode: ExchangeInputMode,
}
