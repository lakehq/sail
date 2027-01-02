// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::command::{
    CommandOption, ObjectName, are_options_valid, is_name_valid, is_optional_name_valid,
    is_optional_symbol_valid, is_symbol_valid,
};
use crate::graph::id::SymbolId;

#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ListCatalogs {
    pub pattern: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CreateCatalog {
    pub catalog: SymbolId,
    pub options: Vec<CommandOption>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DescribeCatalog {
    pub catalog: ObjectName,
    pub extended: bool,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommentOnCatalog {
    pub catalog: ObjectName,
    pub value: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ListDatabases {
    pub qualifier: Option<ObjectName>,
    pub pattern: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct GetDatabase {
    pub database: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DatabaseExists {
    pub database: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CreateDatabase {
    pub database: ObjectName,
    pub if_not_exists: bool,
    pub comment: Option<SymbolId>,
    pub location: Option<SymbolId>,
    pub properties: Vec<CommandOption>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum AlterDatabaseOperation {
    SetProperties {
        properties: Vec<CommandOption>,
    },
    UnsetProperties {
        keys: Vec<SymbolId>,
        if_exists: bool,
    },
    SetLocation {
        location: SymbolId,
    },
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct AlterDatabase {
    pub database: ObjectName,
    pub operation: AlterDatabaseOperation,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DropDatabase {
    pub database: ObjectName,
    pub if_exists: bool,
    pub cascade: bool,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DescribeDatabase {
    pub database: ObjectName,
    pub extended: bool,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CommentOnDatabase {
    pub database: ObjectName,
    pub value: Option<SymbolId>,
}

impl ListCatalogs {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_symbol_valid(graph, self.pattern)
    }
}

impl CreateCatalog {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_symbol_valid(graph, self.catalog) && are_options_valid(graph, self.options.as_slice())
    }
}

impl DescribeCatalog {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.catalog)
    }
}

impl CommentOnCatalog {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.catalog) && is_optional_symbol_valid(graph, self.value)
    }
}

impl ListDatabases {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_name_valid(graph, &self.qualifier)
            && is_optional_symbol_valid(graph, self.pattern)
    }
}

impl GetDatabase {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.database)
    }
}

impl DatabaseExists {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.database)
    }
}

impl CreateDatabase {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.database)
            && is_optional_symbol_valid(graph, self.comment)
            && is_optional_symbol_valid(graph, self.location)
            && are_options_valid(graph, self.properties.as_slice())
    }
}

impl AlterDatabase {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        if !is_name_valid(graph, &self.database) {
            return false;
        }
        match &self.operation {
            AlterDatabaseOperation::SetProperties { properties } => {
                are_options_valid(graph, properties.as_slice())
            }
            AlterDatabaseOperation::UnsetProperties { keys, .. } => {
                let mut valid = true;
                let mut i = 0usize;
                while i < keys.len() {
                    if !is_symbol_valid(graph, keys[i]) {
                        valid = false;
                    }
                    i += 1;
                }
                valid
            }
            AlterDatabaseOperation::SetLocation { location } => is_symbol_valid(graph, *location),
        }
    }
}

impl DropDatabase {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.database)
    }
}

impl DescribeDatabase {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.database)
    }
}

impl CommentOnDatabase {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.database) && is_optional_symbol_valid(graph, self.value)
    }
}
