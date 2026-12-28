// SPDX-License-Identifier: Apache-2.0

use alloc::vec::Vec;

use crate::graph::PlanGraph;
use crate::graph::command::{
    CommandOption, ObjectName, name_ok, opt_name_ok, opt_sym_ok, options_ok, sym_ok,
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
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        opt_sym_ok(graph, self.pattern)
    }
}

impl CreateCatalog {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        sym_ok(graph, self.catalog) && options_ok(graph, self.options.as_slice())
    }
}

impl DescribeCatalog {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.catalog)
    }
}

impl CommentOnCatalog {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.catalog) && opt_sym_ok(graph, self.value)
    }
}

impl ListDatabases {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        opt_name_ok(graph, &self.qualifier) && opt_sym_ok(graph, self.pattern)
    }
}

impl GetDatabase {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.database)
    }
}

impl DatabaseExists {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.database)
    }
}

impl CreateDatabase {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.database)
            && opt_sym_ok(graph, self.comment)
            && opt_sym_ok(graph, self.location)
            && options_ok(graph, self.properties.as_slice())
    }
}

impl DropDatabase {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.database)
    }
}

impl DescribeDatabase {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.database)
    }
}

impl CommentOnDatabase {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.database) && opt_sym_ok(graph, self.value)
    }
}
