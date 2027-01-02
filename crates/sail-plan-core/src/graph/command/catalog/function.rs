// SPDX-License-Identifier: Apache-2.0

use crate::graph::PlanGraph;
use crate::graph::command::{
    ObjectName, is_data_type_valid, is_name_valid, is_optional_name_valid,
    is_optional_symbol_valid, is_symbol_valid,
};
use crate::graph::id::{DataTypeId, SymbolId};

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ShowFunctions {
    pub database: Option<ObjectName>,
    pub pattern: Option<SymbolId>,
    pub show_user_functions: bool,
    pub show_system_functions: bool,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct ListFunctions {
    pub database: Option<ObjectName>,
    pub pattern: Option<SymbolId>,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct GetFunction {
    pub function: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct FunctionExists {
    pub function: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DescribeFunction {
    pub function: ObjectName,
    pub extended: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct RegisterFunction {
    pub name: SymbolId,
    pub deterministic: bool,
    pub output_type: Option<DataTypeId>,
    pub registration_handle: u32,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct RegisterTableFunction {
    pub name: SymbolId,
    pub deterministic: bool,
    pub output_type: Option<DataTypeId>,
    pub registration_handle: u32,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct RefreshFunction {
    pub function: ObjectName,
}

#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct DropFunction {
    pub function: ObjectName,
    pub if_exists: bool,
    pub is_temporary: bool,
}

impl ShowFunctions {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_name_valid(graph, &self.database)
            && is_optional_symbol_valid(graph, self.pattern)
    }
}

impl ListFunctions {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_optional_name_valid(graph, &self.database)
            && is_optional_symbol_valid(graph, self.pattern)
    }
}

impl GetFunction {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.function)
    }
}

impl FunctionExists {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.function)
    }
}

impl DescribeFunction {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.function)
    }
}

impl RegisterFunction {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_symbol_valid(graph, self.name)
            && match self.output_type {
                Some(dt) => is_data_type_valid(graph, dt),
                None => true,
            }
    }
}

impl RegisterTableFunction {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_symbol_valid(graph, self.name)
            && match self.output_type {
                Some(dt) => is_data_type_valid(graph, dt),
                None => true,
            }
    }
}

impl RefreshFunction {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.function)
    }
}

impl DropFunction {
    pub(crate) fn is_valid(&self, graph: &PlanGraph) -> bool {
        is_name_valid(graph, &self.function)
    }
}
