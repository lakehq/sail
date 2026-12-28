// SPDX-License-Identifier: Apache-2.0

use crate::graph::PlanGraph;
use crate::graph::command::{ObjectName, dt_ok, name_ok, opt_name_ok, opt_sym_ok, sym_ok};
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
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        opt_name_ok(graph, &self.database) && opt_sym_ok(graph, self.pattern)
    }
}

impl ListFunctions {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        opt_name_ok(graph, &self.database) && opt_sym_ok(graph, self.pattern)
    }
}

impl GetFunction {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.function)
    }
}

impl FunctionExists {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.function)
    }
}

impl DescribeFunction {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.function)
    }
}

impl RegisterFunction {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        sym_ok(graph, self.name)
            && match self.output_type {
                Some(dt) => dt_ok(graph, dt),
                None => true,
            }
    }
}

impl RegisterTableFunction {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        sym_ok(graph, self.name)
            && match self.output_type {
                Some(dt) => dt_ok(graph, dt),
                None => true,
            }
    }
}

impl RefreshFunction {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.function)
    }
}

impl DropFunction {
    pub fn is_valid(&self, graph: &PlanGraph) -> bool {
        name_ok(graph, &self.function)
    }
}
