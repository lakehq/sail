// SPDX-License-Identifier: Apache-2.0

use alloc::vec;
use alloc::vec::Vec;

use crate::graph::{PlanGraph, PlanRoot};

impl PlanGraph {
    /// Marks commands reachable from `root`, including nested commands such as
    /// `Explain { target: PlanRoot::Command(_) }`.
    pub fn reachable_commands_from(&self, root: PlanRoot) -> Vec<bool> {
        let mut reachable = vec![false; self.commands.len()];
        let mut stack = Vec::new();
        if let PlanRoot::Command(command_id) = root {
            stack.push(command_id);
        }
        while let Some(command_id) = stack.pop() {
            let index = command_id.0 as usize;
            if index < reachable.len() && !reachable[index] {
                reachable[index] = true;
                if let Some(command) = self.command(command_id) {
                    command.push_nested_commands(&mut stack);
                }
            }
        }
        reachable
    }

    /// Marks commands reachable from the graph root, including nested commands such as
    /// `Explain { target: PlanRoot::Command(_) }`.
    pub fn reachable_commands(&self) -> Vec<bool> {
        self.reachable_commands_from(self.root)
    }

    /// Marks relations reachable from `root`, including subquery and command inputs.
    pub fn reachable_relations_from(
        &self,
        root: PlanRoot,
        reachable_commands: &[bool],
    ) -> Vec<bool> {
        let mut reachable_relations = vec![false; self.relations.len()];
        let mut reachable_expressions = vec![false; self.expressions.len()];
        let mut relation_stack = Vec::new();
        let mut expression_stack = Vec::new();
        match root {
            PlanRoot::Relation(relation_id) => relation_stack.push(relation_id),
            PlanRoot::Command(_) => {
                for (i, command) in self.commands.iter().enumerate() {
                    if i < reachable_commands.len() && reachable_commands[i] {
                        command.push_input_relations(&mut relation_stack);
                        command.push_expressions(&mut expression_stack);
                    }
                }
            }
        }
        while !relation_stack.is_empty() || !expression_stack.is_empty() {
            while let Some(relation_id) = relation_stack.pop() {
                let index = relation_id.0 as usize;
                if index < reachable_relations.len() && !reachable_relations[index] {
                    reachable_relations[index] = true;
                    if let Some(relation) = self.relation(relation_id) {
                        relation.kind.push_inputs(&mut relation_stack);
                        relation.kind.push_root_expressions(&mut expression_stack);
                    }
                }
            }
            while let Some(expression_id) = expression_stack.pop() {
                let index = expression_id.0 as usize;
                if index < reachable_expressions.len() && !reachable_expressions[index] {
                    reachable_expressions[index] = true;
                    if let Some(expression) = self.expression(expression_id) {
                        expression.push_children(&mut expression_stack);
                        expression.push_subquery_relations(&mut relation_stack);
                    }
                }
            }
        }
        reachable_relations
    }

    /// Marks relations reachable from the graph root, including subquery and command inputs.
    pub fn reachable_relations(&self) -> Vec<bool> {
        let reachable_commands = self.reachable_commands();
        self.reachable_relations_from(self.root, reachable_commands.as_slice())
    }

    /// Marks expressions reachable from the given reachable command and relation masks.
    pub fn reachable_expressions_from(
        &self,
        reachable_commands: &[bool],
        reachable_relations: &[bool],
    ) -> Vec<bool> {
        let mut reachable_expressions = vec![false; self.expressions.len()];
        let mut stack = Vec::new();
        for (i, command) in self.commands.iter().enumerate() {
            if i < reachable_commands.len() && reachable_commands[i] {
                command.push_expressions(&mut stack);
            }
        }
        for (i, relation) in self.relations.iter().enumerate() {
            if i < reachable_relations.len() && reachable_relations[i] {
                relation.kind.push_root_expressions(&mut stack);
            }
        }
        while let Some(expression_id) = stack.pop() {
            let index = expression_id.0 as usize;
            if index < reachable_expressions.len() && !reachable_expressions[index] {
                reachable_expressions[index] = true;
                if let Some(expression) = self.expression(expression_id) {
                    expression.push_children(&mut stack);
                }
            }
        }
        reachable_expressions
    }

    /// Marks expressions reachable from the reachable commands and relations (including pushed
    /// filters, routing keys, and expressions inside subqueries).
    pub fn reachable_expressions(&self) -> Vec<bool> {
        let reachable_commands = self.reachable_commands();
        let reachable_relations = self.reachable_relations();
        self.reachable_expressions_from(
            reachable_commands.as_slice(),
            reachable_relations.as_slice(),
        )
    }

    /// Marks expressions reachable from reachable relations and from command expressions that
    /// participate in the unified analysis pipeline (excluding deferred-scope syntax fragments
    /// such as static `Insert` partition values and `ReplaceOn` conditions).
    pub fn reachable_analyzed_expressions(&self) -> Vec<bool> {
        let reachable_commands = self.reachable_commands();
        let reachable_relations = self.reachable_relations();
        let mut reachable_expressions = vec![false; self.expressions.len()];
        let mut stack = Vec::new();
        let mut command_index = 0usize;
        while command_index < self.commands.len() {
            if command_index < reachable_commands.len() && reachable_commands[command_index] {
                let mut scoped = Vec::new();
                self.commands[command_index].push_scoped_expressions(&mut scoped);
                let mut scoped_index = 0usize;
                while scoped_index < scoped.len() {
                    stack.push(scoped[scoped_index].expression);
                    scoped_index += 1;
                }
            }
            command_index += 1;
        }
        let mut relation_index = 0usize;
        while relation_index < self.relations.len() {
            if relation_index < reachable_relations.len() && reachable_relations[relation_index] {
                self.relations[relation_index]
                    .kind
                    .push_root_expressions(&mut stack);
            }
            relation_index += 1;
        }
        while let Some(expression_id) = stack.pop() {
            let index = expression_id.0 as usize;
            if index < reachable_expressions.len() && !reachable_expressions[index] {
                reachable_expressions[index] = true;
                if let Some(expression) = self.expression(expression_id) {
                    expression.push_children(&mut stack);
                }
            }
        }
        reachable_expressions
    }
}
