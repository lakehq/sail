// SPDX-License-Identifier: Apache-2.0

use sail_plan_core::graph::{
    CommandEffects, CreateTable, CreateTableMode, Insert, InsertMode, TableContents,
    WriteExistencePolicy, WriteSaveMode,
};

/// Host catalog and provider capability facts supplied to portable target classification.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct InsertTargetFacts {
    pub has_catalog_manager: bool,
    pub is_path_table: bool,
    pub target_exists: bool,
    pub existing_in_place_overwrite: bool,
    pub supports_replace_on_or_using: bool,
    pub has_replace_matching_options: bool,
    pub has_explicit_path_option: bool,
}

/// Portable semantic decision selected for an `Insert` command once target existence facts arrive.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum InsertTargetDisposition {
    KeepInsert {
        effects: CommandEffects,
    },
    Skip {
        effects: CommandEffects,
    },
    RewriteToCreateTable {
        mode: CreateTableMode,
        external: bool,
        effects: CommandEffects,
    },
}

/// Portable classification error for an invalid existence-dependent write combination.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum InsertTargetClassificationError {
    CreateReplaceIncompatibleReplaceOnOrUsing,
}

/// Classifies an `Insert` with `WriteExistencePolicy::TableSave` (or ordinary insert) using
/// resolved catalog existence and provider capability facts.
pub fn classify_insert_target(
    insert: &Insert,
    facts: InsertTargetFacts,
) -> Result<InsertTargetDisposition, InsertTargetClassificationError> {
    let WriteExistencePolicy::TableSave { save_mode } = insert.existence else {
        return Ok(InsertTargetDisposition::KeepInsert {
            effects: CommandEffects::data_only(),
        });
    };
    if !facts.has_catalog_manager {
        return Ok(InsertTargetDisposition::KeepInsert {
            effects: CommandEffects::catalog_and_data(),
        });
    }
    if matches!(save_mode, Some(WriteSaveMode::IgnoreIfExists)) && facts.target_exists {
        return Ok(InsertTargetDisposition::Skip {
            effects: CommandEffects::read_only(),
        });
    }
    let keep_as_insert = facts.is_path_table
        || (facts.target_exists
            && (matches!(save_mode, Some(WriteSaveMode::Append))
                || facts.existing_in_place_overwrite));
    if !keep_as_insert {
        if facts.supports_replace_on_or_using && facts.has_replace_matching_options {
            return Err(InsertTargetClassificationError::CreateReplaceIncompatibleReplaceOnOrUsing);
        }
        let effective_mode = match save_mode {
            Some(mode) => mode,
            None => WriteSaveMode::ErrorIfExists,
        };
        let create_mode = match effective_mode {
            WriteSaveMode::Overwrite => CreateTableMode::CreateOrReplace,
            WriteSaveMode::IgnoreIfExists | WriteSaveMode::Append => {
                CreateTableMode::CreateIfNotExists
            }
            WriteSaveMode::ErrorIfExists => CreateTableMode::Create,
        };
        return Ok(InsertTargetDisposition::RewriteToCreateTable {
            mode: create_mode,
            external: facts.has_explicit_path_option,
            effects: CommandEffects::catalog_and_data(),
        });
    }
    Ok(InsertTargetDisposition::KeepInsert {
        effects: CommandEffects::data_only(),
    })
}

/// Host destination facts supplied to portable `CreateTable` target classification.
#[derive(Clone, Copy)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub struct CreateTableTargetFacts {
    pub is_registered_format_path: bool,
}

/// Portable semantic decision for a `CreateTable` with query contents when the destination may
/// resolve to a format-qualified path write.
#[derive(Clone)]
#[cfg_attr(not(lean), derive(Debug, PartialEq, Eq))]
pub enum CreateTableTargetDisposition {
    KeepCreateTable,
    RewriteToPathInsert {
        mode: InsertMode,
        existence: WriteExistencePolicy,
        effects: CommandEffects,
    },
}

/// Classifies whether a `CreateTable` with `TableContents::Query` remains a catalog lifecycle
/// operation or rewrites to a path-targeted `WriteCommand::Insert`.
pub fn classify_create_table_target(
    create: &CreateTable,
    facts: CreateTableTargetFacts,
) -> CreateTableTargetDisposition {
    if !create.allow_format_path_write
        || !facts.is_registered_format_path
        || !matches!(create.contents, TableContents::Query(_))
    {
        return CreateTableTargetDisposition::KeepCreateTable;
    }
    let (mode, existence) = match create.mode {
        CreateTableMode::Create => (InsertMode::Append, WriteExistencePolicy::ErrorIfExists),
        CreateTableMode::CreateIfNotExists => {
            (InsertMode::Append, WriteExistencePolicy::IgnoreIfExists)
        }
        CreateTableMode::Replace | CreateTableMode::CreateOrReplace => {
            (InsertMode::Overwrite, WriteExistencePolicy::CreateIfAbsent)
        }
    };
    CreateTableTargetDisposition::RewriteToPathInsert {
        mode,
        existence,
        effects: CommandEffects::data_only(),
    }
}
