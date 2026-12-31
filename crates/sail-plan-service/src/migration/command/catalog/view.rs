// SPDX-License-Identifier: Apache-2.0

use sail_common::spec;
use sail_plan_core::graph::{
    AlterView, AlterViewOperation, CatalogCommand, CommandKind, CreateTemporaryView, CreateView,
    DropTemporaryView, DropView, ListViews, ViewColumnDefinition,
};

use crate::error::{PlanServiceError, PlanServiceResult};
use crate::migration::translate::SpecTranslator;

impl SpecTranslator<'_> {
    pub(crate) fn translate_view_command(
        &mut self,
        node: &spec::CommandNode,
        plan_id: Option<i64>,
    ) -> PlanServiceResult<()> {
        match node {
            spec::CommandNode::ListViews { database, pattern } => {
                let origin = self.origins.record("ListViews", plan_id);
                let database = self.intern_optional_name(database.as_ref())?;
                let pattern = self.intern_optional_string(pattern.as_deref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::ListViews(ListViews {
                        database,
                        pattern,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CreateView { view, definition } => {
                let origin = self.origins.record("CreateView", plan_id);
                let view = self.intern_name(view)?;
                let definition_sql = self.intern(&definition.definition)?;
                let input = self.translate_query(&definition.input)?;
                let columns = self.translate_view_columns(definition.columns.as_deref())?;
                let comment = self.intern_optional_string(definition.comment.as_deref())?;
                let properties = self.intern_command_options(&definition.properties)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateView(CreateView {
                        view,
                        definition_sql,
                        input,
                        columns,
                        if_not_exists: definition.if_not_exists,
                        replace: definition.replace,
                        comment,
                        properties,
                    })),
                    origin,
                )
            }
            spec::CommandNode::DropView { view, if_exists } => {
                let origin = self.origins.record("DropView", plan_id);
                let view = self.intern_name(view)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DropView(DropView {
                        view,
                        if_exists: *if_exists,
                    })),
                    origin,
                )
            }
            spec::CommandNode::AlterView {
                view,
                if_exists,
                operation,
            } => {
                let origin = self.origins.record("AlterView", plan_id);
                let view = self.intern_name(view)?;
                let operation = match operation {
                    spec::AlterViewOperation::RenameView { name } => {
                        AlterViewOperation::RenameView {
                            name: self.intern_name(name)?,
                        }
                    }
                    spec::AlterViewOperation::Unknown => AlterViewOperation::Unknown,
                };
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::AlterView(AlterView {
                        view,
                        if_exists: *if_exists,
                        operation,
                    })),
                    origin,
                )
            }
            spec::CommandNode::CreateTemporaryView {
                view,
                is_global,
                definition,
            } => {
                let origin = self.origins.record("CreateTemporaryView", plan_id);
                let view = self.intern(view.as_ref())?;
                let input = self.translate_query(&definition.input)?;
                let columns = self.translate_view_columns(definition.columns.as_deref())?;
                let comment = self.intern_optional_string(definition.comment.as_deref())?;
                let properties = self.intern_command_options(&definition.properties)?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::CreateTemporaryView(
                        CreateTemporaryView {
                            view,
                            is_global: *is_global,
                            input,
                            columns,
                            if_not_exists: definition.if_not_exists,
                            replace: definition.replace,
                            comment,
                            properties,
                        },
                    )),
                    origin,
                )
            }
            spec::CommandNode::DropTemporaryView {
                view,
                is_global,
                if_exists,
            } => {
                let origin = self.origins.record("DropTemporaryView", plan_id);
                let view = self.intern(view.as_ref())?;
                self.set_root_site_command(
                    CommandKind::Catalog(CatalogCommand::DropTemporaryView(DropTemporaryView {
                        view,
                        is_global: *is_global,
                        if_exists: *if_exists,
                    })),
                    origin,
                )
            }
            _ => Err(PlanServiceError::InvalidInput(
                "unexpected command variant in view translation".to_string(),
            )),
        }
    }

    fn translate_view_columns(
        &mut self,
        cols: Option<&[spec::ViewColumnDefinition]>,
    ) -> PlanServiceResult<Option<Vec<ViewColumnDefinition>>> {
        let Some(cols) = cols else {
            return Ok(None);
        };
        let mut out = Vec::with_capacity(cols.len());
        for col in cols {
            out.push(ViewColumnDefinition {
                name: self.intern(&col.name)?,
                comment: self.intern_optional_string(col.comment.as_deref())?,
            });
        }
        Ok(Some(out))
    }
}
