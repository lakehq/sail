// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use crate::error::{CatalogError, CatalogObject, CatalogResult};
use crate::manager::CatalogManager;
use crate::utils::match_pattern;

impl CatalogManager {
    pub fn catalog_capabilities(
        &self,
        catalog: &str,
    ) -> CatalogResult<Vec<crate::lakehouse::LakehouseCapability>> {
        Ok(self.state()?.get_catalog(catalog)?.lakehouse_capabilities())
    }

    pub fn catalog_vended_credentials_enabled(&self, catalog: &str) -> CatalogResult<bool> {
        Ok(self
            .state()?
            .get_catalog(catalog)?
            .vended_credentials_enabled())
    }

    pub fn default_catalog(&self) -> CatalogResult<Arc<str>> {
        Ok(self.state()?.default_catalog.clone())
    }

    /// Sets the default catalog for the current session.
    /// An error is returned if the catalog does not exist.
    pub fn set_default_catalog(&self, catalog: impl Into<Arc<str>>) -> CatalogResult<()> {
        let catalog = catalog.into();
        let mut state = self.state()?;
        let Some(provider) = state.catalogs.get(&catalog).cloned() else {
            return Err(CatalogError::NotFound(
                CatalogObject::Catalog,
                catalog.to_string(),
            ));
        };
        if state.default_catalog != catalog {
            state.default_catalog = catalog;
            state.default_database = provider.default_namespace();
        }
        Ok(())
    }

    pub fn list_catalogs(&self, pattern: Option<&str>) -> CatalogResult<Vec<Arc<str>>> {
        Ok(self
            .state()?
            .catalogs
            .keys()
            .filter(|name| match_pattern(name.as_ref(), pattern))
            .cloned()
            .collect::<Vec<_>>())
    }

    /// Resolves an explicit or default catalog name and verifies that it exists.
    pub fn resolve_catalog_reference(&self, catalog: Option<&str>) -> CatalogResult<Arc<str>> {
        let state = self.state()?;
        let catalog = catalog
            .map(Arc::<str>::from)
            .unwrap_or_else(|| state.default_catalog.clone());
        state.get_catalog(&catalog)?;
        Ok(catalog)
    }
}
