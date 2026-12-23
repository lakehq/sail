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
        Ok(self.state()?.get_catalog(catalog)?.ports().capabilities())
    }

    pub fn catalog_vended_credentials_enabled(&self, catalog: &str) -> CatalogResult<bool> {
        Ok(self
            .state()?
            .get_catalog(catalog)?
            .ports()
            .vended_credentials_enabled())
    }

    pub fn catalog_has_iceberg_rest(&self, catalog: &str) -> CatalogResult<bool> {
        Ok(self
            .state()?
            .get_catalog(catalog)?
            .ports()
            .has_iceberg_rest())
    }

    pub fn catalog_supports_iceberg_import_registration(
        &self,
        catalog: &str,
    ) -> CatalogResult<bool> {
        Ok(self
            .state()?
            .get_catalog(catalog)?
            .ports()
            .supports_iceberg_import_registration())
    }

    pub fn catalog_supports_catalog_managed_create(&self, catalog: &str) -> CatalogResult<bool> {
        Ok(self
            .state()?
            .get_catalog(catalog)?
            .ports()
            .supports_catalog_managed_create())
    }

    pub fn catalog_has_credential_vending(&self, catalog: &str) -> CatalogResult<bool> {
        Ok(self
            .state()?
            .get_catalog(catalog)?
            .ports()
            .has_credential_vending())
    }

    pub fn catalog_has_multi_table_commit(&self, catalog: &str) -> CatalogResult<bool> {
        Ok(self
            .state()?
            .get_catalog(catalog)?
            .ports()
            .has_multi_table_commit())
    }

    pub fn default_catalog(&self) -> CatalogResult<Arc<str>> {
        Ok(self.state()?.default_catalog.clone())
    }

    /// Sets the default catalog for the current session.
    /// An error is returned if the catalog does not exist.
    pub fn set_default_catalog(&self, catalog: impl Into<Arc<str>>) -> CatalogResult<()> {
        let catalog = catalog.into();
        let mut state = self.state()?;
        if !state.catalogs.contains_key(&catalog) {
            return Err(CatalogError::NotFound(
                CatalogObject::Catalog,
                catalog.to_string(),
            ));
        }
        state.default_catalog = catalog;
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
