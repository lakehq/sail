// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use pyo3::prelude::*;
use sail_catalog::credentials::{CatalogCredentials, EmptyCatalogCredentials};
use sail_catalog::provider::RuntimeAwareCatalogProvider;
use sail_catalog_unity::{UnityCatalogConfig, UnityCatalogOptions, UnityCatalogProvider};

use crate::catalog::provider::PyCatalogProvider;
use crate::catalog::to_py_error;
use crate::globals::GlobalState;

#[pyclass(name = "UnityCatalogProvider", extends = PyCatalogProvider)]
pub(super) struct PyUnityCatalogProvider;

#[pymethods]
impl PyUnityCatalogProvider {
    #[new]
    #[pyo3(signature = (name, uri, default_catalog, *, vended_credentials=false, allow_http_url=None))]
    fn new(
        py: Python<'_>,
        name: String,
        uri: String,
        default_catalog: String,
        vended_credentials: bool,
        allow_http_url: Option<bool>,
    ) -> PyResult<PyClassInitializer<Self>> {
        let runtime = GlobalState::instance(py)?.runtime.handle();
        let catalog = RuntimeAwareCatalogProvider::try_new(
            || {
                let config = UnityCatalogConfig::new(Some(uri), &None, None)?;
                let credentials = config
                    .get_credential_provider()
                    .map(|credentials| Arc::new(credentials) as Arc<dyn CatalogCredentials>)
                    .unwrap_or_else(|| Arc::new(EmptyCatalogCredentials));
                UnityCatalogProvider::new(
                    name,
                    UnityCatalogOptions {
                        default_catalog,
                        uri: config.uri,
                        credentials,
                        user_agent: config.user_agent,
                        vended_credentials,
                        allow_http_url: allow_http_url.unwrap_or(config.allow_http_url),
                    },
                )
            },
            runtime.primary().clone(),
        )
        .map_err(to_py_error)?;

        Ok(
            PyClassInitializer::from(PyCatalogProvider::new(Arc::new(catalog), runtime))
                .add_subclass(Self),
        )
    }
}

pub(super) fn register_module(parent: &Bound<'_, PyModule>) -> PyResult<()> {
    let module = PyModule::new(parent.py(), "_unity")?;
    module.add_class::<PyUnityCatalogProvider>()?;
    parent.add_submodule(&module)?;
    Ok(())
}
