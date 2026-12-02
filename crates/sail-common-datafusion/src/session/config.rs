// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::fmt::Display;
use std::sync::Arc;

use datafusion_common::config::{ConfigField, ConfigOptions, Visit};
use datafusion_common::{Result, internal_datafusion_err};

use crate::extension::SessionExtension;

/// Returns the built-in `datafusion.*` options and their printed values without visiting
/// configuration extensions.
pub fn builtin_config_entries(options: &ConfigOptions) -> BTreeMap<String, Option<String>> {
    struct Visitor(BTreeMap<String, Option<String>>);

    impl Visit for Visitor {
        fn some<V: Display>(&mut self, key: &str, value: V, _description: &'static str) {
            self.0.insert(key.to_string(), Some(value.to_string()));
        }

        fn none(&mut self, key: &str, _description: &'static str) {
            self.0.insert(key.to_string(), None);
        }
    }

    let mut visitor = Visitor(BTreeMap::new());
    options.visit(&mut visitor, "datafusion", "");
    visitor.0
}

/// Provides effective session configuration without exposing the owning session.
pub trait SessionConfigProvider: Send + Sync + 'static {
    /// Reads the selected keys from one coherent configuration state.
    ///
    /// Returns owned values in input order, with exactly one entry per key.
    /// Keys need not belong to a predefined registry. Missing keys are `None`;
    /// empty strings remain `Some("")`. Defaults and aliases are resolved by
    /// the provider. Read failures must return errors, not missing values.
    /// Separate calls need not observe the same state.
    fn get_options(&self, keys: &[&str]) -> Result<Vec<Option<String>>>;

    /// Reads every set key that starts with `prefix` from one coherent configuration state.
    ///
    /// Returns owned values by key. Keys keep the prefix, and keys that are not set
    /// are absent. Read failures must return errors, not missing values.
    fn get_options_with_prefix(&self, prefix: &str) -> Result<BTreeMap<String, String>>;

    /// Returns a provider of the configuration as it is now, which later changes of this
    /// provider do not change.
    fn snapshot(&self) -> Result<Arc<dyn SessionConfigProvider>>;
}

/// A session extension exposing a shared, live configuration provider.
/// Consumers decide when to capture values and how to interpret them.
pub struct SessionConfigService {
    provider: Arc<dyn SessionConfigProvider>,
}

impl SessionConfigService {
    pub fn new(provider: Arc<dyn SessionConfigProvider>) -> Self {
        Self { provider }
    }

    pub fn get_options(&self, keys: &[&str]) -> Result<Vec<Option<String>>> {
        let values = self.provider.get_options(keys)?;
        if values.len() != keys.len() {
            return Err(internal_datafusion_err!(
                "session configuration provider returned {} values for {} keys",
                values.len(),
                keys.len()
            ));
        }
        Ok(values)
    }

    pub fn get_option(&self, key: &str) -> Result<Option<String>> {
        self.get_options(&[key])?
            .pop()
            .ok_or_else(|| internal_datafusion_err!("missing session configuration result"))
    }

    pub fn get_options_with_prefix(&self, prefix: &str) -> Result<BTreeMap<String, String>> {
        self.provider.get_options_with_prefix(prefix)
    }

    /// Returns a service of the configuration as it is now.
    pub fn snapshot(&self) -> Result<Self> {
        Ok(Self::new(self.provider.snapshot()?))
    }
}

impl SessionExtension for SessionConfigService {
    fn name() -> &'static str {
        "SessionConfigService"
    }
}

/// A session extension storing the immutable DataFusion configuration options
/// captured when the session was created.
#[derive(Debug)]
pub struct InitialConfigOptions {
    options: Arc<ConfigOptions>,
}

impl InitialConfigOptions {
    pub fn new(options: Arc<ConfigOptions>) -> Self {
        Self { options }
    }

    pub fn options(&self) -> &ConfigOptions {
        self.options.as_ref()
    }
}

impl SessionExtension for InitialConfigOptions {
    fn name() -> &'static str {
        "InitialConfigOptions"
    }
}

#[cfg(test)]
mod tests {
    use datafusion_common::DataFusionError;

    use super::*;

    struct FixedProvider(Vec<Option<String>>);

    impl SessionConfigProvider for FixedProvider {
        fn get_options(&self, _keys: &[&str]) -> Result<Vec<Option<String>>> {
            Ok(self.0.clone())
        }

        fn get_options_with_prefix(&self, _prefix: &str) -> Result<BTreeMap<String, String>> {
            Ok(BTreeMap::new())
        }

        fn snapshot(&self) -> Result<Arc<dyn SessionConfigProvider>> {
            Ok(Arc::new(FixedProvider(self.0.clone())))
        }
    }

    #[test]
    fn rejects_invalid_provider_cardinality() {
        for values in [vec![], vec![None, None]] {
            let service = SessionConfigService::new(Arc::new(FixedProvider(values)));
            assert!(matches!(
                service.get_option("key"),
                Err(DataFusionError::Internal(_))
            ));
        }
        let service = SessionConfigService::new(Arc::new(FixedProvider(vec![None])));
        assert!(matches!(
            service.get_options(&[]),
            Err(DataFusionError::Internal(_))
        ));
        assert!(matches!(
            service.get_options(&["a", "b"]),
            Err(DataFusionError::Internal(_))
        ));
    }

    #[test]
    fn accepts_empty_requests_and_missing_values() -> Result<()> {
        let service = SessionConfigService::new(Arc::new(FixedProvider(vec![])));
        assert!(service.get_options(&[])?.is_empty());
        let service = SessionConfigService::new(Arc::new(FixedProvider(vec![None])));
        assert_eq!(service.get_option("missing")?, None);
        Ok(())
    }

    #[test]
    fn builtin_config_entries_ignores_extensions() {
        use std::any::Any;

        use datafusion_common::config::{ConfigEntry, ConfigExtension, ExtensionOptions};

        #[derive(Clone, Debug)]
        struct ExtraExtension;

        impl ConfigExtension for ExtraExtension {
            const PREFIX: &'static str = "extra_ext";
        }

        impl ExtensionOptions for ExtraExtension {
            fn as_any(&self) -> &dyn Any {
                self
            }
            fn as_any_mut(&mut self) -> &mut dyn Any {
                self
            }
            fn cloned(&self) -> Box<dyn ExtensionOptions> {
                Box::new(self.clone())
            }
            fn set(&mut self, _key: &str, _value: &str) -> Result<()> {
                Ok(())
            }
            fn entries(&self) -> Vec<ConfigEntry> {
                unreachable!("builtin_config_entries must not call ExtensionOptions::entries")
            }
        }

        let mut options = ConfigOptions::default();
        options.extensions.insert(ExtraExtension);
        let entries = builtin_config_entries(&options);
        assert!(entries.keys().all(|key| key.starts_with("datafusion.")));
        assert_eq!(
            entries.get("datafusion.execution.batch_size"),
            Some(&Some("8192".to_string()))
        );
    }
}
