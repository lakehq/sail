// SPDX-License-Identifier: Apache-2.0

use std::str::FromStr;

use datafusion::catalog::Session;
use datafusion_common::config::JsonOptions;
use datafusion_datasource::file_compression_type::FileCompressionType;
use sail_common_datafusion::datasource::OptionLayer;

use crate::error::{DataSourceError, DataSourceResult};
use crate::options::r#gen::{
    JsonReadOptions, JsonReadPartialOptions, JsonWriteOptions, JsonWritePartialOptions,
};
use crate::options::{
    BuildPartialOptions, PartialOptions, ResolveOptions, session_corrupt_record_column,
};

impl BuildPartialOptions<JsonReadPartialOptions> for JsonOptions {
    fn build_partial_options(self) -> DataSourceResult<JsonReadPartialOptions> {
        Ok(JsonReadPartialOptions {
            schema_infer_max_records: self.schema_infer_max_rec,
            compression: Some(self.compression.to_string()),
            mode: None,
            column_name_of_corrupt_record: None,
            drop_field_if_all_null: None,
            path_glob_filter: None,
        })
    }
}

impl BuildPartialOptions<JsonWritePartialOptions> for JsonOptions {
    fn build_partial_options(self) -> DataSourceResult<JsonWritePartialOptions> {
        Ok(JsonWritePartialOptions {
            compression: Some(self.compression.to_string()),
        })
    }
}

impl JsonReadOptions {
    pub fn into_table_options(self) -> DataSourceResult<JsonOptions> {
        let JsonReadOptions {
            schema_infer_max_records,
            compression,
            mode: _,
            column_name_of_corrupt_record: _,
            drop_field_if_all_null: _,
            path_glob_filter: _,
        } = self;
        let compression = FileCompressionType::from_str(&compression)
            .map_err(|e| DataSourceError::InvalidOption {
                key: "compression".to_string(),
                value: compression.to_string(),
                cause: Some(e.to_string()),
            })?
            .into();
        Ok(JsonOptions {
            schema_infer_max_rec: Some(schema_infer_max_records),
            compression,
            ..JsonOptions::default()
        })
    }
}

impl JsonWriteOptions {
    pub fn into_table_options(self) -> DataSourceResult<JsonOptions> {
        let JsonWriteOptions { compression } = self;
        let compression = FileCompressionType::from_str(&compression)
            .map_err(|e| DataSourceError::InvalidOption {
                key: "compression".to_string(),
                value: compression.to_string(),
                cause: Some(e.to_string()),
            })?
            .into();
        Ok(JsonOptions {
            compression,
            ..JsonOptions::default()
        })
    }
}

impl ResolveOptions for JsonReadOptions {
    fn resolve(ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = JsonReadPartialOptions::initialize();
        partial.merge(ctx.default_table_options().json.build_partial_options()?);
        if let Some(column) = session_corrupt_record_column(ctx)? {
            partial.column_name_of_corrupt_record = Some(column);
        }
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

impl ResolveOptions for JsonWriteOptions {
    fn resolve(ctx: &dyn Session, options: Vec<OptionLayer>) -> DataSourceResult<Self> {
        let mut partial = JsonWritePartialOptions::initialize();
        partial.merge(ctx.default_table_options().json.build_partial_options()?);
        for layer in options {
            partial.merge(layer.build_partial_options()?);
        }
        partial.finalize()
    }
}

#[cfg(test)]
mod tests {
    use datafusion::prelude::SessionContext;
    use datafusion_common::parsers::CompressionTypeVariant;

    use crate::options::r#gen::{JsonReadOptions, JsonWriteOptions};
    use crate::options::{ParseMode, ResolveOptions, option_list};

    #[test]
    fn test_resolve_json_read_options() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();

        let kv = option_list(&[
            ("schema_infer_max_records", "100"),
            ("compression", "bzip2"),
            ("mode", "failfast"),
            ("columnNameOfCorruptRecord", "bad_json"),
            ("dropFieldIfAllNull", "true"),
        ]);
        let options = JsonReadOptions::resolve(&state, vec![kv])?;
        assert!(options.drop_field_if_all_null);
        assert_eq!(options.mode, ParseMode::FailFast);
        assert_eq!(options.column_name_of_corrupt_record, "bad_json");
        let options = options
            .into_table_options()
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.schema_infer_max_rec, Some(100));
        assert_eq!(options.compression, CompressionTypeVariant::BZIP2);

        let default_options = JsonReadOptions::resolve(&state, vec![])?;
        assert_eq!(default_options.mode, ParseMode::Permissive);
        assert_eq!(
            default_options.column_name_of_corrupt_record,
            "_corrupt_record"
        );

        Ok(())
    }

    #[test]
    fn test_resolve_json_write_options() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();

        let kv = option_list(&[("compression", "bzip2")]);
        let options = JsonWriteOptions::resolve(&state, vec![kv])
            .and_then(|o| o.into_table_options())
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.compression, CompressionTypeVariant::BZIP2);

        Ok(())
    }
}
