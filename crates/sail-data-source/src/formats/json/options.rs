// SPDX-License-Identifier: Apache-2.0

use std::str::FromStr;

use datafusion::catalog::Session;
use datafusion_common::config::JsonOptions;
use datafusion_datasource::file_compression_type::FileCompressionType;
use sail_common_datafusion::datasource::OptionLayer;

use crate::error::{DataSourceError, DataSourceResult};
use crate::formats::temporal::FileTemporalOptions;
use crate::options::r#gen::{
    JsonReadOptions, JsonReadPartialOptions, JsonWriteOptions, JsonWritePartialOptions,
};
use crate::options::{BuildPartialOptions, PartialOptions, ResolveOptions};

impl BuildPartialOptions<JsonReadPartialOptions> for JsonOptions {
    fn build_partial_options(self) -> DataSourceResult<JsonReadPartialOptions> {
        Ok(JsonReadPartialOptions {
            schema_infer_max_records: self.schema_infer_max_rec,
            compression: Some(self.compression.to_string()),
            drop_field_if_all_null: None,
            path_glob_filter: None,
            time_zone: None,
            date_format: None,
            timestamp_format: None,
            timestamp_ntz_format: None,
            time_format: None,
        })
    }
}

impl BuildPartialOptions<JsonWritePartialOptions> for JsonOptions {
    fn build_partial_options(self) -> DataSourceResult<JsonWritePartialOptions> {
        Ok(JsonWritePartialOptions {
            compression: Some(self.compression.to_string()),
            time_zone: None,
            date_format: None,
            timestamp_format: None,
            timestamp_ntz_format: None,
            time_format: None,
        })
    }
}

impl JsonReadOptions {
    pub fn temporal_options(&self) -> FileTemporalOptions {
        FileTemporalOptions {
            time_zone: self.time_zone.clone(),
            date_format: self.date_format.clone(),
            timestamp_format: self.timestamp_format.clone(),
            timestamp_ntz_format: self.timestamp_ntz_format.clone(),
            time_format: self.time_format.clone(),
        }
    }

    pub fn into_table_options(self) -> DataSourceResult<JsonOptions> {
        let JsonReadOptions {
            schema_infer_max_records,
            compression,
            drop_field_if_all_null: _,
            path_glob_filter: _,
            time_zone: _,
            date_format: _,
            timestamp_format: _,
            timestamp_ntz_format: _,
            time_format: _,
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
    pub fn temporal_options(&self) -> FileTemporalOptions {
        FileTemporalOptions {
            time_zone: self.time_zone.clone(),
            date_format: self.date_format.clone(),
            timestamp_format: self.timestamp_format.clone(),
            timestamp_ntz_format: self.timestamp_ntz_format.clone(),
            time_format: self.time_format.clone(),
        }
    }

    pub fn into_table_options(self) -> DataSourceResult<JsonOptions> {
        let JsonWriteOptions {
            compression,
            time_zone: _,
            date_format: _,
            timestamp_format: _,
            timestamp_ntz_format: _,
            time_format: _,
        } = self;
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
    use crate::options::{ResolveOptions, option_list};

    #[test]
    fn test_resolve_json_read_options() -> datafusion_common::Result<()> {
        let ctx = SessionContext::default();
        let state = ctx.state();

        let kv = option_list(&[
            ("schema_infer_max_records", "100"),
            ("compression", "bzip2"),
            ("dropFieldIfAllNull", "true"),
        ]);
        let options = JsonReadOptions::resolve(&state, vec![kv])?;
        assert!(options.drop_field_if_all_null);
        let options = options
            .into_table_options()
            .map_err(datafusion_common::DataFusionError::from)?;
        assert_eq!(options.schema_infer_max_rec, Some(100));
        assert_eq!(options.compression, CompressionTypeVariant::BZIP2);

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
