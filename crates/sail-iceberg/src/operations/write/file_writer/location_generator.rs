// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};

use object_store::path::Path as ObjectPath;
use url::Url;
use uuid::Uuid;

use crate::operations::write::partition::build_partition_dir;
use crate::spec::{Literal, PartitionSpec, Schema};
use crate::utils::transform::hash_bytes;

/// Data and delete files use the same layout, including when stored outside the table.
#[derive(Clone, Debug)]
pub(crate) struct DataLocation {
    pub(crate) url: Url,
    pub(crate) layout: DataLayout,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct DataLayout {
    object_storage: bool,
    partitioned_paths: bool,
    context: Option<String>,
}

pub(crate) fn object_storage_enabled(properties: &HashMap<String, String>) -> bool {
    properties
        .get("write.object-storage.enabled")
        .is_some_and(|s| s.eq_ignore_ascii_case("true"))
}

impl DataLocation {
    pub(crate) fn new(url: Url, table: &Url, properties: &HashMap<String, String>) -> Self {
        let object_storage = object_storage_enabled(properties);
        let partitioned_paths = properties
            .get("write.object-storage.partitioned-paths")
            .is_none_or(|s| s.eq_ignore_ascii_case("true"));
        let context = (object_storage && !url.path().starts_with(table.path()))
            .then(|| {
                let path = table.path().trim_matches('/');
                path.rmatch_indices('/')
                    .nth(1)
                    .map_or(path, |(i, _)| &path[i + 1..])
                    .to_owned()
            })
            .filter(|s| !s.is_empty());
        Self {
            url,
            layout: DataLayout {
                object_storage,
                partitioned_paths,
                context,
            },
        }
    }
}

impl DataLayout {
    pub(crate) fn delete_partition_dir(
        &self,
        spec: &PartitionSpec,
        schema: &Schema,
        partition: &[Option<Literal>],
    ) -> datafusion_common::Result<String> {
        if !self.object_storage || !self.partitioned_paths {
            return Ok(String::new());
        }
        build_partition_dir(&spec.into(), schema, partition)
            .map_err(datafusion_common::DataFusionError::Execution)
    }

    pub(crate) fn relative_path(&self, partition_dir: &str, file: String) -> String {
        let dir = partition_dir.trim_matches('/');
        let name = if !dir.is_empty() && (!self.object_storage || self.partitioned_paths) {
            format!("{dir}/{file}")
        } else {
            file
        };
        if !self.object_storage {
            return name;
        }
        // Iceberg uses the low 20 bits of Murmur3, split into 4/4/4/8 binary digits.
        let hash = hash_bytes(name.as_bytes()) as u32;
        let prefix = format!(
            "{:04b}/{:04b}/{:04b}/{:08b}",
            (hash >> 16) & 15,
            (hash >> 12) & 15,
            (hash >> 8) & 15,
            hash & 255
        );
        match &self.context {
            Some(context) => format!("{prefix}/{context}/{name}"),
            None if self.partitioned_paths => format!("{prefix}/{name}"),
            None => format!("{prefix}-{name}"),
        }
    }
}

#[cfg(test)]
impl From<Url> for DataLocation {
    fn from(url: Url) -> Self {
        Self::new(url.clone(), &url, &HashMap::new())
    }
}

pub struct DefaultLocationGenerator {
    pub(in crate::operations::write) layout: DataLayout,
    base: ObjectPath,
    counter: AtomicU64,
}

impl DefaultLocationGenerator {
    pub fn new(base: ObjectPath) -> Self {
        Self {
            base,
            layout: DataLayout::default(),
            counter: AtomicU64::new(0),
        }
    }

    pub fn next_data_path(
        &self,
        partition_dir: Option<&str>,
    ) -> Result<(String, ObjectPath), String> {
        let id = self.counter.fetch_add(1, Ordering::Relaxed);
        let file = format!("part-{}-{:020}.parquet", Uuid::new_v4(), id);
        let relative_path = self
            .layout
            .relative_path(partition_dir.unwrap_or_default(), file);
        let full_path = if self.base.as_ref().is_empty() {
            relative_path.clone()
        } else {
            format!("{}/{relative_path}", self.base)
        };
        let full = ObjectPath::parse(full_path)
            .map_err(|error| format!("Invalid Iceberg data path: {error}"))?;
        Ok((relative_path, full))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_storage_matches_iceberg_hash_and_external_context() -> Result<(), url::ParseError> {
        let table = Url::parse("memory://bucket/warehouse/db/table/")?;
        let root = table.join("data/")?;
        let mut properties = HashMap::new();
        let location = DataLocation::new(root.clone(), &table, &properties);
        assert_eq!(location.layout.relative_path("p=a", "a".into()), "p=a/a");
        properties.insert("write.object-storage.enabled".into(), "true".into());
        let location = DataLocation::new(root.clone(), &table, &properties);
        assert_eq!(
            location.layout.relative_path("", "a".into()),
            "0101/0110/1001/10110010/a"
        );
        properties.insert(
            "write.object-storage.partitioned-paths".into(),
            "false".into(),
        );
        let location = DataLocation::new(root, &table, &properties);
        assert_eq!(
            location.layout.relative_path("p=a", "test.parquet".into()),
            "0110/1010/0011/11101000-test.parquet"
        );
        let location = DataLocation::new(table.join("/shared/")?, &table, &properties);
        assert_eq!(
            location.layout.relative_path("p=a", "a".into()),
            "0101/0110/1001/10110010/db/table/a"
        );
        Ok(())
    }
}
