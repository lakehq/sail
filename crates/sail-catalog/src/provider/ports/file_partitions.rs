// SPDX-License-Identifier: Apache-2.0

use crate::error::CatalogResult;
use crate::provider::{CatalogFilePartition, CreateFilePartitionOptions, Namespace};

/// Port for catalogs that store and manage Hive-style registered file partitions
/// (e.g. AWS Glue, HMS).
#[async_trait::async_trait]
pub trait FilePartitionsPort: Send + Sync {
    /// Whether this catalog tracks registered file partitions for partitioned file
    /// tables during writes.
    fn tracks_file_partitions(&self) -> bool {
        false
    }

    /// Lists registered file partitions matching `partition_values`.
    async fn list_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: &[Option<String>],
    ) -> CatalogResult<Option<Vec<CatalogFilePartition>>> {
        let _ = (database, table, partition_values);
        Ok(None)
    }

    /// Registers file partitions in the catalog.
    async fn create_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partitions: Vec<CreateFilePartitionOptions>,
        if_not_exists: bool,
    ) -> CatalogResult<()> {
        let _ = (database, table, partitions, if_not_exists);
        Ok(())
    }

    /// Drops file partitions from the catalog without deleting storage files.
    async fn drop_file_partitions(
        &self,
        database: &Namespace,
        table: &str,
        partition_values: Vec<Vec<String>>,
        if_exists: bool,
    ) -> CatalogResult<()> {
        let _ = (database, table, partition_values, if_exists);
        Ok(())
    }
}
