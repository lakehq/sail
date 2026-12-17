// SPDX-License-Identifier: Apache-2.0

use datafusion_common::{DataFusionError, Result};
use futures::StreamExt;

use crate::io::StoreContext;
use crate::table::metadata_loader::metadata_file_version_from_path;

/// List all metadata files in the table's `metadata/` prefix that correspond to the
/// given version number.
pub async fn metadata_files_for_version(
    store_ctx: &StoreContext,
    version: i32,
) -> Result<Vec<String>> {
    Ok(metadata_files_from_version(store_ctx, version)
        .await?
        .into_iter()
        .filter_map(|(v, file)| (v == version).then_some(file))
        .collect())
}

/// Retention may have removed the exact version a delayed writer is targeting.
pub(crate) async fn metadata_files_from_version(
    store_ctx: &StoreContext,
    version: i32,
) -> Result<Vec<(i32, String)>> {
    let prefix = object_store::path::Path::from("metadata");
    let mut stream = store_ctx.prefixed.list(Some(&prefix));
    let mut matches = Vec::new();
    while let Some(meta) = stream.next().await {
        let meta = meta.map_err(|e| DataFusionError::External(Box::new(e)))?;
        let Some(mut parts) = meta.location.prefix_match(&prefix) else {
            continue;
        };
        let (Some(part), None) = (parts.next(), parts.next()) else {
            continue;
        };
        if let Some(v) = metadata_file_version_from_path(part.as_ref())
            && v >= version
        {
            matches.push((v, meta.location.to_string()));
        }
    }
    Ok(matches)
}

#[cfg(test)]
#[expect(clippy::expect_used)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use object_store::memory::InMemory;
    use object_store::path::Path;
    use object_store::{ObjectStoreExt, PutPayload};
    use url::Url;

    use super::*;

    #[tokio::test]
    async fn metadata_files_for_version_ignores_nested_staging_files() {
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let table_url = Url::parse("memory:///warehouse/tbl/").expect("url");
        let store_ctx = StoreContext::new(store.clone(), &table_url).expect("store ctx");
        store
            .put(
                &Path::from("warehouse/tbl/metadata/v1.metadata.json"),
                PutPayload::from(Bytes::from_static(b"{}")),
            )
            .await
            .expect("put live");
        store
            .put(
                &Path::from(
                    "warehouse/tbl/metadata/copy-table-staging-abc/metadata/v1.metadata.json",
                ),
                PutPayload::from(Bytes::from_static(b"{}")),
            )
            .await
            .expect("put staged");

        let found = metadata_files_for_version(&store_ctx, 1)
            .await
            .expect("list version");
        assert_eq!(found, vec!["metadata/v1.metadata.json".to_string()]);
    }
}
