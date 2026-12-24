// SPDX-License-Identifier: Apache-2.0

use sail_catalog::error::CatalogResult;
use sail_catalog::mirror::MetadataMirrorCoordinator;
use sail_common_datafusion::catalog::managed::metadata_location_value;

pub(crate) fn validate_metadata_location_precondition(
    table_name: &str,
    current_properties: &[(String, String)],
    new_properties: &[(String, String)],
) -> CatalogResult<()> {
    let current = metadata_location_value(
        current_properties
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    );
    MetadataMirrorCoordinator::validate_metadata_location_precondition(
        "memory catalog",
        table_name,
        current,
        new_properties,
    )
}

#[cfg(test)]
mod tests {
    #![expect(clippy::unwrap_used)]

    use sail_catalog::error::CatalogError;

    #[test]
    fn test_rejects_stale_metadata_location_update() {
        let current = vec![(
            "metadata-location".to_string(),
            "s3://warehouse/items/metadata/00001-current.metadata.json".to_string(),
        )];
        let update = vec![
            (
                "metadata-location".to_string(),
                "s3://warehouse/items/metadata/00002-new.metadata.json".to_string(),
            ),
            (
                "previous_metadata_location".to_string(),
                "s3://warehouse/items/metadata/00000-stale.metadata.json".to_string(),
            ),
        ];

        let error =
            super::validate_metadata_location_precondition("items", &current, &update).unwrap_err();

        assert!(matches!(error, CatalogError::Conflict(_)));
    }
}
