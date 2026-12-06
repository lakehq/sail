// SPDX-License-Identifier: Apache-2.0

use sail_build_scripts::openapi::generator::{OpenApiConfig, generate_openapi_client};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=build.rs");

    generate_openapi_client(
        "spec/unity-catalog-all.yaml",
        std::path::Path::new(&std::env::var("OUT_DIR")?).join("unity_catalog_gen.rs"),
        OpenApiConfig {
            excluded_schemas: ["ColumnTypeName".to_owned()].into_iter().collect(),
            // Databricks adds values to these enums over time.
            open_enums: ["DataSourceFormat", "TableType"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            runtime_module: Some("sail_catalog::openapi".to_owned()),
            ..Default::default()
        },
    )?;

    generate_openapi_client(
        "spec/unity-catalog-delta.yaml",
        std::path::Path::new(&std::env::var("OUT_DIR")?).join("unity_catalog_delta_gen.rs"),
        OpenApiConfig {
            excluded_operations: [
                "deleteTable",
                "tableExists",
                "reportMetrics",
                "renameTable",
                "getTemporaryPathCredentials",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            excluded_schemas: [
                // Hand-written tolerant wire overrides in `src/delta_wire.rs`.
                "DeltaCatalogConfig",
                "DeltaCredentialsResponse",
                "DeltaDataType",
                "DeltaLoadTableResponse",
                "DeltaStagingTableResponse",
                "DeltaStorageCredential",
                "DeltaStructType",
                // Helper schemas only referenced by the excluded overrides above.
                "DeltaArrayType",
                "DeltaDecimalType",
                "DeltaMaintenanceOperation",
                "DeltaMapType",
                "DeltaStructField",
                "DeltaStructFieldMetadata",
                "DeltaTableMetadata",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            open_enums: [
                "DeltaCredentialOperation",
                "DeltaErrorType",
                "DeltaTableType",
            ]
            .into_iter()
            .map(str::to_owned)
            .collect(),
            runtime_module: Some("sail_catalog::openapi".to_owned()),
            ..Default::default()
        },
    )?;

    Ok(())
}
