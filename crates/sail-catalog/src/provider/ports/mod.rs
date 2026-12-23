// SPDX-License-Identifier: Apache-2.0

//! Orthogonal capability ports for [`crate::provider::CatalogProvider`].
//!
//! Instead of extending a single monolithic trait for every vendor and table-format
//! protocol, a catalog provider exposes only the ports matching its consistency and
//! protocol model via [`crate::provider::CatalogProvider::ports`]. Proxy layers
//! (`CachingCatalogProvider`, `RuntimeAwareCatalogProvider`, `OneLakeCatalogProvider`)
//! forward `ports()`, `execution_runtime()`, and `cache_invalidator()` once without
//! duplicating per-port boilerplate.

mod credentials;
mod delta;
mod dispatch;
mod ext;
mod file_partitions;
mod iceberg_rest;
mod multi_table;
mod resolver;
#[cfg(test)]
mod tests;

pub use credentials::CredentialVendorPort;
pub use delta::DeltaRatifiedPort;
pub use dispatch::CatalogCacheInvalidator;
pub use ext::CatalogProviderPortExt;
pub use file_partitions::FilePartitionsPort;
pub use iceberg_rest::IcebergRestPort;
pub use multi_table::{
    MultiTableCommitEntry, MultiTableCommitOutcome, MultiTableCommitPort, MultiTableCommitRequest,
};
pub use resolver::LakehouseResolverPort;

use crate::lakehouse::LakehouseCapability;
use crate::mirror::{MetadataMirrorCapabilities, MetadataMirrorPort};

/// Orthogonal capability ports exposed by a [`crate::provider::CatalogProvider`].
///
/// Capability detection and method invocation are unified: holding `Some(port)`
/// guarantees the provider implements the port's contract, while `None` means the
/// capability is absent.
#[derive(Default, Clone, Copy)]
pub struct CatalogPorts<'a> {
    pub metadata_mirror: Option<&'a dyn MetadataMirrorPort>,
    pub delta_ratified: Option<&'a dyn DeltaRatifiedPort>,
    pub iceberg_rest: Option<&'a dyn IcebergRestPort>,
    pub multi_table_commit: Option<&'a dyn MultiTableCommitPort>,
    pub file_partitions: Option<&'a dyn FilePartitionsPort>,
    pub credential_vendor: Option<&'a dyn CredentialVendorPort>,
    pub lakehouse_resolver: Option<&'a dyn LakehouseResolverPort>,
}

impl CatalogPorts<'_> {
    pub fn mirror_capabilities(&self) -> MetadataMirrorCapabilities {
        self.metadata_mirror
            .map(|port| port.mirror_capabilities())
            .unwrap_or_default()
    }

    pub fn has_delta_ratified(&self) -> bool {
        self.delta_ratified.is_some()
    }

    pub fn has_iceberg_rest(&self) -> bool {
        self.iceberg_rest.is_some()
    }

    pub fn has_multi_table_commit(&self) -> bool {
        self.multi_table_commit.is_some()
    }

    pub fn has_credential_vending(&self) -> bool {
        self.credential_vendor.is_some()
    }

    pub fn vended_credentials_enabled(&self) -> bool {
        self.credential_vendor
            .is_some_and(|port| port.vended_credentials_enabled())
    }

    pub fn tracks_file_partitions(&self) -> bool {
        self.file_partitions
            .is_some_and(|port| port.tracks_file_partitions())
    }

    pub fn supports_catalog_managed_create(&self) -> bool {
        self.iceberg_rest
            .is_some_and(|port| port.supports_staged_create())
            || self.mirror_capabilities().catalog_managed_create
    }

    pub fn supports_iceberg_table_display(&self) -> bool {
        self.mirror_capabilities().iceberg_table_display
    }

    pub fn supports_iceberg_snapshot_properties(&self) -> bool {
        self.mirror_capabilities().iceberg_snapshot_properties
    }

    pub fn supports_iceberg_import_registration(&self) -> bool {
        self.mirror_capabilities().iceberg_import_registration
    }

    pub fn supports_iceberg_pointer_gc(&self) -> bool {
        self.mirror_capabilities().iceberg_pointer_gc
    }

    /// Derives [`LakehouseCapability`] flags directly from the mounted ports.
    /// There is no separate manually maintained flag list, preventing flag/method drift.
    pub fn capabilities(&self) -> Vec<LakehouseCapability> {
        let mut caps = Vec::new();
        if let Some(mirror) = self.metadata_mirror {
            mirror
                .mirror_capabilities()
                .push_lakehouse_capabilities(&mut caps);
        }
        if self.credential_vendor.is_some() {
            caps.push(LakehouseCapability::CredentialVending);
        }
        if self.delta_ratified.is_some() {
            caps.push(LakehouseCapability::CatalogCommit);
            caps.push(LakehouseCapability::DeltaRatifiedCommits);
        }
        if let Some(rest) = self.iceberg_rest {
            caps.push(LakehouseCapability::TableAccessSessions);
            caps.push(LakehouseCapability::IcebergRestCommit);
            if rest.supports_staged_create()
                && !caps.contains(&LakehouseCapability::CatalogManagedCreate)
            {
                caps.push(LakehouseCapability::CatalogManagedCreate);
            }
            if rest.supports_server_side_scan_planning() {
                caps.push(LakehouseCapability::IcebergRestScanPlanning);
            }
        }
        caps
    }
}
