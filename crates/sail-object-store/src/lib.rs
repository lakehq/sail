// SPDX-License-Identifier: Apache-2.0

pub mod azure;
mod hugging_face;
mod layers;
mod onelake_https;
mod path;
mod registry;
mod s3;
mod vended;

pub use path::{
    ResolvedObjectStorePath, delete_object_store_prefix_objects, iceberg_url_to_object_path,
    onelake_paired_host, onelake_workspace, parse_iceberg_object_path,
    parse_local_object_store_path, parse_object_store_location, resolve_object_store_path,
};
pub use registry::{
    AmbientObjectStoreFallback, DynamicObjectStoreRegistry, StoreWithMultipart, store_base_url,
};
pub use vended::{
    CanonicalPlace, ColdReadRouteToken, DescendantReadChild, FailedNotIssuedRoute,
    RouteCachePolicy, RouteCacheScope, RouteReadToken, ScopedRouteInstall, ScopedRouteInstallKind,
    SessionStorageCredentialFetch, StorageCredentialFetch, StorageCredentialsError,
    StorageCredentialsRequest, StorageKind, StorageRoute, StorageRouteMode, StorageRouteTarget,
    StorageRoutes, TableOwnerKey, VendedObjectStores, VendedRegistryTarget, VendedStoreFactory,
    VendedStoreRequest,
};
