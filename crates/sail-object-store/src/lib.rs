// SPDX-License-Identifier: Apache-2.0

mod hugging_face;
mod layers;
mod path;
mod registry;
mod s3;
mod vended;

pub use path::{
    DeleteDirectoryError, ResolvedObjectStorePath, delete_object_store_directory,
    delete_object_store_prefix_objects, parse_local_object_store_path, parse_object_store_location,
    resolve_managed_table_path, resolve_object_store_path, validate_managed_table_path,
};
pub use registry::{
    AmbientObjectStoreFallback, DynamicObjectStoreRegistry, StoreWithMultipart,
    canonical_object_store_key, canonical_object_store_scheme, store_base_url,
};
pub use vended::{
    CanonicalPlace, ColdReadRouteToken, DescendantReadChild, FailedNotIssuedRoute,
    RouteCachePolicy, RouteCacheScope, RouteReadToken, ScopedRouteInstall, ScopedRouteInstallKind,
    SessionStorageCredentialFetch, StorageCredentialFetch, StorageCredentialsError,
    StorageCredentialsRequest, StorageKind, StorageRoute, StorageRouteMode, StorageRouteTarget,
    StorageRoutes, TableOwnerKey, VendedObjectStores, VendedRegistryTarget, VendedStoreFactory,
    VendedStoreRequest,
};
