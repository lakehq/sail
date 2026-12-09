// SPDX-License-Identifier: Apache-2.0

mod hugging_face;
mod layers;
mod path;
mod path_style_https;
mod registry;
mod s3;
mod vended;

pub use path::{
    ResolvedObjectStorePath, delete_object_store_prefix_objects, parse_local_object_store_path,
    parse_object_store_location, resolve_object_store_path,
};
pub use path_style_https::{BucketPrefixObjectStore, PathStyleCloudObjectStore};
pub use registry::{AmbientObjectStoreFallback, DynamicObjectStoreRegistry, StoreWithMultipart};
pub use vended::{
    CanonicalPlace, ColdReadRouteToken, DescendantReadChild, FailedNotIssuedRoute,
    RouteCachePolicy, RouteCacheScope, RouteReadToken, ScopedRouteInstall, ScopedRouteInstallKind,
    SessionStorageCredentialFetch, StorageCredentialFetch, StorageCredentialsError,
    StorageCredentialsRequest, StorageKind, StorageRoute, StorageRouteMode, StorageRouteTarget,
    StorageRoutes, TableOwnerKey, VendedObjectStores, VendedRegistryTarget, VendedStoreFactory,
    VendedStoreRequest,
};
