// SPDX-License-Identifier: Apache-2.0

//! Vended storage credential extraction and selection for Iceberg REST catalogs.

use std::borrow::Cow;
use std::collections::HashMap;

use sail_catalog::error::{CatalogError, CatalogResult};
use sail_common_datafusion::catalog::{
    S3Endpoint, S3EnvironmentEndpoint, ScopedTableStorageCredentials, StorageAccess,
    StorageCredential, StorageLocationPrefix, TableStorageCredentials, canonical_storage_scheme,
    is_onelake_storage_host, is_valid_storage_scheme, onelake_paired_host,
};

const S3_ACCESS_KEY_ID_KEY: &str = "s3.access-key-id";
const S3_SECRET_ACCESS_KEY_KEY: &str = "s3.secret-access-key";
const S3_SESSION_TOKEN_KEY: &str = "s3.session-token";
const S3_SESSION_TOKEN_EXPIRES_AT_MS_KEY: &str = "s3.session-token-expires-at-ms";
const S3_ENDPOINT_KEY: &str = "s3.endpoint";
const S3_REGION_KEY: &str = "client.region";
const S3_PATH_STYLE_ACCESS_KEY: &str = "s3.path-style-access";
pub(crate) const S3_REMOTE_SIGNING_ENABLED_KEY: &str = "s3.remote-signing-enabled";

const EXPIRATION_TIME_KEY: &str = "expiration-time";

const ADLS_SAS_TOKEN_PREFIX: &str = "adls.sas-token.";
const ADLS_SAS_TOKEN_EXPIRES_AT_MS_KEY: &str = "adls.sas-token-expires-at-ms";
const ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX: &str = "adls.sas-token-expires-at-ms.";

const GCS_OAUTH2_TOKEN_KEY: &str = "gcs.oauth2.token";
const GCS_OAUTH2_TOKEN_EXPIRES_AT_KEY: &str = "gcs.oauth2.token-expires-at";
const GCS_OAUTH2_TOKEN_EXPIRES_AT_MS_KEY: &str = "gcs.oauth2.token-expires-at-ms";

/// Returns whether an Iceberg REST config key may carry secret credential material or
/// rotating token metadata that must be excluded from `Debug` output and session fingerprints.
pub(crate) fn is_secret_config_key(key: &str) -> bool {
    let lower = key.trim().to_ascii_lowercase();
    matches!(
        lower.as_str(),
        S3_ACCESS_KEY_ID_KEY
            | S3_SECRET_ACCESS_KEY_KEY
            | S3_SESSION_TOKEN_KEY
            | S3_SESSION_TOKEN_EXPIRES_AT_MS_KEY
            | EXPIRATION_TIME_KEY
            | ADLS_SAS_TOKEN_EXPIRES_AT_MS_KEY
            | GCS_OAUTH2_TOKEN_KEY
            | GCS_OAUTH2_TOKEN_EXPIRES_AT_KEY
            | GCS_OAUTH2_TOKEN_EXPIRES_AT_MS_KEY
            | "token"
            | "credential"
    ) || lower.starts_with(crate::REST_CATALOG_PROP_HEADER_PREFIX)
        || lower.starts_with(ADLS_SAS_TOKEN_PREFIX)
        || lower.starts_with(ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX)
        || lower.starts_with("urn:ietf:params:oauth:token-type:")
        || lower.contains("secret")
        || lower.contains("token")
        || lower.contains("password")
        || lower.contains("credential")
        || lower.contains("api-key")
        || lower.contains("api_key")
        || lower.contains("private-key")
        || lower.contains("private_key")
        || lower.contains("connection-string")
        || lower.contains("connection_string")
}

/// Returns whether an Iceberg REST config key holds a URL whose userinfo, query, and
/// fragment should be sanitized in `Debug` output.
pub(crate) fn is_url_config_key(key: &str) -> bool {
    let lower = key.trim().to_ascii_lowercase();
    lower == "uri"
        || lower.ends_with("-uri")
        || lower.ends_with("_uri")
        || lower == "endpoint"
        || lower.ends_with(".endpoint")
        || lower.ends_with("-endpoint")
        || lower.ends_with("_endpoint")
}

/// Non-secret table overrides retained for refreshes that return only credential entries.
#[derive(Debug, Clone, Default)]
pub(crate) struct TableS3Defaults {
    pub(super) url: Option<String>,
    region: Option<String>,
    path_style_access: Option<bool>,
    remote_signing: Option<bool>,
}

impl TableS3Defaults {
    pub(crate) fn from_config(config: Option<&HashMap<String, String>>) -> Self {
        let Some(config) = config else {
            return Self::default();
        };
        Self {
            url: non_empty_trimmed(config, S3_ENDPOINT_KEY),
            region: non_empty_trimmed(config, S3_REGION_KEY),
            path_style_access: parse_bool(config, S3_PATH_STYLE_ACCESS_KEY),
            remote_signing: parse_bool(config, S3_REMOTE_SIGNING_ENABLED_KEY),
        }
    }
}

/// Use the same precedence as the other S3 settings, including an explicit table-level false.
pub(crate) fn remote_signing_enabled(
    credential_config: Option<&HashMap<String, String>>,
    table_config: Option<&HashMap<String, String>>,
    catalog_props: &HashMap<String, String>,
    s3_defaults: Option<&TableS3Defaults>,
) -> bool {
    resolve_s3_setting(
        credential_config,
        table_config,
        s3_defaults.and_then(|defaults| defaults.remote_signing),
        catalog_props,
        |cfg| parse_bool(cfg, S3_REMOTE_SIGNING_ENABLED_KEY),
    ) == Some(true)
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum IcebergCredentialPrefix {
    /// Scheme-only prefix such as `"s3"`, `"s3a"`, `"s3://"`, `"gs"`, `"abfss://"`.
    SchemeOnly(String),
    /// Strictly validated storage location prefix shared with `sail-common-datafusion`.
    Location {
        prefix: StorageLocationPrefix,
        https_route: Option<Box<StorageLocationPrefix>>,
    },
}

impl IcebergCredentialPrefix {
    fn scheme(&self) -> &str {
        match self {
            Self::SchemeOnly(scheme) => scheme.as_str(),
            Self::Location { prefix, .. } => prefix.scheme(),
        }
    }
}

fn is_supported_cloud_scheme(scheme: &str) -> bool {
    matches!(
        canonical_storage_scheme(scheme).as_ref(),
        "s3" | "abfs" | "wasb" | "gs"
    )
}

fn is_routable_cloud_location(prefix: &StorageLocationPrefix) -> bool {
    is_supported_cloud_scheme(prefix.scheme()) && prefix.host().is_some()
}

/// Returns whether a parsed location prefix is safe to install as a disjoint/unclamped route:
/// must use a supported cloud scheme with a host and must not be an empty-path bucket or
/// container root.
fn is_routable_disjoint_location(prefix: &StorageLocationPrefix) -> bool {
    is_routable_cloud_location(prefix) && !prefix.is_bucket_root()
}

/// Converts Azure/OneLake HTTPS path-style prefixes (such as OneLake Iceberg REST's
/// `https://onelake.dfs.fabric.microsoft.com/<workspace>/<item>/Tables/...`) into their
/// canonical `abfs://` or `wasb://` URL form so they match `abfss://` / `wasbs://` table
/// locations during vended credential selection.
fn normalize_https_azure_prefix(trimmed: &str) -> Option<(String, StorageLocationPrefix)> {
    let (scheme_raw, rest) = trimmed.split_once("://")?;
    if !scheme_raw.eq_ignore_ascii_case("https") {
        return None;
    }
    if rest.contains(['?', '#', '\\']) {
        return None;
    }
    let (host, path) = rest.split_once('/')?;
    if host.is_empty() || host.contains('@') {
        return None;
    }
    let host_lower = host.to_ascii_lowercase();
    let scheme =
        if is_onelake_storage_host(&host_lower) || host_lower.ends_with(".dfs.core.windows.net") {
            "abfs"
        } else if host_lower.ends_with(".blob.core.windows.net") {
            "wasb"
        } else {
            return None;
        };
    let (container, remainder) = match path.split_once('/') {
        Some((container, remainder)) => (container, remainder),
        None => (path, ""),
    };
    // Validate the workspace as a path segment before moving it to userinfo.
    // set_username escapes delimiters such as @ and : while preserving existing escapes.
    let route = StorageLocationPrefix::parse_credential_prefix(trimmed).ok()?;
    if container.is_empty() {
        return None;
    }
    let mut root = url::Url::parse(&format!("{scheme}://{host_lower}")).ok()?;
    root.set_username(container).ok()?;
    let normalized = if remainder.is_empty() {
        root.into()
    } else {
        format!("{root}/{remainder}")
    };
    Some((normalized, route))
}

/// OneLake credential prefixes can use either ABFS or HTTPS. Match them in ABFS
/// form, but keep the actual store URL and object path for routing and refresh.
struct CredentialTarget<'a> {
    location: &'a str,
    route: StorageLocationPrefix,
    normalized: Option<StorageLocationPrefix>,
}

impl<'a> CredentialTarget<'a> {
    fn parse(location: &'a str) -> Option<Self> {
        let location = location.trim();
        let route = StorageLocationPrefix::parse_credential_prefix(location).ok()?;
        let normalized =
            if route.scheme() == "https" && route.host().is_some_and(is_onelake_storage_host) {
                let (abfs, _) = normalize_https_azure_prefix(location)?;
                Some(StorageLocationPrefix::parse_credential_prefix(&abfs).ok()?)
            } else if is_routable_cloud_location(&route) {
                None
            } else {
                return None;
            };
        Some(Self {
            location,
            route,
            normalized,
        })
    }

    fn prefix(&self) -> &StorageLocationPrefix {
        self.normalized.as_ref().unwrap_or(&self.route)
    }

    fn rank(&self, prefix: &IcebergCredentialPrefix) -> Option<PrefixRank> {
        prefix_covers(prefix, self.prefix(), self.route.scheme())
    }
}

fn parse_iceberg_prefix(raw: &str) -> Option<(Cow<'_, str>, IcebergCredentialPrefix)> {
    if raw.bytes().any(|b| b.is_ascii_control()) {
        return None;
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some((scheme, rest)) = trimmed.split_once("://") {
        let scheme = scheme.trim();
        if rest.trim_end_matches('/').is_empty() {
            return is_valid_storage_scheme(scheme).then(|| {
                (
                    Cow::Borrowed(trimmed),
                    IcebergCredentialPrefix::SchemeOnly(
                        canonical_storage_scheme(scheme).into_owned(),
                    ),
                )
            });
        }
    } else {
        let without_colon = trimmed.trim_end_matches('/').trim_end_matches(':');
        if !without_colon.is_empty()
            && !without_colon.contains('/')
            && !without_colon.contains(':')
            && is_valid_storage_scheme(without_colon)
        {
            return Some((
                Cow::Borrowed(trimmed),
                IcebergCredentialPrefix::SchemeOnly(
                    canonical_storage_scheme(without_colon).into_owned(),
                ),
            ));
        }
    }
    let (location, prefix, https_route) =
        if let Some((normalized, route)) = normalize_https_azure_prefix(trimmed) {
            let prefix = StorageLocationPrefix::parse_credential_prefix(&normalized).ok()?;
            let location = if route.host().is_some_and(is_onelake_storage_host) {
                Cow::Borrowed(trimmed)
            } else {
                Cow::Owned(normalized)
            };
            (location, prefix, Some(Box::new(route)))
        } else {
            (
                Cow::Borrowed(trimmed),
                StorageLocationPrefix::parse_credential_prefix(trimmed).ok()?,
                None,
            )
        };
    Some((
        location,
        IcebergCredentialPrefix::Location {
            prefix,
            https_route,
        },
    ))
}

/// Returns the parent directory URL of `location`, preserving raw segment spelling for
/// Iceberg `Path::parse` while rejecting bucket roots and malformed paths.
pub(crate) fn parent_directory_location(location: &str) -> Option<String> {
    let parsed = StorageLocationPrefix::parse_credential_prefix(location).ok()?;
    let parent = parsed.parent_directory()?;
    if parent.is_bucket_root() {
        return None;
    }
    Some(format!(
        "{}://{}/{}",
        parent.scheme(),
        parent.authority(),
        parent.raw_segments().join("/")
    ))
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum EndpointRank {
    PairedHost,
    SameHost,
    Exact,
}

/// Specificity rank for a covering prefix match:
/// `(kind, raw_match_len, segment_len, endpoint, exact_raw)`.
///
/// Full URL prefixes (`kind = 1`) always outrank scheme-only prefixes (`kind = 0`).
/// Among full URL prefixes, a longer verbatim-matching raw path prefix outranks a
/// shorter one, longer decoded segment prefixes outrank shorter ancestors, and an exact
/// endpoint outranks a same-host scheme alias followed by a paired Fabric host. Exact
/// raw-segment matches outrank percent-decoded fallback matches.
type PrefixRank = (u8, usize, usize, EndpointRank, bool);

fn exact_raw_covers(prefix: &StorageLocationPrefix, target: &StorageLocationPrefix) -> bool {
    prefix.covers(target) && target.raw_segments().starts_with(prefix.raw_segments())
}

/// Compare full OneLake prefixes across Azure schemes and DFS/Blob hosts. Keep the
/// original target for routing and prefer an exact match over an equivalent alias.
fn location_covers_with_fabric_alias(
    prefix: &StorageLocationPrefix,
    target: &StorageLocationPrefix,
) -> bool {
    fn workspace_host(prefix: &StorageLocationPrefix) -> Option<&str> {
        let host = prefix.host()?;
        (matches!(prefix.scheme(), "abfs" | "wasb")
            && !prefix.username().is_empty()
            && prefix.authority().split_once('@')?.1 == host
            && is_onelake_storage_host(host))
        .then_some(host)
    }

    if prefix.covers(target) {
        return true;
    }
    let (Some(host), Some(target_host)) = (workspace_host(prefix), workspace_host(target)) else {
        return false;
    };
    target
        .decoded_segments()
        .starts_with(prefix.decoded_segments())
        && (host.eq_ignore_ascii_case(target_host)
            || onelake_paired_host(host)
                .is_some_and(|paired| paired.eq_ignore_ascii_case(target_host)))
        && percent_encoding::percent_decode_str(prefix.username())
            .eq(percent_encoding::percent_decode_str(target.username()))
}

/// Match normalized paths, but break ties using the original endpoint schemes.
fn prefix_covers(
    prefix: &IcebergCredentialPrefix,
    target: &StorageLocationPrefix,
    target_scheme: &str,
) -> Option<PrefixRank> {
    let (prefix, scheme) = match prefix {
        IcebergCredentialPrefix::SchemeOnly(scheme) if target.scheme() == scheme => {
            return Some((0, 0, scheme.len(), EndpointRank::Exact, false));
        }
        IcebergCredentialPrefix::SchemeOnly(_) => return None,
        IcebergCredentialPrefix::Location {
            prefix,
            https_route,
        } => {
            let scheme = https_route.as_deref().unwrap_or(prefix).scheme();
            (prefix, scheme)
        }
    };
    if !location_covers_with_fabric_alias(prefix, target) {
        return None;
    }
    let same_host = prefix
        .host()
        .zip(target.host())
        .is_some_and(|(a, b)| a.eq_ignore_ascii_case(b));
    let endpoint = if !same_host {
        EndpointRank::PairedHost
    } else if scheme == target_scheme {
        EndpointRank::Exact
    } else {
        EndpointRank::SameHost
    };
    let raw_match_len = prefix
        .raw_segments()
        .iter()
        .zip(target.raw_segments().iter())
        .take_while(|(p, t)| p == t)
        .count();
    let exact_raw = raw_match_len == prefix.raw_segments().len();
    Some((
        1,
        raw_match_len,
        prefix.decoded_segments().len(),
        endpoint,
        exact_raw,
    ))
}

fn is_strict_ancestor(prefix: &StorageLocationPrefix, target: &StorageLocationPrefix) -> bool {
    location_covers_with_fabric_alias(prefix, target)
        && prefix.decoded_segments().len() < target.decoded_segments().len()
}

/// Match the root's raw path spelling without changing the credential's
/// endpoint or moving an HTTPS workspace into the authority.
fn align_subprefix_location(
    root: &CredentialTarget<'_>,
    entry_prefix: &StorageLocationPrefix,
    location: &str,
) -> Option<String> {
    let root_prefix = root.prefix();
    let leading = root_prefix.raw_segments();
    let segments = entry_prefix.raw_segments();
    if segments.starts_with(leading) || !is_strict_ancestor(root_prefix, entry_prefix) {
        return None;
    }
    let base = location
        .trim_end_matches('/')
        .strip_suffix(&segments.join("/"))?;
    let trailing = segments.get(leading.len()..)?;
    Some(format!(
        "{base}{}/{}",
        leading.join("/"),
        trailing.join("/")
    ))
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum ExtractedCredential {
    None,
    Vended(TableStorageCredentials),
    RemoteSigning,
}

impl ExtractedCredential {
    fn is_usable(&self) -> bool {
        !matches!(self, Self::None)
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub(crate) enum RefreshedStorageCredential {
    Vended(TableStorageCredentials),
    NotFound,
    RemoteSigning,
}

fn non_empty_secret(config: &HashMap<String, String>, key: &str) -> Option<String> {
    config.get(key).filter(|v| !v.is_empty()).cloned()
}

fn non_empty_trimmed(config: &HashMap<String, String>, key: &str) -> Option<String> {
    config
        .get(key)
        .map(|v| v.trim())
        .filter(|v| !v.is_empty())
        .map(ToOwned::to_owned)
}

fn parse_bool(config: &HashMap<String, String>, key: &str) -> Option<bool> {
    let value = config.get(key)?.trim();
    if value.eq_ignore_ascii_case("true") {
        Some(true)
    } else if value.eq_ignore_ascii_case("false") {
        Some(false)
    } else {
        None
    }
}

fn parse_i64(config: &HashMap<String, String>, key: &str) -> Option<i64> {
    config.get(key)?.trim().parse::<i64>().ok()
}

/// Resolves an optional S3 setting with precedence:
/// `credential_config` -> `table_config` -> `s3_defaults` -> `catalog_props`.
///
/// Using cached `s3_defaults` ahead of `catalog_props` preserves table-level
/// endpoint/region/path-style overrides from initial `LoadTableResult.config` during
/// `loadCredentials` refresh (which has no top-level `config` map).
fn resolve_s3_setting<T>(
    credential_config: Option<&HashMap<String, String>>,
    table_config: Option<&HashMap<String, String>>,
    s3_default: Option<T>,
    catalog_props: &HashMap<String, String>,
    extract: impl Fn(&HashMap<String, String>) -> Option<T>,
) -> Option<T> {
    credential_config
        .and_then(&extract)
        .or_else(|| table_config.and_then(&extract))
        .or(s3_default)
        .or_else(|| extract(catalog_props))
}

fn extract_s3_credential(
    secret_config: &HashMap<String, String>,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    credential_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&TableS3Defaults>,
) -> CatalogResult<ExtractedCredential> {
    // Remote signing is a separate delegation mechanism (e.g. Lakekeeper) and must not be
    // treated as vended credentials; mark it explicitly so it outranks broader prefixes and
    // suppresses legacy `table_config` fallback.
    if remote_signing_enabled(credential_config, table_config, catalog_props, s3_defaults) {
        return Ok(ExtractedCredential::RemoteSigning);
    }

    // Never emit `StorageCredential::S3Environment` for Iceberg REST; require both keys
    // strictly from the active credential layer so stale session tokens, expirations, or
    // static catalog properties are never mixed across layers.
    let Some(access_key_id) = non_empty_secret(secret_config, S3_ACCESS_KEY_ID_KEY) else {
        return Ok(ExtractedCredential::None);
    };
    let Some(secret_access_key) = non_empty_secret(secret_config, S3_SECRET_ACCESS_KEY_KEY) else {
        return Ok(ExtractedCredential::None);
    };
    let session_token = non_empty_secret(secret_config, S3_SESSION_TOKEN_KEY);
    let expires_at_ms = parse_i64(secret_config, S3_SESSION_TOKEN_EXPIRES_AT_MS_KEY)
        .or_else(|| parse_i64(secret_config, EXPIRATION_TIME_KEY));

    let endpoint_url = resolve_s3_setting(
        credential_config,
        table_config,
        s3_defaults.and_then(|d| d.url.clone()),
        catalog_props,
        |cfg| non_empty_trimmed(cfg, S3_ENDPOINT_KEY),
    );
    if let Some(ref url) = endpoint_url
        && S3Endpoint::validate_url(url).is_err()
    {
        return Err(CatalogError::NotSupported(
            "Iceberg REST catalog issued a storage credential with an invalid s3.endpoint URL"
                .to_string(),
        ));
    }

    let region = resolve_s3_setting(
        credential_config,
        table_config,
        s3_defaults.and_then(|d| d.region.clone()),
        catalog_props,
        |cfg| non_empty_trimmed(cfg, S3_REGION_KEY),
    );

    let path_style_access = resolve_s3_setting(
        credential_config,
        table_config,
        s3_defaults.and_then(|d| d.path_style_access),
        catalog_props,
        |cfg| parse_bool(cfg, S3_PATH_STYLE_ACCESS_KEY),
    );

    let endpoint = if endpoint_url.is_some() || region.is_some() || path_style_access.is_some() {
        Some(S3Endpoint {
            url: endpoint_url,
            region,
            path_style_access,
        })
    } else {
        None
    };

    Ok(ExtractedCredential::Vended(TableStorageCredentials {
        credential: StorageCredential::S3 {
            access_key_id,
            secret_access_key,
            session_token,
            endpoint,
        },
        expires_at_ms,
        access: StorageAccess::ReadWrite,
    }))
}

fn extract_adls_credential(
    secret_config: &HashMap<String, String>,
    host: Option<&str>,
) -> Option<TableStorageCredentials> {
    let mut sas_entries = Vec::new();
    for (key, value) in secret_config {
        if let Some(suffix) = key.strip_prefix(ADLS_SAS_TOKEN_PREFIX)
            && !suffix.is_empty()
            && !value.is_empty()
        {
            sas_entries.push((suffix, value.as_str()));
        }
    }
    if sas_entries.is_empty() {
        return None;
    }

    let host = host?;
    let host_lower = host.to_ascii_lowercase();
    let alt_fabric_host = onelake_paired_host(&host_lower);
    let short_account = host.split('.').next().unwrap_or(host);
    let (suffix, token) = sas_entries
        .iter()
        .find(|(suffix, _)| suffix.eq_ignore_ascii_case(host))
        .or_else(|| {
            alt_fabric_host.as_deref().and_then(|alt| {
                sas_entries
                    .iter()
                    .find(|(suffix, _)| suffix.eq_ignore_ascii_case(alt))
            })
        })
        .or_else(|| {
            sas_entries
                .iter()
                .find(|(suffix, _)| suffix.eq_ignore_ascii_case(short_account))
        })
        .copied()?;

    let expires_key = format!("{ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX}{suffix}");
    let expires_at_ms = parse_i64(secret_config, &expires_key)
        .or_else(|| {
            secret_config.iter().find_map(|(k, v)| {
                k.strip_prefix(ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX)
                    .filter(|s| s.eq_ignore_ascii_case(suffix))
                    .and_then(|_| v.trim().parse::<i64>().ok())
            })
        })
        .or_else(|| parse_i64(secret_config, ADLS_SAS_TOKEN_EXPIRES_AT_MS_KEY))
        .or_else(|| parse_i64(secret_config, EXPIRATION_TIME_KEY));

    Some(TableStorageCredentials {
        credential: StorageCredential::AzureSas {
            token: token.to_string(),
        },
        expires_at_ms,
        access: StorageAccess::ReadWrite,
    })
}

fn extract_gcs_credential(
    secret_config: &HashMap<String, String>,
) -> Option<TableStorageCredentials> {
    let token = non_empty_secret(secret_config, GCS_OAUTH2_TOKEN_KEY)?;
    let expires_at_ms = parse_i64(secret_config, GCS_OAUTH2_TOKEN_EXPIRES_AT_KEY)
        .or_else(|| parse_i64(secret_config, GCS_OAUTH2_TOKEN_EXPIRES_AT_MS_KEY))
        .or_else(|| parse_i64(secret_config, EXPIRATION_TIME_KEY));
    Some(TableStorageCredentials {
        credential: StorageCredential::GcsOauth { token },
        expires_at_ms,
        access: StorageAccess::ReadWrite,
    })
}

fn extract_credential(
    scheme: &str,
    host: Option<&str>,
    secret_config: &HashMap<String, String>,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    credential_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&TableS3Defaults>,
) -> CatalogResult<ExtractedCredential> {
    match canonical_storage_scheme(scheme).as_ref() {
        "s3" => extract_s3_credential(
            secret_config,
            catalog_props,
            table_config,
            credential_config,
            s3_defaults,
        ),
        "abfs" | "wasb" => Ok(extract_adls_credential(secret_config, host)
            .map_or(ExtractedCredential::None, ExtractedCredential::Vended)),
        "gs" => Ok(extract_gcs_credential(secret_config)
            .map_or(ExtractedCredential::None, ExtractedCredential::Vended)),
        _ => Ok(ExtractedCredential::None),
    }
}

struct ParsedStorageCredential<'a> {
    raw_prefix: Cow<'a, str>,
    prefix: IcebergCredentialPrefix,
    config: &'a HashMap<String, String>,
    /// Pre-extracted credential for entries whose extraction does not depend on the target
    /// host (`Location` entries and non-Azure `SchemeOnly` entries). `None` only for Azure
    /// `SchemeOnly` entries, which resolve `adls.sas-token.<host>` per target.
    pre_extracted: Option<ExtractedCredential>,
}

impl ParsedStorageCredential<'_> {
    fn credential_for_target(
        &self,
        target: &StorageLocationPrefix,
        catalog_props: &HashMap<String, String>,
        table_config: Option<&HashMap<String, String>>,
        s3_defaults: Option<&TableS3Defaults>,
    ) -> CatalogResult<ExtractedCredential> {
        if let Some(ref extracted) = self.pre_extracted {
            return Ok(extracted.clone());
        }
        extract_credential(
            self.prefix.scheme(),
            target.host(),
            self.config,
            catalog_props,
            table_config,
            Some(self.config),
            s3_defaults,
        )
    }
}

/// Parses all `storage-credentials` entries once, validating prefixes and pre-extracting
/// credentials for relevant entries so downstream root selection and route deduplication
/// never re-parse or re-extract entries.
fn parse_storage_credentials<'a>(
    entries: &'a [crate::r#gen::StorageCredential],
    table_roots: &[&CredentialTarget<'_>],
    include_disjoint: bool,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&TableS3Defaults>,
) -> CatalogResult<Vec<ParsedStorageCredential<'a>>> {
    let mut parsed = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some((raw_prefix, prefix)) = parse_iceberg_prefix(&entry.prefix) else {
            continue;
        };
        if !is_supported_cloud_scheme(prefix.scheme()) {
            continue;
        }
        let covers_any_root = table_roots.iter().any(|root| root.rank(&prefix).is_some());
        let pre_extracted = match &prefix {
            IcebergCredentialPrefix::Location { prefix: loc, .. } => {
                if !is_routable_cloud_location(loc) {
                    continue;
                }
                if !covers_any_root && (!include_disjoint || loc.is_bucket_root()) {
                    continue;
                }
                let extracted = extract_credential(
                    loc.scheme(),
                    loc.host(),
                    &entry.config,
                    catalog_props,
                    table_config,
                    Some(&entry.config),
                    s3_defaults,
                )?;
                if !extracted.is_usable() {
                    continue;
                }
                Some(extracted)
            }
            IcebergCredentialPrefix::SchemeOnly(scheme) => {
                if !covers_any_root {
                    continue;
                }
                if matches!(scheme.as_str(), "abfs" | "wasb") {
                    None
                } else {
                    let extracted = extract_credential(
                        scheme,
                        None,
                        &entry.config,
                        catalog_props,
                        table_config,
                        Some(&entry.config),
                        s3_defaults,
                    )?;
                    if !extracted.is_usable() {
                        continue;
                    }
                    Some(extracted)
                }
            }
        };
        parsed.push(ParsedStorageCredential {
            raw_prefix,
            prefix,
            config: &entry.config,
            pre_extracted,
        });
    }
    Ok(parsed)
}

/// A manifest may use an endpoint absent from the table configuration. If several
/// grants cover a OneLake root, select the best grant for each explicit endpoint
/// there. Never install an ancestor grant at its broader warehouse scope.
fn clamped_onelake_aliases(
    root: &CredentialTarget<'_>,
    entries: &[ParsedStorageCredential<'_>],
) -> Vec<String> {
    if !root.prefix().host().is_some_and(is_onelake_storage_host) {
        return Vec::new();
    }
    // Endpoint precedence only breaks ties after path specificity. A more
    // specific data or metadata grant already shadows a broader table grant.
    let ranked = entries.iter().filter_map(|entry| {
        let (kind, raw, depth, _, _) = root.rank(&entry.prefix)?;
        Some(((kind, raw, depth), entry))
    });
    let Some(best) = ranked.clone().map(|(rank, _)| rank).max() else {
        return Vec::new();
    };
    let covering = ranked.filter_map(|(rank, entry)| (rank == best).then_some(entry));
    if covering.clone().nth(1).is_none() {
        return Vec::new();
    }
    covering
        .filter_map(|entry| {
            let IcebergCredentialPrefix::Location { prefix, .. } = &entry.prefix else {
                return None;
            };
            // Remove only the object key. HTTPS includes the workspace in the URL path.
            let mut base = entry.raw_prefix.trim_end_matches('/');
            for _ in prefix.raw_segments() {
                base = base.rsplit_once('/')?.0;
            }
            Some(format!("{base}/{}", root.prefix().raw_segments().join("/")))
        })
        .collect()
}

fn select_best_covering(
    target: &CredentialTarget<'_>,
    parsed: &[ParsedStorageCredential<'_>],
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&TableS3Defaults>,
) -> CatalogResult<Option<(PrefixRank, ExtractedCredential)>> {
    let mut best: Option<(PrefixRank, ExtractedCredential)> = None;
    for entry in parsed {
        let Some(rank) = target.rank(&entry.prefix) else {
            continue;
        };
        let extracted = entry.credential_for_target(
            target.prefix(),
            catalog_props,
            table_config,
            s3_defaults,
        )?;
        if !extracted.is_usable() {
            continue;
        }
        if best
            .as_ref()
            .is_none_or(|(best_rank, _)| rank >= *best_rank)
        {
            best = Some((rank, extracted));
        }
    }
    Ok(best)
}

fn extract_legacy_table_config_credential(
    target_prefix: &StorageLocationPrefix,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&TableS3Defaults>,
) -> CatalogResult<ExtractedCredential> {
    let Some(table_cfg) = table_config else {
        return Ok(ExtractedCredential::None);
    };
    extract_credential(
        target_prefix.scheme(),
        target_prefix.host(),
        table_cfg,
        catalog_props,
        Some(table_cfg),
        None,
        s3_defaults,
    )
}

fn upsert_additional_route(
    routes: &mut Vec<(
        StorageLocationPrefix,
        PrefixRank,
        String,
        ExtractedCredential,
    )>,
    dedup_key: StorageLocationPrefix,
    rank: PrefixRank,
    location: String,
    extracted: ExtractedCredential,
) {
    if let Some((_, existing_rank, existing_location, existing_extracted)) =
        routes.iter_mut().find(|(key, _, _, _)| key == &dedup_key)
    {
        if rank >= *existing_rank {
            *existing_rank = rank;
            *existing_location = location;
            *existing_extracted = extracted;
        }
    } else {
        routes.push((dedup_key, rank, location, extracted));
    }
}

/// Extracts scoped vended storage credentials from an Iceberg REST `LoadTableResult`,
/// including clamped routes for explicit table-owned locations outside `table_location`
/// (such as `write.data.path`, `write.folder-storage.path`, `write.metadata.path`, and
/// an out-of-root `metadata-location` parent directory).
///
/// Follows Iceberg REST specification precedence:
/// 1. Parse all `storage-credentials` entries once via strict [`StorageLocationPrefix`],
///    extracting secrets strictly from `entry.config` while inheriting non-secret S3
///    transport settings from `catalog_props -> table_config -> entry.config`.
/// 2. Select the best covering entry uniformly for `table_location` and validated
///    additional table-owned locations, clamping ancestor/scheme-only prefixes strictly to
///    those table locations so broad bucket/warehouse prefixes cannot hijack sibling tables.
/// 3. Preserve sub-prefixes (aligning leading raw spelling when percent-encoding differs
///    for `Path::parse`) and unrelated non-bucket-root disjoint cloud prefixes as separate
///    routes, deduplicating by canonical `(scheme, authority, decoded_segments)`.
/// 4. Treat `s3.remote-signing-enabled = true` on a winning prefix as an authoritative
///    non-vended decision that outranks broader prefixes and suppresses legacy `table_config` fallback.
/// 5. Fall back to legacy `table_config` only when `storage-credentials` yields neither usable
///    vended credentials nor an authoritative remote-signing decision, never synthesizing vended
///    credentials from static `catalog_props`.
pub(crate) fn extract_table_storage_credentials_with_locations(
    table_location: &str,
    additional_table_locations: &[String],
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    storage_credentials: Option<&[crate::r#gen::StorageCredential]>,
) -> CatalogResult<Vec<ScopedTableStorageCredentials>> {
    let Some(table) = CredentialTarget::parse(table_location) else {
        return Ok(Vec::new());
    };
    let table_prefix = table.prefix();
    let parsed_additional_locations: Vec<_> = additional_table_locations
        .iter()
        .filter_map(|extra| CredentialTarget::parse(extra))
        .filter(|extra| is_routable_disjoint_location(extra.prefix()))
        .collect();
    let out_of_root_extras: Vec<_> = parsed_additional_locations
        .iter()
        .filter(|extra| !table.route.covers(&extra.route))
        .collect();

    let mut table_roots = vec![&table];
    table_roots.extend(&parsed_additional_locations);

    let mut best_table_match: Option<(PrefixRank, ExtractedCredential)> = None;
    let mut additional: Vec<(
        StorageLocationPrefix,
        PrefixRank,
        String,
        ExtractedCredential,
    )> = Vec::new();

    if let Some(entries) = storage_credentials {
        let parsed = parse_storage_credentials(
            entries,
            &table_roots,
            true,
            catalog_props,
            table_config,
            None,
        )?;

        best_table_match =
            select_best_covering(&table, &parsed, catalog_props, table_config, None)?;

        // Collect remaining non-ancestor routes (sub-prefixes and unrelated disjoint cloud
        // prefixes), enforcing `!is_bucket_root()`, aligning percent-mismatched sub-prefixes
        // to the table root's raw spelling, and deduplicating by canonical
        // `(scheme, authority, decoded_segments)`.
        for entry in &parsed {
            let IcebergCredentialPrefix::Location {
                prefix: entry_loc,
                https_route,
            } = &entry.prefix
            else {
                continue;
            };
            let Some(extracted) = entry.pre_extracted.clone() else {
                continue;
            };

            let route = https_route
                .as_deref()
                .filter(|route| route.host().is_some_and(is_onelake_storage_host))
                .unwrap_or(entry_loc);
            if entry_loc.is_bucket_root()
                || location_covers_with_fabric_alias(entry_loc, table_prefix)
            {
                continue;
            }
            // Broad ancestors covering out-of-root table locations (e.g. a shared warehouse
            // prefix covering `write.data.path` and sibling tables) must not be installed
            // verbatim; clamp them strictly to the validated `additional_table_locations` below.
            let covers_extra_outside_table_roots =
                !location_covers_with_fabric_alias(table_prefix, entry_loc)
                    && !out_of_root_extras
                        .iter()
                        .any(|extra| is_strict_ancestor(extra.prefix(), entry_loc))
                    && out_of_root_extras.iter().any(|extra| {
                        route.covers(&extra.route) || is_strict_ancestor(entry_loc, extra.prefix())
                    });
            if covers_extra_outside_table_roots {
                continue;
            }
            let exact_extra_matches = out_of_root_extras
                .iter()
                .any(|extra| extra.prefix().covers(entry_loc) || entry_loc.covers(extra.prefix()));
            let align = |root: &CredentialTarget<'_>| {
                align_subprefix_location(root, entry_loc, &entry.raw_prefix)
            };
            let aligned = if exact_extra_matches {
                out_of_root_extras
                    .iter()
                    .filter(|extra| extra.prefix().covers(entry_loc))
                    .copied()
                    .find_map(align)
            } else {
                align(&table).or_else(|| out_of_root_extras.iter().copied().find_map(align))
            };

            let (route_location, dedup_key, rank) = if let Some(aligned_location) = aligned {
                let Some(target) = CredentialTarget::parse(&aligned_location) else {
                    continue;
                };
                let aligned_prefix = target.prefix();
                let Some(entry_rank) = target.rank(&entry.prefix) else {
                    continue;
                };
                let superseded = parsed.iter().any(|other| {
                    target
                        .rank(&other.prefix)
                        .is_some_and(|other_rank| other_rank > entry_rank)
                        && other
                            .credential_for_target(
                                aligned_prefix,
                                catalog_props,
                                table_config,
                                None,
                            )
                            .is_ok_and(|c| c.is_usable())
                });
                if superseded {
                    continue;
                }
                let route = target.route;
                (aligned_location, route, entry_rank)
            } else {
                let Some(entry_rank) = prefix_covers(&entry.prefix, entry_loc, route.scheme())
                else {
                    continue;
                };
                (entry.raw_prefix.to_string(), route.clone(), entry_rank)
            };

            upsert_additional_route(&mut additional, dedup_key, rank, route_location, extracted);
        }

        // Bind clamped routes for explicit table-owned locations outside `table_location`
        // (e.g. `write.data.path` / `write.metadata.path`) when a covering entry exists
        // and no exact-authority, exact-raw route already covers them.
        let aliases: Vec<_> = table_roots
            .iter()
            .flat_map(|root| clamped_onelake_aliases(root, &parsed))
            .collect();
        let alias_targets: Vec<_> = aliases
            .iter()
            .filter_map(|url| CredentialTarget::parse(url))
            .collect();
        for extra in parsed_additional_locations.iter().chain(&alias_targets) {
            if best_table_match.is_some() && exact_raw_covers(&table.route, &extra.route) {
                continue;
            }
            if additional
                .iter()
                .any(|(prefix, _, _, _)| exact_raw_covers(prefix, &extra.route))
            {
                continue;
            }
            if let Some((rank, extracted)) =
                select_best_covering(extra, &parsed, catalog_props, table_config, None)?
            {
                upsert_additional_route(
                    &mut additional,
                    extra.route.clone(),
                    rank,
                    extra.location.to_string(),
                    extracted,
                );
            }
        }
    }

    let has_remote_signing = matches!(
        best_table_match,
        Some((_, ExtractedCredential::RemoteSigning))
    ) || additional
        .iter()
        .any(|(_, _, _, extracted)| matches!(extracted, ExtractedCredential::RemoteSigning));

    let mut result = Vec::with_capacity(
        additional
            .len()
            .saturating_add(usize::from(best_table_match.is_some())),
    );
    let mut vended_prefixes: Vec<StorageLocationPrefix> = Vec::new();
    let mut remote_signing_routes: Vec<(StorageLocationPrefix, String)> = Vec::new();

    if let Some((_, extracted)) = best_table_match {
        match extracted {
            ExtractedCredential::Vended(credentials) => {
                vended_prefixes.push(table.route.clone());
                result.push(ScopedTableStorageCredentials::vended(
                    table.location,
                    credentials,
                ));
            }
            ExtractedCredential::RemoteSigning => {
                remote_signing_routes.push((table.route.clone(), table.location.to_string()));
            }
            ExtractedCredential::None => {}
        }
    }
    for (prefix, _, location, extracted) in additional {
        match extracted {
            ExtractedCredential::Vended(credentials) => {
                vended_prefixes.push(prefix);
                result.push(ScopedTableStorageCredentials::vended(location, credentials));
            }
            ExtractedCredential::RemoteSigning => {
                remote_signing_routes.push((prefix, location));
            }
            ExtractedCredential::None => {}
        }
    }

    // Emit authoritative default-store shadow routes for any `s3.remote-signing-enabled = true`
    // prefix covered by an emitted vended ancestor prefix so `PrefixRoutingObjectStore` does not
    // sign requests under the sub-prefix with the broader ancestor's vended credentials.
    for (prefix, location) in remote_signing_routes {
        if vended_prefixes.iter().any(|vended| vended.covers(&prefix)) {
            result.push(ScopedTableStorageCredentials::default_store(location));
        }
    }

    if !result.is_empty() || has_remote_signing {
        return Ok(result);
    }

    // Legacy `LoadTableResult.config` fallback when `storage-credentials` yields neither usable
    // vended credentials nor an authoritative remote-signing decision. Never synthesize vended
    // credentials from static `catalog_props` alone.
    if let ExtractedCredential::Vended(credentials) =
        extract_legacy_table_config_credential(table_prefix, catalog_props, table_config, None)?
    {
        result.push(ScopedTableStorageCredentials::vended(
            table.location,
            credentials,
        ));
        let mut legacy_extra_prefixes: Vec<StorageLocationPrefix> = Vec::new();
        for extra in &parsed_additional_locations {
            if exact_raw_covers(&table.route, &extra.route)
                || legacy_extra_prefixes
                    .iter()
                    .any(|prefix| exact_raw_covers(prefix, &extra.route))
            {
                continue;
            }
            if let ExtractedCredential::Vended(extra_creds) =
                extract_legacy_table_config_credential(
                    extra.prefix(),
                    catalog_props,
                    table_config,
                    None,
                )?
            {
                legacy_extra_prefixes.push(extra.route.clone());
                result.push(ScopedTableStorageCredentials::vended(
                    extra.location,
                    extra_creds,
                ));
            }
        }
    }
    Ok(result)
}

/// Returns whether the process environment already specifies an explicit S3 endpoint
/// (`AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL`, or `AWS_ENDPOINT`).
pub(crate) fn ambient_s3_endpoint_configured() -> bool {
    ["AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL", "AWS_ENDPOINT"]
        .iter()
        .any(|key| std::env::var(key).is_ok_and(|value| !value.trim().is_empty()))
}

/// Extracts non-secret `StorageCredential::S3Environment` endpoint routes from
/// `LoadTableResult.config` (and catalog defaults) when no vended credentials are used.
///
/// Never reads secret keys (`s3.access-key-id`, `s3.secret-access-key`, `s3.session-token`,
/// or `storage-credentials`), ignores invalid `s3.endpoint` URLs, and respects
/// `s3.remote-signing-enabled = true`.
pub(crate) fn extract_table_s3_environment_routes(
    table_location: &str,
    additional_table_locations: &[String],
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
) -> Vec<ScopedTableStorageCredentials> {
    if remote_signing_enabled(None, table_config, catalog_props, None) {
        return Vec::new();
    }
    let Some(url) = resolve_s3_setting(None, table_config, None, catalog_props, |cfg| {
        non_empty_trimmed(cfg, S3_ENDPOINT_KEY)
    }) else {
        return Vec::new();
    };
    if S3Endpoint::validate_url(&url).is_err() {
        return Vec::new();
    }

    let trimmed_table_location = table_location.trim();
    let Ok(table_prefix) = StorageLocationPrefix::parse_credential_prefix(trimmed_table_location)
    else {
        return Vec::new();
    };
    if !is_routable_cloud_location(&table_prefix)
        || canonical_storage_scheme(table_prefix.scheme()) != "s3"
    {
        return Vec::new();
    }

    let region = resolve_s3_setting(None, table_config, None, catalog_props, |cfg| {
        non_empty_trimmed(cfg, S3_REGION_KEY)
    });
    let path_style_access = resolve_s3_setting(None, table_config, None, catalog_props, |cfg| {
        parse_bool(cfg, S3_PATH_STYLE_ACCESS_KEY)
    });
    let credentials = TableStorageCredentials {
        credential: StorageCredential::S3Environment {
            endpoint: S3EnvironmentEndpoint {
                url,
                region,
                path_style_access,
            },
        },
        expires_at_ms: None,
        access: StorageAccess::ReadWrite,
    };

    let mut result = vec![ScopedTableStorageCredentials::vended(
        trimmed_table_location,
        credentials.clone(),
    )];
    let mut extra_prefixes: Vec<StorageLocationPrefix> = Vec::new();
    for extra in additional_table_locations {
        let trimmed_extra = extra.trim();
        let Ok(extra_prefix) = StorageLocationPrefix::parse_credential_prefix(trimmed_extra) else {
            continue;
        };
        if !is_routable_disjoint_location(&extra_prefix)
            || canonical_storage_scheme(extra_prefix.scheme()) != "s3"
        {
            continue;
        }
        if exact_raw_covers(&table_prefix, &extra_prefix)
            || extra_prefixes
                .iter()
                .any(|prefix| exact_raw_covers(prefix, &extra_prefix))
        {
            continue;
        }
        extra_prefixes.push(extra_prefix);
        result.push(ScopedTableStorageCredentials::vended(
            trimmed_extra,
            credentials.clone(),
        ));
    }
    result
}

/// Selects the best refreshed credential covering `target_location` from either
/// `LoadCredentialsResponse` (`table_config == None`) or a fallback `LoadTableResult`.
///
/// Inherits non-secret S3 endpoint settings from cached `s3_defaults` when the refresh
/// response omits `s3.endpoint`, `client.region`, or `s3.path-style-access`.
pub(crate) fn select_refreshed_storage_credential(
    target_location: &str,
    catalog_props: &HashMap<String, String>,
    s3_defaults: Option<&TableS3Defaults>,
    storage_credentials: &[crate::r#gen::StorageCredential],
    table_config: Option<&HashMap<String, String>>,
) -> CatalogResult<RefreshedStorageCredential> {
    let Some(target) = CredentialTarget::parse(target_location) else {
        return Ok(RefreshedStorageCredential::NotFound);
    };
    let target_prefix = target.prefix();

    let parsed = parse_storage_credentials(
        storage_credentials,
        &[&target],
        false,
        catalog_props,
        table_config,
        s3_defaults,
    )?;

    if let Some((_, extracted)) =
        select_best_covering(&target, &parsed, catalog_props, table_config, s3_defaults)?
    {
        match extracted {
            ExtractedCredential::Vended(credentials) => {
                return Ok(RefreshedStorageCredential::Vended(credentials));
            }
            ExtractedCredential::RemoteSigning => {
                return Ok(RefreshedStorageCredential::RemoteSigning);
            }
            ExtractedCredential::None => {}
        }
    }

    match extract_legacy_table_config_credential(
        target_prefix,
        catalog_props,
        table_config,
        s3_defaults,
    )? {
        ExtractedCredential::Vended(credentials) => {
            Ok(RefreshedStorageCredential::Vended(credentials))
        }
        ExtractedCredential::RemoteSigning => Ok(RefreshedStorageCredential::RemoteSigning),
        ExtractedCredential::None => Ok(RefreshedStorageCredential::NotFound),
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use sail_common_datafusion::catalog::ScopedStorageCredentials;

    use super::*;

    fn vended_expires_at_ms(creds: &[ScopedTableStorageCredentials]) -> Option<i64> {
        assert_eq!(creds.len(), 1);
        match &creds[0].credentials {
            ScopedStorageCredentials::Vended(table_creds) => table_creds.expires_at_ms,
            ScopedStorageCredentials::DefaultStore => None,
        }
    }

    #[test]
    fn expiration_time_key_is_treated_as_secret_metadata() {
        assert!(is_secret_config_key("expiration-time"));
        assert!(is_secret_config_key("EXPIRATION-TIME"));
        assert!(is_secret_config_key("adls.sas-token-expires-at-ms"));
        assert!(is_secret_config_key("gcs.oauth2.token-expires-at-ms"));
    }

    #[test]
    fn s3_credential_falls_back_to_expiration_time() {
        let catalog_props = HashMap::new();
        let entry = crate::r#gen::StorageCredential {
            prefix: "s3://bucket/warehouse/db/tbl".to_string(),
            config: HashMap::from([
                ("s3.access-key-id".to_string(), "ASIA-KEY".to_string()),
                ("s3.secret-access-key".to_string(), "SECRET".to_string()),
                ("s3.session-token".to_string(), "TOKEN".to_string()),
                ("expiration-time".to_string(), "1800000000000".to_string()),
            ]),
        };

        let creds = extract_table_storage_credentials_with_locations(
            "s3://bucket/warehouse/db/tbl",
            &[],
            &catalog_props,
            None,
            Some(&[entry]),
        )
        .unwrap();
        assert_eq!(vended_expires_at_ms(&creds), Some(1_800_000_000_000));

        // Provider-specific key takes precedence over generic `expiration-time`.
        let entry_with_both = crate::r#gen::StorageCredential {
            prefix: "s3://bucket/warehouse/db/tbl".to_string(),
            config: HashMap::from([
                ("s3.access-key-id".to_string(), "ASIA-KEY".to_string()),
                ("s3.secret-access-key".to_string(), "SECRET".to_string()),
                ("s3.session-token".to_string(), "TOKEN".to_string()),
                (
                    "s3.session-token-expires-at-ms".to_string(),
                    "1900000000000".to_string(),
                ),
                ("expiration-time".to_string(), "1800000000000".to_string()),
            ]),
        };
        let creds = extract_table_storage_credentials_with_locations(
            "s3://bucket/warehouse/db/tbl",
            &[],
            &catalog_props,
            None,
            Some(&[entry_with_both]),
        )
        .unwrap();
        assert_eq!(vended_expires_at_ms(&creds), Some(1_900_000_000_000));
    }

    #[test]
    fn adls_and_gcs_credentials_fall_back_to_expiration_variants() {
        let catalog_props = HashMap::new();
        let adls_unsuffixed = crate::r#gen::StorageCredential {
            prefix: "abfss://container@acct.dfs.core.windows.net/tbl".to_string(),
            config: HashMap::from([
                (
                    "adls.sas-token.acct.dfs.core.windows.net".to_string(),
                    "sv=1".to_string(),
                ),
                (
                    "adls.sas-token-expires-at-ms".to_string(),
                    "1810000000000".to_string(),
                ),
                ("expiration-time".to_string(), "1800000000000".to_string()),
            ]),
        };
        let creds = extract_table_storage_credentials_with_locations(
            "abfss://container@acct.dfs.core.windows.net/tbl",
            &[],
            &catalog_props,
            None,
            Some(&[adls_unsuffixed]),
        )
        .unwrap();
        assert_eq!(vended_expires_at_ms(&creds), Some(1_810_000_000_000));

        let adls_generic = crate::r#gen::StorageCredential {
            prefix: "abfss://container@acct.dfs.core.windows.net/tbl".to_string(),
            config: HashMap::from([
                (
                    "adls.sas-token.acct.dfs.core.windows.net".to_string(),
                    "sv=1".to_string(),
                ),
                ("expiration-time".to_string(), "1820000000000".to_string()),
            ]),
        };
        let creds = extract_table_storage_credentials_with_locations(
            "abfss://container@acct.dfs.core.windows.net/tbl",
            &[],
            &catalog_props,
            None,
            Some(&[adls_generic]),
        )
        .unwrap();
        assert_eq!(vended_expires_at_ms(&creds), Some(1_820_000_000_000));

        let gcs_ms = crate::r#gen::StorageCredential {
            prefix: "gs://bucket/tbl".to_string(),
            config: HashMap::from([
                ("gcs.oauth2.token".to_string(), "ya29.tok".to_string()),
                (
                    "gcs.oauth2.token-expires-at-ms".to_string(),
                    "1830000000000".to_string(),
                ),
                ("expiration-time".to_string(), "1800000000000".to_string()),
            ]),
        };
        let creds = extract_table_storage_credentials_with_locations(
            "gs://bucket/tbl",
            &[],
            &catalog_props,
            None,
            Some(&[gcs_ms]),
        )
        .unwrap();
        assert_eq!(vended_expires_at_ms(&creds), Some(1_830_000_000_000));

        let gcs_generic = crate::r#gen::StorageCredential {
            prefix: "gs://bucket/tbl".to_string(),
            config: HashMap::from([
                ("gcs.oauth2.token".to_string(), "ya29.tok".to_string()),
                ("expiration-time".to_string(), "1840000000000".to_string()),
            ]),
        };
        let creds = extract_table_storage_credentials_with_locations(
            "gs://bucket/tbl",
            &[],
            &catalog_props,
            None,
            Some(&[gcs_generic]),
        )
        .unwrap();
        assert_eq!(vended_expires_at_ms(&creds), Some(1_840_000_000_000));
    }

    #[test]
    fn test_onelake_https_vended_sas_prefix_matches_abfss_table_location() {
        let catalog_props = HashMap::new();
        let entry = crate::r#gen::StorageCredential {
            prefix: "https://onelake.dfs.fabric.microsoft.com/ws-1/lh-1/Tables/dbo/orders"
                .to_string(),
            config: HashMap::from([
                (
                    "adls.sas-token.onelake.dfs.fabric.microsoft.com".to_string(),
                    "?skoid=abc&sv=2023-01-03&sig=xyz".to_string(),
                ),
                ("expiration-time".to_string(), "1850000000000".to_string()),
            ]),
        };
        let creds = extract_table_storage_credentials_with_locations(
            "abfss://ws-1@onelake.dfs.fabric.microsoft.com/lh-1/Tables/dbo/orders",
            &[],
            &catalog_props,
            None,
            Some(&[entry]),
        )
        .unwrap();
        assert_eq!(creds.len(), 1);
        assert_eq!(
            creds[0].location,
            "abfss://ws-1@onelake.dfs.fabric.microsoft.com/lh-1/Tables/dbo/orders"
        );
        let ScopedStorageCredentials::Vended(table_creds) = &creds[0].credentials else {
            unreachable!("expected vended Azure SAS credentials");
        };
        assert_eq!(
            table_creds.credential,
            StorageCredential::AzureSas {
                token: "?skoid=abc&sv=2023-01-03&sig=xyz".to_string(),
            }
        );
        assert_eq!(table_creds.expires_at_ms, Some(1_850_000_000_000));
    }

    #[test]
    fn onelake_https_targets_preserve_routes_during_selection_and_refresh() {
        let catalog_props = HashMap::new();
        let table = "https://onelake.dfs.fabric.microsoft.com/My%20Workspace/lh/Tables/t%3D1";
        let data = "https://onelake.blob.fabric.microsoft.com/My%20Workspace/lh/Files/data/t";
        let metadata =
            "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh/Tables/t%3D1/metadata";
        let credential = |prefix: &str, token: &str| crate::r#gen::StorageCredential {
            prefix: prefix.to_string(),
            config: HashMap::from([(
                "adls.sas-token.onelake.dfs.fabric.microsoft.com".to_string(),
                token.to_string(),
            )]),
        };
        let entries = [
            credential(
                "abfss://My%20Workspace@onelake.dfs.fabric.microsoft.com/lh/Tables",
                "root",
            ),
            credential(
                "https://onelake.blob.fabric.microsoft.com/My%20Workspace/lh/Tables/t=1/stats",
                "stats",
            ),
            credential(
                "https://onelake.dfs.fabric.microsoft.com/My%20Workspace/lh/Files",
                "data",
            ),
        ];
        let routes = extract_table_storage_credentials_with_locations(
            table,
            &[data.to_string(), metadata.to_string()],
            &catalog_props,
            None,
            Some(&entries),
        )
        .unwrap();
        let stats =
            "https://onelake.blob.fabric.microsoft.com/My%20Workspace/lh/Tables/t%3D1/stats";
        let expected = [
            (table, "root"),
            (stats, "stats"),
            (data, "data"),
            (metadata, "root"),
        ];
        assert_eq!(routes.len(), expected.len());
        for (location, token) in expected {
            let credentials = TableStorageCredentials {
                credential: StorageCredential::AzureSas {
                    token: token.to_string(),
                },
                expires_at_ms: None,
                access: StorageAccess::ReadWrite,
            };
            assert!(routes.contains(&ScopedTableStorageCredentials::vended(
                location,
                credentials.clone()
            )));
            assert_eq!(
                select_refreshed_storage_credential(location, &catalog_props, None, &entries, None)
                    .unwrap(),
                RefreshedStorageCredential::Vended(credentials)
            );
        }
        assert_eq!(
            select_refreshed_storage_credential(
                "https://onelake.dfs.fabric.microsoft.com/other/lh/Tables/t%3D1",
                &catalog_props,
                None,
                &entries,
                None,
            )
            .unwrap(),
            RefreshedStorageCredential::NotFound
        );
    }

    #[test]
    fn onelake_load_and_refresh_prefer_the_original_endpoint_for_equivalent_prefixes() {
        let dfs = "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/t";
        let blob = "wasbs://ws@onelake.blob.fabric.microsoft.com/lh/t";
        let props = HashMap::new();
        for (azure, https, paired, host) in [
            (
                dfs,
                "https://onelake.dfs.fabric.microsoft.com/ws/lh/t",
                blob,
                "onelake.dfs.fabric.microsoft.com",
            ),
            (
                blob,
                "https://onelake.blob.fabric.microsoft.com/ws/lh/t",
                dfs,
                "onelake.blob.fabric.microsoft.com",
            ),
        ] {
            let endpoints = [(azure, "azure"), (https, "https")];
            let mut entries = endpoints.map(|(prefix, token)| crate::r#gen::StorageCredential {
                prefix: prefix.to_string(),
                config: HashMap::from([(format!("adls.sas-token.{host}"), token.to_string())]),
            });
            for _ in 0..2 {
                for (table, extra) in [
                    (azure, None),
                    (https, None),
                    (paired, None),
                    (azure, Some(https)),
                    (azure.trim_end_matches("/t"), None),
                    (https.trim_end_matches("/t"), None),
                    (azure.trim_end_matches("/t"), Some(https)),
                    ("abfss://ws@onelake.dfs.fabric.microsoft.com/lh/other", None),
                    (
                        "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/other",
                        Some(https),
                    ),
                ] {
                    let extras = extra.map(str::to_string);
                    let routes = extract_table_storage_credentials_with_locations(
                        table,
                        extras.as_slice(),
                        &props,
                        None,
                        Some(&entries),
                    )
                    .unwrap();
                    assert_eq!(
                        routes.len(),
                        if table == paired { 3 } else { 2 },
                        "{table} {extra:?}"
                    );
                    for (target, token) in endpoints {
                        let expected = TableStorageCredentials {
                            credential: StorageCredential::AzureSas {
                                token: token.to_string(),
                            },
                            expires_at_ms: None,
                            access: StorageAccess::ReadWrite,
                        };
                        let route = routes
                            .iter()
                            .find(|route| route.location == target)
                            .unwrap();
                        assert_eq!(
                            route.credentials,
                            ScopedStorageCredentials::Vended(expected.clone())
                        );
                        assert_eq!(
                            select_refreshed_storage_credential(
                                &route.location,
                                &props,
                                None,
                                &entries,
                                None
                            )
                            .unwrap(),
                            RefreshedStorageCredential::Vended(expected)
                        );
                    }
                }
                entries.reverse();
            }
        }
    }

    #[test]
    fn onelake_wasbs_prefers_exact_then_same_host_for_load_and_refresh() {
        let dfs = "onelake.dfs.fabric.microsoft.com";
        let blob = "onelake.blob.fabric.microsoft.com";
        let table = format!("wasbs://ws@{blob}/lh/t");
        let entry = |prefix: String, host: &str, token: &str| crate::r#gen::StorageCredential {
            prefix,
            config: HashMap::from([(format!("adls.sas-token.{host}"), token.to_string())]),
        };
        let props = HashMap::new();
        for exact in [false, true] {
            let mut entries = vec![
                entry(format!("https://{dfs}/ws/lh"), dfs, "paired"),
                entry(format!("https://{blob}/ws/lh"), blob, "same-host"),
            ];
            if exact {
                entries.push(entry(format!("wasbs://ws@{blob}/lh"), blob, "exact"));
            }
            for _ in 0..2 {
                let routes = extract_table_storage_credentials_with_locations(
                    &table,
                    &[],
                    &props,
                    None,
                    Some(&entries),
                )
                .unwrap();
                assert_eq!(routes.len(), 3);
                for (host, token) in [(dfs, "paired"), (blob, "same-host")] {
                    let target = format!("https://{host}/ws/lh/t");
                    let route = routes
                        .iter()
                        .find(|route| route.location == target)
                        .unwrap();
                    let ScopedStorageCredentials::Vended(grant) = &route.credentials else {
                        unreachable!("expected vended credentials");
                    };
                    assert_eq!(
                        grant.credential,
                        StorageCredential::AzureSas {
                            token: token.to_string()
                        }
                    );
                    assert_eq!(
                        select_refreshed_storage_credential(&target, &props, None, &entries, None)
                            .unwrap(),
                        RefreshedStorageCredential::Vended(grant.clone())
                    );
                }
                let ScopedStorageCredentials::Vended(selected) = &routes[0].credentials else {
                    unreachable!("expected vended credentials");
                };
                assert_eq!(
                    selected.credential,
                    StorageCredential::AzureSas {
                        token: if exact { "exact" } else { "same-host" }.to_string(),
                    },
                );
                assert_eq!(
                    select_refreshed_storage_credential(&table, &props, None, &entries, None)
                        .unwrap(),
                    RefreshedStorageCredential::Vended(selected.clone()),
                );
                entries.reverse();
            }
        }
    }

    #[test]
    fn onelake_aliases_clamp_workspace_credentials_and_refresh_on_the_original_route() {
        let dfs = "onelake.dfs.fabric.microsoft.com";
        let blob = "onelake.blob.fabric.microsoft.com";
        let config = HashMap::from([(format!("adls.sas-token.{dfs}"), "sas".to_string())]);
        let props = HashMap::new();
        for (table, prefix) in [
            (
                format!("wasbs://ws@{blob}/lh/t"),
                format!("https://{blob}/ws/"),
            ),
            (
                format!("wasbs://ws@{blob}/lh/t"),
                format!("https://{dfs}/ws/lh"),
            ),
            (
                format!("abfss://Team%40A%3AB@{dfs}/lh/t"),
                format!("https://{blob}/Team@A:B/"),
            ),
            (
                format!("https://{dfs}/Team@A/lh/t"),
                format!("wasbs://Team%40A@{blob}/lh"),
            ),
            (
                format!("https://{dfs}/Team@A/lh/t"),
                format!("https://{dfs}/Team%40A/lh/t"),
            ),
        ] {
            let entries = [crate::r#gen::StorageCredential {
                prefix,
                config: config.clone(),
            }];
            let routes = extract_table_storage_credentials_with_locations(
                &table,
                &[],
                &props,
                None,
                Some(&entries),
            )
            .unwrap();
            assert_eq!(routes.len(), 1, "{table}");
            assert_eq!(routes[0].location, table);
            let ScopedStorageCredentials::Vended(expected) = &routes[0].credentials else {
                unreachable!("expected vended credentials");
            };
            assert_eq!(
                select_refreshed_storage_credential(&table, &props, None, &entries, None).unwrap(),
                RefreshedStorageCredential::Vended(expected.clone())
            );
            for other in [
                format!("wasbs://other@{blob}/lh/t"),
                format!("wasbs://ws@{blob}:8443/lh/t"),
                "wasbs://ws@other.blob.fabric.microsoft.com/lh/t".to_string(),
            ] {
                assert_eq!(
                    select_refreshed_storage_credential(&other, &props, None, &entries, None)
                        .unwrap(),
                    RefreshedStorageCredential::NotFound
                );
            }
        }
    }

    #[test]
    fn onelake_https_data_path_under_abfs_table_needs_a_distinct_store_route() {
        let table = "abfss://ws@onelake.dfs.fabric.microsoft.com/lh/Tables/t";
        let data = "https://onelake.dfs.fabric.microsoft.com/ws/lh/Tables/t/data";
        let entry = crate::r#gen::StorageCredential {
            prefix: table.to_string(),
            config: HashMap::from([(
                "adls.sas-token.onelake.dfs.fabric.microsoft.com".to_string(),
                "sas".to_string(),
            )]),
        };
        let routes = extract_table_storage_credentials_with_locations(
            table,
            &[data.to_string()],
            &HashMap::new(),
            None,
            Some(&[entry]),
        )
        .unwrap();
        assert_eq!(routes.len(), 2);
        assert_eq!(routes[0].location, table);
        assert_eq!(routes[1].location, data);
    }

    #[test]
    fn test_onelake_mixed_case_https_blob_prefix_matches_blob_host_sas_key() {
        let catalog_props = HashMap::new();
        let entry = crate::r#gen::StorageCredential {
            prefix: "Https://onelake.blob.fabric.microsoft.com/ws-1/lh-1/Tables/dbo/orders"
                .to_string(),
            config: HashMap::from([(
                "adls.sas-token.onelake.blob.fabric.microsoft.com".to_string(),
                "?sv=2023-01-03&sig=blob-key".to_string(),
            )]),
        };
        let creds = extract_table_storage_credentials_with_locations(
            "abfss://ws-1@onelake.dfs.fabric.microsoft.com/lh-1/Tables/dbo/orders",
            &[],
            &catalog_props,
            None,
            Some(&[entry]),
        )
        .unwrap();
        assert_eq!(creds.len(), 1);
        let ScopedStorageCredentials::Vended(table_creds) = &creds[0].credentials else {
            unreachable!("expected vended Azure SAS credentials");
        };
        assert_eq!(
            table_creds.credential,
            StorageCredential::AzureSas {
                token: "?sv=2023-01-03&sig=blob-key".to_string(),
            }
        );

        // Mixed-case HTTPS host normalizes to lowercase and matches lowercase abfss:// table.
        let mixed_entry = crate::r#gen::StorageCredential {
            prefix: "https://OneLake.DFS.Fabric.Microsoft.Com/ws-1/lh-1/Tables/dbo/orders"
                .to_string(),
            config: HashMap::from([(
                "adls.sas-token.onelake.dfs.fabric.microsoft.com".to_string(),
                "?sv=2023-01-03&sig=mixed-case".to_string(),
            )]),
        };
        let mixed_creds = extract_table_storage_credentials_with_locations(
            "abfss://ws-1@onelake.dfs.fabric.microsoft.com/lh-1/Tables/dbo/orders",
            &[],
            &catalog_props,
            None,
            Some(&[mixed_entry]),
        )
        .unwrap();
        assert_eq!(mixed_creds.len(), 1);

        // Blob HTTPS prefix also matches a table whose location uses `.blob.fabric.microsoft.com`.
        let blob_entry = crate::r#gen::StorageCredential {
            prefix: "https://onelake.blob.fabric.microsoft.com/ws-1/lh-1/Tables/dbo/orders"
                .to_string(),
            config: HashMap::from([(
                "adls.sas-token.onelake.blob.fabric.microsoft.com".to_string(),
                "?sv=2023-01-03&sig=blob-table".to_string(),
            )]),
        };
        let blob_creds = extract_table_storage_credentials_with_locations(
            "abfss://ws-1@onelake.blob.fabric.microsoft.com/lh-1/Tables/dbo/orders",
            &[],
            &catalog_props,
            None,
            Some(&[blob_entry]),
        )
        .unwrap();
        assert_eq!(blob_creds.len(), 1);

        // A subprefix keeps its Blob endpoint under a DFS table root.
        let subprefix_entry = crate::r#gen::StorageCredential {
            prefix: "https://onelake.blob.fabric.microsoft.com/ws-1/lh-1/Tables/dbo/orders/data"
                .to_string(),
            config: HashMap::from([(
                "adls.sas-token.onelake.blob.fabric.microsoft.com".to_string(),
                "?sv=2023-01-03&sig=blob-subprefix".to_string(),
            )]),
        };
        let subprefix_creds = extract_table_storage_credentials_with_locations(
            "abfss://ws-1@onelake.dfs.fabric.microsoft.com/lh-1/Tables/dbo/orders",
            &[],
            &catalog_props,
            None,
            Some(&[subprefix_entry]),
        )
        .unwrap();
        assert_eq!(subprefix_creds.len(), 1);
        assert_eq!(
            subprefix_creds[0].location,
            "https://onelake.blob.fabric.microsoft.com/ws-1/lh-1/Tables/dbo/orders/data"
        );

        // Case 1: Single `.dfs.` credential with `.dfs.` table root + `.blob.` additional
        // metadata location must emit distinct routes for BOTH `.dfs.` and `.blob.` authorities.
        let dfs_root_entry = crate::r#gen::StorageCredential {
            prefix: "https://onelake.dfs.fabric.microsoft.com/ws-1/lh-1/Tables/dbo/orders"
                .to_string(),
            config: HashMap::from([(
                "adls.sas-token.onelake.dfs.fabric.microsoft.com".to_string(),
                "?sv=2023-01-03&sig=dfs-root".to_string(),
            )]),
        };
        let extra_blob_metadata = vec![
            "abfss://ws-1@onelake.blob.fabric.microsoft.com/lh-1/Tables/dbo/orders/metadata"
                .to_string(),
        ];
        let mixed_authority_creds = extract_table_storage_credentials_with_locations(
            "abfss://ws-1@onelake.dfs.fabric.microsoft.com/lh-1/Tables/dbo/orders",
            &extra_blob_metadata,
            &catalog_props,
            None,
            Some(std::slice::from_ref(&dfs_root_entry)),
        )
        .unwrap();
        assert_eq!(mixed_authority_creds.len(), 2);
        assert!(mixed_authority_creds.iter().any(|c| {
            c.location == "abfss://ws-1@onelake.dfs.fabric.microsoft.com/lh-1/Tables/dbo/orders"
        }));
        assert!(mixed_authority_creds.iter().any(|c| {
            c.location
                == "abfss://ws-1@onelake.blob.fabric.microsoft.com/lh-1/Tables/dbo/orders/metadata"
        }));

        // Case 2: Explicit `.dfs.` table credential + explicit `.blob.` metadata sub-prefix
        // credential when `.blob./.../metadata` is an additional table location must preserve
        // BOTH authorities and bind the `.blob.` credential to `.blob.`.
        let blob_meta_entry = crate::r#gen::StorageCredential {
            prefix:
                "https://onelake.blob.fabric.microsoft.com/ws-1/lh-1/Tables/dbo/orders/metadata"
                    .to_string(),
            config: HashMap::from([(
                "adls.sas-token.onelake.blob.fabric.microsoft.com".to_string(),
                "?sv=2023-01-03&sig=blob-meta".to_string(),
            )]),
        };
        let dual_creds = extract_table_storage_credentials_with_locations(
            "abfss://ws-1@onelake.dfs.fabric.microsoft.com/lh-1/Tables/dbo/orders",
            &extra_blob_metadata,
            &catalog_props,
            None,
            Some(&[dfs_root_entry, blob_meta_entry]),
        )
        .unwrap();
        assert_eq!(dual_creds.len(), 3);
        assert!(dual_creds.iter().any(|c| {
            c.location == "abfss://ws-1@onelake.dfs.fabric.microsoft.com/lh-1/Tables/dbo/orders"
                && matches!(
                    &c.credentials,
                    ScopedStorageCredentials::Vended(v)
                        if v.credential == StorageCredential::AzureSas { token: "?sv=2023-01-03&sig=dfs-root".to_string() }
                )
        }));
        for location in [
            "https://onelake.blob.fabric.microsoft.com/ws-1/lh-1/Tables/dbo/orders/metadata",
            extra_blob_metadata[0].as_str(),
        ] {
            assert!(dual_creds.iter().any(|c| {
                c.location == location
                    && matches!(
                        &c.credentials,
                        ScopedStorageCredentials::Vended(v)
                            if v.credential == StorageCredential::AzureSas { token: "?sv=2023-01-03&sig=blob-meta".to_string() }
                    )
            }));
        }
    }

    #[test]
    fn s3_environment_routes_extract_non_secret_endpoint_only() {
        let catalog_props = HashMap::from([("client.region".to_string(), "us-west-2".to_string())]);
        let table_config = HashMap::from([
            (
                "s3.endpoint".to_string(),
                "http://127.0.0.1:9000".to_string(),
            ),
            ("s3.path-style-access".to_string(), "true".to_string()),
            // Secret keys must be completely ignored.
            ("s3.access-key-id".to_string(), "LEGACY-AK".to_string()),
            ("s3.secret-access-key".to_string(), "LEGACY-SK".to_string()),
        ]);

        let routes = extract_table_s3_environment_routes(
            "s3://bucket/warehouse/db/tbl",
            &[
                "s3://bucket/warehouse/db/tbl/data".to_string(),
                "s3://bucket/other/data".to_string(),
            ],
            &catalog_props,
            Some(&table_config),
        );
        assert_eq!(routes.len(), 2);
        assert_eq!(routes[0].location, "s3://bucket/warehouse/db/tbl");
        assert_eq!(routes[1].location, "s3://bucket/other/data");
        for route in &routes {
            assert_eq!(
                route.credentials,
                ScopedStorageCredentials::Vended(TableStorageCredentials {
                    credential: StorageCredential::S3Environment {
                        endpoint: S3EnvironmentEndpoint {
                            url: "http://127.0.0.1:9000".to_string(),
                            region: Some("us-west-2".to_string()),
                            path_style_access: Some(true),
                        },
                    },
                    expires_at_ms: None,
                    access: StorageAccess::ReadWrite,
                })
            );
        }

        // Invalid endpoint URLs are ignored rather than failing non-vended loads.
        let invalid_config =
            HashMap::from([("s3.endpoint".to_string(), "not-a-valid-url".to_string())]);
        assert!(
            extract_table_s3_environment_routes(
                "s3://bucket/warehouse/db/tbl",
                &[],
                &catalog_props,
                Some(&invalid_config),
            )
            .is_empty()
        );

        // Remote signing suppresses S3Environment routing.
        let mut remote_sign_config = table_config.clone();
        remote_sign_config.insert("s3.remote-signing-enabled".to_string(), "true".to_string());
        assert!(
            extract_table_s3_environment_routes(
                "s3://bucket/warehouse/db/tbl",
                &[],
                &catalog_props,
                Some(&remote_sign_config),
            )
            .is_empty()
        );

        // Non-S3 table locations do not receive S3Environment routes.
        assert!(
            extract_table_s3_environment_routes(
                "gs://bucket/warehouse/db/tbl",
                &[],
                &catalog_props,
                Some(&table_config),
            )
            .is_empty()
        );
    }
}
