// SPDX-License-Identifier: Apache-2.0

//! Vended storage credential extraction and selection for Iceberg REST catalogs.

use std::collections::HashMap;

use sail_catalog::error::{CatalogError, CatalogResult};
use sail_common_datafusion::catalog::{
    S3Endpoint, S3EnvironmentEndpoint, ScopedTableStorageCredentials, StorageAccess,
    StorageCredential, StorageLocationPrefix, TableStorageCredentials, canonical_storage_scheme,
    is_valid_storage_scheme,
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
            | "header.authorization"
            | "header.proxy-authorization"
            | "header.cookie"
            | "header.x-api-key"
            | "header.x-amz-security-token"
            | "header.original-authorization"
            | "header.original-x-amz-security-token"
            | "header.x-identity-header"
    ) || lower.starts_with(ADLS_SAS_TOKEN_PREFIX)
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

/// Extracts non-secret S3 transport defaults (`s3.endpoint`, `client.region`,
/// `s3.path-style-access`) from a `LoadTableResult.config` map for caching across
/// `/credentials` refreshes.
pub(crate) fn extract_table_s3_defaults(
    table_config: Option<&HashMap<String, String>>,
) -> Option<S3Endpoint> {
    let config = table_config?;
    let url = non_empty_trimmed(config, S3_ENDPOINT_KEY);
    let region = non_empty_trimmed(config, S3_REGION_KEY);
    let path_style_access = parse_bool(config, S3_PATH_STYLE_ACCESS_KEY);
    if url.is_some() || region.is_some() || path_style_access.is_some() {
        Some(S3Endpoint {
            url,
            region,
            path_style_access,
        })
    } else {
        None
    }
}

/// Returns whether S3 remote signing is enabled across `credential_config -> table_config -> catalog_props`.
pub(crate) fn remote_signing_enabled(
    credential_config: Option<&HashMap<String, String>>,
    table_config: Option<&HashMap<String, String>>,
    catalog_props: &HashMap<String, String>,
) -> bool {
    resolve_s3_setting(
        credential_config,
        table_config,
        None,
        catalog_props,
        |cfg| parse_bool(cfg, S3_REMOTE_SIGNING_ENABLED_KEY),
    ) == Some(true)
}

#[derive(Debug, Clone, Eq, PartialEq)]
enum IcebergCredentialPrefix {
    /// Scheme-only prefix such as `"s3"`, `"s3a"`, `"s3://"`, `"gs"`, `"abfss://"`.
    SchemeOnly(String),
    /// Strictly validated storage location prefix shared with `sail-common-datafusion`.
    Location(StorageLocationPrefix),
}

impl IcebergCredentialPrefix {
    fn scheme(&self) -> &str {
        match self {
            Self::SchemeOnly(scheme) => scheme.as_str(),
            Self::Location(prefix) => prefix.scheme(),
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

fn parse_iceberg_prefix(raw: &str) -> Option<IcebergCredentialPrefix> {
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
                IcebergCredentialPrefix::SchemeOnly(canonical_storage_scheme(scheme).into_owned())
            });
        }
    } else {
        let without_colon = trimmed.trim_end_matches('/').trim_end_matches(':');
        if !without_colon.is_empty()
            && !without_colon.contains('/')
            && !without_colon.contains(':')
            && is_valid_storage_scheme(without_colon)
        {
            return Some(IcebergCredentialPrefix::SchemeOnly(
                canonical_storage_scheme(without_colon).into_owned(),
            ));
        }
    }
    StorageLocationPrefix::parse_credential_prefix(raw)
        .ok()
        .map(IcebergCredentialPrefix::Location)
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

/// Specificity rank for a covering prefix match:
/// `(kind, raw_match_len, segment_len, exact_raw)`.
///
/// Full URL prefixes (`kind = 1`) always outrank scheme-only prefixes (`kind = 0`).
/// Among full URL prefixes, a longer verbatim-matching raw path prefix outranks a
/// shorter one, longer decoded segment prefixes outrank shorter ancestors, and exact
/// raw-segment matches outrank percent-decoded fallback matches of the same length.
type PrefixRank = (u8, usize, usize, bool);

fn location_covers_rank(
    prefix: &StorageLocationPrefix,
    target: &StorageLocationPrefix,
) -> Option<PrefixRank> {
    if !prefix.covers(target) {
        return None;
    }
    let raw_match_len = prefix
        .raw_segments()
        .iter()
        .zip(target.raw_segments().iter())
        .take_while(|(p, t)| p == t)
        .count();
    let exact_raw = raw_match_len == prefix.raw_segments().len();
    Some((1, raw_match_len, prefix.decoded_segments().len(), exact_raw))
}

/// Returns a specificity rank if `prefix` covers `target` on a decoded path-segment boundary.
fn prefix_covers(
    prefix: &IcebergCredentialPrefix,
    target: &StorageLocationPrefix,
) -> Option<PrefixRank> {
    match prefix {
        IcebergCredentialPrefix::SchemeOnly(p_scheme) if target.scheme() == p_scheme => {
            Some((0, 0, p_scheme.len(), false))
        }
        IcebergCredentialPrefix::Location(p_loc) => location_covers_rank(p_loc, target),
        _ => None,
    }
}

fn is_strict_ancestor(prefix: &StorageLocationPrefix, target: &StorageLocationPrefix) -> bool {
    prefix.covers(target) && prefix.decoded_segments().len() < target.decoded_segments().len()
}

/// Rewrites the leading `root_prefix` segments of a strict sub-prefix entry to match
/// `trimmed_root_location`'s raw spelling when they differ in percent-encoding (e.g.
/// `my%20table/data` under `my table`, `%3a` vs `%3A`, `=` vs `%3D`), returning
/// `Some((aligned_location, aligned_prefix))` when rewritten so Iceberg `Path::parse`
/// produces a prefix matching raw `StoreContext` object paths, or `None` when no
/// alignment is needed.
fn align_subprefix_location(
    trimmed_root_location: &str,
    root_prefix: &StorageLocationPrefix,
    entry_prefix: &StorageLocationPrefix,
) -> Option<(String, StorageLocationPrefix)> {
    if !is_strict_ancestor(root_prefix, entry_prefix) {
        return None;
    }
    let root_raw = root_prefix.raw_segments();
    let entry_raw = entry_prefix.raw_segments();
    if entry_raw.starts_with(root_raw) {
        return None;
    }
    let trailing = entry_raw.get(root_raw.len()..)?;
    if trailing.is_empty() {
        return None;
    }
    let base = trimmed_root_location.trim_end_matches('/');
    let aligned_location = format!("{base}/{}", trailing.join("/"));
    let aligned_prefix = StorageLocationPrefix::parse_credential_prefix(&aligned_location).ok()?;
    Some((aligned_location, aligned_prefix))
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
    s3_defaults: Option<&S3Endpoint>,
) -> CatalogResult<ExtractedCredential> {
    // Remote signing is a separate delegation mechanism (e.g. Lakekeeper) and must not be
    // treated as vended credentials; mark it explicitly so it outranks broader prefixes and
    // suppresses legacy `table_config` fallback.
    if remote_signing_enabled(credential_config, table_config, catalog_props) {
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
    let short_account = host.split('.').next().unwrap_or(host);
    let (suffix, token) = sas_entries
        .iter()
        .find(|(suffix, _)| suffix.eq_ignore_ascii_case(host))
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
    s3_defaults: Option<&S3Endpoint>,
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
    raw_prefix: &'a str,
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
        s3_defaults: Option<&S3Endpoint>,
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
    table_roots: &[&StorageLocationPrefix],
    include_disjoint: bool,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
) -> CatalogResult<Vec<ParsedStorageCredential<'a>>> {
    let mut parsed = Vec::with_capacity(entries.len());
    for entry in entries {
        let Some(prefix) = parse_iceberg_prefix(&entry.prefix) else {
            continue;
        };
        if !is_supported_cloud_scheme(prefix.scheme()) {
            continue;
        }
        let covers_any_root = table_roots
            .iter()
            .any(|root| prefix_covers(&prefix, root).is_some());
        let pre_extracted = match &prefix {
            IcebergCredentialPrefix::Location(loc) => {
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
            raw_prefix: entry.prefix.trim(),
            prefix,
            config: &entry.config,
            pre_extracted,
        });
    }
    Ok(parsed)
}

fn select_best_covering(
    target: &StorageLocationPrefix,
    parsed: &[ParsedStorageCredential<'_>],
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
) -> CatalogResult<Option<(PrefixRank, ExtractedCredential)>> {
    let mut best: Option<(PrefixRank, ExtractedCredential)> = None;
    for entry in parsed {
        let Some(rank) = prefix_covers(&entry.prefix, target) else {
            continue;
        };
        let extracted =
            entry.credential_for_target(target, catalog_props, table_config, s3_defaults)?;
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
    s3_defaults: Option<&S3Endpoint>,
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
    let trimmed_table_location = table_location.trim();
    let Ok(table_prefix) = StorageLocationPrefix::parse_credential_prefix(trimmed_table_location)
    else {
        return Ok(Vec::new());
    };
    if !is_routable_cloud_location(&table_prefix) {
        return Ok(Vec::new());
    }

    let parsed_additional_locations: Vec<(&str, StorageLocationPrefix)> =
        additional_table_locations
            .iter()
            .filter_map(|extra| {
                let trimmed = extra.trim();
                let prefix = StorageLocationPrefix::parse_credential_prefix(trimmed).ok()?;
                is_routable_disjoint_location(&prefix).then_some((trimmed, prefix))
            })
            .collect();
    let out_of_root_extras: Vec<(&str, &StorageLocationPrefix)> = parsed_additional_locations
        .iter()
        .filter(|(_, extra)| !table_prefix.covers(extra))
        .map(|(raw, extra)| (*raw, extra))
        .collect();

    let mut table_roots: Vec<&StorageLocationPrefix> =
        Vec::with_capacity(1 + parsed_additional_locations.len());
    table_roots.push(&table_prefix);
    table_roots.extend(parsed_additional_locations.iter().map(|(_, p)| p));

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
            select_best_covering(&table_prefix, &parsed, catalog_props, table_config, None)?;

        // Collect remaining non-ancestor routes (sub-prefixes and unrelated disjoint cloud
        // prefixes), enforcing `!is_bucket_root()`, aligning percent-mismatched sub-prefixes
        // to the table root's raw spelling, and deduplicating by canonical
        // `(scheme, authority, decoded_segments)`.
        for entry in &parsed {
            let IcebergCredentialPrefix::Location(entry_loc) = &entry.prefix else {
                continue;
            };
            if entry_loc.is_bucket_root() || entry_loc.covers(&table_prefix) {
                continue;
            }
            // Broad ancestors covering out-of-root table locations (e.g. a shared warehouse
            // prefix covering `write.data.path` and sibling tables) must not be installed
            // verbatim; clamp them strictly to the validated `additional_table_locations` below.
            let covers_extra_outside_table_roots = !table_prefix.covers(entry_loc)
                && !out_of_root_extras
                    .iter()
                    .any(|(_, extra)| is_strict_ancestor(extra, entry_loc))
                && out_of_root_extras
                    .iter()
                    .any(|(_, extra)| entry_loc.covers(extra));
            if covers_extra_outside_table_roots {
                continue;
            }
            let Some(extracted) = entry.pre_extracted.clone() else {
                continue;
            };

            let aligned =
                align_subprefix_location(trimmed_table_location, &table_prefix, entry_loc).or_else(
                    || {
                        out_of_root_extras.iter().find_map(|(raw_extra, extra)| {
                            align_subprefix_location(raw_extra, extra, entry_loc)
                        })
                    },
                );

            let (route_location, dedup_key, rank) =
                if let Some((aligned_location, aligned_prefix)) = aligned {
                    let Some(entry_rank) = location_covers_rank(entry_loc, &aligned_prefix) else {
                        continue;
                    };
                    let superseded = parsed.iter().any(|other| {
                        prefix_covers(&other.prefix, &aligned_prefix)
                            .is_some_and(|other_rank| other_rank > entry_rank)
                            && other
                                .credential_for_target(
                                    &aligned_prefix,
                                    catalog_props,
                                    table_config,
                                    None,
                                )
                                .is_ok_and(|c| c.is_usable())
                    });
                    if superseded {
                        continue;
                    }
                    (aligned_location, aligned_prefix, entry_rank)
                } else {
                    let Some(entry_rank) = location_covers_rank(entry_loc, entry_loc) else {
                        continue;
                    };
                    (entry.raw_prefix.to_string(), entry_loc.clone(), entry_rank)
                };

            upsert_additional_route(&mut additional, dedup_key, rank, route_location, extracted);
        }

        // Bind clamped routes for explicit table-owned locations outside `table_location`
        // (e.g. `write.data.path` / `write.metadata.path`) when a covering entry exists
        // and no exact-raw route already covers them.
        for (trimmed_extra, extra_prefix) in &parsed_additional_locations {
            if best_table_match.is_some()
                && matches!(
                    location_covers_rank(&table_prefix, extra_prefix),
                    Some((_, _, _, true))
                )
            {
                continue;
            }
            if additional.iter().any(|(prefix, _, _, _)| {
                matches!(
                    location_covers_rank(prefix, extra_prefix),
                    Some((_, _, _, true))
                )
            }) {
                continue;
            }
            if let Some((_, extracted)) =
                select_best_covering(extra_prefix, &parsed, catalog_props, table_config, None)?
                && let Some(rank) = location_covers_rank(extra_prefix, extra_prefix)
            {
                upsert_additional_route(
                    &mut additional,
                    extra_prefix.clone(),
                    rank,
                    (*trimmed_extra).to_string(),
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
                vended_prefixes.push(table_prefix.clone());
                result.push(ScopedTableStorageCredentials::vended(
                    trimmed_table_location,
                    credentials,
                ));
            }
            ExtractedCredential::RemoteSigning => {
                remote_signing_routes
                    .push((table_prefix.clone(), trimmed_table_location.to_string()));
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
        extract_legacy_table_config_credential(&table_prefix, catalog_props, table_config, None)?
    {
        result.push(ScopedTableStorageCredentials::vended(
            trimmed_table_location,
            credentials,
        ));
        let mut legacy_extra_prefixes: Vec<StorageLocationPrefix> = Vec::new();
        for (trimmed_extra, extra_prefix) in &parsed_additional_locations {
            if matches!(
                location_covers_rank(&table_prefix, extra_prefix),
                Some((_, _, _, true))
            ) || legacy_extra_prefixes.iter().any(|prefix| {
                matches!(
                    location_covers_rank(prefix, extra_prefix),
                    Some((_, _, _, true))
                )
            }) {
                continue;
            }
            if let ExtractedCredential::Vended(extra_creds) =
                extract_legacy_table_config_credential(
                    extra_prefix,
                    catalog_props,
                    table_config,
                    None,
                )?
            {
                legacy_extra_prefixes.push(extra_prefix.clone());
                result.push(ScopedTableStorageCredentials::vended(
                    *trimmed_extra,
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
    if remote_signing_enabled(None, table_config, catalog_props) {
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
        if matches!(
            location_covers_rank(&table_prefix, &extra_prefix),
            Some((_, _, _, true))
        ) || extra_prefixes.iter().any(|prefix| {
            matches!(
                location_covers_rank(prefix, &extra_prefix),
                Some((_, _, _, true))
            )
        }) {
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

/// Builds a single `StorageCredential::S3Environment` route for `table_location` from a
/// previously observed catalog S3 endpoint default when `table_location` is a routable S3 URL.
pub(crate) fn extract_table_s3_environment_route_from_endpoint(
    table_location: &str,
    endpoint: &S3Endpoint,
) -> Option<ScopedTableStorageCredentials> {
    let url = endpoint.url.as_deref()?.trim();
    if url.is_empty() || S3Endpoint::validate_url(url).is_err() {
        return None;
    }
    let trimmed_table_location = table_location.trim();
    let table_prefix =
        StorageLocationPrefix::parse_credential_prefix(trimmed_table_location).ok()?;
    if !is_routable_cloud_location(&table_prefix)
        || canonical_storage_scheme(table_prefix.scheme()) != "s3"
    {
        return None;
    }
    Some(ScopedTableStorageCredentials::vended(
        trimmed_table_location,
        TableStorageCredentials {
            credential: StorageCredential::S3Environment {
                endpoint: S3EnvironmentEndpoint {
                    url: url.to_string(),
                    region: endpoint.region.clone(),
                    path_style_access: endpoint.path_style_access,
                },
            },
            expires_at_ms: None,
            access: StorageAccess::ReadWrite,
        },
    ))
}

/// Selects the best refreshed credential covering `target_location` from either
/// `LoadCredentialsResponse` (`table_config == None`) or a fallback `LoadTableResult`.
///
/// Inherits non-secret S3 endpoint settings from cached `s3_defaults` when the refresh
/// response omits `s3.endpoint`, `client.region`, or `s3.path-style-access`.
pub(crate) fn select_refreshed_storage_credential(
    target_location: &str,
    catalog_props: &HashMap<String, String>,
    s3_defaults: Option<&S3Endpoint>,
    storage_credentials: &[crate::r#gen::StorageCredential],
    table_config: Option<&HashMap<String, String>>,
) -> CatalogResult<RefreshedStorageCredential> {
    let trimmed_target = target_location.trim();
    let Ok(target_prefix) = StorageLocationPrefix::parse_credential_prefix(trimmed_target) else {
        return Ok(RefreshedStorageCredential::NotFound);
    };
    if !is_routable_cloud_location(&target_prefix) {
        return Ok(RefreshedStorageCredential::NotFound);
    }

    let parsed = parse_storage_credentials(
        storage_credentials,
        &[&target_prefix],
        false,
        catalog_props,
        table_config,
        s3_defaults,
    )?;

    if let Some((_, extracted)) = select_best_covering(
        &target_prefix,
        &parsed,
        catalog_props,
        table_config,
        s3_defaults,
    )? {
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
        &target_prefix,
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
