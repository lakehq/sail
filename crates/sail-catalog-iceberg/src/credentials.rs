// SPDX-License-Identifier: Apache-2.0

//! Vended storage credential extraction and selection for Iceberg REST catalogs.

use std::borrow::Cow;
use std::collections::HashMap;

use percent_encoding::percent_decode_str;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_common_datafusion::catalog::{
    S3Endpoint, ScopedTableStorageCredentials, StorageAccess, StorageCredential,
    TableStorageCredentials, canonical_storage_scheme, is_unsafe_decoded_path_segment,
};
use url::Url;

const S3_ACCESS_KEY_ID_KEY: &str = "s3.access-key-id";
const S3_SECRET_ACCESS_KEY_KEY: &str = "s3.secret-access-key";
const S3_SESSION_TOKEN_KEY: &str = "s3.session-token";
const S3_SESSION_TOKEN_EXPIRES_AT_MS_KEY: &str = "s3.session-token-expires-at-ms";
const S3_ENDPOINT_KEY: &str = "s3.endpoint";
const S3_REGION_KEY: &str = "client.region";
const S3_PATH_STYLE_ACCESS_KEY: &str = "s3.path-style-access";
pub(crate) const S3_REMOTE_SIGNING_ENABLED_KEY: &str = "s3.remote-signing-enabled";

const ADLS_SAS_TOKEN_PREFIX: &str = "adls.sas-token.";
const ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX: &str = "adls.sas-token-expires-at-ms.";

const GCS_OAUTH2_TOKEN_KEY: &str = "gcs.oauth2.token";
const GCS_OAUTH2_TOKEN_EXPIRES_AT_KEY: &str = "gcs.oauth2.token-expires-at";

/// Returns whether an Iceberg REST config key may carry secret credential material or
/// rotating token metadata that must be excluded from session fingerprints.
pub(crate) fn is_secret_config_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        S3_ACCESS_KEY_ID_KEY
            | S3_SECRET_ACCESS_KEY_KEY
            | S3_SESSION_TOKEN_KEY
            | S3_SESSION_TOKEN_EXPIRES_AT_MS_KEY
            | GCS_OAUTH2_TOKEN_KEY
            | GCS_OAUTH2_TOKEN_EXPIRES_AT_KEY
            | "token"
            | "credential"
    ) || lower.starts_with(ADLS_SAS_TOKEN_PREFIX)
        || lower.starts_with(ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX)
        || lower.starts_with("urn:ietf:params:oauth:token-type:")
        || lower.contains("secret")
        || lower.contains("token")
        || lower.contains("password")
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
enum NormalizedPrefix {
    /// Scheme-only prefix such as `"s3"`, `"s3a"`, `"s3://"`, `"gs"`, `"abfss://"`.
    SchemeOnly(String),
    /// Full URL prefix with equivalent schemes normalized, authority case preserved,
    /// at most one trailing slash stripped, and both raw and percent-decoded path segments retained.
    Url {
        scheme: String,
        authority: String,
        raw_segments: Vec<String>,
        segments: Vec<String>,
    },
}

impl NormalizedPrefix {
    fn scheme(&self) -> &str {
        match self {
            Self::SchemeOnly(scheme) | Self::Url { scheme, .. } => scheme.as_str(),
        }
    }
}

fn is_supported_cloud_scheme(scheme: &str) -> bool {
    matches!(
        canonical_storage_scheme(scheme).as_ref(),
        "s3" | "abfs" | "wasb" | "gs"
    )
}

fn decode_percent_segment(segment: &str) -> String {
    percent_decode_str(segment)
        .decode_utf8()
        .map(Cow::into_owned)
        .unwrap_or_else(|_| segment.to_string())
}

fn parse_normalized_prefix(raw: &str) -> Option<NormalizedPrefix> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some((scheme, rest)) = trimmed.split_once("://") {
        let scheme = scheme.trim();
        if scheme.is_empty() {
            return None;
        }
        let normalized_scheme = canonical_storage_scheme(scheme).into_owned();
        let rest_trimmed = rest.trim_end_matches('/');
        if rest_trimmed.is_empty() {
            return Some(NormalizedPrefix::SchemeOnly(normalized_scheme));
        }
        if rest.contains(['?', '#', '\\']) {
            return None;
        }
        let (authority, raw_path) = match rest.split_once('/') {
            Some((authority, path)) => (authority, path),
            None => (rest, ""),
        };
        if authority.is_empty() {
            return None;
        }
        let (raw_segments, segments) = if raw_path.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            // Strip at most one trailing '/' to match `object_store::path::Path::from_url_path`;
            // repeated slashes (`//`), leading `//`, and trailing `//` produce empty segments
            // that `Path::from_url_path` rejects.
            let stripped = raw_path.strip_suffix('/').unwrap_or(raw_path);
            let mut raw = Vec::new();
            let mut decoded_segments = Vec::new();
            for segment in stripped.split('/') {
                if segment.is_empty() {
                    return None;
                }
                let decoded = decode_percent_segment(segment);
                if is_unsafe_decoded_path_segment(&decoded) {
                    return None;
                }
                raw.push(segment.to_string());
                decoded_segments.push(decoded);
            }
            (raw, decoded_segments)
        };
        return Some(NormalizedPrefix::Url {
            scheme: normalized_scheme,
            authority: authority.to_string(),
            raw_segments,
            segments,
        });
    }
    let without_colon = trimmed.trim_end_matches('/').trim_end_matches(':');
    if !without_colon.is_empty() && !without_colon.contains('/') && !without_colon.contains(':') {
        return Some(NormalizedPrefix::SchemeOnly(
            canonical_storage_scheme(without_colon).into_owned(),
        ));
    }
    None
}

/// Specificity rank for a covering prefix match:
/// `(kind, raw_match_len, segment_len, exact_raw)`.
///
/// Full URL prefixes (`kind = 1`) always outrank scheme-only prefixes (`kind = 0`).
/// Among full URL prefixes, a longer verbatim-matching raw path prefix outranks a
/// shorter one, longer decoded segment prefixes outrank shorter ancestors, and exact
/// raw-segment matches outrank percent-decoded fallback matches of the same length.
type PrefixRank = (u8, usize, usize, bool);

/// Returns a specificity rank if `prefix` covers `target` on a path segment boundary.
fn prefix_covers(prefix: &NormalizedPrefix, target: &NormalizedPrefix) -> Option<PrefixRank> {
    match (prefix, target) {
        (NormalizedPrefix::SchemeOnly(p_scheme), target) if target.scheme() == p_scheme => {
            Some((0, 0, p_scheme.len(), false))
        }
        (
            NormalizedPrefix::Url {
                scheme: p_scheme,
                authority: p_authority,
                raw_segments: p_raw_segments,
                segments: p_segments,
            },
            NormalizedPrefix::Url {
                scheme: t_scheme,
                authority: t_authority,
                raw_segments: t_raw_segments,
                segments: t_segments,
            },
        ) if p_scheme == t_scheme
            && p_authority == t_authority
            && t_segments.starts_with(p_segments) =>
        {
            let raw_match_len = p_raw_segments
                .iter()
                .zip(t_raw_segments.iter())
                .take_while(|(p, t)| p == t)
                .count();
            let exact_raw = raw_match_len == p_raw_segments.len();
            Some((1, raw_match_len, p_segments.len(), exact_raw))
        }
        _ => None,
    }
}

/// Returns whether `prefix` is a strict ancestor of `target` on a path segment boundary.
fn is_strict_ancestor(prefix: &NormalizedPrefix, target: &NormalizedPrefix) -> bool {
    if prefix_covers(prefix, target).is_none() {
        return false;
    }
    match (prefix, target) {
        (NormalizedPrefix::SchemeOnly(_), NormalizedPrefix::Url { .. }) => true,
        (
            NormalizedPrefix::Url {
                segments: p_segments,
                ..
            },
            NormalizedPrefix::Url {
                segments: t_segments,
                ..
            },
        ) => p_segments.len() < t_segments.len(),
        _ => false,
    }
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

fn is_routable_url(raw: &str) -> bool {
    Url::parse(raw.trim())
        .is_ok_and(|url| is_supported_cloud_scheme(url.scheme()) && url.has_host())
}

/// Returns whether a parsed disjoint prefix (one that does not cover `table_location`)
/// is safe to install as an additional route. Rejects non-cloud schemes (such as `file://`),
/// empty-path bucket/container roots (such as `s3://other-bucket` or `s3://other-bucket/`),
/// and dot traversal / control-char segments already filtered by [`parse_normalized_prefix`].
fn is_routable_disjoint_prefix_parsed(raw: &str, prefix: &NormalizedPrefix) -> bool {
    matches!(prefix, NormalizedPrefix::Url { segments, .. } if !segments.is_empty())
        && is_routable_url(raw)
}

/// Rewrites the leading `table_prefix` segments of a strict sub-prefix entry to match
/// `trimmed_table_location`'s raw spelling when they differ in percent-encoding (e.g.
/// `my%20table/data` under `my table`), returning `Some(aligned_location)` when rewritten
/// so `storage_route_url` produces a prefix matching Iceberg's raw `StoreContext` object
/// paths, or `None` when no alignment is needed.
fn align_subprefix_location(
    trimmed_table_location: &str,
    table_prefix: &NormalizedPrefix,
    entry_prefix: &NormalizedPrefix,
) -> Option<String> {
    if let Some((_, _, _, false)) = prefix_covers(table_prefix, entry_prefix)
        && let (
            NormalizedPrefix::Url {
                raw_segments: table_raw,
                ..
            },
            NormalizedPrefix::Url {
                raw_segments: entry_raw_segments,
                ..
            },
        ) = (table_prefix, entry_prefix)
        && let Some(trailing) = entry_raw_segments.get(table_raw.len()..)
        && !trailing.is_empty()
    {
        let base = trimmed_table_location.trim_end_matches('/');
        return Some(format!("{base}/{}", trailing.join("/")));
    }
    None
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
/// Using `s3_defaults` ahead of `catalog_props` preserves table-level endpoint/region/path-style
/// overrides from initial `LoadTableResult.config` during `loadCredentials` refresh (which has no
/// top-level `config` map).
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
    let expires_at_ms = parse_i64(secret_config, S3_SESSION_TOKEN_EXPIRES_AT_MS_KEY);

    let endpoint_url = resolve_s3_setting(
        credential_config,
        table_config,
        s3_defaults.and_then(|d| (!d.url.is_empty()).then(|| d.url.clone())),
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
            url: endpoint_url.unwrap_or_default(),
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
    location_hint: &str,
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

    let host = Url::parse(location_hint.trim())
        .ok()
        .and_then(|url| url.host_str().map(ToOwned::to_owned))?;

    let short_account = host.split('.').next().unwrap_or(host.as_str());
    let (suffix, token) = sas_entries
        .iter()
        .find(|(suffix, _)| suffix.eq_ignore_ascii_case(&host))
        .or_else(|| {
            sas_entries
                .iter()
                .find(|(suffix, _)| suffix.eq_ignore_ascii_case(short_account))
        })
        .copied()?;

    let expires_key = format!("{ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX}{suffix}");
    let expires_at_ms = parse_i64(secret_config, &expires_key).or_else(|| {
        secret_config.iter().find_map(|(k, v)| {
            k.strip_prefix(ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX)
                .filter(|s| s.eq_ignore_ascii_case(suffix))
                .and_then(|_| v.trim().parse::<i64>().ok())
        })
    });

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
    let expires_at_ms = parse_i64(secret_config, GCS_OAUTH2_TOKEN_EXPIRES_AT_KEY);
    Some(TableStorageCredentials {
        credential: StorageCredential::GcsOauth { token },
        expires_at_ms,
        access: StorageAccess::ReadWrite,
    })
}

fn extract_credential(
    scheme_hint: &str,
    location_hint: &str,
    secret_config: &HashMap<String, String>,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    credential_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
) -> CatalogResult<ExtractedCredential> {
    match canonical_storage_scheme(scheme_hint).as_ref() {
        "s3" => extract_s3_credential(
            secret_config,
            catalog_props,
            table_config,
            credential_config,
            s3_defaults,
        ),
        "abfs" | "wasb" => Ok(extract_adls_credential(secret_config, location_hint)
            .map_or(ExtractedCredential::None, ExtractedCredential::Vended)),
        "gs" => Ok(extract_gcs_credential(secret_config)
            .map_or(ExtractedCredential::None, ExtractedCredential::Vended)),
        _ => Ok(ExtractedCredential::None),
    }
}

fn extract_covering_credential(
    entry: &crate::r#gen::StorageCredential,
    entry_prefix: &NormalizedPrefix,
    target_location: &str,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
) -> CatalogResult<ExtractedCredential> {
    let location_hint = if is_routable_url(&entry.prefix) {
        entry.prefix.as_str()
    } else {
        target_location
    };
    extract_credential(
        entry_prefix.scheme(),
        location_hint,
        &entry.config,
        catalog_props,
        table_config,
        Some(&entry.config),
        s3_defaults,
    )
}

fn find_best_covering_credential(
    target_location: &str,
    target_prefix: &NormalizedPrefix,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
    storage_credentials: &[crate::r#gen::StorageCredential],
) -> CatalogResult<ExtractedCredential> {
    let mut best: Option<(PrefixRank, ExtractedCredential)> = None;
    for entry in storage_credentials {
        let Some(entry_prefix) = parse_normalized_prefix(&entry.prefix) else {
            continue;
        };
        let Some(rank) = prefix_covers(&entry_prefix, target_prefix) else {
            continue;
        };
        let extracted = extract_covering_credential(
            entry,
            &entry_prefix,
            target_location,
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
    Ok(best.map_or(ExtractedCredential::None, |(_, extracted)| extracted))
}

fn extract_legacy_table_config_credential(
    target_prefix: &NormalizedPrefix,
    target_location: &str,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
) -> CatalogResult<ExtractedCredential> {
    let Some(table_cfg) = table_config else {
        return Ok(ExtractedCredential::None);
    };
    extract_credential(
        target_prefix.scheme(),
        target_location,
        table_cfg,
        catalog_props,
        Some(table_cfg),
        None,
        s3_defaults,
    )
}

/// Extracts scoped vended storage credentials from an Iceberg REST `LoadTableResult`,
/// including clamped routes for explicit table-owned locations outside `table_location`
/// (such as `write.data.path`, `write.folder-storage.path`, `write.metadata.path`, and
/// an out-of-root `metadata-location` parent directory).
///
/// Follows Iceberg REST specification precedence:
/// 1. Check `storage-credentials` first, extracting secrets strictly from `entry.config` while
///    inheriting non-secret S3 transport settings from `catalog_props -> table_config -> entry.config`.
/// 2. Clamp any ancestor/exact/scheme-only prefix covering `table_location` (or a validated
///    additional table-owned location) to that table location so broad bucket/warehouse
///    prefixes cannot hijack sibling tables.
/// 3. Preserve sub-prefixes under `table_location` (aligning leading raw path spelling with
///    `table_location`), sub-prefixes under out-of-root table locations, and unrelated non-empty
///    disjoint cloud prefixes as separate routes (rejecting `file://` and empty-path bucket roots).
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
    let Some(table_prefix) = parse_normalized_prefix(trimmed_table_location) else {
        return Ok(Vec::new());
    };
    if !is_routable_url(trimmed_table_location) {
        return Ok(Vec::new());
    }

    let parsed_additional_locations: Vec<(&str, NormalizedPrefix)> = additional_table_locations
        .iter()
        .filter_map(|extra| {
            let trimmed = extra.trim();
            let prefix = parse_normalized_prefix(trimmed)?;
            is_routable_disjoint_prefix_parsed(trimmed, &prefix).then_some((trimmed, prefix))
        })
        .collect();
    let out_of_root_extras: Vec<&NormalizedPrefix> = parsed_additional_locations
        .iter()
        .map(|(_, prefix)| prefix)
        .filter(|extra| prefix_covers(&table_prefix, extra).is_none())
        .collect();

    let mut best_table_match: Option<(PrefixRank, ExtractedCredential)> = None;
    let mut additional: Vec<(NormalizedPrefix, PrefixRank, String, ExtractedCredential)> =
        Vec::new();

    if let Some(entries) = storage_credentials {
        let mut usable_prefixes: Vec<NormalizedPrefix> = Vec::new();
        let mut disjoint_entries: Vec<(&str, NormalizedPrefix, ExtractedCredential)> = Vec::new();

        // Pass 1: extract credentials once for every usable entry and record all usable
        // prefixes so Pass 2 can make order-independent alignment decisions.
        for entry in entries {
            let Some(entry_prefix) = parse_normalized_prefix(&entry.prefix) else {
                continue;
            };
            if let Some(rank) = prefix_covers(&entry_prefix, &table_prefix) {
                let extracted = extract_covering_credential(
                    entry,
                    &entry_prefix,
                    trimmed_table_location,
                    catalog_props,
                    table_config,
                    None,
                )?;
                if !extracted.is_usable() {
                    continue;
                }
                usable_prefixes.push(entry_prefix);
                if best_table_match
                    .as_ref()
                    .is_none_or(|(best_rank, _)| rank >= *best_rank)
                {
                    best_table_match = Some((rank, extracted));
                }
            } else if is_routable_disjoint_prefix_parsed(&entry.prefix, &entry_prefix) {
                // Broad ancestors covering out-of-root table locations (e.g. a shared warehouse
                // prefix covering `write.data.path` and sibling tables) must not be installed
                // verbatim; defer them to Pass 3 so they are clamped strictly to the table's
                // validated `additional_table_locations`.
                let covers_extra_outside_table_roots = prefix_covers(&table_prefix, &entry_prefix)
                    .is_none()
                    && !out_of_root_extras
                        .iter()
                        .any(|extra| is_strict_ancestor(extra, &entry_prefix))
                    && out_of_root_extras
                        .iter()
                        .any(|extra| prefix_covers(&entry_prefix, extra).is_some());
                if covers_extra_outside_table_roots {
                    continue;
                }
                let extracted = extract_credential(
                    entry_prefix.scheme(),
                    &entry.prefix,
                    &entry.config,
                    catalog_props,
                    table_config,
                    Some(&entry.config),
                    None,
                )?;
                if !extracted.is_usable() {
                    continue;
                }
                usable_prefixes.push(entry_prefix.clone());
                disjoint_entries.push((entry.prefix.as_str(), entry_prefix, extracted));
            }
        }

        // Pass 2: install disjoint entries, rewriting percent-mismatched sub-prefixes only
        // when no higher-ranked usable entry already covers the aligned prefix.
        for (entry_raw, entry_prefix, extracted) in disjoint_entries {
            let (aligned_location, dedup_key, rank) = if let Some(aligned_location) =
                align_subprefix_location(trimmed_table_location, &table_prefix, &entry_prefix)
            {
                let Some(aligned_prefix) = parse_normalized_prefix(&aligned_location) else {
                    continue;
                };
                let Some(entry_rank) = prefix_covers(&entry_prefix, &aligned_prefix) else {
                    continue;
                };
                if usable_prefixes.iter().any(|other| {
                    prefix_covers(other, &aligned_prefix)
                        .is_some_and(|other_rank| other_rank > entry_rank)
                }) {
                    continue;
                }
                (aligned_location, aligned_prefix, entry_rank)
            } else {
                let Some(entry_rank) = prefix_covers(&entry_prefix, &entry_prefix) else {
                    continue;
                };
                (entry_raw.trim().to_string(), entry_prefix, entry_rank)
            };

            if let Some((_, existing_rank, existing_location, existing_extracted)) =
                additional.iter_mut().find(|(k, _, _, _)| k == &dedup_key)
            {
                if rank >= *existing_rank {
                    *existing_rank = rank;
                    *existing_location = aligned_location;
                    *existing_extracted = extracted;
                }
            } else {
                additional.push((dedup_key, rank, aligned_location, extracted));
            }
        }

        // Pass 3: bind clamped routes for explicit table-owned locations outside `table_location`
        // (e.g. `write.data.path` / `write.metadata.path`) when a covering `storage-credentials`
        // entry covers them and no route already covers them.
        for (trimmed_extra, extra_prefix) in &parsed_additional_locations {
            if best_table_match.is_some()
                && matches!(
                    prefix_covers(&table_prefix, extra_prefix),
                    Some((_, _, _, true))
                )
            {
                continue;
            }
            if additional.iter().any(|(prefix, _, _, _)| {
                matches!(prefix_covers(prefix, extra_prefix), Some((_, _, _, true)))
            }) {
                continue;
            }
            if let Some(rank) = prefix_covers(extra_prefix, extra_prefix) {
                let extracted = find_best_covering_credential(
                    trimmed_extra,
                    extra_prefix,
                    catalog_props,
                    table_config,
                    None,
                    entries,
                )?;
                if extracted.is_usable() {
                    additional.push((
                        extra_prefix.clone(),
                        rank,
                        (*trimmed_extra).to_string(),
                        extracted,
                    ));
                }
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
    if let Some((_, ExtractedCredential::Vended(credentials))) = best_table_match {
        result.push(ScopedTableStorageCredentials {
            location: trimmed_table_location.to_string(),
            credentials,
        });
    }
    for (_, _, location, extracted) in additional {
        if let ExtractedCredential::Vended(credentials) = extracted {
            result.push(ScopedTableStorageCredentials {
                location,
                credentials,
            });
        }
    }

    if !result.is_empty() || has_remote_signing {
        return Ok(result);
    }

    // Legacy `LoadTableResult.config` fallback when `storage-credentials` yields neither usable
    // vended credentials nor an authoritative remote-signing decision. Never synthesize vended
    // credentials from static `catalog_props` alone.
    if let ExtractedCredential::Vended(credentials) = extract_legacy_table_config_credential(
        &table_prefix,
        trimmed_table_location,
        catalog_props,
        table_config,
        None,
    )? {
        result.push(ScopedTableStorageCredentials {
            location: trimmed_table_location.to_string(),
            credentials,
        });
        let mut legacy_extra_prefixes: Vec<NormalizedPrefix> = Vec::new();
        for (trimmed_extra, extra_prefix) in &parsed_additional_locations {
            if matches!(
                prefix_covers(&table_prefix, extra_prefix),
                Some((_, _, _, true))
            ) || legacy_extra_prefixes
                .iter()
                .any(|prefix| matches!(prefix_covers(prefix, extra_prefix), Some((_, _, _, true))))
            {
                continue;
            }
            if let ExtractedCredential::Vended(extra_creds) =
                extract_legacy_table_config_credential(
                    extra_prefix,
                    trimmed_extra,
                    catalog_props,
                    table_config,
                    None,
                )?
            {
                legacy_extra_prefixes.push(extra_prefix.clone());
                result.push(ScopedTableStorageCredentials {
                    location: (*trimmed_extra).to_string(),
                    credentials: extra_creds,
                });
            }
        }
    }
    Ok(result)
}

/// Selects the best refreshed credential covering `target_location` from either
/// `LoadCredentialsResponse` (`table_config == None`) or a fallback `LoadTableResult`.
///
/// Inherits non-secret S3 endpoint settings from `s3_defaults` when the refresh response
/// omits `s3.endpoint`, `client.region`, or `s3.path-style-access`.
pub(crate) fn select_refreshed_storage_credential(
    target_location: &str,
    catalog_props: &HashMap<String, String>,
    s3_defaults: Option<&S3Endpoint>,
    storage_credentials: &[crate::r#gen::StorageCredential],
    table_config: Option<&HashMap<String, String>>,
) -> CatalogResult<RefreshedStorageCredential> {
    let trimmed_target = target_location.trim();
    let Some(target_prefix) = parse_normalized_prefix(trimmed_target) else {
        return Ok(RefreshedStorageCredential::NotFound);
    };
    if !is_routable_url(trimmed_target) {
        return Ok(RefreshedStorageCredential::NotFound);
    }

    match find_best_covering_credential(
        trimmed_target,
        &target_prefix,
        catalog_props,
        table_config,
        s3_defaults,
        storage_credentials,
    )? {
        ExtractedCredential::Vended(credentials) => {
            return Ok(RefreshedStorageCredential::Vended(credentials));
        }
        ExtractedCredential::RemoteSigning => {
            return Ok(RefreshedStorageCredential::RemoteSigning);
        }
        ExtractedCredential::None => {}
    }

    match extract_legacy_table_config_credential(
        &target_prefix,
        trimmed_target,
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
