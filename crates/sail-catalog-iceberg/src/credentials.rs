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

/// Returns a specificity rank if `prefix` covers `target` on a path segment boundary.
///
/// Full URL prefixes always outrank scheme-only prefixes, longer URL prefixes outrank
/// shorter ancestors, and exact raw-segment matches outrank percent-decoded fallback
/// matches of the same length.
fn prefix_covers(
    prefix: &NormalizedPrefix,
    target: &NormalizedPrefix,
) -> Option<(u8, usize, bool)> {
    match (prefix, target) {
        (NormalizedPrefix::SchemeOnly(p_scheme), target) if target.scheme() == p_scheme => {
            Some((0, p_scheme.len(), false))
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
            let exact_raw = t_raw_segments.starts_with(p_raw_segments);
            Some((1, p_segments.len(), exact_raw))
        }
        _ => None,
    }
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

#[cfg(test)]
fn is_routable_disjoint_prefix(raw: &str) -> bool {
    parse_normalized_prefix(raw)
        .is_some_and(|prefix| is_routable_disjoint_prefix_parsed(raw, &prefix))
}

/// Rewrites the leading `table_prefix` segments of a strict sub-prefix entry to match
/// `trimmed_table_location`'s raw spelling when they differ in percent-encoding (e.g.
/// `my%20table/data` under `my table`), so `storage_route_url` produces a prefix matching
/// Iceberg's raw `StoreContext` object paths.
fn align_subprefix_location(
    trimmed_table_location: &str,
    table_prefix: &NormalizedPrefix,
    entry_raw: &str,
    entry_prefix: &NormalizedPrefix,
) -> String {
    if let Some((_, _, false)) = prefix_covers(table_prefix, entry_prefix)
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
        return format!("{base}/{}", trailing.join("/"));
    }
    entry_raw.trim().to_string()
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
) -> CatalogResult<Option<TableStorageCredentials>> {
    // Remote signing is a separate delegation mechanism (e.g. Lakekeeper) and must not be
    // treated as vended credentials.
    if remote_signing_enabled(credential_config, table_config, catalog_props) {
        return Ok(None);
    }

    // Never emit `StorageCredential::S3Environment` for Iceberg REST; require both keys
    // strictly from the active credential layer so stale session tokens, expirations, or
    // static catalog properties are never mixed across layers.
    let Some(access_key_id) = non_empty_secret(secret_config, S3_ACCESS_KEY_ID_KEY) else {
        return Ok(None);
    };
    let Some(secret_access_key) = non_empty_secret(secret_config, S3_SECRET_ACCESS_KEY_KEY) else {
        return Ok(None);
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

    Ok(Some(TableStorageCredentials {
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
) -> CatalogResult<Option<TableStorageCredentials>> {
    match canonical_storage_scheme(scheme_hint).as_ref() {
        "s3" => extract_s3_credential(
            secret_config,
            catalog_props,
            table_config,
            credential_config,
            s3_defaults,
        ),
        "abfs" | "wasb" => Ok(extract_adls_credential(secret_config, location_hint)),
        "gs" => Ok(extract_gcs_credential(secret_config)),
        _ => Ok(None),
    }
}

type PrefixRank = (u8, usize, bool);

fn try_match_covering_entry(
    entry: &crate::r#gen::StorageCredential,
    entry_prefix: &NormalizedPrefix,
    target_location: &str,
    target_prefix: &NormalizedPrefix,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
) -> CatalogResult<Option<(PrefixRank, TableStorageCredentials)>> {
    let Some(rank) = prefix_covers(entry_prefix, target_prefix) else {
        return Ok(None);
    };
    let location_hint = if is_routable_url(&entry.prefix) {
        entry.prefix.as_str()
    } else {
        target_location
    };
    let Some(credentials) = extract_credential(
        entry_prefix.scheme(),
        location_hint,
        &entry.config,
        catalog_props,
        table_config,
        Some(&entry.config),
        s3_defaults,
    )?
    else {
        return Ok(None);
    };
    Ok(Some((rank, credentials)))
}

fn find_best_covering_credential(
    target_location: &str,
    target_prefix: &NormalizedPrefix,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
    storage_credentials: &[crate::r#gen::StorageCredential],
) -> CatalogResult<Option<TableStorageCredentials>> {
    let mut best: Option<(PrefixRank, TableStorageCredentials)> = None;
    for entry in storage_credentials {
        let Some(entry_prefix) = parse_normalized_prefix(&entry.prefix) else {
            continue;
        };
        let Some((rank, credentials)) = try_match_covering_entry(
            entry,
            &entry_prefix,
            target_location,
            target_prefix,
            catalog_props,
            table_config,
            s3_defaults,
        )?
        else {
            continue;
        };
        if best
            .as_ref()
            .is_none_or(|(best_rank, _)| rank >= *best_rank)
        {
            best = Some((rank, credentials));
        }
    }
    Ok(best.map(|(_, credentials)| credentials))
}

fn extract_legacy_table_config_credential(
    target_prefix: &NormalizedPrefix,
    target_location: &str,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
) -> CatalogResult<Option<TableStorageCredentials>> {
    let Some(table_cfg) = table_config else {
        return Ok(None);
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
///    `table_location`) and non-empty disjoint cloud prefixes as separate routes (rejecting
///    `file://` and empty-path bucket roots).
/// 4. Fall back to legacy `table_config` only when `storage-credentials` yields no usable
///    credentials, never synthesizing vended credentials from static `catalog_props`.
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

    let mut best_table_match: Option<(PrefixRank, TableStorageCredentials)> = None;
    let mut additional: Vec<(NormalizedPrefix, ScopedTableStorageCredentials)> = Vec::new();

    if let Some(entries) = storage_credentials {
        for entry in entries {
            let Some(entry_prefix) = parse_normalized_prefix(&entry.prefix) else {
                continue;
            };
            if let Some((rank, credentials)) = try_match_covering_entry(
                entry,
                &entry_prefix,
                trimmed_table_location,
                &table_prefix,
                catalog_props,
                table_config,
                None,
            )? {
                if best_table_match
                    .as_ref()
                    .is_none_or(|(best_rank, _)| rank >= *best_rank)
                {
                    best_table_match = Some((rank, credentials));
                }
            } else if prefix_covers(&entry_prefix, &table_prefix).is_none()
                && is_routable_disjoint_prefix_parsed(&entry.prefix, &entry_prefix)
            {
                let Some(credentials) = extract_credential(
                    entry_prefix.scheme(),
                    &entry.prefix,
                    &entry.config,
                    catalog_props,
                    table_config,
                    Some(&entry.config),
                    None,
                )?
                else {
                    continue;
                };
                let aligned_location = align_subprefix_location(
                    trimmed_table_location,
                    &table_prefix,
                    &entry.prefix,
                    &entry_prefix,
                );
                let dedup_key = parse_normalized_prefix(&aligned_location).unwrap_or(entry_prefix);
                let scoped = ScopedTableStorageCredentials {
                    location: aligned_location,
                    credentials,
                };
                if let Some((_, existing)) = additional.iter_mut().find(|(k, _)| k == &dedup_key) {
                    *existing = scoped;
                } else {
                    additional.push((dedup_key, scoped));
                }
            }
        }

        // Bind clamped routes for explicit table-owned locations outside `table_location`
        // (e.g. `write.data.path` / `write.metadata.path`) when a broad `storage-credentials`
        // entry covers them and no route already covers them.
        for extra in additional_table_locations {
            let trimmed_extra = extra.trim();
            let Some(extra_prefix) = parse_normalized_prefix(trimmed_extra) else {
                continue;
            };
            if !is_routable_disjoint_prefix_parsed(trimmed_extra, &extra_prefix) {
                continue;
            }
            if best_table_match.is_some()
                && matches!(
                    prefix_covers(&table_prefix, &extra_prefix),
                    Some((_, _, true))
                )
            {
                continue;
            }
            if additional.iter().any(|(prefix, _)| {
                matches!(prefix_covers(prefix, &extra_prefix), Some((_, _, true)))
            }) {
                continue;
            }
            if let Some(credentials) = find_best_covering_credential(
                trimmed_extra,
                &extra_prefix,
                catalog_props,
                table_config,
                None,
                entries,
            )? {
                additional.push((
                    extra_prefix,
                    ScopedTableStorageCredentials {
                        location: trimmed_extra.to_string(),
                        credentials,
                    },
                ));
            }
        }
    }

    let mut result = Vec::with_capacity(
        additional
            .len()
            .saturating_add(usize::from(best_table_match.is_some())),
    );
    if let Some((_, credentials)) = best_table_match {
        result.push(ScopedTableStorageCredentials {
            location: trimmed_table_location.to_string(),
            credentials,
        });
    }
    result.extend(additional.into_iter().map(|(_, scoped)| scoped));

    if !result.is_empty() {
        return Ok(result);
    }

    // Legacy `LoadTableResult.config` fallback when `storage-credentials` yields no usable
    // credentials. Never synthesize vended credentials from static `catalog_props` alone.
    if let Some(credentials) = extract_legacy_table_config_credential(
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
        for extra in additional_table_locations {
            let trimmed_extra = extra.trim();
            let Some(extra_prefix) = parse_normalized_prefix(trimmed_extra) else {
                continue;
            };
            if !is_routable_disjoint_prefix_parsed(trimmed_extra, &extra_prefix)
                || matches!(
                    prefix_covers(&table_prefix, &extra_prefix),
                    Some((_, _, true))
                )
                || legacy_extra_prefixes.iter().any(|prefix| {
                    matches!(prefix_covers(prefix, &extra_prefix), Some((_, _, true)))
                })
            {
                continue;
            }
            if let Some(extra_creds) = extract_legacy_table_config_credential(
                &extra_prefix,
                trimmed_extra,
                catalog_props,
                table_config,
                None,
            )? {
                legacy_extra_prefixes.push(extra_prefix);
                result.push(ScopedTableStorageCredentials {
                    location: trimmed_extra.to_string(),
                    credentials: extra_creds,
                });
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
pub(crate) fn extract_table_storage_credentials(
    table_location: &str,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    storage_credentials: Option<&[crate::r#gen::StorageCredential]>,
) -> CatalogResult<Vec<ScopedTableStorageCredentials>> {
    extract_table_storage_credentials_with_locations(
        table_location,
        &[],
        catalog_props,
        table_config,
        storage_credentials,
    )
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
) -> CatalogResult<Option<TableStorageCredentials>> {
    let trimmed_target = target_location.trim();
    let Some(target_prefix) = parse_normalized_prefix(trimmed_target) else {
        return Ok(None);
    };
    if !is_routable_url(trimmed_target) {
        return Ok(None);
    }

    if let Some(credentials) = find_best_covering_credential(
        trimmed_target,
        &target_prefix,
        catalog_props,
        table_config,
        s3_defaults,
        storage_credentials,
    )? {
        return Ok(Some(credentials));
    }

    extract_legacy_table_config_credential(
        &target_prefix,
        trimmed_target,
        catalog_props,
        table_config,
        s3_defaults,
    )
}

#[expect(clippy::unwrap_used)]
#[cfg(test)]
mod tests {
    use super::*;

    fn map(entries: &[(&str, &str)]) -> HashMap<String, String> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    fn cred(prefix: &str, entries: &[(&str, &str)]) -> crate::r#gen::StorageCredential {
        crate::r#gen::StorageCredential {
            prefix: prefix.to_string(),
            config: map(entries),
        }
    }

    #[test]
    fn extracts_s3_sts_static_region_only_and_path_style_variants() {
        let location = "s3://bucket/warehouse/db/tbl";

        // 1. Full STS credentials with custom endpoint, region, and path-style=true.
        let full = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("s3.access-key-id", "ASIA-KEY"),
                    ("s3.secret-access-key", "secret-val"),
                    ("s3.session-token", "tok-val"),
                    ("s3.session-token-expires-at-ms", "1800000000000"),
                    ("s3.endpoint", "http://127.0.0.1:8333"),
                    ("client.region", "us-west-2"),
                    ("s3.path-style-access", "true"),
                ],
            )]),
        )
        .unwrap();
        assert_eq!(
            full,
            vec![ScopedTableStorageCredentials {
                location: location.to_string(),
                credentials: TableStorageCredentials {
                    credential: StorageCredential::S3 {
                        access_key_id: "ASIA-KEY".to_string(),
                        secret_access_key: "secret-val".to_string(),
                        session_token: Some("tok-val".to_string()),
                        endpoint: Some(S3Endpoint {
                            url: "http://127.0.0.1:8333".to_string(),
                            region: Some("us-west-2".to_string()),
                            path_style_access: Some(true),
                        }),
                    },
                    expires_at_ms: Some(1_800_000_000_000),
                    access: StorageAccess::ReadWrite,
                },
            }]
        );

        // 2. Static keys without session token or endpoint.
        let static_keys = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("s3.access-key-id", "AKIA-STATIC"),
                    ("s3.secret-access-key", "static-secret"),
                ],
            )]),
        )
        .unwrap();
        assert_eq!(
            static_keys,
            vec![ScopedTableStorageCredentials {
                location: location.to_string(),
                credentials: TableStorageCredentials {
                    credential: StorageCredential::S3 {
                        access_key_id: "AKIA-STATIC".to_string(),
                        secret_access_key: "static-secret".to_string(),
                        session_token: None,
                        endpoint: None,
                    },
                    expires_at_ms: None,
                    access: StorageAccess::ReadWrite,
                },
            }]
        );

        // 3. AWS S3 with client.region only (no s3.endpoint).
        let region_only = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("s3.access-key-id", "ASIA-AWS"),
                    ("s3.secret-access-key", "aws-secret"),
                    ("s3.session-token", "aws-tok"),
                    ("client.region", "eu-central-1"),
                ],
            )]),
        )
        .unwrap();
        assert_eq!(
            region_only[0].credentials.credential,
            StorageCredential::S3 {
                access_key_id: "ASIA-AWS".to_string(),
                secret_access_key: "aws-secret".to_string(),
                session_token: Some("aws-tok".to_string()),
                endpoint: Some(S3Endpoint {
                    url: String::new(),
                    region: Some("eu-central-1".to_string()),
                    path_style_access: None,
                }),
            }
        );

        // 4. Custom endpoint with explicit s3.path-style-access=false.
        let virtual_hosted = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("s3.access-key-id", "AKIA-VH"),
                    ("s3.secret-access-key", "vh-secret"),
                    ("s3.endpoint", "https://s3.custom.example"),
                    ("s3.path-style-access", "FALSE"),
                ],
            )]),
        )
        .unwrap();
        assert_eq!(
            virtual_hosted[0].credentials.credential.s3_endpoint(),
            Some(&S3Endpoint {
                url: "https://s3.custom.example".to_string(),
                region: None,
                path_style_access: Some(false),
            })
        );
    }

    #[test]
    fn invalid_or_userinfo_s3_endpoint_fails_closed() {
        let location = "s3://bucket/warehouse/db/tbl";

        for bad_endpoint in [
            "ftp://invalid.example",
            "https://user:secret-pass@s3.example.com",
            "https://user@s3.example.com",
            "https://s3.example.com?foo=bar",
            "https://s3.example.com#frag",
            "not-a-url",
        ] {
            let err = extract_table_storage_credentials(
                location,
                &HashMap::new(),
                None,
                Some(&[cred(
                    location,
                    &[
                        ("s3.access-key-id", "AKIA-BAD"),
                        ("s3.secret-access-key", "bad-secret"),
                        ("s3.endpoint", bad_endpoint),
                    ],
                )]),
            )
            .unwrap_err();
            assert!(
                matches!(err, CatalogError::NotSupported(_)),
                "expected fail-closed NotSupported for {bad_endpoint}, got {err:?}"
            );
            assert!(
                !err.to_string().contains("secret-pass"),
                "endpoint userinfo leaked in error: {err}"
            );

            let refresh_err = select_refreshed_storage_credential(
                location,
                &HashMap::new(),
                None,
                &[cred(
                    location,
                    &[
                        ("s3.access-key-id", "AKIA-BAD"),
                        ("s3.secret-access-key", "bad-secret"),
                        ("s3.endpoint", bad_endpoint),
                    ],
                )],
                None,
            )
            .unwrap_err();
            assert!(
                matches!(refresh_err, CatalogError::NotSupported(_)),
                "expected fail-closed NotSupported on refresh for {bad_endpoint}, got {refresh_err:?}"
            );
        }
    }

    #[test]
    fn remote_signing_guard_and_no_s3_environment() {
        let location = "s3://bucket/warehouse/db/tbl";

        // Lakekeeper pattern: table config sets s3.remote-signing-enabled=true alongside
        // storage-credentials and an internal s3.endpoint.
        let table_cfg = map(&[
            ("s3.remote-signing-enabled", "true"),
            ("s3.endpoint", "http://seaweedfs:8333"),
        ]);
        let creds = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            Some(&table_cfg),
            Some(&[cred(
                location,
                &[
                    ("s3.access-key-id", "placeholder-key"),
                    ("s3.secret-access-key", "placeholder-secret"),
                ],
            )]),
        )
        .unwrap();
        assert!(creds.is_empty());

        // Entry-level s3.remote-signing-enabled=true is also ignored.
        let entry_remote = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("s3.remote-signing-enabled", "TRUE"),
                    ("s3.access-key-id", "key"),
                    ("s3.secret-access-key", "secret"),
                ],
            )]),
        )
        .unwrap();
        assert!(entry_remote.is_empty());

        // s3.endpoint without access keys must NOT emit S3Environment.
        let endpoint_only = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            Some(&map(&[("s3.endpoint", "http://seaweedfs:8333")])),
            None,
        )
        .unwrap();
        assert!(endpoint_only.is_empty());

        // Partial S3 keys (missing secret) must NOT emit credentials.
        let partial = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(location, &[("s3.access-key-id", "only-key")])]),
        )
        .unwrap();
        assert!(partial.is_empty());
    }

    #[test]
    fn extracts_adls_sas_credentials_case_insensitive_and_rejects_mismatched_account() {
        let location = "abfss://container@MyAccount.dfs.core.windows.net/warehouse/tbl";

        // 1. Exact host match (case-insensitive config key matching, preferred over another account key).
        let by_host = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                "abfss://container@MyAccount.dfs.core.windows.net/warehouse",
                &[
                    ("adls.sas-token.other.dfs.core.windows.net", "sv=other"),
                    (
                        "adls.sas-token.myaccount.dfs.core.windows.net",
                        "sv=2024&sig=abc%26def%3D",
                    ),
                    (
                        "adls.sas-token-expires-at-ms.MYACCOUNT.dfs.core.windows.net",
                        "1900000000000",
                    ),
                ],
            )]),
        )
        .unwrap();
        assert_eq!(
            by_host,
            vec![ScopedTableStorageCredentials {
                location: location.to_string(),
                credentials: TableStorageCredentials {
                    credential: StorageCredential::AzureSas {
                        token: "sv=2024&sig=abc%26def%3D".to_string(),
                    },
                    expires_at_ms: Some(1_900_000_000_000),
                    access: StorageAccess::ReadWrite,
                },
            }]
        );

        // 2. Short storage account name match (case-insensitive).
        let by_account = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("adls.sas-token.other", "sv=other"),
                    ("adls.sas-token.myaccount", "sv=short"),
                    ("adls.sas-token-expires-at-ms.myaccount", "1900000001000"),
                ],
            )]),
        )
        .unwrap();
        assert_eq!(
            by_account[0].credentials,
            TableStorageCredentials {
                credential: StorageCredential::AzureSas {
                    token: "sv=short".to_string(),
                },
                expires_at_ms: Some(1_900_000_001_000),
                access: StorageAccess::ReadWrite,
            }
        );

        // 3. Single mismatched account SAS token must be rejected (never sent to wrong account).
        let mismatched = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    (
                        "adls.sas-token.otheraccount.dfs.core.windows.net",
                        "sv=wrong",
                    ),
                    (
                        "adls.sas-token-expires-at-ms.otheraccount.dfs.core.windows.net",
                        "1900000002000",
                    ),
                ],
            )]),
        )
        .unwrap();
        assert!(mismatched.is_empty());

        // 4. Multiple unmatched keys are also rejected.
        let ambiguous = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("adls.sas-token.acct-a", "sv=a"),
                    ("adls.sas-token.acct-b", "sv=b"),
                ],
            )]),
        )
        .unwrap();
        assert!(ambiguous.is_empty());
    }

    #[test]
    fn extracts_gcs_oauth2_credentials() {
        let location = "gs://my-bucket/warehouse/db/tbl";
        let creds = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("gcs.oauth2.token", "ya29.test-token"),
                    ("gcs.oauth2.token-expires-at", "1950000000000"),
                ],
            )]),
        )
        .unwrap();
        assert_eq!(
            creds,
            vec![ScopedTableStorageCredentials {
                location: location.to_string(),
                credentials: TableStorageCredentials {
                    credential: StorageCredential::GcsOauth {
                        token: "ya29.test-token".to_string(),
                    },
                    expires_at_ms: Some(1_950_000_000_000),
                    access: StorageAccess::ReadWrite,
                },
            }]
        );
    }

    #[test]
    fn precedence_and_secret_layer_isolation() {
        let location = "s3://bucket/warehouse/db/tbl";
        let catalog_props = map(&[
            ("s3.endpoint", "http://catalog-endpoint:9000"),
            ("client.region", "us-east-1"),
            ("s3.path-style-access", "true"),
            ("s3.access-key-id", "cat-key"),
            ("s3.secret-access-key", "cat-secret"),
            ("s3.session-token", "cat-stale-tok"),
            ("s3.session-token-expires-at-ms", "1111111111111"),
        ]);
        let table_cfg = map(&[
            ("client.region", "us-west-2"),
            ("s3.access-key-id", "tbl-key"),
            ("s3.secret-access-key", "tbl-secret"),
            ("s3.session-token", "tbl-stale-tok"),
            ("s3.session-token-expires-at-ms", "1222222222222"),
        ]);
        // Static keys in storage-credentials (no session token or expiry) must NEVER inherit
        // stale session token or expiry from table_config or catalog_props, while still
        // inheriting non-secret transport settings (endpoint, region, path-style-access).
        let entry = cred(
            location,
            &[
                ("s3.access-key-id", "cred-key"),
                ("s3.secret-access-key", "cred-secret"),
            ],
        );

        let merged = extract_table_storage_credentials(
            location,
            &catalog_props,
            Some(&table_cfg),
            Some(&[entry]),
        )
        .unwrap();
        assert_eq!(
            merged,
            vec![ScopedTableStorageCredentials {
                location: location.to_string(),
                credentials: TableStorageCredentials {
                    credential: StorageCredential::S3 {
                        access_key_id: "cred-key".to_string(),
                        secret_access_key: "cred-secret".to_string(),
                        session_token: None,
                        endpoint: Some(S3Endpoint {
                            url: "http://catalog-endpoint:9000".to_string(),
                            region: Some("us-west-2".to_string()),
                            path_style_access: Some(true),
                        }),
                    },
                    expires_at_ms: None,
                    access: StorageAccess::ReadWrite,
                },
            }]
        );

        // Partial keys in storage-credentials must NOT be completed from lower layers;
        // falling back to table_config uses table_config's complete credential cleanly.
        let partial_entry = cred(location, &[("s3.access-key-id", "partial-cred-key")]);
        let fallback_from_partial = extract_table_storage_credentials(
            location,
            &catalog_props,
            Some(&table_cfg),
            Some(&[partial_entry]),
        )
        .unwrap();
        assert_eq!(
            fallback_from_partial[0].credentials,
            TableStorageCredentials {
                credential: StorageCredential::S3 {
                    access_key_id: "tbl-key".to_string(),
                    secret_access_key: "tbl-secret".to_string(),
                    session_token: Some("tbl-stale-tok".to_string()),
                    endpoint: Some(S3Endpoint {
                        url: "http://catalog-endpoint:9000".to_string(),
                        region: Some("us-west-2".to_string()),
                        path_style_access: Some(true),
                    }),
                },
                expires_at_ms: Some(1_222_222_222_222),
                access: StorageAccess::ReadWrite,
            }
        );

        // Legacy table_config fallback when storage-credentials is empty.
        let table_cfg_static = map(&[
            ("client.region", "us-west-2"),
            ("s3.access-key-id", "tbl-key"),
            ("s3.secret-access-key", "tbl-secret"),
        ]);
        let legacy = extract_table_storage_credentials(
            location,
            &catalog_props,
            Some(&table_cfg_static),
            Some(&[]),
        )
        .unwrap();
        assert_eq!(
            legacy,
            vec![ScopedTableStorageCredentials {
                location: location.to_string(),
                credentials: TableStorageCredentials {
                    credential: StorageCredential::S3 {
                        access_key_id: "tbl-key".to_string(),
                        secret_access_key: "tbl-secret".to_string(),
                        session_token: None,
                        endpoint: Some(S3Endpoint {
                            url: "http://catalog-endpoint:9000".to_string(),
                            region: Some("us-west-2".to_string()),
                            path_style_access: Some(true),
                        }),
                    },
                    expires_at_ms: None,
                    access: StorageAccess::ReadWrite,
                },
            }]
        );
    }

    #[test]
    fn static_catalog_props_and_cross_cloud_never_install_vended_credentials() {
        let catalog_props_with_s3 = map(&[
            ("s3.access-key-id", "static-cat-key"),
            ("s3.secret-access-key", "static-cat-secret"),
            ("s3.endpoint", "http://minio:9000"),
        ]);

        // Static catalog_props S3 keys must NEVER install onto file://, abfs://, gs://,
        // or credential-less s3:// tables.
        for location in [
            "file:///tmp/warehouse/db/tbl",
            "abfss://container@acct.dfs.core.windows.net/db/tbl",
            "gs://my-bucket/db/tbl",
            "s3://my-bucket/db/tbl",
        ] {
            let none_cfg =
                extract_table_storage_credentials(location, &catalog_props_with_s3, None, None)
                    .unwrap();
            assert!(
                none_cfg.is_empty(),
                "expected no vended credentials for {location} with None table_config"
            );

            let empty_cfg = extract_table_storage_credentials(
                location,
                &catalog_props_with_s3,
                Some(&HashMap::new()),
                Some(&[]),
            )
            .unwrap();
            assert!(
                empty_cfg.is_empty(),
                "expected no vended credentials for {location} with empty table_config"
            );
        }

        // Strict cloud-scheme matching: S3 keys on abfs/gs/file entries, or ADLS/GCS keys
        // on s3 entries, must NEVER fall back across clouds.
        let s3_on_abfs = extract_table_storage_credentials(
            "abfss://container@acct.dfs.core.windows.net/db/tbl",
            &HashMap::new(),
            None,
            Some(&[cred(
                "abfss://container@acct.dfs.core.windows.net/db/tbl",
                &[
                    ("s3.access-key-id", "cross-cloud-key"),
                    ("s3.secret-access-key", "cross-cloud-secret"),
                ],
            )]),
        )
        .unwrap();
        assert!(s3_on_abfs.is_empty());

        let s3_on_gcs = extract_table_storage_credentials(
            "gs://bucket/db/tbl",
            &HashMap::new(),
            None,
            Some(&[cred(
                "gs://bucket/db/tbl",
                &[
                    ("s3.access-key-id", "cross-cloud-key"),
                    ("s3.secret-access-key", "cross-cloud-secret"),
                ],
            )]),
        )
        .unwrap();
        assert!(s3_on_gcs.is_empty());

        let gcs_on_s3 = extract_table_storage_credentials(
            "s3://bucket/db/tbl",
            &HashMap::new(),
            None,
            Some(&[cred(
                "s3://bucket/db/tbl",
                &[("gcs.oauth2.token", "ya29.cross-cloud")],
            )]),
        )
        .unwrap();
        assert!(gcs_on_s3.is_empty());

        let s3_on_file = extract_table_storage_credentials(
            "file:///tmp/warehouse/db/tbl",
            &HashMap::new(),
            None,
            Some(&[cred(
                "file:///tmp/warehouse/db/tbl",
                &[
                    ("s3.access-key-id", "file-key"),
                    ("s3.secret-access-key", "file-secret"),
                ],
            )]),
        )
        .unwrap();
        assert!(s3_on_file.is_empty());
    }

    #[test]
    fn prefix_clamping_multi_prefix_and_scheme_aliases() {
        let location = "s3://bucket/warehouse/db/t1";

        let creds = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[
                // Scheme-only prefix (lowest specificity)
                cred(
                    "s3://",
                    &[
                        ("s3.access-key-id", "scheme-key"),
                        ("s3.secret-access-key", "scheme-secret"),
                    ],
                ),
                // Bucket ancestor (covers table_location -> clamped to table_location)
                cred(
                    "s3://bucket",
                    &[
                        ("s3.access-key-id", "bucket-key"),
                        ("s3.secret-access-key", "bucket-secret"),
                    ],
                ),
                // Longer warehouse ancestor using s3a alias (should win and be clamped to location)
                cred(
                    "s3a://bucket/warehouse/",
                    &[
                        ("s3.access-key-id", "warehouse-key"),
                        ("s3.secret-access-key", "warehouse-secret"),
                    ],
                ),
                // Sibling table prefix starting with same bytes (`t10`) must NOT cover `t1`
                cred(
                    "s3://bucket/warehouse/db/t10",
                    &[
                        ("s3.access-key-id", "sibling-key"),
                        ("s3.secret-access-key", "sibling-secret"),
                    ],
                ),
                // Sub-prefix under table_location (preserved as separate route)
                cred(
                    "s3://bucket/warehouse/db/t1/data",
                    &[
                        ("s3.access-key-id", "data-key"),
                        ("s3.secret-access-key", "data-secret"),
                    ],
                ),
                // Disjoint external prefix with non-empty path (preserved as separate route)
                cred(
                    "s3://other-bucket/imported/data",
                    &[
                        ("s3.access-key-id", "ext-key"),
                        ("s3.secret-access-key", "ext-secret"),
                    ],
                ),
                // Disjoint empty-path bucket roots MUST be rejected (SEC-2)
                cred(
                    "s3://hijack-bucket",
                    &[
                        ("s3.access-key-id", "hijack-key"),
                        ("s3.secret-access-key", "hijack-secret"),
                    ],
                ),
                cred(
                    "s3://hijack-bucket-slash/",
                    &[
                        ("s3.access-key-id", "hijack-key-2"),
                        ("s3.secret-access-key", "hijack-secret-2"),
                    ],
                ),
                // Disjoint file:/// and dot-traversal prefixes MUST be rejected (SEC-2)
                cred(
                    "file:///tmp/hijack",
                    &[
                        ("s3.access-key-id", "file-key"),
                        ("s3.secret-access-key", "file-secret"),
                    ],
                ),
                cred(
                    "s3://other-bucket/../escape",
                    &[
                        ("s3.access-key-id", "escape-key"),
                        ("s3.secret-access-key", "escape-secret"),
                    ],
                ),
            ]),
        )
        .unwrap();

        assert_eq!(creds.len(), 4);
        // First route is clamped to table_location using the longest ancestor (`s3a://bucket/warehouse`).
        assert_eq!(creds[0].location, location);
        assert_eq!(
            creds[0].credentials.credential,
            StorageCredential::S3 {
                access_key_id: "warehouse-key".to_string(),
                secret_access_key: "warehouse-secret".to_string(),
                session_token: None,
                endpoint: None,
            }
        );
        // Additional routes preserve only safe, non-empty prefixes.
        let other_locations: Vec<&str> = creds[1..].iter().map(|c| c.location.as_str()).collect();
        assert_eq!(
            other_locations,
            vec![
                "s3://bucket/warehouse/db/t10",
                "s3://bucket/warehouse/db/t1/data",
                "s3://other-bucket/imported/data",
            ]
        );

        // abfss <-> abfs alias normalization with matching authority case.
        let abfs_creds = extract_table_storage_credentials(
            "abfs://container@acct.dfs.core.windows.net/db/t1",
            &HashMap::new(),
            None,
            Some(&[cred(
                "abfss://container@acct.dfs.core.windows.net/db",
                &[("adls.sas-token.acct.dfs.core.windows.net", "sv=alias")],
            )]),
        )
        .unwrap();
        assert_eq!(abfs_creds.len(), 1);
        assert_eq!(
            abfs_creds[0].location,
            "abfs://container@acct.dfs.core.windows.net/db/t1"
        );
        assert_eq!(
            abfs_creds[0].credentials.credential,
            StorageCredential::AzureSas {
                token: "sv=alias".to_string(),
            }
        );
    }

    #[test]
    fn select_refreshed_inherits_s3_defaults_over_catalog_props() {
        let catalog_props = map(&[
            ("s3.endpoint", "http://catalog-default:9000"),
            ("client.region", "us-east-1"),
            ("s3.session-token", "cat-stale-tok"),
            ("s3.session-token-expires-at-ms", "1000000000000"),
        ]);
        let defaults = S3Endpoint {
            url: "http://table-endpoint:8333".to_string(),
            region: Some("eu-west-1".to_string()),
            path_style_access: Some(true),
        };
        let refreshed = select_refreshed_storage_credential(
            "s3://bucket/warehouse/db/t1",
            &catalog_props,
            Some(&defaults),
            &[cred(
                "s3://bucket/warehouse",
                &[
                    ("s3.access-key-id", "ASIA-NEW"),
                    ("s3.secret-access-key", "new-secret"),
                    ("s3.session-token", "new-token"),
                    ("s3.session-token-expires-at-ms", "2000000000000"),
                ],
            )],
            None,
        )
        .unwrap()
        .unwrap();

        assert_eq!(
            refreshed,
            TableStorageCredentials {
                credential: StorageCredential::S3 {
                    access_key_id: "ASIA-NEW".to_string(),
                    secret_access_key: "new-secret".to_string(),
                    session_token: Some("new-token".to_string()),
                    endpoint: Some(defaults),
                },
                expires_at_ms: Some(2_000_000_000_000),
                access: StorageAccess::ReadWrite,
            }
        );
    }

    #[test]
    fn cloud_authority_case_is_preserved_for_selection_and_disjoint_dedup() {
        // Table at `s3://TestBucket/wh/multi_case` with both `TestBucket` and `testbucket`
        // credentials must bind `KEY_UPPER` to the table and NOT let `KEY_WRONG_LOWER` overwrite it.
        let location = "s3://TestBucket/wh/multi_case";
        let creds = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[
                cred(
                    "s3://TestBucket/wh/multi_case",
                    &[
                        ("s3.access-key-id", "KEY_UPPER"),
                        ("s3.secret-access-key", "secret-upper"),
                    ],
                ),
                cred(
                    "s3://testbucket/wh/multi_case",
                    &[
                        ("s3.access-key-id", "KEY_WRONG_LOWER"),
                        ("s3.secret-access-key", "secret-lower"),
                    ],
                ),
            ]),
        )
        .unwrap();
        assert_eq!(creds.len(), 2);
        assert_eq!(creds[0].location, location);
        assert_eq!(
            creds[0].credentials.credential,
            StorageCredential::S3 {
                access_key_id: "KEY_UPPER".to_string(),
                secret_access_key: "secret-upper".to_string(),
                session_token: None,
                endpoint: None,
            }
        );
        // The `testbucket` entry is kept strictly as a separate disjoint route, never clobbering `TestBucket`.
        assert_eq!(creds[1].location, "s3://testbucket/wh/multi_case");
        assert_eq!(
            creds[1].credentials.credential,
            StorageCredential::S3 {
                access_key_id: "KEY_WRONG_LOWER".to_string(),
                secret_access_key: "secret-lower".to_string(),
                session_token: None,
                endpoint: None,
            }
        );

        // `s3a://` alias with matching bucket case still covers `s3://TestBucket/...`.
        let alias = select_refreshed_storage_credential(
            location,
            &HashMap::new(),
            None,
            &[
                cred(
                    "s3a://TestBucket/wh",
                    &[
                        ("s3.access-key-id", "KEY_ALIAS_UPPER"),
                        ("s3.secret-access-key", "secret-alias"),
                    ],
                ),
                cred(
                    "s3://testbucket/wh/multi_case",
                    &[
                        ("s3.access-key-id", "KEY_WRONG_LOWER"),
                        ("s3.secret-access-key", "secret-lower"),
                    ],
                ),
            ],
            None,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            alias.credential,
            StorageCredential::S3 {
                access_key_id: "KEY_ALIAS_UPPER".to_string(),
                secret_access_key: "secret-alias".to_string(),
                session_token: None,
                endpoint: None,
            }
        );

        // Disjoint cross-case prefixes `s3://TestBucket/disjoint_case` and
        // `s3://testbucket/disjoint_case` must BOTH be preserved without deduplicating away `TestBucket`.
        let disjoint = extract_table_storage_credentials(
            "s3://icebucket/wh/tbl",
            &HashMap::new(),
            None,
            Some(&[
                cred(
                    "s3://TestBucket/disjoint_case",
                    &[
                        ("s3.access-key-id", "KEY_DISJ_UP"),
                        ("s3.secret-access-key", "secret-up"),
                    ],
                ),
                cred(
                    "s3://testbucket/disjoint_case",
                    &[
                        ("s3.access-key-id", "KEY_DISJ_LO"),
                        ("s3.secret-access-key", "secret-lo"),
                    ],
                ),
            ]),
        )
        .unwrap();
        assert_eq!(disjoint.len(), 2);
        assert_eq!(disjoint[0].location, "s3://TestBucket/disjoint_case");
        assert_eq!(disjoint[1].location, "s3://testbucket/disjoint_case");
        assert_eq!(
            disjoint[0].credentials.credential,
            StorageCredential::S3 {
                access_key_id: "KEY_DISJ_UP".to_string(),
                secret_access_key: "secret-up".to_string(),
                session_token: None,
                endpoint: None,
            }
        );
        assert_eq!(
            disjoint[1].credentials.credential,
            StorageCredential::S3 {
                access_key_id: "KEY_DISJ_LO".to_string(),
                secret_access_key: "secret-lo".to_string(),
                session_token: None,
                endpoint: None,
            }
        );

        // GCS folds `gcs` -> `gs` for matching bucket case while keeping mismatched bucket case distinct.
        let gcs = extract_table_storage_credentials(
            "gcs://mygcsbucket/wh/tbl",
            &HashMap::new(),
            None,
            Some(&[cred(
                "gs://mygcsbucket/wh",
                &[("gcs.oauth2.token", "ya29.gcs-alias")],
            )]),
        )
        .unwrap();
        assert_eq!(gcs.len(), 1);
        assert_eq!(gcs[0].location, "gcs://mygcsbucket/wh/tbl");
        assert_eq!(
            gcs[0].credentials.credential,
            StorageCredential::GcsOauth {
                token: "ya29.gcs-alias".to_string(),
            }
        );

        let gcs_case_mismatch = select_refreshed_storage_credential(
            "gcs://MyGcsBucket/wh/tbl",
            &HashMap::new(),
            None,
            &[cred(
                "gs://mygcsbucket/wh",
                &[("gcs.oauth2.token", "ya29.gcs-lower")],
            )],
            None,
        )
        .unwrap();
        assert!(gcs_case_mismatch.is_none());

        let az_case_mismatch = select_refreshed_storage_credential(
            "abfss://container@MyAccount.dfs.core.windows.net/wh/tbl",
            &HashMap::new(),
            None,
            &[cred(
                "abfs://container@myaccount.dfs.core.windows.net/wh",
                &[("adls.sas-token.myaccount.dfs.core.windows.net", "sv=lower")],
            )],
            None,
        )
        .unwrap();
        assert!(az_case_mismatch.is_none());
    }

    #[test]
    fn prefix_matching_normalizes_spaces_percent_encoding_and_utf8_while_rejecting_traversal() {
        fn s3_key(k: &str) -> [(&'static str, &str); 2] {
            [
                ("s3.access-key-id", k),
                ("s3.secret-access-key", "secret-val"),
            ]
        }

        // Space vs %20 in both directions (location vs prefix), plus sub-prefix preservation.
        for (location, prefix, key) in [
            (
                "s3://icebucket/ice/db/sp4/my table",
                "s3://icebucket/ice/db/sp4/my%20table",
                "KEY_SPACE_PCT20",
            ),
            (
                "s3://icebucket/ice/db/sp4/my%20table",
                "s3://icebucket/ice/db/sp4/my table",
                "KEY_PCT20_SPACE",
            ),
            (
                "s3://icebucket/ice/db/sp5/café",
                "s3://icebucket/ice/db/sp5/caf%C3%A9",
                "KEY_UTF8_UPPER",
            ),
            (
                "s3://icebucket/ice/db/sp5/caf%c3%a9",
                "s3://icebucket/ice/db/sp5/café",
                "KEY_UTF8_LOWER",
            ),
            (
                "s3://icebucket/ice/db/a+b/tbl",
                "s3://icebucket/ice/db/a+b",
                "KEY_PLUS_PRESERVED",
            ),
        ] {
            let extracted = extract_table_storage_credentials(
                location,
                &HashMap::new(),
                None,
                Some(&[cred(prefix, &s3_key(key))]),
            )
            .unwrap();
            assert_eq!(extracted.len(), 1, "location={location}, prefix={prefix}");
            assert_eq!(extracted[0].location, location);
            assert_eq!(
                extracted[0].credentials.credential,
                StorageCredential::S3 {
                    access_key_id: key.to_string(),
                    secret_access_key: "secret-val".to_string(),
                    session_token: None,
                    endpoint: None,
                }
            );

            let refreshed = select_refreshed_storage_credential(
                location,
                &HashMap::new(),
                None,
                &[cred(prefix, &s3_key(key))],
                None,
            )
            .unwrap()
            .unwrap();
            assert_eq!(
                refreshed.credential,
                StorageCredential::S3 {
                    access_key_id: key.to_string(),
                    secret_access_key: "secret-val".to_string(),
                    session_token: None,
                    endpoint: None,
                }
            );
        }

        // `+` is NOT equivalent to space in URL paths.
        let plus_vs_space = extract_table_storage_credentials(
            "s3://icebucket/ice/db/a+b",
            &HashMap::new(),
            None,
            Some(&[cred("s3://icebucket/ice/db/a b", &s3_key("KEY_WRONG"))]),
        )
        .unwrap();
        assert_eq!(plus_vs_space.len(), 1);
        assert_eq!(plus_vs_space[0].location, "s3://icebucket/ice/db/a b");

        // Encoded slash `%2F` does NOT cross segment boundaries to cover `a/b`.
        let encoded_slash = select_refreshed_storage_credential(
            "s3://icebucket/a/b",
            &HashMap::new(),
            None,
            &[cred("s3://icebucket/a%2Fb", &s3_key("KEY_SLASH"))],
            None,
        )
        .unwrap();
        assert!(encoded_slash.is_none());

        // Raw and encoded traversal, query, fragment, and backslash prefixes are still rejected.
        for evil in [
            "s3://icebucket/ice/db/sp4/../sp4/my%20table",
            "s3://icebucket/ice/db/%2e%2e/ice/db/sp4/my%20table",
            "s3://icebucket/ice/db/.%2e/other",
            "s3://icebucket/ice/db/sp4/my%20table?x=1",
            "s3://icebucket/ice/db/sp4/my%20table#frag",
            "s3://icebucket/ice\\db/sp4/my%20table",
        ] {
            let res = extract_table_storage_credentials(
                "s3://icebucket/ice/db/sp4/my table",
                &HashMap::new(),
                None,
                Some(&[cred(evil, &s3_key("KEY_EVIL"))]),
            )
            .unwrap();
            assert!(res.is_empty(), "evil prefix must be rejected: {evil}");
        }
    }

    #[test]
    fn exact_raw_segment_match_outranks_percent_decoded_fallback() {
        fn s3_key(k: &str) -> [(&'static str, &str); 2] {
            [
                ("s3.access-key-id", k),
                ("s3.secret-access-key", "secret-val"),
            ]
        }

        let pct_entry = cred("s3://icebucket/ice/db/my%20table", &s3_key("KEY_PCT20"));
        let space_entry = cred("s3://icebucket/ice/db/my table", &s3_key("KEY_SPACE"));
        let ancestor_entry = cred("s3://icebucket/ice/db", &s3_key("KEY_ANCESTOR"));

        for (target, expected_key) in [
            ("s3://icebucket/ice/db/my%20table", "KEY_PCT20"),
            ("s3://icebucket/ice/db/my table", "KEY_SPACE"),
        ] {
            for entries in [
                vec![pct_entry.clone(), space_entry.clone()],
                vec![space_entry.clone(), pct_entry.clone()],
            ] {
                let extracted = extract_table_storage_credentials(
                    target,
                    &HashMap::new(),
                    None,
                    Some(&entries),
                )
                .unwrap();
                assert_eq!(extracted.len(), 1, "target={target}");
                assert_eq!(extracted[0].location, target);
                assert_eq!(
                    extracted[0].credentials.credential,
                    StorageCredential::S3 {
                        access_key_id: expected_key.to_string(),
                        secret_access_key: "secret-val".to_string(),
                        session_token: None,
                        endpoint: None,
                    },
                    "target={target}"
                );

                let refreshed = select_refreshed_storage_credential(
                    target,
                    &HashMap::new(),
                    None,
                    &entries,
                    None,
                )
                .unwrap()
                .unwrap();
                assert_eq!(
                    refreshed.credential,
                    StorageCredential::S3 {
                        access_key_id: expected_key.to_string(),
                        secret_access_key: "secret-val".to_string(),
                        session_token: None,
                        endpoint: None,
                    },
                    "refresh target={target}"
                );
            }
        }

        // Longer percent-decoded match still outranks a shorter exact-raw ancestor.
        let longer_wins = extract_table_storage_credentials(
            "s3://icebucket/ice/db/my table",
            &HashMap::new(),
            None,
            Some(&[ancestor_entry, pct_entry]),
        )
        .unwrap();
        assert_eq!(longer_wins.len(), 1);
        assert_eq!(
            longer_wins[0].credentials.credential,
            StorageCredential::S3 {
                access_key_id: "KEY_PCT20".to_string(),
                secret_access_key: "secret-val".to_string(),
                session_token: None,
                endpoint: None,
            }
        );

        // Disjoint prefixes with identical decoded segments but different raw segments
        // (`my%20table` vs `my table`) are preserved separately rather than deduplicated.
        let disjoint = extract_table_storage_credentials(
            "s3://icebucket/ice/db/other_table",
            &HashMap::new(),
            None,
            Some(&[
                cred("s3://icebucket/ice/db/my%20table", &s3_key("KEY_PCT20")),
                cred("s3://icebucket/ice/db/my table", &s3_key("KEY_SPACE")),
            ]),
        )
        .unwrap();
        assert_eq!(disjoint.len(), 2);
        assert_eq!(disjoint[0].location, "s3://icebucket/ice/db/my%20table");
        assert_eq!(disjoint[1].location, "s3://icebucket/ice/db/my table");
    }

    #[test]
    fn rejects_empty_path_segments_while_preserving_valid_trailing_slash_prefixes() {
        fn s3_key(k: &str) -> [(&'static str, &str); 2] {
            [
                ("s3.access-key-id", k),
                ("s3.secret-access-key", "secret-val"),
            ]
        }

        let invalid_prefixes = [
            "s3://otherbucket/a//b",
            "s3://otherbucket//a/b",
            "s3://otherbucket/a/b//",
            "s3://otherbucket//",
            "s3://bucket/wh/tbl/data//part",
            "s3://otherbucket/a/%2F/b",
            "s3://otherbucket/a%2F../b",
        ];
        for invalid in invalid_prefixes {
            assert!(
                parse_normalized_prefix(invalid).is_none(),
                "expected parse_normalized_prefix to reject empty path segment: {invalid}"
            );
            assert!(
                !is_routable_disjoint_prefix(invalid),
                "expected is_routable_disjoint_prefix to reject empty path segment: {invalid}"
            );
        }

        for valid in ["s3://bucket", "s3://bucket/", "s3://bucket/wh/tbl/"] {
            assert!(
                parse_normalized_prefix(valid).is_some(),
                "expected parse_normalized_prefix to accept valid prefix: {valid}"
            );
        }
        assert!(is_routable_disjoint_prefix("s3://bucket/wh/sibling/"));

        let location = "s3://bucket/wh/tbl";
        let creds = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[
                cred("s3://bucket/wh/tbl/", &s3_key("KEY_ROOT")),
                cred("s3://bucket/wh/sibling/", &s3_key("KEY_SIBLING")),
                cred("s3://bucket/wh/tbl/data/", &s3_key("KEY_DATA")),
                cred("s3://otherbucket/a//b", &s3_key("KEY_INTERNAL")),
                cred("s3://otherbucket//a/b", &s3_key("KEY_LEADING")),
                cred("s3://otherbucket/a/b//", &s3_key("KEY_TRAILING")),
                cred("s3://otherbucket//", &s3_key("KEY_BUCKET_DOUBLE")),
                cred("s3://bucket/wh/tbl/data//part", &s3_key("KEY_SUB_INTERNAL")),
                cred("s3://otherbucket/a/%2F/b", &s3_key("KEY_ENCODED_EMPTY")),
                cred("s3://otherbucket/a%2F../b", &s3_key("KEY_ENCODED_DOTDOT")),
            ]),
        )
        .unwrap();

        let extracted: Vec<(&str, Option<&str>)> = creds
            .iter()
            .map(|scoped| {
                let key = match &scoped.credentials.credential {
                    StorageCredential::S3 { access_key_id, .. } => Some(access_key_id.as_str()),
                    _ => None,
                };
                (scoped.location.as_str(), key)
            })
            .collect();
        assert_eq!(
            extracted,
            vec![
                ("s3://bucket/wh/tbl", Some("KEY_ROOT")),
                ("s3://bucket/wh/sibling/", Some("KEY_SIBLING")),
                ("s3://bucket/wh/tbl/data/", Some("KEY_DATA")),
            ]
        );
    }

    #[test]
    fn percent_encoded_subprefixes_align_leading_segments_with_table_location() {
        let creds = extract_table_storage_credentials(
            "s3://bucket/wh/my table",
            &HashMap::new(),
            None,
            Some(&[
                cred(
                    "s3://bucket/wh/my%20table/data",
                    &[
                        ("s3.access-key-id", "KEY_DATA"),
                        ("s3.secret-access-key", "secret"),
                    ],
                ),
                cred(
                    "s3://bucket/wh/my%20table/metadata",
                    &[
                        ("s3.access-key-id", "KEY_META"),
                        ("s3.secret-access-key", "secret"),
                    ],
                ),
            ]),
        )
        .unwrap();
        let locations: Vec<&str> = creds.iter().map(|c| c.location.as_str()).collect();
        assert_eq!(
            locations,
            vec![
                "s3://bucket/wh/my table/data",
                "s3://bucket/wh/my table/metadata",
            ]
        );

        // Reverse direction: percent-encoded table_location with raw-space sub-prefix.
        let reverse = extract_table_storage_credentials(
            "s3://bucket/wh/my%20table",
            &HashMap::new(),
            None,
            Some(&[cred(
                "s3://bucket/wh/my table/data",
                &[
                    ("s3.access-key-id", "KEY_DATA"),
                    ("s3.secret-access-key", "secret"),
                ],
            )]),
        )
        .unwrap();
        assert_eq!(reverse.len(), 1);
        assert_eq!(reverse[0].location, "s3://bucket/wh/my%20table/data");
    }

    #[test]
    fn broad_credentials_and_legacy_config_clamp_additional_table_locations() {
        let extra = vec![
            "s3://bucket/custom-data/tbl".to_string(),
            "s3://bucket/custom-meta/tbl".to_string(),
            // Unsafe / bucket-root / non-cloud locations must be rejected (SEC-2).
            "s3://bucket".to_string(),
            "file:///tmp/evil".to_string(),
            "s3://bucket/custom/../escape".to_string(),
            // Already inside table_location -> no duplicate route needed.
            "s3://bucket/warehouse/db/tbl/data".to_string(),
        ];
        let creds = extract_table_storage_credentials_with_locations(
            "s3://bucket/warehouse/db/tbl",
            &extra,
            &HashMap::new(),
            None,
            Some(&[cred(
                "s3://bucket",
                &[
                    ("s3.access-key-id", "KEY_BROAD"),
                    ("s3.secret-access-key", "secret"),
                ],
            )]),
        )
        .unwrap();
        let locations: Vec<&str> = creds.iter().map(|c| c.location.as_str()).collect();
        assert_eq!(
            locations,
            vec![
                "s3://bucket/warehouse/db/tbl",
                "s3://bucket/custom-data/tbl",
                "s3://bucket/custom-meta/tbl",
            ]
        );

        // Legacy table_config fallback also clamps valid out-of-root table locations.
        let legacy_cfg = map(&[
            ("s3.access-key-id", "KEY_LEGACY"),
            ("s3.secret-access-key", "secret"),
        ]);
        let legacy = extract_table_storage_credentials_with_locations(
            "s3://bucket/warehouse/db/tbl",
            &extra,
            &HashMap::new(),
            Some(&legacy_cfg),
            None,
        )
        .unwrap();
        let legacy_locations: Vec<&str> = legacy.iter().map(|c| c.location.as_str()).collect();
        assert_eq!(
            legacy_locations,
            vec![
                "s3://bucket/warehouse/db/tbl",
                "s3://bucket/custom-data/tbl",
                "s3://bucket/custom-meta/tbl",
            ]
        );
    }
}
