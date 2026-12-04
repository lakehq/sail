// SPDX-License-Identifier: Apache-2.0

//! Vended storage credential extraction and selection for Iceberg REST catalogs.

use std::collections::HashMap;

use sail_common_datafusion::catalog::{
    S3Endpoint, ScopedTableStorageCredentials, StorageAccess, StorageCredential,
    TableStorageCredentials,
};
use url::Url;

const S3_ACCESS_KEY_ID_KEY: &str = "s3.access-key-id";
const S3_SECRET_ACCESS_KEY_KEY: &str = "s3.secret-access-key";
const S3_SESSION_TOKEN_KEY: &str = "s3.session-token";
const S3_SESSION_TOKEN_EXPIRES_AT_MS_KEY: &str = "s3.session-token-expires-at-ms";
const S3_ENDPOINT_KEY: &str = "s3.endpoint";
const S3_REGION_KEY: &str = "client.region";
const S3_PATH_STYLE_ACCESS_KEY: &str = "s3.path-style-access";
const S3_REMOTE_SIGNING_ENABLED_KEY: &str = "s3.remote-signing-enabled";

const ADLS_SAS_TOKEN_PREFIX: &str = "adls.sas-token.";
const ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX: &str = "adls.sas-token-expires-at-ms.";

const GCS_OAUTH2_TOKEN_KEY: &str = "gcs.oauth2.token";
const GCS_OAUTH2_TOKEN_EXPIRES_AT_KEY: &str = "gcs.oauth2.token-expires-at";

#[derive(Debug, Clone, Eq, PartialEq)]
enum NormalizedPrefix {
    /// Scheme-only prefix such as `"s3"`, `"s3a"`, `"s3://"`, `"gs"`, `"abfss://"`.
    SchemeOnly(String),
    /// Full URL prefix with equivalent schemes normalized and trailing slashes stripped.
    Url { scheme: String, normalized: String },
}

impl NormalizedPrefix {
    fn scheme(&self) -> &str {
        match self {
            Self::SchemeOnly(scheme) | Self::Url { scheme, .. } => scheme.as_str(),
        }
    }

    fn as_url_key(&self) -> Option<&str> {
        match self {
            Self::SchemeOnly(_) => None,
            Self::Url { normalized, .. } => Some(normalized.as_str()),
        }
    }
}

/// Normalizes equivalent cloud storage URL schemes (`s3a`/`s3n` -> `s3`, `abfss` -> `abfs`).
fn normalize_scheme(scheme: &str) -> String {
    let lower = scheme.to_ascii_lowercase();
    match lower.as_str() {
        "s3a" | "s3n" | "s3" => "s3".to_string(),
        "abfss" | "abfs" => "abfs".to_string(),
        _ => lower,
    }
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
        let normalized_scheme = normalize_scheme(scheme);
        let rest_trimmed = rest.trim_end_matches('/');
        if rest_trimmed.is_empty() {
            return Some(NormalizedPrefix::SchemeOnly(normalized_scheme));
        }
        return Some(NormalizedPrefix::Url {
            normalized: format!("{normalized_scheme}://{rest_trimmed}"),
            scheme: normalized_scheme,
        });
    }
    let without_colon = trimmed.trim_end_matches('/').trim_end_matches(':');
    if !without_colon.is_empty() && !without_colon.contains('/') && !without_colon.contains(':') {
        return Some(NormalizedPrefix::SchemeOnly(normalize_scheme(
            without_colon,
        )));
    }
    None
}

/// Returns a specificity rank if `prefix` covers `target` on a path segment boundary.
///
/// Full URL prefixes always outrank scheme-only prefixes, and longer URL prefixes
/// outrank shorter ancestors.
fn prefix_covers(prefix: &NormalizedPrefix, target: &NormalizedPrefix) -> Option<(u8, usize)> {
    match (prefix, target) {
        (NormalizedPrefix::SchemeOnly(p_scheme), target) if target.scheme() == p_scheme => {
            Some((0, p_scheme.len()))
        }
        (
            NormalizedPrefix::Url {
                normalized: p_norm, ..
            },
            NormalizedPrefix::Url {
                normalized: t_norm, ..
            },
        ) => t_norm
            .strip_prefix(p_norm.as_str())
            .filter(|rest| rest.is_empty() || rest.starts_with('/'))
            .map(|_| (1, p_norm.len())),
        _ => None,
    }
}

fn is_routable_url(raw: &str) -> bool {
    Url::parse(raw.trim()).is_ok_and(|url| url.has_host() || url.scheme() == "file")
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

fn is_valid_http_endpoint(url: &str) -> bool {
    Url::parse(url)
        .is_ok_and(|parsed| matches!(parsed.scheme(), "http" | "https") && parsed.has_host())
}

fn merge_configs(
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    credential_config: Option<&HashMap<String, String>>,
) -> HashMap<String, String> {
    let capacity = catalog_props
        .len()
        .saturating_add(table_config.map_or(0, HashMap::len))
        .saturating_add(credential_config.map_or(0, HashMap::len));
    let mut merged = HashMap::with_capacity(capacity);
    for (k, v) in catalog_props {
        merged.insert(k.clone(), v.clone());
    }
    if let Some(table_config) = table_config {
        for (k, v) in table_config {
            merged.insert(k.clone(), v.clone());
        }
    }
    if let Some(credential_config) = credential_config {
        for (k, v) in credential_config {
            merged.insert(k.clone(), v.clone());
        }
    }
    merged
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
    effective: &HashMap<String, String>,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    credential_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
) -> Option<TableStorageCredentials> {
    // Remote signing is a separate delegation mechanism (e.g. Lakekeeper) and must not be
    // treated as vended credentials.
    if parse_bool(effective, S3_REMOTE_SIGNING_ENABLED_KEY) == Some(true) {
        return None;
    }

    // Never emit `StorageCredential::S3Environment` for Iceberg REST; require both keys.
    let access_key_id = non_empty_secret(effective, S3_ACCESS_KEY_ID_KEY)?;
    let secret_access_key = non_empty_secret(effective, S3_SECRET_ACCESS_KEY_KEY)?;
    let session_token = non_empty_secret(effective, S3_SESSION_TOKEN_KEY);
    let expires_at_ms = parse_i64(effective, S3_SESSION_TOKEN_EXPIRES_AT_MS_KEY);

    let endpoint_url = resolve_s3_setting(
        credential_config,
        table_config,
        s3_defaults.and_then(|d| (!d.url.is_empty()).then(|| d.url.clone())),
        catalog_props,
        |cfg| non_empty_trimmed(cfg, S3_ENDPOINT_KEY),
    );
    if let Some(ref url) = endpoint_url
        && !is_valid_http_endpoint(url)
    {
        return None;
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

    Some(TableStorageCredentials {
        credential: StorageCredential::S3 {
            access_key_id,
            secret_access_key,
            session_token,
            endpoint,
        },
        expires_at_ms,
        access: StorageAccess::ReadWrite,
    })
}

fn extract_adls_credential(
    effective: &HashMap<String, String>,
    location_hint: &str,
) -> Option<TableStorageCredentials> {
    let mut sas_entries = Vec::new();
    for (key, value) in effective {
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
        .and_then(|url| url.host_str().map(ToOwned::to_owned));

    let matched = if let Some(ref host) = host {
        let short_account = host.split('.').next().unwrap_or(host.as_str());
        sas_entries
            .iter()
            .find(|(suffix, _)| suffix.eq_ignore_ascii_case(host))
            .or_else(|| {
                sas_entries
                    .iter()
                    .find(|(suffix, _)| suffix.eq_ignore_ascii_case(short_account))
            })
            .or_else(|| {
                (sas_entries.len() == 1)
                    .then(|| sas_entries.first())
                    .flatten()
            })
            .copied()
    } else if sas_entries.len() == 1 {
        sas_entries.first().copied()
    } else {
        None
    }?;

    let (suffix, token) = matched;
    let expires_key = format!("{ADLS_SAS_TOKEN_EXPIRES_AT_MS_PREFIX}{suffix}");
    let expires_at_ms = parse_i64(effective, &expires_key).or_else(|| {
        effective.iter().find_map(|(k, v)| {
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

fn extract_gcs_credential(effective: &HashMap<String, String>) -> Option<TableStorageCredentials> {
    let token = non_empty_secret(effective, GCS_OAUTH2_TOKEN_KEY)?;
    let expires_at_ms = parse_i64(effective, GCS_OAUTH2_TOKEN_EXPIRES_AT_KEY);
    Some(TableStorageCredentials {
        credential: StorageCredential::GcsOauth { token },
        expires_at_ms,
        access: StorageAccess::ReadWrite,
    })
}

fn extract_credential(
    scheme_hint: &str,
    location_hint: &str,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    credential_config: Option<&HashMap<String, String>>,
    s3_defaults: Option<&S3Endpoint>,
) -> Option<TableStorageCredentials> {
    let effective = merge_configs(catalog_props, table_config, credential_config);
    let try_s3 = || {
        extract_s3_credential(
            &effective,
            catalog_props,
            table_config,
            credential_config,
            s3_defaults,
        )
    };
    let try_adls = || extract_adls_credential(&effective, location_hint);
    let try_gcs = || extract_gcs_credential(&effective);

    match scheme_hint {
        "abfs" | "wasb" | "wasbs" => try_adls().or_else(try_s3).or_else(try_gcs),
        "gs" | "gcs" => try_gcs().or_else(try_s3).or_else(try_adls),
        _ => try_s3().or_else(try_adls).or_else(try_gcs),
    }
}

/// Extracts scoped vended storage credentials from an Iceberg REST `LoadTableResult`.
///
/// Follows Iceberg REST specification precedence:
/// 1. Check `storage-credentials` first, merging `catalog_props -> table_config -> entry.config`.
/// 2. Clamp any ancestor/exact/scheme-only prefix covering `table_location` to `table_location`,
///    selecting the longest matching prefix so broad bucket/warehouse prefixes cannot hijack
///    sibling tables.
/// 3. Preserve sub-prefixes under `table_location` and disjoint external prefixes as separate
///    routes.
/// 4. Fall back to legacy `table_config` only when `storage-credentials` yields no usable
///    credentials.
pub(crate) fn extract_table_storage_credentials(
    table_location: &str,
    catalog_props: &HashMap<String, String>,
    table_config: Option<&HashMap<String, String>>,
    storage_credentials: Option<&[crate::r#gen::StorageCredential]>,
) -> Vec<ScopedTableStorageCredentials> {
    let trimmed_table_location = table_location.trim();
    let Some(table_prefix) = parse_normalized_prefix(trimmed_table_location) else {
        return Vec::new();
    };
    if !is_routable_url(trimmed_table_location) {
        return Vec::new();
    }

    let mut best_table_match: Option<((u8, usize), TableStorageCredentials)> = None;
    let mut additional: Vec<(String, ScopedTableStorageCredentials)> = Vec::new();

    if let Some(entries) = storage_credentials {
        for entry in entries {
            let Some(entry_prefix) = parse_normalized_prefix(&entry.prefix) else {
                continue;
            };
            let location_hint = if is_routable_url(&entry.prefix) {
                entry.prefix.as_str()
            } else {
                trimmed_table_location
            };
            let Some(credentials) = extract_credential(
                entry_prefix.scheme(),
                location_hint,
                catalog_props,
                table_config,
                Some(&entry.config),
                None,
            ) else {
                continue;
            };

            if let Some(rank) = prefix_covers(&entry_prefix, &table_prefix) {
                let replace = best_table_match
                    .as_ref()
                    .is_none_or(|(best_rank, _)| rank >= *best_rank);
                if replace {
                    best_table_match = Some((rank, credentials));
                }
            } else if let Some(url_key) = entry_prefix.as_url_key()
                && is_routable_url(&entry.prefix)
            {
                let scoped = ScopedTableStorageCredentials {
                    location: entry.prefix.trim().to_string(),
                    credentials,
                };
                if let Some((_, existing)) = additional.iter_mut().find(|(k, _)| k == url_key) {
                    *existing = scoped;
                } else {
                    additional.push((url_key.to_string(), scoped));
                }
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
        return result;
    }

    // Legacy `LoadTableResult.config` fallback when `storage-credentials` yields no usable
    // credentials.
    if let Some(credentials) = extract_credential(
        table_prefix.scheme(),
        trimmed_table_location,
        catalog_props,
        table_config,
        None,
        None,
    ) {
        result.push(ScopedTableStorageCredentials {
            location: trimmed_table_location.to_string(),
            credentials,
        });
    }
    result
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
) -> Option<TableStorageCredentials> {
    let trimmed_target = target_location.trim();
    let target_prefix = parse_normalized_prefix(trimmed_target)?;

    let mut best: Option<((u8, usize), TableStorageCredentials)> = None;
    for entry in storage_credentials {
        let Some(entry_prefix) = parse_normalized_prefix(&entry.prefix) else {
            continue;
        };
        let Some(rank) = prefix_covers(&entry_prefix, &target_prefix) else {
            continue;
        };
        let location_hint = if is_routable_url(&entry.prefix) {
            entry.prefix.as_str()
        } else {
            trimmed_target
        };
        let Some(credentials) = extract_credential(
            entry_prefix.scheme(),
            location_hint,
            catalog_props,
            table_config,
            Some(&entry.config),
            s3_defaults,
        ) else {
            continue;
        };
        let replace = best
            .as_ref()
            .is_none_or(|(best_rank, _)| rank >= *best_rank);
        if replace {
            best = Some((rank, credentials));
        }
    }

    if let Some((_, credentials)) = best {
        return Some(credentials);
    }

    if table_config.is_some() {
        return extract_credential(
            target_prefix.scheme(),
            trimmed_target,
            catalog_props,
            table_config,
            None,
            s3_defaults,
        );
    }

    None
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
        );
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
        );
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
        );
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
        );
        assert_eq!(
            virtual_hosted[0].credentials.credential.s3_endpoint(),
            Some(&S3Endpoint {
                url: "https://s3.custom.example".to_string(),
                region: None,
                path_style_access: Some(false),
            })
        );

        // 5. Invalid non-HTTP endpoint rejects the credential rather than routing to AWS S3.
        let invalid_ep = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("s3.access-key-id", "AKIA-BAD"),
                    ("s3.secret-access-key", "bad-secret"),
                    ("s3.endpoint", "ftp://invalid.example"),
                ],
            )]),
        );
        assert!(invalid_ep.is_empty());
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
        );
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
        );
        assert!(entry_remote.is_empty());

        // s3.endpoint without access keys must NOT emit S3Environment.
        let endpoint_only = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            Some(&map(&[("s3.endpoint", "http://seaweedfs:8333")])),
            None,
        );
        assert!(endpoint_only.is_empty());

        // Partial S3 keys (missing secret) must NOT emit credentials.
        let partial = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(location, &[("s3.access-key-id", "only-key")])]),
        );
        assert!(partial.is_empty());
    }

    #[test]
    fn extracts_adls_sas_credentials_with_host_account_and_single_key_fallback() {
        let location = "abfss://container@myaccount.dfs.core.windows.net/warehouse/tbl";

        // 1. Exact host match (preferred over another account key in the same map).
        let by_host = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("adls.sas-token.other.dfs.core.windows.net", "sv=other"),
                    (
                        "adls.sas-token.myaccount.dfs.core.windows.net",
                        "sv=2024&sig=abc%26def%3D",
                    ),
                    (
                        "adls.sas-token-expires-at-ms.myaccount.dfs.core.windows.net",
                        "1900000000000",
                    ),
                ],
            )]),
        );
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

        // 2. Short storage account name match.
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
        );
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

        // 3. Single-key fallback when suffix differs from host/account.
        let single_fallback = extract_table_storage_credentials(
            location,
            &HashMap::new(),
            None,
            Some(&[cred(
                location,
                &[
                    ("adls.sas-token.custom-alias", "sv=fallback"),
                    ("adls.sas-token-expires-at-ms.custom-alias", "1900000002000"),
                ],
            )]),
        );
        assert_eq!(
            single_fallback[0].credentials,
            TableStorageCredentials {
                credential: StorageCredential::AzureSas {
                    token: "sv=fallback".to_string(),
                },
                expires_at_ms: Some(1_900_000_002_000),
                access: StorageAccess::ReadWrite,
            }
        );

        // 4. Multiple unmatched keys are ambiguous and ignored.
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
        );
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
        );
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
    fn precedence_and_merging_order() {
        let location = "s3://bucket/warehouse/db/tbl";
        let catalog_props = map(&[
            ("s3.endpoint", "http://catalog-endpoint:9000"),
            ("client.region", "us-east-1"),
            ("s3.path-style-access", "true"),
            ("s3.access-key-id", "cat-key"),
            ("s3.secret-access-key", "cat-secret"),
        ]);
        let table_cfg = map(&[
            ("client.region", "us-west-2"),
            ("s3.access-key-id", "tbl-key"),
            ("s3.secret-access-key", "tbl-secret"),
        ]);
        let entry = cred(
            location,
            &[
                ("s3.access-key-id", "cred-key"),
                ("s3.secret-access-key", "cred-secret"),
                ("s3.session-token", "cred-tok"),
            ],
        );

        // storage-credentials overrides table_config overrides catalog_props.
        let merged = extract_table_storage_credentials(
            location,
            &catalog_props,
            Some(&table_cfg),
            Some(&[entry]),
        );
        assert_eq!(
            merged[0].credentials.credential,
            StorageCredential::S3 {
                access_key_id: "cred-key".to_string(),
                secret_access_key: "cred-secret".to_string(),
                session_token: Some("cred-tok".to_string()),
                endpoint: Some(S3Endpoint {
                    url: "http://catalog-endpoint:9000".to_string(),
                    region: Some("us-west-2".to_string()),
                    path_style_access: Some(true),
                }),
            }
        );

        // Legacy table_config fallback when storage-credentials is None or empty.
        let legacy = extract_table_storage_credentials(
            location,
            &catalog_props,
            Some(&table_cfg),
            Some(&[]),
        );
        assert_eq!(
            legacy[0].credentials.credential,
            StorageCredential::S3 {
                access_key_id: "tbl-key".to_string(),
                secret_access_key: "tbl-secret".to_string(),
                session_token: None,
                endpoint: Some(S3Endpoint {
                    url: "http://catalog-endpoint:9000".to_string(),
                    region: Some("us-west-2".to_string()),
                    path_style_access: Some(true),
                }),
            }
        );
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
                // Bucket ancestor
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
                // Disjoint external prefix (preserved as separate route)
                cred(
                    "s3://other-bucket/imported/data",
                    &[
                        ("s3.access-key-id", "ext-key"),
                        ("s3.secret-access-key", "ext-secret"),
                    ],
                ),
            ]),
        );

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
        // Additional routes preserve their exact prefixes.
        let other_locations: Vec<&str> = creds[1..].iter().map(|c| c.location.as_str()).collect();
        assert_eq!(
            other_locations,
            vec![
                "s3://bucket/warehouse/db/t10",
                "s3://bucket/warehouse/db/t1/data",
                "s3://other-bucket/imported/data",
            ]
        );

        // abfss <-> abfs alias normalization during prefix matching.
        let abfs_creds = extract_table_storage_credentials(
            "abfs://container@acct.dfs.core.windows.net/db/t1",
            &HashMap::new(),
            None,
            Some(&[cred(
                "abfss://container@acct.dfs.core.windows.net/db",
                &[("adls.sas-token.acct.dfs.core.windows.net", "sv=alias")],
            )]),
        );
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
}
