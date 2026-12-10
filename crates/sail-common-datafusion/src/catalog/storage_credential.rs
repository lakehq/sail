// SPDX-License-Identifier: Apache-2.0

use std::borrow::Cow;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use url::Url;

/// RFC 3986 unreserved-preserving encode set for canonical path segments.
const PATH_SEGMENT_ENCODE_SET: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CloudBackendKind {
    S3,
    Azure,
    Gcs,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LogicalCloudLocation {
    pub backend: CloudBackendKind,
    /// Lowercased & public-endpoint-normalized account host (e.g. `"acct.dfs.core.windows.net"`,
    /// `"onelake.dfs.fabric.microsoft.com"`) for Azure; `None` for standard S3/GCS.
    pub account_host: Option<String>,
    /// Case-sensitive S3/GCS bucket or Azure `<Container>`.
    pub bucket_or_container: String,
    /// Case-sensitive decoded object-key path segments inside the bucket/container.
    pub object_segments: Vec<String>,
}

/// Normalizes equivalent object-store URL schemes ASCII case-insensitively so that
/// aliases such as `s3a`/`s3n` and `s3`, `abfs`/`abfss`/`wasb`/`wasbs`/`az`,
/// or `gcs` and `gs` share the same canonical scheme.
pub fn canonical_storage_scheme(scheme: &str) -> Cow<'_, str> {
    if scheme.eq_ignore_ascii_case("s3")
        || scheme.eq_ignore_ascii_case("s3a")
        || scheme.eq_ignore_ascii_case("s3n")
    {
        Cow::Borrowed("s3")
    } else if scheme.eq_ignore_ascii_case("abfs")
        || scheme.eq_ignore_ascii_case("abfss")
        || scheme.eq_ignore_ascii_case("wasb")
        || scheme.eq_ignore_ascii_case("wasbs")
        || scheme.eq_ignore_ascii_case("az")
    {
        Cow::Borrowed("abfs")
    } else if scheme.eq_ignore_ascii_case("gs") || scheme.eq_ignore_ascii_case("gcs") {
        Cow::Borrowed("gs")
    } else if scheme.bytes().all(|b| !b.is_ascii_uppercase()) {
        Cow::Borrowed(scheme)
    } else {
        Cow::Owned(scheme.to_ascii_lowercase())
    }
}

/// Recognizes public 4-label (`onelake.fabric.microsoft.com`) and 5-label
/// (`{acct}.{blob|dfs|onelake}.{service}`) Azure Storage & OneLake DNS hosts,
/// returning `(account_or_onelake, service_suffix)` where `service_suffix` is one of
/// `"core.windows.net"`, `"core.usgovcloudapi.net"`, `"core.chinacloudapi.cn"`, or
/// `"fabric.microsoft.com"`. Returns `None` for 6-label
/// `{ws}.z??.{blob|dfs|onelake}.fabric.microsoft.com` private-link FQDNs and custom hosts.
pub fn parse_public_azure_storage_endpoint(lower_host: &str) -> Option<(&str, &'static str)> {
    let labels: Vec<&str> = lower_host.split('.').collect();
    match labels.as_slice() {
        ["onelake", "fabric", "microsoft", "com"] => Some(("onelake", "fabric.microsoft.com")),
        [acct, "blob" | "dfs", "core", "windows", "net"] if !acct.is_empty() => {
            Some((*acct, "core.windows.net"))
        }
        [acct, "blob" | "dfs", "core", "usgovcloudapi", "net"] if !acct.is_empty() => {
            Some((*acct, "core.usgovcloudapi.net"))
        }
        [acct, "blob" | "dfs", "core", "chinacloudapi", "cn"] if !acct.is_empty() => {
            Some((*acct, "core.chinacloudapi.cn"))
        }
        [
            acct,
            "blob" | "dfs" | "onelake",
            "fabric",
            "microsoft",
            "com",
        ] if !acct.is_empty() => Some((*acct, "fabric.microsoft.com")),
        _ => None,
    }
}

/// Normalizes public 4-label and 5-label Azure & OneLake DNS hosts to their canonical `.dfs.`
/// form while leaving 6-label Fabric private-link FQDNs and custom hosts unchanged.
pub fn normalize_public_azure_endpoint_host(lower_host: &str) -> String {
    match parse_public_azure_storage_endpoint(lower_host) {
        Some((acct, service)) => format!("{acct}.dfs.{service}"),
        None => lower_host.to_string(),
    }
}

/// For `<Container>@<HOST>[:port]`, preserves `<Container>` case verbatim,
/// lowercases `<HOST>`, and normalizes public Azure/OneLake hosts via
/// [`normalize_public_azure_endpoint_host`]. When `@` is absent (`az://<Container>/path`),
/// preserves authority case verbatim.
pub fn canonical_azure_authority(url: &Url) -> String {
    let raw_authority = url.authority();
    if let Some((userinfo, _)) = raw_authority.rsplit_once('@') {
        let lower_host = url.host_str().unwrap_or_default().to_ascii_lowercase();
        let norm_host = normalize_public_azure_endpoint_host(&lower_host);
        if let Some(port) = url.port() {
            format!("{userinfo}@{norm_host}:{port}")
        } else {
            format!("{userinfo}@{norm_host}")
        }
    } else {
        raw_authority.to_string()
    }
}

/// Returns the canonical `(scheme, authority)` key for `url`, normalizing scheme aliases
/// via [`canonical_storage_scheme`] and Azure `@<HOST>` authorities via
/// [`canonical_azure_authority`], while keeping `http[s]`, S3, and GCS authorities verbatim.
pub fn canonical_storage_key(url: &Url) -> (String, String) {
    let scheme = canonical_storage_scheme(url.scheme()).into_owned();
    let authority = match scheme.as_str() {
        "abfs" | "adl" => canonical_azure_authority(url),
        _ => url.authority().to_string(),
    };
    (scheme, authority)
}

fn has_non_empty_prefix(host: &str, suffix: &str) -> bool {
    host.strip_suffix(suffix).is_some_and(|p| !p.is_empty())
}

fn is_azure_https_cloud_host(lower: &str) -> bool {
    lower == "onelake.fabric.microsoft.com"
        || has_non_empty_prefix(lower, ".onelake.fabric.microsoft.com")
        || has_non_empty_prefix(lower, ".dfs.core.windows.net")
        || has_non_empty_prefix(lower, ".blob.core.windows.net")
        || has_non_empty_prefix(lower, ".dfs.fabric.microsoft.com")
        || has_non_empty_prefix(lower, ".blob.fabric.microsoft.com")
        || has_non_empty_prefix(lower, ".dfs.core.chinacloudapi.cn")
        || has_non_empty_prefix(lower, ".blob.core.chinacloudapi.cn")
        || has_non_empty_prefix(lower, ".dfs.core.usgovcloudapi.net")
        || has_non_empty_prefix(lower, ".blob.core.usgovcloudapi.net")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum S3CloudProvider<'a> {
    Aws {
        region: Option<&'a str>,
        is_china: bool,
        needs_custom_endpoint: bool,
        is_s3_express: bool,
    },
    CloudflareR2 {
        account: &'a str,
    },
    AliyunOss {
        region: &'a str,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedS3CloudHost<'a> {
    pub bucket: Option<&'a str>,
    pub provider: S3CloudProvider<'a>,
}

fn parse_aws_s3_service_slice<'a>(
    raw_service: &'a str,
    lower_service: &str,
) -> Option<(Option<&'a str>, bool, bool)> {
    let (suffix_len, is_china) = if lower_service.ends_with(".amazonaws.com") {
        (".amazonaws.com".len(), false)
    } else if lower_service.ends_with(".amazonaws.com.cn") {
        (".amazonaws.com.cn".len(), true)
    } else {
        return None;
    };
    let prefix_end = lower_service.len().checked_sub(suffix_len)?;
    let lower_prefix = lower_service.get(..prefix_end)?;
    let raw_prefix = raw_service.get(..prefix_end)?;
    let parts: Vec<&str> = lower_prefix.split('.').collect();
    match parts.as_slice() {
        ["s3"] => Some((None, is_china, is_china)),
        ["s3-accelerate"] | ["s3-accelerate", "dualstack"] => Some((None, is_china, true)),
        [s3_dash] => {
            let region_lower = s3_dash.strip_prefix("s3-")?;
            if region_lower.is_empty() || region_lower == "fips" {
                return None;
            }
            let raw_region = raw_prefix.get("s3-".len()..)?;
            Some((Some(raw_region), is_china, is_china))
        }
        ["s3", region] if !region.is_empty() && *region != "s3" => {
            let (_, raw_region) = raw_prefix.rsplit_once('.')?;
            Some((Some(raw_region), is_china, is_china))
        }
        ["s3", "dualstack" | "fips", region] if !region.is_empty() => {
            let (_, raw_region) = raw_prefix.rsplit_once('.')?;
            Some((Some(raw_region), is_china, true))
        }
        ["s3", "fips", "dualstack", region] | ["s3", "dualstack", "fips", region]
            if !region.is_empty() =>
        {
            let (_, raw_region) = raw_prefix.rsplit_once('.')?;
            Some((Some(raw_region), is_china, true))
        }
        ["s3-fips", region] | ["s3-fips", "dualstack", region] if !region.is_empty() => {
            let (_, raw_region) = raw_prefix.rsplit_once('.')?;
            Some((Some(raw_region), is_china, true))
        }
        _ => None,
    }
}

/// Classifies an HTTP(S) host string (without `:port`) as an AWS S3 (standard, regional,
/// legacy `s3-<region>`, China `.amazonaws.com.cn`, FIPS, Dualstack, `s3-accelerate`,
/// S3 Express `--x-s3` / `s3express-`), Cloudflare R2, or Alibaba Cloud OSS endpoint.
/// Rejects invalid regionless `"s3-fips.amazonaws.com"` while accepting `"s3-accelerate.amazonaws.com"`.
pub fn classify_s3_cloud_host(host: &str) -> Option<ParsedS3CloudHost<'_>> {
    let lower = host.to_ascii_lowercase();
    if let Some((region, is_china, needs_custom_endpoint)) =
        parse_aws_s3_service_slice(host, &lower)
    {
        return Some(ParsedS3CloudHost {
            bucket: None,
            provider: S3CloudProvider::Aws {
                region,
                is_china,
                needs_custom_endpoint,
                is_s3_express: false,
            },
        });
    }
    for (idx, _) in lower.rmatch_indices(".s3") {
        let bucket = host.get(..idx)?;
        let service_start = idx.saturating_add(1);
        let raw_service = host.get(service_start..)?;
        let lower_service = lower.get(service_start..)?;
        if !bucket.is_empty()
            && let Some((region, is_china, needs_custom_endpoint)) =
                parse_aws_s3_service_slice(raw_service, lower_service)
        {
            return Some(ParsedS3CloudHost {
                bucket: Some(bucket),
                provider: S3CloudProvider::Aws {
                    region,
                    is_china,
                    needs_custom_endpoint,
                    is_s3_express: false,
                },
            });
        }
    }
    let s3_express_suffix = if lower.ends_with(".amazonaws.com") {
        Some((".amazonaws.com".len(), false))
    } else if lower.ends_with(".amazonaws.com.cn") {
        Some((".amazonaws.com.cn".len(), true))
    } else {
        None
    };
    if let Some((suffix_len, is_china)) = s3_express_suffix
        && let Some(prefix_end) = lower.len().checked_sub(suffix_len)
        && let Some(lower_prefix) = lower.get(..prefix_end)
        && let Some(raw_prefix) = host.get(..prefix_end)
        && let Some((before_region_lower, region_lower)) = lower_prefix.rsplit_once('.')
        && !region_lower.is_empty()
        && let Some((bucket_lower, zone_lower)) = before_region_lower.rsplit_once('.')
        && !bucket_lower.is_empty()
        && (zone_lower.starts_with("s3express-") || zone_lower.ends_with("--x-s3"))
    {
        let bucket = raw_prefix.get(..bucket_lower.len())?;
        let region_start = before_region_lower.len().saturating_add(1);
        let region = raw_prefix.get(region_start..)?;
        return Some(ParsedS3CloudHost {
            bucket: Some(bucket),
            provider: S3CloudProvider::Aws {
                region: Some(region),
                is_china,
                needs_custom_endpoint: is_china,
                is_s3_express: true,
            },
        });
    }
    if lower.ends_with(".r2.cloudflarestorage.com")
        && let Some(prefix_end) = lower.len().checked_sub(".r2.cloudflarestorage.com".len())
        && prefix_end > 0
        && let Some(lower_prefix) = lower.get(..prefix_end)
        && let Some(raw_prefix) = host.get(..prefix_end)
    {
        if let Some(dot_idx) = lower_prefix.rfind('.') {
            let bucket = raw_prefix.get(..dot_idx)?;
            let account = raw_prefix.get(dot_idx.saturating_add(1)..)?;
            if bucket.is_empty() || account.is_empty() {
                return None;
            }
            return Some(ParsedS3CloudHost {
                bucket: Some(bucket),
                provider: S3CloudProvider::CloudflareR2 { account },
            });
        }
        return Some(ParsedS3CloudHost {
            bucket: None,
            provider: S3CloudProvider::CloudflareR2 {
                account: raw_prefix,
            },
        });
    }
    if lower.starts_with("s3.oss-")
        && lower.ends_with(".aliyuncs.com")
        && let Some(region_end) = lower.len().checked_sub(".aliyuncs.com".len())
        && region_end > "s3.oss-".len()
        && let Some(region) = host.get("s3.oss-".len()..region_end)
        && !region.contains('.')
    {
        return Some(ParsedS3CloudHost {
            bucket: None,
            provider: S3CloudProvider::AliyunOss { region },
        });
    }
    if lower.ends_with(".aliyuncs.com")
        && let Some((idx, region_start)) = lower
            .rfind(".s3.oss-")
            .map(|i| (i, i.saturating_add(".s3.oss-".len())))
            .or_else(|| {
                lower
                    .rfind(".oss-")
                    .map(|i| (i, i.saturating_add(".oss-".len())))
            })
        && let Some(bucket) = host.get(..idx).filter(|b| !b.is_empty())
        && let Some(region_end) = lower.len().checked_sub(".aliyuncs.com".len())
        && region_end > region_start
        && let Some(region) = host
            .get(region_start..region_end)
            .filter(|r| !r.is_empty() && !r.contains('.'))
    {
        return Some(ParsedS3CloudHost {
            bucket: Some(bucket),
            provider: S3CloudProvider::AliyunOss { region },
        });
    }
    None
}

/// Recognizes path-style HTTP(S) cloud object-storage hosts.
pub fn is_path_style_https_cloud_host(host: &str) -> bool {
    let lower = host.to_ascii_lowercase();
    is_azure_https_cloud_host(&lower)
        || lower == "storage.googleapis.com"
        || classify_s3_cloud_host(host).is_some_and(|parsed| parsed.bucket.is_none())
}

pub fn classify_cloud_storage_url(url: &Url) -> Option<CloudBackendKind> {
    let scheme = canonical_storage_scheme(url.scheme());
    match scheme.as_ref() {
        "s3" => Some(CloudBackendKind::S3),
        "abfs" | "adl" => Some(CloudBackendKind::Azure),
        "gs" => Some(CloudBackendKind::Gcs),
        "http" | "https" => {
            let host = url.host_str()?;
            let lower = host.to_ascii_lowercase();
            if is_azure_https_cloud_host(&lower) {
                Some(CloudBackendKind::Azure)
            } else if lower == "storage.googleapis.com"
                || lower
                    .strip_suffix(".storage.googleapis.com")
                    .is_some_and(|b| !b.is_empty() && !b.contains('.'))
            {
                Some(CloudBackendKind::Gcs)
            } else if classify_s3_cloud_host(host).is_some() {
                Some(CloudBackendKind::S3)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Returns whether `scheme` is a syntactically valid RFC 3986 URI scheme.
pub fn is_valid_storage_scheme(scheme: &str) -> bool {
    let mut bytes = scheme.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    first.is_ascii_alphabetic()
        && bytes.all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
}

fn is_azure_scheme(canonical_scheme: &str) -> bool {
    matches!(canonical_scheme, "abfs" | "adl")
}

/// Validates and splits a raw URL path (without its leading `/`) into raw and
/// single-layer percent-decoded UTF-8 segments, rejecting repeated slashes,
/// raw or decoded dot segments (`.` / `..`), decoded `/` or `\`, ASCII control
/// characters, and invalid UTF-8 sequences.
fn validate_and_split_raw_url_path(raw_path: &str) -> Result<(Vec<String>, Vec<String>), String> {
    if raw_path.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    // Strip at most one trailing `/`; repeated slashes (`//`) leave an empty segment
    // and are rejected.
    let stripped = raw_path.strip_suffix('/').unwrap_or(raw_path);
    let mut raw_segments = Vec::new();
    let mut decoded_segments = Vec::new();
    for segment in stripped.split('/') {
        if segment.is_empty() {
            return Err(
                "storage location path must not contain empty segments or '//'".to_string(),
            );
        }
        if segment == "." || segment == ".." {
            return Err("storage location path must not contain '.' or '..' segments".to_string());
        }
        let decoded = percent_decode_str(segment)
            .decode_utf8()
            .map_err(|_| {
                "storage location path contains invalid UTF-8 percent-encoding".to_string()
            })?
            .into_owned();
        if decoded == "." || decoded == ".." {
            return Err(
                "storage location path must not contain encoded '.' or '..' segments".to_string(),
            );
        }
        if decoded.contains('/') || decoded.contains('\\') {
            return Err("storage location path segment must not decode to '/' or '\\'".to_string());
        }
        if decoded.bytes().any(|b| b.is_ascii_control()) {
            return Err(
                "storage location path segment must not decode to ASCII control characters"
                    .to_string(),
            );
        }
        raw_segments.push(segment.to_string());
        decoded_segments.push(decoded);
    }
    Ok((raw_segments, decoded_segments))
}

fn validate_raw_authority(raw_authority: &str, canonical_scheme: &str) -> Result<(), String> {
    if canonical_scheme != "file" && raw_authority.is_empty() {
        return Err("storage location authority must not be empty".to_string());
    }
    if let Some((userinfo, host_port)) = raw_authority.rsplit_once('@') {
        if !is_azure_scheme(canonical_scheme) {
            return Err(format!(
                "storage location scheme '{canonical_scheme}' must not contain userinfo"
            ));
        }
        if userinfo.is_empty() || userinfo.contains('@') {
            return Err("storage location must not contain malformed userinfo".to_string());
        }
        if userinfo.contains(':') {
            return Err("storage location must not contain a password".to_string());
        }
        if host_port.is_empty() {
            return Err("storage location host must not be empty".to_string());
        }
    }
    Ok(())
}

/// A strictly validated, normalized storage location prefix used for credential
/// scoping and location comparison.
///
/// Equality, hashing, and [`Self::covers`] are keyed strictly on
/// `(canonical_scheme, verbatim authority, decoded_segments)` — never on `.host()`
/// alone — preventing Azure cross-container credential bleed (`abfss://c1@acct` vs
/// `abfss://c2@acct`) and port spoofing (`s3://bucket:9000` vs `s3://bucket`).
///
/// Original raw segments are retained separately so callers that preserve percent-encoding
/// spelling (such as Iceberg subprefix alignment) can inspect [`Self::raw_segments`].
#[derive(Debug, Clone)]
pub struct StorageLocationPrefix {
    scheme: String,
    authority: String,
    host: Option<String>,
    username: String,
    raw_segments: Vec<String>,
    decoded_segments: Vec<String>,
}

impl PartialEq for StorageLocationPrefix {
    fn eq(&self, other: &Self) -> bool {
        self.scheme == other.scheme
            && self.authority == other.authority
            && self.decoded_segments == other.decoded_segments
    }
}

impl Eq for StorageLocationPrefix {}

impl Hash for StorageLocationPrefix {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.scheme.hash(state);
        self.authority.hash(state);
        self.decoded_segments.hash(state);
    }
}

impl fmt::Display for StorageLocationPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_canonical_string())
    }
}

impl StorageLocationPrefix {
    /// Parses and strictly validates an explicit URL credential prefix.
    ///
    /// Rejects control characters (checked before trimming), empty inputs, `"/"`,
    /// `"file:///"`, bare local paths, query/fragment/backslash characters,
    /// non-`://` non-`file:/` schemes, empty non-`file` authorities, passwords,
    /// non-Azure usernames, repeated slashes, invalid UTF-8 percent-encoding,
    /// and raw or single-layer percent-decoded `.`, `..`, `/`, `\`, or ASCII
    /// control characters (validated before `Url::parse` to prevent WHATWG
    /// `%2e`/`%2e%2e` collapse).
    ///
    /// Cloud bucket/container roots (empty path segments) are accepted so
    /// [`Self::covers`] can evaluate them; callers that disallow bucket-root
    /// routes can check [`Self::is_bucket_root`].
    pub fn parse_credential_prefix(raw: &str) -> Result<Self, String> {
        if raw.bytes().any(|b| b.is_ascii_control()) {
            return Err("storage location must not contain ASCII control characters".to_string());
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("storage location must not be empty".to_string());
        }

        let (raw_segments, decoded_segments) = if let Some((raw_scheme, rest)) =
            trimmed.split_once("://")
        {
            if !is_valid_storage_scheme(raw_scheme) {
                return Err(format!("invalid storage location scheme '{raw_scheme}'"));
            }
            if rest.contains(['?', '#', '\\']) {
                return Err("storage location URL must not contain '?', '#', or '\\'".to_string());
            }
            let canonical_scheme = canonical_storage_scheme(raw_scheme);
            let (raw_authority, raw_path) = if canonical_scheme == "file" {
                rest.split_once('/').ok_or_else(|| {
                    "file storage location URL must include an absolute path".to_string()
                })?
            } else {
                rest.split_once('/').unwrap_or((rest, ""))
            };
            validate_raw_authority(raw_authority, canonical_scheme.as_ref())?;
            validate_and_split_raw_url_path(raw_path)?
        } else if let Some((raw_scheme, rest)) = trimmed.split_once(':') {
            if !is_valid_storage_scheme(raw_scheme) {
                return Err("storage location must be a valid URL".to_string());
            }
            if !raw_scheme.eq_ignore_ascii_case("file") {
                return Err("storage location URL must use 'scheme://authority' format".to_string());
            }
            let Some(raw_path) = rest.strip_prefix('/') else {
                return Err("file storage location URL must use an absolute path".to_string());
            };
            if rest.contains(['?', '#', '\\']) {
                return Err("storage location URL must not contain '?', '#', or '\\'".to_string());
            }
            validate_and_split_raw_url_path(raw_path)?
        } else {
            return Err("storage location must be an explicit URL with a scheme".to_string());
        };

        let url = Url::parse(trimmed).map_err(|e| format!("invalid storage location URL: {e}"))?;
        if url.cannot_be_a_base() {
            return Err("storage location URL must be hierarchical".to_string());
        }
        if url.query().is_some() || url.fragment().is_some() {
            return Err("storage location URL must not contain a query or fragment".to_string());
        }
        if url.password().is_some() {
            return Err("storage location URL must not contain a password".to_string());
        }

        let scheme = canonical_storage_scheme(url.scheme()).into_owned();
        if !url.username().is_empty() && !is_azure_scheme(&scheme) {
            return Err(format!(
                "storage location scheme '{scheme}' must not contain a username"
            ));
        }

        let (authority, host) = if is_azure_scheme(&scheme) {
            let auth = canonical_azure_authority(&url);
            let h = if url.authority().contains('@') {
                url.host_str()
                    .map(|h| normalize_public_azure_endpoint_host(&h.to_ascii_lowercase()))
            } else {
                url.host_str().map(str::to_string)
            };
            (auth, h)
        } else {
            (
                url.authority().to_string(),
                url.host_str().map(str::to_string),
            )
        };
        if scheme != "file" && authority.is_empty() {
            return Err("storage location authority must not be empty".to_string());
        }

        let url_raw_path = url.path().strip_prefix('/').unwrap_or(url.path());
        let (_, url_decoded_segments) = validate_and_split_raw_url_path(url_raw_path)?;
        if url_decoded_segments != decoded_segments {
            return Err(
                "storage location path normalization mismatch after URL parsing".to_string(),
            );
        }

        if scheme == "file" && decoded_segments.is_empty() {
            return Err("file:// root path is not allowed as a storage prefix".to_string());
        }

        if matches!(scheme.as_str(), "http" | "https") {
            if classify_cloud_storage_url(&url).is_none() {
                return Err(
                    "HTTP(S) storage location must target a recognized cloud object-storage host"
                        .to_string(),
                );
            }
            if url.host_str().is_some_and(is_path_style_https_cloud_host)
                && decoded_segments.is_empty()
            {
                return Err(
                    "path-style cloud HTTP(S) storage location must include a bucket or container segment"
                        .to_string(),
                );
            }
        }

        Ok(Self {
            scheme,
            authority,
            host,
            username: url.username().to_string(),
            raw_segments,
            decoded_segments,
        })
    }

    /// Parses an absolute local filesystem path into a canonical `file://`
    /// [`StorageLocationPrefix`] via [`Url::from_file_path`], rejecting ASCII
    /// control characters (before trimming), backslashes, root `"/"`, and raw
    /// `.`, `..`, or `//` segments while preserving valid local filenames such
    /// as `/tmp/a?b` or `/tmp/100%`.
    pub fn from_local_path(raw: &str) -> Result<Self, String> {
        if raw.bytes().any(|b| b.is_ascii_control()) {
            return Err("local storage path must not contain ASCII control characters".to_string());
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("local storage path must not be empty".to_string());
        }
        if trimmed.contains('\\') {
            return Err("local storage path must not contain '\\'".to_string());
        }
        let Some(after_root) = trimmed.strip_prefix('/') else {
            return Err("local storage path must be absolute".to_string());
        };
        if after_root.is_empty() {
            return Err("local storage path must not be root '/'".to_string());
        }
        let stripped = after_root.strip_suffix('/').unwrap_or(after_root);
        let mut decoded_segments = Vec::new();
        for segment in stripped.split('/') {
            if segment.is_empty() {
                return Err(
                    "local storage path must not contain empty segments or '//'".to_string()
                );
            }
            if segment == "." || segment == ".." {
                return Err("local storage path must not contain '.' or '..' segments".to_string());
            }
            decoded_segments.push(segment.to_string());
        }

        let url = Url::from_file_path(trimmed)
            .map_err(|()| "local storage path must be a valid absolute file path".to_string())?;
        let url_raw_path = url.path().strip_prefix('/').unwrap_or(url.path());
        let url_stripped = url_raw_path.strip_suffix('/').unwrap_or(url_raw_path);
        let raw_segments = if url_stripped.is_empty() {
            Vec::new()
        } else {
            url_stripped.split('/').map(str::to_string).collect()
        };
        if raw_segments.len() != decoded_segments.len() {
            return Err("local storage path normalization mismatch".to_string());
        }

        Ok(Self {
            scheme: "file".to_string(),
            authority: url.authority().to_string(),
            host: url.host_str().map(str::to_string),
            username: url.username().to_string(),
            raw_segments,
            decoded_segments,
        })
    }

    /// Parses either an explicit storage URL (using [`Self::parse_credential_prefix`])
    /// or an absolute local filesystem path (using [`Self::from_local_path`]).
    pub fn parse_location(raw: &str) -> Result<Self, String> {
        if raw.bytes().any(|b| b.is_ascii_control()) {
            return Err("storage location must not contain ASCII control characters".to_string());
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err("storage location must not be empty".to_string());
        }
        let looks_like_url = trimmed.contains("://")
            || trimmed
                .split_once(':')
                .is_some_and(|(scheme, _)| is_valid_storage_scheme(scheme));
        if looks_like_url {
            Self::parse_credential_prefix(raw)
        } else {
            Self::from_local_path(raw)
        }
    }

    pub fn scheme(&self) -> &str {
        &self.scheme
    }

    pub fn authority(&self) -> &str {
        &self.authority
    }

    pub fn host(&self) -> Option<&str> {
        self.host.as_deref()
    }

    pub fn username(&self) -> &str {
        &self.username
    }

    pub fn raw_segments(&self) -> &[String] {
        &self.raw_segments
    }

    pub fn decoded_segments(&self) -> &[String] {
        &self.decoded_segments
    }

    /// Decoded object-key segments inside the bucket/container (`&self.decoded_segments[1..]` for
    /// path-style `http[s]` cloud hosts; `&self.decoded_segments[..]` otherwise).
    pub fn object_segments(&self) -> &[String] {
        if matches!(self.scheme.as_str(), "http" | "https")
            && self
                .host
                .as_deref()
                .is_some_and(is_path_style_https_cloud_host)
        {
            self.decoded_segments.get(1..).unwrap_or(&[])
        } else {
            &self.decoded_segments
        }
    }

    /// Raw (percent-encoded) object-key segments inside the bucket/container
    /// (`&self.raw_segments[1..]` for path-style `http[s]` cloud hosts; `&self.raw_segments[..]` otherwise).
    pub fn raw_object_segments(&self) -> &[String] {
        if matches!(self.scheme.as_str(), "http" | "https")
            && self
                .host
                .as_deref()
                .is_some_and(is_path_style_https_cloud_host)
        {
            self.raw_segments.get(1..).unwrap_or(&[])
        } else {
            &self.raw_segments
        }
    }

    /// When `self` was parsed from an `http://` or `https://` cloud storage URL, returns
    /// the equivalent native cloud URL string preserving raw percent-encoded path segments:
    /// - Standard AWS S3 (`CloudBackendKind::S3` on standard AWS S3 host without `:port` and `!is_china`)
    ///   -> `"s3://{raw_bucket}/{raw_object_segments.join(\"/\")}"`
    /// - Standard GCS (`CloudBackendKind::Gcs` without `:port`)
    ///   -> `"gs://{raw_bucket}/{raw_object_segments.join(\"/\")}"`
    /// - Azure Blob/DFS/OneLake (`CloudBackendKind::Azure` with `!self.raw_segments.is_empty()`)
    ///   -> `"abfss://{raw_segments[0]}@{norm_dfs_host_with_opt_port}/{raw_segments[1..].join(\"/\")}"`
    ///
    /// Returns `None` for native schemes, Cloudflare R2 / Aliyun OSS / China custom endpoints,
    /// or unrecognized HTTP(S) hosts.
    pub fn companion_native_cloud_location(&self) -> Option<String> {
        fn format_native_url(
            scheme: &str,
            authority: &str,
            raw_object_segments: &[String],
        ) -> String {
            if raw_object_segments.is_empty() {
                format!("{scheme}://{authority}")
            } else {
                format!("{scheme}://{authority}/{}", raw_object_segments.join("/"))
            }
        }

        if !matches!(self.scheme.as_str(), "http" | "https") {
            return None;
        }
        let raw_host = self.host.as_deref()?;
        let lower = raw_host.to_ascii_lowercase();
        let authority_port = self
            .authority
            .rsplit_once('@')
            .map_or(self.authority.as_str(), |(_, hp)| hp)
            .rsplit_once(':')
            .and_then(|(h, p)| (!h.ends_with(']') && !p.contains(']')).then_some(p));

        if is_azure_https_cloud_host(&lower) {
            let (raw_container, rest_raw) = self.raw_segments.split_first()?;
            let norm_host = normalize_public_azure_endpoint_host(&lower);
            let azure_authority = match authority_port {
                Some(port) => format!("{raw_container}@{norm_host}:{port}"),
                None => format!("{raw_container}@{norm_host}"),
            };
            return Some(format_native_url("abfss", &azure_authority, rest_raw));
        }

        if authority_port.is_some() {
            return None;
        }

        if lower == "storage.googleapis.com" {
            let (raw_bucket, rest_raw) = self.raw_segments.split_first()?;
            return Some(format_native_url("gs", raw_bucket, rest_raw));
        }
        if let Some(bucket) = raw_host
            .get(
                ..raw_host
                    .len()
                    .saturating_sub(".storage.googleapis.com".len()),
            )
            .filter(|b| {
                lower.ends_with(".storage.googleapis.com") && !b.is_empty() && !b.contains('.')
            })
        {
            return Some(format_native_url("gs", bucket, &self.raw_segments));
        }

        if let Some(parsed_s3) = classify_s3_cloud_host(raw_host)
            && let S3CloudProvider::Aws {
                is_china: false, ..
            } = parsed_s3.provider
        {
            return match parsed_s3.bucket {
                Some(bucket) => Some(format_native_url("s3", bucket, &self.raw_segments)),
                None => {
                    let (raw_bucket, rest_raw) = self.raw_segments.split_first()?;
                    Some(format_native_url("s3", raw_bucket, rest_raw))
                }
            };
        }

        None
    }

    /// Logical cloud coordinates when this prefix addresses S3, Azure, or GCS (native or `http[s]`).
    pub fn to_logical_cloud_location(&self) -> Option<LogicalCloudLocation> {
        let authority_port = self
            .authority
            .rsplit_once('@')
            .map_or(self.authority.as_str(), |(_, hp)| hp)
            .rsplit_once(':')
            .and_then(|(h, p)| (!h.ends_with(']') && !p.contains(']')).then_some(p));
        let with_opt_port = |base: String| -> Option<String> {
            match authority_port {
                Some(port) if base.is_empty() => Some(format!(":{port}")),
                Some(port) => Some(format!("{base}:{port}")),
                None if base.is_empty() => None,
                None => Some(base),
            }
        };

        match self.scheme.as_str() {
            "s3" => Some(LogicalCloudLocation {
                backend: CloudBackendKind::S3,
                account_host: with_opt_port(String::new()),
                bucket_or_container: self.host.clone()?,
                object_segments: self.decoded_segments.clone(),
            }),
            "gs" => Some(LogicalCloudLocation {
                backend: CloudBackendKind::Gcs,
                account_host: with_opt_port(String::new()),
                bucket_or_container: self.host.clone()?,
                object_segments: self.decoded_segments.clone(),
            }),
            "abfs" | "adl" => {
                if self.authority.contains('@') {
                    let lower_host = self.host.as_deref()?.to_ascii_lowercase();
                    let norm_host = normalize_public_azure_endpoint_host(&lower_host);
                    Some(LogicalCloudLocation {
                        backend: CloudBackendKind::Azure,
                        account_host: with_opt_port(norm_host),
                        bucket_or_container: self.username.clone(),
                        object_segments: self.decoded_segments.clone(),
                    })
                } else {
                    Some(LogicalCloudLocation {
                        backend: CloudBackendKind::Azure,
                        account_host: None,
                        bucket_or_container: self.authority.clone(),
                        object_segments: self.decoded_segments.clone(),
                    })
                }
            }
            "http" | "https" => {
                let raw_host = self.host.as_deref()?;
                let lower = raw_host.to_ascii_lowercase();
                if is_azure_https_cloud_host(&lower) {
                    let (container, rest) = self.decoded_segments.split_first()?;
                    let norm_host = normalize_public_azure_endpoint_host(&lower);
                    Some(LogicalCloudLocation {
                        backend: CloudBackendKind::Azure,
                        account_host: with_opt_port(norm_host),
                        bucket_or_container: container.clone(),
                        object_segments: rest.to_vec(),
                    })
                } else if lower == "storage.googleapis.com" {
                    let (bucket, rest) = self.decoded_segments.split_first()?;
                    Some(LogicalCloudLocation {
                        backend: CloudBackendKind::Gcs,
                        account_host: with_opt_port(String::new()),
                        bucket_or_container: bucket.clone(),
                        object_segments: rest.to_vec(),
                    })
                } else if let Some(bucket) = raw_host
                    .get(
                        ..raw_host
                            .len()
                            .saturating_sub(".storage.googleapis.com".len()),
                    )
                    .filter(|b| {
                        lower.ends_with(".storage.googleapis.com")
                            && !b.is_empty()
                            && !b.contains('.')
                    })
                {
                    Some(LogicalCloudLocation {
                        backend: CloudBackendKind::Gcs,
                        account_host: with_opt_port(String::new()),
                        bucket_or_container: bucket.to_string(),
                        object_segments: self.decoded_segments.clone(),
                    })
                } else if let Some(parsed_s3) = classify_s3_cloud_host(raw_host) {
                    let service_host = match parsed_s3.provider {
                        S3CloudProvider::Aws { is_china, .. } => {
                            if is_china {
                                "amazonaws.com.cn".to_string()
                            } else {
                                String::new()
                            }
                        }
                        S3CloudProvider::CloudflareR2 { account } => {
                            format!("{}.r2.cloudflarestorage.com", account.to_ascii_lowercase())
                        }
                        S3CloudProvider::AliyunOss { region } => {
                            format!("s3.oss-{}.aliyuncs.com", region.to_ascii_lowercase())
                        }
                    };
                    let (bucket_or_container, object_segments) = match parsed_s3.bucket {
                        Some(bucket) => (bucket.to_string(), self.decoded_segments.clone()),
                        None => {
                            let (bucket, rest) = self.decoded_segments.split_first()?;
                            (bucket.clone(), rest.to_vec())
                        }
                    };
                    Some(LogicalCloudLocation {
                        backend: CloudBackendKind::S3,
                        account_host: with_opt_port(service_host),
                        bucket_or_container,
                        object_segments,
                    })
                } else {
                    None
                }
            }
            _ => None,
        }
    }

    /// Returns `true` when this prefix refers to a cloud bucket/container root
    /// with no object-key path segments.
    pub fn is_bucket_root(&self) -> bool {
        self.object_segments().is_empty()
    }

    /// Returns `true` if `self` covers `other` on a decoded path-segment boundary
    /// within the same canonical scheme and verbatim authority.
    pub fn covers(&self, other: &Self) -> bool {
        self.scheme == other.scheme
            && self.authority == other.authority
            && other.decoded_segments.starts_with(&self.decoded_segments)
    }

    /// Cross-scheme logical cloud prefix check, returning `Some(self.object_segments().len())`
    /// when `self` covers `other` (either via logical cloud coordinates or same-`(scheme, authority)`
    /// `self.covers(other)`), or `None` otherwise.
    pub fn logical_cloud_cover_depth(&self, other: &Self) -> Option<usize> {
        if let (Some(left), Some(right)) = (
            self.to_logical_cloud_location(),
            other.to_logical_cloud_location(),
        ) {
            if left.backend == right.backend
                && left.account_host == right.account_host
                && left.bucket_or_container == right.bucket_or_container
                && right.object_segments.starts_with(&left.object_segments)
            {
                return Some(left.object_segments.len());
            }
            return None;
        }
        self.covers(other).then(|| self.object_segments().len())
    }

    /// Returns the parent directory prefix by removing the final path segment, or
    /// `None` if already at a bucket/container root (or if removing the final segment
    /// of a `file://` prefix would yield the disallowed root `file:///`).
    pub fn parent_directory(&self) -> Option<Self> {
        if self.is_bucket_root() || (self.scheme == "file" && self.decoded_segments.len() == 1) {
            return None;
        }
        let mut parent = self.clone();
        parent.raw_segments.pop();
        parent.decoded_segments.pop();
        Some(parent)
    }

    /// Formats the canonical normalized URL string (canonical scheme, verbatim
    /// authority, RFC 3986 percent-encoded segments, no trailing slash).
    pub fn to_canonical_string(&self) -> String {
        let mut out = format!("{}://{}", self.scheme, self.authority);
        for segment in &self.decoded_segments {
            out.push('/');
            for part in utf8_percent_encode(segment, PATH_SEGMENT_ENCODE_SET) {
                out.push_str(part);
            }
        }
        out
    }
}

/// Returns whether two storage locations (explicit URLs or absolute local paths)
/// resolve to the exact same canonical or logical cloud location.
/// Returns `false` if either input is invalid.
pub fn same_storage_location(left: &str, right: &str) -> bool {
    let (Ok(left), Ok(right)) = (
        StorageLocationPrefix::parse_location(left),
        StorageLocationPrefix::parse_location(right),
    ) else {
        return false;
    };
    if left == right {
        return true;
    }
    matches!(
        (
            left.to_logical_cloud_location(),
            right.to_logical_cloud_location(),
        ),
        (Some(l), Some(r)) if l == r
    )
}

/// The access level of a storage credential issued by a catalog.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub enum StorageAccess {
    Read,
    ReadWrite,
}

/// An S3-compatible storage (or AWS S3 configuration override) that a catalog names
/// for a location.
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub struct S3Endpoint {
    /// Custom S3-compatible endpoint URL, or `None` for standard AWS S3.
    pub url: Option<String>,
    /// The region that the requests are signed with.
    pub region: Option<String>,
    /// Whether to use path-style addressing (`Some(true)`) or virtual-hosted-style
    /// addressing (`Some(false)`). When `None`, custom endpoints default to path-style
    /// addressing and AWS S3 keeps the default of the environment/client.
    pub path_style_access: Option<bool>,
}

impl S3Endpoint {
    /// Validates an S3-compatible endpoint URL, requiring `http` or `https` with a host
    /// and rejecting embedded userinfo, query parameters, and fragments.
    pub fn validate_url(raw: &str) -> Result<Url, &'static str> {
        let parsed = Url::parse(raw).map_err(|_| "invalid S3 endpoint URL")?;
        if !matches!(parsed.scheme(), "http" | "https") || !parsed.has_host() {
            return Err("S3 endpoint URL must use http or https with a host");
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err("S3 endpoint URL must not contain userinfo");
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err("S3 endpoint URL must not contain a query or fragment");
        }
        Ok(parsed)
    }
}

/// A required S3-compatible storage endpoint accessed using ambient environment
/// credentials (used by [`StorageCredential::S3Environment`]).
#[derive(Debug, Clone, Eq, PartialEq, Hash, PartialOrd, Ord)]
pub struct S3EnvironmentEndpoint {
    pub url: String,
    /// The region that the requests are signed with.
    pub region: Option<String>,
    /// Whether to use path-style addressing (`Some(true)`) or virtual-hosted-style
    /// addressing (`Some(false)`). When `None`, custom endpoints default to path-style
    /// addressing.
    pub path_style_access: Option<bool>,
}

impl From<&S3EnvironmentEndpoint> for S3Endpoint {
    fn from(endpoint: &S3EnvironmentEndpoint) -> Self {
        Self {
            url: Some(endpoint.url.clone()),
            region: endpoint.region.clone(),
            path_style_access: endpoint.path_style_access,
        }
    }
}

impl From<S3EnvironmentEndpoint> for S3Endpoint {
    fn from(endpoint: S3EnvironmentEndpoint) -> Self {
        Self {
            url: Some(endpoint.url),
            region: endpoint.region,
            path_style_access: endpoint.path_style_access,
        }
    }
}

/// A temporary storage credential issued by a catalog.
///
/// The credential is not serializable and its secret values are not shown
/// when it is formatted, so that it does not end up in plans, logs, or errors.
#[derive(Clone, Eq, PartialEq)]
pub enum StorageCredential {
    S3 {
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
        /// The storage that the credential is for, if it is not AWS S3.
        endpoint: Option<S3Endpoint>,
    },
    /// No credential for an S3-compatible storage, which is accessed with the
    /// credentials of the environment.
    S3Environment {
        endpoint: S3EnvironmentEndpoint,
    },
    AzureSas {
        token: String,
    },
    GcsOauth {
        token: String,
    },
}

impl fmt::Debug for StorageCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            Self::S3 { .. } => "S3",
            Self::S3Environment { .. } => "S3Environment",
            Self::AzureSas { .. } => "AzureSas",
            Self::GcsOauth { .. } => "GcsOauth",
        };
        write!(f, "StorageCredential::{kind}(<redacted>)")
    }
}

/// The storage credential issued by a catalog for the storage location of a table.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct TableStorageCredentials {
    pub credential: StorageCredential,
    /// The time when the credential expires, in milliseconds since the Unix epoch.
    pub expires_at_ms: Option<i64>,
    /// The access that the credential is known to give. A credential from a catalog
    /// can give more than the requested access. A credential that a worker gets from
    /// its session has the requested access here, whatever the credential gives.
    pub access: StorageAccess,
}

/// How a catalog-scoped storage location prefix should be accessed.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ScopedStorageCredentials {
    /// Access the prefix using vended credentials issued by the catalog.
    Vended(TableStorageCredentials),
    /// Authoritatively route the prefix to the environment's default object store,
    /// overriding any broader vended ancestor prefix without falling back to it.
    DefaultStore,
}

/// Temporary storage credentials (or an explicit default-store override) issued by a
/// catalog for a specific storage location prefix of a table.
///
/// Like [`TableStorageCredentials`], this type is not serializable and its secret
/// values are redacted when formatted with [`fmt::Debug`].
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ScopedTableStorageCredentials {
    pub location: String,
    pub credentials: ScopedStorageCredentials,
}

impl ScopedTableStorageCredentials {
    pub fn vended(location: impl Into<String>, credentials: TableStorageCredentials) -> Self {
        Self {
            location: location.into(),
            credentials: ScopedStorageCredentials::Vended(credentials),
        }
    }

    pub fn default_store(location: impl Into<String>) -> Self {
        Self {
            location: location.into(),
            credentials: ScopedStorageCredentials::DefaultStore,
        }
    }
}

struct TableAccessCleanupInner {
    cleanup: Mutex<Option<Box<dyn FnOnce() + Send + Sync>>>,
}

impl TableAccessCleanupInner {
    fn run_now(&self) {
        // Recover from lock poisoning rather than panicking inside cleanup or Drop.
        let cleanup = match self.cleanup.lock() {
            Ok(mut guard) => guard.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(cleanup) = cleanup {
            cleanup();
        }
    }
}

impl Drop for TableAccessCleanupInner {
    fn drop(&mut self) {
        self.run_now();
    }
}

/// Shared RAII handle that runs an idempotent cleanup callback at most once, either
/// explicitly via [`Self::run_now`] or automatically when the last clone is dropped.
///
/// Cloning shares ownership of the same cleanup action, so temporary plan clones
/// created during optimization or physical planning do not trigger cleanup while a
/// live plan still holds a clone.
#[derive(Clone)]
pub struct TableAccessCleanup(Arc<TableAccessCleanupInner>);

impl TableAccessCleanup {
    pub fn new(cleanup: impl FnOnce() + Send + Sync + 'static) -> Self {
        Self(Arc::new(TableAccessCleanupInner {
            cleanup: Mutex::new(Some(Box::new(cleanup))),
        }))
    }

    /// Runs the cleanup callback synchronously if it has not already been executed.
    pub fn run_now(&self) {
        self.0.run_now();
    }
}

impl fmt::Debug for TableAccessCleanup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TableAccessCleanup")
    }
}

/// Scope guard that executes one or more [`TableAccessCleanup`] handles either
/// explicitly via [`Self::run_now`] or automatically when dropped.
#[derive(Debug, Default)]
pub struct TableAccessCleanupGuard {
    cleanups: Vec<TableAccessCleanup>,
}

impl TableAccessCleanupGuard {
    pub fn new(cleanups: impl IntoIterator<Item = TableAccessCleanup>) -> Self {
        Self {
            cleanups: cleanups.into_iter().collect(),
        }
    }

    pub fn push(&mut self, cleanup: TableAccessCleanup) {
        self.cleanups.push(cleanup);
    }

    pub fn extend(&mut self, cleanups: impl IntoIterator<Item = TableAccessCleanup>) {
        self.cleanups.extend(cleanups);
    }

    pub fn is_empty(&self) -> bool {
        self.cleanups.is_empty()
    }

    /// Transfers ownership of all cleanup handles out of this guard without
    /// running them.
    pub fn take(&mut self) -> Vec<TableAccessCleanup> {
        std::mem::take(&mut self.cleanups)
    }

    /// Drops this guard's cleanup handles without calling [`TableAccessCleanup::run_now`].
    /// When another live clone owns the cleanup, execution is deferred to that owner.
    pub fn defuse(&mut self) {
        self.cleanups.clear();
    }

    pub fn run_now(&mut self) {
        for cleanup in self.cleanups.drain(..) {
            cleanup.run_now();
        }
    }
}

impl Drop for TableAccessCleanupGuard {
    fn drop(&mut self) {
        self.run_now();
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

    use super::{
        StorageLocationPrefix, TableAccessCleanup, TableAccessCleanupGuard, same_storage_location,
    };

    fn normalize_storage_location(raw: &str) -> Result<String, String> {
        StorageLocationPrefix::parse_location(raw).map(|prefix| prefix.to_canonical_string())
    }

    fn hash_of<T: Hash>(value: &T) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn table_access_cleanup_runs_once_via_run_now_and_ignores_subsequent_drops() {
        let count = Arc::new(AtomicUsize::new(0));
        let count_clone = Arc::clone(&count);
        let cleanup = TableAccessCleanup::new(move || {
            count_clone.fetch_add(1, AtomicOrdering::SeqCst);
        });
        let clone_a = cleanup.clone();
        let clone_b = cleanup.clone();

        drop(clone_a);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);

        cleanup.run_now();
        assert_eq!(count.load(AtomicOrdering::SeqCst), 1);

        // Subsequent explicit calls and drops of remaining clones are no-ops.
        cleanup.run_now();
        clone_b.run_now();
        drop(clone_b);
        drop(cleanup);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 1);
    }

    #[test]
    fn table_access_cleanup_runs_once_when_last_clone_drops() {
        let count = Arc::new(AtomicUsize::new(0));
        let count_clone = Arc::clone(&count);
        let cleanup = TableAccessCleanup::new(move || {
            count_clone.fetch_add(1, AtomicOrdering::SeqCst);
        });
        let temp_clone = cleanup.clone();

        // Dropping a temporary clone while a live handle remains must not evict prematurely.
        drop(temp_clone);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);

        // Dropping the final handle evicts immediately.
        drop(cleanup);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 1);
    }

    #[test]
    fn table_access_cleanup_guard_supports_multiple_handles_take_and_defuse() {
        let count = Arc::new(AtomicUsize::new(0));
        let make = || {
            let c = Arc::clone(&count);
            TableAccessCleanup::new(move || {
                c.fetch_add(1, AtomicOrdering::SeqCst);
            })
        };

        let mut guard = TableAccessCleanupGuard::new(Some(make()));
        guard.push(make());
        assert!(!guard.is_empty());

        let taken = guard.take();
        assert!(guard.is_empty());
        drop(guard);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);

        let keep_alive = taken.clone();
        let mut guard2 = TableAccessCleanupGuard::new(taken);
        guard2.defuse();
        drop(guard2);
        assert_eq!(count.load(AtomicOrdering::SeqCst), 0);

        let mut guard3 = TableAccessCleanupGuard::new(keep_alive);
        guard3.run_now();
        assert_eq!(count.load(AtomicOrdering::SeqCst), 2);
    }

    #[test]
    fn storage_location_prefix_rejects_traversal_encoding_control_and_malformed_urls() {
        let invalid_cases = [
            "",
            "   ",
            "/",
            "file:///",
            "file:/",
            "file://localhost/",
            "s3://",
            "s3:///",
            "s3:///bucket/a",
            "s3://bucket//",
            "s3://bucket//a",
            "s3://bucket/a//b",
            "s3://bucket/a/b//",
            "s3://bucket/./a",
            "s3://bucket/../a",
            "s3://bucket/a/..",
            // WHATWG url-2.5.9 silently collapses %2e / %2e%2e unless rejected pre-parse.
            "s3://bucket/%2e/a",
            "s3://bucket/%2E/a",
            "s3://bucket/%2e%2e/a",
            "s3://bucket/%2E%2E/a",
            "s3://bucket/%2e./a",
            "s3://bucket/.%2e/a",
            "file:///tmp/%2e%2e/etc/passwd",
            "file:/tmp/%2e%2e/etc/passwd",
            // Encoded slashes, backslashes, control chars, invalid UTF-8.
            "s3://bucket/a%2fb",
            "s3://bucket/a%2Fb",
            "s3://bucket/a%5cb",
            "s3://bucket/a%5Cb",
            "s3://bucket/a\\b",
            "s3://bucket/a?foo=1",
            "s3://bucket/a#frag",
            "s3://bucket/a/%00/b",
            "s3://bucket/a/%0a/b",
            "s3://bucket/a/%7f/b",
            "s3://bucket/%ff/b",
            // Control chars before trim.
            "\ns3://bucket/a",
            "s3://bucket/a\n",
            "\ts3://bucket/a",
            "s3://bucket/a\r",
            "s3://bucket/a\x00",
            // Non-:// non-file forms.
            "http:example.com/a",
            "s3:/bucket/a",
            "s3:bucket/a",
            "file:relative/path",
            // Bare local paths are rejected for credential prefixes.
            "/tmp/warehouse/tbl",
            // Passwords & non-Azure usernames.
            "s3://user@bucket/a",
            "s3://user:pass@bucket/a",
            "s3://:pass@bucket/a",
            "s3://@bucket/a",
            "gs://user@bucket/a",
            "http://user@host/a",
            "https://user:pass@host/a",
            "file://user@localhost/tmp/a",
            "abfss://c1:secret@acct.dfs.core.windows.net/a",
            "abfss://c1:@acct.dfs.core.windows.net/a",
            "abfss://@acct.dfs.core.windows.net/a",
            "abfss://c1@c2@acct.dfs.core.windows.net/a",
            "abfss://c1@/a",
        ];

        for case in invalid_cases {
            assert!(
                StorageLocationPrefix::parse_credential_prefix(case).is_err(),
                "expected invalid credential prefix to be rejected: {case:?}"
            );
        }
    }

    #[test]
    fn storage_location_prefix_isolates_azure_containers_and_ports() {
        let c1 = StorageLocationPrefix::parse_credential_prefix(
            "abfss://c1@acct.dfs.core.windows.net/dir",
        )
        .unwrap();
        let c2 = StorageLocationPrefix::parse_credential_prefix(
            "abfss://c2@acct.dfs.core.windows.net/dir",
        )
        .unwrap();
        assert_eq!(c1.scheme(), "abfs");
        assert_eq!(c1.authority(), "c1@acct.dfs.core.windows.net");
        assert_eq!(c1.username(), "c1");
        assert_eq!(c1.host(), Some("acct.dfs.core.windows.net"));
        assert_ne!(c1, c2);
        assert!(!c1.covers(&c2));
        assert!(!c2.covers(&c1));

        let with_port =
            StorageLocationPrefix::parse_credential_prefix("s3://bucket:9000/dir").unwrap();
        let without_port =
            StorageLocationPrefix::parse_credential_prefix("s3://bucket/dir").unwrap();
        assert_ne!(with_port, without_port);
        assert!(!with_port.covers(&without_port));
        assert!(!without_port.covers(&with_port));
    }

    #[test]
    fn storage_location_prefix_bucket_root_covers_parent_and_encoding_equivalence() {
        let root = StorageLocationPrefix::parse_credential_prefix("s3a://My-Bucket/").unwrap();
        assert!(root.is_bucket_root());
        assert_eq!(root.scheme(), "s3");
        assert_eq!(root.authority(), "My-Bucket");
        assert!(root.decoded_segments().is_empty());
        assert!(root.parent_directory().is_none());

        let child =
            StorageLocationPrefix::parse_credential_prefix("s3://My-Bucket/db/tbl/").unwrap();
        assert!(!child.is_bucket_root());
        assert!(root.covers(&child));
        assert!(!child.covers(&root));

        let sibling =
            StorageLocationPrefix::parse_credential_prefix("s3://My-Bucket/db/tbl2").unwrap();
        assert!(!child.covers(&sibling));

        let parent = child.parent_directory().unwrap();
        assert_eq!(parent.decoded_segments(), &["db".to_string()]);
        assert!(parent.covers(&child));
        assert!(parent.covers(&sibling));
        assert_eq!(parent.parent_directory().unwrap(), root);

        let file_top = StorageLocationPrefix::parse_credential_prefix("file:///tmp").unwrap();
        assert!(file_top.parent_directory().is_none());
        let file_child =
            StorageLocationPrefix::parse_credential_prefix("file:/tmp/table/").unwrap();
        assert_eq!(file_child.parent_directory().unwrap(), file_top);

        // Encoding-spelling equivalence: same Eq/Hash/covers, distinct raw_segments.
        let lower =
            StorageLocationPrefix::parse_credential_prefix("s3://bucket/p%3a1/k=v").unwrap();
        let upper =
            StorageLocationPrefix::parse_credential_prefix("s3://bucket/p%3A1/k%3Dv").unwrap();
        assert_eq!(lower, upper);
        assert_eq!(hash_of(&lower), hash_of(&upper));
        assert_eq!(lower.raw_segments(), &["p%3a1", "k=v"]);
        assert_eq!(upper.raw_segments(), &["p%3A1", "k%3Dv"]);
        assert_eq!(lower.decoded_segments(), &["p:1", "k=v"]);
        assert_eq!(lower.to_canonical_string(), upper.to_canonical_string());
    }

    #[test]
    fn normalize_and_same_storage_location_handle_local_paths_safely() {
        assert_eq!(
            normalize_storage_location("/tmp/a?b").unwrap(),
            "file:///tmp/a%3Fb"
        );
        assert_eq!(
            normalize_storage_location("/tmp/100%").unwrap(),
            "file:///tmp/100%25"
        );
        assert!(same_storage_location("/tmp/a?b", "file:///tmp/a%3Fb"));
        assert!(same_storage_location("/tmp/100%", "file:///tmp/100%25"));
        assert!(same_storage_location("/tmp/dir/", "file:///tmp/dir"));
        assert!(same_storage_location("s3a://Bucket/a/", "s3://Bucket/a"));

        for bad_local in [
            "/",
            "/tmp//a",
            "/tmp/a//",
            "/tmp/./a",
            "/tmp/../a",
            "/tmp/a\\b",
            "/tmp/a\nb",
            "relative/path",
        ] {
            assert!(
                normalize_storage_location(bad_local).is_err(),
                "expected invalid local path to be rejected: {bad_local:?}"
            );
            assert!(!same_storage_location(bad_local, bad_local));
        }
    }
}
