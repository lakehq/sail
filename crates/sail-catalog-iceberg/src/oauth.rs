// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeMap;
use std::fmt::{Debug, Formatter};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use percent_encoding::percent_decode_str;
use reqwest::header::{ACCEPT, HeaderName, HeaderValue, USER_AGENT};
use reqwest::{Client, Method, Response, StatusCode};
use sail_catalog::credentials::CatalogCredentials;
use sail_catalog::error::{CatalogError, CatalogResult};
use sail_catalog::openapi::{
    PreparedErrorResponse, REDACTED, SensitiveSecret, can_safely_scrub_header,
    collect_request_secrets, extend_raw_secrets, extend_url_secrets, finalize_secrets,
    is_sensitive_query_param, non_empty_json_str, prepare_error_response, read_error_body,
    sanitize_reqwest_error, sanitize_url, scrub_text_with_secrets, truncate_error_message,
};
use sail_common::utils::http::SAIL_USER_AGENT;
use secrecy::{ExposeSecret, SecretString};
use serde::Deserialize;
use tokio::sync::Mutex;
use tokio::time::Instant;
use url::Url;

use crate::provider::validate_custom_headers;

const OAUTH_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const OAUTH_REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_REFRESH_MARGIN: Duration = Duration::from_secs(300);
const REFRESH_RETRY_DELAY: Duration = Duration::from_secs(5);
const MAX_TOKEN_RESPONSE_BODY_LENGTH: usize = 1024 * 1024;
const CONTENT_TYPE_JSON: &str = "application/json";
const TOKEN_PARSE_ERROR_MESSAGE: &str = "Failed to parse OAuth token response";

/// Options for OAuth 2.0 client credentials authentication against an Iceberg
/// REST catalog or an external authorization server.
#[derive(Clone)]
pub struct OAuthOptions {
    pub token_url: String,
    pub client_id: Option<String>,
    pub client_secret: SecretString,
    pub scope: Option<String>,
    pub audience: Option<String>,
    pub resource: Option<String>,
    pub headers: BTreeMap<String, SecretString>,
}

impl Debug for OAuthOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        struct RedactedHeaderMap<'a>(&'a BTreeMap<String, SecretString>);

        impl Debug for RedactedHeaderMap<'_> {
            fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                let mut map = f.debug_map();
                for key in self.0.keys() {
                    map.entry(key, &REDACTED);
                }
                map.finish()
            }
        }

        f.debug_struct("OAuthOptions")
            .field("token_url", &sanitize_url(&self.token_url))
            .field("client_id", &self.client_id)
            .field("client_secret", &REDACTED)
            .field("scope", &self.scope)
            .field("audience", &self.audience)
            .field("resource", &self.resource)
            .field("headers", &RedactedHeaderMap(&self.headers))
            .finish()
    }
}

/// Returns whether two HTTP(S) URIs share the same origin (scheme, host, and effective port).
pub fn same_http_origin(first: &str, second: &str) -> bool {
    let Ok(first) = Url::parse(first.trim()) else {
        return false;
    };
    let Ok(second) = Url::parse(second.trim()) else {
        return false;
    };
    matches!(first.scheme(), "http" | "https")
        && matches!(second.scheme(), "http" | "https")
        && first.origin() == second.origin()
}

/// Resolves the OAuth 2.0 token endpoint URI for an Iceberg REST catalog.
///
/// When `oauth_server_uri` is omitted, defaults to `<catalog_uri>/v1/oauth/tokens`.
/// Relative `oauth_server_uri` values are resolved against `catalog_uri`.
pub fn resolve_oauth_token_url(
    catalog_uri: &str,
    oauth_server_uri: Option<&str>,
) -> CatalogResult<String> {
    let parse_base = || -> CatalogResult<Url> {
        let mut base = Url::parse(catalog_uri.trim()).map_err(|e| {
            CatalogError::InvalidArgument(format!(
                "Invalid Iceberg REST catalog option 'uri' '{}': {e}",
                sanitize_url(catalog_uri)
            ))
        })?;
        validate_http_url(&base, "uri")?;
        base.set_query(None);
        base.set_fragment(None);
        if !base.path().ends_with('/') {
            let path = format!("{}/", base.path());
            base.set_path(&path);
        }
        Ok(base)
    };

    match oauth_server_uri {
        None => {
            let base = parse_base()?;
            let resolved = base.join("v1/oauth/tokens").map_err(|e| {
                CatalogError::InvalidArgument(format!(
                    "Failed to construct default OAuth token URI from catalog 'uri' '{}': {e}",
                    sanitize_url(catalog_uri)
                ))
            })?;
            validate_http_url(&resolved, "uri")?;
            Ok(resolved.into())
        }
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(CatalogError::InvalidArgument(
                    "Iceberg REST catalog option 'oauth_server_uri' must not be empty".to_string(),
                ));
            }
            match Url::parse(trimmed) {
                Ok(url) => {
                    validate_http_url(&url, "oauth_server_uri")?;
                    Ok(url.into())
                }
                Err(url::ParseError::RelativeUrlWithoutBase) => {
                    let base = parse_base()?;
                    let resolved = base.join(trimmed).map_err(|e| {
                        CatalogError::InvalidArgument(format!(
                            "Invalid Iceberg REST catalog option 'oauth_server_uri' '{}': {e}",
                            sanitize_url(trimmed)
                        ))
                    })?;
                    validate_http_url(&resolved, "oauth_server_uri")?;
                    Ok(resolved.into())
                }
                Err(e) => Err(CatalogError::InvalidArgument(format!(
                    "Invalid Iceberg REST catalog option 'oauth_server_uri' '{}': {e}",
                    sanitize_url(trimmed)
                ))),
            }
        }
    }
}

fn validate_http_url(url: &Url, option_name: &str) -> CatalogResult<()> {
    if !matches!(url.scheme(), "http" | "https") || !url.has_host() {
        return Err(CatalogError::InvalidArgument(format!(
            "Iceberg REST catalog option '{option_name}' must be a valid HTTP or HTTPS URI: '{}'",
            sanitize_url(url.as_str())
        )));
    }
    Ok(())
}

#[derive(Clone)]
struct CachedToken {
    token: String,
    refresh_at: Option<Instant>,
    expires_at: Option<Instant>,
}

impl Debug for CachedToken {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedToken")
            .field("token", &REDACTED)
            .field("refresh_at", &self.refresh_at)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

enum TokenFetchError {
    Transient(CatalogError),
    Permanent(CatalogError),
}

impl From<CatalogError> for TokenFetchError {
    fn from(error: CatalogError) -> Self {
        Self::Permanent(error)
    }
}

#[derive(Debug, Default)]
struct TokenCache {
    cache: Mutex<Option<CachedToken>>,
}

impl TokenCache {
    async fn get_or_insert_with<F, Fut>(&self, fetch: F) -> CatalogResult<String>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<(String, Option<Instant>), TokenFetchError>>,
    {
        let mut locked = self.cache.lock().await;
        let now = Instant::now();
        if let Some(cached) = locked.as_ref()
            && cached.refresh_at.is_none_or(|refresh_at| now < refresh_at)
        {
            return Ok(cached.token.clone());
        }

        let (token, expiry) = match fetch().await {
            Ok(token) => token,
            Err(TokenFetchError::Permanent(error)) => return Err(error),
            Err(TokenFetchError::Transient(error)) => {
                // A slow refresh can outlive the old token. Check expiry after the request.
                let now = Instant::now();
                if let Some(cached) = locked.as_mut()
                    && let Some(expiry) = cached.expires_at
                    && now < expiry
                {
                    let retry_at = now
                        .checked_add(REFRESH_RETRY_DELAY)
                        .map_or(expiry, |retry_at| retry_at.min(expiry));
                    cached.refresh_at = Some(retry_at);
                    return Ok(cached.token.clone());
                }
                return Err(error);
            }
        };
        let now = Instant::now();
        let refresh_at = expiry.map(|expiry| {
            let ttl = expiry.saturating_duration_since(now);
            let margin = MAX_REFRESH_MARGIN.min(ttl / 4);
            now.checked_add(ttl.saturating_sub(margin))
                .unwrap_or(expiry)
        });
        *locked = Some(CachedToken {
            token: token.clone(),
            refresh_at,
            expires_at: expiry,
        });
        Ok(token)
    }

    async fn invalidate_if_eq(&self, rejected: &str) -> bool {
        let mut locked = self.cache.lock().await;
        if locked
            .as_ref()
            .is_some_and(|cached| cached.token == rejected)
        {
            *locked = None;
            true
        } else {
            false
        }
    }
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    token_type: Option<String>,
    #[serde(default)]
    expires_in: Option<u64>,
}

/// Credentials that acquire, cache, and refresh bearer tokens using the OAuth
/// 2.0 client credentials grant flow.
pub struct OAuthCatalogCredentials {
    options: OAuthOptions,
    headers: Vec<(HeaderName, HeaderValue)>,
    client: Client,
    cache: TokenCache,
}

impl Debug for OAuthCatalogCredentials {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OAuthCatalogCredentials")
            .field("options", &self.options)
            .field("cache", &self.cache)
            .finish()
    }
}

impl OAuthCatalogCredentials {
    pub fn try_new(options: OAuthOptions) -> CatalogResult<Self> {
        let parsed = Url::parse(options.token_url.trim()).map_err(|e| {
            CatalogError::InvalidArgument(format!(
                "Invalid OAuth token URI '{}': {e}",
                sanitize_url(&options.token_url)
            ))
        })?;
        validate_http_url(&parsed, "oauth_server_uri")?;
        if options
            .client_id
            .as_deref()
            .is_some_and(|id| id.trim().is_empty())
        {
            return Err(CatalogError::InvalidArgument(
                "Iceberg REST catalog option 'oauth_client_id' must not be empty".to_string(),
            ));
        }
        if options.client_secret.expose_secret().is_empty() {
            return Err(CatalogError::InvalidArgument(
                "Iceberg REST catalog option 'oauth_client_secret' must not be empty".to_string(),
            ));
        }
        let headers = validate_custom_headers(&options.headers)?;
        let client = Client::builder()
            .connect_timeout(OAUTH_CONNECT_TIMEOUT)
            .timeout(OAUTH_REQUEST_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| {
                CatalogError::External(format!("Failed to build OAuth HTTP client: {e}"))
            })?;

        Ok(Self {
            options: OAuthOptions {
                token_url: parsed.into(),
                ..options
            },
            headers,
            client,
            cache: TokenCache::default(),
        })
    }

    async fn fetch_token(&self) -> Result<(String, Option<Instant>), TokenFetchError> {
        let secret = self.options.client_secret.expose_secret();
        let secrets = std::iter::once(secret)
            .chain(
                self.options
                    .headers
                    .values()
                    .map(|value| value.expose_secret()),
            )
            .collect::<Vec<_>>();
        let mut params = vec![("grant_type", "client_credentials")];
        if let Some(client_id) = self.options.client_id.as_deref() {
            params.push(("client_id", client_id));
        }
        params.push(("client_secret", secret));
        if let Some(scope) = self
            .options
            .scope
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            params.push(("scope", scope));
        }
        if let Some(audience) = self
            .options
            .audience
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            params.push(("audience", audience));
        }
        if let Some(resource) = self
            .options
            .resource
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            params.push(("resource", resource));
        }

        let started_at = Instant::now();
        let mut request_builder = self
            .client
            .request(Method::POST, &self.options.token_url)
            .header(ACCEPT, HeaderValue::from_static(CONTENT_TYPE_JSON))
            .header(USER_AGENT, HeaderValue::from_static(SAIL_USER_AGENT));
        for (name, value) in &self.headers {
            request_builder = request_builder.header(name, value);
        }
        let request = request_builder
            .form(&params)
            .build()
            .map_err(|e| token_request_error(e, &self.options.token_url, &secrets, &[]))?;
        let request_secrets = collect_request_secrets(&request);
        let response = self.client.execute(request).await.map_err(|e| {
            token_request_error(e, &self.options.token_url, &secrets, &request_secrets)
        })?;

        let token_response = parse_token_response(
            response,
            &self.options.token_url,
            &secrets,
            &request_secrets,
            &self.headers,
        )
        .await?;

        if token_response.access_token.trim().is_empty() {
            return Err(CatalogError::External(
                "OAuth token response contained an empty access_token".to_string(),
            )
            .into());
        }
        if let Some(token_type) = token_response.token_type.as_deref().map(str::trim)
            && !token_type.is_empty()
            && !token_type.eq_ignore_ascii_case("bearer")
        {
            return Err(CatalogError::External(
                "OAuth token response returned an unsupported token_type".to_string(),
            )
            .into());
        }
        if HeaderValue::from_str(&format!("Bearer {}", token_response.access_token)).is_err() {
            return Err(CatalogError::External(
                "OAuth token response contained an invalid access_token header value".to_string(),
            )
            .into());
        }

        let expiry = match token_response.expires_in {
            Some(expires_in) => started_at.checked_add(Duration::from_secs(expires_in)),
            None => jwt_expiry(&token_response.access_token),
        };

        Ok((token_response.access_token, expiry))
    }
}

#[async_trait::async_trait]
impl CatalogCredentials for OAuthCatalogCredentials {
    async fn retrieve(&self) -> CatalogResult<Option<String>> {
        let token = self.cache.get_or_insert_with(|| self.fetch_token()).await?;
        Ok(Some(token))
    }

    async fn invalidate(&self, rejected: &str) {
        self.cache.invalidate_if_eq(rejected).await;
    }
}

fn collect_oauth_secrets(
    endpoints: &[&str],
    raw_secrets: &[&str],
    request_secrets: &[SensitiveSecret],
) -> Vec<SensitiveSecret> {
    let mut secrets = request_secrets.to_vec();
    for &endpoint in endpoints {
        extend_url_secrets(endpoint, &mut secrets);
    }
    extend_raw_secrets(raw_secrets, &mut secrets);
    finalize_secrets(&mut secrets);
    secrets
}

fn form_urlencoded_decode(raw: &str) -> String {
    let plus_replaced = raw.replace('+', " ");
    percent_decode_str(&plus_replaced)
        .decode_utf8_lossy()
        .into_owned()
}

fn can_safely_scrub_candidate(value: &str) -> bool {
    value.is_empty() || SensitiveSecret::standalone(value).is_some()
}

fn can_safely_scrub_raw_and_decoded(raw: &str) -> bool {
    if !can_safely_scrub_candidate(raw) {
        return false;
    }
    if let Ok(decoded) = percent_decode_str(raw).decode_utf8() {
        if !can_safely_scrub_candidate(decoded.as_ref()) {
            return false;
        }
        if !can_safely_scrub_candidate(decoded.trim()) {
            return false;
        }
    }
    true
}

fn can_safely_scrub_raw_secret(raw: &str) -> bool {
    let trimmed = raw.trim();
    can_safely_scrub_raw_and_decoded(raw)
        && (trimmed == raw || can_safely_scrub_raw_and_decoded(trimmed))
}

fn can_safely_scrub_url_secrets(endpoint: &str) -> bool {
    let Ok(url) = Url::parse(endpoint) else {
        return true;
    };
    if !can_safely_scrub_raw_secret(url.username()) {
        return false;
    }
    if let Some(password) = url.password()
        && !can_safely_scrub_raw_secret(password)
    {
        return false;
    }
    if let Some(query) = url.query() {
        for segment in query.split('&') {
            let Some((raw_key, raw_val)) = segment.split_once('=') else {
                continue;
            };
            let key_decoded = form_urlencoded_decode(raw_key);
            if !is_sensitive_query_param(&key_decoded) && !is_sensitive_query_param(raw_key) {
                continue;
            }
            if !can_safely_scrub_raw_secret(raw_val) {
                return false;
            }
            let form_decoded = form_urlencoded_decode(raw_val);
            if !can_safely_scrub_candidate(&form_decoded)
                || !can_safely_scrub_candidate(form_decoded.trim())
            {
                return false;
            }
        }
    }
    true
}

fn can_safely_scrub_oauth_secrets(endpoints: &[&str], raw_secrets: &[&str]) -> bool {
    raw_secrets.iter().all(|s| can_safely_scrub_raw_secret(s))
        && endpoints.iter().all(|e| can_safely_scrub_url_secrets(e))
}

fn replace_unsanitized_endpoints(text: &str, endpoints: &[&str]) -> String {
    let mut sanitized = text.to_string();
    for &endpoint in endpoints {
        let safe = sanitize_url(endpoint);
        if safe != endpoint {
            sanitized = sanitized.replace(endpoint, &safe);
        }
    }
    sanitized
}

fn scrub_oauth_text(
    text: &str,
    endpoints: &[&str],
    raw_secrets: &[&str],
    request_secrets: &[SensitiveSecret],
) -> String {
    let scrubbed = replace_unsanitized_endpoints(text, endpoints);
    let secrets = collect_oauth_secrets(endpoints, raw_secrets, request_secrets);
    let scrubbed = scrub_text_with_secrets(&scrubbed, &secrets);
    truncate_error_message(&scrubbed)
}

fn format_oauth_error_summary(
    prepared: &PreparedErrorResponse,
    endpoints: &[&str],
) -> Option<String> {
    let object = prepared
        .sanitized_json
        .as_ref()
        .and_then(serde_json::Value::as_object);

    let error_code = object
        .and_then(|obj| non_empty_json_str(obj.get("error")))
        .or(prepared.error_type.as_deref())
        .or_else(|| {
            object.and_then(|obj| {
                non_empty_json_str(obj.get("error").and_then(|error| error.get("code")))
                    .or_else(|| non_empty_json_str(obj.get("error_code")))
            })
        });
    let message = prepared.message.as_deref();

    let combined = match (error_code, message) {
        (Some(code), Some(msg)) if code != msg => format!("{code}: {msg}"),
        (Some(code), _) => code.to_string(),
        (None, Some(msg)) => msg.to_string(),
        (None, None) => return None,
    };

    let sanitized = replace_unsanitized_endpoints(&combined, endpoints);
    Some(truncate_error_message(&sanitized))
}

fn token_request_error(
    error: reqwest::Error,
    endpoint_url: &str,
    raw_secrets: &[&str],
    request_secrets: &[SensitiveSecret],
) -> TokenFetchError {
    let transient = error.is_timeout() || error.is_connect() || error.is_request();
    let error = sanitize_reqwest_error(error);
    let message = scrub_oauth_text(
        &error.to_string(),
        &[endpoint_url],
        raw_secrets,
        request_secrets,
    );
    let error = CatalogError::External(format!("Failed to fetch OAuth token: {message}"));
    if transient {
        TokenFetchError::Transient(error)
    } else {
        TokenFetchError::Permanent(error)
    }
}

async fn read_bounded_body(
    mut response: Response,
    endpoints: &[&str],
    raw_secrets: &[&str],
    request_secrets: &[SensitiveSecret],
) -> Result<Vec<u8>, TokenFetchError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|e| {
        let e = sanitize_reqwest_error(e);
        let message = scrub_oauth_text(&e.to_string(), endpoints, raw_secrets, request_secrets);
        TokenFetchError::Transient(CatalogError::External(format!(
            "Failed to read OAuth token response: {message}"
        )))
    })? {
        if body.len().saturating_add(chunk.len()) > MAX_TOKEN_RESPONSE_BODY_LENGTH {
            return Err(CatalogError::External(
                "OAuth token response body exceeded maximum allowed size".to_string(),
            )
            .into());
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

async fn parse_token_response(
    response: Response,
    endpoint_url: &str,
    raw_secrets: &[&str],
    request_secrets: &[SensitiveSecret],
    headers: &[(HeaderName, HeaderValue)],
) -> Result<OAuthTokenResponse, TokenFetchError> {
    let status = response.status();
    let response_url = response.url().as_str().to_string();
    let endpoints = [endpoint_url, response_url.as_str()];
    if !status.is_success() {
        // The shared scrubber skips short standalone secrets. In that case no
        // server-supplied text is safe to include, even the OAuth error code.
        let summary = if can_safely_scrub_oauth_secrets(&endpoints, raw_secrets)
            && headers.iter().all(|(name, value)| {
                value
                    .to_str()
                    .is_ok_and(|value| can_safely_scrub_header(name.as_str(), value))
            }) {
            let body = read_error_body(response).await;
            let secrets = collect_oauth_secrets(&endpoints, raw_secrets, request_secrets);
            let prepared = prepare_error_response(&body, false, &secrets);
            format_oauth_error_summary(&prepared, &endpoints)
        } else {
            None
        };
        let detail = match summary {
            Some(summary) => format!("OAuth token request failed with status {status}: {summary}"),
            None => format!("OAuth token request failed with status {status}"),
        };
        let error = match status {
            StatusCode::UNAUTHORIZED => CatalogError::Unauthorized(detail),
            StatusCode::FORBIDDEN => CatalogError::Forbidden(detail),
            StatusCode::TOO_MANY_REQUESTS => CatalogError::RateLimited(detail),
            StatusCode::REQUEST_TIMEOUT => CatalogError::External(detail),
            status if status.is_client_error() => CatalogError::InvalidArgument(detail),
            _ => CatalogError::External(detail),
        };
        return Err(
            if status.is_server_error()
                || matches!(
                    status,
                    StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT
                )
            {
                TokenFetchError::Transient(error)
            } else {
                TokenFetchError::Permanent(error)
            },
        );
    }

    let bytes = read_bounded_body(response, &endpoints, raw_secrets, request_secrets).await?;
    serde_json::from_slice(&bytes)
        .map_err(|_| CatalogError::External(TOKEN_PARSE_ERROR_MESSAGE.to_string()).into())
}

/// Extracts an expiration [`Instant`] from a JWT `exp` claim when `expires_in`
/// is absent from the OAuth token response.
fn jwt_expiry(token: &str) -> Option<Instant> {
    let mut parts = token.split('.');
    let _header = parts.next()?;
    let payload = parts.next()?;
    let _signature = parts.next()?;
    if parts.next().is_some() {
        return None;
    }

    let decoded = URL_SAFE_NO_PAD.decode(payload.trim_end_matches('=')).ok()?;
    let value: serde_json::Value = serde_json::from_slice(&decoded).ok()?;
    let exp = value.get("exp")?;
    let exp_duration = if let Some(secs) = exp.as_u64() {
        Duration::from_secs(secs)
    } else if let Some(secs) = exp.as_f64() {
        if !secs.is_finite() {
            return None;
        }
        if secs <= 0.0 {
            Duration::ZERO
        } else {
            Duration::try_from_secs_f64(secs).ok()?
        }
    } else if exp.as_i64().is_some_and(|secs| secs < 0) {
        Duration::ZERO
    } else {
        return None;
    };
    let exp_time = UNIX_EPOCH.checked_add(exp_duration)?;
    let remaining = exp_time
        .duration_since(SystemTime::now())
        .unwrap_or(Duration::ZERO);
    Instant::now().checked_add(remaining)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use wiremock::matchers::{body_string_contains, header, method, path};
    use wiremock::{Mock, MockServer, Request, ResponseTemplate};

    use super::*;

    fn test_options(token_url: String) -> OAuthOptions {
        OAuthOptions {
            token_url,
            client_id: Some("test-client".to_string()),
            client_secret: SecretString::from("test-secret-12345".to_string()),
            scope: None,
            audience: None,
            resource: None,
            headers: BTreeMap::new(),
        }
    }

    fn make_jwt(exp: u64) -> String {
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"none","typ":"JWT"}"#);
        let payload = URL_SAFE_NO_PAD.encode(format!(r#"{{"sub":"test","exp":{exp}}}"#));
        format!("{header}.{payload}.sig")
    }

    #[test]
    fn resolve_token_url_defaults_to_catalog_v1_oauth_tokens() {
        assert_eq!(
            resolve_oauth_token_url("https://catalog.example.com/api/catalog", None).unwrap(),
            "https://catalog.example.com/api/catalog/v1/oauth/tokens"
        );
        assert_eq!(
            resolve_oauth_token_url("https://catalog.example.com/api/catalog/", None).unwrap(),
            "https://catalog.example.com/api/catalog/v1/oauth/tokens"
        );
        assert_eq!(
            resolve_oauth_token_url("http://localhost:8181?unused=1", None).unwrap(),
            "http://localhost:8181/v1/oauth/tokens"
        );
    }

    #[test]
    fn resolve_token_url_supports_absolute_and_relative_uris() {
        assert_eq!(
            resolve_oauth_token_url(
                "https://catalog.example.com/api/catalog",
                Some("https://idp.example.com/oauth2/token"),
            )
            .unwrap(),
            "https://idp.example.com/oauth2/token"
        );
        assert_eq!(
            resolve_oauth_token_url(
                "https://catalog.example.com/api/catalog",
                Some("v1/oauth/tokens"),
            )
            .unwrap(),
            "https://catalog.example.com/api/catalog/v1/oauth/tokens"
        );
        assert_eq!(
            resolve_oauth_token_url(
                "https://catalog.example.com/api/catalog",
                Some("/oauth/token"),
            )
            .unwrap(),
            "https://catalog.example.com/oauth/token"
        );
    }

    #[test]
    fn resolve_token_url_rejects_empty_and_non_http_schemes() {
        assert!(matches!(
            resolve_oauth_token_url("https://catalog.example.com", Some("   ")),
            Err(CatalogError::InvalidArgument(_))
        ));
        assert!(matches!(
            resolve_oauth_token_url("https://catalog.example.com", Some("file:///etc/passwd")),
            Err(CatalogError::InvalidArgument(_))
        ));
    }

    #[test]
    fn debug_output_redacts_secrets_and_url_userinfo() {
        let options = OAuthOptions {
            token_url: "https://user:urlpass@idp.example.com/token?api_key=querysecret".to_string(),
            client_id: Some("my-client".to_string()),
            client_secret: SecretString::from("my-super-secret".to_string()),
            scope: Some("catalog".to_string()),
            audience: None,
            resource: None,
            headers: BTreeMap::from([(
                "X-Api-Key".to_string(),
                SecretString::from("header-secret-999".to_string()),
            )]),
        };
        let credentials = OAuthCatalogCredentials::try_new(options).unwrap();
        let output = format!("{credentials:?}");
        assert!(!output.contains("my-super-secret"), "{output}");
        assert!(!output.contains("header-secret-999"), "{output}");
        assert!(!output.contains("urlpass"), "{output}");
        assert!(!output.contains("querysecret"), "{output}");
        assert!(output.contains("my-client"), "{output}");
        assert!(output.contains("https://idp.example.com/token"), "{output}");
    }

    #[tokio::test]
    async fn fetches_caches_and_sends_optional_oauth_parameters() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/oauth2/token"))
            .and(header("accept", "application/json"))
            .and(header("user-agent", SAIL_USER_AGENT))
            .and(body_string_contains("grant_type=client_credentials"))
            .and(body_string_contains("client_id=test-client"))
            .and(body_string_contains("client_secret=test-secret-12345"))
            .and(body_string_contains("scope=PRINCIPAL_ROLE%3AALL"))
            .and(body_string_contains("audience=iceberg-api"))
            .and(body_string_contains("resource=urn%3Acatalog%3Aprod"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "tok-1",
                "token_type": "Bearer",
                "expires_in": 3600
            })))
            .expect(1)
            .mount(&server)
            .await;

        let mut options = test_options(format!("{}/oauth2/token", server.uri()));
        options.scope = Some("PRINCIPAL_ROLE:ALL".to_string());
        options.audience = Some("iceberg-api".to_string());
        options.resource = Some("urn:catalog:prod".to_string());

        let credentials = OAuthCatalogCredentials::try_new(options).unwrap();
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("tok-1".to_string())
        );
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("tok-1".to_string())
        );
        assert_eq!(credentials.scheme(), "Bearer");

        // Debug output must not reveal the cached access token.
        let debug = format!("{credentials:?}");
        assert!(!debug.contains("tok-1"), "{debug}");
    }

    #[tokio::test]
    async fn invalidate_evicts_only_matching_token() {
        let server = MockServer::start().await;
        let counter = Arc::new(AtomicUsize::new(0));
        let counter_clone = counter.clone();
        Mock::given(method("POST"))
            .and(path("/v1/oauth/tokens"))
            .respond_with(move |_req: &Request| {
                let n = counter_clone.fetch_add(1, Ordering::SeqCst) + 1;
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": format!("tok-{n}"),
                    "token_type": "bearer",
                    "expires_in": 3600
                }))
            })
            .expect(2)
            .mount(&server)
            .await;

        let credentials = OAuthCatalogCredentials::try_new(test_options(format!(
            "{}/v1/oauth/tokens",
            server.uri()
        )))
        .unwrap();

        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("tok-1".to_string())
        );
        // Mismatched token does not evict cache.
        credentials.invalidate("stale-other-token").await;
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("tok-1".to_string())
        );

        // Matching token evicts cache and forces refresh.
        credentials.invalidate("tok-1").await;
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("tok-2".to_string())
        );
    }

    #[tokio::test]
    async fn only_transient_refresh_errors_allow_fallback() {
        let server = MockServer::start().await;
        for status in [408, 429, 503, 400, 401, 403, 200] {
            let endpoint = format!("/token/{status}");
            Mock::given(method("POST"))
                .and(path(endpoint.clone()))
                .respond_with(
                    ResponseTemplate::new(status).set_body_json(serde_json::json!({
                        "error": "token request failed"
                    })),
                )
                .expect(1)
                .mount(&server)
                .await;

            let credentials = OAuthCatalogCredentials::try_new(test_options(format!(
                "{}{endpoint}",
                server.uri()
            )))
            .unwrap();
            let now = Instant::now();
            *credentials.cache.cache.lock().await = Some(CachedToken {
                token: "cached".to_string(),
                refresh_at: Some(now),
                expires_at: Some(now + Duration::from_secs(60)),
            });

            let result = credentials.retrieve().await;
            if matches!(status, 408 | 429 | 503) {
                assert_eq!(result.unwrap().as_deref(), Some("cached"));
                assert_eq!(
                    credentials.retrieve().await.unwrap().as_deref(),
                    Some("cached")
                );
            } else {
                // Authentication failures and malformed successes must surface.
                assert!(result.is_err(), "unexpected fallback for status {status}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_backoff_ends_at_expiry_or_invalidation() {
        let cache = TokenCache::default();
        let issue = || async {
            Ok((
                "cached".to_string(),
                Some(Instant::now() + Duration::from_secs(12)),
            ))
        };
        let unavailable = || async {
            Err(TokenFetchError::Transient(CatalogError::RateLimited(
                "busy".to_string(),
            )))
        };

        cache.get_or_insert_with(issue).await.unwrap();
        tokio::time::advance(Duration::from_secs(9)).await;
        assert_eq!(
            cache.get_or_insert_with(unavailable).await.unwrap(),
            "cached"
        );
        tokio::time::advance(Duration::from_secs(3)).await;
        assert!(cache.get_or_insert_with(unavailable).await.is_err());

        cache.get_or_insert_with(issue).await.unwrap();
        tokio::time::advance(Duration::from_secs(9)).await;
        assert_eq!(
            cache.get_or_insert_with(unavailable).await.unwrap(),
            "cached"
        );
        assert!(cache.invalidate_if_eq("cached").await);
        assert!(cache.get_or_insert_with(unavailable).await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn refresh_retries_after_backoff_and_checks_expiry_after_waiting() {
        let cache = TokenCache::default();
        cache
            .get_or_insert_with(|| async {
                Ok((
                    "cached".to_string(),
                    Some(Instant::now() + Duration::from_secs(120)),
                ))
            })
            .await
            .unwrap();
        tokio::time::advance(Duration::from_secs(90)).await;
        let unavailable = || async {
            Err(TokenFetchError::Transient(CatalogError::External(
                "timeout".to_string(),
            )))
        };
        assert_eq!(
            cache.get_or_insert_with(unavailable).await.unwrap(),
            "cached"
        );
        tokio::time::advance(REFRESH_RETRY_DELAY).await;
        let result = cache
            .get_or_insert_with(|| async {
                tokio::time::advance(Duration::from_secs(30)).await;
                unavailable().await
            })
            .await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn zero_expires_in_does_not_cache_stale_token() {
        let server = MockServer::start().await;
        let counter = Arc::new(AtomicUsize::new(0));
        let counter_clone = counter.clone();
        Mock::given(method("POST"))
            .and(path("/v1/oauth/tokens"))
            .respond_with(move |_req: &Request| {
                let n = counter_clone.fetch_add(1, Ordering::SeqCst) + 1;
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": format!("ephemeral-{n}"),
                    "token_type": "bearer",
                    "expires_in": 0
                }))
            })
            .expect(2)
            .mount(&server)
            .await;

        let credentials = OAuthCatalogCredentials::try_new(test_options(format!(
            "{}/v1/oauth/tokens",
            server.uri()
        )))
        .unwrap();
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("ephemeral-1".to_string())
        );
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("ephemeral-2".to_string())
        );
    }

    #[tokio::test]
    async fn jwt_exp_claim_is_used_when_expires_in_is_absent() {
        let server = MockServer::start().await;
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let future_jwt = make_jwt(now_secs + 3600);
        let expected_jwt = future_jwt.clone();
        Mock::given(method("POST"))
            .and(path("/v1/oauth/tokens"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": future_jwt,
                "token_type": "Bearer"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let credentials = OAuthCatalogCredentials::try_new(test_options(format!(
            "{}/v1/oauth/tokens",
            server.uri()
        )))
        .unwrap();
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some(expected_jwt.clone())
        );
        assert_eq!(credentials.retrieve().await.unwrap(), Some(expected_jwt));

        // An already-expired JWT must not be served from cache on the next retrieve,
        // confirming that `jwt_expiry` parses the `exp` claim instead of returning `None`.
        let expired_counter = Arc::new(AtomicUsize::new(0));
        let expired_counter_clone = expired_counter.clone();
        Mock::given(method("POST"))
            .and(path("/v1/oauth/expired-jwt"))
            .respond_with(move |_req: &Request| {
                let n = expired_counter_clone.fetch_add(1, Ordering::SeqCst) + 1;
                let expired_jwt = make_jwt(now_secs.saturating_sub(10 + n as u64));
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": expired_jwt,
                    "token_type": "Bearer"
                }))
            })
            .expect(2)
            .mount(&server)
            .await;

        let expired_credentials = OAuthCatalogCredentials::try_new(test_options(format!(
            "{}/v1/oauth/expired-jwt",
            server.uri()
        )))
        .unwrap();
        let first = expired_credentials.retrieve().await.unwrap().unwrap();
        let second = expired_credentials.retrieve().await.unwrap().unwrap();
        assert_ne!(first, second);
    }

    #[tokio::test]
    async fn does_not_follow_redirects_and_scrubs_error_secrets() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/redirect-token"))
            .respond_with(
                ResponseTemplate::new(307)
                    .insert_header("location", format!("{}/sink", server.uri())),
            )
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/sink"))
            .respond_with(ResponseTemplate::new(200))
            .expect(0)
            .mount(&server)
            .await;

        let credentials = OAuthCatalogCredentials::try_new(test_options(format!(
            "{}/redirect-token",
            server.uri()
        )))
        .unwrap();
        let err = credentials.retrieve().await.unwrap_err();
        assert!(
            matches!(err, CatalogError::External(_)),
            "unexpected error: {err:?}"
        );

        Mock::given(method("POST"))
            .and(path("/bad-client"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "invalid_client",
                "error_description": "rejected secret test-secret-12345"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let credentials =
            OAuthCatalogCredentials::try_new(test_options(format!("{}/bad-client", server.uri())))
                .unwrap();
        let err = credentials.retrieve().await.unwrap_err();
        assert!(
            matches!(&err, CatalogError::InvalidArgument(msg) if msg.contains("invalid_client") && !msg.contains("test-secret-12345")),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn rejects_unsupported_token_type_and_empty_access_token() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/mac-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "tok-mac",
                "token_type": "mac",
                "expires_in": 3600
            })))
            .expect(1)
            .mount(&server)
            .await;
        Mock::given(method("POST"))
            .and(path("/empty-token"))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "access_token": "   ",
                "token_type": "bearer",
                "expires_in": 3600
            })))
            .expect(1)
            .mount(&server)
            .await;

        let mac_creds =
            OAuthCatalogCredentials::try_new(test_options(format!("{}/mac-token", server.uri())))
                .unwrap();
        assert!(matches!(
            mac_creds.retrieve().await,
            Err(CatalogError::External(_))
        ));

        let empty_creds =
            OAuthCatalogCredentials::try_new(test_options(format!("{}/empty-token", server.uri())))
                .unwrap();
        assert!(matches!(
            empty_creds.retrieve().await,
            Err(CatalogError::External(_))
        ));
    }

    #[tokio::test]
    async fn secret_only_oauth_omits_client_id_and_preserves_colons() {
        let server = MockServer::start().await;
        let saw_client_id = Arc::new(AtomicUsize::new(0));
        let saw_client_id_clone = saw_client_id.clone();
        Mock::given(method("POST"))
            .and(path("/polaris/api/catalog/v1/oauth/tokens"))
            .and(header("accept", "application/json"))
            .and(body_string_contains("grant_type=client_credentials"))
            .and(body_string_contains(
                "client_secret=ver%3A1-hint%3Aabc%3Apat-secret",
            ))
            .and(body_string_contains("scope=session%3Arole%3ADATA_ENGINEER"))
            .respond_with(move |req: &Request| {
                let body = std::str::from_utf8(&req.body).unwrap_or("");
                if body.contains("client_id=") {
                    saw_client_id_clone.fetch_add(1, Ordering::SeqCst);
                }
                assert!(req.headers.contains_key("content-length"));
                assert!(!req.headers.contains_key("transfer-encoding"));
                ResponseTemplate::new(200).set_body_json(serde_json::json!({
                    "access_token": "horizon-tok-1",
                    "token_type": "Bearer",
                    "expires_in": 3600
                }))
            })
            .expect(1)
            .mount(&server)
            .await;

        let options = OAuthOptions {
            token_url: resolve_oauth_token_url(
                &format!("{}/polaris/api/catalog", server.uri()),
                None,
            )
            .unwrap(),
            client_id: None,
            client_secret: SecretString::from("ver:1-hint:abc:pat-secret".to_string()),
            scope: Some("session:role:DATA_ENGINEER".to_string()),
            audience: None,
            resource: None,
            headers: BTreeMap::new(),
        };
        let credentials = OAuthCatalogCredentials::try_new(options).unwrap();
        let debug = format!("{credentials:?}");
        assert!(!debug.contains("pat-secret"), "{debug}");
        assert_eq!(
            credentials.retrieve().await.unwrap(),
            Some("horizon-tok-1".to_string())
        );
        assert_eq!(saw_client_id.load(Ordering::SeqCst), 0);

        let blank_id = OAuthCatalogCredentials::try_new(OAuthOptions {
            token_url: format!("{}/polaris/api/catalog/v1/oauth/tokens", server.uri()),
            client_id: Some("   ".to_string()),
            client_secret: SecretString::from("pat-secret".to_string()),
            scope: None,
            audience: None,
            resource: None,
            headers: BTreeMap::new(),
        });
        assert!(matches!(blank_id, Err(CatalogError::InvalidArgument(_))));
    }

    #[tokio::test]
    async fn redacts_basic_auth_from_token_url_userinfo_in_errors() {
        let server = MockServer::start().await;
        let basic_payload = base64::engine::general_purpose::STANDARD.encode("user:urlpass");
        let basic_payload_clone = basic_payload.clone();
        Mock::given(method("POST"))
            .and(path("/userinfo-error"))
            .respond_with(move |_req: &Request| {
                ResponseTemplate::new(401).set_body_json(serde_json::json!({
                    "error": "invalid_client",
                    "error_description": format!(
                        "Rejected Basic {basic_payload_clone} ({basic_payload_clone})"
                    )
                }))
            })
            .expect(1)
            .mount(&server)
            .await;

        let mut url = Url::parse(&format!("{}/userinfo-error", server.uri())).unwrap();
        url.set_username("user").unwrap();
        url.set_password(Some("urlpass")).unwrap();
        let credentials = OAuthCatalogCredentials::try_new(test_options(url.into())).unwrap();
        let err = credentials.retrieve().await.unwrap_err();
        assert!(
            matches!(
                &err,
                CatalogError::Unauthorized(msg)
                    if msg.contains("invalid_client")
                        && msg.contains(REDACTED)
                        && !msg.contains(&basic_payload)
                        && !msg.contains("urlpass")
            ),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn redacts_custom_headers_in_token_errors() {
        let server = MockServer::start().await;
        for (name, value, echoed) in [
            ("X-Api-Key", "Q9x", "Q9x"),
            ("X-Auth", "private-header-value", "private-header-value"),
            ("Cookie", "other=longer; session=Q9x", "Q9x"),
            ("X-Auth", "Basic dXNlcjpROXg=", "Q9x"),
            ("X-Auth", "Digest nonce=Q9x", "Q9x"),
        ] {
            Mock::given(method("POST"))
                .and(wiremock::matchers::header(name, value))
                .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                    "error": "invalid_client",
                    "error_description": format!("Rejected {echoed}")
                })))
                .expect(1)
                .mount(&server)
                .await;
            let mut options = test_options(server.uri());
            options
                .headers
                .insert(name.into(), SecretString::from(value.to_string()));
            let credentials = OAuthCatalogCredentials::try_new(options).unwrap();
            let err = credentials.retrieve().await.unwrap_err();
            assert!(matches!(err, CatalogError::InvalidArgument(_)));
            let msg = err.to_string();
            assert!(!msg.contains(echoed));
            assert!(msg.contains("400"));
            assert_eq!(msg.contains("Rejected"), echoed == "private-header-value");
        }
    }

    #[tokio::test]
    async fn omits_error_details_for_unscrubbable_short_secret_variants() {
        let server = MockServer::start().await;

        // Padded and percent-encoded short secrets whose raw form is >= 4 bytes.
        for (endpoint, raw_secret, echoed) in [
            ("/padded-short", " Q9x ", "Q9x"),
            ("/encoded-short", "%51%39%78", "Q9x"),
            ("/encoded-padded-short", "%20Q9x%20", "Q9x"),
        ] {
            let echoed_owned = echoed.to_string();
            Mock::given(method("POST"))
                .and(path(endpoint))
                .respond_with(move |_req: &Request| {
                    ResponseTemplate::new(400).set_body_json(serde_json::json!({
                        "error": format!("invalid_{echoed_owned}"),
                        "error_description": format!("Rejected {echoed_owned}")
                    }))
                })
                .expect(1)
                .mount(&server)
                .await;

            let mut options = test_options(format!("{}{endpoint}", server.uri()));
            options.client_secret = SecretString::from(raw_secret.to_string());
            let credentials = OAuthCatalogCredentials::try_new(options).unwrap();
            let err = credentials.retrieve().await.unwrap_err();
            assert!(
                matches!(
                    &err,
                    CatalogError::InvalidArgument(msg)
                        if msg == "OAuth token request failed with status 400 Bad Request"
                            && !msg.contains(echoed)
                ),
                "unexpected error for {endpoint}: {err:?}"
            );
        }

        // Short password in token URL userinfo.
        Mock::given(method("POST"))
            .and(path("/short-url-pass"))
            .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
                "error": "invalid_client",
                "error_description": "Rejected pw"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let mut short_pass_url = Url::parse(&format!("{}/short-url-pass", server.uri())).unwrap();
        short_pass_url.set_username("user").unwrap();
        short_pass_url.set_password(Some("pw")).unwrap();
        let credentials =
            OAuthCatalogCredentials::try_new(test_options(short_pass_url.into())).unwrap();
        let err = credentials.retrieve().await.unwrap_err();
        assert!(
            matches!(
                &err,
                CatalogError::Unauthorized(msg)
                    if msg == "OAuth token request failed with status 401 Unauthorized"
                        && !msg.contains("pw")
            ),
            "unexpected error: {err:?}"
        );

        // Short sensitive query parameters (raw and form-decoded/trimmed) vs benign short query parameter.
        for (endpoint, query) in [
            ("/short-query-secret", "api_key=Q9x"),
            ("/short-query-plus-padded", "api_key=+Q9x+"),
            ("/short-query-pct-padded", "api_key=%20Q9x%20"),
        ] {
            Mock::given(method("POST"))
                .and(path(endpoint))
                .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                    "error": "invalid_request",
                    "error_description": "Bad key Q9x"
                })))
                .expect(1)
                .mount(&server)
                .await;
            let credentials = OAuthCatalogCredentials::try_new(test_options(format!(
                "{}{endpoint}?{query}",
                server.uri()
            )))
            .unwrap();
            let err = credentials.retrieve().await.unwrap_err();
            assert!(
                matches!(
                    &err,
                    CatalogError::InvalidArgument(msg)
                        if msg == "OAuth token request failed with status 400 Bad Request"
                            && !msg.contains("Q9x")
                ),
                "unexpected error for {endpoint}: {err:?}"
            );
        }

        // Longer secrets whose percent-decoded or form-decoded trimmed form is >= 4 bytes are scrubbed.
        Mock::given(method("POST"))
            .and(path("/encoded-padded-long"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "invalid_client",
                "error_description": "Rejected secret123 and querykey9"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let mut options = test_options(format!(
            "{}/encoded-padded-long?api_key=+querykey9+",
            server.uri()
        ));
        options.client_secret = SecretString::from("%20secret123%20".to_string());
        let credentials = OAuthCatalogCredentials::try_new(options).unwrap();
        let err = credentials.retrieve().await.unwrap_err();
        assert!(
            matches!(
                &err,
                CatalogError::InvalidArgument(msg)
                    if msg.contains("invalid_client")
                        && msg.contains(REDACTED)
                        && !msg.contains("secret123")
                        && !msg.contains("querykey9")
            ),
            "unexpected error: {err:?}"
        );

        Mock::given(method("POST"))
            .and(path("/benign-short-query"))
            .respond_with(ResponseTemplate::new(400).set_body_json(serde_json::json!({
                "error": "invalid_scope",
                "error_description": "Unknown scope"
            })))
            .expect(1)
            .mount(&server)
            .await;
        let credentials = OAuthCatalogCredentials::try_new(test_options(format!(
            "{}/benign-short-query?v=1",
            server.uri()
        )))
        .unwrap();
        let err = credentials.retrieve().await.unwrap_err();
        assert!(
            matches!(
                &err,
                CatalogError::InvalidArgument(msg)
                    if msg.contains("invalid_scope: Unknown scope")
            ),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn request_timeout_maps_to_external_error() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/timeout"))
            .respond_with(ResponseTemplate::new(408).set_body_json(serde_json::json!({
                "error": "temporarily_unavailable"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let credentials =
            OAuthCatalogCredentials::try_new(test_options(format!("{}/timeout", server.uri())))
                .unwrap();
        let err = credentials.retrieve().await.unwrap_err();
        assert!(
            matches!(&err, CatalogError::External(msg) if msg.contains("408")),
            "unexpected error: {err:?}"
        );
    }

    #[test]
    fn jwt_expiry_supports_numeric_date_floats() {
        let header = URL_SAFE_NO_PAD.encode(r#"{"alg":"none","typ":"JWT"}"#);
        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let future_payload =
            URL_SAFE_NO_PAD.encode(format!(r#"{{"sub":"test","exp":{}.5}}"#, now_secs + 600));
        let future_jwt = format!("{header}.{future_payload}.sig");
        let expiry = jwt_expiry(&future_jwt).unwrap();
        assert!(expiry > Instant::now());

        let past_payload =
            URL_SAFE_NO_PAD.encode(format!(r#"{{"sub":"test","exp":{}.5}}"#, now_secs - 60));
        let past_jwt = format!("{header}.{past_payload}.sig");
        let past_expiry = jwt_expiry(&past_jwt).unwrap();
        assert!(past_expiry <= Instant::now());
    }

    #[tokio::test]
    async fn sends_custom_headers_and_redacts_sensitive_header_values_in_errors() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/oauth/tokens"))
            .and(header("polaris-realm", "REALM_B"))
            .and(header("x-api-key", "secret-key-9999"))
            .respond_with(ResponseTemplate::new(401).set_body_json(serde_json::json!({
                "error": "invalid_client",
                "error_description": "rejected key secret-key-9999"
            })))
            .expect(1)
            .mount(&server)
            .await;

        let mut options = test_options(format!("{}/v1/oauth/tokens", server.uri()));
        options.headers = BTreeMap::from([
            (
                "Polaris-Realm".to_string(),
                SecretString::from("REALM_B".to_string()),
            ),
            (
                "X-Api-Key".to_string(),
                SecretString::from("secret-key-9999".to_string()),
            ),
        ]);
        let credentials = OAuthCatalogCredentials::try_new(options).unwrap();
        let err = credentials.retrieve().await.unwrap_err();
        assert!(
            matches!(
                &err,
                CatalogError::Unauthorized(msg)
                    if msg.contains(REDACTED) && !msg.contains("secret-key-9999")
            ),
            "unexpected error: {err:?}"
        );

        assert!(same_http_origin(
            "https://polaris.example.com/api/catalog",
            "https://polaris.example.com:443/api/catalog/v1/oauth/tokens"
        ));
        assert!(!same_http_origin(
            "https://polaris.example.com/api/catalog",
            "https://auth.example.com/oauth2/token"
        ));
    }
}
