// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::fmt::Formatter;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use aws_config::identity::IdentityCache;
use aws_config::{BehaviorVersion, SdkConfig};
use aws_credential_types::Credentials;
use aws_credential_types::provider::SharedCredentialsProvider;
use aws_smithy_async::rt::sleep::TokioSleep;
use aws_smithy_async::time::SystemTimeSource;
use aws_smithy_runtime_api::client::identity::{
    ResolveCachedIdentity, SharedIdentityCache, SharedIdentityResolver,
};
use aws_smithy_runtime_api::client::runtime_components::{
    RuntimeComponents, RuntimeComponentsBuilder,
};
use aws_smithy_types::config_bag::ConfigBag;
use datafusion_common::plan_datafusion_err;
use log::{debug, warn};
use object_store::aws::{
    AmazonS3, AmazonS3Builder, AmazonS3ConfigKey, AwsCredential, AwsCredentialProvider,
};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpRequestBody,
    HttpResponse, ReqwestConnector,
};
use object_store::{BackoffConfig, ClientOptions, CredentialProvider, RetryConfig};
use rand::RngExt;
use reqwest::{Method, StatusCode};
use sail_common_datafusion::catalog::S3Endpoint;
use tokio::sync::OnceCell;
use url::Url;

static DEFAULT_AWS_CONFIG: OnceCell<SdkConfig> = OnceCell::const_new();

#[derive(Debug)]
struct IdentityDataError;

impl std::fmt::Display for IdentityDataError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "IdentityDataError")
    }
}

impl std::error::Error for IdentityDataError {}

/// The failure to load the S3 credentials of the environment for a storage that a
/// catalog named without issuing credentials for it.
///
/// The message has the cause and is the innermost error, since the error that a client
/// gets for a failed statement can be the innermost error only.
#[derive(Debug)]
struct EndpointWithoutCredentialsError {
    endpoint: String,
    cause: String,
}

impl std::fmt::Display for EndpointWithoutCredentialsError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the catalog issued only the S3 endpoint {} for the table and no credentials, \
             so the table is accessed with the S3 credentials of Sail, which could not be \
             loaded ({}). Provide S3 credentials to Sail, for example with the environment \
             variables AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.",
            self.endpoint, self.cause
        )
    }
}

impl std::error::Error for EndpointWithoutCredentialsError {}

/// Provide AWS credentials for S3.
/// Cached credentials are used when available.
///
/// See also: <https://github.com/awslabs/aws-sdk-rust/discussions/923>
#[derive(Debug)]
pub(crate) struct S3CredentialProvider {
    identity_cache: SharedIdentityCache,
    identity_resolver: SharedIdentityResolver,
    runtime_components: RuntimeComponents,
    config_bag: ConfigBag,
    /// The S3-compatible storage that a catalog named without issuing credentials for
    /// it, if the credentials of the environment are used for such a storage.
    endpoint_without_credentials: Option<String>,
}

impl S3CredentialProvider {
    pub fn try_new(
        provider: SharedCredentialsProvider,
        cache: SharedIdentityCache,
    ) -> object_store::Result<Self> {
        let runtime_components = RuntimeComponentsBuilder::for_tests()
            .with_time_source(Some(SystemTimeSource::new()))
            .with_sleep_impl(Some(TokioSleep::new()))
            .build()
            .map_err(|e| object_store::Error::Generic {
                store: "S3",
                source: Box::new(e),
            })?;
        Ok(Self {
            identity_cache: cache,
            identity_resolver: SharedIdentityResolver::new(provider),
            runtime_components,
            config_bag: ConfigBag::base(),
            endpoint_without_credentials: None,
        })
    }

    fn with_endpoint_without_credentials(mut self, endpoint: Option<&S3Endpoint>) -> Self {
        self.endpoint_without_credentials = endpoint
            .filter(|endpoint| !endpoint.url.is_empty())
            .map(|endpoint| sanitize_endpoint_for_display(&endpoint.url));
        self
    }
}

#[async_trait]
impl CredentialProvider for S3CredentialProvider {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<Self::Credential>> {
        let identity = self
            .identity_cache
            .resolve_cached_identity(
                self.identity_resolver.clone(),
                &self.runtime_components,
                &self.config_bag,
            )
            .await
            .map_err(|e| object_store::Error::Generic {
                store: "S3",
                source: match &self.endpoint_without_credentials {
                    Some(endpoint) => Box::new(EndpointWithoutCredentialsError {
                        endpoint: endpoint.clone(),
                        cause: e.to_string(),
                    }),
                    None => e,
                },
            })?;
        let Some(creds) = identity.data::<Credentials>() else {
            return Err(object_store::Error::Generic {
                store: "S3",
                source: Box::new(IdentityDataError),
            });
        };
        Ok(Arc::new(AwsCredential {
            key_id: creds.access_key_id().to_string(),
            secret_key: creds.secret_access_key().to_string(),
            token: creds.session_token().map(|t| t.to_string()),
        }))
    }
}

#[derive(Debug, thiserror::Error)]
enum BucketRegionError {
    #[error("Bucket '{bucket}' not found")]
    BucketNotFound { bucket: String },

    #[error(
        "Failed to resolve region for bucket '{bucket}' from {endpoint} after {retries} {}: {source}",
        if *retries == 1 { "retry" } else { "retries" }
    )]
    ResolveRegion {
        bucket: String,
        endpoint: String,
        retries: usize,
        source: HttpError,
    },

    #[error(
        "Failed to resolve region for bucket '{bucket}' from {endpoint} after {retries} {}: server returned status {status}",
        if *retries == 1 { "retry" } else { "retries" }
    )]
    HttpStatus {
        bucket: String,
        endpoint: String,
        status: StatusCode,
        retries: usize,
    },

    #[error("Failed to parse the region for bucket '{bucket}' from {endpoint} (status {status})")]
    RegionParse {
        bucket: String,
        endpoint: String,
        status: StatusCode,
    },

    #[error("Invalid bucket region endpoint '{endpoint}': {source}")]
    InvalidEndpoint {
        endpoint: String,
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl BucketRegionError {
    fn is_retryable(&self) -> bool {
        match self {
            Self::HttpStatus { .. } => true,
            Self::ResolveRegion { source, .. } => matches!(
                source.kind(),
                HttpErrorKind::Connect
                    | HttpErrorKind::Request
                    | HttpErrorKind::Timeout
                    | HttpErrorKind::Interrupted
            ),
            Self::BucketNotFound { .. }
            | Self::RegionParse { .. }
            | Self::InvalidEndpoint { .. } => false,
        }
    }
}

impl From<BucketRegionError> for object_store::Error {
    fn from(source: BucketRegionError) -> Self {
        Self::Generic {
            store: "S3",
            source: Box::new(source),
        }
    }
}

/// Exponential backoff with decorrelated jitter matching `object_store`.
struct Backoff {
    init_backoff: f64,
    next_backoff_secs: f64,
    max_backoff_secs: f64,
    base: f64,
}

impl Backoff {
    fn new(config: &BackoffConfig) -> Self {
        let init_backoff = config.init_backoff.as_secs_f64();
        let max_backoff_secs = config.max_backoff.as_secs_f64();
        Self {
            init_backoff,
            next_backoff_secs: init_backoff.min(max_backoff_secs),
            max_backoff_secs,
            base: config.base,
        }
    }

    fn next(&mut self) -> Duration {
        let upper = self.next_backoff_secs * self.base;
        let rand_backoff = if upper > self.init_backoff {
            rand::rng().random_range(self.init_backoff..upper)
        } else {
            self.init_backoff
        };
        let next_backoff = self.max_backoff_secs.min(rand_backoff);
        Duration::from_secs_f64(std::mem::replace(&mut self.next_backoff_secs, next_backoff))
    }
}

pub async fn get_s3_object_store(url: &Url) -> object_store::Result<AmazonS3> {
    get_s3_object_store_with_credentials(url, None, None, None).await
}

/// The regions of buckets that are discovered already.
#[derive(Debug, Default)]
pub(crate) struct BucketRegions(Mutex<HashMap<String, String>>);

impl BucketRegions {
    fn get(&self, bucket: &str) -> Option<String> {
        let regions = self.0.lock().unwrap_or_else(|e| e.into_inner());
        regions.get(bucket).cloned()
    }

    fn set(&self, bucket: &str, region: &str) {
        let mut regions = self.0.lock().unwrap_or_else(|e| e.into_inner());
        regions.insert(bucket.to_string(), region.to_string());
    }
}

/// Discovers the region of the bucket, unless it is among the given regions.
async fn discover_bucket_region(
    url: &Url,
    bucket: &str,
    configured_region: Option<&str>,
    virtual_hosted_style: bool,
    regions: Option<&BucketRegions>,
) -> object_store::Result<String> {
    if let Some(region) = regions.and_then(|x| x.get(bucket)) {
        debug!("S3 object store bucket: {bucket} using cached region: {region}");
        return Ok(region);
    }
    let client = ReqwestConnector::default().connect(&client_options_from_env())?;
    let region = resolve_bucket_region_with_fallback(
        &client,
        url,
        bucket,
        configured_region,
        virtual_hosted_style,
        &bucket_region_retry_config(),
    )
    .await?;
    if let Some(regions) = regions {
        regions.set(bucket, &region);
    }
    Ok(region)
}

fn apply_vended_s3_credentials(
    builder: AmazonS3Builder,
    credentials: AwsCredentialProvider,
) -> AmazonS3Builder {
    builder
        .with_credentials(credentials)
        .with_skip_signature(false)
}

/// Creates the S3 object store that uses the given credentials if any,
/// or the credentials of the environment otherwise.
/// The region of the bucket is not discovered if it is among the given regions.
/// The requests go to the given S3-compatible storage if any, instead of AWS S3
/// or the storage that the environment configures.
pub(crate) async fn get_s3_object_store_with_credentials(
    url: &Url,
    credentials: Option<AwsCredentialProvider>,
    regions: Option<&BucketRegions>,
    endpoint: Option<&S3Endpoint>,
) -> object_store::Result<AmazonS3> {
    debug!("Creating S3 object store for url: {url}");
    let mut builder = AmazonS3Builder::from_env();
    let has_env_endpoint = has_custom_endpoint(&builder);
    let config = DEFAULT_AWS_CONFIG
        .get_or_init(|| aws_config::defaults(BehaviorVersion::latest()).load())
        .await;

    if let Some(credentials) = credentials {
        builder = apply_vended_s3_credentials(builder, credentials);
    } else if let Some(provider) = config.credentials_provider() {
        let cache = config
            .identity_cache()
            .unwrap_or_else(|| IdentityCache::lazy().build());
        // A storage endpoint without credentials is what a catalog issues when it only
        // names the storage of a table.
        let credentials = S3CredentialProvider::try_new(provider, cache)?
            .with_endpoint_without_credentials(endpoint);
        builder = builder.with_credentials(Arc::new(credentials));
    }

    let mut builder = parse_s3_url(builder, url)?;
    if let Some(endpoint) = endpoint
        && !endpoint.url.is_empty()
    {
        return with_s3_endpoint(builder, endpoint)?.build();
    }
    if let Some(path_style) = endpoint.and_then(|e| e.path_style_access) {
        builder = apply_env_endpoint_addressing(builder, !path_style);
    }
    let bucket = builder
        .get_config_value(&AmazonS3ConfigKey::Bucket)
        .ok_or_else(|| object_store::Error::Generic {
            store: "S3",
            source: Box::new(plan_datafusion_err!(
                "S3 bucket name must be specified in url: {url}"
            )),
        })?;
    // Honor a region hint from vended credentials even when no custom endpoint URL is set.
    if let Some(region) = endpoint
        .and_then(|e| e.region.as_deref())
        .filter(|r| !r.is_empty())
    {
        debug!("S3 object store bucket: {bucket} using explicit credential region: {region}");
        builder = builder.with_region(region);
        return builder.build();
    }
    let region = builder
        .get_config_value(&AmazonS3ConfigKey::Region)
        .filter(|r| !r.is_empty());
    let configured_region = region.clone().or_else(|| {
        config
            .region()
            .map(|r| r.to_string())
            .filter(|r| !r.is_empty())
    });
    let virtual_hosted_style = builder
        .get_config_value(&AmazonS3ConfigKey::VirtualHostedStyleRequest)
        .as_deref()
        == Some("true");
    debug!(
        "S3 object store bucket: {bucket} region from builder: {region:?} configured region: {configured_region:?}"
    );

    let should_discover = should_resolve_bucket_region(&builder, url)?
        || (configured_region.is_none() && !has_env_endpoint && url.scheme() != "oss");
    let resolved_region = if should_discover {
        Some(
            discover_bucket_region(
                url,
                bucket.as_str(),
                configured_region.as_deref(),
                virtual_hosted_style,
                regions,
            )
            .await?,
        )
    } else if region.is_none() {
        configured_region.inspect(|r| {
            debug!("S3 object store bucket: {bucket} using configured region: {r}");
        })
    } else {
        None
    };

    if let Some(region) = resolved_region {
        builder = builder.with_region(region);
    }

    builder.build()
}

/// Validates an S3-compatible endpoint URL, requiring `http` or `https` with a host
/// and rejecting embedded userinfo, query parameters, and fragments.
pub(crate) fn validate_s3_endpoint_url(raw: &str) -> object_store::Result<Url> {
    S3Endpoint::validate_url(raw).map_err(|reason| object_store::Error::Generic {
        store: "S3",
        source: Box::new(plan_datafusion_err!("{reason}")),
    })
}

/// Rewrites a custom S3 endpoint URL for virtual-hosted-style addressing when
/// `virtual_hosted` is `true`, because `object_store`'s `AmazonS3Builder` uses custom
/// endpoints verbatim when `virtual_hosted_style_request` is enabled without prepending
/// `{bucket}.`.
///
/// Returns `(effective_endpoint_url, effective_virtual_hosted)`. IP literal endpoints
/// cannot use virtual-hosted buckets and fall back to path-style addressing.
fn resolve_custom_endpoint_addressing(
    parsed: &Url,
    raw: &str,
    bucket: Option<&str>,
    virtual_hosted: bool,
) -> (String, bool) {
    if !virtual_hosted {
        return (raw.to_string(), false);
    }
    let Some(bucket) = bucket.filter(|b| !b.is_empty()) else {
        return (raw.to_string(), false);
    };
    match parsed.host() {
        Some(url::Host::Domain(domain)) => {
            let mut rewritten = parsed.clone();
            let prefix = format!("{bucket}.");
            let already_prefixed = domain
                .get(..prefix.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(&prefix));
            if !already_prefixed {
                let new_host = format!("{bucket}.{domain}");
                if rewritten.set_host(Some(&new_host)).is_err() {
                    return (raw.to_string(), false);
                }
            }
            let effective = rewritten.as_str().trim_end_matches('/').to_string();
            (effective, true)
        }
        Some(url::Host::Ipv4(_) | url::Host::Ipv6(_)) | None => (raw.to_string(), false),
    }
}

fn apply_env_endpoint_addressing(
    builder: AmazonS3Builder,
    virtual_hosted: bool,
) -> AmazonS3Builder {
    if !virtual_hosted {
        return builder.with_virtual_hosted_style_request(false);
    }
    let bucket = builder.get_config_value(&AmazonS3ConfigKey::Bucket);
    let env_endpoint = builder
        .get_config_value(&AmazonS3ConfigKey::S3Endpoint)
        .filter(|e| !e.is_empty())
        .or_else(|| {
            builder
                .get_config_value(&AmazonS3ConfigKey::Endpoint)
                .filter(|e| !e.is_empty())
        });
    if let Some(env_ep) = env_endpoint
        && let Ok(parsed) = S3Endpoint::validate_url(&env_ep)
    {
        let (effective_url, effective_vh) =
            resolve_custom_endpoint_addressing(&parsed, &env_ep, bucket.as_deref(), true);
        return builder
            .with_endpoint(effective_url.as_str())
            .with_config(AmazonS3ConfigKey::S3Endpoint, effective_url.as_str())
            .with_virtual_hosted_style_request(effective_vh);
    }
    builder.with_virtual_hosted_style_request(true)
}

fn sanitize_endpoint_for_display(raw: &str) -> String {
    match Url::parse(raw) {
        Ok(mut url) => {
            if url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
            {
                return raw.to_string();
            }
            let _ = url.set_username("");
            let _ = url.set_password(None);
            url.set_query(None);
            url.set_fragment(None);
            url.to_string().trim_end_matches('/').to_string()
        }
        Err(_) => "<invalid endpoint>".to_string(),
    }
}

/// Sends the requests to the S3-compatible storage, honoring `path_style_access`
/// (defaulting to path-style addressing when `None`).
/// The region of the bucket is not discovered, since the bucket is not in AWS S3.
fn with_s3_endpoint(
    builder: AmazonS3Builder,
    endpoint: &S3Endpoint,
) -> object_store::Result<AmazonS3Builder> {
    let parsed = validate_s3_endpoint_url(&endpoint.url)?;
    // The region of the environment is not for this storage.
    let region = endpoint
        .region
        .as_deref()
        .filter(|r| !r.is_empty())
        .unwrap_or("us-east-1");
    let virtual_hosted = !endpoint.path_style_access.unwrap_or(true);
    let bucket = builder.get_config_value(&AmazonS3ConfigKey::Bucket);
    let (effective_url, effective_virtual_hosted) = resolve_custom_endpoint_addressing(
        &parsed,
        &endpoint.url,
        bucket.as_deref(),
        virtual_hosted,
    );
    // Override both `Endpoint` and `S3Endpoint` because `AmazonS3Builder::build`
    // gives `AWS_ENDPOINT_URL_S3` (`S3Endpoint`) precedence over `Endpoint`.
    Ok(builder
        .with_endpoint(effective_url.as_str())
        .with_config(AmazonS3ConfigKey::S3Endpoint, effective_url.as_str())
        .with_allow_http(parsed.scheme() == "http")
        .with_virtual_hosted_style_request(effective_virtual_hosted)
        .with_s3_express(false)
        .with_region(region))
}

fn client_options_from_env() -> ClientOptions {
    parse_client_options(
        std::env::vars_os()
            .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?))),
    )
}

fn parse_client_options<I, K, V>(vars: I) -> ClientOptions
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    let mut options = ClientOptions::new();
    for (key, value) in vars {
        let key = key.as_ref();
        if key.starts_with("AWS_")
            && let Ok(AmazonS3ConfigKey::Client(config_key)) = key.to_ascii_lowercase().parse()
        {
            options = options.with_config(config_key, value.as_ref());
        }
    }
    options
}

fn has_custom_endpoint(builder: &AmazonS3Builder) -> bool {
    builder
        .get_config_value(&AmazonS3ConfigKey::Endpoint)
        .is_some_and(|endpoint| !endpoint.is_empty())
        || builder
            .get_config_value(&AmazonS3ConfigKey::S3Endpoint)
            .is_some_and(|endpoint| !endpoint.is_empty())
}

fn bucket_region_endpoint(
    bucket: &str,
    configured_region: Option<&str>,
    virtual_hosted_style: bool,
) -> String {
    // S3 wildcard TLS certificates (*.s3[.<region>].amazonaws.com) only cover one DNS label.
    // Dotted bucket names therefore always use path-style requests.
    let use_virtual_hosted = virtual_hosted_style && !bucket.contains('.');
    match (configured_region, use_virtual_hosted) {
        (Some(region), true) => format!("https://{bucket}.s3.{region}.amazonaws.com"),
        (Some(region), false) => format!("https://s3.{region}.amazonaws.com/{bucket}"),
        (None, true) => format!("https://{bucket}.s3.amazonaws.com"),
        (None, false) => format!("https://s3.amazonaws.com/{bucket}"),
    }
}

fn bucket_region_retry_config() -> RetryConfig {
    RetryConfig {
        backoff: BackoffConfig {
            init_backoff: Duration::from_millis(100),
            max_backoff: Duration::from_secs(1),
            base: 2.0,
        },
        max_retries: 2,
        retry_timeout: Duration::from_secs(10),
    }
}

async fn resolve_bucket_region_with_fallback(
    client: &HttpClient,
    url: &Url,
    bucket: &str,
    configured_region: Option<&str>,
    virtual_hosted_style: bool,
    retry_config: &RetryConfig,
) -> object_store::Result<String> {
    let start = Instant::now();
    let endpoint = bucket_region_endpoint(bucket, configured_region, virtual_hosted_style);
    debug!("Resolving S3 bucket region for url: {url} bucket: {bucket} via endpoint: {endpoint}");
    let regional_err =
        match resolve_bucket_region_with_client(client, bucket, &endpoint, retry_config, start)
            .await
        {
            Ok(region) => {
                debug!("S3 object store bucket: {bucket} resolved region: {region}");
                return Ok(region);
            }
            Err(err @ BucketRegionError::BucketNotFound { .. }) => return Err(err.into()),
            Err(err) => err,
        };

    let Some(fallback_region) = configured_region else {
        return Err(regional_err.into());
    };

    let global_endpoint = bucket_region_endpoint(bucket, None, virtual_hosted_style);
    debug!(
        "Failed to resolve S3 bucket region for url: {url} bucket: {bucket} via endpoint: {endpoint}: {regional_err}. Retrying via global endpoint: {global_endpoint}"
    );
    match resolve_bucket_region_with_client(client, bucket, &global_endpoint, retry_config, start)
        .await
    {
        Ok(region) => {
            debug!("S3 object store bucket: {bucket} resolved region: {region}");
            Ok(region)
        }
        Err(err @ BucketRegionError::BucketNotFound { .. }) => Err(err.into()),
        Err(global_err) => {
            warn!(
                "Failed to resolve S3 bucket region for url: {url} bucket: {bucket} via endpoint: {endpoint} ({regional_err}) and global endpoint: {global_endpoint} ({global_err}). Falling back to configured region: {fallback_region}"
            );
            Ok(fallback_region.to_string())
        }
    }
}

fn parse_region_response(
    bucket: &str,
    endpoint: &str,
    response: &HttpResponse,
    retries: usize,
) -> Result<String, BucketRegionError> {
    let status = response.status();
    if status == StatusCode::NOT_FOUND {
        return Err(BucketRegionError::BucketNotFound {
            bucket: bucket.to_string(),
        });
    }

    if status.is_server_error()
        || status == StatusCode::TOO_MANY_REQUESTS
        || status == StatusCode::REQUEST_TIMEOUT
    {
        return Err(BucketRegionError::HttpStatus {
            bucket: bucket.to_string(),
            endpoint: endpoint.to_string(),
            status,
            retries,
        });
    }

    response
        .headers()
        .get("x-amz-bucket-region")
        .and_then(|x| x.to_str().ok())
        .filter(|r| !r.is_empty())
        .map(ToString::to_string)
        .ok_or_else(|| BucketRegionError::RegionParse {
            bucket: bucket.to_string(),
            endpoint: endpoint.to_string(),
            status,
        })
}

async fn resolve_bucket_region_with_client(
    client: &HttpClient,
    bucket: &str,
    endpoint: &str,
    retry_config: &RetryConfig,
    start: Instant,
) -> Result<String, BucketRegionError> {
    let mut template = HttpRequest::new(HttpRequestBody::empty());
    *template.method_mut() = Method::HEAD;
    *template.uri_mut() =
        endpoint
            .parse()
            .map_err(|source| BucketRegionError::InvalidEndpoint {
                endpoint: endpoint.to_string(),
                source: Box::new(source),
            })?;
    let mut backoff = Backoff::new(&retry_config.backoff);
    let mut retries = 0;

    loop {
        let err = match client.execute(template.clone()).await {
            Ok(response) => match parse_region_response(bucket, endpoint, &response, retries) {
                Ok(region) => return Ok(region),
                Err(err) => err,
            },
            Err(source) => BucketRegionError::ResolveRegion {
                bucket: bucket.to_string(),
                endpoint: endpoint.to_string(),
                retries,
                source,
            },
        };

        if !err.is_retryable()
            || retries >= retry_config.max_retries
            || start.elapsed() > retry_config.retry_timeout
        {
            return Err(err);
        }

        retries += 1;
        let sleep = backoff.next();
        debug!(
            "Retrying S3 bucket region lookup for bucket: {bucket} via endpoint: {endpoint}, backing off for {sleep:?}, retry {retries} of {}: {err}",
            retry_config.max_retries
        );
        tokio::time::sleep(sleep).await;
    }
}

/// Discover ordinary AWS bucket regions without overriding explicit URL or endpoint settings.
fn should_resolve_bucket_region(
    builder: &AmazonS3Builder,
    url: &Url,
) -> object_store::Result<bool> {
    // Parse without environment settings to distinguish a URL region from the
    // process default, which may belong to compute rather than this bucket.
    let url_builder = parse_s3_url(AmazonS3Builder::new(), url)?;
    Ok(url.scheme() != "oss"
        && url_builder
            .get_config_value(&AmazonS3ConfigKey::Region)
            .is_none()
        && url_builder
            .get_config_value(&AmazonS3ConfigKey::Endpoint)
            .is_none()
        && !has_custom_endpoint(builder)
        && builder
            .get_config_value(&AmazonS3ConfigKey::S3Express)
            .as_deref()
            != Some("true"))
}

pub fn parse_s3_url(
    mut builder: AmazonS3Builder,
    url: &Url,
) -> object_store::Result<AmazonS3Builder> {
    let scheme = url.scheme();
    let host = url.host_str().ok_or_else(|| object_store::Error::Generic {
        store: "S3",
        source: Box::new(plan_datafusion_err!(
            "URL did not match any known pattern for scheme: {url}"
        )),
    })?;
    let first_path_segment = url.path_segments().into_iter().flatten().next();
    debug!(
        "Parsing S3 url: {url} scheme: {scheme} host: {host} first_path_segment: {first_path_segment:?}"
    );

    match scheme {
        "s3" | "s3a" | "s3n" | "oss" => {
            builder = builder.with_bucket_name(host);
            if let Some(bucket_prefix) = host.strip_suffix("--x-s3")
                && let Some(_bucket_az) = bucket_prefix.rsplit_once("--")
            {
                builder = builder.with_s3_express(true);
            }
        }
        "http" | "https" => {
            if scheme == "http" {
                builder = builder.with_allow_http(true);
            }
            let endpoint = || url[..url::Position::BeforePath].to_string();
            match host.split('.').collect::<Vec<&str>>()[..] {
                // Support for path-style continues for buckets created on/before Sept. 30, 2020:
                // https://aws.amazon.com/blogs/aws/amazon-s3-path-deprecation-plan-the-rest-of-the-story/
                ["s3", "amazonaws", "com"] => {
                    if let Some(bucket) = first_path_segment {
                        builder = builder.with_bucket_name(bucket);
                        builder = builder.with_virtual_hosted_style_request(false);
                    }
                }
                ["s3", region, "amazonaws", "com"] => {
                    builder = builder.with_region(region);
                    if let Some(bucket) = first_path_segment {
                        builder = builder.with_bucket_name(bucket);
                        builder = builder.with_virtual_hosted_style_request(false);
                    }
                }
                [bucket, "s3", "amazonaws", "com"] => {
                    builder = builder.with_bucket_name(bucket);
                    builder = builder.with_virtual_hosted_style_request(true);
                }
                [bucket, "s3", region, "amazonaws", "com"] => {
                    builder = builder.with_bucket_name(bucket);
                    builder = builder.with_region(region);
                    builder = builder.with_virtual_hosted_style_request(true);
                }
                [bucket, "s3-accelerate", "amazonaws", "com"] => {
                    builder = builder.with_bucket_name(bucket);
                    builder = builder
                        .with_endpoint(format!("{scheme}://{bucket}.s3-accelerate.amazonaws.com"));
                    builder = builder.with_virtual_hosted_style_request(true);
                }
                [bucket, "s3-accelerate", "dualstack", "amazonaws", "com"] => {
                    builder = builder.with_bucket_name(bucket);
                    builder = builder.with_endpoint(format!(
                        "{scheme}://{bucket}.s3-accelerate.dualstack.amazonaws.com"
                    ));
                    builder = builder.with_virtual_hosted_style_request(true);
                }
                [account, "r2", "cloudflarestorage", "com"] => {
                    builder = builder.with_region("auto");
                    builder = builder
                        .with_endpoint(format!("{scheme}://{account}.r2.cloudflarestorage.com"));
                    if let Some(bucket) = first_path_segment {
                        builder = builder.with_bucket_name(bucket);
                    }
                }
                [bucket, "s3", region, "aliyuncs", "com"] if region.starts_with("oss-") => {
                    builder = builder.with_bucket_name(bucket);
                    builder = builder.with_region(region.trim_start_matches("oss-"));
                    builder = builder.with_endpoint(endpoint());
                    builder = builder.with_virtual_hosted_style_request(true);
                }
                ["s3", region, "aliyuncs", "com"] if region.starts_with("oss-") => {
                    builder = builder.with_region(region.trim_start_matches("oss-"));
                    builder = builder.with_endpoint(endpoint());
                    builder = builder.with_virtual_hosted_style_request(false);
                    if let Some(bucket) = first_path_segment {
                        builder = builder.with_bucket_name(bucket);
                    }
                }
                [bucket, _s3express_zone_id, region, "amazonaws", "com"] => {
                    builder = builder.with_bucket_name(bucket);
                    builder = builder.with_region(region);
                    builder = builder.with_s3_express(true);
                }
                _ => {
                    return Err(object_store::Error::Generic {
                        store: "S3",
                        source: Box::new(plan_datafusion_err!(
                            "URL did not match any known pattern for scheme: {url}"
                        )),
                    });
                }
            }
        }
        scheme => {
            return Err(object_store::Error::Generic {
                store: "S3",
                source: Box::new(plan_datafusion_err!(
                    "Unknown url scheme cannot be parsed into storage location: {scheme}"
                )),
            });
        }
    };

    Ok(builder)
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::collections::VecDeque;

    use object_store::ClientConfigKey;
    use object_store::client::{HttpResponseBody, HttpService};

    use super::*;

    type MockAction = Box<dyn FnMut(&HttpRequest) -> Result<HttpResponse, HttpError> + Send>;

    #[derive(Clone)]
    struct MockHttpService {
        actions: Arc<Mutex<VecDeque<MockAction>>>,
        requests: Arc<Mutex<Vec<(Method, String)>>>,
    }

    impl std::fmt::Debug for MockHttpService {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("MockHttpService").finish()
        }
    }

    impl MockHttpService {
        fn new(actions: Vec<MockAction>) -> Self {
            Self {
                actions: Arc::new(Mutex::new(actions.into())),
                requests: Arc::new(Mutex::new(Vec::new())),
            }
        }

        fn recorded_requests(&self) -> Vec<(Method, String)> {
            self.requests.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl HttpService for MockHttpService {
        async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
            self.requests
                .lock()
                .unwrap()
                .push((req.method().clone(), req.uri().to_string()));
            let mut action = self.actions.lock().unwrap().pop_front().unwrap();
            action(&req)
        }
    }

    fn response_with_region(status: StatusCode, region: Option<&str>) -> MockAction {
        let region = region.map(ToString::to_string);
        Box::new(move |_| {
            let mut response = HttpResponse::new(HttpResponseBody::from(Vec::new()));
            *response.status_mut() = status;
            if let Some(region) = &region {
                response
                    .headers_mut()
                    .insert("x-amz-bucket-region", region.parse().unwrap());
            }
            Ok(response)
        })
    }

    fn transport_error(kind: HttpErrorKind, message: &'static str) -> MockAction {
        Box::new(move |_| Err(HttpError::new(kind, std::io::Error::other(message))))
    }

    fn fast_retry_config(max_retries: usize) -> RetryConfig {
        RetryConfig {
            backoff: BackoffConfig {
                init_backoff: Duration::ZERO,
                max_backoff: Duration::ZERO,
                base: 2.0,
            },
            max_retries,
            retry_timeout: Duration::from_secs(10),
        }
    }

    /// Bucket discovery ignores process regions while preserving explicit storage settings.
    #[test]
    fn bucket_region_discovery_preserves_explicit_configuration() {
        for (raw_url, discover) in [
            ("s3://bucket/path", true),
            ("s3a://bucket/path", true),
            ("s3n://bucket/path", true),
            ("https://bucket.s3.amazonaws.com/path", true),
            ("https://s3.amazonaws.com/bucket/path", true),
            ("https://bucket.s3.ap-south-1.amazonaws.com/path", false),
            ("https://s3.ap-south-1.amazonaws.com/bucket/path", false),
            ("https://bucket.s3-accelerate.amazonaws.com/path", false),
            (
                "https://account.r2.cloudflarestorage.com/bucket/path",
                false,
            ),
            ("oss://bucket/path", false),
            ("https://bucket.s3.oss-cn-hangzhou.aliyuncs.com/path", false),
            ("s3://bucket--use1-az4--x-s3/path", false),
        ] {
            let url = Url::parse(raw_url).unwrap();
            for region in [None, Some("us-east-1")] {
                let mut builder = AmazonS3Builder::new();
                if let Some(region) = region {
                    builder = builder.with_region(region);
                }
                let builder = parse_s3_url(builder, &url).unwrap();
                assert_eq!(
                    should_resolve_bucket_region(&builder, &url).unwrap(),
                    discover,
                    "url: {raw_url}, process region: {region:?}",
                );
            }
        }

        let url = Url::parse("s3://bucket/path").unwrap();
        let builder = parse_s3_url(
            AmazonS3Builder::new()
                .with_region("us-east-1")
                .with_endpoint("http://localhost:9000"),
            &url,
        )
        .unwrap();
        assert!(!should_resolve_bucket_region(&builder, &url).unwrap());

        let builder = parse_s3_url(
            AmazonS3Builder::new()
                .with_region("us-east-1")
                .with_config(AmazonS3ConfigKey::S3Endpoint, "http://localhost:9000"),
            &url,
        )
        .unwrap();
        assert!(!should_resolve_bucket_region(&builder, &url).unwrap());
    }

    #[test]
    fn bucket_region_endpoint_targets_regional_or_global_endpoint() {
        assert_eq!(
            bucket_region_endpoint("my-bucket", Some("eu-west-1"), false),
            "https://s3.eu-west-1.amazonaws.com/my-bucket"
        );
        assert_eq!(
            bucket_region_endpoint("my-bucket", Some("eu-west-1"), true),
            "https://my-bucket.s3.eu-west-1.amazonaws.com"
        );
        assert_eq!(
            bucket_region_endpoint("my.dotted.bucket", Some("eu-west-1"), true),
            "https://s3.eu-west-1.amazonaws.com/my.dotted.bucket"
        );
        assert_eq!(
            bucket_region_endpoint("my-bucket", None, false),
            "https://s3.amazonaws.com/my-bucket"
        );
        assert_eq!(
            bucket_region_endpoint("my-bucket", None, true),
            "https://my-bucket.s3.amazonaws.com"
        );
        assert_eq!(
            bucket_region_endpoint("my.dotted.bucket", None, true),
            "https://s3.amazonaws.com/my.dotted.bucket"
        );
    }

    #[test]
    fn parse_client_options_applies_aws_client_env_vars() {
        let options = parse_client_options([
            ("AWS_CONNECT_TIMEOUT", "12s"),
            ("AWS_TIMEOUT", "45s"),
            ("AWS_PROXY_URL", "http://proxy.internal:8080"),
            ("AWS_PROXY_EXCLUDES", "localhost"),
            ("AWS_ALLOW_HTTP", "true"),
            ("AWS_ALLOW_INVALID_CERTIFICATES", "true"),
            ("AWS_REGION", "us-east-1"),
            ("TIMEOUT", "1s"),
        ]);

        assert_eq!(
            options.get_config_value(&ClientConfigKey::ConnectTimeout),
            Some("12s".to_string())
        );
        assert_eq!(
            options.get_config_value(&ClientConfigKey::Timeout),
            Some("45s".to_string())
        );
        assert_eq!(
            options.get_config_value(&ClientConfigKey::ProxyUrl),
            Some("http://proxy.internal:8080".to_string())
        );
        assert_eq!(
            options.get_config_value(&ClientConfigKey::ProxyExcludes),
            Some("localhost".to_string())
        );
        assert_eq!(
            options.get_config_value(&ClientConfigKey::AllowHttp),
            Some("true".to_string())
        );
        assert_eq!(
            options.get_config_value(&ClientConfigKey::AllowInvalidCertificates),
            Some("true".to_string())
        );
    }

    #[tokio::test]
    async fn resolve_bucket_region_retries_transient_errors_against_regional_endpoint() {
        let mock = MockHttpService::new(vec![
            transport_error(HttpErrorKind::Connect, "connect reset"),
            transport_error(HttpErrorKind::Timeout, "connect timeout"),
            response_with_region(StatusCode::SERVICE_UNAVAILABLE, None),
            response_with_region(StatusCode::TOO_MANY_REQUESTS, None),
            response_with_region(StatusCode::MOVED_PERMANENTLY, Some("ap-south-1")),
        ]);
        let client = HttpClient::new(mock.clone());
        let url = Url::parse("s3://cross-region-bucket/data").unwrap();

        let region = resolve_bucket_region_with_fallback(
            &client,
            &url,
            "cross-region-bucket",
            Some("us-east-1"),
            false,
            &fast_retry_config(5),
        )
        .await
        .unwrap();

        assert_eq!(region, "ap-south-1");
        let requests = mock.recorded_requests();
        assert_eq!(requests.len(), 5);
        for (method, uri) in requests {
            assert_eq!(method, Method::HEAD);
            assert_eq!(
                uri,
                "https://s3.us-east-1.amazonaws.com/cross-region-bucket"
            );
        }
    }

    #[tokio::test]
    async fn resolve_bucket_region_accepts_403_with_region_header() {
        let mock = MockHttpService::new(vec![response_with_region(
            StatusCode::FORBIDDEN,
            Some("eu-west-1"),
        )]);
        let client = HttpClient::new(mock.clone());
        let url = Url::parse("s3://private-bucket/data").unwrap();

        let region = resolve_bucket_region_with_fallback(
            &client,
            &url,
            "private-bucket",
            Some("eu-west-1"),
            false,
            &fast_retry_config(3),
        )
        .await
        .unwrap();

        assert_eq!(region, "eu-west-1");
        assert_eq!(
            mock.recorded_requests(),
            vec![(
                Method::HEAD,
                "https://s3.eu-west-1.amazonaws.com/private-bucket".to_string()
            )]
        );
    }

    #[tokio::test]
    async fn resolve_bucket_region_does_not_retry_non_retryable_errors() {
        for action in [
            response_with_region(StatusCode::NOT_FOUND, None),
            response_with_region(StatusCode::FORBIDDEN, None),
            transport_error(HttpErrorKind::Decode, "decode error"),
        ] {
            let mock = MockHttpService::new(vec![action]);
            let client = HttpClient::new(mock.clone());
            let url = Url::parse("s3://missing-bucket/data").unwrap();

            let result = resolve_bucket_region_with_fallback(
                &client,
                &url,
                "missing-bucket",
                None,
                false,
                &fast_retry_config(3),
            )
            .await;

            assert!(result.is_err());
            assert_eq!(mock.recorded_requests().len(), 1);
            assert_eq!(
                mock.recorded_requests()[0].1,
                "https://s3.amazonaws.com/missing-bucket"
            );
        }
    }

    #[tokio::test]
    async fn resolve_bucket_region_does_not_fall_back_on_not_found() {
        // Regional 404 returns immediately without retrying the global endpoint or falling back.
        let mock = MockHttpService::new(vec![response_with_region(StatusCode::NOT_FOUND, None)]);
        let client = HttpClient::new(mock.clone());
        let url = Url::parse("s3://missing-bucket/data").unwrap();

        let result = resolve_bucket_region_with_fallback(
            &client,
            &url,
            "missing-bucket",
            Some("eu-west-1"),
            false,
            &fast_retry_config(2),
        )
        .await;

        assert!(result.is_err());
        assert_eq!(
            mock.recorded_requests(),
            vec![(
                Method::HEAD,
                "https://s3.eu-west-1.amazonaws.com/missing-bucket".to_string()
            )]
        );

        // Global 404 after a regional connection failure also errors without falling back.
        let mock = MockHttpService::new(vec![
            transport_error(HttpErrorKind::Connect, "dns error"),
            response_with_region(StatusCode::NOT_FOUND, None),
        ]);
        let client = HttpClient::new(mock.clone());

        let result = resolve_bucket_region_with_fallback(
            &client,
            &url,
            "missing-bucket",
            Some("us-east-9"),
            false,
            &fast_retry_config(0),
        )
        .await;

        assert!(result.is_err());
        assert_eq!(
            mock.recorded_requests(),
            vec![
                (
                    Method::HEAD,
                    "https://s3.us-east-9.amazonaws.com/missing-bucket".to_string()
                ),
                (
                    Method::HEAD,
                    "https://s3.amazonaws.com/missing-bucket".to_string()
                ),
            ]
        );
    }

    #[tokio::test]
    async fn resolve_bucket_region_tries_global_endpoint_on_regional_failure() {
        let mock = MockHttpService::new(vec![
            transport_error(HttpErrorKind::Connect, "dns error 1"),
            transport_error(HttpErrorKind::Connect, "dns error 2"),
            response_with_region(StatusCode::MOVED_PERMANENTLY, Some("us-west-2")),
        ]);
        let client = HttpClient::new(mock.clone());
        let url = Url::parse("s3://my-bucket/data").unwrap();

        let region = resolve_bucket_region_with_fallback(
            &client,
            &url,
            "my-bucket",
            Some("us-east-9"),
            false,
            &fast_retry_config(1),
        )
        .await
        .unwrap();

        assert_eq!(region, "us-west-2");
        assert_eq!(
            mock.recorded_requests(),
            vec![
                (
                    Method::HEAD,
                    "https://s3.us-east-9.amazonaws.com/my-bucket".to_string()
                ),
                (
                    Method::HEAD,
                    "https://s3.us-east-9.amazonaws.com/my-bucket".to_string()
                ),
                (
                    Method::HEAD,
                    "https://s3.amazonaws.com/my-bucket".to_string()
                ),
            ]
        );
    }

    #[tokio::test]
    async fn resolve_bucket_region_falls_back_to_configured_region_on_failure() {
        // Non-retryable response without region header tries global endpoint, then falls back.
        let mock = MockHttpService::new(vec![
            response_with_region(StatusCode::FORBIDDEN, None),
            response_with_region(StatusCode::FORBIDDEN, None),
        ]);
        let client = HttpClient::new(mock.clone());
        let url = Url::parse("s3://my-bucket/data").unwrap();

        let region = resolve_bucket_region_with_fallback(
            &client,
            &url,
            "my-bucket",
            Some("eu-west-1"),
            false,
            &fast_retry_config(3),
        )
        .await
        .unwrap();

        assert_eq!(region, "eu-west-1");
        assert_eq!(
            mock.recorded_requests(),
            vec![
                (
                    Method::HEAD,
                    "https://s3.eu-west-1.amazonaws.com/my-bucket".to_string()
                ),
                (
                    Method::HEAD,
                    "https://s3.amazonaws.com/my-bucket".to_string()
                ),
            ]
        );

        // Exhausted retries on transient errors across regional and global endpoints fall back.
        let mock = MockHttpService::new(vec![
            transport_error(HttpErrorKind::Timeout, "regional timeout 1"),
            transport_error(HttpErrorKind::Timeout, "regional timeout 2"),
            transport_error(HttpErrorKind::Timeout, "regional timeout 3"),
            transport_error(HttpErrorKind::Timeout, "global timeout 1"),
            transport_error(HttpErrorKind::Timeout, "global timeout 2"),
            transport_error(HttpErrorKind::Timeout, "global timeout 3"),
        ]);
        let client = HttpClient::new(mock.clone());

        let region = resolve_bucket_region_with_fallback(
            &client,
            &url,
            "my-bucket",
            Some("eu-west-1"),
            false,
            &fast_retry_config(2),
        )
        .await
        .unwrap();

        assert_eq!(region, "eu-west-1");
        assert_eq!(mock.recorded_requests().len(), 6);
        assert_eq!(
            mock.recorded_requests()[0].1,
            "https://s3.eu-west-1.amazonaws.com/my-bucket"
        );
        assert_eq!(
            mock.recorded_requests()[3].1,
            "https://s3.amazonaws.com/my-bucket"
        );
    }

    /// A catalog that issues an S3 endpoint without credentials leaves the access to the
    /// credentials of the environment, and the error says so when there are none.
    #[tokio::test]
    async fn missing_credentials_for_an_endpoint_without_credentials_are_explained() {
        use aws_credential_types::provider::error::CredentialsError;
        use aws_credential_types::provider::{ProvideCredentials, future};

        #[derive(Debug)]
        struct NoCredentials;

        impl ProvideCredentials for NoCredentials {
            fn provide_credentials<'a>(&'a self) -> future::ProvideCredentials<'a>
            where
                Self: 'a,
            {
                future::ProvideCredentials::ready(Err(CredentialsError::not_loaded(
                    "no providers in chain provided credentials",
                )))
            }
        }

        let provider = |endpoint: Option<&S3Endpoint>| {
            S3CredentialProvider::try_new(
                SharedCredentialsProvider::new(NoCredentials),
                IdentityCache::no_cache(),
            )
            .unwrap()
            .with_endpoint_without_credentials(endpoint)
        };
        let endpoint = S3Endpoint {
            url: "http://storage.test:9000".to_string(),
            region: None,
            path_style_access: None,
        };
        let error = provider(Some(&endpoint))
            .get_credential()
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("the catalog issued only the S3 endpoint http://storage.test:9000")
                && error.contains("Provide S3 credentials to Sail"),
            "{error}"
        );
        // The credentials of the environment for AWS S3 keep the error of the provider.
        let error = provider(None).get_credential().await.unwrap_err();
        assert!(!error.to_string().contains("the catalog issued"), "{error}");
    }

    /// The requests for an S3-compatible storage go to its endpoint with path-style
    /// addressing and are signed with its region and the given credential, whatever
    /// the environment configures and whatever is known about a bucket of the same name.
    #[tokio::test]
    async fn s3_endpoint_requests_use_path_style_and_the_region_of_the_endpoint() {
        use object_store::path::Path;
        use object_store::{ObjectStoreExt, StaticCredentialProvider};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (sender, mut requests) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut request = vec![];
                while !request.ends_with(b"\r\n\r\n") {
                    let Ok(byte) = stream.read_u8().await else {
                        break;
                    };
                    request.push(byte);
                }
                let _ = sender.send(String::from_utf8_lossy(&request).to_string());
                let response = "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n";
                let _ = stream.write_all(response.as_bytes()).await;
            }
        });
        let regions = BucketRegions::default();
        regions.set("bucket", "eu-central-1");
        let url = Url::parse("s3://bucket/table").unwrap();
        for (region, expected) in [(Some("xx-test-1"), "xx-test-1"), (None, "us-east-1")] {
            let endpoint = S3Endpoint {
                url: format!("http://{address}"),
                region: region.map(|x| x.to_string()),
                path_style_access: None,
            };
            let credentials = Arc::new(StaticCredentialProvider::new(AwsCredential {
                key_id: "vended-key".to_string(),
                secret_key: "secret".to_string(),
                token: None,
            }));
            let store = get_s3_object_store_with_credentials(
                &url,
                Some(credentials),
                Some(&regions),
                Some(&endpoint),
            )
            .await
            .unwrap();
            let result = store.get(&Path::from("table/part.parquet")).await;
            assert!(matches!(result, Err(object_store::Error::NotFound { .. })));
            let request = requests.recv().await.unwrap().to_ascii_lowercase();
            assert!(
                request.starts_with("get /bucket/table/part.parquet http/1.1\r\n"),
                "{request}"
            );
            assert!(
                request.contains(&format!("\r\nhost: {address}\r\n")),
                "{request}"
            );
            assert!(
                request.contains("credential=vended-key/")
                    && request.contains(&format!("/{expected}/s3/aws4_request")),
                "{request}"
            );
        }
        // The settings of the environment for another storage are replaced.
        let builder = AmazonS3Builder::new()
            .with_endpoint("http://localhost:9000")
            .with_region("eu-central-1")
            .with_virtual_hosted_style_request(true);
        let endpoint = S3Endpoint {
            url: "https://minio.example.com".to_string(),
            region: Some("xx-test-1".to_string()),
            path_style_access: None,
        };
        let builder = with_s3_endpoint(parse_s3_url(builder, &url).unwrap(), &endpoint).unwrap();
        for (key, value) in [
            (AmazonS3ConfigKey::Endpoint, "https://minio.example.com"),
            (AmazonS3ConfigKey::S3Endpoint, "https://minio.example.com"),
            (AmazonS3ConfigKey::Region, "xx-test-1"),
            (AmazonS3ConfigKey::VirtualHostedStyleRequest, "false"),
            (AmazonS3ConfigKey::Bucket, "bucket"),
        ] {
            assert_eq!(builder.get_config_value(&key).as_deref(), Some(value));
        }
    }

    #[test]
    fn parse_oss_url_sets_bucket() {
        let url = Url::parse("oss://bucket/path/to/data").unwrap();
        let builder = parse_s3_url(AmazonS3Builder::from_env(), &url).unwrap();

        assert_eq!(
            builder.get_config_value(&AmazonS3ConfigKey::Bucket),
            Some("bucket".to_string())
        );
    }

    #[test]
    fn parse_aliyun_oss_virtual_hosted_endpoint() {
        let url =
            Url::parse("https://bucket.s3.oss-cn-hangzhou.aliyuncs.com:9443/path/to/data").unwrap();
        let builder = parse_s3_url(AmazonS3Builder::from_env(), &url).unwrap();

        assert_eq!(
            builder.get_config_value(&AmazonS3ConfigKey::Bucket),
            Some("bucket".to_string())
        );
        assert_eq!(
            builder.get_config_value(&AmazonS3ConfigKey::Region),
            Some("cn-hangzhou".to_string())
        );
        assert_eq!(
            builder.get_config_value(&AmazonS3ConfigKey::Endpoint),
            Some("https://bucket.s3.oss-cn-hangzhou.aliyuncs.com:9443".to_string())
        );
    }

    #[test]
    fn parse_aliyun_oss_path_style_endpoint() {
        let url =
            Url::parse("https://s3.oss-cn-hangzhou.aliyuncs.com:9443/bucket/path/to/data").unwrap();
        let builder = parse_s3_url(AmazonS3Builder::from_env(), &url).unwrap();

        assert_eq!(
            builder.get_config_value(&AmazonS3ConfigKey::Bucket),
            Some("bucket".to_string())
        );
        assert_eq!(
            builder.get_config_value(&AmazonS3ConfigKey::Region),
            Some("cn-hangzhou".to_string())
        );
        assert_eq!(
            builder.get_config_value(&AmazonS3ConfigKey::Endpoint),
            Some("https://s3.oss-cn-hangzhou.aliyuncs.com:9443".to_string())
        );
    }

    #[tokio::test]
    async fn s3_region_without_custom_endpoint_is_honored_without_discovery() {
        use object_store::StaticCredentialProvider;

        let url = Url::parse("s3://nonexistent-bucket-for-region-hint/table").unwrap();
        let endpoint = S3Endpoint {
            url: String::new(),
            region: Some("eu-west-1".to_string()),
            path_style_access: None,
        };
        let credentials = Arc::new(StaticCredentialProvider::new(AwsCredential {
            key_id: "vended-key".to_string(),
            secret_key: "secret".to_string(),
            token: None,
        }));
        // Succeeds without attempting network bucket region discovery for the nonexistent bucket.
        let store =
            get_s3_object_store_with_credentials(&url, Some(credentials), None, Some(&endpoint))
                .await;
        assert!(store.is_ok(), "{store:?}");
    }

    #[test]
    fn s3_endpoint_honors_path_style_access() {
        let url = Url::parse("s3://bucket/table").unwrap();
        for (path_style_access, expected_virtual_hosted) in [
            (Some(false), "true"),
            (Some(true), "false"),
            (None, "false"),
        ] {
            let endpoint = S3Endpoint {
                url: "https://s3.example.com".to_string(),
                region: Some("us-west-2".to_string()),
                path_style_access,
            };
            let builder = with_s3_endpoint(
                parse_s3_url(AmazonS3Builder::new(), &url).unwrap(),
                &endpoint,
            )
            .unwrap();
            assert_eq!(
                builder
                    .get_config_value(&AmazonS3ConfigKey::VirtualHostedStyleRequest)
                    .as_deref(),
                Some(expected_virtual_hosted),
                "path_style_access={path_style_access:?}"
            );
        }
    }

    #[tokio::test]
    async fn s3_without_custom_endpoint_honors_path_style_access() {
        use object_store::StaticCredentialProvider;

        let url = Url::parse("s3://nonexistent-bucket-path-style/table").unwrap();
        for path_style_access in [Some(false), Some(true), None] {
            let endpoint = S3Endpoint {
                url: String::new(),
                region: Some("us-west-2".to_string()),
                path_style_access,
            };
            let credentials = Arc::new(StaticCredentialProvider::new(AwsCredential {
                key_id: "vended-key".to_string(),
                secret_key: "secret".to_string(),
                token: None,
            }));
            let store = get_s3_object_store_with_credentials(
                &url,
                Some(credentials),
                None,
                Some(&endpoint),
            )
            .await;
            assert!(
                store.is_ok(),
                "path_style_access={path_style_access:?}: {store:?}"
            );
        }
    }

    #[test]
    fn s3_endpoint_rejects_userinfo_query_fragment_and_invalid_schemes() {
        let url = Url::parse("s3://bucket/table").unwrap();
        for invalid in [
            "https://user:secret-pass@minio.example.com",
            "http://user@minio.example.com:9000",
            "https://:secret-pass@minio.example.com",
            "https://minio.example.com?token=secret-pass",
            "https://minio.example.com#secret-pass",
            "ftp://minio.example.com",
            "file:///tmp/bucket",
            "not a url",
        ] {
            let endpoint = S3Endpoint {
                url: invalid.to_string(),
                region: Some("us-east-1".to_string()),
                path_style_access: None,
            };
            let err = with_s3_endpoint(
                parse_s3_url(AmazonS3Builder::new(), &url).unwrap(),
                &endpoint,
            )
            .unwrap_err()
            .to_string();
            assert!(
                !err.contains("secret-pass"),
                "error leaked secret for {invalid}: {err}"
            );
        }
    }

    #[test]
    fn s3_endpoint_overrides_s3_endpoint_env_and_handles_uppercase_http() {
        let url = Url::parse("s3://bucket/table").unwrap();
        let builder = AmazonS3Builder::new()
            .with_config(AmazonS3ConfigKey::S3Endpoint, "http://stale-env:9000")
            .with_endpoint("http://stale-generic:9000");
        let http_upper = S3Endpoint {
            url: "HTTP://minio.example.com:9000".to_string(),
            region: Some("us-east-1".to_string()),
            path_style_access: None,
        };
        let built = with_s3_endpoint(parse_s3_url(builder, &url).unwrap(), &http_upper).unwrap();
        assert_eq!(
            built
                .get_config_value(&AmazonS3ConfigKey::S3Endpoint)
                .as_deref(),
            Some("HTTP://minio.example.com:9000")
        );
        assert_eq!(
            built
                .get_config_value(&AmazonS3ConfigKey::Endpoint)
                .as_deref(),
            Some("HTTP://minio.example.com:9000")
        );
        assert_eq!(
            built
                .get_config_value(&AmazonS3ConfigKey::Client(ClientConfigKey::AllowHttp))
                .as_deref(),
            Some("true")
        );

        let https_upper = S3Endpoint {
            url: "HTTPS://minio.example.com".to_string(),
            region: Some("us-east-1".to_string()),
            path_style_access: None,
        };
        let built = with_s3_endpoint(
            parse_s3_url(AmazonS3Builder::new(), &url).unwrap(),
            &https_upper,
        )
        .unwrap();
        assert_eq!(
            built
                .get_config_value(&AmazonS3ConfigKey::Client(ClientConfigKey::AllowHttp))
                .as_deref(),
            Some("false")
        );
    }

    #[test]
    fn vended_s3_credentials_disable_ambient_skip_signature() {
        use object_store::StaticCredentialProvider;

        let credentials: AwsCredentialProvider =
            Arc::new(StaticCredentialProvider::new(AwsCredential {
                key_id: "vended-key".to_string(),
                secret_key: "secret".to_string(),
                token: None,
            }));
        let builder = AmazonS3Builder::new().with_skip_signature(true);
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::SkipSignature)
                .as_deref(),
            Some("true")
        );
        let builder = apply_vended_s3_credentials(builder, credentials);
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::SkipSignature)
                .as_deref(),
            Some("false")
        );
    }

    #[tokio::test]
    async fn s3_custom_endpoint_virtual_hosted_style_includes_bucket_in_request_url() {
        use std::time::Duration;

        use object_store::path::Path;
        use object_store::signer::Signer;

        let url = Url::parse("s3://my-bucket/warehouse/tbl").unwrap();
        let object_path = Path::from("warehouse/tbl/part-0.parquet");

        // Domain custom endpoint with virtual-hosted style prepends `{bucket}.` and strips trailing `/`.
        let vh_endpoint = S3Endpoint {
            url: "https://s3.custom.example.com:8443/".to_string(),
            region: Some("us-west-2".to_string()),
            path_style_access: Some(false),
        };
        let store = with_s3_endpoint(
            parse_s3_url(AmazonS3Builder::new(), &url).unwrap(),
            &vh_endpoint,
        )
        .unwrap()
        .with_access_key_id("AKIA_TEST")
        .with_secret_access_key("SECRET_TEST")
        .build()
        .unwrap();
        let signed = store
            .signed_url(reqwest::Method::GET, &object_path, Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(signed.host_str(), Some("my-bucket.s3.custom.example.com"));
        assert_eq!(signed.port(), Some(8443));
        assert_eq!(signed.path(), "/warehouse/tbl/part-0.parquet");

        // Already-prefixed host (case-insensitive) is not double-prefixed.
        let pre_prefixed = S3Endpoint {
            url: "https://MY-BUCKET.s3.custom.example.com/".to_string(),
            region: Some("us-west-2".to_string()),
            path_style_access: Some(false),
        };
        let store = with_s3_endpoint(
            parse_s3_url(AmazonS3Builder::new(), &url).unwrap(),
            &pre_prefixed,
        )
        .unwrap()
        .with_access_key_id("AKIA_TEST")
        .with_secret_access_key("SECRET_TEST")
        .build()
        .unwrap();
        let signed = store
            .signed_url(reqwest::Method::GET, &object_path, Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(signed.host_str(), Some("my-bucket.s3.custom.example.com"));
        assert_eq!(signed.path(), "/warehouse/tbl/part-0.parquet");

        // IP-literal custom endpoint with virtual-hosted style falls back to path-style.
        let ip_endpoint = S3Endpoint {
            url: "http://127.0.0.1:9000".to_string(),
            region: Some("us-east-1".to_string()),
            path_style_access: Some(false),
        };
        let store = with_s3_endpoint(
            parse_s3_url(AmazonS3Builder::new(), &url).unwrap(),
            &ip_endpoint,
        )
        .unwrap()
        .with_access_key_id("AKIA_TEST")
        .with_secret_access_key("SECRET_TEST")
        .build()
        .unwrap();
        let signed = store
            .signed_url(reqwest::Method::GET, &object_path, Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(signed.host_str(), Some("127.0.0.1"));
        assert_eq!(signed.port(), Some(9000));
        assert_eq!(signed.path(), "/my-bucket/warehouse/tbl/part-0.parquet");

        // Env custom endpoint with `path_style_access = Some(false)` also prepends `{bucket}.`.
        let env_builder = parse_s3_url(
            AmazonS3Builder::new()
                .with_endpoint("https://s3.env.example.com/")
                .with_region("us-west-2")
                .with_access_key_id("AKIA_TEST")
                .with_secret_access_key("SECRET_TEST"),
            &url,
        )
        .unwrap();
        let store = apply_env_endpoint_addressing(env_builder, true)
            .build()
            .unwrap();
        let signed = store
            .signed_url(reqwest::Method::GET, &object_path, Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(signed.host_str(), Some("my-bucket.s3.env.example.com"));
        assert_eq!(signed.path(), "/warehouse/tbl/part-0.parquet");
    }
}
