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
use sail_common_datafusion::catalog::{S3Endpoint, S3EnvironmentEndpoint};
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
#[derive(Debug)]
struct EndpointWithoutCredentialsError {
    endpoint: String,
    source: Box<dyn std::error::Error + Send + Sync>,
}

impl std::fmt::Display for EndpointWithoutCredentialsError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the catalog issued only the S3 endpoint {} for the table and no credentials, \
             so the table is accessed with the S3 credentials of Sail, which could not be \
             loaded ({}). Provide S3 credentials to Sail, for example with the environment \
             variables AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.",
            self.endpoint, self.source
        )
    }
}

impl std::error::Error for EndpointWithoutCredentialsError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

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

    fn with_endpoint_without_credentials(mut self, endpoint_url: &str) -> Self {
        self.endpoint_without_credentials = Some(sanitize_endpoint_for_display(endpoint_url));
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
                        source: e,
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

const MAX_CACHED_BUCKET_REGIONS: usize = 256;

/// How an S3 endpoint URL addresses its bucket.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
enum EndpointAddressing {
    /// Service-level endpoint (e.g. `https://s3.example.com` or `http://localhost:9000`)
    /// whose host does not contain the bucket name.
    Service,
    /// Bucket-addressed endpoint (e.g. `https://{bucket}.s3.oss-cn-hangzhou.aliyuncs.com`
    /// or an environment endpoint paired with `AWS_VIRTUAL_HOSTED_STYLE_REQUEST=true`)
    /// whose host already identifies the bucket.
    BucketAddressed,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct EndpointSpec {
    url: String,
    addressing: EndpointAddressing,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct ResolvedEndpoint {
    url: String,
    virtual_hosted: bool,
    is_http: bool,
}

#[derive(Debug, Clone, Eq, PartialEq)]
struct ParsedS3Url {
    bucket: Option<String>,
    region: Option<String>,
    endpoint: Option<EndpointSpec>,
    virtual_hosted_style: Option<bool>,
    allow_http: bool,
    s3_express: bool,
}

#[derive(Debug, Default)]
struct EnvS3Config {
    endpoint_url_s3: Option<String>,
    endpoint_url: Option<String>,
    endpoint: Option<String>,
    region: Option<String>,
    default_region: Option<String>,
    bucket: Option<String>,
    virtual_hosted_style: Option<String>,
    s3_express: Option<String>,
    vended_allowlisted: Vec<(AmazonS3ConfigKey, String)>,
}

fn parse_env_bool(value: &str) -> object_store::Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "1" | "true" | "on" | "yes" | "y" => Ok(true),
        "0" | "false" | "off" | "no" | "n" => Ok(false),
        _ => Err(object_store::Error::Generic {
            store: "S3",
            source: Box::new(plan_datafusion_err!(
                "invalid boolean value for S3 configuration: {value:?}"
            )),
        }),
    }
}

impl EnvS3Config {
    fn from_env() -> Self {
        Self::from_vars(
            std::env::vars_os()
                .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?))),
        )
    }

    fn from_vars<I, K, V>(vars: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let mut cfg = Self::default();
        for (key, value) in vars {
            let key = key.as_ref();
            let value = value.as_ref();
            if !key.starts_with("AWS_") {
                continue;
            }
            let lower = key.to_ascii_lowercase();
            match lower.as_str() {
                "aws_endpoint_url_s3" if !value.is_empty() => {
                    cfg.endpoint_url_s3 = Some(value.to_string());
                }
                "aws_endpoint_url" if !value.is_empty() => {
                    cfg.endpoint_url = Some(value.to_string());
                }
                "aws_endpoint" if !value.is_empty() => {
                    cfg.endpoint = Some(value.to_string());
                }
                "aws_region" if !value.is_empty() => {
                    cfg.region = Some(value.to_string());
                }
                "aws_default_region" if !value.is_empty() => {
                    cfg.default_region = Some(value.to_string());
                }
                "aws_bucket" | "aws_bucket_name" if !value.is_empty() => {
                    cfg.bucket = Some(value.to_string());
                }
                "aws_virtual_hosted_style_request" if !value.is_empty() => {
                    cfg.virtual_hosted_style = Some(value.to_string());
                }
                "aws_s3_express" if !value.is_empty() => {
                    cfg.s3_express = Some(value.to_string());
                }
                _ => {
                    if let Ok(config_key) = lower.parse::<AmazonS3ConfigKey>()
                        && matches!(
                            config_key,
                            AmazonS3ConfigKey::DisableBulkDelete
                                | AmazonS3ConfigKey::ConditionalPut
                                | AmazonS3ConfigKey::CopyIfNotExists
                                | AmazonS3ConfigKey::DisableTagging
                                | AmazonS3ConfigKey::UnsignedPayload
                                | AmazonS3ConfigKey::Client(_)
                        )
                    {
                        cfg.vended_allowlisted.push((config_key, value.to_string()));
                    }
                }
            }
        }
        cfg
    }

    /// Returns the active environment endpoint with precedence
    /// `AWS_ENDPOINT_URL_S3 > AWS_ENDPOINT_URL > AWS_ENDPOINT`.
    fn effective_endpoint(&self) -> Option<&str> {
        self.endpoint_url_s3
            .as_deref()
            .or(self.endpoint_url.as_deref())
            .or(self.endpoint.as_deref())
    }

    /// Returns the active environment region with precedence
    /// `AWS_REGION > AWS_DEFAULT_REGION`.
    fn effective_region(&self) -> Option<&str> {
        self.region.as_deref().or(self.default_region.as_deref())
    }

    fn virtual_hosted_style(&self) -> object_store::Result<Option<bool>> {
        self.virtual_hosted_style
            .as_deref()
            .map(parse_env_bool)
            .transpose()
    }

    fn s3_express(&self) -> object_store::Result<bool> {
        Ok(self
            .s3_express
            .as_deref()
            .map(parse_env_bool)
            .transpose()?
            .unwrap_or(false))
    }

    /// Classifies the active environment endpoint as [`EndpointAddressing::BucketAddressed`]
    /// only when `AWS_VIRTUAL_HOSTED_STYLE_REQUEST=true`, and [`EndpointAddressing::Service`]
    /// otherwise.
    fn endpoint_spec(&self) -> object_store::Result<Option<EndpointSpec>> {
        let env_vh = self.virtual_hosted_style()?.unwrap_or(false);
        Ok(self.endpoint_spec_with_virtual_hosted(env_vh))
    }

    /// Classifies the active environment endpoint as [`EndpointAddressing::BucketAddressed`]
    /// when `virtual_hosted` is `true`, and [`EndpointAddressing::Service`] otherwise.
    fn endpoint_spec_with_virtual_hosted(&self, virtual_hosted: bool) -> Option<EndpointSpec> {
        let url = self.effective_endpoint()?;
        let addressing = if virtual_hosted {
            EndpointAddressing::BucketAddressed
        } else {
            EndpointAddressing::Service
        };
        Some(EndpointSpec {
            url: url.to_string(),
            addressing,
        })
    }
}

async fn default_aws_config() -> &'static SdkConfig {
    DEFAULT_AWS_CONFIG
        .get_or_init(|| aws_config::defaults(BehaviorVersion::latest()).load())
        .await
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
        if !regions.contains_key(bucket)
            && regions.len() >= MAX_CACHED_BUCKET_REGIONS
            && let Some(evict) = regions.keys().next().cloned()
        {
            regions.remove(&evict);
        }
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

fn build_vended_s3_builder(
    env: &EnvS3Config,
    credentials: AwsCredentialProvider,
) -> AmazonS3Builder {
    let mut builder = AmazonS3Builder::new();
    for (key, value) in &env.vended_allowlisted {
        builder = builder.with_config(*key, value);
    }
    builder
        .with_credentials(credentials)
        .with_skip_signature(false)
}

fn apply_custom_s3_endpoint(
    builder: AmazonS3Builder,
    bucket: &str,
    raw_url: &str,
    region: Option<&str>,
    path_style_access: Option<bool>,
) -> object_store::Result<AmazonS3Builder> {
    let spec = EndpointSpec {
        url: raw_url.to_string(),
        addressing: EndpointAddressing::Service,
    };
    let requested_vh = !path_style_access.unwrap_or(true);
    let resolved = resolve_endpoint_addressing(&spec, bucket, requested_vh)?;
    // The region of the environment is not for this custom storage.
    let region = region.filter(|r| !r.is_empty()).unwrap_or("us-east-1");
    // Override both `Endpoint` and `S3Endpoint` because `AmazonS3Builder::build`
    // gives `AWS_ENDPOINT_URL_S3` (`S3Endpoint`) precedence over `Endpoint`.
    Ok(builder
        .with_endpoint(resolved.url.as_str())
        .with_config(AmazonS3ConfigKey::S3Endpoint, resolved.url.as_str())
        .with_allow_http(resolved.is_http)
        .with_virtual_hosted_style_request(resolved.virtual_hosted)
        .with_s3_express(false)
        .with_region(region))
}

fn apply_endpoint_and_addressing(
    mut builder: AmazonS3Builder,
    bucket: &str,
    active_endpoint: Option<&EndpointSpec>,
    requested_virtual_hosted: bool,
) -> object_store::Result<(AmazonS3Builder, bool)> {
    match active_endpoint {
        Some(spec) => {
            let resolved = resolve_endpoint_addressing(spec, bucket, requested_virtual_hosted)?;
            builder = builder
                .with_endpoint(resolved.url.as_str())
                .with_config(AmazonS3ConfigKey::S3Endpoint, resolved.url.as_str())
                .with_virtual_hosted_style_request(resolved.virtual_hosted);
            Ok((builder, resolved.virtual_hosted))
        }
        None => {
            // Standard AWS S3 uses HTTPS wildcard certs (`*.s3[.<region>].amazonaws.com`),
            // so dotted bucket names always fall back to path-style addressing.
            let effective_vh = requested_virtual_hosted && !bucket.contains('.');
            builder = builder.with_virtual_hosted_style_request(effective_vh);
            Ok((builder, effective_vh))
        }
    }
}

/// Creates an S3 object store using ambient environment settings and credentials.
pub async fn get_s3_object_store(url: &Url) -> object_store::Result<AmazonS3> {
    debug!("Creating ambient S3 object store for url: {url}");
    let env = EnvS3Config::from_env();
    let mut builder = AmazonS3Builder::from_env();
    let config = default_aws_config().await;
    if let Some(provider) = config.credentials_provider() {
        let cache = config
            .identity_cache()
            .unwrap_or_else(|| IdentityCache::lazy().build());
        let credentials = S3CredentialProvider::try_new(provider, cache)?;
        builder = builder.with_credentials(Arc::new(credentials));
    }

    let parsed_url = parse_s3_url_info(url)?;
    if parsed_url.allow_http {
        builder = builder.with_allow_http(true);
    }
    if parsed_url.s3_express {
        builder = builder.with_s3_express(true);
    }

    let bucket = parsed_url
        .bucket
        .as_deref()
        .or(env.bucket.as_deref())
        .filter(|b| !b.is_empty())
        .ok_or_else(|| object_store::Error::Generic {
            store: "S3",
            source: Box::new(plan_datafusion_err!(
                "S3 bucket name must be specified in url: {url}"
            )),
        })?;
    builder = builder.with_bucket_name(bucket);

    let env_endpoint = env.endpoint_spec()?;
    let active_endpoint = parsed_url.endpoint.as_ref().or(env_endpoint.as_ref());
    let requested_vh = parsed_url
        .virtual_hosted_style
        .or(env.virtual_hosted_style()?)
        .unwrap_or(false);
    let (mut builder, effective_vh) =
        apply_endpoint_and_addressing(builder, bucket, active_endpoint, requested_vh)?;

    let url_region = parsed_url.region.as_deref().filter(|r| !r.is_empty());
    let env_region = env.effective_region();
    let config_region = config
        .region()
        .map(|r| r.as_ref())
        .filter(|r| !r.is_empty());
    let configured_region = url_region.or(env_region).or(config_region);
    let has_custom_endpoint = active_endpoint.is_some();
    let s3_express = parsed_url.s3_express || env.s3_express()?;
    let should_discover =
        should_resolve_bucket_region_info(url, &parsed_url, has_custom_endpoint, s3_express)
            || (configured_region.is_none() && !has_custom_endpoint && url.scheme() != "oss");

    if should_discover {
        let region =
            discover_bucket_region(url, bucket, configured_region, effective_vh, None).await?;
        builder = builder.with_region(region);
    } else if let Some(region) = configured_region {
        debug!("S3 object store bucket: {bucket} using configured region: {region}");
        builder = builder.with_region(region);
    }

    builder.build()
}

/// Creates an S3 object store using explicit vended credentials, isolated from
/// ambient AWS secrets, encryption headers, request-payer, checksum, bucket, and
/// skip-signature settings.
pub(crate) async fn get_s3_object_store_with_vended_credentials(
    url: &Url,
    credentials: AwsCredentialProvider,
    regions: Option<&BucketRegions>,
    endpoint: Option<&S3Endpoint>,
) -> object_store::Result<AmazonS3> {
    debug!("Creating vended S3 object store for url: {url}");
    let env = EnvS3Config::from_env();
    let mut builder = build_vended_s3_builder(&env, credentials);

    let parsed_url = parse_s3_url_info(url)?;
    if parsed_url.allow_http {
        builder = builder.with_allow_http(true);
    }
    if parsed_url.s3_express {
        builder = builder.with_s3_express(true);
    }

    let bucket = parsed_url
        .bucket
        .as_deref()
        .filter(|b| !b.is_empty())
        .ok_or_else(|| object_store::Error::Generic {
            store: "S3",
            source: Box::new(plan_datafusion_err!(
                "S3 bucket name must be specified in url: {url}"
            )),
        })?;
    builder = builder.with_bucket_name(bucket);

    if let Some(ep) = endpoint
        && let Some(raw_url) = ep.url.as_deref()
    {
        return apply_custom_s3_endpoint(
            builder,
            bucket,
            raw_url,
            ep.region.as_deref(),
            ep.path_style_access,
        )?
        .build();
    }

    let env_vh = env.virtual_hosted_style()?;
    let requested_vh = endpoint
        .and_then(|e| e.path_style_access)
        .map(|path_style| !path_style)
        .or(parsed_url.virtual_hosted_style)
        .or(env_vh)
        .unwrap_or(false);
    // Only treat the environment endpoint as already bucket-addressed when both the
    // environment paired it with `AWS_VIRTUAL_HOSTED_STYLE_REQUEST=true` and virtual-hosted
    // addressing remains active after applying explicit catalog `s3.path-style-access`.
    let env_endpoint =
        env.endpoint_spec_with_virtual_hosted(env_vh.unwrap_or(false) && requested_vh);
    let active_endpoint = parsed_url.endpoint.as_ref().or(env_endpoint.as_ref());
    let (mut builder, effective_vh) =
        apply_endpoint_and_addressing(builder, bucket, active_endpoint, requested_vh)?;

    // Honor a region hint from vended credentials even when no custom endpoint URL is set.
    if let Some(region) = endpoint
        .and_then(|e| e.region.as_deref())
        .filter(|r| !r.is_empty())
    {
        debug!("S3 object store bucket: {bucket} using explicit credential region: {region}");
        return builder.with_region(region).build();
    }

    let explicit_region = parsed_url
        .region
        .as_deref()
        .filter(|r| !r.is_empty())
        .or_else(|| env.effective_region());
    let configured_region = match explicit_region {
        Some(region) => Some(region.to_string()),
        None => default_aws_config()
            .await
            .region()
            .map(|r| r.to_string())
            .filter(|r| !r.is_empty()),
    };

    let has_custom_endpoint = active_endpoint.is_some();
    let should_discover =
        should_resolve_bucket_region_info(
            url,
            &parsed_url,
            has_custom_endpoint,
            parsed_url.s3_express,
        ) || (configured_region.is_none() && !has_custom_endpoint && url.scheme() != "oss");

    if should_discover {
        let region = discover_bucket_region(
            url,
            bucket,
            configured_region.as_deref(),
            effective_vh,
            regions,
        )
        .await?;
        builder = builder.with_region(region);
    } else if let Some(region) = configured_region {
        debug!("S3 object store bucket: {bucket} using configured region: {region}");
        builder = builder.with_region(region);
    }

    builder.build()
}

/// Creates an S3 object store for a catalog-specified S3-compatible endpoint
/// accessed with ambient environment credentials (`StorageCredential::S3Environment`).
pub(crate) async fn get_s3_object_store_for_endpoint_with_env_credentials(
    url: &Url,
    endpoint: &S3EnvironmentEndpoint,
) -> object_store::Result<AmazonS3> {
    debug!("Creating S3Environment object store for url: {url}");
    let mut builder = AmazonS3Builder::from_env();
    let config = default_aws_config().await;
    if let Some(provider) = config.credentials_provider() {
        let cache = config
            .identity_cache()
            .unwrap_or_else(|| IdentityCache::lazy().build());
        let credentials = S3CredentialProvider::try_new(provider, cache)?
            .with_endpoint_without_credentials(&endpoint.url);
        builder = builder.with_credentials(Arc::new(credentials));
    }

    let parsed_url = parse_s3_url_info(url)?;
    let bucket = parsed_url
        .bucket
        .as_deref()
        .filter(|b| !b.is_empty())
        .ok_or_else(|| object_store::Error::Generic {
            store: "S3",
            source: Box::new(plan_datafusion_err!(
                "S3 bucket name must be specified in url: {url}"
            )),
        })?;
    builder = builder.with_bucket_name(bucket);

    apply_custom_s3_endpoint(
        builder,
        bucket,
        &endpoint.url,
        endpoint.region.as_deref(),
        endpoint.path_style_access,
    )?
    .build()
}

/// Validates an S3-compatible endpoint URL, requiring `http` or `https` with a host
/// and rejecting embedded userinfo, query parameters, and fragments.
pub(crate) fn validate_s3_endpoint_url(raw: &str) -> object_store::Result<Url> {
    S3Endpoint::validate_url(raw).map_err(|reason| object_store::Error::Generic {
        store: "S3",
        source: Box::new(plan_datafusion_err!("{reason}")),
    })
}

/// Resolves the effective endpoint URL and `virtual_hosted_style_request` flag for
/// an explicit [`EndpointSpec`].
///
/// - [`EndpointAddressing::BucketAddressed`] endpoints already embed the bucket in
///   their host, so they are always kept verbatim with `virtual_hosted = true` (even
///   when `requested_virtual_hosted` is `false`, preventing bucket doubling).
/// - [`EndpointAddressing::Service`] endpoints prepend `{bucket}.` when
///   `requested_virtual_hosted` is `true`, falling back to path-style for empty
///   buckets, IP-literal hosts, endpoints with a non-empty sub-path (preserving
///   SigV4/`Host` semantics), and HTTPS endpoints with dotted bucket names.
fn resolve_endpoint_addressing(
    spec: &EndpointSpec,
    bucket: &str,
    requested_virtual_hosted: bool,
) -> object_store::Result<ResolvedEndpoint> {
    let parsed = validate_s3_endpoint_url(&spec.url)?;
    let is_http = parsed.scheme() == "http";
    let base_url = parsed.as_str().trim_end_matches('/').to_string();

    match spec.addressing {
        EndpointAddressing::BucketAddressed => Ok(ResolvedEndpoint {
            url: base_url,
            virtual_hosted: true,
            is_http,
        }),
        EndpointAddressing::Service => {
            if !requested_virtual_hosted
                || bucket.is_empty()
                || !matches!(parsed.path(), "" | "/")
                || (parsed.scheme() == "https" && bucket.contains('.'))
            {
                return Ok(ResolvedEndpoint {
                    url: base_url,
                    virtual_hosted: false,
                    is_http,
                });
            }
            match parsed.host() {
                Some(url::Host::Domain(domain)) => {
                    let mut rewritten = parsed.clone();
                    let new_host = format!("{bucket}.{domain}");
                    if rewritten.set_host(Some(&new_host)).is_err() {
                        return Ok(ResolvedEndpoint {
                            url: base_url,
                            virtual_hosted: false,
                            is_http,
                        });
                    }
                    Ok(ResolvedEndpoint {
                        url: rewritten.as_str().trim_end_matches('/').to_string(),
                        virtual_hosted: true,
                        is_http,
                    })
                }
                Some(url::Host::Ipv4(_) | url::Host::Ipv6(_)) | None => Ok(ResolvedEndpoint {
                    url: base_url,
                    virtual_hosted: false,
                    is_http,
                }),
            }
        }
    }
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

/// Applies safe [`ClientOptions`] parsed from `(key, value)` pairs whose keys
/// start with `env_prefix` (for example `"AWS_"`, `"AZURE_"`, or `"GOOGLE_"`).
pub(crate) fn apply_client_options_with_prefix<I, K, V>(
    mut options: ClientOptions,
    env_prefix: &str,
    vars: I,
) -> ClientOptions
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    for (key, value) in vars {
        let key = key.as_ref();
        if let Some(rest) = key.strip_prefix(env_prefix)
            && let Ok(config_key) = rest.to_ascii_lowercase().parse()
        {
            options = options.with_config(config_key, value.as_ref());
        }
    }
    options
}

pub(crate) fn apply_env_client_options(options: ClientOptions, env_prefix: &str) -> ClientOptions {
    apply_client_options_with_prefix(
        options,
        env_prefix,
        std::env::vars_os()
            .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?))),
    )
}

fn client_options_from_env() -> ClientOptions {
    apply_env_client_options(ClientOptions::new(), "AWS_")
}

#[cfg(test)]
fn parse_client_options<I, K, V>(vars: I) -> ClientOptions
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<str>,
    V: AsRef<str>,
{
    apply_client_options_with_prefix(ClientOptions::new(), "AWS_", vars)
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
fn should_resolve_bucket_region_info(
    url: &Url,
    parsed_url: &ParsedS3Url,
    has_custom_endpoint: bool,
    s3_express: bool,
) -> bool {
    url.scheme() != "oss"
        && parsed_url.region.is_none()
        && parsed_url.endpoint.is_none()
        && !has_custom_endpoint
        && !s3_express
}

fn parse_aws_s3_service_host(lower_service: &str) -> Option<(Option<&str>, bool)> {
    let (prefix, is_cn) = lower_service
        .strip_suffix(".amazonaws.com")
        .map(|p| (p, false))
        .or_else(|| {
            lower_service
                .strip_suffix(".amazonaws.com.cn")
                .map(|p| (p, true))
        })?;
    let parts: Vec<&str> = prefix.split('.').collect();
    match parts.as_slice() {
        ["s3"] => Some((None, is_cn)),
        ["s3-accelerate"] | ["s3-accelerate", "dualstack"] => Some((None, true)),
        [s3_dash] => {
            let region = s3_dash.strip_prefix("s3-")?;
            (!region.is_empty() && region != "fips").then_some((Some(region), is_cn))
        }
        ["s3", region] if !region.is_empty() && *region != "s3" => Some((Some(*region), is_cn)),
        ["s3", "dualstack" | "fips", region] if !region.is_empty() => Some((Some(*region), true)),
        ["s3", "fips", "dualstack", region] | ["s3", "dualstack", "fips", region]
            if !region.is_empty() =>
        {
            Some((Some(*region), true))
        }
        ["s3-fips", region] | ["s3-fips", "dualstack", region] if !region.is_empty() => {
            Some((Some(*region), true))
        }
        _ => None,
    }
}

fn extract_aws_s3_virtual_hosted<'a>(
    raw_host: &'a str,
    lower_host: &'a str,
) -> Option<(&'a str, Option<&'a str>, bool)> {
    for (idx, _) in lower_host.rmatch_indices(".s3") {
        let bucket = raw_host.get(..idx)?;
        let service = lower_host.get(idx.saturating_add(1)..)?;
        if !bucket.is_empty()
            && let Some((region, needs_endpoint)) = parse_aws_s3_service_host(service)
        {
            return Some((bucket, region, needs_endpoint));
        }
    }
    None
}

fn extract_aws_s3_express_virtual_hosted<'a>(
    raw_host: &'a str,
    lower_host: &'a str,
) -> Option<(&'a str, &'a str, bool)> {
    let (prefix, is_cn) = lower_host
        .strip_suffix(".amazonaws.com")
        .map(|p| (p, false))
        .or_else(|| {
            lower_host
                .strip_suffix(".amazonaws.com.cn")
                .map(|p| (p, true))
        })?;
    let mut rparts = prefix.rsplitn(3, '.');
    let (Some(region), Some(zone), Some(bucket_lower)) =
        (rparts.next(), rparts.next(), rparts.next())
    else {
        return None;
    };
    if region.is_empty()
        || bucket_lower.is_empty()
        || !(zone.starts_with("s3express-") || zone.ends_with("--x-s3"))
    {
        return None;
    }
    Some((raw_host.get(..bucket_lower.len())?, region, is_cn))
}

fn parse_s3_url_info(url: &Url) -> object_store::Result<ParsedS3Url> {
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

    let mut parsed = ParsedS3Url {
        bucket: None,
        region: None,
        endpoint: None,
        virtual_hosted_style: None,
        allow_http: false,
        s3_express: false,
    };

    match scheme {
        "s3" | "s3a" | "s3n" | "oss" => {
            parsed.bucket = Some(host.to_string());
            if let Some(bucket_prefix) = host.strip_suffix("--x-s3")
                && let Some(_bucket_az) = bucket_prefix.rsplit_once("--")
            {
                parsed.s3_express = true;
            }
        }
        "http" | "https" => {
            if scheme == "http" {
                parsed.allow_http = true;
            }
            let lower = host.to_ascii_lowercase();
            let has_port = url.port().is_some();
            let endpoint = || url[..url::Position::BeforePath].to_string();
            let non_empty_first_seg = first_path_segment.filter(|s| !s.is_empty());

            if let Some((region, needs_endpoint)) = parse_aws_s3_service_host(&lower) {
                parsed.region = region.map(str::to_string);
                if let Some(bucket) = non_empty_first_seg {
                    parsed.bucket = Some(bucket.to_string());
                    parsed.virtual_hosted_style = Some(false);
                }
                if needs_endpoint || has_port {
                    parsed.endpoint = Some(EndpointSpec {
                        url: endpoint(),
                        addressing: EndpointAddressing::Service,
                    });
                }
            } else if let Some((bucket, region, needs_endpoint)) =
                extract_aws_s3_virtual_hosted(host, &lower)
            {
                parsed.bucket = Some(bucket.to_string());
                parsed.region = region.map(str::to_string);
                parsed.virtual_hosted_style = Some(true);
                if needs_endpoint || has_port {
                    parsed.endpoint = Some(EndpointSpec {
                        url: endpoint(),
                        addressing: EndpointAddressing::BucketAddressed,
                    });
                }
            } else if let Some((bucket, region, is_cn)) =
                extract_aws_s3_express_virtual_hosted(host, &lower)
            {
                parsed.bucket = Some(bucket.to_string());
                parsed.region = Some(region.to_string());
                parsed.s3_express = true;
                if is_cn || has_port {
                    parsed.endpoint = Some(EndpointSpec {
                        url: endpoint(),
                        addressing: EndpointAddressing::BucketAddressed,
                    });
                }
            } else if let Some(prefix) = lower.strip_suffix(".r2.cloudflarestorage.com")
                && !prefix.is_empty()
            {
                parsed.region = Some("auto".to_string());
                if let Some(dot_idx) = prefix.rfind('.') {
                    let bucket = host.get(..dot_idx).unwrap_or_default();
                    let acct = prefix.get(dot_idx.saturating_add(1)..).unwrap_or_default();
                    if bucket.is_empty() || acct.is_empty() {
                        return Err(object_store::Error::Generic {
                            store: "S3",
                            source: Box::new(plan_datafusion_err!(
                                "URL did not match any known pattern for scheme: {url}"
                            )),
                        });
                    }
                    parsed.bucket = Some(bucket.to_string());
                    parsed.endpoint = Some(EndpointSpec {
                        url: endpoint(),
                        addressing: EndpointAddressing::BucketAddressed,
                    });
                    parsed.virtual_hosted_style = Some(true);
                } else {
                    parsed.endpoint = Some(EndpointSpec {
                        url: endpoint(),
                        addressing: EndpointAddressing::Service,
                    });
                    if let Some(bucket) = non_empty_first_seg {
                        parsed.bucket = Some(bucket.to_string());
                    }
                }
            } else if let Some(region) = lower
                .strip_prefix("s3.oss-")
                .and_then(|rest| rest.strip_suffix(".aliyuncs.com"))
                .filter(|r| !r.is_empty() && !r.contains('.'))
            {
                parsed.region = Some(region.to_string());
                parsed.endpoint = Some(EndpointSpec {
                    url: endpoint(),
                    addressing: EndpointAddressing::Service,
                });
                parsed.virtual_hosted_style = Some(false);
                if let Some(bucket) = non_empty_first_seg {
                    parsed.bucket = Some(bucket.to_string());
                }
            } else if let Some((idx, region_start)) = lower
                .rfind(".s3.oss-")
                .map(|i| (i, i.saturating_add(".s3.oss-".len())))
                .or_else(|| {
                    lower
                        .rfind(".oss-")
                        .map(|i| (i, i.saturating_add(".oss-".len())))
                })
                && let Some(bucket) = host.get(..idx).filter(|b| !b.is_empty())
                && let Some(region) = lower
                    .get(region_start..)
                    .and_then(|rest| rest.strip_suffix(".aliyuncs.com"))
                    .filter(|r| !r.is_empty() && !r.contains('.'))
            {
                parsed.bucket = Some(bucket.to_string());
                parsed.region = Some(region.to_string());
                parsed.endpoint = Some(EndpointSpec {
                    url: endpoint(),
                    addressing: EndpointAddressing::BucketAddressed,
                });
                parsed.virtual_hosted_style = Some(true);
            } else {
                return Err(object_store::Error::Generic {
                    store: "S3",
                    source: Box::new(plan_datafusion_err!(
                        "URL did not match any known pattern for scheme: {url}"
                    )),
                });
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
    }

    Ok(parsed)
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
            let parsed = parse_s3_url_info(&url).unwrap();
            assert_eq!(
                should_resolve_bucket_region_info(
                    &url,
                    &parsed,
                    parsed.endpoint.is_some(),
                    parsed.s3_express,
                ),
                discover,
                "url: {raw_url}",
            );
        }

        let url = Url::parse("s3://bucket/path").unwrap();
        let parsed = parse_s3_url_info(&url).unwrap();
        assert!(!should_resolve_bucket_region_info(
            &url,
            &parsed,
            true,
            parsed.s3_express,
        ));
        assert!(!should_resolve_bucket_region_info(
            &url, &parsed, false, true
        ));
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

    #[test]
    fn parse_oss_url_sets_bucket() {
        let url = Url::parse("oss://bucket/path/to/data").unwrap();
        let parsed = parse_s3_url_info(&url).unwrap();

        assert_eq!(parsed.bucket.as_deref(), Some("bucket"));
    }

    #[test]
    fn parse_aliyun_oss_virtual_hosted_endpoint() {
        let url =
            Url::parse("https://bucket.s3.oss-cn-hangzhou.aliyuncs.com:9443/path/to/data").unwrap();
        let parsed = parse_s3_url_info(&url).unwrap();

        assert_eq!(parsed.bucket.as_deref(), Some("bucket"));
        assert_eq!(parsed.region.as_deref(), Some("cn-hangzhou"));
        assert_eq!(
            parsed.endpoint,
            Some(EndpointSpec {
                url: "https://bucket.s3.oss-cn-hangzhou.aliyuncs.com:9443".to_string(),
                addressing: EndpointAddressing::BucketAddressed,
            })
        );
        assert_eq!(parsed.virtual_hosted_style, Some(true));
    }

    #[test]
    fn parse_aliyun_oss_path_style_endpoint() {
        let url =
            Url::parse("https://s3.oss-cn-hangzhou.aliyuncs.com:9443/bucket/path/to/data").unwrap();
        let parsed = parse_s3_url_info(&url).unwrap();

        assert_eq!(parsed.bucket.as_deref(), Some("bucket"));
        assert_eq!(parsed.region.as_deref(), Some("cn-hangzhou"));
        assert_eq!(
            parsed.endpoint,
            Some(EndpointSpec {
                url: "https://s3.oss-cn-hangzhou.aliyuncs.com:9443".to_string(),
                addressing: EndpointAddressing::Service,
            })
        );
        assert_eq!(parsed.virtual_hosted_style, Some(false));
    }

    #[tokio::test]
    async fn s3_region_without_custom_endpoint_is_honored_without_discovery() {
        use object_store::StaticCredentialProvider;

        let url = Url::parse("s3://nonexistent-bucket-for-region-hint/table").unwrap();
        let endpoint = S3Endpoint {
            url: None,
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
            get_s3_object_store_with_vended_credentials(&url, credentials, None, Some(&endpoint))
                .await;
        assert!(store.is_ok(), "{store:?}");
    }

    #[tokio::test]
    async fn s3_without_custom_endpoint_honors_path_style_access() {
        use object_store::StaticCredentialProvider;

        let url = Url::parse("s3://nonexistent-bucket-path-style/table").unwrap();
        for path_style_access in [Some(false), Some(true), None] {
            let endpoint = S3Endpoint {
                url: None,
                region: Some("us-west-2".to_string()),
                path_style_access,
            };
            let credentials = Arc::new(StaticCredentialProvider::new(AwsCredential {
                key_id: "vended-key".to_string(),
                secret_key: "secret".to_string(),
                token: None,
            }));
            let store = get_s3_object_store_with_vended_credentials(
                &url,
                credentials,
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
    fn resolve_endpoint_addressing_respects_origin_subpath_ip_and_dotted_https() {
        // Service endpoints prepend `{bucket}.` when virtual-hosted is requested,
        // even if the leftmost domain label happens to equal the bucket name.
        for (raw, bucket, expected_url, expected_vh) in [
            (
                "http://data.corp.internal:9000",
                "data",
                "http://data.data.corp.internal:9000",
                true,
            ),
            (
                "http://icebergdata.localhost:9000/",
                "icebergdata",
                "http://icebergdata.icebergdata.localhost:9000",
                true,
            ),
            // Non-empty sub-path falls back to path-style (SigV4/Host rule).
            (
                "http://s3.example.com:9000/minio",
                "my-bucket",
                "http://s3.example.com:9000/minio",
                false,
            ),
            (
                "https://s3.example.com/prefix/v1/",
                "my-bucket",
                "https://s3.example.com/prefix/v1",
                false,
            ),
            // IP literals fall back to path-style.
            (
                "http://127.0.0.1:9000",
                "my-bucket",
                "http://127.0.0.1:9000",
                false,
            ),
            // HTTPS with dotted bucket name falls back to path-style to avoid wildcard TLS mismatch.
            (
                "https://s3.example.com",
                "my.dotted.bucket",
                "https://s3.example.com",
                false,
            ),
            // Plain HTTP with dotted bucket name still prepends `{bucket}.`.
            (
                "http://s3.example.com:9000",
                "my.dotted.bucket",
                "http://my.dotted.bucket.s3.example.com:9000",
                true,
            ),
        ] {
            let spec = EndpointSpec {
                url: raw.to_string(),
                addressing: EndpointAddressing::Service,
            };
            let resolved = resolve_endpoint_addressing(&spec, bucket, true).unwrap();
            assert_eq!(
                (resolved.url.as_str(), resolved.virtual_hosted),
                (expected_url, expected_vh),
                "raw={raw}, bucket={bucket}"
            );
        }

        // BucketAddressed endpoints are never double-prefixed and never double the bucket
        // even when `path_style_access=true` (`requested_virtual_hosted=false`).
        for requested_vh in [true, false] {
            let spec = EndpointSpec {
                url: "https://my-bucket.s3.oss-cn-hangzhou.aliyuncs.com".to_string(),
                addressing: EndpointAddressing::BucketAddressed,
            };
            let resolved = resolve_endpoint_addressing(&spec, "my-bucket", requested_vh).unwrap();
            assert_eq!(
                resolved.url,
                "https://my-bucket.s3.oss-cn-hangzhou.aliyuncs.com"
            );
            assert!(resolved.virtual_hosted);
        }

        // Invalid env/custom endpoint URLs surface an error instead of being silently ignored.
        let invalid = EndpointSpec {
            url: "ftp://bad-scheme.example.com".to_string(),
            addressing: EndpointAddressing::Service,
        };
        assert!(resolve_endpoint_addressing(&invalid, "my-bucket", true).is_err());
    }

    #[test]
    fn env_s3_config_enforces_precedence_and_vended_isolation() {
        use object_store::StaticCredentialProvider;

        // Precedence: AWS_ENDPOINT_URL_S3 > AWS_ENDPOINT_URL > AWS_ENDPOINT,
        // and BucketAddressed iff AWS_VIRTUAL_HOSTED_STYLE_REQUEST=true.
        let cfg = EnvS3Config::from_vars([
            ("AWS_ENDPOINT", "http://legacy:9000"),
            ("AWS_ENDPOINT_URL", "http://generic:9000"),
            ("AWS_ENDPOINT_URL_S3", "http://s3-specific:9000"),
            ("AWS_DEFAULT_REGION", "us-east-1"),
            ("AWS_REGION", "eu-central-1"),
            ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "true"),
        ]);
        assert_eq!(cfg.effective_endpoint(), Some("http://s3-specific:9000"));
        assert_eq!(cfg.effective_region(), Some("eu-central-1"));
        assert_eq!(
            cfg.endpoint_spec().unwrap(),
            Some(EndpointSpec {
                url: "http://s3-specific:9000".to_string(),
                addressing: EndpointAddressing::BucketAddressed,
            })
        );
        assert_eq!(
            cfg.endpoint_spec_with_virtual_hosted(false),
            Some(EndpointSpec {
                url: "http://s3-specific:9000".to_string(),
                addressing: EndpointAddressing::Service,
            })
        );

        let service_cfg = EnvS3Config::from_vars([
            ("AWS_ENDPOINT", "http://legacy:9000"),
            ("AWS_ENDPOINT_URL", "http://generic:9000"),
            ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false"),
        ]);
        assert_eq!(
            service_cfg.endpoint_spec().unwrap(),
            Some(EndpointSpec {
                url: "http://generic:9000".to_string(),
                addressing: EndpointAddressing::Service,
            })
        );

        // Vended builder allowlists safe non-secret keys while blocking ambient secrets,
        // encryption headers, request payer, checksum, bucket, and skip-signature.
        let isolated_env = EnvS3Config::from_vars([
            ("AWS_ACCESS_KEY_ID", "ambient-key"),
            ("AWS_SECRET_ACCESS_KEY", "ambient-secret"),
            ("AWS_SESSION_TOKEN", "ambient-token"),
            ("AWS_SERVER_SIDE_ENCRYPTION", "aws:kms"),
            ("AWS_SSE_KMS_KEY_ID", "arn:aws:kms:us-east-1:123:key/abc"),
            ("AWS_REQUEST_PAYER", "requester"),
            ("AWS_CHECKSUM_ALGORITHM", "sha256"),
            ("AWS_BUCKET", "ambient-bucket"),
            ("AWS_SKIP_SIGNATURE", "true"),
            ("AWS_DISABLE_BULK_DELETE", "true"),
            ("AWS_CONDITIONAL_PUT", "disabled"),
            ("AWS_COPY_IF_NOT_EXISTS", "multipart"),
            ("AWS_DISABLE_TAGGING", "true"),
            ("AWS_UNSIGNED_PAYLOAD", "true"),
            ("AWS_TIMEOUT", "30s"),
        ]);
        let creds = Arc::new(StaticCredentialProvider::new(AwsCredential {
            key_id: "vended-key".to_string(),
            secret_key: "vended-secret".to_string(),
            token: None,
        }));
        let builder = build_vended_s3_builder(&isolated_env, creds);

        assert_eq!(
            builder.get_config_value(&AmazonS3ConfigKey::AccessKeyId),
            None
        );
        assert_eq!(
            builder.get_config_value(&AmazonS3ConfigKey::SecretAccessKey),
            None
        );
        assert_eq!(builder.get_config_value(&AmazonS3ConfigKey::Token), None);
        let sse_key: AmazonS3ConfigKey = "aws_server_side_encryption".parse().unwrap();
        let kms_key: AmazonS3ConfigKey = "aws_sse_kms_key_id".parse().unwrap();
        assert_eq!(builder.get_config_value(&sse_key), None);
        assert_eq!(builder.get_config_value(&kms_key), None);
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::RequestPayer)
                .as_deref(),
            Some("false")
        );
        assert_eq!(builder.get_config_value(&AmazonS3ConfigKey::Checksum), None);
        assert_eq!(builder.get_config_value(&AmazonS3ConfigKey::Bucket), None);
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::SkipSignature)
                .as_deref(),
            Some("false")
        );
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::DisableBulkDelete)
                .as_deref(),
            Some("true")
        );
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::ConditionalPut)
                .as_deref(),
            Some("disabled")
        );
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::CopyIfNotExists)
                .as_deref(),
            Some("multipart")
        );
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::DisableTagging)
                .as_deref(),
            Some("true")
        );
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::UnsignedPayload)
                .as_deref(),
            Some("true")
        );
        assert_eq!(
            builder
                .get_config_value(&AmazonS3ConfigKey::Client(ClientConfigKey::Timeout))
                .as_deref(),
            Some("30s")
        );
    }

    #[test]
    fn endpoint_without_credentials_error_preserves_source_chain() {
        let inner = std::io::Error::new(std::io::ErrorKind::NotFound, "no aws credentials");
        let err = EndpointWithoutCredentialsError {
            endpoint: "http://127.0.0.1:9000".to_string(),
            source: Box::new(inner),
        };
        let source = std::error::Error::source(&err).unwrap();
        let io_source = source.downcast_ref::<std::io::Error>().unwrap();
        assert_eq!(io_source.kind(), std::io::ErrorKind::NotFound);
        assert!(err.to_string().contains("http://127.0.0.1:9000"));
        assert!(err.to_string().contains("no aws credentials"));
    }

    #[test]
    fn bucket_regions_cache_is_bounded() {
        let cache = BucketRegions::default();
        for i in 0..(MAX_CACHED_BUCKET_REGIONS + 32) {
            cache.set(&format!("bucket-{i}"), "us-east-1");
        }
        let regions = cache.0.lock().unwrap();
        assert_eq!(regions.len(), MAX_CACHED_BUCKET_REGIONS);
    }
}
