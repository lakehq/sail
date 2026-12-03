// SPDX-License-Identifier: Apache-2.0

use std::ffi::OsString;
use std::fmt::Formatter;
use std::sync::Arc;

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
    resolve_bucket_region,
};
use object_store::{ClientOptions, CredentialProvider};
use tokio::sync::OnceCell;
use url::Url;

use crate::s3::endpoint::{Hosts, Kind, aws_endpoint, aws_hosts, parse_bool, valid};
use crate::s3::lookup::Plan;
use crate::s3::region::{Config, RegionConnector, Target};

mod endpoint;
mod lookup;
mod region;

static DEFAULT_AWS_CONFIG: OnceCell<SdkConfig> = OnceCell::const_new();

#[derive(Debug)]
struct IdentityDataError;

impl std::fmt::Display for IdentityDataError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "IdentityDataError")
    }
}

impl std::error::Error for IdentityDataError {}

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
        })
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
                source: e,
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

pub async fn get_s3_object_store(url: &Url) -> object_store::Result<AmazonS3> {
    debug!("Creating S3 object store for url: {url}");
    let config = DEFAULT_AWS_CONFIG
        .get_or_init(|| aws_config::defaults(BehaviorVersion::latest()).load())
        .await;
    let credentials = match config.credentials_provider() {
        Some(provider) => {
            let cache = config
                .identity_cache()
                .unwrap_or_else(|| IdentityCache::lazy().build());
            let credentials = S3CredentialProvider::try_new(provider, cache)?;
            Some(Arc::new(credentials) as AwsCredentialProvider)
        }
        None => None,
    };
    let builder = parse_s3_url(AmazonS3Builder::from_env(), url)?;

    if is_s3_express(&builder)? {
        return express_store(builder, url, config, credentials).await;
    }
    let sdk_region = config.region().map(ToString::to_string);
    let fallback = fallback_options(std::env::vars_os());
    build_store(builder, url, sdk_region, credentials, aws_hosts, fallback)
}

fn generic_error(message: String) -> object_store::Error {
    object_store::Error::Generic {
        store: "S3",
        source: message.into(),
    }
}

fn bucket_name(builder: &AmazonS3Builder, url: &Url) -> object_store::Result<String> {
    builder
        .get_config_value(&AmazonS3ConfigKey::Bucket)
        .ok_or_else(|| object_store::Error::Generic {
            store: "S3",
            source: Box::new(plan_datafusion_err!(
                "S3 bucket name must be specified in url: {url}"
            )),
        })
}

/// Whether `object_store` builds an S3 Express store, whose region handling is unchanged.
fn is_s3_express(builder: &AmazonS3Builder) -> object_store::Result<bool> {
    let value = builder.get_config_value(&AmazonS3ConfigKey::S3Express);
    value.map_or(Ok(false), |value| parse_bool(&value))
}

/// Build the S3 store of an S3 Express bucket, with the region lookup of `object_store`.
async fn express_store(
    mut builder: AmazonS3Builder,
    url: &Url,
    config: &SdkConfig,
    credentials: Option<AwsCredentialProvider>,
) -> object_store::Result<AmazonS3> {
    if let Some(credentials) = credentials {
        builder = builder.with_credentials(credentials);
    }
    let bucket = bucket_name(&builder, url)?;
    let region = builder.get_config_value(&AmazonS3ConfigKey::Region);
    debug!("S3 object store bucket: {bucket} region from builder: {region:?}");

    if should_resolve_bucket_region(&builder, url)? {
        debug!("Resolving S3 bucket region for url: {url} bucket: {bucket}");
        let region = resolve_bucket_region(bucket.as_str(), &ClientOptions::default()).await?;
        debug!("S3 object store bucket: {bucket} resolved region: {region}");
        builder = builder.with_region(region);
    } else if region.is_none_or(|r| r.is_empty()) {
        let region = match config.region() {
            Some(region) if !region.as_ref().is_empty() => region.to_string(),
            _ => {
                debug!("Resolving S3 bucket region for url: {url} bucket: {bucket}");
                resolve_bucket_region(bucket.as_str(), &ClientOptions::default()).await?
            }
        };
        debug!("S3 object store bucket: {bucket} resolved region: {region}");
        builder = builder.with_region(region);
    }

    builder.build()
}

/// Build the S3 store of an ordinary bucket. No request is sent.
///
/// The store sends its requests to the configured region, or to the configured endpoint,
/// and its HTTP client follows the region that S3 reports for the bucket.
/// `hosts` returns the endpoints of the bucket for its name and its addressing style.
fn build_store(
    builder: AmazonS3Builder,
    url: &Url,
    sdk_region: Option<String>,
    credentials: Option<AwsCredentialProvider>,
    hosts: impl FnOnce(&str, bool) -> Hosts,
    fallback: Option<ClientOptions>,
) -> object_store::Result<AmazonS3> {
    let config = region_config(&builder, url, sdk_region, credentials, hosts, fallback)?;
    let Target { region, endpoint } = config.start.clone();
    builder
        // This is the endpoint setting that takes precedence in `object_store`.
        .with_config(AmazonS3ConfigKey::S3Endpoint, endpoint)
        .with_region(region)
        .with_credentials(Arc::clone(&config.credentials))
        .with_http_connector(RegionConnector::new(config))
        .build()
}

/// Determine how the S3 store handles the region of the bucket.
///
/// The store is fixed if an endpoint is configured or the URL names a region.
/// The configured region is the region of the builder, or else the region of the AWS
/// configuration of the process, such as the region of the AWS profile.
fn region_config(
    builder: &AmazonS3Builder,
    url: &Url,
    sdk_region: Option<String>,
    credentials: Option<AwsCredentialProvider>,
    hosts: impl FnOnce(&str, bool) -> Hosts,
    fallback: Option<ClientOptions>,
) -> object_store::Result<Config> {
    let get = |key| {
        let value: Option<String> = builder.get_config_value(&key);
        value.filter(|value| !value.is_empty())
    };
    let bucket = bucket_name(builder, url)?;
    let virtual_hosted = match get(AmazonS3ConfigKey::VirtualHostedStyleRequest) {
        Some(value) => parse_bool(&value)?,
        None => false,
    };
    // Parse without environment settings to distinguish a URL's region from the
    // process default, which may belong to compute rather than this bucket.
    let url_region = parse_s3_url(AmazonS3Builder::new(), url)?
        .get_config_value(&AmazonS3ConfigKey::Region)
        .filter(|region| !region.is_empty());
    let given = get(AmazonS3ConfigKey::S3Endpoint).or_else(|| get(AmazonS3ConfigKey::Endpoint));
    let kind = if given.is_some() || url_region.is_some() {
        Kind::Fixed
    } else {
        Kind::Derived
    };

    let candidates = [get(AmazonS3ConfigKey::Region), sdk_region];
    let mut candidates = candidates.into_iter().flatten().filter_map(|region| {
        let region = match kind {
            // The region becomes a part of the host name.
            Kind::Derived => region.trim_ascii().to_ascii_lowercase(),
            Kind::Fixed => region,
        };
        if !region.is_empty() && !valid(kind, &region) {
            warn!("Ignoring the configured S3 region {region:?}: not a valid region name");
        }
        valid(kind, &region).then_some(region)
    });
    let configured = candidates.next();
    debug!("S3 object store bucket: {bucket} kind: {kind:?} configured region: {configured:?}");

    let hosts = hosts(&bucket, virtual_hosted);
    let region = configured.clone();
    let region = region.unwrap_or_else(|| "us-east-1".to_string());
    let endpoint = match (kind, given) {
        (Kind::Derived, _) => (hosts.endpoint)(&region),
        (Kind::Fixed, Some(given)) => given,
        // The URL names the region: the host that `object_store` forms for it.
        (Kind::Fixed, None) => aws_endpoint(&bucket, virtual_hosted, &region, "amazonaws.com"),
    };
    let plan = match kind {
        Kind::Fixed => Plan::fixed(&endpoint, &bucket, virtual_hosted),
        Kind::Derived => {
            let fallback = fallback.is_some();
            Plan::derived(
                configured.as_deref(),
                &hosts,
                &bucket,
                virtual_hosted,
                fallback,
            )
        }
    };
    let credentials = credentials
        .ok_or_else(|| generic_error("AWS credentials provider is not configured".to_string()))?;
    Ok(Config {
        kind,
        guessed: configured.is_none(),
        start: Target { region, endpoint },
        bucket,
        hosts,
        credentials,
        fallback,
        plan,
    })
}

/// Build the options of the fallback HTTP client that looks up bucket regions.
/// The lookup uses the HTTP client of the S3 store, which has the `AWS_*` client settings
/// of the environment, such as the proxy, the timeouts and the certificates. If there are
/// such settings, the global endpoint is asked once more with the default options, which
/// is the lookup of `object_store`, so that the settings cannot fail a lookup that
/// succeeds without them. Returns [`None`] if the environment has no such settings.
fn fallback_options(vars: impl IntoIterator<Item = (OsString, OsString)>) -> Option<ClientOptions> {
    let client_setting = |(key, _): &(OsString, OsString)| {
        key.to_str().is_some_and(|key| {
            key.starts_with("AWS_")
                && matches!(
                    key.to_ascii_lowercase().parse(),
                    Ok(AmazonS3ConfigKey::Client(_))
                )
        })
    };
    vars.into_iter()
        .any(|var| client_setting(&var))
        .then(ClientOptions::default)
}

/// Discover ordinary AWS bucket regions without overriding explicit URL or endpoint settings.
fn should_resolve_bucket_region(
    builder: &AmazonS3Builder,
    url: &Url,
) -> object_store::Result<bool> {
    // Parse without environment settings to distinguish a URL's region from the
    // process default, which may belong to compute rather than this bucket.
    let url_builder = parse_s3_url(AmazonS3Builder::new(), url)?;
    Ok(url.scheme() != "oss"
        && url_builder
            .get_config_value(&AmazonS3ConfigKey::Region)
            .is_none()
        && url_builder
            .get_config_value(&AmazonS3ConfigKey::Endpoint)
            .is_none()
        && builder
            .get_config_value(&AmazonS3ConfigKey::Endpoint)
            .is_none_or(|endpoint| endpoint.is_empty())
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
        "s3" | "s3a" | "oss" => {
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
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::Ordering::SeqCst;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::time::Duration;

    use aws_sigv4::http_request::{
        PayloadChecksumKind, PercentEncodingMode, SignableBody, SignableRequest, SigningSettings,
        UriPathNormalizationMode, sign,
    };
    use aws_sigv4::sign::v4;
    use chrono::NaiveDateTime;
    use object_store::path::Path;
    use object_store::{BackoffConfig, ObjectStoreExt, PutPayload, RetryConfig};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::Semaphore;
    use tonic::codegen::Bytes;

    use super::*;

    /// Bucket discovery ignores process regions while preserving explicit storage settings.
    #[test]
    fn bucket_region_discovery_preserves_explicit_configuration() {
        for (raw_url, discover) in [
            ("s3://bucket/path", true),
            ("s3a://bucket/path", true),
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

    /// A request that a test listener received.
    #[derive(Debug, Clone)]
    struct Seen {
        method: String,
        target: String,
        headers: Vec<(String, String)>,
        body: usize,
    }

    impl Seen {
        fn header(&self, name: &str) -> Option<&str> {
            let header = self.headers.iter().find(|(key, _)| key == name);
            header.map(|(_, value)| value.as_str())
        }
    }

    /// The answer of a test listener. A status of [`CLOSE`] closes the connection instead.
    #[derive(Debug, Clone, Default)]
    struct Reply {
        status: u16,
        region: Option<&'static str>,
        /// Leave out `x-amz-request-id`, as an answer that does not come from S3.
        bare: bool,
        /// Wait for a permit before answering.
        gate: Option<Arc<Semaphore>>,
    }

    const CLOSE: u16 = 0;

    fn reply(status: u16) -> Reply {
        Reply {
            status,
            ..Reply::default()
        }
    }

    impl Reply {
        fn region(mut self, region: &'static str) -> Self {
            self.region = Some(region);
            self
        }

        fn bare(mut self) -> Self {
            self.bare = true;
            self
        }

        fn gate(mut self, gate: &Arc<Semaphore>) -> Self {
            self.gate = Some(Arc::clone(gate));
            self
        }
    }

    /// A local plain-HTTP listener that answers each request with the reply of its handler.
    /// The handler gets the request and the number of requests before it.
    struct Server {
        url: String,
        seen: Arc<Mutex<Vec<Seen>>>,
    }

    impl Server {
        async fn start(handler: impl Fn(&Seen, usize) -> Reply + Send + Sync + 'static) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            let seen = Arc::new(Mutex::new(vec![]));
            let (handler, log) = (Arc::new(handler), Arc::clone(&seen));
            tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    tokio::spawn(serve(socket, Arc::clone(&handler), Arc::clone(&log)));
                }
            });
            Self { url, seen }
        }

        /// A listener that answers every request with the same reply.
        async fn always(reply: Reply) -> Self {
            Self::start(move |_, _| reply.clone()).await
        }

        fn seen(&self) -> Vec<Seen> {
            self.seen.lock().unwrap().clone()
        }

        /// The methods of the requests that the listener received, in order.
        fn methods(&self) -> String {
            let methods = self.seen().into_iter().map(|request| request.method);
            methods.collect::<Vec<_>>().join(" ")
        }

        async fn wait_for(&self, count: usize) {
            while self.seen().len() < count {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }

    async fn serve(
        mut socket: TcpStream,
        handler: Arc<impl Fn(&Seen, usize) -> Reply>,
        seen: Arc<Mutex<Vec<Seen>>>,
    ) {
        let mut buffer: Vec<u8> = vec![];
        let mut chunk = vec![0; 65536];
        loop {
            let position = |buffer: &[u8]| buffer.windows(4).position(|w| w == b"\r\n\r\n");
            let mut length = None;
            let request = loop {
                if let Some(end) = position(&buffer) {
                    let head = String::from_utf8_lossy(&buffer[..end]).to_string();
                    let mut lines = head.lines();
                    let mut first = lines.next().unwrap().split(' ');
                    let (method, target) = (first.next().unwrap(), first.next().unwrap());
                    let headers = lines.filter_map(|line| line.split_once(": "));
                    let request = Seen {
                        method: method.to_string(),
                        target: target.to_string(),
                        headers: headers
                            .map(|(key, value)| (key.to_ascii_lowercase(), value.to_string()))
                            .collect(),
                        body: 0,
                    };
                    let body = request.header("content-length");
                    let body = *length.get_or_insert(body.map_or(0, |x| x.parse().unwrap()));
                    if buffer.len() >= end + 4 + body {
                        buffer.drain(..end + 4 + body);
                        break Seen { body, ..request };
                    }
                }
                match socket.read(&mut chunk).await {
                    Ok(0) | Err(_) => return,
                    Ok(n) => buffer.extend_from_slice(&chunk[..n]),
                }
            };
            let index = {
                let mut seen = seen.lock().unwrap();
                seen.push(request.clone());
                seen.len() - 1
            };
            let reply = handler(&request, index);
            if let Some(gate) = &reply.gate {
                gate.acquire().await.unwrap().forget();
            }
            if reply.status == CLOSE {
                return;
            }
            let body = match (request.method.as_str(), reply.status) {
                ("GET", 200) => "data",
                ("POST", 200) => "<DeleteResult><Deleted><Key>key</Key></Deleted></DeleteResult>",
                _ => "",
            };
            let mut head = format!(
                "HTTP/1.1 {} Test\r\ncontent-length: {}\r\netag: \"etag\"\r\n\
                last-modified: Wed, 02 Dec 2026 00:00:00 GMT\r\n",
                reply.status,
                body.len()
            );
            if !reply.bare {
                head += "x-amz-request-id: test\r\n";
            }
            if let Some(region) = reply.region {
                head += &format!("x-amz-bucket-region: {region}\r\n");
            }
            let response = format!("{head}\r\n{body}");
            if socket.write_all(response.as_bytes()).await.is_err() {
                return;
            }
        }
    }

    #[derive(Debug)]
    struct TestCredentials {
        token: Option<&'static str>,
        /// The number of credentials that the provider returns before it fails.
        remaining: AtomicUsize,
    }

    fn credentials(token: Option<&'static str>, count: usize) -> AwsCredentialProvider {
        let remaining = AtomicUsize::new(count);
        Arc::new(TestCredentials { token, remaining })
    }

    #[async_trait]
    impl CredentialProvider for TestCredentials {
        type Credential = AwsCredential;

        async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
            if self.remaining.load(SeqCst) == 0 {
                return Err(generic_error("no credentials are left".to_string()));
            }
            self.remaining.fetch_sub(1, SeqCst);
            Ok(Arc::new(AwsCredential {
                key_id: "AKIAIOSFODNN7EXAMPLE".to_string(),
                secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
                token: self.token.map(ToString::to_string),
            }))
        }
    }

    /// The settings of a test store. The store retries a request twice, without a delay.
    fn test_builder() -> AmazonS3Builder {
        AmazonS3Builder::new()
            .with_allow_http(true)
            .with_retry(RetryConfig {
                backoff: BackoffConfig {
                    init_backoff: Duration::from_millis(1),
                    max_backoff: Duration::from_millis(1),
                    base: 2.,
                },
                max_retries: 2,
                retry_timeout: Duration::from_secs(60),
            })
    }

    /// The endpoints of a derived test store: a listener for each region and the global
    /// listener. Every other region has an endpoint that refuses connections.
    fn hosts(
        regions: &[(&str, &Server)],
        global: &Server,
    ) -> impl FnOnce(&str, bool) -> Hosts + use<> {
        let regions = regions
            .iter()
            .map(|(region, server)| (region.to_string(), server.url.clone()));
        let regions: HashMap<_, _> = regions.collect();
        let global_bucket_url = format!("{}/bucket", global.url);
        move |_, _| Hosts {
            endpoint: Arc::new(move |region| {
                let url = regions.get(region).cloned();
                url.unwrap_or_else(|| "http://127.0.0.1:1".to_string())
            }),
            global_bucket_url,
        }
    }

    fn store_with(
        builder: AmazonS3Builder,
        region: Option<&str>,
        hosts: impl FnOnce(&str, bool) -> Hosts,
        credentials: AwsCredentialProvider,
        fallback: bool,
    ) -> AmazonS3 {
        let url = Url::parse("s3://bucket/").unwrap();
        let mut builder = parse_s3_url(builder, &url).unwrap();
        if let Some(region) = region {
            builder = builder.with_region(region);
        }
        let fallback = fallback.then(|| ClientOptions::new().with_allow_http(true));
        build_store(builder, &url, None, Some(credentials), hosts, fallback).unwrap()
    }

    /// Builds a store whose endpoint follows the region, with a configured region or without.
    fn derived(region: Option<&str>, hosts: impl FnOnce(&str, bool) -> Hosts) -> AmazonS3 {
        store_with(
            test_builder(),
            region,
            hosts,
            credentials(None, usize::MAX),
            false,
        )
    }

    /// Builds a store with a configured endpoint, with a configured region or without.
    fn fixed(server: &Server, region: Option<&str>) -> AmazonS3 {
        let builder = test_builder().with_endpoint(&server.url);
        store_with(
            builder,
            region,
            aws_hosts,
            credentials(None, usize::MAX),
            false,
        )
    }

    fn key() -> Path {
        Path::from("key")
    }

    /// Returns "ok", or the kind of the error with its text.
    fn text<T>(result: object_store::Result<T>) -> String {
        match result {
            Ok(_) => "ok".to_string(),
            Err(e @ object_store::Error::NotFound { .. }) => format!("NotFound: {e}"),
            Err(e @ object_store::Error::PermissionDenied { .. }) => {
                format!("PermissionDenied: {e}")
            }
            Err(e @ object_store::Error::Generic { .. }) => format!("Generic: {e}"),
            Err(e) => format!("Other: {e}"),
        }
    }

    async fn get(store: &AmazonS3) -> String {
        text(store.get(&key()).await)
    }

    /// The region that the request was signed for.
    fn signed_region(request: &Seen) -> &str {
        let authorization = request.header("authorization").unwrap();
        authorization.split('/').nth(2).unwrap()
    }

    #[tokio::test]
    async fn request_in_the_region_of_the_bucket_is_sent_once() {
        let east = Server::always(reply(200)).await;
        let global = Server::always(reply(CLOSE)).await;
        let store = derived(Some("us-east-1"), hosts(&[("us-east-1", &east)], &global));
        assert_eq!(get(&store).await, "ok");
        assert_eq!(get(&store).await, "ok");
        assert_eq!(east.methods(), "GET GET");
        assert_eq!(east.seen()[0].target, "/bucket/key");
        assert_eq!(global.methods(), "");
    }

    /// A status of 403 or 404 from the configured region tells nothing about a bucket in
    /// another region, so the region is confirmed once before the status is returned.
    #[tokio::test]
    async fn first_error_status_is_returned_after_the_region_is_confirmed() {
        for (status, error) in [(404, "NotFound"), (403, "PermissionDenied")] {
            // S3 answers a request for a bucket without a signature with the region.
            let east = Server::start(move |request, _| match request.method.as_str() {
                "HEAD" => reply(403).region("us-east-1"),
                _ => reply(status),
            })
            .await;
            let global = Server::always(reply(CLOSE)).await;
            let store = derived(Some("us-east-1"), hosts(&[("us-east-1", &east)], &global));
            for _ in 0..2 {
                let result = get(&store).await;
                assert!(result.starts_with(error), "{result}");
            }
            assert_eq!(east.methods(), "GET HEAD GET", "status: {status}");
            assert_eq!(global.methods(), "");
        }
    }

    #[tokio::test]
    async fn missing_bucket_is_reported_until_it_exists() {
        let exists = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&exists);
        let east = Server::start(move |_, _| match flag.load(SeqCst) {
            true => reply(200),
            false => reply(404),
        })
        .await;
        let global = Server::always(reply(404)).await;
        let gov = Server::always(reply(200).region("us-gov-west-1")).await;
        let regions = [
            ("us-east-1", &east),
            ("us-gov-west-1", &gov),
            ("us-gov-east-1", &gov),
        ];
        let store = derived(Some("us-east-1"), hosts(&regions, &global));
        let error = get(&store).await;
        assert!(
            error.starts_with("Generic") && error.ends_with("Bucket 'bucket' not found"),
            "{error}"
        );
        // The error is not retried, and a store with a commercial region never asks GovCloud.
        assert_eq!(east.methods(), "GET HEAD");
        assert_eq!(global.methods(), "HEAD");
        assert_eq!(gov.methods(), "");
        exists.store(true, SeqCst);
        assert_eq!(get(&store).await, "ok");
        assert_eq!(get(&store).await, "ok");
        assert_eq!(east.methods(), "GET HEAD GET GET");
    }

    /// A lookup that cannot tell where the bucket is fails the request with an error that
    /// is retried, and the status of the configured region is never returned.
    #[tokio::test]
    async fn failed_lookup_is_retried_and_names_each_endpoint() {
        let east = Server::always(reply(404)).await;
        let global = Server::always(reply(CLOSE)).await;
        let store = derived(Some("us-east-1"), hosts(&[("us-east-1", &east)], &global));
        let error = get(&store).await;
        assert!(error.starts_with("Generic"), "{error}");
        assert!(
            error.contains("Could not determine the region of S3 bucket 'bucket'"),
            "{error}"
        );
        assert!(
            error.contains(&format!("{}/bucket: bucket not found", east.url)),
            "{error}"
        );
        assert!(
            error.contains(&format!("{}/bucket: ", global.url)),
            "{error}"
        );
        assert_eq!(east.methods(), "GET HEAD GET HEAD GET HEAD");
        assert_eq!(global.methods(), "HEAD HEAD HEAD");
    }

    /// A success is returned even if nothing tells that it comes from the region of the bucket.
    #[tokio::test]
    async fn success_is_returned_when_the_lookup_fails() {
        let east = Server::start(|request, _| match request.method.as_str() {
            "HEAD" => reply(CLOSE),
            _ => reply(200).bare(),
        })
        .await;
        let store = derived(Some("us-east-1"), hosts(&[("us-east-1", &east)], &east));
        assert_eq!(get(&store).await, "ok");
        assert_eq!(east.methods(), "GET HEAD HEAD");
    }

    #[tokio::test]
    async fn request_follows_the_region_that_s3_reports() {
        for status in [301, 302, 307, 400] {
            let east = Server::always(reply(status).region("eu-west-1")).await;
            let west = Server::always(reply(200)).await;
            let global = Server::always(reply(CLOSE)).await;
            let regions = [("us-east-1", &east), ("eu-west-1", &west)];
            let store = derived(Some("us-east-1"), hosts(&regions, &global));
            assert_eq!(get(&store).await, "ok");
            assert_eq!(get(&store).await, "ok");
            assert_eq!(east.methods(), "GET", "status: {status}");
            assert_eq!(west.methods(), "GET GET", "status: {status}");
            assert_eq!(global.methods(), "");
            assert_eq!(signed_region(&east.seen()[0]), "us-east-1");
            assert!(
                west.seen()
                    .iter()
                    .all(|request| signed_region(request) == "eu-west-1")
            );
        }
    }

    #[tokio::test]
    async fn resolved_store_follows_a_later_redirect() {
        let east = Server::start(|_, index| match index {
            0 => reply(200),
            _ => reply(301).region("eu-west-1"),
        })
        .await;
        let west = Server::always(reply(200)).await;
        let regions = [("us-east-1", &east), ("eu-west-1", &west)];
        let store = derived(Some("us-east-1"), hosts(&regions, &west));
        for _ in 0..3 {
            assert_eq!(get(&store).await, "ok");
        }
        assert_eq!(east.methods(), "GET GET");
        assert_eq!(west.methods(), "GET GET");
    }

    #[tokio::test]
    async fn unavailable_configured_region_asks_the_global_endpoint() {
        // The configured region answers with a status that is retried, or not at all.
        for status in [503, CLOSE] {
            let east = Server::start(move |request, _| match request.method.as_str() {
                "HEAD" => reply(CLOSE),
                _ => reply(status),
            })
            .await;
            let west = Server::always(reply(200)).await;
            let global = Server::always(reply(200).region("eu-west-1")).await;
            let regions = [("us-east-1", &east), ("eu-west-1", &west)];
            let store = derived(Some("us-east-1"), hosts(&regions, &global));
            assert_eq!(get(&store).await, "ok");
            assert_eq!(get(&store).await, "ok");
            assert_eq!(east.methods(), "GET HEAD", "status: {status}");
            assert_eq!(global.methods(), "HEAD");
            assert_eq!(west.methods(), "GET GET");
        }
        // Without a region from the lookup, the status reaches the retries of `object_store`.
        let east = Server::always(reply(503)).await;
        let store = derived(Some("us-east-1"), hosts(&[("us-east-1", &east)], &east));
        let error = get(&store).await;
        assert!(
            error.contains("503") && !error.contains("Could not determine"),
            "{error}"
        );
        assert_eq!(east.seen().iter().filter(|x| x.method == "GET").count(), 3);
    }

    #[tokio::test]
    async fn store_without_a_region_asks_the_global_endpoint_first() {
        let east = Server::always(reply(200)).await;
        let west = Server::always(reply(200)).await;
        let global = Server::always(reply(200).region("eu-west-1")).await;
        let regions = [("us-east-1", &east), ("eu-west-1", &west)];
        let store = derived(None, hosts(&regions, &global));
        assert_eq!(get(&store).await, "ok");
        assert_eq!(get(&store).await, "ok");
        assert_eq!(global.methods(), "HEAD");
        assert_eq!(west.methods(), "GET GET");
        assert_eq!(east.methods(), "");
    }

    /// A store without a region looks in AWS GovCloud (US) only when S3 reports that the
    /// bucket does not exist in the commercial partition.
    #[tokio::test]
    async fn store_without_a_region_looks_in_gov_cloud_after_the_commercial_partition() {
        let named = reply(301).region("us-gov-east-1");
        for (global_reply, west_reply, east_reply, expected, global_heads, gov_heads) in [
            (
                reply(CLOSE),
                named.clone(),
                reply(200),
                "Could not determine the region",
                3,
                (0, 0),
            ),
            (
                reply(404).bare(),
                named.clone(),
                reply(200),
                "Could not determine the region",
                3,
                (0, 0),
            ),
            (
                reply(404),
                reply(404),
                reply(200),
                "Bucket 'bucket' not found",
                1,
                (1, 0),
            ),
            (
                reply(404),
                reply(CLOSE),
                reply(CLOSE),
                "Bucket 'bucket' not found",
                1,
                (1, 1),
            ),
            (
                reply(404),
                reply(503),
                reply(404),
                "Bucket 'bucket' not found",
                1,
                (1, 1),
            ),
            (reply(404), named.clone(), reply(200), "ok", 1, (1, 0)),
        ] {
            let case = format!("{global_reply:?} {west_reply:?} {east_reply:?}");
            let commercial = Server::always(reply(200)).await;
            let global = Server::always(global_reply).await;
            let gov_west = Server::always(west_reply).await;
            let gov_east = Server::always(east_reply).await;
            let regions = [
                ("us-east-1", &commercial),
                ("us-gov-west-1", &gov_west),
                ("us-gov-east-1", &gov_east),
            ];
            let store = derived(None, hosts(&regions, &global));
            let result = get(&store).await;
            assert!(result.contains(expected), "{case}: {result}");
            let heads =
                |server: &Server| server.seen().iter().filter(|x| x.method == "HEAD").count();
            assert_eq!(heads(&global), global_heads, "{case}");
            assert_eq!((heads(&gov_west), heads(&gov_east)), gov_heads, "{case}");
            // Nothing is sent with the guessed region, and the data request goes to the
            // region that GovCloud named.
            assert_eq!(commercial.methods(), "", "{case}");
            assert!(!gov_west.methods().contains("GET"), "{case}");
            let data = if expected == "ok" { "GET" } else { "" };
            assert_eq!(
                gov_east.methods().replace("HEAD", "").trim(),
                data,
                "{case}"
            );
        }
    }

    /// The fallback client asks the global endpoint once more in the same lookup.
    #[tokio::test]
    async fn fallback_client_asks_the_global_endpoint_again() {
        for (fallback, gets) in [(true, "GET"), (false, "GET GET")] {
            let east = Server::start(|request, _| match request.method.as_str() {
                "HEAD" => reply(CLOSE),
                _ => reply(404),
            })
            .await;
            let global = Server::start(|_, index| match index {
                0 => reply(503),
                _ => reply(200).region("us-east-1"),
            })
            .await;
            let hosts = hosts(&[("us-east-1", &east)], &global);
            let credentials = credentials(None, usize::MAX);
            let store = store_with(
                test_builder(),
                Some("us-east-1"),
                hosts,
                credentials,
                fallback,
            );
            assert!(get(&store).await.starts_with("NotFound"));
            assert_eq!(global.methods(), "HEAD HEAD");
            assert_eq!(
                east.methods()
                    .replace("HEAD", "")
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" "),
                gets
            );
        }
    }

    /// An unresolved store sends no body: the region is looked up before the first upload.
    #[tokio::test]
    async fn first_upload_is_sent_once_to_the_region_of_the_bucket() {
        let east = Server::always(reply(301).region("eu-west-1")).await;
        let west = Server::always(reply(200)).await;
        let global = Server::always(reply(CLOSE)).await;
        let regions = [("us-east-1", &east), ("eu-west-1", &west)];
        let store = derived(Some("us-east-1"), hosts(&regions, &global));
        let payload =
            PutPayload::from_iter([Bytes::from_static(b"multi"), Bytes::from_static(b"chunk")]);
        assert_eq!(text(store.put(&key(), payload).await), "ok");
        assert_eq!(east.methods(), "HEAD");
        assert_eq!(west.methods(), "PUT");
        assert_eq!(west.seen()[0].body, 10);
        assert_eq!(global.methods(), "");

        // A request without a body is sent at once, as a read.
        let east = Server::always(reply(200)).await;
        let store = derived(Some("us-east-1"), hosts(&[("us-east-1", &east)], &global));
        assert_eq!(text(store.put(&key(), PutPayload::new()).await), "ok");
        assert_eq!(east.methods(), "PUT");

        // No body is sent anywhere when the lookup fails.
        let east = Server::always(reply(CLOSE)).await;
        let store = derived(Some("us-east-1"), hosts(&[("us-east-1", &east)], &global));
        let error = text(store.put(&key(), PutPayload::from_static(b"data")).await);
        assert!(error.contains("Could not determine the region"), "{error}");
        assert_eq!(east.methods(), "HEAD HEAD HEAD");
        assert_eq!(global.methods(), "HEAD HEAD HEAD");
    }

    /// A store with a GovCloud region uses the commercial bucket of the same name when its
    /// partition reports no such bucket or cannot be reached, and then stays there.
    #[tokio::test]
    async fn gov_cloud_store_falls_back_to_the_commercial_partition() {
        for (configured, own_reply, order) in [
            (
                "us-gov-west-1",
                404,
                vec!["us-gov-west-1 GET", "us-gov-west-1 HEAD"],
            ),
            (
                "us-gov-east-1",
                CLOSE,
                vec![
                    "us-gov-east-1 GET",
                    "us-gov-east-1 HEAD",
                    "us-gov-west-1 HEAD",
                ],
            ),
        ] {
            let log = Arc::new(Mutex::new(vec![]));
            let recovered = Arc::new(AtomicBool::new(false));
            let gov = |region: &'static str| {
                let (log, recovered) = (Arc::clone(&log), Arc::clone(&recovered));
                Server::start(move |request, _| {
                    log.lock()
                        .unwrap()
                        .push(format!("{region} {}", request.method));
                    match recovered.load(SeqCst) {
                        true => reply(200),
                        false => reply(own_reply),
                    }
                })
            };
            let (gov_west, gov_east) = (gov("us-gov-west-1").await, gov("us-gov-east-1").await);
            let commercial = Server::always(reply(200)).await;
            let global = Server::always(reply(200).region("us-east-2")).await;
            let regions = [
                ("us-gov-west-1", &gov_west),
                ("us-gov-east-1", &gov_east),
                ("us-east-2", &commercial),
            ];
            let store = derived(Some(configured), hosts(&regions, &global));
            assert_eq!(get(&store).await, "ok");
            recovered.store(true, SeqCst);
            assert_eq!(get(&store).await, "ok");
            assert_eq!(*log.lock().unwrap(), order, "configured: {configured}");
            assert_eq!(global.methods(), "HEAD");
            assert_eq!(commercial.methods(), "GET GET");
        }
    }

    /// "Not found" is not the verdict while the partition of the configured region is
    /// silent. A partition that answers "not found" lets the commercial verdict stand.
    #[tokio::test]
    async fn missing_bucket_of_another_partition() {
        for (region, own_reply, expected, own_requests) in [
            ("us-gov-west-1", CLOSE, "Could not determine the region", 4),
            ("cn-north-1", 404, "Bucket 'bucket' not found", 2),
        ] {
            // The data request is answered, and the lookup requests are answered or not.
            let own = Server::start(move |request, _| match request.method.as_str() {
                "HEAD" => reply(own_reply),
                _ => reply(404),
            })
            .await;
            let stand_in = Server::always(reply(own_reply)).await;
            let global = Server::always(reply(404)).await;
            let gov = Server::always(reply(200).region("us-gov-west-1")).await;
            let mut regions = vec![(region, &own), ("us-gov-east-1", &stand_in)];
            if region.starts_with("cn-") {
                regions.extend([("cn-northwest-1", &stand_in), ("us-gov-west-1", &gov)]);
            }
            let store = store_with(
                test_builder().with_retry(RetryConfig {
                    max_retries: 1,
                    ..RetryConfig::default()
                }),
                Some(region),
                hosts(&regions, &global),
                credentials(None, usize::MAX),
                false,
            );
            let error = get(&store).await;
            assert!(
                error.starts_with("Generic") && error.contains(expected),
                "{error}"
            );
            assert_eq!(own.seen().len(), own_requests, "region: {region}");
            assert_eq!(gov.methods(), "");
        }
    }

    /// Concurrent first requests share one lookup and its result.
    #[tokio::test]
    async fn concurrent_requests_share_one_lookup() {
        for (head, expected) in [
            (reply(200).region("us-east-1"), "NotFound"),
            (reply(CLOSE), "Generic"),
        ] {
            let gate = Arc::new(Semaphore::new(0));
            let held = head.gate(&gate);
            let east = Server::start(move |request, _| match request.method.as_str() {
                "HEAD" => held.clone(),
                _ => reply(404),
            })
            .await;
            let global = Server::always(reply(CLOSE)).await;
            let builder = test_builder().with_retry(RetryConfig {
                max_retries: 0,
                ..RetryConfig::default()
            });
            let hosts = hosts(&[("us-east-1", &east)], &global);
            let credentials = credentials(None, usize::MAX);
            let store = Arc::new(store_with(
                builder,
                Some("us-east-1"),
                hosts,
                credentials,
                false,
            ));
            let tasks = (0..32).map(|_| {
                let store = Arc::clone(&store);
                tokio::spawn(async move { get(&store).await })
            });
            let tasks = tasks.collect::<Vec<_>>();
            // All requests have their answer and wait for the one lookup.
            east.wait_for(33).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
            gate.add_permits(1);
            for task in tasks {
                let result = task.await.unwrap();
                assert!(result.starts_with(expected), "{result}");
            }
            assert_eq!(east.seen().iter().filter(|x| x.method == "HEAD").count(), 1);
            let global_heads = if expected == "Generic" { "HEAD" } else { "" };
            assert_eq!(global.methods(), global_heads);
        }
    }

    /// An answer from a target that the store has left is not returned: a 404 from GovCloud
    /// would read as an absent object of the commercial bucket.
    #[tokio::test]
    async fn answer_from_a_target_that_the_store_left_is_not_returned() {
        let gate = Arc::new(Semaphore::new(0));
        let held = reply(404).gate(&gate);
        let gov = Server::start(move |request, _| match request.target.as_str() {
            "/bucket/held" => held.clone(),
            _ => reply(404),
        })
        .await;
        let commercial = Server::always(reply(200)).await;
        let global = Server::always(reply(200).region("us-east-2")).await;
        let regions = [("us-gov-west-1", &gov), ("us-east-2", &commercial)];
        let store = Arc::new(derived(Some("us-gov-west-1"), hosts(&regions, &global)));
        let task = {
            let store = Arc::clone(&store);
            tokio::spawn(async move { text(store.get(&Path::from("held")).await) })
        };
        gov.wait_for(1).await;
        assert_eq!(get(&store).await, "ok");
        gate.add_permits(1);
        assert_eq!(task.await.unwrap(), "ok");
        assert_eq!(gov.methods(), "GET GET HEAD");
        assert_eq!(commercial.methods(), "GET GET");
    }

    #[tokio::test]
    async fn abandoned_lookup_is_started_again() {
        let gate = Arc::new(Semaphore::new(0));
        let held = reply(200).gate(&gate);
        let east = Server::start(
            move |request, index| match (request.method.as_str(), index) {
                ("HEAD", 1) => held.clone(),
                ("HEAD", _) => reply(200).region("us-east-1"),
                _ => reply(404),
            },
        )
        .await;
        let store = derived(Some("us-east-1"), hosts(&[("us-east-1", &east)], &east));
        let abandoned = tokio::time::timeout(Duration::from_millis(200), get(&store)).await;
        assert!(abandoned.is_err());
        assert!(get(&store).await.starts_with("NotFound"));
        assert_eq!(east.methods(), "GET HEAD GET HEAD");
    }

    #[tokio::test]
    async fn failed_signature_sends_no_request() {
        let east = Server::always(reply(301).region("eu-west-1")).await;
        let west = Server::always(reply(200)).await;
        let regions = [("us-east-1", &east), ("eu-west-1", &west)];
        let store = store_with(
            test_builder(),
            Some("us-east-1"),
            hosts(&regions, &west),
            credentials(None, 1),
            false,
        );
        let error = get(&store).await;
        let expected = "Could not sign the request for region 'eu-west-1'";
        assert!(
            error.starts_with("Generic") && error.contains(expected),
            "{error}"
        );
        assert_eq!(east.methods(), "GET");
        assert_eq!(west.methods(), "");
    }

    /// A fixed endpoint that rejects the region of the signature is asked for the region
    /// name, and the request is signed again for the same endpoint.
    #[tokio::test]
    async fn fixed_endpoint_names_the_region_to_sign_with() {
        // The rejection names the region, or a lookup at the endpoint does.
        for (rejection, methods) in [
            (reply(400).region("RegionOne"), "GET GET GET"),
            (reply(400), "GET HEAD GET GET"),
        ] {
            let server = Server::start(move |request, _| match request.method.as_str() {
                "HEAD" => reply(200).region("RegionOne"),
                _ if signed_region(request) == "RegionOne" => reply(200),
                _ => rejection.clone(),
            })
            .await;
            let store = fixed(&server, Some("us-east-1"));
            assert_eq!(get(&store).await, "ok");
            assert_eq!(get(&store).await, "ok");
            assert_eq!(server.methods(), methods);
        }
    }

    #[tokio::test]
    async fn fixed_endpoint_reports_a_bucket_in_another_region() {
        let server = Server::always(reply(301).region("eu-west-1")).await;
        let store = fixed(&server, Some("us-east-1"));
        let error = get(&store).await;
        let expected = format!(
            "The endpoint '{}' answered with a redirect and reports that S3 bucket 'bucket' is in region 'eu-west-1'",
            server.url
        );
        assert!(
            error.starts_with("Generic") && error.contains(&expected),
            "{error}"
        );
        assert_eq!(server.methods(), "GET");

        // A redirect that names no other region is returned as it is, after one lookup.
        let server = Server::always(reply(301).region("us-east-1")).await;
        let store = fixed(&server, Some("us-east-1"));
        let error = get(&store).await;
        assert!(!error.contains("reports that S3 bucket"), "{error}");
        assert_eq!(server.methods(), "GET HEAD");
    }

    /// A fixed store without a region asks its endpoint for the region name until an answer
    /// settles it, and signs for `us-east-1` meanwhile.
    #[tokio::test]
    async fn fixed_endpoint_without_a_region_is_asked_until_it_is_resolved() {
        let server = Server::start(|request, index| match (request.method.as_str(), index) {
            ("HEAD", _) => reply(403),
            (_, 1) => reply(400),
            _ => reply(200),
        })
        .await;
        let store = fixed(&server, None);
        assert!(get(&store).await.starts_with("Generic"));
        assert_eq!(server.methods(), "HEAD GET HEAD");
        assert_eq!(get(&store).await, "ok");
        assert_eq!(get(&store).await, "ok");
        assert_eq!(server.methods(), "HEAD GET HEAD HEAD GET GET");
        assert_eq!(signed_region(&server.seen()[1]), "us-east-1");
    }

    #[tokio::test]
    async fn fixed_endpoint_gets_every_request() {
        // An error status is returned without a lookup.
        let server = Server::always(reply(404)).await;
        let store = fixed(&server, Some("us-east-1"));
        assert!(get(&store).await.starts_with("NotFound"));
        assert_eq!(server.methods(), "GET");

        // The first upload is sent after one lookup, even if the lookup fails.
        for head in [reply(CLOSE), reply(200).region("us-east-1")] {
            let server = Server::start(move |request, _| match request.method.as_str() {
                "HEAD" => head.clone(),
                _ => reply(200),
            })
            .await;
            let store = fixed(&server, Some("us-east-1"));
            let payload = || PutPayload::from_static(b"data");
            assert_eq!(text(store.put(&key(), payload()).await), "ok");
            assert_eq!(text(store.put(&key(), payload()).await), "ok");
            assert_eq!(server.methods(), "HEAD PUT PUT");
            assert_eq!(server.seen()[1].body, 4);
        }
    }

    /// Computes the signature of the request with the AWS SDK.
    fn sdk_signature(request: &Seen, endpoint: &str, region: &str, token: Option<&str>) -> String {
        let header = |name: &str| request.header(name).unwrap();
        let signed = header("authorization")
            .split("SignedHeaders=")
            .nth(1)
            .unwrap();
        let signed = signed.split(',').next().unwrap().split(';');
        // The signer adds these headers itself.
        let added = ["x-amz-date", "x-amz-content-sha256", "x-amz-security-token"];
        let headers = signed
            .filter(|name| !added.contains(name))
            .map(|name| (name, header(name)));
        let body = match header("x-amz-content-sha256") {
            "UNSIGNED-PAYLOAD" => SignableBody::UnsignedPayload,
            hash => SignableBody::Precomputed(hash.to_string()),
        };
        let time = NaiveDateTime::parse_from_str(header("x-amz-date"), "%Y%m%dT%H%M%SZ").unwrap();
        let identity = Credentials::new(
            "AKIAIOSFODNN7EXAMPLE",
            "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
            token.map(ToString::to_string),
            None,
            "test",
        )
        .into();
        let mut settings = SigningSettings::default();
        settings.payload_checksum_kind = PayloadChecksumKind::XAmzSha256;
        settings.percent_encoding_mode = PercentEncodingMode::Single;
        settings.uri_path_normalization_mode = UriPathNormalizationMode::Disabled;
        let params = v4::SigningParams::builder()
            .identity(&identity)
            .region(region)
            .name("s3")
            .time(time.and_utc().into())
            .settings(settings)
            .build()
            .unwrap()
            .into();
        let url = format!("{endpoint}{}", request.target);
        let signable = SignableRequest::new(&request.method, url, headers, body).unwrap();
        sign(signable, &params).unwrap().into_parts().1
    }

    /// The requests that the store signs again carry the signature that the AWS SDK computes.
    #[tokio::test]
    async fn requests_are_signed_again_for_the_region_of_the_bucket() {
        for (unsigned_payload, token, payer) in [
            (false, None, false),
            (true, None, true),
            (false, Some("token"), true),
            (true, Some("token"), false),
        ] {
            let east = Server::always(reply(301).region("eu-west-1")).await;
            let west = Server::always(reply(200)).await;
            let regions = [("us-east-1", &east), ("eu-west-1", &west)];
            let builder = test_builder()
                .with_unsigned_payload(unsigned_payload)
                .with_request_payer(payer);
            let store = store_with(
                builder,
                Some("us-east-1"),
                hosts(&regions, &west),
                credentials(token, usize::MAX),
                false,
            );
            // The first request is sent again, and the others are sent once. The last one
            // is a bulk delete, which has a body and a checksum header.
            assert_eq!(get(&store).await, "ok");
            assert_eq!(
                text(store.put(&key(), PutPayload::from_static(b"data")).await),
                "ok"
            );
            assert_eq!(text(store.delete(&key()).await), "ok");
            assert_eq!(west.methods(), "GET PUT POST");
            for request in west.seen() {
                let case = format!("{unsigned_payload} {token:?} {payer} {}", request.method);
                assert_eq!(signed_region(&request), "eu-west-1", "{case}");
                assert_eq!(request.header("x-amz-security-token"), token, "{case}");
                let signature = sdk_signature(&request, &west.url, "eu-west-1", token);
                let authorization = request.header("authorization").unwrap();
                assert!(
                    authorization.ends_with(&format!("Signature={signature}")),
                    "{case}"
                );
            }
        }
    }

    #[test]
    fn region_configuration_follows_the_settings() {
        let config = |url: &str, builder: AmazonS3Builder, sdk_region: Option<&str>| {
            let url = Url::parse(url).unwrap();
            let builder = parse_s3_url(builder, &url).unwrap();
            let sdk_region = sdk_region.map(ToString::to_string);
            let credentials = Some(credentials(None, 0));
            region_config(&builder, &url, sdk_region, credentials, aws_hosts, None).unwrap()
        };
        let new = AmazonS3Builder::new;
        let region = |region: &str| new().with_region(region);
        let endpoint = |endpoint: &str| new().with_endpoint(endpoint);
        let s3_endpoint =
            |endpoint: &str| new().with_config(AmazonS3ConfigKey::S3Endpoint, endpoint);
        for (url, builder, sdk_region, kind, guessed, start_region, start_endpoint) in [
            (
                "s3://b/k",
                new(),
                None,
                Kind::Derived,
                true,
                "us-east-1",
                "https://s3.us-east-1.amazonaws.com",
            ),
            (
                "s3a://b/k",
                region("eu-west-1"),
                Some("us-west-2"),
                Kind::Derived,
                false,
                "eu-west-1",
                "https://s3.eu-west-1.amazonaws.com",
            ),
            (
                "s3://b/k",
                new(),
                Some("us-west-2"),
                Kind::Derived,
                false,
                "us-west-2",
                "https://s3.us-west-2.amazonaws.com",
            ),
            (
                "s3://b/k",
                region(""),
                Some(""),
                Kind::Derived,
                true,
                "us-east-1",
                "https://s3.us-east-1.amazonaws.com",
            ),
            (
                "s3://b/k",
                region(" US-EAST-2\n"),
                None,
                Kind::Derived,
                false,
                "us-east-2",
                "https://s3.us-east-2.amazonaws.com",
            ),
            (
                "s3://b/k",
                region("xn--a"),
                Some("us-west-2"),
                Kind::Derived,
                false,
                "us-west-2",
                "https://s3.us-west-2.amazonaws.com",
            ),
            (
                "s3://b/k",
                region("us east"),
                None,
                Kind::Derived,
                true,
                "us-east-1",
                "https://s3.us-east-1.amazonaws.com",
            ),
            (
                "s3://b/k",
                region("cn-north-1"),
                None,
                Kind::Derived,
                false,
                "cn-north-1",
                "https://s3.cn-north-1.amazonaws.com.cn",
            ),
            (
                "oss://b/k",
                region("us-gov-west-1"),
                None,
                Kind::Derived,
                false,
                "us-gov-west-1",
                "https://s3.us-gov-west-1.amazonaws.com",
            ),
            (
                "https://b.s3.amazonaws.com/k",
                region("eu-west-1"),
                None,
                Kind::Derived,
                false,
                "eu-west-1",
                "https://b.s3.eu-west-1.amazonaws.com",
            ),
            (
                "https://s3.amazonaws.com/b/k",
                new(),
                None,
                Kind::Derived,
                true,
                "us-east-1",
                "https://s3.us-east-1.amazonaws.com",
            ),
            (
                "s3://b/k",
                endpoint(""),
                None,
                Kind::Derived,
                true,
                "us-east-1",
                "https://s3.us-east-1.amazonaws.com",
            ),
            // An endpoint, or a region in the URL, fixes the endpoint.
            (
                "https://b.s3.ap-south-1.amazonaws.com/k",
                region("eu-west-1"),
                None,
                Kind::Fixed,
                false,
                "ap-south-1",
                "https://b.s3.ap-south-1.amazonaws.com",
            ),
            (
                "https://s3.ap-south-1.amazonaws.com/b/k",
                new(),
                Some("us-west-2"),
                Kind::Fixed,
                false,
                "ap-south-1",
                "https://s3.ap-south-1.amazonaws.com",
            ),
            (
                "s3://b/k",
                endpoint("http://localhost:9000"),
                None,
                Kind::Fixed,
                true,
                "us-east-1",
                "http://localhost:9000",
            ),
            (
                "s3://b/k",
                endpoint("http://localhost:9000").with_region("RegionOne"),
                None,
                Kind::Fixed,
                false,
                "RegionOne",
                "http://localhost:9000",
            ),
            (
                "s3://b/k",
                endpoint("http://localhost:9000").with_region("us east"),
                Some("us-west-2"),
                Kind::Fixed,
                false,
                "us-west-2",
                "http://localhost:9000",
            ),
            (
                "s3://b/k",
                s3_endpoint("http://localhost:9000").with_endpoint("http://other"),
                None,
                Kind::Fixed,
                true,
                "us-east-1",
                "http://localhost:9000",
            ),
            (
                "https://account.r2.cloudflarestorage.com/b/k",
                new(),
                None,
                Kind::Fixed,
                false,
                "auto",
                "https://account.r2.cloudflarestorage.com",
            ),
            (
                "https://b.s3-accelerate.amazonaws.com/k",
                new(),
                None,
                Kind::Fixed,
                true,
                "us-east-1",
                "https://b.s3-accelerate.amazonaws.com",
            ),
        ] {
            let config = config(url, builder, sdk_region);
            let actual = (
                config.kind,
                config.guessed,
                config.start.region.as_str(),
                config.start.endpoint.as_str(),
            );
            assert_eq!(
                actual,
                (kind, guessed, start_region, start_endpoint),
                "url: {url}"
            );
            assert_eq!(config.plan.kind, kind, "url: {url}");
        }
    }

    #[test]
    fn s3_express_is_detected_as_object_store_does() {
        let url = Url::parse("s3://bucket/path").unwrap();
        let builder = |value: &str| {
            let builder = AmazonS3Builder::new().with_config(AmazonS3ConfigKey::S3Express, value);
            parse_s3_url(builder, &url).unwrap()
        };
        for value in ["true", "TRUE", "1", "on"] {
            assert!(is_s3_express(&builder(value)).unwrap(), "value: {value}");
        }
        assert!(!is_s3_express(&builder("false")).unwrap());
        assert!(is_s3_express(&builder("maybe")).is_err());
        assert!(!is_s3_express(&parse_s3_url(AmazonS3Builder::new(), &url).unwrap()).unwrap());
        let url = Url::parse("s3://bucket--use1-az4--x-s3/path").unwrap();
        assert!(is_s3_express(&parse_s3_url(AmazonS3Builder::new(), &url).unwrap()).unwrap());
    }

    /// The fallback client exists only if the environment has settings of the HTTP client.
    #[test]
    fn fallback_options_come_from_the_client_settings_of_the_environment() {
        let vars = [
            ("AWS_PROXY_URL", "http://proxy.example.com:8080"),
            // The settings of the S3 client that do not configure its HTTP client.
            ("AWS_ACCESS_KEY_ID", "key"),
            ("AWS_REGION", "us-east-1"),
            ("AWS_ENDPOINT_URL_S3", "http://localhost:9000"),
            ("AWS_SKIP_SIGNATURE", "true"),
            // The names that are client settings only with the `AWS_` prefix.
            ("PROXY_URL", "http://other.example.com:8080"),
            ("TIMEOUT", "1s"),
            ("aws_timeout", "1s"),
        ];
        let vars = vars.map(|(key, value)| (key.into(), value.into()));
        assert!(fallback_options(vars.clone()).is_some());
        assert!(fallback_options(vars.into_iter().skip(1)).is_none());
        assert!(fallback_options([("AWS_TIMEOUT".into(), "7s".into())]).is_some());
    }
}
