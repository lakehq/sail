// SPDX-License-Identifier: Apache-2.0

use std::ffi::OsString;
use std::fmt::Formatter;
use std::sync::Arc;
use std::time::Duration;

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
use futures::TryFutureExt;
use log::debug;
use object_store::aws::{AmazonS3, AmazonS3Builder, AmazonS3ConfigKey, AwsCredential};
use object_store::{ClientOptions, CredentialProvider};
use sail_common::utils::retry::RetryStrategy;
use tokio::sync::OnceCell;
use url::Url;

use crate::s3::region::resolve_bucket_region;

mod region;

static DEFAULT_AWS_CONFIG: OnceCell<SdkConfig> = OnceCell::const_new();

/// The retry strategy for discovering the region of an S3 bucket.
/// The discovery sends its HTTP requests outside the S3 client of `object_store`,
/// so the retries of that client do not cover it. Every error is retried, including a missing bucket.
const BUCKET_REGION_RETRY_STRATEGY: RetryStrategy = RetryStrategy::ExponentialBackoff {
    max_count: 3,
    initial_delay: Duration::from_millis(500),
    max_delay: Duration::from_secs(2),
    factor: 2,
};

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
    let mut builder = AmazonS3Builder::from_env();
    let config = DEFAULT_AWS_CONFIG
        .get_or_init(|| aws_config::defaults(BehaviorVersion::latest()).load())
        .await;

    if let Some(provider) = config.credentials_provider() {
        let cache = config
            .identity_cache()
            .unwrap_or_else(|| IdentityCache::lazy().build());
        let credentials = S3CredentialProvider::try_new(provider, cache)?;
        builder = builder.with_credentials(Arc::new(credentials));
    }

    let mut builder = parse_s3_url(builder, url)?;
    let bucket = builder
        .get_config_value(&AmazonS3ConfigKey::Bucket)
        .ok_or_else(|| object_store::Error::Generic {
            store: "S3",
            source: Box::new(plan_datafusion_err!(
                "S3 bucket name must be specified in url: {url}"
            )),
        })?;
    let region = builder.get_config_value(&AmazonS3ConfigKey::Region);
    debug!("S3 object store bucket: {bucket} region from builder: {region:?}");
    let region = region.filter(|region| !region.is_empty());
    // The region that the AWS configuration of the process has loaded,
    // such as the region of the AWS profile or the instance metadata.
    let default_region = || {
        let region = config.region().map(ToString::to_string);
        region.filter(|region| !region.is_empty())
    };

    if should_resolve_bucket_region(&builder, url)? {
        // The configured region may not be the region of the bucket, but its endpoint
        // reports the region of any bucket.
        let regional_endpoint = region
            .or_else(default_region)
            .map(|region| regional_bucket_endpoint(&builder, &bucket, &region));
        debug!(
            "Resolving S3 bucket region for url: {url} bucket: {bucket} regional endpoint: {regional_endpoint:?}"
        );
        let region = discover_bucket_region(&bucket, regional_endpoint.as_deref()).await?;
        debug!("S3 object store bucket: {bucket} resolved region: {region}");
        builder = builder.with_region(region);
    } else if region.is_none() {
        let region = match default_region() {
            Some(region) => region,
            None => {
                debug!("Resolving S3 bucket region for url: {url} bucket: {bucket}");
                discover_bucket_region(&bucket, None).await?
            }
        };
        debug!("S3 object store bucket: {bucket} resolved region: {region}");
        builder = builder.with_region(region);
    }

    builder.build()
}

/// Discover the region of the bucket from its endpoints, with retries.
async fn discover_bucket_region(
    bucket: &str,
    regional_endpoint: Option<&str>,
) -> object_store::Result<String> {
    let global_endpoint = global_bucket_endpoint(bucket);
    let client_settings = bucket_region_client_settings(std::env::vars_os());
    let default_options = ClientOptions::default();
    retry_bucket_region_discovery(|| {
        try_bucket_region_endpoints(
            regional_endpoint,
            &global_endpoint,
            client_settings.as_ref(),
            &default_options,
            |endpoint, options| resolve_bucket_region(bucket, endpoint, options),
        )
    })
    .await
}

/// Make one attempt to discover the region of a bucket. The attempt ends at the first lookup
/// that returns a region, and otherwise returns the error of the last lookup.
/// 1. The regional endpoint, if there is one, with the client settings.
/// 2. The global endpoint with the client settings.
/// 3. The global endpoint with the default options, if there are client settings.
///    This is the lookup of `object_store`, so the client settings cannot fail
///    a discovery that succeeds without them.
///
/// The lookups use the default options if there are no client settings.
async fn try_bucket_region_endpoints<'a, F, Fut>(
    regional_endpoint: Option<&'a str>,
    global_endpoint: &'a str,
    client_settings: Option<&'a ClientOptions>,
    default_options: &'a ClientOptions,
    mut lookup: F,
) -> object_store::Result<String>
where
    F: FnMut(&'a str, &'a ClientOptions) -> Fut,
    Fut: Future<Output = object_store::Result<String>>,
{
    let options = client_settings.unwrap_or(default_options);
    if let Some(endpoint) = regional_endpoint {
        match lookup(endpoint, options).await {
            Ok(region) => return Ok(region),
            Err(e) => debug!("S3 bucket region discovery failed at {endpoint}: {e:?}"),
        }
    }
    let result = lookup(global_endpoint, options).await;
    match (result, client_settings) {
        (Err(e), Some(_)) => {
            debug!(
                "S3 bucket region discovery failed at {global_endpoint} with the client settings: {e:?}"
            );
            lookup(global_endpoint, default_options).await
        }
        (result, _) => result,
    }
}

/// Build the options of the HTTP client that discovers bucket regions from the `AWS_*`
/// environment variables, as [`AmazonS3Builder::from_env`] does for the S3 client.
/// Only the settings of the HTTP client apply, since the discovery is not signed.
/// Returns [`None`] if the environment variables have no such settings.
fn bucket_region_client_settings(
    vars: impl IntoIterator<Item = (OsString, OsString)>,
) -> Option<ClientOptions> {
    let mut options = None;
    for (os_key, os_value) in vars {
        if let (Some(key), Some(value)) = (os_key.to_str(), os_value.to_str())
            && key.starts_with("AWS_")
            && let Ok(AmazonS3ConfigKey::Client(key)) = key.to_ascii_lowercase().parse()
        {
            let client_options: ClientOptions = options.unwrap_or_default();
            options = Some(client_options.with_config(key, value));
        }
    }
    options
}

/// The endpoint of the bucket in the region, as `object_store` forms it for the S3 client.
// [CREDIT]: https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/builder.rs#L1297-L1298
fn regional_bucket_endpoint(builder: &AmazonS3Builder, bucket: &str, region: &str) -> String {
    // The builder reports the setting as it was given, which `object_store` parses when
    // it builds the S3 client. An invalid setting fails the build of the S3 client.
    let virtual_hosted = builder
        .get_config_value(&AmazonS3ConfigKey::VirtualHostedStyleRequest)
        .is_some_and(|value| {
            matches!(
                value.to_ascii_lowercase().as_str(),
                "1" | "true" | "on" | "yes" | "y"
            )
        });
    if virtual_hosted {
        format!("https://{bucket}.s3.{region}.amazonaws.com")
    } else {
        format!("https://s3.{region}.amazonaws.com/{bucket}")
    }
}

/// The endpoint of the bucket that is not specific to a region.
// [CREDIT]: https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/resolve.rs#L52-L57
fn global_bucket_endpoint(bucket: &str) -> String {
    // S3's wildcard TLS cert (*.s3.amazonaws.com) only covers one DNS label. Use path-style for dotted names.
    if bucket.contains('.') {
        format!("https://s3.amazonaws.com/{bucket}")
    } else {
        format!("https://{bucket}.s3.amazonaws.com")
    }
}

async fn retry_bucket_region_discovery<F, Fut>(mut discover: F) -> object_store::Result<String>
where
    F: FnMut() -> Fut + Send,
    Fut: Future<Output = object_store::Result<String>> + Send,
{
    BUCKET_REGION_RETRY_STRATEGY
        .run(|| discover().inspect_err(|e| debug!("S3 bucket region discovery failed: {e:?}")))
        .await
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
            .get_config_value(&AmazonS3ConfigKey::S3Endpoint)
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
    use object_store::client::ClientConfigKey;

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
        for endpoint in [AmazonS3ConfigKey::Endpoint, AmazonS3ConfigKey::S3Endpoint] {
            let builder = parse_s3_url(
                AmazonS3Builder::new()
                    .with_region("us-east-1")
                    .with_config(endpoint, "http://localhost:9000"),
                &url,
            )
            .unwrap();
            assert!(
                !should_resolve_bucket_region(&builder, &url).unwrap(),
                "endpoint: {endpoint:?}",
            );
        }
    }

    /// The regional endpoint is the endpoint of the S3 client that `object_store` builds.
    #[test]
    fn regional_bucket_endpoint_is_the_endpoint_of_the_s3_client() {
        for (virtual_hosted, endpoint) in [
            (None, "https://s3.us-east-2.amazonaws.com/bucket"),
            (Some("false"), "https://s3.us-east-2.amazonaws.com/bucket"),
            (Some("true"), "https://bucket.s3.us-east-2.amazonaws.com"),
            (Some("1"), "https://bucket.s3.us-east-2.amazonaws.com"),
        ] {
            let mut builder = AmazonS3Builder::new().with_bucket_name("bucket");
            if let Some(value) = virtual_hosted {
                builder = builder.with_config(AmazonS3ConfigKey::VirtualHostedStyleRequest, value);
            }
            assert_eq!(
                regional_bucket_endpoint(&builder, "bucket", "us-east-2"),
                endpoint,
                "virtual hosted: {virtual_hosted:?}",
            );
            let store = builder
                .with_region("us-east-2")
                .with_skip_signature(true)
                .build()
                .unwrap();
            let store = format!("{store:?}");
            assert!(
                store.contains(&format!("bucket_endpoint: {endpoint:?}")),
                "virtual hosted: {virtual_hosted:?}, store: {store}",
            );
        }
    }

    #[test]
    fn global_bucket_endpoint_uses_path_style_for_dotted_names() {
        assert_eq!(
            global_bucket_endpoint("bucket"),
            "https://bucket.s3.amazonaws.com"
        );
        assert_eq!(
            global_bucket_endpoint("my.bucket"),
            "https://s3.amazonaws.com/my.bucket"
        );
    }

    /// Bucket discovery uses the HTTP client settings of the S3 client and nothing else.
    #[test]
    fn bucket_region_client_settings_come_from_the_environment() {
        let vars = [
            ("AWS_PROXY_URL", "http://proxy.example.com:8080"),
            ("AWS_PROXY_EXCLUDES", "internal.example.com"),
            ("AWS_CONNECT_TIMEOUT", "3s"),
            ("AWS_TIMEOUT", "7s"),
            ("AWS_ALLOW_INVALID_CERTIFICATES", "true"),
            // The settings of the S3 client that do not configure its HTTP client.
            ("AWS_ACCESS_KEY_ID", "key"),
            ("AWS_SECRET_ACCESS_KEY", "secret"),
            ("AWS_SESSION_TOKEN", "token"),
            ("AWS_REGION", "us-east-1"),
            ("AWS_ENDPOINT", "http://localhost:9000"),
            ("AWS_ENDPOINT_URL_S3", "http://localhost:9000"),
            ("AWS_SKIP_SIGNATURE", "true"),
            // The names that are client settings only with the `AWS_` prefix.
            ("PROXY_URL", "http://other.example.com:8080"),
            ("TIMEOUT", "1s"),
            ("aws_timeout", "1s"),
        ];
        let vars = vars.map(|(key, value)| (key.into(), value.into()));
        let settings = bucket_region_client_settings(vars.clone()).unwrap();
        let expected = ClientOptions::default()
            .with_config(ClientConfigKey::ProxyUrl, "http://proxy.example.com:8080")
            .with_config(ClientConfigKey::ProxyExcludes, "internal.example.com")
            .with_config(ClientConfigKey::ConnectTimeout, "3s")
            .with_config(ClientConfigKey::Timeout, "7s")
            .with_config(ClientConfigKey::AllowInvalidCertificates, "true");
        assert_eq!(format!("{settings:?}"), format!("{expected:?}"));

        // Without the first five variables, the environment has no client settings.
        assert!(bucket_region_client_settings(vars.into_iter().skip(5)).is_none());
    }

    const REGIONAL: &str = "regional";
    const GLOBAL: &str = "global";

    /// Makes one discovery attempt in which only the lookup of the number `success` succeeds,
    /// and returns the result with the endpoint of each lookup and whether it used
    /// the client settings.
    async fn try_endpoints<'a>(
        regional: bool,
        client_settings: Option<&'a ClientOptions>,
        default_options: &'a ClientOptions,
        success: usize,
    ) -> (object_store::Result<String>, Vec<(&'a str, bool)>) {
        let mut lookups = vec![];
        let result = try_bucket_region_endpoints(
            regional.then_some(REGIONAL),
            GLOBAL,
            client_settings,
            default_options,
            |endpoint, options| {
                lookups.push((endpoint, !std::ptr::eq(options, default_options)));
                let lookup = lookups.len();
                async move {
                    if lookup == success {
                        Ok("us-east-2".to_string())
                    } else {
                        Err(object_store::Error::Generic {
                            store: "S3",
                            source: format!("lookup {lookup} failed").into(),
                        })
                    }
                }
            },
        )
        .await;
        (result, lookups)
    }

    #[tokio::test]
    async fn bucket_region_discovery_tries_endpoints_in_order() {
        // The lookups of an attempt in which every lookup fails.
        let cases = [
            (
                true,
                true,
                vec![(REGIONAL, true), (GLOBAL, true), (GLOBAL, false)],
            ),
            (true, false, vec![(REGIONAL, false), (GLOBAL, false)]),
            (false, true, vec![(GLOBAL, true), (GLOBAL, false)]),
            (false, false, vec![(GLOBAL, false)]),
        ];
        let settings = ClientOptions::default();
        let default_options = ClientOptions::default();
        for (regional, client_settings, expected) in cases {
            let case = format!("regional: {regional}, client settings: {client_settings}");
            let client_settings = client_settings.then_some(&settings);
            let try_endpoints =
                |success| try_endpoints(regional, client_settings, &default_options, success);

            // The attempt ends at the first lookup that succeeds.
            for success in 1..=expected.len() {
                let (result, lookups) = try_endpoints(success).await;
                assert_eq!(result.unwrap(), "us-east-2", "{case}");
                assert_eq!(lookups, expected[..success], "{case}");
            }

            // The attempt fails with the error of the last lookup.
            let (result, lookups) = try_endpoints(0).await;
            let error = result.unwrap_err().to_string();
            let last = format!("lookup {} failed", expected.len());
            assert!(error.ends_with(&last), "{case}, error: {error}");
            assert_eq!(lookups, expected, "{case}");
        }
    }

    /// Discovers the region with a lookup that fails for the first `failures` attempts,
    /// and returns the result with the number of attempts.
    async fn discover_after(failures: usize) -> (object_store::Result<String>, usize) {
        let mut attempts = 0;
        let result = retry_bucket_region_discovery(|| {
            attempts += 1;
            let attempt = attempts;
            async move {
                if attempt > failures {
                    Ok("us-east-2".to_string())
                } else {
                    Err(object_store::Error::Generic {
                        store: "S3",
                        source: format!("attempt {attempt} failed").into(),
                    })
                }
            }
        })
        .await;
        (result, attempts)
    }

    #[tokio::test(start_paused = true)]
    async fn bucket_region_discovery_is_retried_three_times() {
        for failures in 0..=3 {
            let (result, attempts) = discover_after(failures).await;
            assert_eq!(result.unwrap(), "us-east-2");
            assert_eq!(attempts, failures + 1);
        }

        let (result, attempts) = discover_after(4).await;
        let error = result.unwrap_err().to_string();
        assert!(error.ends_with("attempt 4 failed"), "error: {error}");
        assert_eq!(attempts, 4);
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
}
