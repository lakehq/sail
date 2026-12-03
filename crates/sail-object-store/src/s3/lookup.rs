// SPDX-License-Identifier: Apache-2.0

//! The lookup of the region of an S3 bucket with unsigned `HEAD` requests for the bucket.

// [CREDIT]: https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/resolve.rs

use log::debug;
use object_store::client::{HttpClient, HttpError, HttpErrorKind, HttpRequestBody, HttpResponse};
use tonic::codegen::http::{self, HeaderMap, StatusCode};
use url::Url;

use crate::s3::endpoint::{AWS, GOV_CLOUD, Hosts, Kind, bucket_url, partition, valid};

/// Whether S3 sent the answer, and not a proxy or a load balancer on the way.
pub(super) fn from_s3(headers: &HeaderMap) -> bool {
    headers.contains_key("x-amz-request-id")
}

/// Returns the region that the answer names for the bucket, if the store can use it.
/// A derived store accepts only a region of the partition whose host was asked,
/// since a bucket of the same name in another partition is another bucket.
pub(super) fn usable_region(kind: Kind, headers: &HeaderMap, asked: &str) -> Option<String> {
    let region = headers.get("x-amz-bucket-region")?.to_str().ok()?;
    let usable = valid(kind, region) && (kind == Kind::Fixed || partition(region).name == asked);
    usable.then(|| region.to_string())
}

/// The HTTP client that sends a lookup request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Client {
    /// The HTTP client of the S3 store.
    Store,
    /// A client with the default options, which is used when the environment has client
    /// settings, so that the settings cannot fail a lookup that succeeds without them.
    Fallback,
}

/// One unsigned `HEAD` request for the bucket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Entry {
    pub url: String,
    /// The partition of the host of the URL.
    pub partition: &'static str,
    pub client: Client,
}

/// The requests of a lookup. They depend only on the configuration of the store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Plan {
    pub kind: Kind,
    /// Whether the store has no region of another partition than the commercial one.
    pub commercial: bool,
    /// The endpoint of the configured region and of the other regions of its partition
    /// that stand in for it, or the configured endpoint.
    pub home: Vec<Entry>,
    /// The global endpoint of the commercial partition.
    pub global: Vec<Entry>,
    /// The endpoints of AWS GovCloud (US), for a store without a configured region.
    pub gov_cloud: Vec<Entry>,
}

impl Plan {
    /// Returns the plan of a fixed store, which asks only its endpoint.
    pub fn fixed(endpoint: &str, bucket: &str, virtual_hosted: bool) -> Self {
        Self {
            kind: Kind::Fixed,
            commercial: true,
            home: vec![Entry {
                url: bucket_url(endpoint, bucket, virtual_hosted),
                partition: AWS,
                client: Client::Store,
            }],
            global: vec![],
            gov_cloud: vec![],
        }
    }

    /// Returns the plan of a derived store.
    pub fn derived(
        configured: Option<&str>,
        hosts: &Hosts,
        bucket: &str,
        virtual_hosted: bool,
        fallback: bool,
    ) -> Self {
        let regional = |region: &str| Entry {
            url: bucket_url(&(hosts.endpoint)(region), bucket, virtual_hosted),
            partition: partition(region).name,
            client: Client::Store,
        };
        let global = |client| Entry {
            url: hosts.global_bucket_url.clone(),
            partition: AWS,
            client,
        };
        let mut plan = Self {
            kind: Kind::Derived,
            commercial: configured.is_none_or(|region| partition(region).name == AWS),
            home: vec![],
            global: vec![global(Client::Store)],
            gov_cloud: vec![],
        };
        if fallback {
            plan.global.push(global(Client::Fallback));
        }
        match configured {
            Some(region) => {
                plan.home.push(regional(region));
                let others = partition(region).stand_ins.iter();
                plan.home
                    .extend(others.filter(|x| **x != region).map(|x| regional(x)));
            }
            None => plan.gov_cloud = GOV_CLOUD.stand_ins.iter().map(|x| regional(x)).collect(),
        }
        plan
    }
}

/// What one lookup request tells about the bucket.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Answer {
    /// The bucket is in this region.
    Region(String),
    /// S3 reports that the bucket does not exist in the partition.
    NotHere,
    /// The answer tells nothing about the bucket.
    Unknown,
}

/// Classifies the answer to a lookup request. `asked` is the partition of the host.
/// A status of 404 is "not found" and any other status with the region header names the
/// region, as in the lookup of `object_store`.
pub(super) fn answer(kind: Kind, asked: &str, status: StatusCode, headers: &HeaderMap) -> Answer {
    if status == StatusCode::NOT_FOUND {
        return if kind == Kind::Derived && from_s3(headers) {
            Answer::NotHere
        } else {
            Answer::Unknown
        };
    }
    match usable_region(kind, headers, asked) {
        // A redirect of a fixed endpoint points to another host, which the store never uses.
        Some(_) if kind == Kind::Fixed && status.is_redirection() => Answer::Unknown,
        Some(region) => Answer::Region(region),
        None => Answer::Unknown,
    }
}

/// The answer of a group of lookup requests.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Step {
    Region(String),
    NotHere,
    /// No request of the group told anything about the bucket.
    Silent,
}

/// The group of lookup requests that named the region.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Source {
    Home,
    Global,
    GovCloud,
}

/// The result of a lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Found {
    Region(String, Source),
    /// The bucket does not exist.
    Missing,
    /// The lookup cannot tell where the bucket is, or whether it exists.
    Unavailable,
}

/// Returns the result of a lookup from the answers of its groups of requests.
/// A group that was not asked is [`None`].
///
/// "Not found" is the result only when the global endpoint reports that the bucket does not
/// exist, and not while the partition of the configured region is silent. A store without
/// a configured region then keeps that verdict unless AWS GovCloud (US) names a region.
pub(super) fn outcome(
    commercial: bool,
    home: Option<&Step>,
    global: Option<&Step>,
    gov_cloud: Option<&Step>,
) -> Found {
    match (home, global, gov_cloud) {
        (Some(Step::Region(region)), _, _) => Found::Region(region.clone(), Source::Home),
        (_, Some(Step::Region(region)), _) => Found::Region(region.clone(), Source::Global),
        (_, Some(Step::Silent) | None, _) => Found::Unavailable,
        (None, Some(Step::NotHere), Some(Step::Region(region))) => {
            Found::Region(region.clone(), Source::GovCloud)
        }
        (None | Some(Step::NotHere), Some(Step::NotHere), _) => Found::Missing,
        (Some(Step::Silent), Some(Step::NotHere), _) if commercial => Found::Missing,
        (Some(Step::Silent), Some(Step::NotHere), _) => Found::Unavailable,
    }
}

/// Send an unsigned `HEAD` request for the bucket, as the [HeadBucket API] describes.
///
/// The URL is parsed first, as `reqwest` does for the upstream lookup,
/// since the HTTP client of `object_store` panics on a URI that is not a valid URL.
///
/// [HeadBucket API]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadBucket.html
async fn head_bucket(client: &HttpClient, url: &str) -> Result<HttpResponse, HttpError> {
    let url = Url::parse(url).map_err(|e| HttpError::new(HttpErrorKind::Request, e))?;
    let request = http::Request::head(url.as_str())
        .body(HttpRequestBody::empty())
        .map_err(|e| HttpError::new(HttpErrorKind::Request, e))?;
    client.execute(request).await
}

/// Returns the error with the causes that it wraps, on one line.
fn describe(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let cause_text = cause.to_string();
        if !text.contains(&cause_text) {
            text = format!("{text}: {cause_text}");
        }
        source = cause.source();
    }
    text.replace('\n', " ")
}

/// Sends the requests of a group in order until one tells where the bucket is, or that it
/// does not exist. Adds the URL and the failure of the other requests to `causes`.
async fn step(
    kind: Kind,
    entries: &[Entry],
    client: &HttpClient,
    fallback: &(dyn Fn() -> Result<HttpClient, String> + Send + Sync),
    causes: &mut Vec<String>,
) -> Step {
    for entry in entries {
        let response = match entry.client {
            Client::Store => head_bucket(client, &entry.url).await,
            Client::Fallback => match fallback() {
                Ok(client) => head_bucket(&client, &entry.url).await,
                Err(e) => {
                    causes.push(format!("{}: {e}", entry.url));
                    continue;
                }
            },
        };
        let cause = match response {
            Ok(response) => {
                let status = response.status();
                match answer(kind, entry.partition, status, response.headers()) {
                    Answer::Region(region) => return Step::Region(region),
                    Answer::NotHere => {
                        causes.push(format!("{}: bucket not found", entry.url));
                        return Step::NotHere;
                    }
                    Answer::Unknown if status == StatusCode::NOT_FOUND => {
                        "bucket not found".to_string()
                    }
                    Answer::Unknown => format!("HTTP status {status} without a usable region"),
                }
            }
            Err(e) => describe(&e),
        };
        debug!("{}: {cause}", entry.url);
        causes.push(format!("{}: {cause}", entry.url));
    }
    Step::Silent
}

/// Runs the plan. Returns the result with the URL and the failure of each request
/// that did not name a region.
pub(super) async fn run(
    plan: &Plan,
    client: &HttpClient,
    fallback: &(dyn Fn() -> Result<HttpClient, String> + Send + Sync),
) -> (Found, Vec<String>) {
    let kind = plan.kind;
    let mut causes = vec![];
    let (mut home, mut global, mut gov_cloud) = (None, None, None);
    if !plan.home.is_empty() {
        home = Some(step(kind, &plan.home, client, fallback, &mut causes).await);
    }
    // The global endpoint is not asked when the partition of the store named the region.
    if !plan.global.is_empty() && !matches!(home, Some(Step::Region(_))) {
        global = Some(step(kind, &plan.global, client, fallback, &mut causes).await);
    }
    // AWS GovCloud (US) is asked only when S3 reports that the bucket does not exist in
    // the commercial partition, and never after silence.
    if !plan.gov_cloud.is_empty() && global == Some(Step::NotHere) {
        gov_cloud = Some(step(kind, &plan.gov_cloud, client, fallback, &mut causes).await);
    }
    let found = outcome(
        plan.commercial,
        home.as_ref(),
        global.as_ref(),
        gov_cloud.as_ref(),
    );
    (found, causes)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn headers(pairs: &[(&'static str, &'static str)]) -> HeaderMap {
        let pairs = pairs.iter().map(|(name, value)| {
            let name = http::HeaderName::from_static(name);
            (name, http::HeaderValue::from_static(value))
        });
        pairs.collect()
    }

    const ID: (&str, &str) = ("x-amz-request-id", "id");

    fn region(region: &'static str) -> (&'static str, &'static str) {
        ("x-amz-bucket-region", region)
    }

    #[test]
    fn lookup_answers_are_classified() {
        let here = || Answer::Region("eu-west-1".to_string());
        let west = region("eu-west-1");
        for (status, pairs, derived, fixed) in [
            (404, vec![ID], Answer::NotHere, Answer::Unknown),
            (404, vec![ID, west], Answer::NotHere, Answer::Unknown),
            (404, vec![], Answer::Unknown, Answer::Unknown),
            (404, vec![west], Answer::Unknown, Answer::Unknown),
            (301, vec![ID, west], here(), Answer::Unknown),
            (307, vec![west], here(), Answer::Unknown),
            (200, vec![ID, west], here(), here()),
            (400, vec![ID, west], here(), here()),
            (403, vec![ID, west], here(), here()),
            (405, vec![west], here(), here()),
            (503, vec![west], here(), here()),
            (200, vec![ID], Answer::Unknown, Answer::Unknown),
            (301, vec![ID], Answer::Unknown, Answer::Unknown),
            (403, vec![ID], Answer::Unknown, Answer::Unknown),
            (503, vec![ID], Answer::Unknown, Answer::Unknown),
            // A region that is not valid in a host name, and a region of another partition.
            (
                200,
                vec![ID, region("RegionOne")],
                Answer::Unknown,
                Answer::Region("RegionOne".to_string()),
            ),
            (
                200,
                vec![ID, region("us-gov-west-1")],
                Answer::Unknown,
                Answer::Region("us-gov-west-1".to_string()),
            ),
        ] {
            let status = StatusCode::from_u16(status).ok();
            let (status, headers) = (status.unwrap_or_default(), headers(&pairs));
            let case = format!("status: {status}, headers: {pairs:?}");
            assert_eq!(
                answer(Kind::Derived, AWS, status, &headers),
                derived,
                "{case}"
            );
            assert_eq!(answer(Kind::Fixed, AWS, status, &headers), fixed, "{case}");
        }
        let gov = headers(&[region("us-gov-east-1")]);
        assert_eq!(
            answer(
                Kind::Derived,
                "aws-us-gov",
                StatusCode::MOVED_PERMANENTLY,
                &gov
            ),
            Answer::Region("us-gov-east-1".to_string())
        );
    }

    #[test]
    fn lookup_outcomes_follow_the_answers_of_the_groups() {
        let named = |region: &str| Step::Region(region.to_string());
        let found = |region: &str, source| Found::Region(region.to_string(), source);
        let (r, not_here, silent) = (named("r"), Step::NotHere, Step::Silent);
        for (commercial, home, global, gov_cloud, expected) in [
            (true, Some(&r), None, None, found("r", Source::Home)),
            // A store without a configured region.
            (true, None, Some(&r), None, found("r", Source::Global)),
            (true, None, Some(&silent), None, Found::Unavailable),
            (
                true,
                None,
                Some(&not_here),
                Some(&r),
                found("r", Source::GovCloud),
            ),
            (true, None, Some(&not_here), Some(&not_here), Found::Missing),
            (true, None, Some(&not_here), Some(&silent), Found::Missing),
            // A store with a region of the commercial partition.
            (
                true,
                Some(&not_here),
                Some(&r),
                None,
                found("r", Source::Global),
            ),
            (true, Some(&not_here), Some(&not_here), None, Found::Missing),
            (
                true,
                Some(&not_here),
                Some(&silent),
                None,
                Found::Unavailable,
            ),
            (
                true,
                Some(&silent),
                Some(&r),
                None,
                found("r", Source::Global),
            ),
            (true, Some(&silent), Some(&not_here), None, Found::Missing),
            (true, Some(&silent), Some(&silent), None, Found::Unavailable),
            // A store with a region of another partition.
            (
                false,
                Some(&not_here),
                Some(&r),
                None,
                found("r", Source::Global),
            ),
            (
                false,
                Some(&not_here),
                Some(&not_here),
                None,
                Found::Missing,
            ),
            (
                false,
                Some(&not_here),
                Some(&silent),
                None,
                Found::Unavailable,
            ),
            (
                false,
                Some(&silent),
                Some(&r),
                None,
                found("r", Source::Global),
            ),
            (
                false,
                Some(&silent),
                Some(&not_here),
                None,
                Found::Unavailable,
            ),
            (
                false,
                Some(&silent),
                Some(&silent),
                None,
                Found::Unavailable,
            ),
            // A fixed store, which asks only its endpoint.
            (true, Some(&silent), None, None, Found::Unavailable),
        ] {
            let case = format!("{commercial} {home:?} {global:?} {gov_cloud:?}");
            assert_eq!(
                outcome(commercial, home, global, gov_cloud),
                expected,
                "{case}"
            );
        }
    }

    #[test]
    fn lookup_plans_depend_on_the_configured_region() {
        let hosts = Hosts {
            endpoint: Arc::new(|region| format!("https://{region}")),
            global_bucket_url: "https://global".to_string(),
        };
        let urls = |entries: &[Entry]| {
            let urls = entries.iter().map(|entry| {
                let fallback = entry.client == Client::Fallback;
                format!("{}{}", entry.url, if fallback { " (fallback)" } else { "" })
            });
            urls.collect::<Vec<_>>().join(" ")
        };
        for (region, commercial, home, gov_cloud) in [
            (Some("us-east-1"), true, "https://us-east-1/b", ""),
            (
                Some("us-gov-west-1"),
                false,
                "https://us-gov-west-1/b https://us-gov-east-1/b",
                "",
            ),
            (
                Some("us-gov-east-1"),
                false,
                "https://us-gov-east-1/b https://us-gov-west-1/b",
                "",
            ),
            (
                Some("cn-northwest-1"),
                false,
                "https://cn-northwest-1/b https://cn-north-1/b",
                "",
            ),
            (
                Some("eusc-de-east-1"),
                false,
                "https://eusc-de-east-1/b",
                "",
            ),
            (Some("us-iso-east-1"), false, "https://us-iso-east-1/b", ""),
            (
                None,
                true,
                "",
                "https://us-gov-west-1/b https://us-gov-east-1/b",
            ),
        ] {
            let plan = Plan::derived(region, &hosts, "b", false, false);
            assert_eq!(plan.kind, Kind::Derived);
            assert_eq!(plan.commercial, commercial, "region: {region:?}");
            assert_eq!(urls(&plan.home), home, "region: {region:?}");
            assert_eq!(urls(&plan.global), "https://global");
            assert_eq!(urls(&plan.gov_cloud), gov_cloud, "region: {region:?}");
        }
        let plan = Plan::derived(Some("us-east-1"), &hosts, "b", true, true);
        assert_eq!(urls(&plan.home), "https://us-east-1");
        assert_eq!(
            urls(&plan.global),
            "https://global https://global (fallback)"
        );

        let plan = Plan::fixed("http://host:9000/", "b", false);
        assert_eq!(urls(&plan.home), "http://host:9000/b");
        assert!(plan.global.is_empty() && plan.gov_cloud.is_empty());
        assert_eq!(
            urls(&Plan::fixed("http://b.host", "b", true).home),
            "http://b.host"
        );
    }
}
