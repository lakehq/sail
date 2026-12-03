// SPDX-License-Identifier: Apache-2.0

//! The AWS partitions, the region names and the URLs of the S3 endpoints.

use std::sync::Arc;

use url::Url;

/// How the endpoint of an S3 store is determined.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    /// The endpoint follows the region of the bucket.
    Derived,
    /// The endpoint is configured, or the URL names the region. Every request goes to it.
    Fixed,
}

/// A group of AWS regions with its own accounts and bucket names.
#[derive(Debug)]
pub(super) struct Partition {
    pub name: &'static str,
    prefix: &'static str,
    suffix: &'static str,
    /// The regions whose endpoints are asked for a bucket when the endpoint of
    /// the configured region does not answer.
    pub stand_ins: &'static [&'static str],
}

const fn p(
    name: &'static str,
    prefix: &'static str,
    suffix: &'static str,
    stand_ins: &'static [&'static str],
) -> Partition {
    Partition {
        name,
        prefix,
        suffix,
        stand_ins,
    }
}

/// The name of the commercial partition.
pub(super) const AWS: &str = "aws";

/// The AWS partitions by region prefix. The last entry matches every region.
/// The values are those of the partitions document 1.1 of the AWS SDK:
/// <https://docs.rs/crate/aws-sdk-sts/1.123.0/source/src/endpoint_lib/partition.rs>
const PARTITIONS: &[Partition] = &[
    GOV_CLOUD,
    p(
        "aws-cn",
        "cn-",
        "amazonaws.com.cn",
        &["cn-north-1", "cn-northwest-1"],
    ),
    p("aws-eusc", "eusc-", "amazonaws.eu", &[]),
    p("aws-iso", "us-iso-", "c2s.ic.gov", &[]),
    p("aws-iso-b", "us-isob-", "sc2s.sgov.gov", &[]),
    p("aws-iso-e", "eu-isoe-", "cloud.adc-e.uk", &[]),
    p("aws-iso-f", "us-isof-", "csp.hci.ic.gov", &[]),
    COMMERCIAL,
];

pub(super) const GOV_CLOUD: Partition = p(
    "aws-us-gov",
    "us-gov-",
    "amazonaws.com",
    &["us-gov-west-1", "us-gov-east-1"],
);

const COMMERCIAL: Partition = p(AWS, "", "amazonaws.com", &[]);

/// Returns the partition of the region.
pub(super) fn partition(region: &str) -> &'static Partition {
    PARTITIONS
        .iter()
        .find(|partition| region.starts_with(partition.prefix))
        .unwrap_or(&COMMERCIAL)
}

/// Whether the text can be used as a region name, wherever it comes from.
/// For a derived store the region becomes a part of a host name.
/// For a fixed store it is only signed, so every name without whitespace is accepted.
pub(super) fn valid(kind: Kind, region: &str) -> bool {
    match kind {
        Kind::Derived => {
            let alphanumeric = |b: &u8| b.is_ascii_lowercase() || b.is_ascii_digit();
            let bytes = region.as_bytes();
            let label = (1..=63).contains(&bytes.len())
                && bytes.first().is_some_and(alphanumeric)
                && bytes.last().is_some_and(alphanumeric)
                && bytes.iter().all(|b| alphanumeric(b) || *b == b'-');
            // The URL parser rejects the labels that are not valid in a host name.
            let host = format!("s3.{region}.amazonaws.com");
            label
                && Url::parse(&format!("https://{host}"))
                    .is_ok_and(|url| url.host_str() == Some(host.as_str()))
        }
        Kind::Fixed => {
            !region.is_empty()
                && !region
                    .chars()
                    .any(|c| c.is_ascii_control() || c.is_whitespace())
        }
    }
}

/// The endpoints of a derived store.
#[derive(Clone)]
pub(super) struct Hosts {
    /// Returns the endpoint of a region, in the form that `object_store` takes as its endpoint.
    pub endpoint: Arc<dyn Fn(&str) -> String + Send + Sync>,
    /// The URL of the bucket that is not specific to a region.
    pub global_bucket_url: String,
}

impl std::fmt::Debug for Hosts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hosts")
            .field("global_bucket_url", &self.global_bucket_url)
            .finish_non_exhaustive()
    }
}

/// Returns the endpoint of the region, as `object_store` forms it without the bucket path.
// [CREDIT]: https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/builder.rs#L1293-L1298
pub(super) fn aws_endpoint(
    bucket: &str,
    virtual_hosted: bool,
    region: &str,
    suffix: &str,
) -> String {
    if virtual_hosted {
        format!("https://{bucket}.s3.{region}.{suffix}")
    } else {
        format!("https://s3.{region}.{suffix}")
    }
}

/// Returns the endpoints of AWS for the bucket.
pub(super) fn aws_hosts(bucket: &str, virtual_hosted: bool) -> Hosts {
    let name = bucket.to_string();
    let endpoint =
        move |region: &str| aws_endpoint(&name, virtual_hosted, region, partition(region).suffix);
    // [CREDIT]: https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/resolve.rs#L52-L57
    // S3's wildcard TLS cert (*.s3.amazonaws.com) only covers one DNS label. Use path-style for dotted names.
    let global_bucket_url = if bucket.contains('.') {
        format!("https://s3.amazonaws.com/{bucket}")
    } else {
        format!("https://{bucket}.s3.amazonaws.com")
    };
    Hosts {
        endpoint: Arc::new(endpoint),
        global_bucket_url,
    }
}

/// Returns the URL of the bucket at the endpoint, as `object_store` forms it.
// [CREDIT]: https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/aws/builder.rs#L1293-L1296
pub(super) fn bucket_url(endpoint: &str, bucket: &str, virtual_hosted: bool) -> String {
    if virtual_hosted {
        endpoint.to_string()
    } else {
        format!("{}/{bucket}", endpoint.trim_end_matches('/'))
    }
}

/// Parses a boolean setting as `object_store` does when it builds the S3 client.
// [CREDIT]: https://github.com/apache/arrow-rs-object-store/blob/v0.14.2/src/config.rs#L74-L86
pub(super) fn parse_bool(v: &str) -> object_store::Result<bool> {
    let lower = v.to_ascii_lowercase();
    match lower.as_str() {
        "1" | "true" | "on" | "yes" | "y" => Ok(true),
        "0" | "false" | "off" | "no" | "n" => Ok(false),
        _ => Err(object_store::Error::Generic {
            store: "Config",
            source: format!("failed to parse \"{v}\" as boolean").into(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn regions_map_to_partitions() {
        for (region, name, endpoint) in [
            ("us-east-1", "aws", "https://s3.us-east-1.amazonaws.com"),
            ("af-south-1", "aws", "https://s3.af-south-1.amazonaws.com"),
            (
                "us-gov-west-1",
                "aws-us-gov",
                "https://s3.us-gov-west-1.amazonaws.com",
            ),
            (
                "cn-north-1",
                "aws-cn",
                "https://s3.cn-north-1.amazonaws.com.cn",
            ),
            (
                "eusc-de-east-1",
                "aws-eusc",
                "https://s3.eusc-de-east-1.amazonaws.eu",
            ),
            (
                "us-iso-east-1",
                "aws-iso",
                "https://s3.us-iso-east-1.c2s.ic.gov",
            ),
            (
                "us-isob-east-1",
                "aws-iso-b",
                "https://s3.us-isob-east-1.sc2s.sgov.gov",
            ),
            (
                "eu-isoe-west-1",
                "aws-iso-e",
                "https://s3.eu-isoe-west-1.cloud.adc-e.uk",
            ),
            (
                "us-isof-south-1",
                "aws-iso-f",
                "https://s3.us-isof-south-1.csp.hci.ic.gov",
            ),
        ] {
            assert_eq!(partition(region).name, name);
            assert_eq!((aws_hosts("bucket", false).endpoint)(region), endpoint);
        }
        let hosts = aws_hosts("bucket", true);
        assert_eq!(
            (hosts.endpoint)("cn-north-1"),
            "https://bucket.s3.cn-north-1.amazonaws.com.cn"
        );
        assert_eq!(hosts.global_bucket_url, "https://bucket.s3.amazonaws.com");
        assert_eq!(
            aws_hosts("a.b", false).global_bucket_url,
            "https://s3.amazonaws.com/a.b"
        );
    }

    #[test]
    fn region_names_are_validated() {
        for (region, derived, fixed) in [
            ("us-east-1", true, true),
            ("a", true, true),
            ("auto", true, true),
            ("RegionOne", false, true),
            ("us east", false, false),
            ("us-east-1\n", false, false),
            ("us-east-1/x", false, true),
            ("us-east-1.evil.example", false, true),
            ("-a", false, true),
            ("a-", false, true),
            ("xn--a", false, true),
            ("", false, false),
        ] {
            assert_eq!(valid(Kind::Derived, region), derived, "region: {region:?}");
            assert_eq!(valid(Kind::Fixed, region), fixed, "region: {region:?}");
        }
        assert!(valid(Kind::Derived, &"a".repeat(63)));
        assert!(!valid(Kind::Derived, &"a".repeat(64)));
    }

    #[test]
    fn bucket_urls_follow_the_addressing_style() {
        assert_eq!(
            bucket_url("http://host:9000/", "b", false),
            "http://host:9000/b"
        );
        assert_eq!(
            bucket_url("http://host:9000", "b", false),
            "http://host:9000/b"
        );
        assert_eq!(bucket_url("http://b.host", "b", true), "http://b.host");
    }

    #[test]
    fn booleans_are_parsed_as_object_store_does() {
        for value in ["1", "true", "TRUE", "on", "yes", "y"] {
            assert!(matches!(parse_bool(value), Ok(true)), "value: {value}");
        }
        for value in ["0", "false", "off", "no", "n"] {
            assert!(matches!(parse_bool(value), Ok(false)), "value: {value}");
        }
        assert!(parse_bool("maybe").is_err());
    }
}
