//! The network bandwidth of the machine this process runs on.
//!
//! A network card does not report how much it may carry: on a cloud instance
//! the limit is an allowance the provider enforces outside the guest, and the
//! driver's link speed is not readable. What can be read is the instance type,
//! from the instance metadata service, and each type's bandwidth is published.
//! [`look_up_instance_bandwidth`] asks the service for the type and finds it in
//! the tables compiled in, one for EC2 and one for GCE. No name is in both:
//! every EC2 name has a dot in it and no GCE name does.
//!
//! A table holds one line per instance type: its name, then the baseline and
//! the burst bandwidth of its default network card in Gbit/s. Regenerate it
//! when new instance types appear.
//!
//! # EC2
//!
//! `ec2_instance_bandwidth.tsv` is the output of
//!
//! ```text
//! aws ec2 describe-instance-types --query 'InstanceTypes[].[InstanceType,
//!     NetworkInfo.NetworkCards[0].BaselineBandwidthInGbps,
//!     NetworkInfo.NetworkCards[0].PeakBandwidthInGbps]' --output text
//! ```
//!
//! over the regions that between them offer every type, sorted and
//! deduplicated.
//!
//! # GCE
//!
//! No API reports a machine type's bandwidth. `gce_instance_bandwidth.tsv` is
//! taken from the machine type tables of the machine family pages that
//! <https://cloud.google.com/compute/docs/machine-resource> links to, and for
//! the host cards of GPU machines from
//! <https://cloud.google.com/compute/docs/gpus/gpu-network-bandwidth>:
//!
//! - The rate is the default egress bandwidth. Google publishes none for
//!   ingress, and says it is generally similar within a VPC network.
//! - It stands as both baseline and burst, as Google publishes one figure.
//! - Where the figure depends on the CPU platform, the lower one is taken.
//! - The figure of a type with several host network cards is divided by their
//!   number, and cards only GPUs use are not counted. A type whose host card
//!   has no published figure is left out.
//!
//! An instance with Tier_1 networking may carry more than this, and the
//! metadata service does not say that it has it, so its rate has to be
//! configured. So does that of a custom machine type, which is in no table.

use std::time::Duration;
use thiserror::Error;

/// Where the instance metadata service answers from inside an instance, on EC2
/// and on GCE alike.
pub const INSTANCE_METADATA_ENDPOINT: &str = "http://169.254.169.254";

/// How long the metadata service gets to answer. It is link-local, so a real
/// one answers in a millisecond; outside a cloud nothing does, and startup
/// should not wait on that for long.
const METADATA_TIMEOUT: Duration = Duration::from_secs(1);

/// How long connecting to the metadata service may take. Where the address
/// leads nowhere a connection attempt hangs, and every start of the process
/// would wait this out.
const METADATA_CONNECT_TIMEOUT: Duration = Duration::from_millis(250);

const EC2_BANDWIDTH_TABLE: &str = include_str!("ec2_instance_bandwidth.tsv");
const GCE_BANDWIDTH_TABLE: &str = include_str!("gce_instance_bandwidth.tsv");

/// What an instance's default network card may carry, in each direction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InstanceBandwidth {
    /// What the instance can sustain indefinitely.
    pub baseline_bits_per_second: u64,
    /// What it can reach for a while on accumulated credit. Equal to the
    /// baseline for types that do not burst.
    pub burst_bits_per_second: u64,
}

#[derive(Debug, Error)]
pub enum InstanceBandwidthError {
    #[error("the instance metadata service at {endpoint} did not answer: {reason}")]
    MetadataUnavailable { endpoint: String, reason: String },
    #[error("no bandwidth is known for instance type `{0}`")]
    UnknownInstanceType(String),
}

/// The bandwidth of the instance this process runs on, from the instance
/// metadata service at `metadata_endpoint` (see [`INSTANCE_METADATA_ENDPOINT`]).
pub fn look_up_instance_bandwidth(
    metadata_endpoint: &str,
) -> Result<InstanceBandwidth, InstanceBandwidthError> {
    let instance_type = fetch_instance_type(metadata_endpoint)?;
    find_instance_type_bandwidth(&instance_type)
}

/// The published bandwidth of `instance_type`, such as `c8gn.4xlarge` on EC2 or
/// `c4-standard-16` on GCE.
pub fn find_instance_type_bandwidth(
    instance_type: &str,
) -> Result<InstanceBandwidth, InstanceBandwidthError> {
    [EC2_BANDWIDTH_TABLE, GCE_BANDWIDTH_TABLE]
        .into_iter()
        .flat_map(str::lines)
        .map(|line| line.split('\t'))
        .find_map(|mut fields| {
            (fields.next() == Some(instance_type)).then(|| InstanceBandwidth {
                baseline_bits_per_second: parse_gigabits(fields.next()),
                burst_bits_per_second: parse_gigabits(fields.next()),
            })
        })
        .ok_or_else(|| InstanceBandwidthError::UnknownInstanceType(instance_type.to_string()))
}

/// A table field in Gbit/s as bits per second. The tables are compiled in, so a
/// field that does not parse is a broken build, not something to recover from.
fn parse_gigabits(field: Option<&str>) -> u64 {
    let gigabits: f64 = field
        .and_then(|field| field.parse().ok())
        .expect("every line of an instance bandwidth table has two rates in Gbit/s");
    (gigabits * 1e9).round() as u64
}

/// Ask the metadata service which instance type this is.
///
/// EC2 hands out a session token first and answers only requests that carry
/// it. GCE has no such token and refuses the request for one, so a refusal is
/// what tells it apart. No answer at all is not followed by a second request:
/// it would wait out the connect timeout again.
fn fetch_instance_type(metadata_endpoint: &str) -> Result<String, InstanceBandwidthError> {
    let unavailable = |reason: String| InstanceBandwidthError::MetadataUnavailable {
        endpoint: metadata_endpoint.to_string(),
        reason,
    };
    let agent = ureq::AgentBuilder::new()
        .timeout_connect(METADATA_CONNECT_TIMEOUT)
        .timeout(METADATA_TIMEOUT)
        .build();

    let token_response = agent
        .put(&format!("{metadata_endpoint}/latest/api/token"))
        .set("X-aws-ec2-metadata-token-ttl-seconds", "60")
        .call();
    let instance_type_request = match token_response {
        Ok(response) => {
            let token = response
                .into_string()
                .map_err(|error| unavailable(error.to_string()))?;
            agent
                .get(&format!(
                    "{metadata_endpoint}/latest/meta-data/instance-type"
                ))
                .set("X-aws-ec2-metadata-token", &token)
        }
        Err(ureq::Error::Status(..)) => agent
            .get(&format!(
                "{metadata_endpoint}/computeMetadata/v1/instance/machine-type"
            ))
            .set("Metadata-Flavor", "Google"),
        Err(error) => return Err(unavailable(error.to_string())),
    };
    let instance_type = instance_type_request
        .call()
        .map_err(|error| unavailable(error.to_string()))?
        .into_string()
        .map_err(|error| unavailable(error.to_string()))?;

    // GCE answers with a path, `projects/123/machineTypes/c4-standard-16`, and
    // EC2 with the name alone.
    let instance_type = instance_type.trim();
    Ok(instance_type
        .rsplit_once('/')
        .map_or(instance_type, |(_, name)| name)
        .to_string())
}
