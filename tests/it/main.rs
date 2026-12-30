//! Integration tests, in one binary so that they link once.

mod batch;
mod cleanup;
mod crash;
#[cfg(any(feature = "postgres", feature = "mysql"))]
mod databases;
mod download;
mod files;
#[cfg(feature = "http")]
mod http_answer;
mod http_source;
#[cfg(feature = "link-server")]
mod link;
#[cfg(feature = "link-server")]
mod link_support;
#[cfg(feature = "link-server")]
mod live_list;
#[cfg(feature = "link-server")]
mod mobile_network;
mod read_ahead;
mod recovery;
mod stress;
mod support;
