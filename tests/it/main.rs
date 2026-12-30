//! Integration tests, in one binary so that they link once.

mod cleanup;
mod crash;
#[cfg(any(feature = "postgres", feature = "mysql"))]
mod databases;
mod download;
mod files;
#[cfg(feature = "http")]
mod http_answer;
mod http_source;
mod recovery;
mod stress;
mod support;
