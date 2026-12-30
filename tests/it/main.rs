//! Integration tests, in one binary so that they link once.

mod cleanup;
mod crash;
#[cfg(any(feature = "postgres", feature = "mysql"))]
mod databases;
mod download;
mod files;
mod http_source;
mod recovery;
mod support;
