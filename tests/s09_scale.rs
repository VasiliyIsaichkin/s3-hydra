#![deny(unsafe_code)]
use support::lifecycle::fixture_control as control;
#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[path = "s09/metadata_stream.rs"]
mod metadata_stream;
#[path = "s09/native_scale.rs"]
mod native_scale;
#[path = "s09/scale_support.rs"]
mod scale_support;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
#[allow(dead_code)]
#[path = "shared/versioned.rs"]
mod versioned;

#[tokio::test]
async fn t09_scale_01_seed_and_fingerprint_oracle_control() {
	scale_support::catalogue(1000).await;
}

#[tokio::test]
async fn t09_scale_02_full_pg_catalogue_one_million_unchanged_walk() {
	scale_support::catalogue(1000000).await;
}

#[tokio::test]
async fn t09_scale_03_thirty_million_streaming_list_entries() {
	metadata_stream::run().await;
}

#[tokio::test]
async fn t09_scale_04_native_ten_thousand_changes_deletes_and_takeover() {
	native_scale::run().await;
}
