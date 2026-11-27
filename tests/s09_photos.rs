#![deny(unsafe_code)]
use support::lifecycle::fixture_control as control;
#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[path = "s09/photos.rs"]
mod photos;
#[allow(dead_code)]
#[path = "s09/scale_support.rs"]
mod scale_support;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
#[allow(dead_code)]
#[path = "shared/versioned.rs"]
mod versioned;

#[tokio::test]
async fn t09_release_photos_foreground_background_three_paired_repeats() {
	Box::pin(photos::run()).await;
}
