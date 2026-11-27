#![deny(unsafe_code)]
use support::lifecycle::fixture_control as control;
#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[path = "s09/photo_idle_control.rs"]
mod photo_idle_control;
#[allow(dead_code)]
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
async fn t09_release_photo_64k_c32_focused_diagnostic() {
	Box::pin(photos::run_focus()).await;
}

#[tokio::test]
async fn t09_release_photo_1m_c32_focused_diagnostic() {
	Box::pin(photos::run_focus_1m()).await;
}

#[tokio::test]
async fn t09_release_photo_1m_c32_idle_negative_control() {
	Box::pin(photo_idle_control::run()).await;
}

#[tokio::test]
async fn t09_release_photo_1m_c32_balanced_observer_diagnostic() {
	Box::pin(photo_idle_control::run_balanced()).await;
}
