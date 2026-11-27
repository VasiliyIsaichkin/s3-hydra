#![deny(unsafe_code)]

#[path = "s10/cleanup_controls.rs"]
mod cleanup_controls;
#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[allow(dead_code)]
#[path = "s10/scenario.rs"]
mod scenario;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
#[allow(dead_code)]
#[path = "shared/versioned.rs"]
mod versioned;
