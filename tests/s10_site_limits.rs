#![deny(unsafe_code)]
#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[path = "s10/site_limits.rs"]
mod limits;
#[path = "s10/parallel_workers.rs"]
mod parallel_workers;
#[allow(dead_code)]
#[path = "s10/scenario.rs"]
mod scenario;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
#[allow(dead_code)]
#[path = "shared/versioned.rs"]
mod versioned;
