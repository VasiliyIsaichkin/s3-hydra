#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[path = "s10/performance.rs"]
mod performance;
#[path = "s10/performance_mixed.rs"]
mod performance_mixed;
#[path = "s10/performance_stream.rs"]
mod performance_stream;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
#[allow(dead_code)]
#[path = "shared/versioned.rs"]
mod versioned;
