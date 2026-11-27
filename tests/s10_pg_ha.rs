#![deny(unsafe_code)]

#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[path = "s10/pg_ha/mod.rs"]
mod pg_ha;
#[allow(dead_code)]
#[path = "s10/scenario.rs"]
mod scenario;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
