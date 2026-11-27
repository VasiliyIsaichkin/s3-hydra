#![deny(unsafe_code)]

#[path = "s06/backpressure.rs"]
mod backpressure;
#[path = "s06/budgets.rs"]
mod budgets;
#[path = "s06/chains.rs"]
mod chains;
#[path = "s06/conditions.rs"]
mod conditions;
#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[path = "s06/delete.rs"]
mod delete;
#[path = "s06/fanout.rs"]
mod fanout;
#[path = "s06/faults.rs"]
mod faults;
#[path = "s06/fencing.rs"]
mod fencing;
#[path = "s06/integrity.rs"]
mod integrity;
#[path = "s06/inventory_conflict.rs"]
mod inventory_conflict;
#[path = "s06/inventory_race.rs"]
mod inventory_race;
#[path = "s06/inventory_resume.rs"]
mod inventory_resume;
#[path = "s06/inventory_tie.rs"]
mod inventory_tie;
#[path = "s06/multipart_permissions.rs"]
mod multipart_permissions;
#[path = "s06/read.rs"]
mod read;
#[path = "s06/receipt_fallback.rs"]
mod receipt_fallback;
#[path = "s06/recovery.rs"]
mod recovery;
#[path = "s06/resources.rs"]
mod resources;
#[path = "s06/retry.rs"]
mod retry;
#[path = "s06/staging.rs"]
mod staging;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
#[path = "s06/unavailable.rs"]
mod unavailable;
#[path = "s06/union.rs"]
mod union;
#[allow(dead_code)]
#[path = "shared/versioned.rs"]
mod versioned;

use fixture_control::{control, tcp};
use support::lifecycle::fixture_control;
