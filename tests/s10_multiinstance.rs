#![deny(unsafe_code)]

#[path = "s10/budgets.rs"]
mod budgets;
#[path = "s10/cleanup_disconnect.rs"]
mod cleanup_disconnect;
#[path = "s10/cleanup_known.rs"]
mod cleanup_known;
#[path = "s10/cleanup_protocol.rs"]
mod cleanup_protocol;
#[path = "s10/cleanup_unknown.rs"]
mod cleanup_unknown;
#[path = "s10/copy_handoff.rs"]
mod copy_handoff;
#[path = "s10/crash_body.rs"]
mod crash_body;
#[path = "s10/crash_receipts.rs"]
mod crash_receipts;
#[path = "s10/crash_repair.rs"]
mod crash_repair;
#[path = "s10/crashes.rs"]
mod crashes;
#[allow(dead_code)]
#[path = "shared/data.rs"]
mod data;
#[path = "s10/drain.rs"]
mod drain;
#[path = "s10/feedback_race.rs"]
mod feedback_race;
#[path = "s10/h2_limits.rs"]
mod h2_limits;
#[path = "s10/hard_budgets.rs"]
mod hard_budgets;
#[path = "s10/keys.rs"]
mod keys;
#[path = "s10/late_delete.rs"]
mod late_delete;
#[path = "s10/late_owner.rs"]
mod late_owner;
#[path = "s10/lb.rs"]
mod lb;
#[path = "s10/lb_failures.rs"]
mod lb_failures;
#[path = "s10/m1_demo.rs"]
mod m1_demo;
#[path = "s10/notifications.rs"]
mod notifications;
#[path = "s10/observer_handoff.rs"]
mod observer_handoff;
#[path = "s10/parallel_workers.rs"]
mod parallel_workers;
#[path = "s10/peer_api.rs"]
mod peer_api;
#[path = "s10/policy_handoff.rs"]
mod policy_handoff;
#[path = "s10/queued_mutations.rs"]
mod queued_mutations;
#[path = "s10/readiness.rs"]
mod readiness;
#[path = "s10/recovery_gate.rs"]
mod recovery_gate;
#[path = "s10/resource_drain.rs"]
mod resource_drain;
#[allow(dead_code)]
#[path = "s10/scenario.rs"]
mod scenario;
#[path = "s10/scheduling_embedded.rs"]
mod scheduling_embedded;
#[path = "s10/scheduling_hints.rs"]
mod scheduling_hints;
#[path = "s10/scheduling_matrix.rs"]
mod scheduling_matrix;
#[path = "s10/scheduling_permissions.rs"]
mod scheduling_permissions;
#[path = "s10/scheduling_versions.rs"]
mod scheduling_versions;
#[path = "s10/security.rs"]
mod security;
#[path = "s10/stream_drain.rs"]
mod stream_drain;
#[allow(dead_code)]
#[path = "s03/support.rs"]
mod support;
#[path = "s10/timeouts.rs"]
mod timeouts;
#[allow(dead_code)]
#[path = "shared/versioned.rs"]
mod versioned;
#[path = "s10/workers.rs"]
mod workers;
