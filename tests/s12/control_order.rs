use s3_hydra::replication::{
	Clock,
	control_order::{Action, winner},
};
use std::collections::BTreeMap;
use uuid::Uuid;

fn action(site: Uuid, primary: Uuid, ordinal: u64, time: i64) -> Action {
	Action {
		clock: Clock {
			utc_ms: time,
			logical_counter: 0,
			site_id: site.as_bytes().to_vec(),
			action_id: Uuid::from_u128(ordinal as u128).as_bytes().to_vec(),
		},
		ordinal,
		observed: BTreeMap::new(),
		primary,
		assignment: Clock {
			utc_ms: 0,
			logical_counter: 0,
			site_id: primary.as_bytes().to_vec(),
			action_id: primary.as_bytes().to_vec(),
		},
	}
}

#[test]
fn p12_control_causality_primary_then_latest() {
	let primary = Uuid::from_u128(1);
	let secondary = Uuid::from_u128(2);
	let first = action(primary, primary, 1, 10);
	let concurrent = action(secondary, primary, 1, 20);
	assert_eq!(winner(&[first.clone(), concurrent.clone()]).unwrap(), 0);
	assert_eq!(winner(&[concurrent.clone(), first.clone()]).unwrap(), 1);
	let mut descendant = concurrent;
	descendant.observed.insert(primary, 1);
	assert_eq!(winner(&[first, descendant]).unwrap(), 1, "known causal descendant supersedes primary ancestor");
	let early = action(secondary, primary, 1, 20);
	let later = action(secondary, primary, 2, 30);
	assert_eq!(winner(&[later.clone(), early.clone()]).unwrap(), 0);
	assert_eq!(winner(&[early, later]).unwrap(), 1);
}

#[test]
fn p12_control_reducer_is_permutation_invariant() {
	let a = Uuid::from_u128(1);
	let b = Uuid::from_u128(2);
	let c = Uuid::from_u128(3);
	let actions = [action(a, a, 1, 10), action(b, a, 1, 20), action(c, a, 1, 30)];
	for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
		let input = order.map(|i| actions[i].clone());
		assert_eq!(input[winner(&input).unwrap()].clock.site_id, a.as_bytes());
	}
	let mut newer_assignment = action(b, b, 1, 20);
	newer_assignment.assignment.utc_ms = 15;
	assert_eq!(winner(&[actions[0].clone(), newer_assignment]).unwrap(), 1);
}
