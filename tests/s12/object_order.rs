use s3_hydra::replication::{
	Clock,
	object_order::{Candidate, choose},
};
use uuid::Uuid;

fn candidate(id: u128, site: Option<Uuid>, time: i64, parents: &[Uuid]) -> Candidate {
	Candidate {
		id: Uuid::from_u128(id),
		origin: site,
		parents: parents.to_vec(),
		clock: Clock {
			utc_ms: time,
			logical_counter: 0,
			site_id: site.unwrap_or(Uuid::from_u128(99)).as_bytes().to_vec(),
			action_id: Uuid::from_u128(id).as_bytes().to_vec(),
		},
		external_time_us: time * 1000,
		selectable: true,
		removal: false,
	}
}

#[test]
fn p12_object_causal_frontier_and_external_time_are_stable() {
	let a = Uuid::from_u128(1);
	let b = Uuid::from_u128(2);
	let first = candidate(10, Some(a), 10, &[]);
	let later = candidate(11, Some(b), 20, &[]);
	assert_eq!(choose(&[first.clone(), later.clone()], "primary_site", a).unwrap().0, first.id);
	assert_eq!(choose(&[first.clone(), later.clone()], "time_order", a).unwrap().0, later.id);
	let descendant = candidate(12, Some(b), 30, &[first.id, later.id]);
	assert_eq!(
		choose(&[first.clone(), descendant.clone(), later.clone()], "primary_site", a).unwrap(),
		(descendant.id, vec![descendant.id])
	);
	let external = candidate(13, None, 25, &[]);
	for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
		let revisions = [first.clone(), later.clone(), external.clone()];
		assert_eq!(choose(&order.map(|i| revisions[i].clone()), "primary_site", a).unwrap().0, external.id);
	}
	assert_eq!(choose(&[first, later, descendant, external], "time_order", a).unwrap().0, Uuid::from_u128(12));
}

#[test]
fn p12_bounded_graph_rejects_missing_parent_and_cycle() {
	let a = Uuid::from_u128(1);
	let broken = candidate(10, Some(a), 10, &[Uuid::from_u128(999)]);
	assert!(choose(&[broken], "time_order", a).is_err(), "an incomplete DAG must wait for its parent");
	let x = candidate(10, Some(a), 10, &[Uuid::from_u128(11)]);
	let y = candidate(11, Some(a), 11, &[x.id]);
	assert!(choose(&[x, y], "time_order", a).is_err());
	let chain = (10..8010)
		.map(|id| candidate(id, Some(a), id as i64, &if id == 10 { vec![] } else { vec![Uuid::from_u128(id - 1)] }))
		.collect::<Vec<_>>();
	assert_eq!(choose(&chain, "time_order", a).unwrap().0, Uuid::from_u128(8009));
}
