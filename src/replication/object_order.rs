use super::{Clock, config::clock_tuple};
use crate::state::{Result, StateError};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

#[derive(Clone)]
pub struct Candidate {
	pub id: Uuid,
	pub origin: Option<Uuid>,
	pub parents: Vec<Uuid>,
	pub clock: Clock,
	pub external_time_us: i64,
	pub selectable: bool,
	pub removal: bool,
}

pub fn choose(revisions: &[Candidate], mode: &str, primary: Uuid) -> Result<(Uuid, Vec<Uuid>)> {
	if revisions.is_empty() || revisions.len() > 8192 || !matches!(mode, "primary_site" | "time_order") {
		return Err(StateError::Peer("OBJECT_FRONTIER_BOUNDS"));
	}
	let nodes: BTreeMap<Uuid, &Candidate> = revisions.iter().map(|r| (r.id, r)).collect();
	if nodes.len() != revisions.len() {
		return Err(StateError::Peer("DUPLICATE_REVISION"));
	}
	let mut ancestors = BTreeSet::new();
	let mut incoming: BTreeMap<Uuid, usize> = nodes.keys().map(|id| (*id, 0)).collect();
	for node in revisions {
		clock_tuple(&node.clock)?;
		if node.parents.len() > 64 || node.parents.iter().collect::<BTreeSet<_>>().len() != node.parents.len() {
			return Err(StateError::Peer("OBJECT_FRONTIER_BOUNDS"));
		}
		for parent in &node.parents {
			let count = incoming.get_mut(parent).ok_or(StateError::Peer("PENDING_REVISION_GRAPH"))?;
			*count += 1;
			ancestors.insert(*parent);
		}
	}
	let mut ready = incoming.iter().filter_map(|(id, count)| (*count == 0).then_some(*id)).collect::<Vec<_>>();
	let mut visited = 0;
	let mut dominated = BTreeSet::new();
	let mut visible = Vec::new();
	while let Some(id) = ready.pop() {
		visited += 1;
		let node = nodes[&id];
		if node.selectable && !dominated.contains(&id) {
			visible.push(node);
		}
		for parent in &nodes[&id].parents {
			if node.selectable || dominated.contains(&id) {
				dominated.insert(*parent);
			}
			let count = incoming.get_mut(parent).ok_or(StateError::Peer("PENDING_REVISION_GRAPH"))?;
			*count -= 1;
			if *count == 0 {
				ready.push(*parent);
			}
		}
	}
	if visited != nodes.len() {
		return Err(StateError::Peer("OBJECT_CAUSAL_CYCLE"));
	}
	let heads: Vec<&Candidate> = revisions.iter().filter(|r| !ancestors.contains(&r.id)).collect();
	if heads.is_empty() || heads.len() > 64 {
		return Err(StateError::Peer("OBJECT_FRONTIER_BOUNDS"));
	}
	// Exact deletion remains in the causal frontier, but does not hide a
	// surviving earlier payload. A later PUT still causally covers both.
	if visible.is_empty() {
		visible.extend(heads.iter().copied().filter(|r| r.removal));
	}
	let time = |r: &&Candidate| (r.clock.utc_ms, r.clock.logical_counter, r.clock.site_id.clone(), r.id);
	let known = visible
		.iter()
		.copied()
		.filter(|r| r.origin.is_some())
		.max_by_key(|r| (mode == "primary_site" && r.origin == Some(primary), time(r)));
	let external = visible
		.iter()
		.copied()
		.filter(|r| r.origin.is_none())
		.max_by_key(|r| (r.external_time_us, r.id));
	let selected = match (known, external) {
		(Some(known), Some(external)) if (external.external_time_us, external.id) > (known.clock.utc_ms.saturating_mul(1000), known.id) => external,
		(Some(known), _) => known,
		(None, Some(external)) => external,
		_ => return Err(StateError::Peer("OBJECT_FRONTIER_BOUNDS")),
	};
	let mut frontier = heads.iter().map(|r| r.id).collect::<Vec<_>>();
	frontier.sort();
	Ok((selected.id, frontier))
}
