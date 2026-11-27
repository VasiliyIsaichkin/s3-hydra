use super::{Clock, config::clock_tuple};
use crate::state::{Result, StateError};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Clone)]
pub struct Action {
	pub clock: Clock,
	pub ordinal: u64,
	pub observed: BTreeMap<Uuid, u64>,
	pub primary: Uuid,
	pub assignment: Clock,
}

impl Action {
	pub fn site(&self) -> Result<Uuid> {
		super::wire::uuid(&self.clock.site_id).map_err(|_| StateError::Peer("CONTROL_ORIGIN"))
	}
	pub fn observes(&self, other: &Self) -> Result<bool> {
		let origin = other.site()?;
		Ok((self.site()? == origin && self.ordinal > other.ordinal) || self.observed.get(&origin).is_some_and(|n| *n >= other.ordinal))
	}
	fn validate(&self) -> Result<()> {
		let site = self.site()?;
		clock_tuple(&self.clock)?;
		clock_tuple(&self.assignment)?;
		if self.ordinal == 0
			|| self.ordinal > i64::MAX as u64
			|| self.primary.is_nil()
			|| self.observed.len() > 32
			|| self.observed.values().any(|n| *n > i64::MAX as u64)
			|| self.observed.get(&site).is_some_and(|n| *n >= self.ordinal)
		{
			return Err(StateError::Peer("CONTROL_CONTEXT_BOUNDS"));
		}
		Ok(())
	}
}

/// Reduce the complete causal frontier before ranking concurrent authors.
/// A pairwise LWW/primary comparison is not associative across promotions.
pub fn winner(actions: &[Action]) -> Result<usize> {
	if actions.is_empty() || actions.len() > 32 {
		return Err(StateError::Peer("CONTROL_CANDIDATE_LIMIT"));
	}
	for action in actions {
		action.validate()?;
	}
	let mut maximal = Vec::new();
	for (index, action) in actions.iter().enumerate() {
		let mut dominated = false;
		for (other_index, other) in actions.iter().enumerate() {
			if index != other_index && other.observes(action)? {
				if action.observes(other)? {
					return Err(StateError::Peer("CONTROL_CAUSAL_CYCLE"));
				}
				dominated = true;
			}
		}
		if !dominated {
			maximal.push(index);
		}
	}
	let assignment = maximal
		.iter()
		.max_by_key(|i| clock_tuple(&actions[**i].assignment).expect("validated clock"))
		.ok_or(StateError::Peer("CONTROL_CAUSAL_CYCLE"))?;
	let primary = actions[*assignment].primary;
	maximal
		.into_iter()
		.max_by_key(|i| {
			(
				actions[*i].clock.site_id == primary.as_bytes(),
				clock_tuple(&actions[*i].clock).expect("validated clock"),
			)
		})
		.ok_or(StateError::Peer("CONTROL_CAUSAL_CYCLE"))
}
