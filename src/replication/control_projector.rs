use super::{ConfigMutation, config, config_project, control, control_order, journal::Context};
use crate::{
	security::KeyRing,
	state::{Result, StateError},
};
use prost::Message;
use std::collections::{BTreeMap, BTreeSet};
use tokio_postgres::Transaction;
use uuid::Uuid;

async fn project(tx: &Transaction<'_>, context: Context, keyring: &KeyRing, entities: &BTreeSet<(String, Uuid)>) -> Result<()> {
	if super::control_namespaces::find(tx).await?.is_some() {
		return Err(StateError::Peer("NAMESPACE_COLLISION"));
	}
	config_project::prepare_namespaces(tx, entities).await?;
	let mut ordered = entities.iter().collect::<Vec<_>>();
	ordered.sort_by_key(|(kind, _)| config_project::order(kind));
	let bindings = entities.iter().filter_map(|(kind, id)| (kind == "bindings").then_some(*id)).collect::<Vec<_>>();
	let mut prepared = false;
	for (kind, id) in ordered {
		if kind == "bindings" && !prepared {
			config_project::prepare_bindings(tx, &bindings).await?;
			prepared = true;
		}
		config_project::project(tx, context, keyring, kind, *id, true).await?;
	}
	config_project::check_bindings(tx, &bindings).await?;
	let mut buckets = BTreeSet::new();
	for (kind, id) in entities {
		match kind.as_str() {
			"buckets"|"policies"=>{buckets.insert(*id);},
			"sources"|"credentials"=>{
				for row in tx.query("SELECT DISTINCT b.bucket_id FROM bucket_source b JOIN source_connection s ON s.id=b.source_id WHERE ($2='sources' AND s.id=$1) OR ($2='credentials' AND s.credential_id=$1)", &[&id,&kind]).await? {buckets.insert(row.get(0));}
			},
			"bindings"=>{if let Some(r)=tx.query_opt("SELECT bucket_id FROM bucket_source WHERE id=$1", &[&id]).await? {buckets.insert(r.get(0));}},
			_=>{},
		}
	}
	for bucket in buckets {
		super::projection_revision::policy(tx, bucket, false).await?;
		super::binding_compatibility::bucket(tx, bucket).await?;
	}
	for (kind, id) in entities {
		if kind == "policies" {
			super::policy_projection::schedule(tx, *id).await?;
		}
	}
	if tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM ui_user) AND NOT EXISTS(SELECT 1 FROM ui_user WHERE role='full_access' AND state='active' AND NOT deleted)",
			&[],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Peer("LAST_ADMIN_INVARIANT"));
	}
	Ok(())
}

async fn block_admin_loser(tx: &Transaction<'_>) -> Result<(Uuid, Uuid)> {
	let rows=tx.query("SELECT DISTINCT p.producer_site,p.action_id,p.mutation_bytes FROM control_proposal p JOIN config_register r ON r.entity_type=p.entity_type AND r.entity_id=p.entity_id AND r.field_path=p.field_path AND r.origin_site=p.producer_site AND (r.clock).action_id=p.action_id JOIN control_action a ON a.producer_site=p.producer_site AND a.action_id=p.action_id WHERE p.entity_type='users' AND a.state<>'blocked' AND ((p.field_path='state' AND r.value<>'\"active\"') OR (p.field_path='role' AND r.value<>'\"full_access\"') OR (p.field_path='deleted' AND r.value='true')) ORDER BY p.producer_site,p.action_id",&[]).await?;
	block_loser(tx, rows, "LAST_ADMIN_INVARIANT").await
}

async fn block_namespace_loser(tx: &Transaction<'_>) -> Result<(Uuid, Uuid)> {
	let conflict = super::control_namespaces::find(tx).await?.ok_or(StateError::Peer("NAMESPACE_COLLISION"))?;
	let rows=tx.query("SELECT DISTINCT p.producer_site,p.action_id,p.mutation_bytes FROM control_proposal p JOIN config_register r ON r.entity_type=p.entity_type AND r.entity_id=p.entity_id AND r.field_path=p.field_path AND r.origin_site=p.producer_site AND (r.clock).action_id=p.action_id JOIN control_action a ON a.producer_site=p.producer_site AND a.action_id=p.action_id WHERE p.entity_type=$1 AND p.entity_id=ANY($2) AND p.field_path=ANY($3) AND a.state<>'blocked' ORDER BY p.producer_site,p.action_id",&[&conflict.kind,&conflict.ids,&conflict.fields]).await?;
	block_loser(tx, rows, "NAMESPACE_COLLISION").await
}

async fn block_loser(tx: &Transaction<'_>, rows: Vec<tokio_postgres::Row>, reason: &str) -> Result<(Uuid, Uuid)> {
	let mut latest = BTreeMap::new();
	for row in rows {
		let mutation = ConfigMutation::decode(row.get::<_, Vec<u8>>(2).as_slice()).map_err(|_| StateError::Peer("STORED_CONTROL_INVALID"))?;
		let action = control::action(&mutation)?;
		let site: Uuid = row.get(0);
		let id: Uuid = row.get(1);
		if latest
			.get(&site)
			.is_none_or(|(_, old): &(Uuid, control_order::Action)| old.ordinal < action.ordinal)
		{
			latest.insert(site, (id, action));
		}
	}
	let choices = latest.into_iter().map(|(site, (id, action))| (site, id, action)).collect::<Vec<_>>();
	if choices.len() < 2 || choices.len() > 32 {
		return Err(StateError::Peer("LAST_ADMIN_INVARIANT"));
	}
	let mut frontier = Vec::new();
	for (index, (_, _, action)) in choices.iter().enumerate() {
		let mut dominated = false;
		for (other_index, (_, _, other)) in choices.iter().enumerate() {
			if index != other_index && other.observes(action)? {
				dominated = true;
			}
		}
		if !dominated {
			frontier.push(index);
		}
	}
	let actions = frontier.iter().map(|i| choices[*i].2.clone()).collect::<Vec<_>>();
	control_order::winner(&actions)?;
	let primary = actions
		.iter()
		.max_by_key(|a| config::clock_tuple(&a.assignment).expect("validated clock"))
		.ok_or(StateError::Peer("CONTROL_CONSTRAINT_LIMIT"))?
		.primary;
	let loser = *frontier
		.iter()
		.min_by_key(|i| (choices[**i].0 == primary, config::clock_tuple(&choices[**i].2.clock).expect("validated clock")))
		.ok_or(StateError::Peer("LAST_ADMIN_INVARIANT"))?;
	if frontier.len() < 2 {
		return Err(StateError::Peer("LAST_ADMIN_INVARIANT"));
	}
	let (site, id, _) = &choices[loser];
	tx.execute(
		"UPDATE control_action SET state='blocked',reason=$3 WHERE producer_site=$1 AND action_id=$2",
		&[site, id, &reason],
	)
	.await?;
	Ok((*site, *id))
}

async fn reselect_group(
	tx: &Transaction<'_>,
	context: Context,
	keyring: &KeyRing,
	site: Uuid,
	action: Uuid,
	entities: &mut BTreeSet<(String, Uuid)>,
) -> Result<()> {
	let rows=tx.query("SELECT entity_type,entity_id,field_path,mutation_bytes FROM control_proposal WHERE producer_site=$1 AND action_id=$2 ORDER BY entity_type,entity_id,field_path",&[&site,&action]).await?;
	for row in rows {
		let kind: String = row.get(0);
		let id: Uuid = row.get(1);
		let field: String = row.get(2);
		let remaining=tx.query_opt("SELECT p.mutation_bytes FROM control_proposal p JOIN control_action a ON a.producer_site=p.producer_site AND a.action_id=p.action_id WHERE p.entity_type=$1 AND p.entity_id=$2 AND p.field_path=$3 AND a.state<>'blocked' ORDER BY p.ordinal DESC LIMIT 1",&[&kind,&id,&field]).await?;
		if let Some(remaining) = remaining {
			let value = ConfigMutation::decode(remaining.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Peer("STORED_CONTROL_INVALID"))?;
			config::apply_field(tx, context, keyring, &value).await?;
		} else {
			tx.execute(
				"DELETE FROM config_register WHERE entity_type=$1 AND entity_id=$2 AND field_path=$3",
				&[&kind, &id, &field],
			)
			.await?;
		}
		entities.insert((kind, id));
	}
	Ok(())
}

pub async fn apply_group(tx: &Transaction<'_>, context: Context, keyring: &KeyRing, values: &[ConfigMutation]) -> Result<()> {
	apply_inner(tx, context, keyring, values, false).await
}
pub(crate) async fn apply_historical_group(tx: &Transaction<'_>, context: Context, keyring: &KeyRing, values: &[ConfigMutation]) -> Result<()> {
	apply_inner(tx, context, keyring, values, true).await
}
async fn apply_inner(tx: &Transaction<'_>, context: Context, keyring: &KeyRing, values: &[ConfigMutation], historical: bool) -> Result<()> {
	let Some(first) = values.first() else {
		return Err(StateError::Peer("ACTION_GROUP_BOUNDS"));
	};
	if values.len() > 64
		|| values.len() != first.action_group_count as usize
		|| values.iter().enumerate().any(|(i, v)| {
			v.action_id != first.action_id
				|| v.clock != first.clock
				|| v.control != first.control
				|| v.action_group_index as usize != i
				|| v.action_group_count != first.action_group_count
		}) {
		return Err(StateError::Peer("ACTION_GROUP_BOUNDS"));
	}
	tx.query_one("SELECT hydra.management_guard()", &[]).await?;
	if historical {
		control::ready_historical(tx, first).await?;
		let origin = super::wire::uuid(&first.clock.as_ref().ok_or(StateError::Configuration)?.site_id).map_err(|_| StateError::Configuration)?;
		let action = super::wire::uuid(&first.action_id).map_err(|_| StateError::Configuration)?;
		if tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM control_action WHERE producer_site=$1 AND action_id=$2 AND state='blocked')",
				&[&origin, &action],
			)
			.await?
			.get::<_, bool>(0)
		{
			return control::advance(tx, first).await;
		}
	} else {
		control::ready(tx, first).await?;
	}
	let mut entities = BTreeSet::new();
	for value in values {
		entities.insert(config::apply_field(tx, context, keyring, value).await?);
	}
	for _ in 0..32 {
		tx.batch_execute("SAVEPOINT control_physical").await?;
		match project(tx, context, keyring, &entities).await {
			Ok(()) => {
				tx.batch_execute("RELEASE SAVEPOINT control_physical").await?;
				control::advance(tx, first).await?;
				return Ok(());
			}
			Err(StateError::Peer(reason @ ("LAST_ADMIN_INVARIANT" | "NAMESPACE_COLLISION"))) => {
				tx.batch_execute("ROLLBACK TO SAVEPOINT control_physical; RELEASE SAVEPOINT control_physical")
					.await?;
				let (site, action) = if reason == "NAMESPACE_COLLISION" {
					block_namespace_loser(tx).await?
				} else {
					block_admin_loser(tx).await?
				};
				reselect_group(tx, context, keyring, site, action, &mut entities).await?;
				tx.execute(
					"INSERT INTO audit_event(id,actor_kind,actor_id,action,resource_refs,result,reason) VALUES($1,'peer',$2,'control_conflict',$3,'blocked',$4)",
					&[&Uuid::new_v4(), &site, &vec![action], &reason],
				)
				.await?;
			}
			Err(error) => {
				tx.batch_execute("ROLLBACK TO SAVEPOINT control_physical; RELEASE SAVEPOINT control_physical")
					.await?;
				return Err(error);
			}
		}
	}
	Err(StateError::Peer("CONTROL_CONSTRAINT_LIMIT"))
}
