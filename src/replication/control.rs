pub use super::control_projector::apply_group;
pub(crate) use super::control_projector::apply_historical_group;
use super::{
	ConfigMutation, ControlContext, ManagementPosition, config_schema,
	control_order::{self, Action},
	journal::Context,
};
use crate::state::{Result, StateError};
use prost::Message;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use tokio_postgres::Transaction;
use uuid::Uuid;

pub fn action(value: &ConfigMutation) -> Result<Action> {
	let context = value.control.as_ref().ok_or(StateError::Peer("CONTROL_CONTEXT_MISSING"))?;
	let mut observed = BTreeMap::new();
	if context.observed.len() > 32 {
		return Err(StateError::Peer("CONTROL_CONTEXT_LIMIT"));
	}
	for position in &context.observed {
		let site = super::wire::uuid(&position.site_id).map_err(|_| StateError::Peer("CONTROL_ORIGIN"))?;
		if observed.insert(site, position.ordinal).is_some() {
			return Err(StateError::Peer("CONTROL_DUPLICATE_ORIGIN"));
		}
	}
	let result = Action {
		clock: value.clock.clone().ok_or(StateError::Peer("CLOCK_MISSING"))?,
		ordinal: context.ordinal,
		observed,
		primary: super::wire::uuid(&context.primary_site_id).map_err(|_| StateError::Peer("CONTROL_PRIMARY"))?,
		assignment: context.primary_assignment_clock.clone().ok_or(StateError::Peer("CONTROL_ASSIGNMENT"))?,
	};
	control_order::winner(std::slice::from_ref(&result))?;
	Ok(result)
}

pub async fn next(tx: &Transaction<'_>, context: Context) -> Result<ControlContext> {
	let rows = tx
		.query("SELECT producer_site,ordinal::bigint FROM management_frontier ORDER BY producer_site", &[])
		.await?;
	if rows.len() > 32 {
		return Err(StateError::Peer("CONTROL_CONTEXT_LIMIT"));
	}
	let own = rows.iter().find(|r| r.get::<_, Uuid>(0) == context.site).map_or(0, |r| r.get::<_, i64>(1));
	Ok(ControlContext {
		ordinal: u64::try_from(own.checked_add(1).ok_or(StateError::Conflict)?).map_err(|_| StateError::Conflict)?,
		observed: rows
			.iter()
			.map(|r| ManagementPosition {
				site_id: r.get::<_, Uuid>(0).as_bytes().to_vec(),
				ordinal: r.get::<_, i64>(1) as u64,
			})
			.collect(),
		primary_site_id: super::primary::current(tx, context.primary).await?.as_bytes().to_vec(),
		primary_assignment_clock: Some(super::primary::clock(tx, context.primary).await?),
	})
}

pub async fn ready(tx: &Transaction<'_>, value: &ConfigMutation) -> Result<()> {
	ready_inner(tx, value, false).await
}
pub(crate) async fn ready_historical(tx: &Transaction<'_>, value: &ConfigMutation) -> Result<()> {
	ready_inner(tx, value, true).await
}
async fn ready_inner(tx: &Transaction<'_>, value: &ConfigMutation, historical: bool) -> Result<()> {
	let action = action(value)?;
	let (utc, counter, site, id) = super::config::clock_tuple(&action.assignment)?;
	let assignment = tx
		.query_opt(
			"SELECT primary_site,event_clock=ROW($2::bigint,$3::bigint,$4,$1)::action_clock FROM primary_change_history WHERE action_id=$1",
			&[&id, &utc, &counter, &site],
		)
		.await?
		.ok_or(StateError::Peer("PENDING_PRIMARY_ASSIGNMENT"))?;
	if assignment.get::<_, Uuid>(0) != action.primary || !assignment.get::<_, bool>(1) {
		return Err(StateError::Peer("CONTROL_PRIMARY_CONTEXT"));
	}
	if !tx
		.query_one("SELECT EXISTS(SELECT 1 FROM site WHERE id=$1 AND (NOT deleted OR ($2 AND EXISTS(SELECT 1 FROM control_action WHERE producer_site=$1 AND action_id=$3 AND state IN ('applied','blocked','superseded')))))", &[&action.site()?,&historical,&super::wire::uuid(&value.action_id).map_err(|_|StateError::Configuration)?])
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Peer("CONTROL_UNKNOWN_ORIGIN"));
	}
	let own = action.site()?;
	if !tx
		.query_one(
			"SELECT COALESCE((SELECT ordinal FROM management_frontier WHERE producer_site=$1),0)>=$2",
			&[&own, &((action.ordinal - 1) as i64)],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Peer("PENDING_CONTROL_DEPENDENCY"));
	}
	for (site, ordinal) in action.observed {
		if !tx
			.query_one(
				"SELECT COALESCE((SELECT ordinal>=$2 FROM management_frontier WHERE producer_site=$1),$2::bigint=0)",
				&[&site, &i64::try_from(ordinal).map_err(|_| StateError::Peer("CONTROL_COUNTER"))?],
			)
			.await?
			.get::<_, bool>(0)
		{
			return Err(StateError::Peer("PENDING_CONTROL_DEPENDENCY"));
		}
	}
	Ok(())
}

pub async fn advance(tx: &Transaction<'_>, value: &ConfigMutation) -> Result<()> {
	let action = action(value)?;
	tx.execute("INSERT INTO management_frontier(producer_site,ordinal) VALUES($1,$2) ON CONFLICT(producer_site) DO UPDATE SET ordinal=GREATEST(management_frontier.ordinal,excluded.ordinal)",&[&action.site()?,&(action.ordinal as i64)]).await?;
	Ok(())
}

/// Retain immutable evidence, including blocked actions, without selecting a winner.
pub(crate) async fn record_proposal(tx: &Transaction<'_>, value: &ConfigMutation) -> Result<()> {
	let a = action(value)?;
	let site = a.site()?;
	let id = super::wire::uuid(&value.entity_id).map_err(|_| StateError::Peer("CONFIG_ID"))?;
	let event = super::wire::uuid(&value.action_id).map_err(|_| StateError::Peer("CONFIG_ACTION"))?;
	let bytes = value.encode_to_vec();
	let context = value.control.as_ref().ok_or(StateError::Peer("CONTROL_CONTEXT_MISSING"))?.encode_to_vec();
	let (utc, counter, _, clock_action) = super::config::clock_tuple(&a.clock)?;
	if event != clock_action {
		return Err(StateError::Peer("CONTROL_ACTION_CLOCK"));
	}
	tx.execute("INSERT INTO control_action(producer_site,action_id,ordinal,context_bytes,event_clock) VALUES($1,$2,$3,$4,ROW($5::bigint,$6::bigint,$1,$2)::action_clock) ON CONFLICT DO NOTHING",&[&site,&event,&(a.ordinal as i64),&context,&utc,&counter]).await?;
	let same:bool=tx.query_one("SELECT ordinal=$3 AND context_bytes=$4 AND event_clock=ROW($5::bigint,$6::bigint,$1,$2)::action_clock FROM control_action WHERE producer_site=$1 AND action_id=$2",&[&site,&event,&(a.ordinal as i64),&context,&utc,&counter]).await?.get(0);
	if !same {
		return Err(StateError::Peer("CONTROL_ACTION_EQUIVOCATION"));
	}
	tx.execute("INSERT INTO control_proposal(entity_type,entity_id,field_path,producer_site,action_id,ordinal,mutation_bytes) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING",&[&value.entity_type,&id,&value.field_path,&site,&event,&(a.ordinal as i64),&bytes]).await?;
	let stored: Vec<u8> = tx
		.query_one(
			"SELECT mutation_bytes FROM control_proposal WHERE entity_type=$1 AND entity_id=$2 AND field_path=$3 AND producer_site=$4 AND action_id=$5",
			&[&value.entity_type, &id, &value.field_path, &site, &event],
		)
		.await?
		.get(0);
	if stored != bytes {
		return Err(StateError::Peer("CONTROL_FIELD_EQUIVOCATION"));
	}
	Ok(())
}

/// Only the complete causal frontier selects a field after proposal registration.
pub async fn selected(tx: &Transaction<'_>, value: &ConfigMutation) -> Result<ConfigMutation> {
	record_proposal(tx, value).await?;
	let id = super::wire::uuid(&value.entity_id).map_err(|_| StateError::Peer("CONFIG_ID"))?;
	let rows=tx.query("SELECT DISTINCT ON(p.producer_site) p.mutation_bytes FROM control_proposal p JOIN control_action a ON a.producer_site=p.producer_site AND a.action_id=p.action_id WHERE p.entity_type=$1 AND p.entity_id=$2 AND p.field_path=$3 AND a.state<>'blocked' ORDER BY p.producer_site,p.ordinal DESC",&[&value.entity_type,&id,&value.field_path]).await?;
	if rows.len() > 32 {
		return Err(StateError::Peer("CONTROL_CANDIDATE_LIMIT"));
	}
	let proposals = rows
		.iter()
		.map(|r| ConfigMutation::decode(r.get::<_, Vec<u8>>(0).as_slice()).map_err(|_| StateError::Peer("STORED_CONTROL_INVALID")))
		.collect::<Result<Vec<_>>>()?;
	let actions = proposals.iter().map(action).collect::<Result<Vec<_>>>()?;
	Ok(proposals[control_order::winner(&actions)?].clone())
}

pub async fn baseline(tx: &Transaction<'_>, kind: &str, id: Uuid) -> Result<()> {
	if kind == "secrets" {
		if let Some(row) = tx
			.query_opt(
				"SELECT purpose,owner_id,key_id,nonce,ciphertext,schema_version FROM encrypted_secret WHERE id=$1",
				&[&id],
			)
			.await?
		{
			let value = super::CipherEnvelope {
				algorithm: "AES-256-GCM".into(),
				key_id: row.get::<_, Uuid>(2).to_string(),
				nonce: row.get(3),
				ciphertext_and_tag: row.get(4),
				secret_id: id.as_bytes().to_vec(),
				purpose: row.get(0),
				owner_id: row.get::<_, Uuid>(1).as_bytes().to_vec(),
				format_version: row.get::<_, i32>(5) as u32,
			};
			set_baseline(tx, kind, id, "cipher", &Sha256::digest(value.encode_to_vec())).await?;
		}
		return Ok(());
	}
	let Some(schema) = config_schema::schema(kind) else { return Ok(()) };
	let row = if kind == "settings" {
		tx.query_opt(&schema.select(), &[]).await?
	} else {
		tx.query_opt(&schema.select(), &[&id]).await?
	};
	if let Some(row) = row {
		let value: Value = row.get(0);
		for (field, value) in value.as_object().ok_or(StateError::Configuration)? {
			set_baseline(
				tx,
				kind,
				id,
				field,
				&Sha256::digest(serde_json::to_vec(value).map_err(|_| StateError::Configuration)?),
			)
			.await?;
		}
	}
	if kind == "users"
		&& let Some(row) = tx.query_opt("SELECT password_hash FROM local_credential WHERE user_id=$1", &[&id]).await?
	{
		use secrecy::ExposeSecret;
		let password = secrecy::SecretString::from(row.get::<_, String>(0));
		set_baseline(tx, kind, id, "password", &Sha256::digest(password.expose_secret().as_bytes())).await?;
	}
	if matches!(kind, "principals" | "keys") {
		let (table, col) = if kind == "keys" {
			("key_grant", "key_material_id")
		} else {
			("bucket_grant", "principal_id")
		};
		let grants:Value=tx.query_one(&format!("SELECT COALESCE(jsonb_agg(jsonb_build_object('bucket_id',bucket_id,'mode',mode,'simple_access',simple_access,'operations',operations) ORDER BY bucket_id),'[]') FROM {table} WHERE {col}=$1"),&[&id]).await?.get(0);
		set_baseline(
			tx,
			kind,
			id,
			"grants",
			&Sha256::digest(serde_json::to_vec(&grants).map_err(|_| StateError::Configuration)?),
		)
		.await?;
		if kind == "keys" {
			let binding: Value = tx
				.query_one(
					"SELECT COALESCE((SELECT jsonb_build_object('principal_id',principal_id,'enabled',enabled) FROM client_key_binding WHERE key_material_id=$1),'null')",
					&[&id],
				)
				.await?
				.get(0);
			set_baseline(
				tx,
				kind,
				id,
				"client_binding",
				&Sha256::digest(serde_json::to_vec(&binding).map_err(|_| StateError::Configuration)?),
			)
			.await?;
		}
	}
	Ok(())
}

pub async fn set_baseline(tx: &Transaction<'_>, kind: &str, id: Uuid, field: &str, hash: &[u8]) -> Result<()> {
	tx.execute("INSERT INTO config_capture_baseline(entity_type,entity_id,field_path,semantic_hash) VALUES($1,$2,$3,$4) ON CONFLICT(entity_type,entity_id,field_path) DO UPDATE SET semantic_hash=excluded.semantic_hash",&[&kind,&id,&field,&hash]).await?;
	Ok(())
}

/// Upgrade bookkeeping only. Original outbox bytes are read, never regenerated.
pub async fn initialize_baseline(tx: &Transaction<'_>, context: Context, keyring: &crate::security::KeyRing) -> Result<()> {
	let Some(row) = tx
		.query_opt("SELECT control_baseline_initialized FROM peer_local_state WHERE singleton FOR UPDATE", &[])
		.await?
	else {
		return Ok(());
	};
	if row.get::<_, bool>(0) {
		return Ok(());
	}
	let mut after = String::new();
	loop {
		let fields=tx.query("SELECT identity,(clock).utc_ms,(clock).logical_counter,(clock).action_id FROM local_projection_fact WHERE kind='config' AND identity>$1 ORDER BY identity LIMIT 128",&[&after]).await?;
		if fields.is_empty() {
			break;
		}
		for field in fields {
			after = field.get(0);
			let parts = after.splitn(3, ':').collect::<Vec<_>>();
			if parts.len() != 3 {
				return Err(StateError::Peer("LEGACY_CONFIG_IDENTITY"));
			}
			let id = Uuid::parse_str(parts[1]).map_err(|_| StateError::Peer("LEGACY_CONFIG_IDENTITY"))?;
			if tx
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM config_register WHERE entity_type=$1 AND entity_id=$2 AND field_path=$3)",
					&[&parts[0], &id, &parts[2]],
				)
				.await?
				.get::<_, bool>(0)
			{
				continue;
			}
			let utc: i64 = field.get(1);
			let counter: i64 = field.get(2);
			let action: Uuid = field.get(3);
			let rows=tx.query("SELECT payload FROM outbox_event WHERE payload_format='protobuf_event_v1' AND wire_schema=1 AND event_type='config_mutation' AND (event_clock).utc_ms=$1 AND (event_clock).logical_counter=$2 AND (event_clock).action_id=$3 LIMIT 65",&[&utc,&counter,&action]).await?;
			if rows.len() > 64 {
				return Err(StateError::Peer("LEGACY_ACTION_GROUP_LIMIT"));
			}
			for row in rows {
				let bytes: Vec<u8> = row.get(0);
				if bytes.len() > super::wire::MAX_EVENT {
					return Err(StateError::Peer("EVENT_SIZE_LIMIT"));
				}
				let payload = super::EventPayload::decode(bytes.as_slice()).map_err(|_| StateError::Peer("STORED_CONTROL_INVALID"))?;
				if let Some(super::event_payload::Record::ConfigMutation(value)) = payload.record
					&& value.entity_type == parts[0]
					&& value.entity_id == id.as_bytes()
					&& value.field_path == parts[2]
				{
					super::config::apply_field(tx, context, keyring, &value).await?;
				}
			}
		}
	}
	for kind in [
		"secrets",
		"users",
		"principals",
		"keys",
		"credentials",
		"sources",
		"buckets",
		"policies",
		"bindings",
		"sites",
		"settings",
	] {
		if kind == "secrets" {
			let mut after = Uuid::nil();
			loop {
				let rows = tx.query("SELECT id FROM encrypted_secret WHERE id>$1 ORDER BY id LIMIT 128", &[&after]).await?;
				if rows.is_empty() {
					break;
				}
				for row in rows {
					after = row.get(0);
					baseline(tx, kind, after).await?;
				}
			}
			continue;
		}
		let schema = config_schema::schema(kind).ok_or(StateError::Configuration)?;
		if kind == "settings" {
			baseline(tx, kind, context.installation).await?;
			continue;
		}
		let mut after = Uuid::nil();
		loop {
			let rows = tx
				.query(
					&format!(
						"SELECT {} FROM {} WHERE {}>$1 ORDER BY {} LIMIT 128",
						schema.key, schema.table, schema.key, schema.key
					),
					&[&after],
				)
				.await?;
			if rows.is_empty() {
				break;
			}
			for row in rows {
				after = row.get(0);
				baseline(tx, kind, after).await?;
			}
		}
	}
	tx.execute("UPDATE peer_local_state SET control_baseline_initialized=true WHERE singleton", &[])
		.await?;
	Ok(())
}
