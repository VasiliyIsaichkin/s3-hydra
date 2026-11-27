use crate::{
	replication::{self as p, journal::Context},
	state::{Result, StateError, database::Pool, projection::Candidate},
};
use prost::Message;
use uuid::Uuid;
pub(super) async fn selected_secrets(pool: &Pool, context: Context, keys: &crate::security::KeyRing, candidate: &Candidate, snapshot: Uuid) -> Result<()> {
	let scoped = candidate.pool(pool);
	let mut after: Option<Vec<u8>> = None;
	loop {
		let mut db = scoped.get().await?;
		candidate.renew(&db).await?;
		let tx = db.transaction().await?;
		let rows=tx.query("WITH page AS (SELECT identity,header,payload FROM hydra.snapshot_staging_record WHERE snapshot_id=$1 AND record_type=1 AND ($2::bytea IS NULL OR identity>$2) ORDER BY identity LIMIT 100), bounded AS (SELECT *,sum(octet_length(header)+octet_length(payload)) OVER(ORDER BY identity) AS bytes FROM page) SELECT identity,header,payload FROM bounded WHERE bytes<=524288 ORDER BY identity", &[&snapshot,&after]).await?;
		if rows.is_empty() {
			break;
		}
		for row in rows {
			let header = p::SnapshotRecordHeader::decode(row.get::<_, Vec<u8>>(1).as_slice()).map_err(|_| StateError::Configuration)?;
			if header.cipher_required {
				let mut payload = p::EventPayload::decode(row.get::<_, Vec<u8>>(2).as_slice()).map_err(|_| StateError::Configuration)?;
				let Some(p::event_payload::Record::ConfigMutation(value)) = &mut payload.record else {
					return Err(StateError::Peer("SNAPSHOT_CIPHER_SELECTION"));
				};
				// Seed the selected legacy field before replaying obsolete groups.
				// Controlled v2/v3 facts select from the full proposal frontier later.
				if value.control.is_none() {
					p::config::apply_field(&tx, context, keys, value).await?;
				}
			}
			after = Some(row.get(0));
		}
		tx.commit().await?;
	}
	Ok(())
}
pub(super) async fn load(pool: &Pool, context: Context, candidate: &Candidate, snapshot: Uuid) -> Result<()> {
	let scoped = candidate.pool(pool);
	let db = scoped.get().await?;
	let bytes:Vec<u8>=db.query_opt("SELECT m.manifest_bytes FROM hydra.snapshot_manifest m JOIN hydra.snapshot_import_state s USING(id) WHERE m.id=$1 AND m.lifecycle='complete' AND m.direction='import' AND s.verified_at IS NOT NULL",&[&snapshot]).await?.ok_or(StateError::Peer("SNAPSHOT_NOT_VERIFIED"))?.get(0);
	let manifest = p::SnapshotManifest::decode(bytes.as_slice()).map_err(|_| StateError::Configuration)?;
	if manifest.installation_id != context.installation.as_bytes() {
		return Err(StateError::Peer("SNAPSHOT_INSTALLATION"));
	}
	drop(db);
	for kind in [2, 12, 3, 4] {
		let mut after: Option<(Uuid, Vec<u8>)> = None;
		loop {
			let mut db = scoped.get().await?;
			candidate.renew(&db).await?;
			let tx = db.transaction().await?;
			let (origin, id) = after.clone().map_or((None, None), |(o, i)| (Some(o), Some(i)));
			let rows=tx.query("SELECT producer_site,identity,payload FROM hydra.snapshot_staging_record WHERE snapshot_id=$1 AND record_type=$2 AND fragment=0 AND ($3::uuid IS NULL OR (producer_site,identity)>($3,$4)) ORDER BY producer_site,identity LIMIT 100",&[&snapshot,&kind,&origin,&id]).await?;
			if rows.is_empty() {
				break;
			}
			for row in rows {
				let raw: Vec<u8> = row.get(2);
				match kind {
					2 => {
						let v = p::SnapshotSiteFact::decode(raw.as_slice()).map_err(|_| StateError::Configuration)?;
						let id = p::wire::uuid(&v.site_id).map_err(|e| StateError::Peer(e.0))?;
						tx.execute(
							"INSERT INTO site(id,name,peer_address,deleted,desired_revision) VALUES($1,$2,$3,$4,$5) ON CONFLICT(id) DO UPDATE SET deleted=site.deleted OR excluded.deleted,desired_revision=GREATEST(site.desired_revision,excluded.desired_revision)",
							&[
								&id,
								&v.name,
								&(!v.peer_address.is_empty()).then_some(v.peer_address),
								&v.deleted,
								&i64::try_from(v.desired_revision).map_err(|_| StateError::Configuration)?,
							],
						)
						.await?;
					}
					12 => {
						let v = p::PrimaryChange::decode(raw.as_slice()).map_err(|_| StateError::Configuration)?;
						p::primary::apply_historical(&tx, &v).await?;
					}
					3 => {
						let v = p::SnapshotControlState::decode(raw.as_slice()).map_err(|_| StateError::Configuration)?;
						let site = p::wire::uuid(&v.producer_site_id).map_err(|e| StateError::Peer(e.0))?;
						let action = p::wire::uuid(&v.action_id).map_err(|e| StateError::Peer(e.0))?;
						let (utc, counter, clock_site, clock_action) = p::config::clock_tuple(v.event_clock.as_ref().ok_or(StateError::Configuration)?)?;
						if site != clock_site
							|| action != clock_action
							|| v.ordinal == 0 || v.ordinal > i64::MAX as u64
							|| !matches!(v.state.as_str(), "applied" | "blocked" | "superseded")
						{
							return Err(StateError::Peer("SNAPSHOT_CONTROL_STATE"));
						}
						let context = v.context.ok_or(StateError::Configuration)?.encode_to_vec();
						tx.execute("INSERT INTO control_action(producer_site,action_id,ordinal,context_bytes,event_clock,state,reason) VALUES($1,$2,$3,$4,ROW($5::bigint,$6::bigint,$1,$2)::action_clock,$7,$8) ON CONFLICT(producer_site,action_id) DO UPDATE SET state=CASE WHEN control_action.state='blocked' THEN 'blocked' ELSE excluded.state END,reason=COALESCE(control_action.reason,excluded.reason) WHERE control_action.ordinal=excluded.ordinal AND control_action.context_bytes=excluded.context_bytes AND control_action.event_clock=excluded.event_clock",&[&site,&action,&(v.ordinal as i64),&context,&utc,&counter,&v.state,&(!v.reason.is_empty()).then_some(v.reason)]).await?;
					}
					4 => {
						let v = p::SnapshotManagementFrontier::decode(raw.as_slice()).map_err(|_| StateError::Configuration)?;
						let site = p::wire::uuid(&v.producer_site_id).map_err(|e| StateError::Peer(e.0))?;
						tx.execute("INSERT INTO management_frontier(producer_site,ordinal) VALUES($1,$2) ON CONFLICT(producer_site) DO UPDATE SET ordinal=GREATEST(management_frontier.ordinal,excluded.ordinal)",&[&site,&i64::try_from(v.ordinal).map_err(|_|StateError::Configuration)?]).await?;
					}
					_ => return Err(StateError::Configuration),
				}
				after = Some((row.get(0), row.get(1)));
			}
			tx.commit().await?;
		}
	}
	Ok(())
}
