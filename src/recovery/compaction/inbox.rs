use crate::state::{Result, StateError};
use tokio_postgres::Transaction;
use uuid::Uuid;

/// One peer and one bounded prefix. Compact identities and semantic bases outlive
/// transport bytes; pending events, conflicts and incomplete groups remain pinned.
pub(super) async fn prune(tx: &Transaction<'_>, limit: i64, age: i64) -> Result<(u64, u64)> {
	let peer=tx.query_opt("SELECT p.remote_site_id,p.remote_epoch,GREATEST(p.applied_seq,COALESCE(t.applied_through,0))::bigint,p.max_clock_ms,p.max_clock_counter FROM peer_state p LEFT JOIN hydra.peer_transport_segment t ON t.producer_site=p.remote_site_id AND t.epoch=p.remote_epoch AND t.generation=current_setting('hydra.projection_generation')::bigint WHERE p.remote_epoch IS NOT NULL AND EXISTS(SELECT 1 FROM inbox_event e WHERE e.sender_site=p.remote_site_id AND e.epoch=p.remote_epoch AND e.state='applied' AND e.received_at<=clock_timestamp()-($1::bigint*interval '1 second')) ORDER BY p.remote_site_id LIMIT 1 FOR UPDATE OF p SKIP LOCKED", &[&age]).await?;
	let Some(peer) = peer else { return Ok((0, 0)) };
	let sender: Uuid = peer.get(0);
	let epoch: Uuid = peer.get(1);
	let through: i64 = peer.get(2);
	let floor: i64 = tx
		.query_opt(
			"SELECT retained_floor FROM hydra.journal_floor WHERE producer_site=$1 AND epoch=$2 FOR UPDATE",
			&[&sender, &epoch],
		)
		.await?
		.map_or(1, |r| r.get(0));
	let rows=tx.query("SELECT e.sequence,e.event_id,e.envelope_hash,e.payload_hash::bytea,e.state='applied' AND e.received_at<=clock_timestamp()-($4::bigint*interval '1 second') AND e.applied_at<=clock_timestamp()-($4::bigint*interval '1 second') AND NOT EXISTS(SELECT 1 FROM peer_pending_conflict c WHERE c.event_id=e.event_id) AND (e.action_group IS NULL OR EXISTS(SELECT 1 FROM peer_config_group g WHERE g.producer_site=e.sender_site AND g.action_id=e.action_group AND g.state='applied')) AND EXISTS(SELECT 1 FROM hydra.snapshot_record_index i JOIN hydra.snapshot_pin p ON p.snapshot_id=i.snapshot_id JOIN hydra.snapshot_manifest m ON m.id=i.snapshot_id WHERE p.kind='semantic_base' AND m.lifecycle='complete' AND i.record_type=1 AND i.producer_site=e.sender_site AND i.journal_epoch=e.epoch AND i.sequence=e.sequence AND i.identity=uuid_send(e.event_id) AND i.payload_hash=e.payload_hash),sha256(e.canonical_bytes),(octet_length(e.canonical_bytes)+octet_length(e.payload_bytes))::bigint FROM inbox_event e WHERE e.sender_site=$1 AND e.epoch=$2 AND e.sequence>=$3 AND e.sequence<=$5 ORDER BY e.sequence LIMIT $6 FOR UPDATE OF e", &[&sender,&epoch,&floor,&age,&through,&limit]).await?;
	let mut bytes = 0u64;
	let mut next = floor;
	let mut ids = Vec::new();
	for row in rows {
		let sequence: i64 = row.get(0);
		if sequence != next || !row.get::<_, bool>(4) {
			break;
		}
		let id: Uuid = row.get(1);
		let envelope: Vec<u8> = row.get(2);
		let payload: Vec<u8> = row.get(3);
		tx.execute("INSERT INTO hydra.compact_event_identity(producer_site,epoch,sequence,event_id,envelope_hash,payload_hash,canonical_hash) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING", &[&sender,&epoch,&sequence,&id,&envelope,&payload,&row.get::<_,Vec<u8>>(5)]).await?;
		let same: bool = tx
			.query_one(
				"SELECT event_id=$4 AND envelope_hash=$5 AND payload_hash=$6 FROM hydra.compact_event_identity WHERE producer_site=$1 AND epoch=$2 AND sequence=$3",
				&[&sender, &epoch, &sequence, &id, &envelope, &payload],
			)
			.await?
			.get(0);
		if !same {
			return Err(StateError::Peer("COMPACT_IDENTITY_CONFLICT"));
		}
		bytes = bytes
			.checked_add(u64::try_from(row.get::<_, i64>(6)).map_err(|_| StateError::Configuration)?)
			.ok_or(StateError::Configuration)?;
		ids.push(id);
		next = next.checked_add(1).ok_or(StateError::Configuration)?;
	}
	if !ids.is_empty() {
		tx.execute("INSERT INTO hydra.journal_floor(producer_site,epoch,retained_floor,clock_ms,clock_counter) VALUES($1,$2,$3,$4,$5) ON CONFLICT(producer_site,epoch) DO UPDATE SET retained_floor=GREATEST(journal_floor.retained_floor,excluded.retained_floor),clock_counter=CASE WHEN (journal_floor.clock_ms,journal_floor.clock_counter)<(excluded.clock_ms,excluded.clock_counter) THEN excluded.clock_counter ELSE journal_floor.clock_counter END,clock_ms=GREATEST(journal_floor.clock_ms,excluded.clock_ms),changed_at=clock_timestamp()", &[&sender,&epoch,&next,&peer.get::<_,i64>(3),&peer.get::<_,i64>(4)]).await?;
		tx.execute("DELETE FROM peer_dependency WHERE event_id=ANY($1)", &[&ids]).await?;
		tx.execute("DELETE FROM inbox_event WHERE event_id=ANY($1)", &[&ids]).await?;
	}
	Ok((ids.len() as u64, bytes))
}
