use super::{
	ExportRequest,
	store::{Record, Writer},
};
use crate::{
	replication::{Clock, ControlContext, PrimaryChange, SnapshotControlState, SnapshotManagementFrontier},
	state::{Result, StateError},
};
use prost::Message;
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(super) async fn capture(tx: &Transaction<'_>, writer: &Writer<'_>, request: &ExportRequest, epoch: Uuid) -> Result<()> {
	let mut after: Option<(Uuid, Uuid)> = None;
	loop {
		let (site, action) = after.map_or((None, None), |(s, a)| (Some(s), Some(a)));
		let rows=tx.query("SELECT producer_site,action_id,ordinal,context_bytes,(event_clock).utc_ms,(event_clock).logical_counter,state,reason FROM control_action WHERE $1::uuid IS NULL OR (producer_site,action_id)>($1,$2) ORDER BY producer_site,action_id LIMIT 100", &[&site,&action]).await?;
		if rows.is_empty() {
			break;
		}
		let mut records = Vec::new();
		for row in rows {
			let producer: Uuid = row.get(0);
			let action: Uuid = row.get(1);
			let context = ControlContext::decode(row.get::<_, Vec<u8>>(3).as_slice()).map_err(|_| StateError::Peer("SNAPSHOT_CONTROL_CONTEXT"))?;
			let state = SnapshotControlState {
				producer_site_id: producer.as_bytes().to_vec(),
				action_id: action.as_bytes().to_vec(),
				ordinal: row.get::<_, i64>(2) as u64,
				context: Some(context),
				event_clock: Some(Clock {
					utc_ms: row.get(4),
					logical_counter: row.get::<_, i64>(5) as u64,
					site_id: producer.as_bytes().to_vec(),
					action_id: action.as_bytes().to_vec(),
				}),
				state: row.get(6),
				reason: row.get::<_, Option<String>>(7).unwrap_or_default(),
			};
			records.push(Record::new(3, action.as_bytes().to_vec(), producer, epoch, state.encode_to_vec()));
			after = Some((producer, action));
		}
		writer.put(records).await?;
	}
	let mut after: Option<Uuid> = None;
	loop {
		let rows = tx
			.query(
				"SELECT producer_site,ordinal FROM management_frontier WHERE $1::uuid IS NULL OR producer_site>$1 ORDER BY producer_site LIMIT 100",
				&[&after],
			)
			.await?;
		if rows.is_empty() {
			break;
		}
		let mut records = Vec::new();
		for row in rows {
			let producer: Uuid = row.get(0);
			let value = SnapshotManagementFrontier {
				producer_site_id: producer.as_bytes().to_vec(),
				ordinal: row.get::<_, i64>(1) as u64,
			};
			records.push(Record::new(4, producer.as_bytes().to_vec(), producer, epoch, value.encode_to_vec()));
			after = Some(producer);
		}
		writer.put(records).await?;
	}
	let mut after: Option<Uuid> = None;
	loop {
		let rows=tx.query("SELECT action_id,primary_site,(event_clock).utc_ms,(event_clock).logical_counter,(event_clock).site_id FROM primary_change_history WHERE $1::uuid IS NULL OR action_id>$1 ORDER BY action_id LIMIT 100", &[&after]).await?;
		if rows.is_empty() {
			break;
		}
		let mut records = Vec::new();
		for row in rows {
			let action: Uuid = row.get(0);
			let primary: Uuid = row.get(1);
			let producer: Uuid = row.get(4);
			let value = PrimaryChange {
				action_id: action.as_bytes().to_vec(),
				primary_site_id: primary.as_bytes().to_vec(),
				clock: Some(Clock {
					utc_ms: row.get(2),
					logical_counter: row.get::<_, i64>(3) as u64,
					site_id: producer.as_bytes().to_vec(),
					action_id: action.as_bytes().to_vec(),
				}),
			};
			records.push(Record::new(12, action.as_bytes().to_vec(), producer, epoch, value.encode_to_vec()));
			after = Some(action);
		}
		writer.put(records).await?;
	}
	let _ = request;
	Ok(())
}
