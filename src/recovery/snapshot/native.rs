//! Inert native obligations. Importing these records never grants S3 ownership.
use super::{
	ExportRequest,
	store::{Record, Writer},
};
use crate::state::{Result, StateError};
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

const FRAGMENT: usize = 240 * 1024;
struct Input {
	kind: i32,
	table: &'static str,
	identity: &'static str,
	predicate: &'static str,
	label: &'static str,
}
const INPUTS: &[Input] = &[
	Input {
		kind: 15,
		table: "hydra.native_aux_attempt",
		identity: "convert_to(t.kind||'/','UTF8')||uuid_send(t.subject_id)||uuid_send(t.source_id)||int8send(t.ordinal)",
		predicate: "NOT EXISTS(SELECT 1 FROM hydra.native_aux_receipt r WHERE (r.kind,r.subject_id,r.source_id,r.ordinal)=(t.kind,t.subject_id,t.source_id,t.ordinal) AND r.restored_generation=(SELECT active_generation FROM hydra.projection_state))",
		label: "native_aux_attempt",
	},
	Input {
		kind: 16,
		table: "hydra.native_aux_receipt",
		identity: "convert_to(t.kind||'/','UTF8')||uuid_send(t.subject_id)||uuid_send(t.source_id)||int8send(t.ordinal)",
		predicate: "t.restored_generation IS DISTINCT FROM (SELECT active_generation FROM hydra.projection_state)",
		label: "native_aux_receipt",
	},
	Input {
		kind: 13,
		table: "observation_checkpoint",
		identity: "uuid_send(t.source_id)",
		predicate: "true",
		label: "observation_checkpoint",
	},
	Input {
		kind: 14,
		table: "observed_object",
		identity: "uuid_send(t.id)",
		predicate: "EXISTS(SELECT 1 FROM observation_checkpoint c WHERE c.source_id=t.source_id AND c.mode_epoch=t.observation_generation)",
		label: "observed_object",
	},
	Input {
		kind: 5,
		table: "operation",
		identity: "uuid_send(t.id)",
		predicate: "EXISTS(SELECT 1 FROM mutation_attempt m WHERE m.operation_id=t.id AND m.request_phase IN ('create_dispatched','staging','publish_armed','publish_dispatched','native_completed'))",
		label: "operation",
	},
	Input {
		kind: 6,
		table: "mutation_attempt",
		identity: "uuid_send(t.id)",
		predicate: "t.request_phase IN ('create_dispatched','staging','publish_armed','publish_dispatched','native_completed')",
		label: "mutation_attempt",
	},
	Input {
		kind: 7,
		table: "hydra.native_response_receipt",
		identity: "uuid_send(t.attempt_id)||uuid_send(t.source_id)||convert_to(t.stage,'UTF8')",
		predicate: "t.restored_generation IS NULL",
		label: "native_receipt",
	},
	Input {
		kind: 8,
		table: "multipart_part_write",
		identity: "uuid_send(t.id)",
		predicate: "t.state IN ('receiving','validated') OR EXISTS(SELECT 1 FROM multipart_part_native n WHERE n.write_id=t.id AND n.state IN ('prepared','dispatched','indeterminate'))",
		label: "multipart_write",
	},
	Input {
		kind: 9,
		table: "multipart_part_native",
		identity: "uuid_send(t.write_id)||uuid_send(t.source_id)",
		predicate: "t.state IN ('prepared','dispatched','indeterminate')",
		label: "multipart_native",
	},
	Input {
		kind: 10,
		table: "native_policy_attempt",
		identity: "uuid_send(t.id)",
		predicate: "t.state IN ('dispatched','unknown')",
		label: "native_policy",
	},
	Input {
		kind: 11,
		table: "probe_run",
		identity: "convert_to('run/','UTF8')||uuid_send(t.id)",
		predicate: "t.cleanup_status<>'clean'",
		label: "probe_run",
	},
	Input {
		kind: 11,
		table: "probe_intent",
		identity: "convert_to('intent/','UTF8')||uuid_send(t.id)",
		predicate: "EXISTS(SELECT 1 FROM probe_run r WHERE r.id=t.run_id AND r.cleanup_status<>'clean')",
		label: "probe_intent",
	},
];

pub(super) async fn capture(tx: &Transaction<'_>, writer: &Writer<'_>, request: &ExportRequest, epoch: Uuid) -> Result<()> {
	for input in INPUTS {
		walk(tx, writer, request, epoch, input).await?;
	}
	Ok(())
}
async fn walk(tx: &Transaction<'_>, writer: &Writer<'_>, request: &ExportRequest, epoch: Uuid, input: &Input) -> Result<()> {
	// SQL fragments are fixed internal descriptors, never remote table/field names.
	let row = if input.kind == 13 {
		"to_jsonb(t)-ARRAY['lease_owner','lease_token','lease_until','requested_operation','pendingPage']||jsonb_build_object('baseline',t.baseline-'pendingPage')"
	} else {
		"to_jsonb(t)"
	};
	let clocks = if input.kind == 13 {
		",'observeClock',(SELECT to_jsonb(clock) FROM config_register WHERE entity_type='bindings' AND entity_id=t.binding_id AND field_path='observe_external'),'modeClock',(SELECT to_jsonb(clock) FROM config_register WHERE entity_type='bindings' AND entity_id=t.binding_id AND field_path='mode_epoch')"
	} else {
		""
	};
	let body = format!("convert_to(jsonb_build_object('kind','{}','row',{row}{clocks})::text,'UTF8')", input.label);
	let predicate = format!(
		"({}) OR EXISTS(SELECT 1 FROM hydra.snapshot_record_index i JOIN hydra.snapshot_pin p ON p.snapshot_id=i.snapshot_id WHERE p.kind='semantic_base' AND i.record_type={} AND i.identity={})",
		input.predicate, input.kind, input.identity
	);
	if matches!(input.kind, 13 | 14) {
		return observer_page(tx, writer, request, epoch, input, &body).await;
	}
	let page = format!(
		"SELECT {} AS identity,octet_length({body})::bigint FROM {} t WHERE ({predicate}) AND ($1::bytea IS NULL OR {}>$1) ORDER BY {} LIMIT 16",
		input.identity, input.table, input.identity, input.identity
	);
	let read = format!(
		"SELECT substring({body} FROM $2::integer FOR $3::integer) FROM {} t WHERE {}=$1",
		input.table, input.identity
	);
	let mut after: Option<Vec<u8>> = None;
	loop {
		let rows = tx.query(&page, &[&after]).await?;
		if rows.is_empty() {
			break;
		}
		for row in rows {
			let identity: Vec<u8> = row.get(0);
			let size: i64 = row.get(1);
			if !(1..=32 * 1024 * 1024).contains(&size) {
				return Err(StateError::Peer("SNAPSHOT_NATIVE_METADATA_LIMIT"));
			}
			if matches!(input.kind, 13 | 14) && size > FRAGMENT as i64 {
				return Err(StateError::Peer("SNAPSHOT_OBSERVER_RECORD_LIMIT"));
			}
			writer.replace_identity(input.kind, request.context.site, &identity).await?;
			let fragments = (size as usize).div_ceil(FRAGMENT);
			let mut whole = Sha256::new();
			for fragment in 0..fragments {
				let offset = i32::try_from(fragment * FRAGMENT + 1).map_err(|_| StateError::Configuration)?;
				let bytes: Vec<u8> = tx.query_one(&read, &[&identity, &offset, &(FRAGMENT as i32)]).await?.get(0);
				whole.update(&bytes);
				let mut record = Record::new(input.kind, identity.clone(), request.context.site, epoch, bytes);
				record.header.fragment = fragment as u32;
				record.header.fragments = fragments as u32;
				record.header.whole_payload_bytes = size as u64;
				record.header.whole_payload_sha256 = vec![0; 32];
				writer.put(vec![record]).await?;
			}
			writer.whole_hash(input.kind, request.context.site, &identity, &whole.finalize()).await?;
			after = Some(identity);
		}
	}
	Ok(())
}

async fn observer_page(tx: &Transaction<'_>, writer: &Writer<'_>, request: &ExportRequest, epoch: Uuid, input: &Input, body: &str) -> Result<()> {
	let sql = format!(
		"WITH page AS (SELECT {} AS identity,{body} AS payload FROM {} t WHERE ({}) AND ($1::bytea IS NULL OR {}>$1) ORDER BY {} LIMIT 100), bounded AS (SELECT *,sum(octet_length(payload)+256) OVER(ORDER BY identity) AS bytes,row_number() OVER(ORDER BY identity) AS position FROM page) SELECT identity,CASE WHEN octet_length(payload)<=$2 THEN payload ELSE ''::bytea END,octet_length(payload)<=$2 FROM bounded WHERE bytes<=524288 OR position=1 ORDER BY identity",
		input.identity, input.table, input.predicate, input.identity, input.identity
	);
	let mut after: Option<Vec<u8>> = None;
	loop {
		let rows = tx.query(&sql, &[&after, &(FRAGMENT as i32)]).await?;
		if rows.is_empty() {
			return Ok(());
		}
		let mut records = Vec::new();
		for row in rows {
			if !row.get::<_, bool>(2) {
				return Err(StateError::Peer("SNAPSHOT_OBSERVER_RECORD_LIMIT"));
			}
			let identity: Vec<u8> = row.get(0);
			let payload: Vec<u8> = row.get(1);
			records.push(Record::new(input.kind, identity.clone(), request.context.site, epoch, payload));
			after = Some(identity);
		}
		writer.put(records).await?;
	}
}
