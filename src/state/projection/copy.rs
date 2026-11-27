use super::{Candidate, Pool, Result, StateError};
use serde_json::Value;
use std::collections::BTreeMap;
use tokio_postgres::{IsolationLevel, Transaction};

struct Relation {
	name: String,
	keys: Vec<String>,
	columns: Vec<String>,
	parents: Vec<String>,
}
fn ident(value: &str) -> Result<String> {
	if value.is_empty() || !value.bytes().all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_') {
		return Err(StateError::Peer("PROJECTION_RELATION"));
	}
	Ok(format!("\"{value}\""))
}
async fn relations(tx: &Transaction<'_>, bank: i16) -> Result<Vec<Relation>> {
	let rows=tx.query("SELECT p.name,p.key_columns,ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid=to_regclass(format('hydra_projection_%s.%I',$1::smallint,p.name)) AND a.attnum>0 AND NOT a.attisdropped AND a.attgenerated='' ORDER BY a.attnum),ARRAY(SELECT DISTINCT parent.relname::text FROM pg_constraint c JOIN pg_class parent ON parent.oid=c.confrelid JOIN pg_namespace ns ON ns.oid=parent.relnamespace WHERE c.conrelid=to_regclass(format('hydra_projection_%s.%I',$1::smallint,p.name)) AND c.contype='f' AND ns.nspname=format('hydra_projection_%s',$1::smallint)) FROM hydra.projection_relation p ORDER BY p.name", &[&bank]).await?;
	let mut pending: BTreeMap<String, Relation> = rows
		.into_iter()
		.map(|r| {
			let name: String = r.get(0);
			(
				name.clone(),
				Relation {
					name,
					keys: r.get(1),
					columns: r.get(2),
					parents: r.get(3),
				},
			)
		})
		.collect();
	let mut result = Vec::new();
	while !pending.is_empty() {
		let next = pending
			.iter()
			.find(|(_, r)| r.parents.iter().all(|p| !pending.contains_key(p)))
			.map(|(name, _)| name.clone())
			.ok_or(StateError::Peer("PROJECTION_FOREIGN_KEY_CYCLE"))?;
		result.push(pending.remove(&next).ok_or(StateError::Conflict)?);
	}
	Ok(result)
}
impl Relation {
	fn page_sql(&self, bank: i16) -> Result<String> {
		let name = ident(&self.name)?;
		let keys = self.keys.iter().map(|k| ident(k)).collect::<Result<Vec<_>>>()?;
		let order = keys.iter().map(|k| format!("t.{k} NULLS LAST")).collect::<Vec<_>>().join(",");
		let selected = keys.iter().map(|k| format!("t.{k}")).collect::<Vec<_>>().join(",");
		let mut after = Vec::new();
		for (i, key) in keys.iter().enumerate() {
			let mut parts = keys[..i].iter().map(|k| format!("t.{k} IS NOT DISTINCT FROM k.{k}")).collect::<Vec<_>>();
			parts.push(format!("(t.{key}>k.{key} OR (k.{key} IS NOT NULL AND t.{key} IS NULL))"));
			after.push(format!("({})", parts.join(" AND ")));
		}
		let window = keys.iter().map(|k| format!("{k} NULLS LAST")).collect::<Vec<_>>().join(",");
		Ok(format!(
			"WITH page AS (SELECT to_jsonb(t) AS value,{selected} FROM hydra_projection_{bank}.{name} t CROSS JOIN LATERAL jsonb_populate_record(NULL::hydra_projection_{bank}.{name},$1::jsonb) k WHERE $1::jsonb IS NULL OR {} ORDER BY {order} LIMIT 1000), bounded AS (SELECT value,sum(octet_length(value::text)) OVER(ORDER BY {window}) AS total,row_number() OVER(ORDER BY {window}) AS position FROM page) SELECT value FROM bounded WHERE total<=524288 OR position=1 ORDER BY position",
			after.join(" OR ")
		))
	}
	fn insert_sql(&self, bank: i16) -> Result<String> {
		let name = ident(&self.name)?;
		let columns = self.columns.iter().map(|k| ident(k)).collect::<Result<Vec<_>>>()?.join(",");
		let values = self
			.columns
			.iter()
			.map(|k| ident(k).map(|k| format!("r.{k}")))
			.collect::<Result<Vec<_>>>()?
			.join(",");
		Ok(format!(
			"INSERT INTO hydra_projection_{bank}.{name} ({columns}) OVERRIDING SYSTEM VALUE SELECT {values} FROM jsonb_populate_recordset(NULL::hydra_projection_{bank}.{name},$1::jsonb) r"
		))
	}
}

pub(super) async fn local(candidate: &Candidate, pool: &Pool) -> Result<()> {
	let mut reader = pool.get().await?;
	if reader.projection_generation() != Some(candidate.source_generation) {
		return Err(StateError::Conflict);
	}
	let tx = reader
		.build_transaction()
		.isolation_level(IsolationLevel::RepeatableRead)
		.read_only(true)
		.start()
		.await?;
	tx.batch_execute("SET LOCAL idle_in_transaction_session_timeout='10min'").await?;
	let bank: i16 = tx
		.query_one(
			"SELECT slot FROM hydra.projection_generation WHERE generation=$1",
			&[&candidate.source_generation],
		)
		.await?
		.get(0);
	let snapshot: String = tx.query_one("SELECT pg_current_snapshot()::text", &[]).await?.get(0);
	let writer = candidate.pool(pool).get().await?;
	if writer
		.execute(
			"UPDATE hydra.projection_fork SET local_snapshot=$2::text::pg_snapshot WHERE generation=$1 AND phase='cloning' AND local_snapshot IS NULL",
			&[&candidate.generation, &snapshot],
		)
		.await?
		!= 1
	{
		return Err(StateError::Peer("PROJECTION_CLONE_RESTART_REQUIRED"));
	}
	drop(writer);
	let mut copied = 0i64;
	for relation in relations(&tx, bank).await? {
		let sql = relation.page_sql(bank)?;
		let insert = relation.insert_sql(candidate.slot)?;
		let mut after: Option<Value> = None;
		loop {
			let rows = tx.query(&sql, &[&after]).await?;
			if rows.is_empty() {
				break;
			}
			let values = rows.iter().map(|r| r.get::<_, Value>(0)).collect::<Vec<_>>();
			if values.iter().any(|v| serde_json::to_vec(v).map_or(true, |b| b.len() > 2 * 1024 * 1024)) {
				return Err(StateError::Peer("PROJECTION_ROW_LIMIT"));
			}
			let writer = candidate.pool(pool).get().await?;
			candidate.renew(&writer).await?;
			writer.execute(&insert, &[&serde_json::json!(values)]).await?;
			copied += i64::try_from(values.len()).map_err(|_| StateError::Conflict)?;
			after = values.last().cloned();
		}
	}
	tx.commit().await?;
	let writer = candidate.pool(pool).get().await?;
	writer
		.execute(
			"UPDATE hydra.projection_fork SET phase='copied',copied_rows=$2 WHERE generation=$1 AND phase='cloning'",
			&[&candidate.generation, &copied],
		)
		.await?;
	Ok(())
}
