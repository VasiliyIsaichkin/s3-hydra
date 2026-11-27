use super::{HeadResolution, OriginPosition, ResolutionReceipt, journal::Context};
use crate::state::{Result, StateError};
use prost::Message;
use std::collections::BTreeMap;
use tokio_postgres::Transaction;
use uuid::Uuid;

fn positions(values: &[OriginPosition]) -> Result<BTreeMap<Uuid, (Uuid, u64)>> {
	if values.len() > 32 {
		return Err(StateError::Peer("RESOLUTION_FRONTIER_LIMIT"));
	}
	let mut result = BTreeMap::new();
	for value in values {
		let site = super::wire::uuid(&value.site_id).map_err(|_| StateError::Peer("FRONTIER_SITE"))?;
		let epoch = super::wire::uuid(&value.journal_epoch).map_err(|_| StateError::Peer("FRONTIER_EPOCH"))?;
		if value.sequence > i64::MAX as u64 || result.insert(site, (epoch, value.sequence)).is_some() {
			return Err(StateError::Peer("FRONTIER_COUNTER"));
		}
	}
	Ok(result)
}

pub async fn snapshot(tx: &Transaction<'_>, context: Context) -> Result<Vec<OriginPosition>> {
	let row = tx.query_one("SELECT epoch,last_sequence::bigint FROM publication_state", &[]).await?;
	let mut result = vec![OriginPosition {
		site_id: context.site.as_bytes().to_vec(),
		journal_epoch: row.get::<_, Uuid>(0).as_bytes().to_vec(),
		sequence: row.get::<_, i64>(1) as u64,
	}];
	for row in tx
		.query(
			r#"WITH known AS (
 SELECT remote_site_id AS site,remote_epoch AS epoch,applied_seq::bigint AS applied FROM peer_state WHERE remote_epoch IS NOT NULL
 UNION ALL
 SELECT f.producer_site,f.epoch,GREATEST(f.applied_through,COALESCE(t.applied_through,0))
 FROM hydra.peer_snapshot_frontier f LEFT JOIN hydra.peer_transport_segment t USING(generation,producer_site,epoch)
 WHERE f.generation=current_setting('hydra.projection_generation')::bigint
 ) SELECT site,epoch,max(applied)::bigint FROM known WHERE site<>$1 GROUP BY site,epoch ORDER BY site,epoch LIMIT 32"#,
			&[&context.site],
		)
		.await?
	{
		result.push(OriginPosition {
			site_id: row.get::<_, Uuid>(0).as_bytes().to_vec(),
			journal_epoch: row.get::<_, Uuid>(1).as_bytes().to_vec(),
			sequence: row.get::<_, i64>(2) as u64,
		});
	}
	positions(&result)?;
	Ok(result)
}

pub async fn proposal(tx: &Transaction<'_>, id: Uuid, site: Uuid, values: &[OriginPosition]) -> Result<()> {
	positions(values)?;
	let bytes = HeadResolution {
		input_frontier: values.to_vec(),
		..Default::default()
	}
	.encode_to_vec();
	tx.execute(
		"INSERT INTO head_resolution_proposal(resolution_id,site_id,inputs) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
		&[&id, &site, &bytes],
	)
	.await?;
	let same = tx
		.query_one(
			"SELECT inputs=$3 FROM head_resolution_proposal WHERE resolution_id=$1 AND site_id=$2",
			&[&id, &site, &bytes],
		)
		.await?
		.get::<_, bool>(0);
	if !same {
		return Err(StateError::Peer("RESOLUTION_INPUT_EQUIVOCATION"));
	}
	Ok(())
}

pub async fn bounded_receipt(tx: &Transaction<'_>, context: Context, id: Uuid) -> Result<Vec<OriginPosition>> {
	let available = positions(&snapshot(tx, context).await?)?;
	let mut needed = BTreeMap::<Uuid, (Uuid, u64)>::new();
	for row in tx
		.query(
			"SELECT inputs FROM head_resolution_proposal WHERE resolution_id=$1 ORDER BY site_id LIMIT 32",
			&[&id],
		)
		.await?
	{
		let bytes: Vec<u8> = row.get(0);
		let data = HeadResolution::decode(bytes.as_slice()).map_err(|_| StateError::Peer("STORED_RESOLUTION_INPUTS"))?;
		for (site, (epoch, sequence)) in positions(&data.input_frontier)? {
			let previous = needed.entry(site).or_insert((epoch, 0));
			if previous.0 != epoch {
				return Err(StateError::Peer("RESOLUTION_EPOCH_CONFLICT"));
			}
			previous.1 = previous.1.max(sequence);
		}
	}
	Ok(needed
		.into_iter()
		.filter_map(|(site, (epoch, required))| {
			available.get(&site).filter(|(known, _)| *known == epoch).map(|(_, applied)| OriginPosition {
				site_id: site.as_bytes().to_vec(),
				journal_epoch: epoch.as_bytes().to_vec(),
				sequence: required.min(*applied),
			})
		})
		.collect())
}

pub async fn acknowledge(tx: &Transaction<'_>, id: Uuid, site: Uuid, values: &[OriginPosition]) -> Result<()> {
	acknowledge_inner(tx, id, site, values, false).await
}

pub async fn acknowledge_historical(tx: &Transaction<'_>, id: Uuid, site: Uuid, values: &[OriginPosition]) -> Result<()> {
	acknowledge_inner(tx, id, site, values, true).await
}

async fn acknowledge_inner(tx: &Transaction<'_>, id: Uuid, site: Uuid, values: &[OriginPosition], historical: bool) -> Result<()> {
	let mut merged = positions(values)?;
	if !tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM site WHERE id=$1 AND (NOT deleted OR $2::boolean))",
			&[&site, &historical],
		)
		.await?
		.get::<_, bool>(0)
	{
		return Err(StateError::Peer("RECEIPT_SITE"));
	}
	// Serialize receipts for this resolution. An old/out-of-order receipt must
	// never move a site's durable applied frontier backwards.
	tx.query_one("SELECT resolution_id FROM head_resolution WHERE resolution_id=$1 FOR UPDATE", &[&id])
		.await?;
	if let Some(row) = tx
		.query_opt(
			"SELECT frontiers FROM head_resolution_receipt WHERE resolution_id=$1 AND site_id=$2",
			&[&id, &site],
		)
		.await?
	{
		let bytes: Vec<u8> = row.get(0);
		let old = ResolutionReceipt::decode(bytes.as_slice()).map_err(|_| StateError::Peer("STORED_RESOLUTION_RECEIPT"))?;
		for (origin, (epoch, sequence)) in positions(&old.applied_frontier)? {
			let target = merged.entry(origin).or_insert((epoch, 0));
			if target.0 != epoch {
				return Err(StateError::Peer("RESOLUTION_EPOCH_CONFLICT"));
			}
			target.1 = target.1.max(sequence);
		}
	}
	if merged.len() > 32 {
		return Err(StateError::Peer("RESOLUTION_FRONTIER_LIMIT"));
	}
	let bytes = ResolutionReceipt {
		applied_frontier: merged
			.into_iter()
			.map(|(site, (epoch, sequence))| OriginPosition {
				site_id: site.as_bytes().to_vec(),
				journal_epoch: epoch.as_bytes().to_vec(),
				sequence,
			})
			.collect(),
		..Default::default()
	}
	.encode_to_vec();
	tx.execute("INSERT INTO head_resolution_receipt(resolution_id,site_id,frontiers) VALUES($1,$2,$3) ON CONFLICT(resolution_id,site_id) DO UPDATE SET frontiers=excluded.frontiers",&[&id,&site,&bytes]).await?;
	let roster = tx.query("SELECT id FROM site WHERE NOT deleted ORDER BY id LIMIT 33", &[]).await?;
	if roster.len() > 32 {
		return Err(StateError::Peer("RESOLUTION_FRONTIER_LIMIT"));
	}
	let proposals = tx
		.query("SELECT inputs FROM head_resolution_proposal WHERE resolution_id=$1 LIMIT 32", &[&id])
		.await?;
	for site in roster {
		let site: Uuid = site.get(0);
		let Some(receipt) = tx
			.query_opt(
				"SELECT frontiers FROM head_resolution_receipt WHERE resolution_id=$1 AND site_id=$2",
				&[&id, &site],
			)
			.await?
		else {
			return Ok(());
		};
		let bytes: Vec<u8> = receipt.get(0);
		let receipt = ResolutionReceipt::decode(bytes.as_slice()).map_err(|_| StateError::Peer("STORED_RESOLUTION_RECEIPT"))?;
		let applied = positions(&receipt.applied_frontier)?;
		for proposal in &proposals {
			let bytes: Vec<u8> = proposal.get(0);
			let proposal = HeadResolution::decode(bytes.as_slice()).map_err(|_| StateError::Peer("STORED_RESOLUTION_INPUTS"))?;
			for (origin, (epoch, required)) in positions(&proposal.input_frontier)? {
				if required > 0 && applied.get(&origin).is_none_or(|(known, sequence)| *known != epoch || *sequence < required) {
					return Ok(());
				}
			}
		}
	}
	tx.execute("UPDATE head_resolution SET settled=true WHERE resolution_id=$1 AND NOT superseded", &[&id])
		.await?;
	Ok(())
}
