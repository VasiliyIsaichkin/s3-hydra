//! Bounded best-effort hints; a missed notice expires, never becomes a WAN grant.
use super::{InFlightNotice, connector, replication_client::ReplicationClient, service::Service};
use crate::state::{Result, StateError};
use tonic::transport::Channel;
use uuid::Uuid;

pub async fn refresh(service: &Service, client: &mut ReplicationClient<Channel>, after: &mut Option<Uuid>) -> Result<()> {
	let db = service.pool.get().await.map_err(|_| StateError::Unavailable)?;
	let rows=db.query("SELECT o.id,o.bucket_id,o.key_bytes,o.record_version::bigint,v.policy_revision FROM operation o JOIN object_lease l ON l.operation_id=o.id JOIN virtual_bucket v ON v.id=o.bucket_id WHERE o.state='prepared' AND l.expires_at>clock_timestamp() AND ($1::uuid IS NULL OR o.id>$1) ORDER BY o.id LIMIT 16",&[&*after]).await?;
	drop(db);
	if rows.is_empty() {
		*after = None;
		return Ok(());
	}
	let notices = rows
		.into_iter()
		.map(|r| {
			let id: Uuid = r.get(0);
			(
				id,
				InFlightNotice {
					site_id: service.context.site.as_bytes().to_vec(),
					operation_id: id.as_bytes().to_vec(),
					bucket_id: r.get::<_, Uuid>(1).as_bytes().to_vec(),
					object_key: r.get(2),
					generation: r.get::<_, i64>(3) as u64,
					ttl_ms: service.config.hint_ttl.as_millis() as u32,
					policy_revision: r.get::<_, Uuid>(4).as_bytes().to_vec(),
					..Default::default()
				},
			)
		})
		.collect::<Vec<_>>();
	let result = tokio::time::timeout(service.config.rpc_timeout, async {
		for (id, notice) in notices {
			client
				.notify_in_flight(connector::request(notice, service)?)
				.await
				.map_err(|_| StateError::Unavailable)?;
			*after = Some(id);
		}
		Ok::<_, StateError>(())
	})
	.await;
	result.map_err(|_| StateError::Unavailable)?
}
