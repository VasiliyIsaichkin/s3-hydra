use super::{ApiError, Management, Result, validation as v};
use serde_json::Value;
use tokio_postgres::Transaction;
use uuid::Uuid;
pub async fn register(tx: &Transaction<'_>, state: &Management, operation: Uuid, old: Uuid, body: &Value) -> Result<()> {
	v::fields(
		body,
		&["replacementSiteId", "name", "peerEndpoint", "externalFenceConfirmed", "reason"],
		&["replacementSiteId", "name", "peerEndpoint", "externalFenceConfirmed", "reason"],
	)?;
	let new = v::id(body, "replacementSiteId")?;
	let name = v::string(body, "name", 1, 128)?;
	let endpoint = v::string(body, "peerEndpoint", 1, 2048)?;
	v::string(body, "reason", 1, 1024)?;
	if body["externalFenceConfirmed"] != true {
		return Err(ApiError::new(409, "ExternalFenceRequired")
			.reason("Сначала исключите старый процесс и его доступ к S3; отзыв peer identity не останавливает уже отправленный запрос".into()));
	}
	let primary = crate::replication::primary::current(tx, state.recovery.site).await?;
	if old == state.recovery.site || old == primary {
		return Err(
			ApiError::new(409, "PrimaryReassignmentRequired").reason("Назначьте другую primary отдельной командой; replacement не выполняет promotion".into())
		);
	}
	let url = url::Url::parse(endpoint).map_err(|_| ApiError::invalid())?;
	if url.scheme() != "https"
		|| url.host_str().is_none()
		|| !url.username().is_empty()
		|| url.password().is_some()
		|| url.query().is_some()
		|| url.fragment().is_some()
		|| !matches!(url.path(), "" | "/")
		|| new == old
		|| new == state.recovery.site
	{
		return Err(ApiError::invalid());
	}
	if tx
		.query_one("SELECT EXISTS(SELECT 1 FROM site WHERE id=$1 OR name=$2)", &[&new, &name])
		.await?
		.get::<_, bool>(0)
	{
		return Err(ApiError::new(409, "FreshSiteIdentityRequired"));
	}
	if tx.query_one("SELECT count(*)>=32 FROM site WHERE NOT deleted", &[]).await?.get::<_, bool>(0) {
		return Err(ApiError::new(409, "SiteLimit"));
	}
	let context = state.peer_context.ok_or(ApiError::new(409, "PeerBootstrapRequired"))?;
	let publication = tx.query_one("SELECT epoch,last_sequence FROM publication_state FOR SHARE", &[]).await?;
	tx.execute("INSERT INTO site(id,name,peer_address) VALUES($1,$2,$3)", &[&new, &name, &endpoint])
		.await?;
	tx.execute(
		"INSERT INTO peer_state(remote_site_id,mode,gate_reason) VALUES($1,'manual_rejoin_required','FRESH_JOIN_REQUIRED')",
		&[&new],
	)
	.await?;
	tx.execute(
		"INSERT INTO hydra.site_replacement(retired_site,replacement_site,operation_id,donor_site,donor_epoch,required_through) VALUES($1,$2,$3,$4,$5,$6)",
		&[
			&old,
			&new,
			&operation,
			&context.site,
			&publication.get::<_, Uuid>(0),
			&publication.get::<_, i64>(1),
		],
	)
	.await?;
	crate::replication::retirement::emit(tx, context, old, new, operation).await?;
	Ok(())
}
