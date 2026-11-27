use crate::{
	runtime::config::Config,
	state::{Result, StateError},
};
use deadpool_postgres::Transaction;
use uuid::Uuid;

pub async fn initialize(tx: &Transaction<'_>, config: &Config) -> Result<()> {
	initialize_inner(tx, config, false).await
}
pub(crate) async fn initialize_accumulated(tx: &Transaction<'_>, config: &Config) -> Result<()> {
	initialize_inner(tx, config, true).await
}
async fn initialize_inner(tx: &Transaction<'_>, config: &Config, explicit_accumulated: bool) -> Result<()> {
	let existing = tx
		.query_opt(
			"SELECT installation_id,site_id,primary_site_id,enabled FROM peer_local_state WHERE singleton",
			&[],
		)
		.await?;
	if let Some(row) = existing {
		if row.get::<_, Uuid>(0) != config.installation_id || row.get::<_, Uuid>(1) != config.site_id || row.get::<_, bool>(3) != config.replication.enabled {
			return Err(StateError::Configuration);
		}
		tx.execute("INSERT INTO primary_change_history(action_id,primary_site,event_clock) SELECT (clock).action_id,site_id,clock FROM primary_assignment WHERE (clock).utc_ms=0 AND (clock).logical_counter=0 ON CONFLICT DO NOTHING",&[]).await?;
		// This path is called only by the explicit migration command. A restart
		// cannot backfill an accumulated installation or overwrite UI-owned fields.
		for site in &config.replication.peer.sites {
			tx.execute(
				"INSERT INTO site(id,name,peer_address) VALUES($1,$2,$3) ON CONFLICT(id) DO NOTHING",
				&[&site.id, &site.name, &site.endpoint],
			)
			.await?;
			if site.id != config.site_id {
				tx.execute("INSERT INTO peer_state(remote_site_id,mode,gate_reason) SELECT id,'manual_rejoin_required','FRESH_JOIN_REQUIRED' FROM site WHERE id=$1 AND NOT deleted ON CONFLICT DO NOTHING", &[&site.id]).await?;
			}
		}
		return Ok(());
	}
	if !config.replication.enabled {
		return Ok(());
	}
	let populated:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM ui_user) OR EXISTS(SELECT 1 FROM virtual_bucket) OR EXISTS(SELECT 1 FROM source_connection) OR EXISTS(SELECT 1 FROM s3_principal) OR EXISTS(SELECT 1 FROM outbox_event) OR EXISTS(SELECT 1 FROM config_register) OR EXISTS(SELECT 1 FROM object_revision)",&[]).await?.get(0);
	if populated && !explicit_accumulated {
		return Err(StateError::PeerBootstrapRequired);
	}
	let primary = config.replication.initial_primary_site_id.ok_or(StateError::Configuration)?;
	for site in &config.replication.peer.sites {
		tx.execute(
			"INSERT INTO site(id,name,peer_address) VALUES($1,$2,$3) ON CONFLICT(id) DO UPDATE SET name=excluded.name,peer_address=excluded.peer_address",
			&[&site.id, &site.name, &site.endpoint],
		)
		.await?;
		if site.id != config.site_id {
			tx.execute(
				"INSERT INTO peer_state(remote_site_id,mode) VALUES($1,'autonomous') ON CONFLICT DO NOTHING",
				&[&site.id],
			)
			.await?;
		}
	}
	tx.execute(
		"INSERT INTO primary_assignment(site_id,clock) VALUES($1,ROW(0::bigint,0::bigint,$1,$2)::action_clock) ON CONFLICT DO NOTHING",
		&[&primary, &config.installation_id],
	)
	.await?;
	tx.execute(
		"INSERT INTO peer_local_state(installation_id,site_id,primary_site_id,enabled) VALUES($1,$2,$3,true)",
		&[&config.installation_id, &config.site_id, &primary],
	)
	.await?;
	tx.execute("INSERT INTO primary_change_history(action_id,primary_site,event_clock) SELECT (clock).action_id,site_id,clock FROM primary_assignment ON CONFLICT DO NOTHING",&[]).await?;
	Ok(())
}
