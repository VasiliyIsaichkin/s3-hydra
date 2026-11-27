//! Recovery does not clear a peer gate. It authorizes one decision-scoped path.
use crate::{
	replication::journal::Context,
	state::{Result, StateError},
};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(crate) struct Permit {
	pub operation: Uuid,
	pub grant: Uuid,
}
impl Permit {
	pub async fn check(&self, tx: &Transaction<'_>, context: Context, remote: Uuid) -> Result<()> {
		let row = tx
			.query_opt(
				"SELECT local_site,remote_site,kind,phase,decision_generation,progress,expected_generation FROM hydra.recovery_operation WHERE id=$1 FOR SHARE",
				&[&self.operation],
			)
			.await?
			.ok_or(StateError::Peer("RECOVERY_DECISION_REQUIRED"))?;
		if row.get::<_, Uuid>(0) != context.site || row.get::<_, Option<Uuid>>(1) != Some(remote) {
			return Err(StateError::Peer("RECOVERY_DECISION_SCOPE"));
		}
		super::decision::check(tx, self.operation, remote).await?;
		let kind: String = row.get(2);
		let phase: String = row.get(3);
		if kind == "journal_export" && phase == "complete" {
			let valid:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM hydra.journal_recovery_grant g JOIN publication_state p ON p.epoch=g.source_epoch WHERE g.id=$1 AND g.operation_id=$2 AND g.source_site=$3 AND g.recipient_site=$4 AND g.installation_id=$5 AND NOT g.revoked AND g.expires_at>clock_timestamp())", &[&self.grant,&self.operation,&context.site,&remote,&context.installation]).await?.get(0);
			return if valid {
				Ok(())
			} else {
				Err(StateError::Peer("RECOVERY_JOURNAL_GRANT_REQUIRED"))
			};
		}
		if kind == "snapshot_export" && phase == "complete" {
			let allowed=tx.query_opt("SELECT id FROM hydra.snapshot_grant WHERE id=$1 AND operation_id=$2 AND source_site=$3 AND recipient_site=$4 AND installation_id=$5 AND decision_generation=$6 AND NOT revoked AND expires_at>clock_timestamp() FOR SHARE", &[&self.grant,&self.operation,&context.site,&remote,&context.installation,&row.get::<_,i64>(4)]).await?.is_some();
			return if allowed { Ok(()) } else { Err(StateError::Peer("SNAPSHOT_GRANT_REQUIRED")) };
		}
		if !matches!(kind.as_str(), "rejoin_snapshot" | "rejoin_journal") || !matches!(phase.as_str(), "catchup" | "switch" | "reconcile" | "checkpoint") {
			return Err(StateError::Peer("RECOVERY_DECISION_PHASE"));
		}
		let progress: serde_json::Value = row.get(5);
		let generation = progress["candidateGeneration"]
			.as_str()
			.and_then(|s| s.parse::<i64>().ok())
			.ok_or(StateError::Peer("RECOVERY_CANDIDATE_REQUIRED"))?;
		if progress["grantId"].as_str() != Some(self.grant.to_string().as_str()) {
			return Err(StateError::Peer("RECOVERY_DECISION_SCOPE"));
		}
		if kind == "rejoin_journal" {
			let valid: bool = tx
				.query_one(
					"SELECT current_setting('hydra.projection_generation')::bigint=$1 AND EXISTS(SELECT 1 FROM peer_state WHERE remote_site_id=$2 AND remote_epoch::text=$3)",
					&[&generation, &remote, &progress["journalEpoch"].as_str().ok_or(StateError::Configuration)?],
				)
				.await?
				.get(0);
			return if valid {
				Ok(())
			} else {
				Err(StateError::Peer("RECOVERY_PROJECTION_CHANGED"))
			};
		}
		let allowed:bool=tx.query_one("SELECT current_setting('hydra.projection_generation')::bigint=$1 AND EXISTS(SELECT 1 FROM hydra.snapshot_manifest m JOIN hydra.snapshot_import_state s USING(id) WHERE m.recovery_operation_id=$2 AND m.site_id=$3 AND s.recipient_site=$4 AND m.lifecycle='complete' AND s.verified_at IS NOT NULL)", &[&generation,&self.operation,&remote,&context.site]).await?.get(0);
		if !allowed {
			return Err(StateError::Peer("RECOVERY_CANDIDATE_REQUIRED"));
		}
		Ok(())
	}
}
