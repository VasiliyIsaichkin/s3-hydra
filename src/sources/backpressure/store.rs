use super::{Gate, Snapshot};
use tokio_postgres::Row;

const FIELDS: &str = "epoch,strikes,max_parallel,extract(epoch FROM retry_at-clock_timestamp())::double precision*1000,extract(epoch FROM next_dispatch_at-clock_timestamp())::double precision*1000";
impl Gate {
	async fn current(&self) -> Result<Option<crate::state::database::Client>, ()> {
		let db = self.pool.get().await.map_err(|_| ())?;
		Ok((db.projection_generation() == Some(self.projection)).then_some(db))
	}
	fn accept(&self, row: Row) {
		self.accept_snapshot(Snapshot::read(&row, 0));
	}
	pub(super) fn accept_snapshot(&self, next: Snapshot) {
		let mut state = self.state.lock().expect("backpressure state");
		if state.as_ref().is_none_or(|s| s.epoch <= next.epoch) {
			*state = Some(next);
		}
	}
	pub(super) async fn refresh(&self) -> Result<(), ()> {
		let pending = self.pending.get();
		if let Some(feedback) = pending {
			return self.persist(feedback).await;
		}
		let Some(db) = self.current().await? else { return Ok(()) };
		let row = db
			.query_opt(
				&format!("SELECT {FIELDS} FROM source_backpressure WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3"),
				&[&self.source, &self.config, &self.credential],
			)
			.await
			.map_err(|_| ())?;
		if let Some(row) = row {
			self.accept(row);
		}
		Ok(())
	}
	pub(super) async fn claim(&self, epoch: i64) -> Result<bool, ()> {
		let Some(db) = self.current().await? else { return Ok(false) };
		let row=db.query_opt(&format!("UPDATE source_backpressure SET next_dispatch_at=clock_timestamp()+spacing_ms*interval '1 millisecond' WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND epoch=$4 AND strikes>0 AND retry_at<=clock_timestamp() AND next_dispatch_at<=clock_timestamp() RETURNING {FIELDS}"),&[&self.source,&self.config,&self.credential,&epoch]).await.map_err(|_|())?;
		let granted = row.is_some();
		if let Some(row) = row {
			self.accept(row);
		}
		Ok(granted)
	}
	pub(super) async fn failed(&self, status: u16, hint: i64, jitter: i64, code: Option<&str>) -> Result<(), ()> {
		let Some(db) = self.current().await? else { return Ok(()) };
		// INSERT SELECT may have read a valid old generation before a concurrent
		// update commits. Recheck ordering against the locked conflict row too.
		let sql = format!(
			r#"INSERT INTO source_backpressure AS p(source_id,config_generation,credential_generation,strikes,max_parallel,spacing_ms,retry_at,next_dispatch_at,last_status,last_error_code)
		SELECT s.id,s.config_generation,c.generation,1,GREATEST(1,$4::integer/2),1000,clock_timestamp()+($5::integer+$6::integer)*interval '1 millisecond',clock_timestamp()+($5::integer+$6::integer)*interval '1 millisecond',$7::integer,$8
		FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id WHERE s.id=$1 AND s.config_generation=$2 AND c.generation=$3 AND NOT s.deleted AND NOT c.deleted
		ON CONFLICT(source_id) DO UPDATE SET config_generation=EXCLUDED.config_generation,credential_generation=EXCLUDED.credential_generation,epoch=p.epoch+1,
		strikes=CASE WHEN (p.config_generation,p.credential_generation)=(EXCLUDED.config_generation,EXCLUDED.credential_generation) THEN LEAST(16,p.strikes+1) ELSE 1 END,
		max_parallel=CASE WHEN (p.config_generation,p.credential_generation)=(EXCLUDED.config_generation,EXCLUDED.credential_generation) THEN GREATEST(1,p.max_parallel/2) ELSE EXCLUDED.max_parallel END,successes=0,spacing_ms=CASE WHEN (p.config_generation,p.credential_generation)=(EXCLUDED.config_generation,EXCLUDED.credential_generation) THEN LEAST(30000,GREATEST(1000,p.spacing_ms*2)) ELSE EXCLUDED.spacing_ms END,
		retry_at=CASE WHEN (p.config_generation,p.credential_generation)=(EXCLUDED.config_generation,EXCLUDED.credential_generation) THEN GREATEST(p.retry_at,clock_timestamp()+(GREATEST($5,LEAST(30000,GREATEST(1000,p.spacing_ms*2)))+$6)*interval '1 millisecond') ELSE EXCLUDED.retry_at END,
		next_dispatch_at=CASE WHEN (p.config_generation,p.credential_generation)=(EXCLUDED.config_generation,EXCLUDED.credential_generation) THEN GREATEST(p.next_dispatch_at,clock_timestamp()+(GREATEST($5,LEAST(30000,GREATEST(1000,p.spacing_ms*2)))+$6)*interval '1 millisecond') ELSE EXCLUDED.next_dispatch_at END,last_status=$7,last_error_code=$8,updated_at=clock_timestamp()
		WHERE (p.config_generation,p.credential_generation)<=(EXCLUDED.config_generation,EXCLUDED.credential_generation)
		RETURNING {FIELDS}"#
		);
		let hint = hint.max(1000) as i32;
		let row = db
			.query_opt(
				&sql,
				&[
					&self.source,
					&self.config,
					&self.credential,
					&(self.maximum as i32),
					&hint,
					&(jitter as i32),
					&(status as i32),
					&code,
				],
			)
			.await
			.map_err(|error| {
				eprintln!(
					"{}",
					serde_json::json!({"event":"source_backpressure_store_failed","sqlstate":error.code().map(|c|c.code())})
				);
			})?;
		if let Some(row) = row {
			self.accept(row);
		}
		Ok(())
	}
	pub(super) async fn succeeded(&self, epoch: i64) -> Result<(), ()> {
		let Some(db) = self.current().await? else { return Ok(()) };
		let row=db.query_opt(&format!("UPDATE source_backpressure SET successes=LEAST(16,successes+1),strikes=CASE WHEN successes>=15 THEN 0 ELSE strikes END,max_parallel=LEAST($5,max_parallel+1),spacing_ms=CASE WHEN successes>=15 THEN 0 ELSE GREATEST(50,spacing_ms/2) END,epoch=epoch+1,updated_at=clock_timestamp() WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND epoch=$4 AND strikes>0 RETURNING {FIELDS}"),&[&self.source,&self.config,&self.credential,&epoch,&(self.maximum as i32)]).await.map_err(|_|())?;
		if let Some(row) = row {
			self.accept(row);
		}
		Ok(())
	}
}
