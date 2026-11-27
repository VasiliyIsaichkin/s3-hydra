use super::{ObjectService, Registry, Source, unavailable};
use crate::sources::{Descriptor, Native};
use secrecy::SecretString;
use std::sync::Arc;
use uuid::Uuid;
impl Registry {
	pub(super) async fn connection(
		&self,
		service: &ObjectService,
		tx: &tokio_postgres::Transaction<'_>,
		row: &tokio_postgres::Row,
		projection: i64,
	) -> s3s::S3Result<Source> {
		let (id, config, generation) = (row.get::<_, Uuid>(0), row.get::<_, i64>(6), row.get::<_, i64>(9));
		let cached = self
			.clients
			.lock()
			.await
			.get(&id)
			.filter(|(old, _)| *old == (projection, config, generation))
			.map(|(_, c)| c.clone());
		let native = if let Some(client) = cached {
			client
		} else {
			let pair = crate::management::keys::reveal(&service.management, tx, "credentials", row.get(5))
				.await
				.map_err(unavailable)?;
			let descriptor = Descriptor {
				endpoint: row.get(1),
				bucket: row.get(2),
				region: row.get(3),
				path_style: row.get::<_, String>(4) == "path",
			};
			let origin = descriptor.tls_origin().ok_or_else(|| unavailable("InvalidEndpoint"))?;
			let ca = service
				.management
				.source_trust
				.iter()
				.find(|(o, _)| o == &origin)
				.map(|(_, pem)| pem.as_slice());
			let native = Arc::new(
				Native::new_data(
					&descriptor,
					pair["accessKeyId"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?,
					SecretString::from(pair["secretAccessKey"].as_str().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?),
					ca,
				)
				.map_err(unavailable)?
				.controlled(
					service
						.management
						.backpressure
						.gate(id, projection, config, generation)
						.await
						.map_err(unavailable)?,
				),
			);
			self.clients.lock().await.insert(id, ((projection, config, generation), native.clone()));
			native
		};
		Ok(Source {
			id,
			projection,
			native,
			config,
			credential: generation,
		})
	}
	/// Inert reconstruction can read configured sources without claiming successful
	/// diagnostic probes, capability admission or an already imported catalogue.
	pub(crate) async fn recovery_source(&self, service: &ObjectService, bucket: Uuid, id: Uuid) -> s3s::S3Result<Source> {
		let mut c = service.pools.background.get().await.map_err(unavailable)?;
		let projection = c.projection_generation().ok_or_else(|| s3s::s3_error!(ServiceUnavailable))?;
		let tx = c.transaction().await.map_err(unavailable)?;
		let row=tx.query_opt("SELECT s.id,s.endpoint,s.bucket_name,s.region,s.addressing_style,s.credential_id,s.config_generation,s.applied_config_generation,s.applied_credential_generation,c.generation FROM source_connection s JOIN bucket_source b ON b.source_id=s.id JOIN backend_credential c ON c.profile_id=s.credential_id JOIN key_material k ON k.id=c.key_material_id WHERE s.id=$1 AND b.bucket_id=$2 AND b.desired_enabled AND NOT s.deleted AND NOT c.deleted AND NOT k.deleted AND k.revoked_at IS NULL AND (k.expires_at IS NULL OR k.expires_at>clock_timestamp()) AND NOT hydra.native_work_enabled() FOR SHARE OF s,b,c,k", &[&id,&bucket]).await.map_err(unavailable)?.ok_or_else(||s3s::s3_error!(ServiceUnavailable))?;
		let source = self.connection(service, &tx, &row, projection).await?;
		tx.commit().await.map_err(unavailable)?;
		Ok(source)
	}
}
