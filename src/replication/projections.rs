use super::{event_payload::Record, journal::Context, *};
use crate::state::{Result, StateError};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

fn id(bytes: &[u8]) -> Result<Uuid> {
	wire::uuid(bytes).map_err(|_| StateError::Peer("PROJECTION_UUID"))
}
fn optional_id(bytes: &[u8]) -> Result<Option<Uuid>> {
	if bytes.is_empty() { Ok(None) } else { Ok(Some(id(bytes)?)) }
}
fn number(value: u64) -> Result<i64> {
	i64::try_from(value).map_err(|_| StateError::Peer("PROJECTION_COUNTER"))
}
fn json_bytes(bytes: &[u8]) -> Result<Value> {
	serde_json::from_slice(bytes).map_err(|_| StateError::Peer("PROJECTION_JSON"))
}
fn properties(values: &[Property]) -> Result<Value> {
	let mut object = serde_json::Map::new();
	if values.len() > 128 {
		return Err(StateError::Peer("PROPERTY_LIMIT"));
	}
	for value in values {
		if object.insert(value.name.clone(), json_bytes(&value.value)?).is_some() {
			return Err(StateError::Peer("DUPLICATE_PROPERTY"));
		}
	}
	Ok(Value::Object(object))
}
fn logical_checksum(value: Option<&LogicalChecksum>) -> Result<Option<Value>> {
	let Some(value) = value else { return Ok(None) };
	let json = json!({"contract":{"algorithm":value.algorithm,"kind":value.checksum_type},"value":value.value});
	let _: crate::objects::checksum::Value = serde_json::from_value(json.clone()).map_err(|_| StateError::Peer("LOGICAL_CHECKSUM"))?;
	Ok(Some(json))
}
pub(crate) async fn dependencies(tx: &Transaction<'_>, producer: Uuid, dependencies: &[FactDependency]) -> Result<()> {
	if dependencies.len() > 256 {
		return Err(StateError::Peer("DEPENDENCY_LIMIT"));
	}
	for dependency in dependencies {
		let revision = number(dependency.revision)?;
		let producer = if dependency.producer_site_id.is_empty() {
			producer
		} else {
			id(&dependency.producer_site_id)?
		};
		let ready: bool = tx
			.query_one(
				"SELECT EXISTS(SELECT 1 FROM applied_projection_fact WHERE producer_site=$1 AND kind=$2 AND identity=$3 AND revision>=$4) OR EXISTS(SELECT 1 FROM local_projection_fact f CROSS JOIN peer_local_state s WHERE s.site_id=$1 AND f.kind=$2 AND f.identity=$3 AND f.revision>=$4)",
				&[&producer, &dependency.kind, &dependency.identity, &revision],
			)
			.await?
			.get(0);
		if !ready {
			return Err(StateError::Peer("PENDING_FACT_DEPENDENCY"));
		}
	}
	Ok(())
}

pub async fn apply(tx: &Transaction<'_>, context: Context, payload: &EventPayload, sequence: i64, epoch: Uuid) -> Result<()> {
	let producer = super::receive::event_clock(payload)
		.map(|clock| id(&clock.site_id))
		.transpose()?
		.ok_or(StateError::Peer("CLOCK_MISSING"))?;
	match payload.record.as_ref().ok_or(StateError::Peer("RECORD_MISSING"))? {
		Record::ObservedChange(v) => {
			let observation = id(&v.observation_id)?;
			let source = id(&v.source_id)?;
			let change = v.change.as_ref().ok_or(StateError::Peer("OBSERVED_CHANGE_MISSING"))?;
			if !change.origin_site_id.is_empty() || change.origin_source_id != source.as_bytes() || !matches!(v.time_origin.as_str(), "native" | "observed") {
				return Err(StateError::Peer("OBSERVED_AUTHOR_OR_TIME"));
			}
			if !facts::newer(tx, producer, "observed_change", &observation.to_string(), change.fact_revision, payload).await? {
				return Ok(());
			}
			Box::pin(apply(
				tx,
				context,
				&EventPayload {
					record: Some(Record::ObjectCommit(change.clone())),
				},
				sequence,
				epoch,
			))
			.await
		}
		Record::ObjectCommit(v) => {
			let revision = id(&v.revision_id)?;
			let bucket = id(&v.bucket_id)?;
			let version = id(&v.logical_version_id)?;
			if v.object_key.is_empty() || v.object_key.len() > 1024 || v.parent_revisions.len() > 64 || (v.payload_known && v.payload_sha256.len() != 32) {
				return Err(StateError::Peer("OBJECT_BOUNDS"));
			}
			let metadata = properties(&v.properties)?;
			let kind = match MutationKind::try_from(v.kind).map_err(|_| StateError::Peer("MUTATION_KIND"))? {
				MutationKind::MutationPut => "put",
				MutationKind::MutationDelete => "delete",
				MutationKind::MutationDeleteVersion => "delete_version",
				MutationKind::MutationMetadata => "metadata",
				_ => return Err(StateError::Peer("MUTATION_KIND")),
			};
			if matches!(kind, "put" | "metadata") {
				let _: crate::objects::model::Properties = serde_json::from_value(metadata.clone()).map_err(|_| StateError::Peer("OBJECT_PROPERTIES"))?;
			} else if metadata != json!({}) && metadata != json!({"schemaVersion":1}) {
				return Err(StateError::Peer("DELETE_PROPERTIES"));
			}
			let parents: Vec<Uuid> = v.parent_revisions.iter().map(|v| id(v)).collect::<Result<_>>()?;
			let hash = v.payload_known.then_some(v.payload_sha256.clone());
			let size = v.payload_known.then_some(number(v.size_bytes)?);
			let etag = (!v.logical_etag.is_empty()).then_some(v.logical_etag.clone());
			let origin = optional_id(&v.origin_site_id)?;
			let source = optional_id(&v.origin_source_id)?;
			let policy = json_bytes(&v.policy_context_json)?;
			let checksum = logical_checksum(v.logical_checksum.as_ref())?;
			if !facts::newer(tx, producer, "object_commit", &revision.to_string(), v.fact_revision, payload).await? {
				return Ok(());
			}
			if let Some(old)=tx.query_opt("SELECT bucket_id=$2 AND key_bytes=$3 AND parent_revision_ids=$4 AND logical_version_id=$5 AND kind=$6 AND bytes_count IS NOT DISTINCT FROM $7 AND sha256 IS NOT DISTINCT FROM $8 AND logical_etag IS NOT DISTINCT FROM $9 AND metadata=$10 AND origin_site IS NOT DISTINCT FROM $11 AND origin_source_id IS NOT DISTINCT FROM $12 AND policy_context=$13 AND logical_order=$14 AND logical_checksum IS NOT DISTINCT FROM $15 FROM object_revision WHERE id=$1",&[&revision,&bucket,&v.object_key,&parents,&version,&kind,&size,&hash,&etag,&metadata,&origin,&source,&policy,&number(v.history_order)?,&checksum]).await? {
				if !old.get::<_,bool>(0){return Err(StateError::Peer("IMMUTABLE_REVISION_CONFLICT"));}
			}else{
				let clock=v.commit_clock.as_ref().ok_or(StateError::Peer("CLOCK_MISSING"))?;let (utc,counter,site,action)=config::clock_tuple(clock)?;
				tx.execute("INSERT INTO object_revision(id,bucket_id,key_bytes,key_hash,parent_revision_ids,logical_version_id,kind,bytes_count,sha256,logical_etag,logical_last_modified,metadata,origin_site,origin_source_id,policy_context,logical_order,logical_checksum,clock) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,to_timestamp(($11::bigint/1000000)::double precision)+($11::bigint%1000000)*interval '1 microsecond',$12,$13,$14,$15,$16,$17,ROW($18::bigint,$19::bigint,$20,$21)::action_clock)",&[&revision,&bucket,&v.object_key,&Sha256::digest(&v.object_key).to_vec(),&parents,&version,&kind,&size,&hash,&etag,&v.logical_last_modified_us,&metadata,&origin,&source,&policy,&number(v.history_order)?,&checksum,&utc,&counter,&site,&action]).await?;
			}
			if matches!(kind, "delete" | "delete_version") {
				let required = v.required_sources.iter().map(|v| id(v)).collect::<Result<Vec<_>>>()?;
				let target = optional_id(&v.target_logical_version_id)?;
				tx.execute("INSERT INTO delete_record(delete_revision,bucket_id,key_bytes,targeted_logical_version,causal_frontier,required_sources,required_sites) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING",&[&revision,&bucket,&v.object_key,&target,&parents,&required,&vec![producer]]).await?;
			}
			if let Some(operation) = optional_id(&v.operation_id)? {
				tx.execute(
					"INSERT INTO revision_origin_operation(revision_id,producer_site,operation_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
					&[&revision, &producer, &operation],
				)
				.await?;
				let same = tx
					.query_one(
						"SELECT producer_site=$2 AND operation_id=$3 FROM revision_origin_operation WHERE revision_id=$1",
						&[&revision, &producer, &operation],
					)
					.await?
					.get::<_, bool>(0);
				if !same {
					return Err(StateError::Peer("IMMUTABLE_OPERATION_CONFLICT"));
				}
			}
			Ok(())
		}
		Record::ReplicaUpdate(v) => {
			let revision = id(&v.revision_id)?;
			let source = id(&v.source_id)?;
			let version = id(&v.logical_version_id)?;
			if !facts::newer(tx, producer, "replica_update", &format!("{revision}:{source}"), v.generation, payload).await? {
				return Ok(());
			}
			let native = if v.native_version_known {
				Some(v.native_version_id.clone())
			} else {
				if !v.native_version_id.is_empty() {
					return Err(StateError::Peer("UNKNOWN_NATIVE_ID"));
				}
				None
			};
			let etag = (!v.native_etag.is_empty()).then_some(v.native_etag.clone());
			let state = match ReplicaState::try_from(v.state).map_err(|_| StateError::Peer("REPLICA_STATE"))? {
				ReplicaState::ReplicaVerified => "verified",
				ReplicaState::ReplicaMissing => "missing",
				ReplicaState::ReplicaStale => "stale",
				ReplicaState::ReplicaIndeterminate => "indeterminate",
				_ => return Err(StateError::Peer("REPLICA_STATE")),
			};
			let hash = (!v.verified_sha256.is_empty()).then_some(v.verified_sha256.clone());
			if hash.as_ref().is_some_and(|v| v.len() != 32) {
				return Err(StateError::Peer("REPLICA_HASH"));
			}
			let size = hash.is_some().then_some(number(v.verified_size)?);
			let outcome = (!v.delete_outcome.is_empty()).then_some(v.delete_outcome.clone());
			tx.execute("INSERT INTO replica_state(revision_id,source_id,logical_version_id,native_version_id,native_etag,verified_size,verified_hash,state,delete_outcome,generation,native_mtime) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,CASE WHEN $11::bigint=0 THEN NULL ELSE to_timestamp(($11::bigint/1000)::double precision)+($11::bigint%1000)*interval '1 millisecond' END) ON CONFLICT(revision_id,source_id) DO UPDATE SET native_version_id=excluded.native_version_id,native_etag=excluded.native_etag,verified_size=excluded.verified_size,verified_hash=excluded.verified_hash,state=excluded.state,delete_outcome=excluded.delete_outcome,generation=excluded.generation,native_mtime=excluded.native_mtime",&[&revision,&source,&version,&native,&etag,&size,&hash,&state,&outcome,&number(v.generation)?,&v.native_last_modified_ms]).await?;
			if state == "verified" {
				tx.execute("UPDATE repair_job SET state='complete',blocked_reason=NULL WHERE revision_id=$1 AND destination_source_id=$2 AND kind='repair' AND state IN ('ready','blocked')", &[&revision,&source]).await?;
				super::materialize::late_publication(tx, revision, source).await?;
			}
			if let Some(r) = tx
				.query_opt("SELECT bucket_id,key_bytes FROM object_revision WHERE id=$1", &[&revision])
				.await?
			{
				super::materialize::availability(tx, r.get(0), &r.get::<_, Vec<u8>>(1)).await?;
			}
			Ok(())
		}
		Record::VersionProjection(v) => {
			let revision = id(&v.revision_id)?;
			if !facts::newer(tx, producer, "version_projection", &revision.to_string(), v.fact_revision, payload).await? {
				return Ok(());
			}
			if v.wire_version_id != "null" && Uuid::parse_str(&v.wire_version_id).is_err() {
				return Err(StateError::Peer("LOGICAL_VERSION_ID"));
			}
			let order = v.has_history_order.then_some(v.history_order);
			if v.contract_version == 2 {
				let hidden = v.wire_version_id == "null" && !v.removed;
				let removed = v.removed.then_some(v.removed_at_us);
				if tx.execute("INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id,removed_at,logical_removed_at,selection_hidden,history_order) SELECT r.id,r.bucket_id,r.key_bytes,$2,CASE WHEN $3 THEN clock_timestamp() ELSE to_timestamp(($4::bigint/1000000)::double precision)+($4::bigint%1000000)*interval '1 microsecond' END,to_timestamp(($4::bigint/1000000)::double precision)+($4::bigint%1000000)*interval '1 microsecond',$3,$5 FROM object_revision r WHERE r.id=$1 ON CONFLICT(revision_id) DO UPDATE SET logical_removed_at=COALESCE(object_version.logical_removed_at,excluded.logical_removed_at),removed_at=CASE WHEN excluded.logical_removed_at IS NOT NULL THEN excluded.logical_removed_at ELSE object_version.removed_at END,history_order=excluded.history_order",&[&revision,&v.wire_version_id,&hidden,&removed,&order]).await?!=1 {return Err(StateError::Peer("PENDING_REVISION"));}
				return Ok(());
			}
			if tx.execute("INSERT INTO object_version(revision_id,bucket_id,key_bytes,wire_version_id,removed_at,history_order) SELECT r.id,r.bucket_id,r.key_bytes,$2,CASE WHEN $3 THEN to_timestamp(($4::bigint/1000000)::double precision)+($4::bigint%1000000)*interval '1 microsecond' ELSE NULL END,$5 FROM object_revision r WHERE r.id=$1 AND NOT ($2='null' AND NOT $3 AND EXISTS(SELECT 1 FROM object_version old WHERE old.bucket_id=r.bucket_id AND old.key_bytes=r.key_bytes AND old.revision_id<>r.id AND old.wire_version_id='null' AND old.removed_at IS NULL)) ON CONFLICT(revision_id) DO UPDATE SET wire_version_id=excluded.wire_version_id,removed_at=excluded.removed_at,history_order=excluded.history_order",&[&revision,&v.wire_version_id,&v.removed,&v.removed_at_us,&order]).await?!=1{return Err(StateError::Peer("PENDING_VERSION_VISIBILITY"));}
			Ok(())
		}
		Record::NativeAlias(v) => {
			let material = id(&v.materialization_id)?;
			let revision = id(&v.revision_id)?;
			let source = id(&v.source_id)?;
			if !facts::newer(tx, producer, "native_alias", &material.to_string(), v.fact_revision, payload).await? {
				return Ok(());
			}
			if v.native_version_id.is_empty() {
				return Err(StateError::Peer("NATIVE_ALIAS_ID"));
			}
			let etag = (!v.native_etag.is_empty()).then_some(v.native_etag.clone());
			tx.execute("INSERT INTO native_version_alias(id,revision_id,source_id,native_version_id,native_etag,state,recorded_at,materialization_id) VALUES($1,$2,$3,$4,$5,$6,to_timestamp(($7::bigint/1000000)::double precision)+($7::bigint%1000000)*interval '1 microsecond',$1) ON CONFLICT(id) DO UPDATE SET state=excluded.state,native_etag=excluded.native_etag",&[&material,&revision,&source,&v.native_version_id,&etag,&v.state,&v.recorded_at_us]).await?;
			if v.state == "verified" {
				super::materialize::late_publication(tx, revision, source).await?;
			}
			Ok(())
		}
		Record::HeadProjection(v) => {
			let bucket = id(&v.bucket_id)?;
			let revision = optional_id(&v.head_revision_id)?;
			let selection = optional_id(&v.selection_revision_id)?;
			let frontier = v.causal_frontier.iter().map(|v| id(v)).collect::<Result<Vec<_>>>()?;
			let identity = capture::key_identity(bucket, &v.object_key);
			let fresh = if v.contract_version == 2 {
				facts::received(tx, producer, "head_projection", &identity, v.fact_revision, payload).await?
			} else {
				facts::newer(tx, producer, "head_projection", &identity, v.fact_revision, payload).await?
			};
			if !fresh {
				return Ok(());
			}
			dependencies(tx, producer, &v.dependencies).await?;
			if v.object_key.is_empty() || v.object_key.len() > 1024 || !matches!(v.state.as_str(), "live" | "deleted" | "conflict" | "payload_lost") {
				return Err(StateError::Peer("HEAD_STATE"));
			}
			if v.contract_version == 2 {
				let mut roots = frontier;
				roots.extend(revision);
				roots.sort();
				roots.dedup();
				if roots.is_empty() {
					return Err(StateError::Peer("HEAD_INPUT_BOUNDS"));
				}
				super::heads::merge(tx, context, bucket, &v.object_key, &roots).await?;
				return Ok(());
			}
			let old = tx
				.query_opt(
					"SELECT head_revision_id,state FROM object_head WHERE bucket_id=$1 AND key_bytes=$2 FOR UPDATE",
					&[&bucket, &v.object_key],
				)
				.await?;
			if let Some(old) = old {
				let local: Option<Uuid> = old.get(0);
				let unresolved = old.get::<_, String>(1) == "conflict";
				let unknown = if let Some(local) = local.filter(|r| Some(*r) != revision) {
					!tx.query_one(
						"SELECT EXISTS(SELECT 1 FROM applied_projection_fact WHERE producer_site=$1 AND kind='object_commit' AND identity=$2)",
						&[&producer, &local.to_string()],
					)
					.await?
					.get::<_, bool>(0)
				} else {
					false
				};
				if unresolved || unknown {
					tx.execute("INSERT INTO peer_pending_conflict(bucket_id,key_bytes,event_id,reason) SELECT $1,$2,event_id,'UNEXPECTED_CURRENT_HEAD' FROM inbox_event WHERE sender_site=$3 AND epoch=$4 AND sequence=$5 ON CONFLICT DO NOTHING",&[&bucket,&v.object_key,&producer,&epoch,&sequence]).await?;
					tx.execute(
						"UPDATE object_head SET state='conflict' WHERE bucket_id=$1 AND key_bytes=$2",
						&[&bucket, &v.object_key],
					)
					.await?;
					return Ok(());
				}
			}
			tx.execute("INSERT INTO object_head(bucket_id,key_bytes,key_hash,head_revision_id,state,catalog_generation,selection_revision_id,causal_frontier) VALUES($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT(bucket_id,key_bytes) DO UPDATE SET head_revision_id=excluded.head_revision_id,state=excluded.state,catalog_generation=excluded.catalog_generation,selection_revision_id=excluded.selection_revision_id,causal_frontier=excluded.causal_frontier",&[&bucket,&v.object_key,&Sha256::digest(&v.object_key).to_vec(),&revision,&v.state,&number(v.fact_revision)?,&selection,&frontier]).await?;
			Ok(())
		}
		Record::BindingState(v) => {
			let binding = id(&v.binding_id)?;
			let bucket = id(&v.bucket_id)?;
			let source = id(&v.source_id)?;
			if !facts::newer(tx, producer, "binding_state", &binding.to_string(), v.fact_revision, payload).await? {
				return Ok(());
			}
			let obsolete: bool = tx.query_one("SELECT EXISTS(SELECT 1 FROM bucket_source b JOIN virtual_bucket v ON v.id=b.bucket_id WHERE b.id=$1 AND b.bucket_id=$2 AND b.source_id=$3 AND (v.deleted OR NOT b.desired_enabled AND b.applied_state='disabled' OR b.mode_epoch>$4))", &[&binding,&bucket,&source,&number(v.mode_epoch)?]).await?.get(0);
			if obsolete {
				return Ok(());
			}
			if tx
				.execute(
					"UPDATE bucket_source SET applied_state=CASE WHEN compatibility_blocked OR configuration_blocked THEN 'blocked' ELSE $4 END,compatibility_state=CASE WHEN compatibility_blocked THEN $4 ELSE compatibility_state END WHERE id=$1 AND bucket_id=$2 AND source_id=$3 AND mode_epoch=$5",
					&[&binding, &bucket, &source, &v.applied_state, &number(v.mode_epoch)?],
				)
				.await? != 1
			{
				return Err(StateError::Peer("PENDING_BINDING_CONFIGURATION"));
			}
			super::policy_projection::apply(tx, bucket, source, &v.native_policy_state_json).await?;
			super::binding_compatibility::bucket(tx, bucket).await?;
			Ok(())
		}
		Record::CatalogReady(v) => {
			let bucket = id(&v.bucket_id)?;
			if !facts::newer(tx, producer, "catalog_ready", &bucket.to_string(), v.fact_revision, payload).await? {
				return Ok(());
			}
			if v.binding_set_sha256.len() != 32 {
				return Err(StateError::Peer("CATALOG_HASH"));
			}
			let superseded: bool = tx
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM inbox_event WHERE sender_site=$1 AND epoch=$2 AND record_kind='catalog_ready' AND fact_identity=$3 AND fact_revision>$4)",
					&[&producer, &epoch, &bucket.to_string(), &number(v.fact_revision)?],
				)
				.await?
				.get(0);
			if superseded
				|| tx
					.query_opt("SELECT deleted FROM virtual_bucket WHERE id=$1", &[&bucket])
					.await?
					.is_some_and(|r| r.get::<_, bool>(0))
			{
				return Ok(());
			}
			let pending: bool = tx
				.query_one(
					"SELECT EXISTS(SELECT 1 FROM inbox_event WHERE sender_site=$1 AND epoch=$2 AND sequence<$3 AND state<>'applied')",
					&[&producer, &epoch, &sequence],
				)
				.await?
				.get(0);
			if v.inventory_complete && pending {
				return Err(StateError::Peer("PENDING_IMPORT_PREFIX"));
			}
			let actual = if v.contract_version == 2 {
				capture::portable_binding_set(tx, bucket).await?
			} else {
				capture::binding_set(tx, bucket).await?
			};
			if v.inventory_complete && actual != v.binding_set_sha256 {
				return Err(StateError::Peer("PENDING_BINDING_SET"));
			}
			if tx
				.execute(
					"UPDATE virtual_bucket SET inventory_complete=$2,state=CASE WHEN $2 THEN 'active' ELSE state END WHERE id=$1",
					&[&bucket, &v.inventory_complete],
				)
				.await? != 1
			{
				return Err(StateError::Peer("PENDING_BUCKET"));
			}
			tx.execute("INSERT INTO peer_catalog_barrier(bucket_id,producer_site,fact_revision,marker_epoch,marker_sequence,binding_set_hash,inventory_complete) VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(bucket_id) DO UPDATE SET fact_revision=excluded.fact_revision,marker_epoch=excluded.marker_epoch,marker_sequence=excluded.marker_sequence,binding_set_hash=excluded.binding_set_hash,inventory_complete=excluded.inventory_complete",&[&bucket,&producer,&number(v.fact_revision)?,&epoch,&sequence,&v.binding_set_sha256,&v.inventory_complete]).await?;
			Ok(())
		}
		Record::SourceReadiness(v) => {
			let source = id(&v.source_id)?;
			if !facts::newer(tx, producer, "source_readiness", &source.to_string(), v.fact_revision, payload).await? {
				return Ok(());
			}
			if v.cleanup_state != "clean" || v.evidence_set_sha256.len() != 32 {
				return Err(StateError::Peer("PENDING_PROBE_CLEANUP"));
			}
			let Some((local_config, local_credential)) = super::source_identity::generations(
				tx,
				source,
				v.config_generation,
				v.credential_generation,
				&v.config_identity,
				&v.credential_identity,
			)
			.await?
			else {
				return Ok(());
			};
			let prefix = format!("{source}:{}:{}:", v.config_generation, v.credential_generation);
			let mut evidence = Vec::new();
			for d in &v.dependencies {
				if d.kind != "capability_evidence"
					|| !d.identity.starts_with(&prefix)
					|| d.revision == 0
					|| evidence.last().is_some_and(|(name, _): &(String, u64)| name >= &d.identity)
				{
					return Err(StateError::Peer("READINESS_DEPENDENCIES"));
				}
				evidence.push((d.identity.clone(), d.revision));
			}
			if v.state != "ready"
				|| evidence.is_empty()
				|| Sha256::digest(serde_json::to_vec(&evidence).map_err(|_| StateError::Configuration)?).as_slice() != v.evidence_set_sha256
			{
				return Err(StateError::Peer("READINESS_EVIDENCE_HASH"));
			}
			dependencies(tx, producer, &v.dependencies).await?;
			let actual = tx
				.query_opt(
					"SELECT s.config_generation::bigint,c.generation::bigint FROM source_connection s JOIN backend_credential c ON c.profile_id=s.credential_id WHERE s.id=$1",
					&[&source],
				)
				.await?
				.ok_or(StateError::Peer("PENDING_SOURCE_CONFIGURATION"))?;
			if actual.get::<_, i64>(0) > local_config || actual.get::<_, i64>(1) > local_credential {
				return Ok(());
			}
			let connection = properties(&v.connection)?;
			if tx.execute("UPDATE source_connection s SET applied_connection=$2,applied_config_generation=$3,applied_credential_generation=$4 WHERE id=$1 AND config_generation=$3 AND EXISTS(SELECT 1 FROM backend_credential c WHERE c.profile_id=s.credential_id AND c.generation=$4)",&[&source,&connection,&local_config,&local_credential]).await?!=1{return Err(StateError::Peer("PENDING_SOURCE_GENERATIONS"));}
			let members = super::source_identity::members(
				evidence,
				source,
				(v.config_generation, v.credential_generation),
				(local_config, local_credential),
			);
			let (utc, counter, site, action) = config::clock_tuple(v.clock.as_ref().ok_or(StateError::Peer("CLOCK_MISSING"))?)?;
			tx.execute("DELETE FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND (peer_event_clock IS NULL OR peer_event_clock<=ROW($5::bigint,$6::bigint,$7,$8)::action_clock) AND NOT ($4::jsonb ? (source_id::text||':'||config_generation::text||':'||credential_generation::text||':'||feature||':'||operation||':'||evidence_level))",&[&source,&local_config,&local_credential,&members,&utc,&counter,&site,&action]).await?;
			tx.execute("INSERT INTO peer_source_readiness(source_id,config_generation,credential_generation,evidence_hash,cleanup_state,fact_revision,evidence_members,event_clock) VALUES($1,$2,$3,$4,$5,$6,$7,ROW($8::bigint,$9::bigint,$10,$11)::action_clock) ON CONFLICT(source_id) DO UPDATE SET config_generation=excluded.config_generation,credential_generation=excluded.credential_generation,evidence_hash=excluded.evidence_hash,cleanup_state=excluded.cleanup_state,fact_revision=excluded.fact_revision,evidence_members=excluded.evidence_members,event_clock=excluded.event_clock",&[&source,&local_config,&local_credential,&v.evidence_set_sha256,&v.cleanup_state,&number(v.fact_revision)?,&members,&utc,&counter,&site,&action]).await?;
			tx.execute("UPDATE backend_credential c SET applied_generation=c.generation,apply_state='applied' WHERE c.profile_id=(SELECT credential_id FROM source_connection WHERE id=$1) AND NOT EXISTS(SELECT 1 FROM source_connection s WHERE s.credential_id=c.profile_id AND NOT s.deleted AND s.applied_credential_generation IS DISTINCT FROM c.generation)",&[&source]).await?;
			super::binding_compatibility::source(tx, source).await?;
			Ok(())
		}
		Record::CapabilityEvidence(v) => {
			let source = id(&v.source_id)?;
			tx.query_opt("SELECT id FROM source_connection WHERE id=$1 FOR UPDATE", &[&source]).await?;
			let identity = format!(
				"{source}:{}:{}:{}:{}:{}",
				v.config_generation, v.credential_generation, v.feature, v.operation, v.evidence_level
			);
			if !facts::newer(tx, producer, "capability_evidence", &identity, v.fact_revision, payload).await? {
				return Ok(());
			}
			let Some((local_config, local_credential)) = super::source_identity::generations(
				tx,
				source,
				v.config_generation,
				v.credential_generation,
				&v.config_identity,
				&v.credential_identity,
			)
			.await?
			else {
				return Ok(());
			};
			let membership = format!("{source}:{local_config}:{local_credential}:{}:{}:{}", v.feature, v.operation, v.evidence_level);
			let (utc, counter, site, action) = config::clock_tuple(v.clock.as_ref().ok_or(StateError::Peer("CLOCK_MISSING"))?)?;
			// Native generation numbers belong to a site's PG. After identity remap,
			// compare the actual local fact too, rather than the foreign counter key.
			let local_newer:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM local_projection_fact WHERE kind='capability_evidence' AND identity=$1 AND clock>=ROW($2::bigint,$3::bigint,$4,$5)::action_clock)",&[&membership,&utc,&counter,&site,&action]).await?.get(0);
			if local_newer {
				return Ok(());
			}
			let obsolete:bool=tx.query_one("SELECT EXISTS(SELECT 1 FROM peer_source_readiness WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND event_clock>=ROW($5::bigint,$6::bigint,$7,$8)::action_clock AND NOT evidence_members ? $4)",&[&source,&local_config,&local_credential,&membership,&utc,&counter,&site,&action]).await?.get(0);
			if obsolete {
				return Ok(());
			}
			tx.execute("INSERT INTO capability_evidence(source_id,config_generation,credential_generation,operation,feature,state,limits,evidence_level,verified_at,probe_version,reason,peer_event_clock) VALUES($1,$2,$3,$4,$5,$6,$7,$8,to_timestamp(($9::bigint/1000000)::double precision)+($9::bigint%1000000)*interval '1 microsecond',$10,$11,ROW($12::bigint,$13::bigint,$14,$15)::action_clock) ON CONFLICT(source_id,config_generation,credential_generation,feature,operation,evidence_level) DO UPDATE SET state=excluded.state,limits=excluded.limits,verified_at=excluded.verified_at,probe_version=excluded.probe_version,reason=excluded.reason,peer_event_clock=excluded.peer_event_clock WHERE capability_evidence.peer_event_clock IS NULL OR capability_evidence.peer_event_clock<excluded.peer_event_clock",&[&source,&local_config,&local_credential,&v.operation,&v.feature,&v.state,&json_bytes(&v.limits_json)?,&v.evidence_level,&v.verified_at_us,&v.probe_version,&v.safe_reason,&utc,&counter,&site,&action]).await?;
			super::binding_compatibility::source(tx, source).await?;
			Ok(())
		}
		Record::MultipartSession(_) | Record::MultipartSource(_) | Record::MultipartPart(_) => super::project_multipart::apply(tx, context, payload).await,
		_ => Err(StateError::Peer("PENDING_IMPLEMENTATION")),
	}
}
