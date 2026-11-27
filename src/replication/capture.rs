use super::{event_payload::Record, journal::Context, *};
use crate::state::{Result, StateError, types::Event};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio_postgres::Transaction;
use uuid::Uuid;

pub(crate) fn bytes(value: &Value) -> Result<Vec<u8>> {
	serde_json::to_vec(value).map_err(|_| StateError::Configuration)
}
pub(crate) fn properties(value: &Value) -> Result<Vec<Property>> {
	value
		.as_object()
		.ok_or(StateError::Configuration)?
		.iter()
		.map(|(name, value)| {
			Ok(Property {
				name: name.clone(),
				value: bytes(value)?,
			})
		})
		.collect()
}
pub(crate) fn checksum(value: Option<Value>) -> Option<LogicalChecksum> {
	value.filter(|v| !v.is_null()).map(|v| {
		let contract = v.get("contract").unwrap_or(&v);
		LogicalChecksum {
			algorithm: contract["algorithm"].as_str().unwrap_or_default().into(),
			checksum_type: contract["kind"].as_str().unwrap_or_default().into(),
			value: v["value"].as_str().unwrap_or_default().into(),
			parts: 0,
		}
	})
}
fn id(value: &Value, name: &str) -> Result<Uuid> {
	value[name].as_str().and_then(|v| Uuid::parse_str(v).ok()).ok_or(StateError::Peer("TRIGGER_ID"))
}

pub async fn trigger(tx: &Transaction<'_>, context: Context, event: &Event<'_>) -> Result<()> {
	let hash = Sha256::digest(event.payload).to_vec();
	if let Some(old) = tx
		.query_opt(
			"SELECT trigger_kind,trigger_hash::bytea FROM captured_local_event WHERE event_id=$1",
			&[&event.id],
		)
		.await?
	{
		if old.get::<_, String>(0) != event.kind || old.get::<_, Vec<u8>>(1) != hash {
			return Err(StateError::Conflict);
		}
		return Ok(());
	}
	let value: Value = serde_json::from_slice(event.payload).map_err(|_| StateError::Peer("TRIGGER_JSON"))?;
	if event.kind == "CapabilityRequirement" {
		let bucket = id(&value, "bucketId")?;
		let clock = clock::next(context.site, event.id, None).map_err(|_| StateError::Conflict)?;
		let payload = EventPayload {
			record: Some(Record::CapabilityRequirement(CapabilityRequirement {
				bucket_id: bucket.as_bytes().to_vec(),
				capability: value["feature"].as_str().ok_or(StateError::Configuration)?.into(),
				operation: value["operation"].as_str().ok_or(StateError::Configuration)?.into(),
				required_evidence: serde_json::from_value(value["requiredEvidence"].clone()).map_err(|_| StateError::Configuration)?,
				reason: "first_use".into(),
				first_seen_clock: Some(clock.clone()),
				evidence_revision_id: vec![],
			})),
		};
		journal::append(tx, context, event.id, event.producer, "capability_requirement", &payload, &clock, None).await?;
	} else if event.kind == "SourceAdmission" {
		binding(tx, context, id(&value, "bindingId")?).await?;
	} else {
		let revision = id(&value, "revisionId")?;
		object(tx, context, revision, event.producer).await?;
	}
	tx.execute(
		"INSERT INTO captured_local_event(event_id,trigger_kind,trigger_hash) VALUES($1,$2,$3)",
		&[&event.id, &event.kind, &hash],
	)
	.await?;
	Ok(())
}

pub async fn object(tx: &Transaction<'_>, context: Context, revision: Uuid, producer: Uuid) -> Result<()> {
	object_inner(tx, context, revision, producer, false).await
}
pub(crate) async fn bootstrap_object(tx: &Transaction<'_>, context: Context, revision: Uuid) -> Result<()> {
	object_inner(tx, context, revision, revision, true).await
}
async fn object_inner(tx: &Transaction<'_>, context: Context, revision: Uuid, producer: Uuid, historical: bool) -> Result<()> {
	let r=tx.query_one("SELECT r.bucket_id,r.key_bytes,r.parent_revision_ids,r.logical_version_id,r.kind,r.bytes_count,r.sha256,r.logical_etag,(extract(epoch FROM r.logical_last_modified)*1000000)::bigint,r.metadata,r.origin_site,r.origin_source_id,r.policy_context,r.logical_order::bigint,r.logical_checksum,COALESCE((SELECT id FROM operation WHERE result_revision_id=r.id ORDER BY created_at LIMIT 1),r.id) FROM object_revision r WHERE r.id=$1",&[&revision]).await?;
	let bucket: Uuid = r.get(0);
	let key: Vec<u8> = r.get(1);
	let parents: Vec<Uuid> = r.get(2);
	let source: Option<Uuid> = r.get(11);
	let origin: Option<Uuid> = r.get(10);
	let policy: Value = r.get(12);
	let micros: Option<i64> = r.get(8);
	let kind: String = r.get(4);
	let operation: Uuid = r.get(15);
	let deletion = tx
		.query_opt(
			"SELECT required_sources,targeted_logical_version FROM delete_record WHERE delete_revision=$1",
			&[&revision],
		)
		.await?;
	let required: Vec<Uuid> = deletion.as_ref().map(|r| r.get(0)).unwrap_or_default();
	let target_logical: Option<Uuid> = deletion.as_ref().and_then(|r| r.get(1));
	let target = policy.get("targetRevision").and_then(|v| v.as_str()).and_then(|v| Uuid::parse_str(v).ok());
	let mut record = ObjectCommit {
		operation_id: operation.as_bytes().to_vec(),
		revision_id: revision.as_bytes().to_vec(),
		logical_version_id: r.get::<_, Uuid>(3).as_bytes().to_vec(),
		bucket_id: bucket.as_bytes().to_vec(),
		object_key: key.clone(),
		parent_revisions: parents.iter().map(|v| v.as_bytes().to_vec()).collect(),
		kind: match kind.as_str() {
			"put" => MutationKind::MutationPut as i32,
			"delete" => MutationKind::MutationDelete as i32,
			"delete_version" => MutationKind::MutationDeleteVersion as i32,
			_ => MutationKind::MutationMetadata as i32,
		},
		commit_clock: None,
		size_bytes: r.get::<_, Option<i64>>(5).unwrap_or(0) as u64,
		payload_sha256: r.get::<_, Option<Vec<u8>>>(6).unwrap_or_default(),
		logical_etag: r.get::<_, Option<String>>(7).unwrap_or_default(),
		properties: properties(&r.get::<_, Value>(9))?,
		target_logical_version_id: target_logical.map(|v| v.as_bytes().to_vec()).unwrap_or_default(),
		logical_version_class: policy.get("logicalVersionClass").and_then(Value::as_str).unwrap_or_default().into(),
		logical_last_modified_ms: micros.unwrap_or(0) / 1000,
		logical_last_modified_us: micros.unwrap_or(0),
		origin_site_id: origin.map(|v| v.as_bytes().to_vec()).unwrap_or_default(),
		origin_source_id: source.map(|v| v.as_bytes().to_vec()).unwrap_or_default(),
		history_order: r.get::<_, i64>(13) as u64,
		logical_checksum: checksum(r.get(14)),
		payload_known: r.get::<_, Option<Vec<u8>>>(6).is_some(),
		operation_state: "committed".into(),
		required_sources: required.iter().map(|v| v.as_bytes().to_vec()).collect(),
		policy_context_json: bytes(&policy)?,
		..Default::default()
	};
	let known: bool = tx
		.query_one(
			"SELECT EXISTS(SELECT 1 FROM local_projection_fact WHERE kind='object_commit' AND identity=$1) OR EXISTS(SELECT 1 FROM applied_projection_fact WHERE kind='object_commit' AND identity=$1)",
			&[&revision.to_string()],
		)
		.await?
		.get(0);
	if !known {
		tx.execute(
			"INSERT INTO revision_origin_operation(revision_id,producer_site,operation_id) VALUES($1,$2,$3) ON CONFLICT DO NOTHING",
			&[&revision, &context.site, &operation],
		)
		.await?;
		let observation = policy.get("observationId").and_then(Value::as_str).and_then(|v| Uuid::parse_str(v).ok());
		let event = if let Some(observation) = observation {
			let row=tx.query_opt("SELECT source_id,origin_time_kind,(extract(epoch FROM observed_from)*1000000)::bigint,(extract(epoch FROM observed_until)*1000000)::bigint,native_version_id FROM observed_object WHERE id=$1",&[&observation]).await?.ok_or(StateError::Peer("OBSERVATION_SOURCE_MISSING"))?;
			let source: Uuid = row.get(0);
			record.origin_site_id.clear();
			record.origin_source_id = source.as_bytes().to_vec();
			Record::ObservedChange(ObservedChange {
				observation_id: observation.as_bytes().to_vec(),
				source_id: source.as_bytes().to_vec(),
				time_origin: policy.get("timeOrigin").and_then(Value::as_str).unwrap_or("observed").into(),
				source_version_token: row.get::<_, Option<String>>(4).unwrap_or_default(),
				observed_from_us: row.get(2),
				observed_until_us: row.get(3),
				observation_window_known: true,
				change: Some(record),
				..Default::default()
			})
		} else {
			Record::ObjectCommit(record)
		};
		if historical {
			let r = tx
				.query_one(
					"SELECT (clock).utc_ms,(clock).logical_counter,(clock).site_id,(clock).action_id FROM object_revision WHERE id=$1",
					&[&revision],
				)
				.await?;
			let clock = if let Some(utc) = r.get::<_, Option<i64>>(0) {
				Clock {
					utc_ms: utc,
					logical_counter: r.get::<_, i64>(1) as u64,
					site_id: r.get::<_, Uuid>(2).as_bytes().to_vec(),
					action_id: r.get::<_, Uuid>(3).as_bytes().to_vec(),
				}
			} else {
				Clock {
					utc_ms: micros.ok_or(StateError::Peer("PEER_BOOTSTRAP_UNKNOWN_HISTORY_TIME"))? / 1000,
					logical_counter: 0,
					site_id: context.site.as_bytes().to_vec(),
					action_id: revision.as_bytes().to_vec(),
				}
			};
			facts::historical(tx, context, "object_commit", &revision.to_string(), event, producer, clock).await?;
		} else {
			facts::emit(tx, context, "object_commit", &revision.to_string(), event, producer).await?;
		}
	}
	let mut related = parents;
	related.push(revision);
	if let Some(target) = target {
		related.push(target);
	}
	related.sort();
	related.dedup();
	for revision in related.iter().copied() {
		version(tx, context, revision, producer).await?;
		for row in tx
			.query("SELECT source_id FROM replica_state WHERE revision_id=$1 ORDER BY source_id", &[&revision])
			.await?
		{
			replica(tx, context, revision, row.get(0), producer).await?;
		}
		for row in tx
			.query("SELECT id FROM native_version_alias WHERE revision_id=$1 ORDER BY id", &[&revision])
			.await?
		{
			alias(tx, context, row.get(0), producer).await?;
		}
	}
	head(tx, context, bucket, &key, producer, &related).await?;
	Ok(())
}
pub async fn version(tx: &Transaction<'_>, context: Context, revision: Uuid, producer: Uuid) -> Result<()> {
	if let Some(r)=tx.query_opt("SELECT wire_version_id,logical_removed_at IS NOT NULL,(extract(epoch FROM logical_removed_at)*1000000)::bigint,history_order::bigint FROM object_version WHERE revision_id=$1",&[&revision]).await? {
		let order:Option<i64>=r.get(3);let value=VersionProjection {revision_id:revision.as_bytes().to_vec(),wire_version_id:r.get(0),removed:r.get(1),removed_at_us:r.get::<_,Option<i64>>(2).unwrap_or(0),has_history_order:order.is_some(),history_order:order.unwrap_or(0),contract_version:2,..Default::default()};
		facts::emit(tx,context,"version_projection",&revision.to_string(),Record::VersionProjection(value),producer).await?;
	}
	Ok(())
}
pub async fn replica(tx: &Transaction<'_>, context: Context, revision: Uuid, source: Uuid, producer: Uuid) -> Result<()> {
	let r=tx.query_one("SELECT logical_version_id,native_version_id,native_etag,(extract(epoch FROM native_mtime)*1000000)::bigint,verified_size,verified_hash,state,delete_outcome FROM replica_state WHERE revision_id=$1 AND source_id=$2",&[&revision,&source]).await?;
	let native: Option<String> = r.get(1);
	let state: String = r.get(6);
	let value = ReplicaUpdate {
		revision_id: revision.as_bytes().to_vec(),
		source_id: source.as_bytes().to_vec(),
		logical_version_id: r.get::<_, Uuid>(0).as_bytes().to_vec(),
		native_version_known: native.is_some(),
		native_version_id: native.unwrap_or_default(),
		native_etag: r.get::<_, Option<String>>(2).unwrap_or_default(),
		native_last_modified_ms: r.get::<_, Option<i64>>(3).unwrap_or(0) / 1000,
		verified_size: r.get::<_, Option<i64>>(4).unwrap_or(0) as u64,
		verified_sha256: r.get::<_, Option<Vec<u8>>>(5).unwrap_or_default(),
		state: match state.as_str() {
			"verified" => ReplicaState::ReplicaVerified as i32,
			"missing" => ReplicaState::ReplicaMissing as i32,
			"stale" => ReplicaState::ReplicaStale as i32,
			_ => ReplicaState::ReplicaIndeterminate as i32,
		},
		delete_outcome: r.get::<_, Option<String>>(7).unwrap_or_default(),
		current_mapping: true,
		..Default::default()
	};
	facts::emit(
		tx,
		context,
		"replica_update",
		&format!("{revision}:{source}"),
		Record::ReplicaUpdate(value),
		producer,
	)
	.await?;
	Ok(())
}
pub async fn alias(tx: &Transaction<'_>, context: Context, id: Uuid, producer: Uuid) -> Result<()> {
	let r=tx.query_one("SELECT revision_id,source_id,native_version_id,native_etag,state,(extract(epoch FROM recorded_at)*1000000)::bigint,COALESCE(materialization_id,id) FROM native_version_alias WHERE id=$1",&[&id]).await?;
	let material: Uuid = r.get(6);
	let value = NativeAlias {
		materialization_id: material.as_bytes().to_vec(),
		revision_id: r.get::<_, Uuid>(0).as_bytes().to_vec(),
		source_id: r.get::<_, Uuid>(1).as_bytes().to_vec(),
		native_version_id: r.get(2),
		native_etag: r.get::<_, Option<String>>(3).unwrap_or_default(),
		state: r.get(4),
		recorded_at_us: r.get(5),
		..Default::default()
	};
	facts::emit(tx, context, "native_alias", &material.to_string(), Record::NativeAlias(value), producer).await?;
	Ok(())
}
async fn head(tx: &Transaction<'_>, context: Context, bucket: Uuid, key: &[u8], producer: Uuid, related: &[Uuid]) -> Result<()> {
	if let Some(row) = tx
		.query_opt("SELECT h.head_revision_id,r.id FROM object_head h LEFT JOIN object_revision r ON r.id=h.selection_revision_id AND r.kind='delete_version' WHERE h.bucket_id=$1 AND h.key_bytes=$2", &[&bucket, &key])
		.await?
		&& let Some(revision) = row.get::<_, Option<Uuid>>(0) {
			let mut roots=vec![revision];
			roots.extend(row.get::<_,Option<Uuid>>(1));
			super::heads::merge(tx, context, bucket, key, &roots).await?;
		}
	let Some(r) = tx
		.query_opt(
			"SELECT head_revision_id,state,selection_revision_id,causal_frontier FROM object_head WHERE bucket_id=$1 AND key_bytes=$2",
			&[&bucket, &key],
		)
		.await?
	else {
		return Ok(());
	};
	let revision: Option<Uuid> = r.get(0);
	let selection: Option<Uuid> = r.get(2);
	let frontier: Vec<Uuid> = r.get(3);
	let mut deps = Vec::new();
	if let Some(revision) = revision {
		deps.push(FactDependency {
			kind: "object_commit".into(),
			identity: revision.to_string(),
			revision: 1,
			producer_site_id: context.site.as_bytes().to_vec(),
		});
		for row in tx.query("SELECT f.kind,f.identity,f.revision::bigint FROM local_projection_fact f WHERE f.kind='replica_update' AND f.identity=ANY(SELECT $1::text||':'||source_id::text FROM replica_state WHERE revision_id=$2)",&[&revision.to_string(),&revision]).await? {deps.push(FactDependency {kind:row.get(0),identity:row.get(1),revision:row.get::<_,i64>(2) as u64,producer_site_id:context.site.as_bytes().to_vec()});}
	}
	for dependency in frontier.iter() {
		deps.push(FactDependency {
			kind: "object_commit".into(),
			identity: dependency.to_string(),
			revision: 1,
			producer_site_id: context.site.as_bytes().to_vec(),
		});
	}
	// A head must not become readable before the corresponding logical version
	// visibility (including replacement/removal of an earlier null version).
	for row in tx
		.query(
			"SELECT identity,revision::bigint FROM local_projection_fact WHERE kind='version_projection' AND identity=ANY($1)",
			&[&related.iter().map(Uuid::to_string).collect::<Vec<_>>()],
		)
		.await?
	{
		deps.push(FactDependency {
			kind: "version_projection".into(),
			identity: row.get(0),
			revision: row.get::<_, i64>(1) as u64,
			producer_site_id: context.site.as_bytes().to_vec(),
		});
	}
	deps.sort_by(|a, b| (&a.kind, &a.identity).cmp(&(&b.kind, &b.identity)));
	deps.dedup_by(|a, b| a.kind == b.kind && a.identity == b.identity);
	for dependency in &mut deps {
		let local = tx
			.query_opt(
				"SELECT revision::bigint FROM local_projection_fact WHERE kind=$1 AND identity=$2",
				&[&dependency.kind, &dependency.identity],
			)
			.await?;
		if let Some(row) = local {
			dependency.producer_site_id = context.site.as_bytes().to_vec();
			dependency.revision = row.get::<_, i64>(0) as u64;
		} else {
			let row=tx.query_opt("SELECT producer_site,revision::bigint FROM applied_projection_fact WHERE kind=$1 AND identity=$2 ORDER BY event_clock DESC NULLS LAST,producer_site LIMIT 1",&[&dependency.kind,&dependency.identity]).await?.ok_or(StateError::Peer("PENDING_FACT_DEPENDENCY"))?;
			dependency.producer_site_id = row.get::<_, Uuid>(0).as_bytes().to_vec();
			dependency.revision = row.get::<_, i64>(1) as u64;
		}
	}
	let value = HeadProjection {
		contract_version: 2,
		selection_revision_id: selection.map(|v| v.as_bytes().to_vec()).unwrap_or_default(),
		causal_frontier: frontier.iter().map(|v| v.as_bytes().to_vec()).collect(),
		bucket_id: bucket.as_bytes().to_vec(),
		object_key: key.to_vec(),
		head_revision_id: revision.map(|v| v.as_bytes().to_vec()).unwrap_or_default(),
		state: r.get(1),
		dependencies: deps,
		..Default::default()
	};
	let identity = key_identity(bucket, key);
	facts::emit(tx, context, "head_projection", &identity, Record::HeadProjection(value), producer).await?;
	Ok(())
}
pub fn key_identity(bucket: Uuid, key: &[u8]) -> String {
	format!("{bucket}:{}", base64::Engine::encode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, key))
}
pub async fn binding_set(tx: &Transaction<'_>, bucket: Uuid) -> Result<Vec<u8>> {
	let value:Value=tx.query_one("SELECT COALESCE(jsonb_agg(jsonb_build_object('id',b.id,'source',b.source_id,'enabled',b.desired_enabled,'state',b.applied_state,'config',s.config_generation::text,'credential',c.generation::text) ORDER BY b.id),'[]') FROM bucket_source b JOIN source_connection s ON s.id=b.source_id JOIN backend_credential c ON c.profile_id=s.credential_id WHERE b.bucket_id=$1",&[&bucket]).await?.get(0);
	Ok(Sha256::digest(bytes(&value)?).to_vec())
}

pub async fn portable_binding_set(tx: &Transaction<'_>, bucket: Uuid) -> Result<Vec<u8>> {
	let rows = tx
		.query(
			"SELECT id,source_id,desired_enabled,applied_state FROM bucket_source WHERE bucket_id=$1 AND NOT configuration_blocked ORDER BY id",
			&[&bucket],
		)
		.await?;
	let mut values = Vec::with_capacity(rows.len());
	for row in rows {
		let source: Uuid = row.get(1);
		let identity = super::source_identity::state(tx, source).await?;
		values.push(serde_json::json!([
			row.get::<_, Uuid>(0),
			source,
			row.get::<_, bool>(2),
			row.get::<_, String>(3),
			identity.config_identity,
			identity.credential_identity
		]));
	}
	Ok(Sha256::digest(bytes(&serde_json::Value::Array(values))?).to_vec())
}
pub async fn catalog(tx: &Transaction<'_>, context: Context, bucket: Uuid) -> Result<()> {
	let complete: bool = tx
		.query_one("SELECT inventory_complete FROM virtual_bucket WHERE id=$1", &[&bucket])
		.await?
		.get(0);
	let value = CatalogReady {
		contract_version: 2,
		bucket_id: bucket.as_bytes().to_vec(),
		inventory_complete: complete,
		binding_set_sha256: portable_binding_set(tx, bucket).await?,
		..Default::default()
	};
	facts::emit(tx, context, "catalog_ready", &bucket.to_string(), Record::CatalogReady(value), bucket).await?;
	Ok(())
}
pub async fn source(tx: &Transaction<'_>, context: Context, source: Uuid) -> Result<()> {
	tx.query_opt("SELECT id FROM source_connection WHERE id=$1 FOR UPDATE", &[&source]).await?;
	let source_row=tx.query_one("SELECT applied_connection,applied_config_generation::bigint,applied_credential_generation::bigint,NOT EXISTS(SELECT 1 FROM probe_run WHERE source_id=$1 AND cleanup_status<>'clean') FROM source_connection WHERE id=$1",&[&source]).await?;
	let Some(connection) = source_row.get::<_, Option<Value>>(0) else {
		return Ok(());
	};
	let Some(config) = source_row.get::<_, Option<i64>>(1) else { return Ok(()) };
	let Some(credential) = source_row.get::<_, Option<i64>>(2) else {
		return Ok(());
	};
	let native_identity = super::source_identity::state(tx, source).await?;
	if native_identity.config_generation != config || native_identity.credential_generation != credential {
		return Ok(());
	}
	let mut revisions = Vec::new();
	for row in tx.query("SELECT feature,operation,state,evidence_level,limits,reason,(extract(epoch FROM verified_at)*1000000)::bigint,probe_version FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 ORDER BY feature,operation,evidence_level",&[&source,&config,&credential]).await? {
		let feature:String=row.get(0);let operation:String=row.get(1);let level:String=row.get(3);let identity=format!("{source}:{config}:{credential}:{feature}:{operation}:{level}");
		let evidence=CapabilityEvidence {source_id:source.as_bytes().to_vec(),config_generation:config as u64,credential_generation:credential as u64,config_identity:native_identity.config_identity.clone(),credential_identity:native_identity.credential_identity.clone(),feature:feature.clone(),operation:operation.clone(),state:row.get(2),evidence_level:level.clone(),limits_json:bytes(&row.get::<_,Value>(4))?,safe_reason:row.get(5),verified_at_us:row.get(6),probe_version:row.get(7),..Default::default()};
		let revision=facts::emit(tx,context,"capability_evidence",&identity,Record::CapabilityEvidence(evidence),source).await?;
		tx.execute("UPDATE capability_evidence e SET peer_event_clock=f.clock FROM local_projection_fact f WHERE f.kind='capability_evidence' AND f.identity=$1 AND e.source_id=$2 AND e.config_generation=$3 AND e.credential_generation=$4 AND e.feature=$5 AND e.operation=$6 AND e.evidence_level=$7",&[&identity,&source,&config,&credential,&feature,&operation,&level]).await?;
		revisions.push((identity,revision));
	}
	if source_row.get::<_, bool>(3) && !revisions.is_empty() {
		revisions.sort_by(|a, b| a.0.cmp(&b.0));
		let evidence_hash = Sha256::digest(serde_json::to_vec(&revisions).map_err(|_| StateError::Configuration)?).to_vec();
		let readiness = SourceReadiness {
			config_identity: native_identity.config_identity,
			credential_identity: native_identity.credential_identity,
			source_id: source.as_bytes().to_vec(),
			config_generation: config as u64,
			credential_generation: credential as u64,
			connection: properties(&connection)?,
			state: "ready".into(),
			cleanup_state: "clean".into(),
			evidence_set_sha256: evidence_hash,
			dependencies: revisions
				.iter()
				.map(|(identity, revision)| FactDependency {
					kind: "capability_evidence".into(),
					identity: identity.clone(),
					revision: *revision,
					producer_site_id: context.site.as_bytes().to_vec(),
				})
				.collect(),
			..Default::default()
		};
		facts::emit(tx, context, "source_readiness", &source.to_string(), Record::SourceReadiness(readiness), source).await?;
	}
	Ok(())
}

/// A partial local probe is not readiness, but its individual measurement must
/// still have an authored clock before another site's evidence can replace it.
pub async fn capability(tx: &Transaction<'_>, source: Uuid, config: i64, credential: i64, feature: &str, operation: &str, level: &str) -> Result<()> {
	let Some(context) = journal::context(tx).await? else { return Ok(()) };
	let native = super::source_identity::state(tx, source).await?;
	if native.config_generation != config || native.credential_generation != credential {
		return Ok(());
	}
	let row=tx.query_one("SELECT state,limits,reason,(extract(epoch FROM verified_at)*1000000)::bigint,probe_version FROM capability_evidence WHERE source_id=$1 AND config_generation=$2 AND credential_generation=$3 AND feature=$4 AND operation=$5 AND evidence_level=$6",&[&source,&config,&credential,&feature,&operation,&level]).await?;
	let identity = format!("{source}:{config}:{credential}:{feature}:{operation}:{level}");
	let value = CapabilityEvidence {
		source_id: source.as_bytes().to_vec(),
		config_generation: config as u64,
		credential_generation: credential as u64,
		feature: feature.into(),
		operation: operation.into(),
		evidence_level: level.into(),
		state: row.get(0),
		limits_json: bytes(&row.get::<_, Value>(1))?,
		safe_reason: row.get(2),
		verified_at_us: row.get(3),
		probe_version: row.get(4),
		config_identity: native.config_identity,
		credential_identity: native.credential_identity,
		..Default::default()
	};
	facts::emit(tx, context, "capability_evidence", &identity, Record::CapabilityEvidence(value), source).await?;
	tx.execute("UPDATE capability_evidence e SET peer_event_clock=f.clock FROM local_projection_fact f WHERE f.kind='capability_evidence' AND f.identity=$1 AND e.source_id=$2 AND e.config_generation=$3 AND e.credential_generation=$4 AND e.feature=$5 AND e.operation=$6 AND e.evidence_level=$7",&[&identity,&source,&config,&credential,&feature,&operation,&level]).await?;
	Ok(())
}
pub async fn binding(tx: &Transaction<'_>, context: Context, binding: Uuid) -> Result<()> {
	let r = tx
		.query_one(
			"SELECT bucket_id,source_id,applied_state,mode_epoch::bigint FROM bucket_source WHERE id=$1",
			&[&binding],
		)
		.await?;
	let value = BindingState {
		binding_id: binding.as_bytes().to_vec(),
		bucket_id: r.get::<_, Uuid>(0).as_bytes().to_vec(),
		source_id: r.get::<_, Uuid>(1).as_bytes().to_vec(),
		applied_state: r.get(2),
		mode_epoch: r.get::<_, i64>(3) as u64,
		native_policy_state_json: super::policy_projection::capture(tx, r.get(0), r.get(1)).await?,
		..Default::default()
	};
	facts::emit(tx, context, "binding_state", &binding.to_string(), Record::BindingState(value), binding).await?;
	Ok(())
}
