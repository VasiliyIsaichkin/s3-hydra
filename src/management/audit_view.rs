use super::Result;
use serde_json::{Value, json};
use tokio_postgres::{GenericClient, Row};
use uuid::Uuid;

pub async fn ids<C: GenericClient + Sync>(client: &C, after: Uuid, limit: i64) -> Result<Vec<Uuid>> {
	let rows = client
		.query(
			"SELECT id FROM (
			(SELECT id FROM audit_event WHERE id>$1 ORDER BY id LIMIT $2)
			UNION
			(SELECT id FROM hydra.management_operation_audit WHERE id>$1 ORDER BY id LIMIT $2)
		) events ORDER BY id LIMIT $2",
			&[&after, &limit],
		)
		.await?;
	Ok(rows.iter().map(|r| r.get(0)).collect())
}

pub async fn rows<C: GenericClient + Sync>(client: &C, ids: &[Uuid]) -> Result<Vec<Value>> {
	let rows = client
		.query(
			"SELECT id,actor_kind,actor_id,action,resource_refs,result,reason,request_id,operation_id,
		        to_char(occurred_at AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')
		 FROM (
		   SELECT id,actor_kind,actor_id,action,resource_refs,result,reason,request_id,operation_id,occurred_at
		   FROM audit_event WHERE id=ANY($1)
		   UNION ALL
		   SELECT id,actor_kind,actor_id,action,resource_refs,result,reason,request_id,operation_id,occurred_at
		   FROM hydra.management_operation_audit WHERE id=ANY($1)
		 ) events ORDER BY id",
			&[&ids],
		)
		.await?;
	Ok(rows.iter().map(record).collect())
}

fn record(row: &Row) -> Value {
	let original: &str = row.get(3);
	let (action, resource_type) = action(original);
	let operation: Option<Uuid> = row.get(8);
	let outcome = match row.get::<_, &str>(5) {
		"success" if operation.is_some() && action != "operation_result" => "accepted",
		"success" | "succeeded" => "succeeded",
		"accepted" => "accepted",
		"denied" | "blocked" => "denied",
		_ => "failed",
	};
	let mut dto = json!({"id":row.get::<_,Uuid>(0),"occurredAt":row.get::<_,String>(9),"action":action,"outcome":outcome});
	if let Some(actor) = row
		.get::<_, Option<Uuid>>(2)
		.filter(|_| matches!(row.get::<_, &str>(1), "ui_user" | "bootstrap"))
	{
		dto["actorUserId"] = json!(actor);
	}
	if let Some(id) = row.get::<_, Option<Uuid>>(7) {
		dto["requestId"] = json!(id);
	}
	if let Some(id) = operation {
		dto["operationId"] = json!(id);
	}
	if let Some(kind) = resource_type
		&& let Some(id) = row.get::<_, Vec<Uuid>>(4).first()
	{
		dto["resource"] = json!({"resourceType":kind,"resourceId":id});
	}
	if outcome == "denied" {
		dto["reason"] = json!(match row.get::<_, Option<&str>>(6) {
			Some("role_required") => "Недостаточно прав для команды",
			Some("resource_busy") => "Команда конфликтует с активной операцией",
			Some("key_inactive") => "Ключ отозван или срок его действия истёк",
			Some("capability_conflict") => "Источник не подтверждает обязательную возможность",
			Some("last_administrator") => "Требуется хотя бы один действующий администратор",
			Some("rejoin_unavailable") => "Площадка сейчас не может выполнить возвращение",
			Some("replica_required") => "Действие оставит бакет без необходимой подтверждённой копии",
			_ => "Текущее состояние не позволяет выполнить команду",
		});
	} else if matches!(action, "key_reveal" | "credential_reveal") && row.get::<_, Option<&str>>(6) == Some("reveal_justification_supplied") {
		dto["reason"] = json!("Оператор указал обоснование раскрытия ключа");
	}
	dto
}

fn action(original: &str) -> (&'static str, Option<&'static str>) {
	match original {
		"login" => ("login", None),
		"logout" => ("logout", None),
		"changeOwnPassword" | "password_change" => ("password_change", Some("user")),
		"createSite" | "site_create" | "sites_POST" => ("site_create", Some("site")),
		"updateSite" | "site_update" | "sites_PATCH" => ("site_update", Some("site")),
		"assignPrimarySite" | "sites_primary" | "primary_assign" | "site_primary" => ("primary_assign", Some("site")),
		"chooseRejoin" | "rejoin_choose" | "recovery.rejoin" => ("rejoin_choose", None),
		"createBucket" | "bucket_create" | "buckets_POST" => ("bucket_create", Some("bucket")),
		"updateBucket" | "bucket_update" | "buckets_PATCH" => ("bucket_update", Some("bucket")),
		"deleteBucketConfiguration" | "bucket_delete" | "buckets_DELETE" => ("bucket_delete", Some("bucket")),
		"updateBucketPolicy" | "policy_update" | "policies_PATCH" => ("policy_update", Some("bucket")),
		"createSource" | "source_create" | "sources_POST" => ("source_create", Some("source")),
		"updateSource" | "source_update" | "sources_PATCH" => ("source_update", Some("source")),
		"attachSource" | "source_attach" => ("source_attach", Some("bucket")),
		"detachSource" | "source_detach" => ("source_detach", Some("bucket")),
		"rerunSourceDiagnostics" | "source_diagnostics" => ("source_diagnostics", Some("source")),
		"reconcileSourceBinding" | "source_reconcile" => ("source_reconcile", Some("bucket")),
		"updateSourceBinding" | "binding_update" => ("binding_update", Some("bucket")),
		"createPrincipal" | "principal_create" | "principals_POST" => ("principal_create", Some("principal")),
		"updatePrincipal" | "principal_update" | "principals_PATCH" => ("principal_update", Some("principal")),
		"deletePrincipal" | "principal_delete" | "principals_DELETE" => ("principal_delete", Some("principal")),
		"createKey" | "key_create" | "keys_POST" => ("key_create", Some("key")),
		"updateKey" | "key_update" | "keys_PATCH" => ("key_update", Some("key")),
		"revokeKey" | "key_revoke" | "keys_DELETE" => ("key_revoke", Some("key")),
		"revealKey" | "key_reveal" | "keys_reveal" => ("key_reveal", Some("key")),
		"importCredential" | "credential_import" | "credentials_POST" => ("credential_import", Some("credential")),
		"updateCredential" | "credential_update" | "credentials_PATCH" => ("credential_update", Some("credential")),
		"deleteCredential" | "credential_delete" | "credentials_DELETE" => ("credential_delete", Some("credential")),
		"revealCredential" | "credential_reveal" | "credentials_reveal" => ("credential_reveal", Some("credential")),
		"createUser" | "user_create" | "users_POST" | "user_bootstrap" => ("user_create", Some("user")),
		"updateUser" | "user_update" | "users_PATCH" => ("user_update", Some("user")),
		"resetUserPassword" | "password_reset" => ("password_reset", Some("user")),
		"updateSettings" | "settings_update" | "settings_PATCH" => ("settings_update", Some("settings")),
		"createRecoverySnapshot" | "snapshot_export" | "recovery.snapshot" => ("snapshot_export", None),
		"runRecoveryCompaction" | "compaction" | "recovery.compaction" => ("compaction", None),
		"replaceDiscardedPeerDatabase" | "replacement" | "recovery.replacement" => ("replacement", None),
		"createS3RecoveryPreview" | "s3_preview" | "recovery.s3_preview" => ("s3_preview", None),
		"applyS3RecoveryPreview" | "s3_apply" | "recovery.s3_apply" => ("s3_apply", None),
		"resolveS3RecoveryConflict" | "s3_resolve" | "recovery.s3_resolve" => ("s3_resolve", None),
		"handoffMultipartOwnership" | "multipart_handoff" | "uploads_POST" => ("multipart_handoff", None),
		"operation_result" => ("operation_result", None),
		"sites_POST_primary" => ("primary_assign", Some("site")),
		old if old.starts_with("PATCH /api/v1/buckets/") => ("binding_update", Some("bucket")),
		old if old.starts_with("POST /api/v1/buckets/") && old.ends_with("/reconcile") => ("source_reconcile", Some("bucket")),
		old if old.starts_with("recovery.") || old == "control_conflict" => ("recovery_event", None),
		_ => ("management_action", None),
	}
}
