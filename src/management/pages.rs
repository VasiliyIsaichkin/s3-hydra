use super::{ApiError, Management, Result, audit_view, capability_dto, cursor, operations, read_model, resources, status};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio_postgres::GenericClient;
use uuid::Uuid;

const PAGE_CONTEXT: &str = "page";

pub(super) struct Query {
	pub limit: i64,
	cursor: Option<String>,
}

impl Query {
	pub fn parse(query: Option<&str>) -> Result<Self> {
		let mut limit = None;
		let mut cursor = None;
		for (key, value) in url::form_urlencoded::parse(query.unwrap_or_default().as_bytes()) {
			match key.as_ref() {
				"pageSize" if limit.is_none() => {
					limit = Some(value.parse().ok().filter(|v| (1..=1000).contains(v)).ok_or(ApiError::invalid())?);
				}
				"cursor" if cursor.is_none() && !value.is_empty() && value.len() <= 2048 => cursor = Some(value.into_owned()),
				_ => return Err(ApiError::invalid()),
			}
		}
		Ok(Self {
			limit: limit.unwrap_or(100),
			cursor,
		})
	}
}

#[derive(Deserialize, Serialize)]
struct PageCursor {
	scope: cursor::Scope,
	collection: String,
	revision: String,
	after: Uuid,
}

fn after(state: &Management, scope: &cursor::Scope, collection: &str, revision: &str, query: &Query) -> Result<Uuid> {
	let Some(raw) = &query.cursor else { return Ok(Uuid::nil()) };
	let payload: Value = cursor::open(state, PAGE_CONTEXT, raw).map_err(|_| ApiError::new(400, "InvalidCursor"))?;
	let token: PageCursor = serde_json::from_value(payload).map_err(|_| ApiError::new(409, "PageCursorExpired"))?;
	if token.scope != *scope || token.collection != collection || token.revision != revision {
		return Err(ApiError::new(409, "PageCursorExpired"));
	}
	Ok(token.after)
}

fn page(state: &Management, scope: &cursor::Scope, collection: &str, revision: &str, after: Option<Uuid>, items: Vec<Value>) -> Result<Value> {
	let next = after
		.map(|after| {
			cursor::seal(
				state,
				PAGE_CONTEXT,
				&PageCursor {
					scope: scope.clone(),
					collection: collection.to_owned(),
					revision: revision.to_owned(),
					after,
				},
			)
		})
		.transpose()?;
	Ok(json!({"items":items,"collectionRevision":revision,"nextCursor":next}))
}

pub async fn revision<C: GenericClient + Sync>(client: &C, collection: &str) -> Result<String> {
	let sql = match collection {
		"operations" | "audit" => "SELECT revision::text FROM hydra.management_index_revision WHERE name=$1",
		"sites" => {
			"SELECT revision::text||COALESCE((SELECT '.'||(clock).action_id::text FROM primary_assignment WHERE singleton),'')
			 FROM hydra.management_index_revision WHERE name=$1"
		}
		"capabilities" => {
			"SELECT s.revision::text||'.'||c.revision::text FROM management_collection s
			CROSS JOIN management_collection c WHERE s.name='sources' AND c.name='credentials' AND $1::text='capabilities'"
		}
		"snapshots" => "SELECT snapshots::text FROM hydra.recovery_collection_revision WHERE singleton AND $1::text='snapshots'",
		"settings" => "SELECT public_revision::text FROM auth_settings WHERE singleton AND $1::text='settings'",
		_ => "SELECT revision::text FROM management_collection WHERE name=$1",
	};
	Ok(client.query_opt(sql, &[&collection]).await?.ok_or(ApiError::new(404, "NotFound"))?.get(0))
}

pub async fn list<C: GenericClient + Sync>(
	client: &C,
	state: &Management,
	scope: &cursor::Scope,
	full: bool,
	collection: &str,
	query: &Query,
) -> Result<Value> {
	if !full && matches!(collection, "users" | "principals" | "keys" | "credentials" | "audit") {
		return Err(ApiError::new(403, "Forbidden"));
	}
	let collection_revision = revision(client, collection).await?;
	let after = after(state, scope, collection, &collection_revision, query)?;
	let limit = query.limit + 1;
	let mut ids: Vec<Uuid> = match collection {
		"sites" => status::site_ids(client, after, limit).await?,
		"operations" => operations::ids(client, after, limit).await?,
		"audit" => audit_view::ids(client, after, limit).await?,
		_ => {
			// The table names and predicates come from this allowlist only.
			let (table, id, predicate) = match collection {
				"users" => ("ui_user", "id", "NOT deleted"),
				"principals" => ("s3_principal", "id", "NOT deleted"),
				"keys" => ("key_material", "id", "kind='own'"),
				"credentials" => ("backend_credential", "profile_id", "NOT deleted"),
				"sources" | "capabilities" => ("source_connection", "id", "NOT deleted"),
				"buckets" => ("virtual_bucket", "id", "NOT deleted"),
				_ => return Err(ApiError::new(404, "NotFound")),
			};
			client
				.query(
					&format!("SELECT {id} FROM {table} WHERE {predicate} AND {id}>$1 ORDER BY {id} LIMIT $2"),
					&[&after, &limit],
				)
				.await?
				.iter()
				.map(|r| r.get(0))
				.collect()
		}
	};
	let next = last(&mut ids, query.limit);
	let items = match collection {
		"sites" => status::sites_for_ids(client, &ids, state.recovery.site).await?,
		"operations" => operations::rows(client, &ids).await?,
		"capabilities" => capability_dto::summaries(client, &ids).await?,
		"audit" => audit_view::rows(client, &ids).await?,
		_ => resources::rows(client, collection, &ids).await?,
	};
	page(state, scope, collection, &collection_revision, next, items)
}

fn last(ids: &mut Vec<Uuid>, limit: i64) -> Option<Uuid> {
	if ids.len() <= limit as usize {
		return None;
	}
	ids.truncate(limit as usize);
	ids.last().copied()
}

pub async fn bindings<C: GenericClient + Sync>(client: &C, state: &Management, scope: &cursor::Scope, bucket: Uuid, query: &Query) -> Result<Value> {
	use read_model::BINDING_ORDER;
	// Binding metadata may change on another site without changing the local
	// bucket's CAS. Keep a separate revision over this bounded configuration.
	let row = client
		.query_opt(
			&format!(
				"SELECT v.public_revision,encode(sha256(convert_to(COALESCE((
			   SELECT string_agg(format('%s:%s:%s:%s:%s:%s:%s',b.source_id,b.public_revision,b.read_priority,b.observe_external,
			                            b.scan_interval_seconds,b.desired_enabled,b.configuration_blocked),',' ORDER BY b.source_id)
			   FROM (SELECT DISTINCT ON(source_id) * FROM bucket_source WHERE bucket_id=$1 ORDER BY {BINDING_ORDER}) b
			   WHERE b.applied_state<>'disabled'
			 ),''),'UTF8')),'hex')
			 FROM virtual_bucket v WHERE v.id=$1 AND NOT v.deleted"
			),
			&[&bucket],
		)
		.await?
		.ok_or(ApiError::new(404, "NotFound"))?;
	let bucket_revision: Uuid = row.get(0);
	let revision: &str = row.get(1);
	let collection = format!("bindings:{bucket}");
	let after = after(state, scope, &collection, revision, query)?;
	let mut ids = client
		.query(
			&format!(
				"SELECT source_id FROM (
			   SELECT DISTINCT ON(source_id) source_id,applied_state FROM bucket_source
			   WHERE bucket_id=$1 AND source_id>$2 ORDER BY {BINDING_ORDER}
			 ) b WHERE applied_state<>'disabled' ORDER BY source_id LIMIT $3"
			),
			&[&bucket, &after, &(query.limit + 1)],
		)
		.await?
		.iter()
		.map(|r| r.get(0))
		.collect();
	let next = last(&mut ids, query.limit);
	let items = read_model::bindings(client, bucket, &ids).await?;
	let mut dto = page(state, scope, &collection, revision, next, items)?;
	dto["bucketRevision"] = json!(bucket_revision);
	Ok(dto)
}

pub async fn snapshots<C: GenericClient + Sync>(client: &C, state: &Management, scope: &cursor::Scope, query: &Query) -> Result<Value> {
	let revision = revision(client, "snapshots").await?;
	let after = after(state, scope, "snapshots", &revision, query)?;
	let mut rows = super::recovery::snapshot_rows(client, after, query.limit + 1).await?;
	let next = if rows.len() > query.limit as usize {
		rows.pop();
		rows.last().map(|r| r.0)
	} else {
		None
	};
	let items = rows.into_iter().map(|r| r.1).collect();
	page(state, scope, "snapshots", &revision, next, items)
}

// The longest recovery choice key has 1024 bytes. A compact prefix keeps
// the encrypted cursor within the 2048-character public contract.
const CONFLICT_PREFIX: usize = 32 + 16 + 16 + 16;

pub async fn conflicts<C: GenericClient + Sync>(client: &C, state: &Management, scope: &cursor::Scope, id: Uuid, query: &Query) -> Result<Value> {
	let preview = super::s3_recovery::preview(client, id).await?;
	let revision = super::validation::id(&preview, "revision")?;
	let scope_digest = Sha256::digest(serde_json::to_vec(scope).map_err(|_| ApiError::unavailable())?);
	let mut prefix = Vec::with_capacity(CONFLICT_PREFIX - 16);
	prefix.extend_from_slice(&scope_digest);
	prefix.extend_from_slice(id.as_bytes());
	prefix.extend_from_slice(revision.as_bytes());
	let position = if let Some(raw) = &query.cursor {
		let payload: Value = cursor::open(state, PAGE_CONTEXT, raw).map_err(|_| ApiError::new(400, "InvalidCursor"))?;
		let encoded = payload.as_str().ok_or(ApiError::new(409, "PageCursorExpired"))?;
		let bytes = URL_SAFE_NO_PAD.decode(encoded).map_err(|_| ApiError::new(400, "InvalidCursor"))?;
		if !(CONFLICT_PREFIX + 1..=CONFLICT_PREFIX + 1024).contains(&bytes.len()) || !bytes.starts_with(&prefix) {
			return Err(ApiError::new(409, "PageCursorExpired"));
		}
		let bucket = Uuid::from_slice(&bytes[prefix.len()..CONFLICT_PREFIX]).map_err(|_| ApiError::new(400, "InvalidCursor"))?;
		Some((bucket, bytes[CONFLICT_PREFIX..].to_vec()))
	} else {
		None
	};
	let mut rows = super::s3_recovery::conflict_rows(client, id, position, query.limit + 1).await?;
	let next = if rows.len() > query.limit as usize {
		rows.pop();
		let (bucket, key, _) = rows.last().ok_or(ApiError::unavailable())?;
		prefix.extend_from_slice(bucket.as_bytes());
		prefix.extend_from_slice(key);
		Some(cursor::seal(state, PAGE_CONTEXT, &URL_SAFE_NO_PAD.encode(prefix))?)
	} else {
		None
	};
	let items: Vec<_> = rows.into_iter().map(|r| r.2).collect();
	Ok(json!({"previewId":id,"revision":revision,"items":items,"nextCursor":next}))
}
