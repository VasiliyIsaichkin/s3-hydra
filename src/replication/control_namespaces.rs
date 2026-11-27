use crate::state::Result;
use tokio_postgres::Transaction;
use uuid::Uuid;

pub struct Conflict {
	pub kind: String,
	pub ids: Vec<Uuid>,
	pub fields: Vec<String>,
}

/// Configuration only, under the management transaction. Never runs on S3 reads.
pub async fn find(tx: &Transaction<'_>) -> Result<Option<Conflict>> {
	let row=tx.query_opt(r#"WITH entities AS (
 SELECT entity_type AS kind,entity_id AS id,jsonb_object_agg(field_path,value) AS v
 FROM config_register WHERE entity_type IN ('users','keys','buckets','sources','bindings','sites') GROUP BY entity_type,entity_id
), names AS (
 SELECT kind,id,CASE kind
 WHEN 'users' THEN jsonb_build_array(v->'normalized_login')
 WHEN 'keys' THEN jsonb_build_array(v->'access_key_id')
 WHEN 'buckets' THEN jsonb_build_array(v->'client_name')
 WHEN 'sources' THEN jsonb_build_array(v->'normalized_endpoint',v->'bucket_name') WHEN 'sites' THEN jsonb_build_array(v->'name') END AS name,
 CASE kind WHEN 'users' THEN ARRAY['normalized_login'] WHEN 'keys' THEN ARRAY['access_key_id']
 WHEN 'buckets' THEN ARRAY['client_name'] WHEN 'sources' THEN ARRAY['normalized_endpoint','bucket_name'] WHEN 'sites' THEN ARRAY['name'] END AS fields
 FROM entities WHERE kind<>'bindings' AND v->>'deleted' IS DISTINCT FROM 'true'
 AND CASE kind WHEN 'users' THEN v ? 'normalized_login' WHEN 'keys' THEN v ? 'access_key_id'
 WHEN 'buckets' THEN v ? 'client_name' WHEN 'sources' THEN v ?& ARRAY['normalized_endpoint','bucket_name'] WHEN 'sites' THEN v ? 'name' ELSE false END
 UNION ALL SELECT kind,id,jsonb_build_array('binding',v->'bucket_id',v->'source_id'),ARRAY['bucket_id','source_id'] FROM entities WHERE kind='bindings'
 UNION ALL SELECT kind,id,jsonb_build_array('exclusive',v->'source_id'),ARRAY['source_id','desired_enabled'] FROM entities WHERE kind='bindings' AND v->>'desired_enabled'='true'
 UNION ALL SELECT kind,id,jsonb_build_array('primary',v->'bucket_id'),ARRAY['read_priority','desired_enabled'] FROM entities WHERE kind='bindings' AND v->>'desired_enabled'='true' AND v->>'read_priority'='0'
) SELECT kind,array_agg(id ORDER BY id),fields FROM names GROUP BY kind,name,fields HAVING count(*)>1 ORDER BY kind,name LIMIT 1"#,&[]).await?;
	Ok(row.map(|r| Conflict {
		kind: r.get(0),
		ids: r.get(1),
		fields: r.get(2),
	}))
}
