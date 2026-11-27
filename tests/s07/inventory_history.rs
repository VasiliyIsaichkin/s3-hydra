use super::{data, support::Fixture, versioned};
use std::time::Duration;
use uuid::Uuid;

#[derive(Clone, Copy)]
enum Scenario {
	Current,
	CurrentMarker,
	History,
	Markers,
	Suspended,
	LegacyNull,
	Many,
}

#[tokio::test]
async fn t07_version_inventory_default_imports_current_only() {
	inventory(Scenario::Current).await;
}

#[tokio::test]
async fn t07_version_inventory_default_imports_current_marker_without_old_history() {
	inventory(Scenario::CurrentMarker).await;
}

#[tokio::test]
async fn t07_version_inventory_history_preserves_repeated_equal_native_versions() {
	inventory(Scenario::History).await;
}

#[tokio::test]
async fn t07_version_inventory_history_preserves_markers() {
	inventory(Scenario::Markers).await;
}

#[tokio::test]
async fn t07_version_inventory_suspended_keeps_preexisting_uuid_history() {
	inventory(Scenario::Suspended).await;
}

#[tokio::test]
async fn t07_version_inventory_enabled_preserves_legacy_null_and_replicates_it() {
	inventory(Scenario::LegacyNull).await;
}

#[tokio::test]
async fn t07_version_inventory_history_continues_across_scan_and_apply_pages() {
	inventory(Scenario::Many).await;
}

async fn inventory(scenario: Scenario) {
	let history = !matches!(scenario, Scenario::Current | Scenario::CurrentMarker);
	let current_marker = matches!(scenario, Scenario::CurrentMarker);
	let markers = matches!(scenario, Scenario::Markers);
	let suspended = matches!(scenario, Scenario::Suspended);
	let legacy_null = matches!(scenario, Scenario::LegacyNull);
	let count = if matches!(scenario, Scenario::Many) { 40 } else { 3 };
	let f = Fixture::new().await;
	let bucket = f.bucket().await;
	let sources = Box::pin(versioned::sources(&f, bucket)).await;
	let keys = data::own_key(&f, bucket, "read_write").await;
	let sdk = data::lb_client(&f, &keys, bucket);
	let key = "preexisting-history";
	let mut original = Vec::new();
	if legacy_null {
		Box::pin(versioned::suspend(&f, bucket, &sources)).await;
	}
	for index in 0..count {
		if legacy_null && index == 1 {
			Box::pin(versioned::enable(&f, bucket, &sources)).await;
		}
		let put = sources[0]
			.1
			.client
			.put_object()
			.bucket(&sources[0].1.descriptor.bucket)
			.key(key)
			.body(b"equal-repeated-payload".to_vec().into())
			.send()
			.await
			.unwrap();
		original.push(if legacy_null && index == 0 {
			put.version_id.unwrap_or_else(|| "null".to_owned())
		} else {
			put.version_id.unwrap()
		});
		if markers && index == 1 {
			sources[0]
				.1
				.client
				.delete_object()
				.bucket(&sources[0].1.descriptor.bucket)
				.key(key)
				.send()
				.await
				.unwrap();
		}
	}
	assert_eq!(original.iter().collect::<std::collections::HashSet<_>>().len(), count);
	if current_marker {
		sources[0]
			.1
			.client
			.delete_object()
			.bucket(&sources[0].1.descriptor.bucket)
			.key(key)
			.send()
			.await
			.unwrap();
	}
	if suspended {
		Box::pin(versioned::suspend(&f, bucket, &sources)).await;
	}
	let mut db = f.state.pool.get().await.unwrap();
	let tx = db.transaction().await.unwrap();
	tx.execute("UPDATE bucket_policy SET import_existing_versions=$2 WHERE bucket_id=$1", &[&bucket, &history])
		.await
		.unwrap();
	tx.execute("UPDATE virtual_bucket SET inventory_complete=false,state='pending' WHERE id=$1", &[&bucket])
		.await
		.unwrap();
	tx.execute(
		"DELETE FROM inventory_job WHERE binding_id IN (SELECT id FROM bucket_source WHERE bucket_id=$1)",
		&[&bucket],
	)
	.await
	.unwrap();
	for (source, _) in &sources {
		tx.execute(
			"UPDATE bucket_source SET applied_state='initializing' WHERE bucket_id=$1 AND source_id=$2",
			&[&bucket, source],
		)
		.await
		.unwrap();
		tx.execute(
			"INSERT INTO source_operation(id,source_id,bucket_id,kind,state) VALUES($1,$2,$3,'source_attach','running')",
			&[&Uuid::new_v4(), source, &bucket],
		)
		.await
		.unwrap();
	}
	tx.commit().await.unwrap();
	drop(db);
	let indexed = tokio::time::timeout(Duration::from_secs(30), async {
		loop {
			let complete: bool = f
				.state
				.pool
				.get()
				.await
				.unwrap()
				.query_one("SELECT inventory_complete FROM virtual_bucket WHERE id=$1", &[&bucket])
				.await
				.unwrap()
				.get(0);
			if complete {
				break;
			}
			tokio::time::sleep(Duration::from_millis(20)).await;
		}
	})
	.await
	.is_ok();
	let listed = sdk.list_object_versions().bucket(bucket.to_string()).send().await;
	let marker_count = listed.as_ref().ok().map_or(0, |l| l.delete_markers().len());
	let entries = listed
		.as_ref()
		.ok()
		.map(|l| l.versions().iter().map(|v| v.version_id().unwrap().to_owned()).collect::<Vec<_>>())
		.unwrap_or_default();
	if matches!(scenario, Scenario::Many) {
		let mut paged = Vec::new();
		let mut key_marker = None;
		let mut version_marker = None;
		loop {
			let page = sdk
				.list_object_versions()
				.bucket(bucket.to_string())
				.max_keys(7)
				.set_key_marker(key_marker.clone())
				.set_version_id_marker(version_marker.clone())
				.send()
				.await
				.unwrap();
			assert!(page.versions().len() <= 7);
			paged.extend(page.versions().iter().map(|v| v.version_id().unwrap().to_owned()));
			if page.is_truncated() != Some(true) {
				break;
			}
			assert_ne!(
				(page.next_key_marker.clone(), page.next_version_id_marker.clone()),
				(key_marker, version_marker)
			);
			key_marker = page.next_key_marker;
			version_marker = page.next_version_id_marker;
		}
		assert_eq!(paged, entries, "logical cursor pagination must preserve order and every version exactly once");
	}
	let mut exact = 0;
	for version in &entries {
		if let Ok(output) = sdk.get_object().bucket(bucket.to_string()).key(key).version_id(version).send().await
			&& output.body.collect().await.unwrap().into_bytes().as_ref() == b"equal-repeated-payload"
		{
			exact += 1;
		}
	}
	let native = sources[0]
		.1
		.client
		.list_object_versions()
		.bucket(&sources[0].1.descriptor.bucket)
		.prefix(key)
		.send()
		.await
		.unwrap();
	let retained = original.iter().all(|id| native.versions().iter().any(|v| v.version_id() == Some(id.as_str())));
	let mut copies = 0;
	let diag = if !indexed {
		let rows=f.state.pool.get().await.unwrap().query("SELECT jsonb_build_object('scan',j.scan_complete,'state',j.state,'error',j.last_error,'ordinal',j.history_ordinal,'applied',(SELECT count(*) FROM inventory_history_item i WHERE i.binding_id=j.binding_id AND i.revision_id IS NOT NULL)) FROM inventory_job j JOIN bucket_source b ON b.id=j.binding_id WHERE b.bucket_id=$1",&[&bucket]).await.unwrap();
		rows.iter().map(|r| r.get::<_, serde_json::Value>(0)).collect::<Vec<_>>()
	} else {
		Vec::new()
	};
	if indexed {
		if !suspended {
			if matches!(scenario, Scenario::Many) {
				let started = std::time::Instant::now();
				versioned::settled_within(&f, bucket, Duration::from_secs(60)).await;
				eprintln!("history_40_settlement_ms={}", started.elapsed().as_millis());
			} else {
				versioned::settled(&f, bucket).await;
			}
		}
		copies = f
			.state
			.pool
			.get()
			.await
			.unwrap()
			.query_one(
				"SELECT count(*) FROM replica_state s JOIN object_revision r ON r.id=s.revision_id WHERE r.bucket_id=$1 AND s.state='verified'",
				&[&bucket],
			)
			.await
			.unwrap()
			.get::<_, i64>(0);
	}
	versioned::cleanup(&sources).await;
	f.stop().await;
	assert!(indexed, "service inventory must finish without a workstation copy: {diag:?}");
	assert_eq!(
		entries.len(),
		if current_marker {
			0
		} else if history {
			count
		} else {
			1
		},
		"history off imports current; history on preserves separate native identities even for equal bytes"
	);
	assert_eq!(exact, entries.len());
	assert_eq!(marker_count, usize::from((markers && history) || current_marker));
	if legacy_null {
		assert!(
			entries.iter().any(|id| id == "null"),
			"old null is a named logical selector, not an invented UUID or SQL unknown"
		);
	}
	if !suspended {
		assert_eq!(copies, 2 * ((entries.len() + marker_count) as i64));
	} else {
		assert!(
			entries.iter().all(|id| id != "null"),
			"Suspended does not convert pre-existing immutable UUID history into one null version"
		);
	}
	assert!(retained, "initial import must not delete original native history");
}
